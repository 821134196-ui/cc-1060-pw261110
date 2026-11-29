"""A worker machine with its own durable journal, restartable on its own.

Execution protocol (the order is what makes billing decidable):

1.  Claim a lease from the ledger (the ledger records the lease epoch).
2.  Durably journal the lease *before* touching any side effect.
3.  Ask the ledger ``begin_execution``.  If the ledger refuses (the task was
    cancelled in between) nothing is executed.
4.  Durably journal ``running`` *before* performing the side effect.
5.  Perform the work, then durably journal ``done`` with the result.
6.  Deliver the completion, retrying after transport failures.  A duplicate
    delivery is harmless; the ledger settles exactly once.

Recovery on restart:

* ``running`` rows were interrupted after the side effect may have begun; they
  are marked ``aborted`` (the ledger bills these as ``aborted_after_start`` if
  it later reconciles a cancellation, never as free ``not_executed``).
* ``leased`` rows never passed the gate, so they are marked ``aborted``
  without ever executing.
* ``done`` rows are spooled results; they are re-delivered to the ledger.  If
  the ledger has since cancelled the task the delivery is rejected as stale and
  the row is closed without affecting billing.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from .httputil import TransportError, request_json

# Time between lease renewals while a task is executing.  Must be well under
# the ledger's LEASE_SECONDS so a live worker is never mistaken for an
# abandoned one.
LEASE_RENEW_INTERVAL = 10.0

JOURNAL_SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;

CREATE TABLE IF NOT EXISTS journal (
    task_id           TEXT PRIMARY KEY,
    lease_epoch       INTEGER NOT NULL,
    state             TEXT NOT NULL,
    payload           TEXT,
    result            TEXT,
    digest            TEXT,
    delivery_failures INTEGER NOT NULL DEFAULT 0,
    note              TEXT,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    CHECK (state IN ('leased','running','done','delivered','aborted','failed','stale'))
);

CREATE TABLE IF NOT EXISTS journal_events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT NOT NULL,
    kind       TEXT NOT NULL,
    detail     TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


def _now():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def digest_of(result):
    raw = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class Worker:
    def __init__(self, worker_id, ledger_url, db_path, host="127.0.0.1", port=0,
                 max_delivery_attempts=5, retry_delay=0.05):
        self.worker_id = worker_id
        self.ledger_url = ledger_url.rstrip("/")
        self.db_path = db_path
        self.max_delivery_attempts = max_delivery_attempts
        self.retry_delay = retry_delay
        # Fault injection: count of completion responses to swallow *after* the
        # ledger has already settled them.  This models a confirmation whose
        # reply is lost in transit, not a failed settlement.
        self.drop_completion_responses = 0
        # Fault injection: count of completion requests never to send at all.
        # This models the delivery itself being lost before reaching the
        # ledger, so the ledger has no settlement while the worker spools the
        # result locally.
        self.drop_completion_requests = 0
        self.host = host
        self.port = port
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(JOURNAL_SCHEMA)
        self._httpd = None
        self._thread = None
        self._holds = {}          # task_id -> threading.Event (held before gate)
        self._hold_reached = {}   # task_id -> threading.Event
        self._active = set()
        self._renewer = None
        self._renew_stop = threading.Event()

    # ------------------------------------------------------------- lifecycle
    def start(self):
        self._httpd = ThreadingHTTPServer((self.host, self.port), self._make_handler())
        self._httpd.daemon_threads = True
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self._thread.start()
        self._renew_stop.clear()
        self._renewer = threading.Thread(target=self._renew_loop, daemon=True)
        self._renewer.start()
        return self

    def stop(self):
        self._renew_stop.set()
        if self._renewer is not None:
            self._renewer.join(timeout=2)
            self._renewer = None
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def _renew_loop(self):
        while not self._renew_stop.wait(LEASE_RENEW_INTERVAL):
            for task_id in list(self._active):
                row = self._row(task_id)
                if row is None or row["state"] not in ("running", "done"):
                    continue
                try:
                    request_json(
                        f"{self.ledger_url}/workers/{self.worker_id}/renew",
                        method="POST",
                        body={"task_id": task_id, "lease_epoch": row["lease_epoch"]},
                        timeout=2.0,
                    )
                except TransportError:
                    pass

    def close(self):
        self.stop()
        with self._lock:
            self._conn.close()

    @property
    def base_url(self):
        return f"http://{self.host}:{self.port}"

    # ---------------------------------------------------------------- journal
    def _event(self, conn, task_id, kind, detail):
        conn.execute(
            "INSERT INTO journal_events(task_id, kind, detail, created_at) VALUES (?,?,?,?)",
            (task_id, kind, json.dumps(detail, ensure_ascii=False), _now()),
        )

    def _journal(self, task_id, state, **fields):
        now = _now()
        with self._lock:
            row = self._conn.execute("SELECT * FROM journal WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                self._conn.execute(
                    "INSERT INTO journal(task_id, lease_epoch, state, payload, result, digest,"
                    " delivery_failures, note, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (task_id, fields.get("lease_epoch", 0), state,
                     json.dumps(fields.get("payload"), ensure_ascii=False) if fields.get("payload") is not None else None,
                     json.dumps(fields.get("result"), ensure_ascii=False) if fields.get("result") is not None else None,
                     fields.get("digest"), fields.get("delivery_failures", 0),
                     fields.get("note"), now, now),
                )
            else:
                self._conn.execute(
                    "UPDATE journal SET state=?, lease_epoch=COALESCE(?, lease_epoch),"
                    " payload=COALESCE(?, payload), result=COALESCE(?, result),"
                    " digest=COALESCE(?, digest),"
                    " delivery_failures=MAX(delivery_failures, ?),"
                    " note=COALESCE(?, note), updated_at=? WHERE task_id=?",
                    (state,
                     fields.get("lease_epoch"),
                     json.dumps(fields.get("payload"), ensure_ascii=False) if fields.get("payload") is not None else None,
                     json.dumps(fields.get("result"), ensure_ascii=False) if fields.get("result") is not None else None,
                     fields.get("digest"),
                     fields.get("delivery_failures", 0),
                     fields.get("note"), now, task_id),
                )

    def journal(self, task_id=None):
        with self._lock:
            if task_id:
                rows = self._conn.execute("SELECT * FROM journal WHERE task_id=?", (task_id,)).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM journal ORDER BY created_at, task_id").fetchall()
        out = []
        for r in rows:
            out.append({
                "task_id": r["task_id"],
                "lease_epoch": r["lease_epoch"],
                "state": r["state"],
                "payload": json.loads(r["payload"]) if r["payload"] else None,
                "result": json.loads(r["result"]) if r["result"] else None,
                "digest": r["digest"],
                "delivery_failures": r["delivery_failures"],
                "note": r["note"],
                "created_at": r["created_at"],
                "updated_at": r["updated_at"],
            })
        return out

    def _row(self, task_id):
        with self._lock:
            return self._conn.execute("SELECT * FROM journal WHERE task_id=?", (task_id,)).fetchone()

    # ------------------------------------------------------------- status API
    def status_verdict(self, task_id):
        row = self._row(task_id)
        if row is None or row["state"] == "leased":
            return {"kind": "not_started"}
        if row["state"] == "running":
            if task_id in self._active:
                return {"kind": "running"}
            # A running row with no live execution means this process was
            # restarted mid-execution.  Treat the attempt as aborted, never as
            # not-executed.
            return {"kind": "aborted"}
        if row["state"] in ("done", "delivered"):
            return {
                "kind": "finished",
                "result": json.loads(row["result"]) if row["result"] else None,
                "digest": row["digest"],
                "delivery_failures": row["delivery_failures"],
            }
        if row["state"] in ("aborted", "stale"):
            return {"kind": "aborted"}
        return {"kind": "failed", "reason": row["note"]}

    def _make_handler(self):
        worker = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _send(self, status, payload):
                raw = b"" if payload is None else json.dumps(payload, ensure_ascii=False).encode()
                self.send_response(status)
                if payload is not None:
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                if raw:
                    self.wfile.write(raw)

            def do_GET(self):
                path = urlparse(self.path).path
                if path == "/health":
                    return self._send(200, {"status": "ok", "worker_id": worker.worker_id})
                if path == "/journal":
                    return self._send(200, {"journal": worker.journal()})
                parts = [p for p in path.split("/") if p]
                if len(parts) == 3 and parts[0] == "journal" and parts[2] == "status":
                    return self._send(200, worker.status_verdict(parts[1]))
                return self._send(404, {"error": "not_found"})

            def do_POST(self):
                path = urlparse(self.path).path
                parts = [p for p in path.split("/") if p]
                if len(parts) == 3 and parts[0] == "debug" and parts[1] == "hold":
                    length = int(self.headers.get("Content-Length") or 0)
                    body = json.loads(self.rfile.read(length) or b"{}")
                    worker.hold(body["task_id"])
                    return self._send(200, {"held": body["task_id"]})
                if len(parts) == 3 and parts[0] == "debug" and parts[1] == "release":
                    length = int(self.headers.get("Content-Length") or 0)
                    body = json.loads(self.rfile.read(length) or b"{}")
                    worker.release(body["task_id"])
                    return self._send(200, {"released": body["task_id"]})
                return self._send(404, {"error": "not_found"})

        return Handler

    # ------------------------------------------------------------ hold hooks
    def hold(self, task_id):
        """Park the worker after journalling the lease, before the gate."""
        event = self._holds.get(task_id)
        if event is None:
            event = threading.Event()
            self._holds[task_id] = event
            self._hold_reached[task_id] = threading.Event()
        return event

    def release(self, task_id):
        self.hold(task_id)
        self._hold_reached[task_id].set()
        self._holds[task_id].set()

    def wait_until_held(self, task_id, timeout=5.0):
        event = self._hold_reached.get(task_id)
        return bool(event and event.wait(timeout))

    # --------------------------------------------------------------- execution
    def claim(self):
        try:
            status, body = request_json(
                f"{self.ledger_url}/workers/{self.worker_id}/lease", method="POST", timeout=2.0
            )
        except TransportError:
            return None
        if status != 200 or not body or not body.get("task"):
            return None
        return body["task"]

    def claim_and_run(self):
        task = self.claim()
        if task is None:
            return None
        return self.execute(task)

    def execute(self, task, deliver=True):
        task_id = task["task_id"]
        epoch = int(task["lease"])
        self._journal(task_id, "leased", lease_epoch=epoch, payload=task.get("payload"))
        try:
            self._event_locked(task_id, "leased", {"lease_epoch": epoch})
        except Exception:
            pass

        hold = self._holds.get(task_id)
        if hold is not None:
            self._hold_reached.setdefault(task_id, threading.Event()).set()
            hold.wait()

        # Journal ``running`` *before* asking the ledger for the gate.  If a
        # cancellation races this window the ledger either has not yet seen
        # execution_started (and settles not_executed, after which our begin
        # call is refused and nothing runs) or it has (and must ask us, where
        # the journal already says running).  Either way the journal never
        # under-reports progress.
        self._journal(task_id, "running", lease_epoch=epoch)
        self._active.add(task_id)
        try:
            begin = self._begin(task_id, epoch)
            if begin is None:
                self._journal(task_id, "aborted", note="ledger unreachable at begin gate")
                return {"task_id": task_id, "outcome": "ledger_unreachable"}
            if not begin.get("started"):
                self._journal(task_id, "aborted", note=f"begin refused: {begin.get('state')}")
                return {"task_id": task_id, "outcome": "not_started"}

            try:
                result = self._perform(task)
            except Exception as exc:  # worker-side execution failure
                self._journal(task_id, "failed", note=f"execution error: {exc!r}")
                self._deliver_failure(task, epoch, f"execution error: {exc!r}")
                return {"task_id": task_id, "outcome": "failed", "error": str(exc)}

            digest = digest_of(result)
            # Journal the durable result while still marked active.  A
            # cancellation that arrives in this window sees ``running`` and
            # gets an indeterminate answer instead of a guess.
            self._journal(task_id, "done", result=result, digest=digest, lease_epoch=epoch)
        finally:
            self._active.discard(task_id)

        if deliver:
            return self._deliver_completion(task, epoch, result, digest)
        return {"task_id": task_id, "outcome": "spooled", "result": result}

    def _perform(self, task):
        payload = task.get("payload") or {}
        if payload.get("fail"):
            raise RuntimeError(payload.get("fail_reason") or "requested failure")
        delay = payload.get("sleep", 0)
        if isinstance(delay, (int, float)) and delay > 0:
            time.sleep(min(float(delay), 30.0))
        if "result" in payload:
            return payload["result"]
        return {"task_id": task["task_id"], "worker_id": self.worker_id, "echo": payload}

    def _begin(self, task_id, epoch):
        try:
            status, body = request_json(
                f"{self.ledger_url}/workers/{self.worker_id}/begin",
                method="POST",
                body={"task_id": task_id, "lease_epoch": epoch},
                timeout=2.0,
            )
        except TransportError:
            return None
        if status not in (200, 409):
            return None
        return body or {"started": False, "state": "denied"}

    # --------------------------------------------------------------- delivery
    def _deliver_completion(self, task, epoch, result, digest, failures=0):
        task_id = task["task_id"]
        for attempt in range(self.max_delivery_attempts):
            if self.drop_completion_requests > 0:
                # The request never left the worker: no settlement exists.
                self.drop_completion_requests -= 1
                failures += 1
                self._journal(task_id, "done", delivery_failures=failures)
                self._safe_event(task_id, "delivery_lost", {"attempt": attempt + 1})
                time.sleep(self.retry_delay)
                continue
            body = {
                "task_id": task_id,
                "lease_epoch": epoch,
                "result": result,
                "delivery_failures": failures,
            }
            try:
                status, resp = request_json(
                    f"{self.ledger_url}/workers/{self.worker_id}/complete",
                    method="POST",
                    body=body,
                    timeout=2.0,
                )
            except TransportError:
                failures += 1
                self._journal(task_id, "done", delivery_failures=failures)
                self._safe_event(task_id, "delivery_failed", {"attempt": attempt + 1})
                time.sleep(self.retry_delay)
                continue
            if self.drop_completion_responses > 0:
                # The ledger *did* process this request; only the reply is
                # lost.  Treat it exactly like a transport failure so the
                # retry path and billing classification get exercised.
                self.drop_completion_responses -= 1
                failures += 1
                self._journal(task_id, "done", delivery_failures=failures)
                self._safe_event(task_id, "response_lost", {"attempt": attempt + 1})
                time.sleep(self.retry_delay)
                continue
            if status == 200:
                self._journal(task_id, "delivered", delivery_failures=failures)
                self._safe_event(task_id, "delivered", {
                    "attempt": attempt + 1,
                    "duplicate": bool(resp and resp.get("duplicate")),
                })
                return {
                    "task_id": task_id,
                    "outcome": "completed",
                    "duplicate": bool(resp and resp.get("duplicate")),
                    "delivery_failures": failures,
                    "billing": resp.get("billing") if resp else None,
                }
            if status == 409:
                # Ledger rejected the completion: the task was cancelled or
                # the lease moved on.  Close the spool without billing.
                self._journal(task_id, "stale", note=(resp or {}).get("message", "rejected"))
                self._safe_event(task_id, "delivery_rejected", resp or {})
                return {"task_id": task_id, "outcome": "rejected", "response": resp}
            # 5xx and other statuses: retry
            failures += 1
            self._safe_event(task_id, "delivery_error", {"status": status, "body": resp})
            time.sleep(self.retry_delay)
        self._journal(task_id, "done", delivery_failures=failures,
                      note="delivery retries exhausted; result spooled")
        return {"task_id": task_id, "outcome": "spooled", "delivery_failures": failures}

    def _deliver_failure(self, task, epoch, reason):
        try:
            status, resp = request_json(
                f"{self.ledger_url}/workers/{self.worker_id}/fail",
                method="POST",
                body={"task_id": task["task_id"], "lease_epoch": epoch, "reason": reason},
                timeout=2.0,
            )
            return status, resp
        except TransportError:
            return None, None

    def _event_locked(self, task_id, kind, detail):
        with self._lock:
            self._event(self._conn, task_id, kind, detail)

    def _safe_event(self, task_id, kind, detail):
        try:
            self._event_locked(task_id, kind, detail)
        except Exception:
            pass

    # --------------------------------------------------------------- recovery
    def recover(self):
        """Bring the journal to a consistent state after a restart.

        Returns a summary of what was reconciled.
        """
        changed = []
        with self._lock:
            rows = self._conn.execute("SELECT * FROM journal").fetchall()
        for row in rows:
            if row["state"] == "running" and row["task_id"] not in self._active:
                self._journal(row["task_id"], "aborted",
                              note="interrupted by restart before a result was durable")
                self._safe_event(row["task_id"], "recovered_interrupted", {})
                changed.append({"task_id": row["task_id"], "state": "aborted"})
            elif row["state"] == "leased":
                self._journal(row["task_id"], "aborted",
                              note="lease abandoned on restart before execution gate")
                self._safe_event(row["task_id"], "recovered_abandoned", {})
                changed.append({"task_id": row["task_id"], "state": "aborted"})
        return changed

    def flush(self):
        """Re-deliver results that were durable but not acknowledged."""
        pending = [j for j in self.journal() if j["state"] == "done"]
        results = []
        for entry in pending:
            task = {"task_id": entry["task_id"], "payload": entry["payload"]}
            results.append(self._deliver_completion(
                task, entry["lease_epoch"], entry["result"],
                entry["digest"] or digest_of(entry["result"]),
                failures=entry["delivery_failures"],
            ))
        return results

    def recover_and_flush(self):
        recovered = self.recover()
        flushed = self.flush()
        return {"recovered": recovered, "flushed": flushed}

    def run_forever(self, poll_interval=0.2):
        self.recover_and_flush()
        while True:
            result = self.claim_and_run()
            if result is None:
                time.sleep(poll_interval)


def build_arg_parser():
    p = argparse.ArgumentParser(description="pointwise worker")
    p.add_argument("--ledger", required=True)
    p.add_argument("--id", required=True)
    p.add_argument("--db", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--poll", type=float, default=0.5)
    return p


def main(argv=None):
    args = build_arg_parser().parse_args(argv)
    worker = Worker(args.id, args.ledger, args.db, host=args.host, port=args.port).start()
    print(json.dumps({"worker": worker.base_url, "id": args.id, "db": args.db}), flush=True)
    try:
        worker.run_forever(poll_interval=args.poll)
    except KeyboardInterrupt:
        pass
    finally:
        worker.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
