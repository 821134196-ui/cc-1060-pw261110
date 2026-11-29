"""Durable ledger store: task lifecycle, leases, cancellation settlement."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager

from .ledger import (
    CURRENCY,
    SCHEMA,
    BadRequest,
    Conflict,
    NotFound,
    _now,
    _validate_id,
)
from .httputil import TransportError, request_json

# How long a worker holds an execution lease before the ledger may consider the
# lease abandoned.
LEASE_SECONDS = 30

# How long a worker holds an execution lease before the ledger may consider
# the lease abandoned.  Workers renew while they run.
LEASE_SECONDS = 30


class LedgerStore:
    """All ledger writes go through one lock and one connection.

    SQLite serialises writers anyway; holding a process-wide lock keeps the
    read-modify-write sequences below atomic and makes reasoning simple.  Reads
    from HTTP threads also take the lock -- the workload is a demo, not a
    throughput benchmark, and correctness of the cancellation boundary matters
    more than read parallelism.
    """

    def __init__(self, path, worker_resolver=None):
        self.path = path
        self.worker_resolver = worker_resolver
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._migrate()

    def _migrate(self):
        """Add columns introduced after the first release.

        SQLite's ``CREATE TABLE IF NOT EXISTS`` never alters an existing table,
        so a ledger database written by an older build would otherwise fail on
        the first query.  Both stores must survive an independent restart, which
        includes upgrading in place.
        """
        self._ensure_columns("tasks", {
            "execution_started": "INTEGER NOT NULL DEFAULT 0",
            "delivery_failures": "INTEGER NOT NULL DEFAULT 0",
            "lease_expires_at": "TEXT",
        })

    def _ensure_columns(self, table, columns):
        existing = {row["name"] for row in self._conn.execute(f"PRAGMA table_info({table})")}
        for name, ddl in columns.items():
            if name not in existing:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")

    # ------------------------------------------------------------------ util
    def close(self):
        with self._lock:
            self._conn.close()

    @contextmanager
    def tx(self):
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    def _row_to_task(self, row):
        if row is None:
            return None
        return {
            "task_id": row["task_id"],
            "customer_id": row["customer_id"],
            "worker_id": row["worker_id"],
            "payload": json.loads(row["payload"]),
            "price_cents": row["price_cents"],
            "state": row["state"],
            "lease": row["lease"],
            "version": row["version"],
            "delivery_failures": row["delivery_failures"],
            "execution_started": bool(row["execution_started"]),
            "cancel_reason": row["cancel_reason"],
            "result": json.loads(row["result"]) if row["result"] else None,
            "result_digest": row["result_digest"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "leased_at": row["leased_at"],
            "lease_expires_at": row["lease_expires_at"],
            "settled_at": row["settled_at"],
        }

    @staticmethod
    def _event(conn, task_id, kind, detail):
        conn.execute(
            "INSERT INTO events(task_id, kind, detail, created_at) VALUES (?,?,?,?)",
            (task_id, kind, json.dumps(detail, ensure_ascii=False), _now()),
        )

    # ------------------------------------------------------------- submission
    def submit(self, customer_id, task_id=None, payload=None, price_cents=0):
        customer_id = _validate_id(customer_id, "customer_id")
        if task_id is None:
            task_id = "task_" + uuid.uuid4().hex[:16]
        _validate_id(task_id, "task_id")
        if not isinstance(price_cents, int) or isinstance(price_cents, bool) or price_cents < 0:
            raise BadRequest("price_cents must be a non-negative integer")
        if payload is None:
            payload = {}
        if not isinstance(payload, dict):
            raise BadRequest("payload must be an object")
        now = _now()
        with self.tx() as conn:
            existing = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if existing is not None:
                if existing["customer_id"] != customer_id:
                    raise Conflict("task_id belongs to a different customer")
                return self._row_to_task(existing)
            conn.execute(
                "INSERT INTO tasks(task_id, customer_id, payload, price_cents, state,"
                " created_at, updated_at) VALUES (?,?,?,?,'pending',?,?)",
                (task_id, customer_id, json.dumps(payload, ensure_ascii=False), price_cents, now, now),
            )
            self._event(conn, task_id, "submitted", {"customer_id": customer_id})
            return self._row_to_task(
                conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            )

    # ---------------------------------------------------------------- queries
    def get_task(self, task_id):
        _validate_id(task_id, "task_id")
        with self._lock:
            row = self._conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            raise NotFound("unknown task")
        return self._row_to_task(row)

    def list_tasks(self, customer_id=None):
        with self._lock:
            if customer_id:
                rows = self._conn.execute(
                    "SELECT * FROM tasks WHERE customer_id=? ORDER BY created_at, task_id",
                    (customer_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM tasks ORDER BY created_at, task_id"
                ).fetchall()
        return [self._row_to_task(r) for r in rows]

    def billing_of(self, task_id):
        with self._lock:
            row = self._conn.execute("SELECT * FROM billing WHERE task_id=?", (task_id,)).fetchone()
        return dict(row) if row else None

    def list_billing(self, customer_id=None):
        with self._lock:
            if customer_id:
                rows = self._conn.execute(
                    "SELECT * FROM billing WHERE customer_id=? ORDER BY settled_at, task_id",
                    (customer_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM billing ORDER BY settled_at, task_id"
                ).fetchall()
        return [dict(r) for r in rows]

    def events(self, task_id=None):
        with self._lock:
            if task_id:
                rows = self._conn.execute(
                    "SELECT * FROM events WHERE task_id=? ORDER BY seq", (task_id,)
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM events ORDER BY seq").fetchall()
        return [
            {
                "seq": r["seq"],
                "task_id": r["task_id"],
                "kind": r["kind"],
                "detail": json.loads(r["detail"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    # ----------------------------------------------------------------- leases
    def acquire_lease(self, worker_id):
        """Claim the oldest queued task for ``worker_id``; return it or None."""
        worker_id = _validate_id(worker_id, "worker_id")
        now = _now()
        with self.tx() as conn:
            row = conn.execute(
                "SELECT * FROM tasks WHERE state IN ('pending','queued')"
                " ORDER BY created_at, task_id LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            # Conditional update guards against a cancel that slipped in
            # between the SELECT and UPDATE (the write lock makes that
            # impossible here, but the guard documents the invariant).
            cur = conn.execute(
                "UPDATE tasks SET state='running', worker_id=?, lease=lease+1,"
                " version=version+1, leased_at=?, lease_expires_at=?, updated_at=?"
                " WHERE task_id=? AND state IN ('pending','queued')",
                (worker_id, now, _expiry(now), now, row["task_id"]),
            )
            if cur.rowcount != 1:
                return None
            self._event(conn, row["task_id"], "leased", {"worker_id": worker_id})
            return self._row_to_task(
                conn.execute("SELECT * FROM tasks WHERE task_id=?", (row["task_id"],)).fetchone()
            )

    def renew_lease(self, task_id, worker_id, lease_epoch):
        now = _now()
        with self.tx() as conn:
            cur = conn.execute(
                "UPDATE tasks SET updated_at=?, lease_expires_at=?"
                " WHERE task_id=? AND worker_id=? AND state='running' AND lease=?",
                (now, _expiry(now), task_id, worker_id, lease_epoch),
            )
            return cur.rowcount == 1

    def begin_execution(self, task_id, worker_id, lease_epoch):
        """Called by the worker *before* it starts side effects.

        This is the gate that makes ``not_executed`` safe: while
        ``execution_started`` is false the ledger knows the worker has not
        begun, so a cancellation can be settled without asking the worker and
        without ever billing for work.
        """
        _validate_id(task_id, "task_id")
        _validate_id(worker_id, "worker_id")
        with self.tx() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound("unknown task")
            if row["worker_id"] != worker_id or row["lease"] != lease_epoch:
                raise Conflict("begin_execution does not match the active lease")
            if row["state"] == "cancel_requested":
                # Cancellation won the race: do not start.
                return {"started": False, "state": row["state"]}
            if row["state"] != "running":
                return {"started": False, "state": row["state"]}
            if not row["execution_started"]:
                conn.execute(
                    "UPDATE tasks SET execution_started=1, updated_at=?, version=version+1"
                    " WHERE task_id=?",
                    (_now(), task_id),
                )
                self._event(conn, task_id, "execution_started", {"worker_id": worker_id})
            return {"started": True, "state": "running"}

    # ------------------------------------------------------------- completion
    def complete(self, task_id, worker_id, lease_epoch, result, delivery_failures=0):
        """Settle a finished execution exactly once.

        Idempotent: repeating the same completion after a lost response returns
        the already-settled record and bills nothing extra.
        """
        _validate_id(task_id, "task_id")
        _validate_id(worker_id, "worker_id")
        if not isinstance(lease_epoch, int) or isinstance(lease_epoch, bool) or lease_epoch < 1:
            raise BadRequest("lease epoch must be a positive integer")
        if not isinstance(delivery_failures, int) or isinstance(delivery_failures, bool) or delivery_failures < 0:
            raise BadRequest("delivery_failures must be a non-negative integer")
        digest = _digest(result)
        now = _now()
        with self.tx() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound("unknown task")
            if row["worker_id"] != worker_id or row["lease"] != lease_epoch:
                raise Conflict("completion does not match the active lease")
            if row["state"] == "completed":
                if row["result_digest"] != digest:
                    raise Conflict("task already completed with a different result")
                # A retry carrying delivery_failures > 0 means the first
                # settlement's confirmation never reached the worker.  The
                # service itself is unchanged and billed exactly once, but the
                # billing record must say "confirmation recovered after a lost
                # attempt" rather than "accepted on first attempt".
                billing = self._billing_row(conn, task_id)
                if delivery_failures > 0 and billing and billing["billing_class"] == "completed":
                    conn.execute(
                        "UPDATE billing SET billing_class='completed_ack_recovered',"
                        " delivery_failures=?,"
                        " basis='service delivered; confirmation recovered after an"
                        " unacknowledged delivery attempt' WHERE task_id=?",
                        (delivery_failures, task_id),
                    )
                    conn.execute(
                        "UPDATE tasks SET delivery_failures=?, updated_at=? WHERE task_id=?",
                        (delivery_failures, now, task_id),
                    )
                    self._event(conn, task_id, "billing_reclassified",
                                {"billing_class": "completed_ack_recovered",
                                 "delivery_failures": delivery_failures})
                    billing = self._billing_row(conn, task_id)
                    row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                return {"task": self._row_to_task(row), "billing": billing, "duplicate": True}
            if row["state"] not in ("running", "cancel_requested"):
                raise Conflict(f"cannot complete task in state {row['state']}")
            # A cancellation may have been requested while the worker ran.  If
            # the result is already durable the worker owns the outcome: the
            # service was delivered.  This is exactly the race where a client
            # cancel returns "indeterminate" rather than claiming not-executed.
            conn.execute(
                "UPDATE tasks SET state='completed', result=?, result_digest=?,"
                " delivery_failures=?, settled_at=?, updated_at=?,"
                " cancel_reason=NULL WHERE task_id=?",
                (json.dumps(result, ensure_ascii=False), digest, delivery_failures, now, now, task_id),
            )
            billing_class = "completed_ack_recovered" if delivery_failures > 0 else "completed"
            basis = (
                "service delivered; first confirmation lost in transit and recovered"
                if delivery_failures > 0
                else "service delivered; confirmation accepted on first attempt"
            )
            self._insert_billing(
                conn, task_id, row["customer_id"], worker_id, billing_class,
                row["price_cents"], basis, delivery_failures, now,
            )
            self._event(
                conn,
                task_id,
                "completed",
                {"worker_id": worker_id, "delivery_failures": delivery_failures, "billing_class": billing_class},
            )
            return {
                "task": self._row_to_task(
                    conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                ),
                "billing": self._billing_row(conn, task_id),
                "duplicate": False,
            }

    def fail(self, task_id, worker_id, lease_epoch, reason, delivery_failures=0):
        _validate_id(task_id, "task_id")
        _validate_id(worker_id, "worker_id")
        now = _now()
        with self.tx() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound("unknown task")
            if row["worker_id"] != worker_id or row["lease"] != lease_epoch:
                raise Conflict("failure does not match the active lease")
            if row["state"] == "failed":
                return {
                    "task": self._row_to_task(row),
                    "billing": self._billing_row(conn, task_id),
                    "duplicate": True,
                }
            if row["state"] not in ("running", "cancel_requested"):
                raise Conflict(f"cannot fail task in state {row['state']}")
            conn.execute(
                "UPDATE tasks SET state='failed', cancel_reason=?, settled_at=?, updated_at=?"
                " WHERE task_id=?",
                (str(reason)[:500], now, now, task_id),
            )
            self._insert_billing(
                conn, task_id, row["customer_id"], worker_id, "failed",
                0, f"execution failed: {str(reason)[:200]}", delivery_failures, now,
            )
            self._event(conn, task_id, "failed", {"worker_id": worker_id, "reason": str(reason)[:500]})
            return {
                "task": self._row_to_task(
                    conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                ),
                "billing": self._billing_row(conn, task_id),
                "duplicate": False,
            }

    # ------------------------------------------------------------ cancellation
    def request_cancel(self, task_id, customer_id, reason=None, idempotency_key=None):
        """Cancel a task, returning only once the billing boundary is settled.

        Raises :class:`Indeterminate` when a lease exists but the worker cannot
        yet be reached to say whether it finished.  Nothing is settled in that
        case, so a retried request is safe.
        """
        _validate_id(task_id, "task_id")
        _validate_id(customer_id, "customer_id")
        key = idempotency_key or ("cancel:" + task_id)
        _validate_id(key, "idempotency_key")

        with self.tx() as conn:
            prior = conn.execute(
                "SELECT * FROM cancellations WHERE request_id=?", (key,)
            ).fetchone()
            if prior is not None:
                if prior["task_id"] != task_id or prior["customer_id"] != customer_id:
                    # Reusing an idempotency key across a different task or
                    # customer would leak another caller's receipt.
                    raise Conflict("idempotency_key already used for a different request")
                task = self._row_to_task(
                    conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                )
                return {
                    "task": task,
                    "cancellation": self._cancellation_dict(prior),
                    "billing": self._billing_row(conn, task_id),
                    "replayed": True,
                }
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound("unknown task")
            if row["customer_id"] != customer_id:
                raise Conflict("task belongs to a different customer")
            state = row["state"]
            if state in ("pending", "queued"):
                # No lease was ever handed out, so the service cannot have run.
                self._settle_cancel(conn, row, key, "not_executed",
                                    "cancelled before any execution lease", reason)
                return self._finish_cancel(conn, task_id, key, row["customer_id"])
            if state in ("completed", "failed", "cancelled"):
                return self._resolve_terminal(conn, row, key)

            worker_id = row["worker_id"]
            lease_epoch = row["lease"]
            if not row["execution_started"]:
                # The worker holds a lease but never passed the begin gate, so
                # no side effect can have happened.  Settle as not-executed and
                # return success without contacting the worker at all.
                self._settle_cancel(conn, row, key, "not_executed",
                                    "lease issued but execution never started", reason)
                return self._finish_cancel(conn, task_id, key, row["customer_id"])

            if state == "running":
                conn.execute(
                    "UPDATE tasks SET state='cancel_requested', cancel_reason=?,"
                    " version=version+1, updated_at=? WHERE task_id=?",
                    (reason, _now(), task_id),
                )
                self._event(conn, task_id, "cancel_requested", {"reason": reason})

        # Ask the worker outside the ledger lock so a slow/unreachable worker
        # cannot block unrelated calls.
        verdict = self._ask_worker(task_id, worker_id, lease_epoch)
        with self.tx() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row["state"] in ("completed", "failed", "cancelled"):
                # The worker's own completion got recorded while we waited.
                return self._resolve_terminal(conn, row, key)
            if verdict is None:
                raise Indeterminate(
                    "task was running; worker unreachable, billing boundary not yet settled"
                )
            kind = verdict.get("kind")
            if kind == "not_started":
                # The ledger only reaches ``cancel_requested`` after the worker
                # passed the begin gate, so a ``not_started`` answer means the
                # worker lost its journal.  Do not downgrade that to a free
                # cancellation on a worker's word alone.
                if row["execution_started"]:
                    raise Indeterminate(
                        "worker reports not started but the ledger recorded execution;"
                        " refusing to settle without a durable journal"
                    )
                self._settle_cancel(conn, row, key, "not_executed",
                                    "worker had not started execution; lease withdrawn", reason)
            elif kind == "finished":
                # Worker already had a durable result: the service was
                # delivered, so cancel must not claim otherwise.
                now = _now()
                failures = int(verdict.get("delivery_failures") or 0)
                conn.execute(
                    "UPDATE tasks SET state='completed', result=?, result_digest=?,"
                    " delivery_failures=?, cancel_reason=NULL, settled_at=?,"
                    " updated_at=?, version=version+1 WHERE task_id=?",
                    (json.dumps(verdict.get("result"), ensure_ascii=False),
                     verdict.get("digest"), failures, now, now, task_id),
                )
                billing_class = "completed_ack_recovered" if failures > 0 else "completed"
                self._insert_billing(
                    conn, task_id, row["customer_id"], worker_id, billing_class,
                    row["price_cents"],
                    "service delivered before cancellation arrived"
                    + ("; confirmation had been lost in transit" if failures > 0 else ""),
                    failures, now,
                )
                self._event(conn, task_id, "completed_despite_cancel",
                            {"billing_class": billing_class})
                row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                return self._resolve_terminal(conn, row, key)
            elif kind == "aborted":
                self._settle_cancel(conn, row, key, "aborted_after_start",
                                    "worker aborted execution before producing a result", reason)
            elif kind == "failed":
                # The worker recorded a genuine execution failure.  The
                # cancellation is moot; settle it as a failure, not a free
                # cancellation, so the billing boundary stays honest.
                if row["state"] != "failed":
                    now = _now()
                    reason_text = str((verdict or {}).get("reason") or "worker failure")[:500]
                    conn.execute(
                        "UPDATE tasks SET state='failed', cancel_reason=?, settled_at=?,"
                        " updated_at=?, version=version+1 WHERE task_id=?",
                        (reason_text, now, now, task_id),
                    )
                    self._insert_billing(
                        conn, task_id, row["customer_id"], worker_id, "failed",
                        0, f"execution failed: {reason_text[:200]}", 0, now,
                    )
                    self._event(conn, task_id, "failed",
                                {"reason": reason_text, "via": "cancel_reconcile"})
                    row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                return self._resolve_terminal(conn, row, key)
            elif kind == "running":
                raise Indeterminate("worker still executing; cancellation not yet effective")
            else:
                raise Indeterminate(f"unknown worker verdict {kind!r}")
            return self._finish_cancel(conn, task_id, key, row["customer_id"])

    def _ask_worker(self, task_id, worker_id, lease_epoch):
        """Query a worker's durable journal about a leased task.

        Returns ``None`` when the worker cannot be reached.  A worker that no
        longer holds the task (e.g. it already delivered its result and has
        been acknowledged) reports ``not_started`` only when it truly never
        journaled a start.
        """
        if not self.worker_resolver or not worker_id:
            return None
        base = self.worker_resolver(worker_id)
        if not base:
            return None
        try:
            status, body = request_json(
                f"{base}/journal/{task_id}/status",
                method="GET",
                timeout=2.0,
                headers={"X-Lease-Epoch": str(lease_epoch)},
            )
        except TransportError:
            return None
        if status != 200 or not isinstance(body, dict):
            return None
        return body

    # -- cancellation helpers -------------------------------------------------
    def _settle_cancel(self, conn, row, key, billing_class, basis, reason):
        now = _now()
        conn.execute(
            "UPDATE tasks SET state='cancelled', cancel_reason=?, settled_at=?,"
            " updated_at=?, version=version+1 WHERE task_id=?",
            (reason, now, now, row["task_id"]),
        )
        self._insert_billing(
            conn, row["task_id"], row["customer_id"], row["worker_id"], billing_class,
            0, basis, row["delivery_failures"], now,
        )
        conn.execute(
            "INSERT INTO cancellations(request_id, task_id, customer_id, verdict,"
            " billing_class, detail, created_at) VALUES (?,?,?,?,?,?,?)",
            (key, row["task_id"], row["customer_id"], "cancelled", billing_class,
             basis, now),
        )
        self._event(conn, row["task_id"], "cancelled", {"billing_class": billing_class, "reason": reason})

    def _resolve_terminal(self, conn, row, key):
        """Record a cancellation request against a task that already ended."""
        if row["state"] == "cancelled":
            prior = conn.execute(
                "SELECT * FROM cancellations WHERE task_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (row["task_id"],),
            ).fetchone()
            verdict = "already_cancelled"
            detail = prior["detail"] if prior else "already cancelled"
            billing_class = prior["billing_class"] if prior else None
        elif row["state"] == "completed":
            verdict = "too_late_completed"
            detail = "service had already completed; billing reflects delivery"
            billing_class = self._billing_row(conn, row["task_id"])["billing_class"]
        else:
            verdict = "too_late_failed"
            detail = "task had already failed; nothing was delivered"
            billing_class = self._billing_row(conn, row["task_id"])["billing_class"]
        conn.execute(
            "INSERT OR IGNORE INTO cancellations(request_id, task_id, customer_id, verdict,"
            " billing_class, detail, created_at) VALUES (?,?,?,?,?,?,?)",
            (key, row["task_id"], row["customer_id"], verdict, billing_class, detail, _now()),
        )
        prior = conn.execute("SELECT * FROM cancellations WHERE request_id=?", (key,)).fetchone()
        return {
            "task": self._row_to_task(row),
            "cancellation": self._cancellation_dict(prior),
            "billing": self._billing_row(conn, row["task_id"]),
            "replayed": False,
        }

    def _finish_cancel(self, conn, task_id, key, customer_id):
        row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        prior = conn.execute("SELECT * FROM cancellations WHERE request_id=?", (key,)).fetchone()
        return {
            "task": self._row_to_task(row),
            "cancellation": self._cancellation_dict(prior),
            "billing": self._billing_row(conn, task_id),
            "replayed": False,
        }

    @staticmethod
    def _cancellation_dict(row):
        return {
            "request_id": row["request_id"],
            "task_id": row["task_id"],
            "verdict": row["verdict"],
            "billing_class": row["billing_class"],
            "detail": row["detail"],
            "created_at": row["created_at"],
        }

    def _billing_row(self, conn, task_id):
        row = conn.execute("SELECT * FROM billing WHERE task_id=?", (task_id,)).fetchone()
        return dict(row) if row else None

    def _insert_billing(self, conn, task_id, customer_id, worker_id, billing_class,
                        amount_cents, basis, delivery_failures, now):
        conn.execute(
            "INSERT INTO billing(task_id, customer_id, worker_id, billing_class,"
            " amount_cents, currency, basis, delivery_failures, settled_at)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (task_id, customer_id, worker_id, billing_class, amount_cents, CURRENCY,
             basis, delivery_failures, now),
        )


class Indeterminate(Exception):
    """The billing boundary cannot be decided yet; nothing was settled."""


def _digest(result):
    import hashlib
    raw = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _expiry(now_iso):
    from datetime import datetime, timedelta
    base = datetime.fromisoformat(now_iso)
    return (base + timedelta(seconds=LEASE_SECONDS)).isoformat(timespec="milliseconds")
