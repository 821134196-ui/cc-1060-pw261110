"""HTTP control-plane API for the ledger."""

from __future__ import annotations

import argparse
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .store import Indeterminate, LedgerStore
from .ledger import BadRequest, Conflict, NotFound


class ApiError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


class LedgerServer:
    def __init__(self, store, worker_resolver=None, host="127.0.0.1", port=0):
        self.store = store
        self.store.worker_resolver = worker_resolver
        self.host = host
        self.port = port
        self._httpd = None
        self._thread = None
        self._inflight = {"running": [], "queued": []}

    # ------------------------------------------------------------- lifecycle
    def start(self):
        handler = _make_handler(self)
        self._httpd = ThreadingHTTPServer((self.host, self.port), handler)
        self._httpd.daemon_threads = True
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self._thread.start()
        return self

    def stop(self):
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
    @property
    def base_url(self):
        return f"http://{self.host}:{self.port}"

    # ------------------------------------------------------------ dispatch
    def dispatch(self, method, path, query, body, headers):
        parts = [p for p in path.split("/") if p]
        if not parts:
            raise ApiError(404, "not_found", "no such route")
        head = parts[0]
        if head == "health" and method == "GET":
            return 200, {"status": "ok"}
        if head == "tasks":
            return self._tasks(method, parts, query, body)
        if head == "workers":
            return self._workers(method, parts, body)
        if head == "billing" and method == "GET":
            customer = _q(query, "customer_id")
            return 200, {"billing": self.store.list_billing(customer)}
        if head == "cancellations" and method == "POST":
            return self._cancel(body, headers)
        if head == "events" and method == "GET":
            return 200, {"events": self.store.events(_q(query, "task_id"))}
        raise ApiError(404, "not_found", "no such route")

    def _tasks(self, method, parts, query, body):
        if method == "POST" and len(parts) == 1:
            if not isinstance(body, dict):
                raise ApiError(400, "bad_request", "body must be a JSON object")
            task = self.store.submit(
                body.get("customer_id"),
                task_id=body.get("task_id"),
                payload=body.get("payload"),
                price_cents=body.get("price_cents", 0),
            )
            return 201, {"task": task, "billing": self.store.billing_of(task["task_id"])}
        if method == "GET" and len(parts) == 1:
            return 200, {"tasks": self.store.list_tasks(_q(query, "customer_id"))}
        if method == "GET" and len(parts) == 2:
            task_id = parts[1]
            task = self.store.get_task(task_id)
            return 200, {"task": task, "billing": self.store.billing_of(task_id)}
        if method == "POST" and len(parts) == 3 and parts[2] == "cancel":
            return self._cancel(body, {}, task_id=parts[1])
        if method == "GET" and len(parts) == 3 and parts[2] == "events":
            return 200, {"events": self.store.events(parts[1])}
        raise ApiError(404, "not_found", "no such route")

    def _cancel(self, body, headers, task_id=None):
        if not isinstance(body, dict):
            raise ApiError(400, "bad_request", "body must be a JSON object")
        task_id = task_id or body.get("task_id")
        if not task_id:
            raise ApiError(400, "bad_request", "task_id is required")
        try:
            outcome = self.store.request_cancel(
                task_id,
                body.get("customer_id"),
                reason=body.get("reason"),
                idempotency_key=body.get("idempotency_key"),
            )
        except Indeterminate as exc:
            task = self.store.get_task(task_id)
            return 202, {
                "task": task,
                "cancellation": {"verdict": "indeterminate", "detail": str(exc)},
                "billing": self.store.billing_of(task_id),
            }
        return 200, outcome

    def _workers(self, method, parts, body):
        if method == "POST" and len(parts) == 3:
            worker_id, action = parts[1], parts[2]
            if action == "lease":
                task = self.store.acquire_lease(worker_id)
                if task is None:
                    return 204, None
                return 200, {"task": task}
            if not isinstance(body, dict):
                raise ApiError(400, "bad_request", "body must be a JSON object")
            task_id = body.get("task_id")
            if not task_id:
                raise ApiError(400, "bad_request", "task_id is required")
            epoch = body.get("lease_epoch")
            try:
                if action == "begin":
                    result = self.store.begin_execution(task_id, worker_id, epoch)
                    return 200, result
                if action == "complete":
                    return 200, self.store.complete(
                        task_id, worker_id, epoch, body.get("result"),
                        body.get("delivery_failures", 0),
                    )
                if action == "fail":
                    return 200, self.store.fail(
                        task_id, worker_id, epoch, body.get("reason", "worker failure"),
                        body.get("delivery_failures", 0),
                    )
                if action == "renew":
                    ok = self.store.renew_lease(task_id, worker_id, epoch)
                    return (200 if ok else 409), {"renewed": ok}
            except Indeterminate as exc:  # pragma: no cover - defensive
                return 202, {"verdict": "indeterminate", "detail": str(exc)}
        raise ApiError(404, "not_found", "no such route")


def _q(query, key):
    vals = query.get(key)
    return vals[0] if vals else None


def _make_handler(server):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "pointwise-ledger/1.0"

        def log_message(self, fmt, *args):  # keep test output quiet
            pass

        def _read_body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if not length:
                return None
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                raise ApiError(400, "bad_request", "invalid JSON body")

        def _write(self, status, payload):
            raw = b""
            if payload is not None:
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            if payload is not None:
                self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            if raw:
                self.wfile.write(raw)

        def _handle(self, method):
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            try:
                body = self._read_body()
                status, payload = server.dispatch(method, parsed.path, query, body, self.headers)
                self._write(status, payload)
            except ApiError as exc:
                self._write(exc.status, {"error": exc.code, "message": exc.message})
            except BadRequest as exc:
                self._write(400, {"error": "bad_request", "message": str(exc)})
            except NotFound as exc:
                self._write(404, {"error": "not_found", "message": str(exc)})
            except Conflict as exc:
                self._write(409, {"error": "conflict", "message": str(exc)})
            except Exception as exc:  # pragma: no cover - surfaced to tests
                self._write(500, {"error": "internal", "message": repr(exc)})

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

        do_PUT = do_POST
        do_DELETE = do_POST

    return Handler


def build_arg_parser():
    p = argparse.ArgumentParser(description="pointwise ledger API")
    p.add_argument("--db", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument(
        "--worker",
        action="append",
        default=[],
        metavar="ID=URL",
        help="worker registration used when reconciling cancellations",
    )
    return p


def main(argv=None):
    args = build_arg_parser().parse_args(argv)
    registry = {}
    for item in args.worker:
        if "=" not in item:
            raise SystemExit(f"--worker expects ID=URL, got {item!r}")
        wid, url = item.split("=", 1)
        registry[wid] = url.rstrip("/")

    store = LedgerStore(args.db, worker_resolver=registry.get)
    server = LedgerServer(store, host=args.host, port=args.port)
    server.port = args.port
    server.start()
    print(json.dumps({"ledger": server.base_url, "db": args.db}), flush=True)
    try:
        while True:
            threading.Event().wait(1)
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
        store.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
