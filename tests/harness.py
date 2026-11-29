"""Shared harness: in-process ledger + N workers over real HTTP."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest

from pointwise.api import LedgerServer
from pointwise.httputil import request_json
from pointwise.store import LedgerStore
from pointwise.worker import Worker


class Harness(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pointwise-test-")
        self.ledger_db = os.path.join(self.tmp, "ledger.sqlite3")
        self.store = LedgerStore(self.ledger_db)
        self.workers = {}
        self.ledger = LedgerServer(self.store)
        self.workers_base = {}
        self.store.worker_resolver = self._resolve
        self.ledger.start()

    def tearDown(self):
        for w in self.workers.values():
            w.close()
        self.ledger.stop()
        self.store.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _resolve(self, worker_id):
        w = self.workers.get(worker_id)
        if w is None:
            return None
        return w.base_url

    # ------------------------------------------------------------------ setup
    def add_worker(self, worker_id="worker-1"):
        db = os.path.join(self.tmp, f"{worker_id}.sqlite3")
        w = Worker(worker_id, self.ledger.base_url, db)
        w.start()
        self.workers[worker_id] = w
        return w

    def restart_worker(self, worker_id="worker-1"):
        old = self.workers.get(worker_id)
        if old is not None:
            old.close()
            db = old.db_path
        else:
            db = os.path.join(self.tmp, f"{worker_id}.sqlite3")
        w = Worker(worker_id, self.ledger.base_url, db)
        w.start()
        self.workers[worker_id] = w
        return w

    def restart_ledger(self):
        self.ledger.stop()
        self.store.close()
        self.store = LedgerStore(self.ledger_db)
        self.store.worker_resolver = self._resolve
        self.ledger = LedgerServer(self.store).start()
        for w in self.workers.values():
            w.ledger_url = self.ledger.base_url
        return self.ledger

    # ------------------------------------------------------------------- api
    def submit(self, customer_id, task_id, payload=None, price_cents=0):
        status, body = request_json(
            f"{self.ledger.base_url}/tasks",
            method="POST",
            body={
                "customer_id": customer_id,
                "task_id": task_id,
                "payload": payload or {},
                "price_cents": price_cents,
            },
        )
        self.assertEqual(status, 201, body)
        return body["task"]

    def cancel(self, task_id, customer_id, reason=None, key=None):
        body = {"customer_id": customer_id, "reason": reason}
        if key:
            body["idempotency_key"] = key
        return request_json(
            f"{self.ledger.base_url}/tasks/{task_id}/cancel", method="POST", body=body
        )

    def get_task(self, task_id):
        status, body = request_json(f"{self.ledger.base_url}/tasks/{task_id}")
        self.assertEqual(status, 200, body)
        return body

    def billing_rows(self, customer_id=None):
        suffix = f"?customer_id={customer_id}" if customer_id else ""
        status, body = request_json(f"{self.ledger.base_url}/billing{suffix}")
        self.assertEqual(status, 200, body)
        return body["billing"]

    def worker_status(self, worker, task_id, epoch=None):
        headers = {"X-Lease-Epoch": str(epoch)} if epoch is not None else None
        return request_json(f"{worker.base_url}/journal/{task_id}/status",
                            headers=headers)[1]
