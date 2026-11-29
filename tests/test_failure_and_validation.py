"""Failure paths and input validation."""

from __future__ import annotations

from .harness import Harness


class FailureTests(Harness):
    def test_execution_failure_is_billed_zero_and_cancel_is_too_late(self):
        w = self.add_worker()
        self.submit("A", "t1", payload={"fail": True, "fail_reason": "boom"}, price_cents=500)
        run = w.claim_and_run()
        self.assertEqual(run["outcome"], "failed")
        task = self.get_task("t1")
        self.assertEqual(task["task"]["state"], "failed")
        self.assertEqual(task["billing"]["billing_class"], "failed")
        self.assertEqual(task["billing"]["amount_cents"], 0)
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200)
        self.assertEqual(body["cancellation"]["verdict"], "too_late_failed")
        self.assertEqual(len(self.billing_rows()), 1)

    def test_cancel_requested_then_worker_fails_settles_failed(self):
        # The cancel marks the task cancel_requested and asks the worker; if the
        # worker's journal says it genuinely failed, the ledger settles a
        # failure rather than a free cancellation.
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 0.6, "fail": True}, price_cents=500)
        import threading, time
        t = threading.Thread(target=w.claim_and_run, daemon=True)
        t.start()
        self._wait_started("t1")
        # Stop the worker's HTTP listener but leave the journal row as running;
        # simulate a worker whose journal ultimately records a failure.
        w._journal("t1", "failed", note="execution error: simulated")
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["task"]["state"], "failed")
        self.assertEqual(body["billing"]["billing_class"], "failed")
        t.join(timeout=10)

    def _wait_started(self, task_id, timeout=5.0):
        import time
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.get_task(task_id)["task"]["execution_started"]:
                return
            time.sleep(0.02)
        self.fail("never started")


class ValidationTests(Harness):
    def test_negative_price_rejected(self):
        import json, urllib.error, urllib.request
        req = urllib.request.Request(
            f"{self.ledger.base_url}/tasks",
            data=json.dumps({"customer_id": "A", "price_cents": -1}).encode(),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req, timeout=2)
        self.assertEqual(ctx.exception.code, 400)

    def test_invalid_task_id_rejected(self):
        import json, urllib.error, urllib.request
        req = urllib.request.Request(
            f"{self.ledger.base_url}/tasks",
            data=json.dumps({"customer_id": "A", "task_id": "has space"}).encode(),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req, timeout=2)
        self.assertEqual(ctx.exception.code, 400)

    def test_completion_with_wrong_lease_epoch_conflicts(self):
        w = self.add_worker()
        from pointwise.httputil import request_json
        self.submit("A", "t1", price_cents=100)
        task = w.claim()
        status, body = request_json(
            f"{self.ledger.base_url}/workers/worker-1/complete",
            method="POST",
            body={"task_id": "t1", "lease_epoch": 99, "result": {}},
        )
        self.assertEqual(status, 409, body)
        self.assertIsNone(self.get_task("t1")["billing"])


class LostJournalTests(Harness):
    def test_ledger_distrusts_worker_claiming_not_started_after_execution(self):
        # The ledger recorded execution_started; a worker that lost its journal
        # and answers not_started must not downgrade the cancel to a free one.
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 0.6}, price_cents=300)
        import threading, time
        run = threading.Thread(target=w.claim_and_run, daemon=True)
        run.start()
        deadline = time.time() + 5
        while time.time() < deadline and not self.get_task("t1")["task"]["execution_started"]:
            time.sleep(0.01)
        self.assertTrue(self.get_task("t1")["task"]["execution_started"])
        # Wipe the worker journal, simulating data loss.
        with w._lock:
            w._conn.execute("DELETE FROM journal WHERE task_id='t1'")
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 202, body)
        self.assertEqual(body["cancellation"]["verdict"], "indeterminate")
        self.assertIsNone(body["billing"])
        run.join(timeout=10)
