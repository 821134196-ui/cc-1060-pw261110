"""Behavioural tests for the cancellation / billing boundary."""

from __future__ import annotations

import threading
import time

from pointwise.httputil import request_json

from .harness import Harness


class SubmissionTests(Harness):
    def test_submit_is_idempotent_per_customer(self):
        self.submit("A", "t1", price_cents=100)
        status, body = request_json(
            f"{self.ledger.base_url}/tasks",
            method="POST",
            body={"customer_id": "A", "task_id": "t1", "payload": {}, "price_cents": 100},
        )
        self.assertEqual(status, 201)
        self.assertEqual(body["task"]["task_id"], "t1")

    def test_task_id_cannot_be_reused_across_customers(self):
        self.submit("A", "t1", price_cents=100)
        status, body = request_json(
            f"{self.ledger.base_url}/tasks",
            method="POST",
            body={"customer_id": "B", "task_id": "t1", "payload": {}, "price_cents": 100},
        )
        self.assertEqual(status, 409)


class PendingCancellationTests(Harness):
    def test_cancel_before_lease_is_not_executed_and_billed_zero(self):
        self.submit("A", "t1", price_cents=500)
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200)
        self.assertEqual(body["task"]["state"], "cancelled")
        self.assertEqual(body["cancellation"]["billing_class"], "not_executed")
        self.assertEqual(body["billing"]["amount_cents"], 0)

    def test_cancel_is_returned_only_after_billing_is_settled(self):
        self.submit("A", "t1", price_cents=500)
        status, body = self.cancel("t1", "A")
        # The response embeds the settled row, not a placeholder.
        self.assertIsNotNone(body["billing"])
        self.assertIsNotNone(body["billing"]["settled_at"])
        self.assertEqual(self.get_task("t1")["billing"]["billing_class"], "not_executed")

    def test_cancelling_one_customer_does_not_touch_another(self):
        # Same worker machine serves both customers.
        self.submit("A", "a1", price_cents=100)
        self.submit("B", "b1", price_cents=200)
        self.cancel("b1", "B")
        self.assertEqual(self.get_task("a1")["task"]["state"], "pending")
        self.assertEqual(self.get_task("a1")["task"]["customer_id"], "A")
        self.assertIsNone(self.get_task("a1")["billing"])

    def test_cannot_cancel_another_customers_task(self):
        self.submit("A", "a1", price_cents=100)
        status, body = self.cancel("a1", "B")
        self.assertEqual(status, 409)
        self.assertEqual(self.get_task("a1")["task"]["state"], "pending")


class RunningCancellationTests(Harness):
    def test_cancel_while_running_and_live_is_indeterminate_then_completes(self):
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 0.8}, price_cents=300)
        t = threading.Thread(target=w.claim_and_run, daemon=True)
        t.start()
        self._wait_started("t1")
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 202, body)
        self.assertEqual(body["cancellation"]["verdict"], "indeterminate")
        # Nothing settled while indeterminate.
        self.assertIsNone(body["billing"])
        t.join(timeout=10)
        self.assertEqual(self.get_task("t1")["task"]["state"], "completed")
        self.assertEqual(self.get_task("t1")["billing"]["amount_cents"], 300)

    def test_repeated_indeterminate_cancel_is_stable(self):
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 0.8}, price_cents=300)
        t = threading.Thread(target=w.claim_and_run, daemon=True)
        t.start()
        self._wait_started("t1")
        for _ in range(3):
            status, body = self.cancel("t1", "A")
            self.assertEqual(status, 202)
            self.assertIsNone(body["billing"])
        t.join(timeout=10)

    def test_cancel_after_begin_and_worker_gone_is_indeterminate(self):
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 2.0}, price_cents=300)
        t = threading.Thread(target=w.claim_and_run, daemon=True)
        t.start()
        self._wait_started("t1")
        w.stop()  # worker unreachable
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 202, body)
        self.assertIsNone(body["billing"])
        # The ledger did not guess not_executed.
        self.assertEqual(self.get_task("t1")["task"]["state"], "cancel_requested")
        t.join(timeout=15)

    def test_cancel_after_lease_before_begin_settles_not_executed(self):
        # Lease is held but the worker has not passed the gate (no side effect).
        self.submit("A", "t1", price_cents=300)
        task = self.store.acquire_lease("worker-1")
        self.assertEqual(task["task_id"], "t1")
        self.assertFalse(task["execution_started"])
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200)
        self.assertEqual(body["cancellation"]["billing_class"], "not_executed")
        self.assertEqual(body["billing"]["amount_cents"], 0)

    def _wait_state(self, task_id, state, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.get_task(task_id)["task"]["state"] == state:
                return
            time.sleep(0.02)
        self.fail(f"task {task_id} never reached {state}")

    def _wait_started(self, task_id, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.get_task(task_id)["task"]["execution_started"]:
                return
            time.sleep(0.02)
        self.fail(f"task {task_id} never passed the begin gate")


class LostConfirmationTests(Harness):
    def test_first_confirmation_lost_bills_completed_ack_recovered_once(self):
        w = self.add_worker()
        w.drop_completion_responses = 1
        self.submit("A", "t1", payload={"echo": 1}, price_cents=400)
        result = w.claim_and_run()
        self.assertEqual(result["outcome"], "completed")
        self.assertGreaterEqual(result["delivery_failures"], 1)
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["billing_class"], "completed_ack_recovered")
        self.assertEqual(row["amount_cents"], 400)
        self.assertGreaterEqual(row["delivery_failures"], 1)

    def test_lost_confirmation_billed_exactly_once(self):
        w = self.add_worker()
        w.drop_completion_responses = 2
        self.submit("A", "t1", price_cents=250)
        w.claim_and_run()
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(row_amount(rows), 250)

    def test_duplicate_completion_does_not_double_bill(self):
        w = self.add_worker()
        w.drop_completion_responses = 1
        self.submit("A", "t1", payload={"echo": "x"}, price_cents=100)
        first = w.claim_and_run()
        self.assertEqual(first["outcome"], "completed")
        status, body = request_json(
            f"{self.ledger.base_url}/workers/worker-1/complete",
            method="POST",
            body={"task_id": "t1", "lease_epoch": 1, "result": first["result"]
                  if "result" in first else None, "delivery_failures": 1},
        )
        # The exact payload is not echoed back in the response, so replay via
        # the worker's own spool: reset the row to done and flush.
        w._journal("t1", "done", delivery_failures=1)
        w.flush()
        self.assertEqual(len(self.billing_rows()), 1)
        self.assertEqual(self.get_task("t1")["billing"]["amount_cents"], 100)


def row_amount(rows):
    return sum(r["amount_cents"] for r in rows)
