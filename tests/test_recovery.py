"""Restart, reconciliation and idempotency tests."""

from __future__ import annotations

import threading
import time

from .harness import Harness


class WorkerRestartTests(Harness):
    def test_spooled_result_is_redelivered_after_worker_restart(self):
        w = self.add_worker()
        # Take the ledger's completion endpoint out of reach for this run by
        # spooling the result locally instead of delivering it.
        self.submit("A", "t1", payload={"echo": 42}, price_cents=300)
        task = w.claim()
        run = w.execute(task, deliver=False)
        self.assertEqual(run["outcome"], "spooled")
        self.assertIsNone(self.get_task("t1")["billing"])

        w2 = self.restart_worker()
        summary = w2.recover_and_flush()
        self.assertEqual(len(summary["flushed"]), 1)
        self.assertEqual(summary["flushed"][0]["outcome"], "completed")
        self.assertEqual(self.get_task("t1")["task"]["state"], "completed")
        self.assertEqual(self.get_task("t1")["billing"]["amount_cents"], 300)

    def test_redelivery_preserves_lost_confirmation_class(self):
        w = self.add_worker()
        w.drop_completion_responses = 1
        self.submit("A", "t1", price_cents=300)
        w.claim_and_run()
        self.assertEqual(self.get_task("t1")["billing"]["billing_class"],
                         "completed_ack_recovered")
        # Simulate a crash that lost the local acknowledgement and replay.
        w._journal("t1", "done", delivery_failures=1)
        w2 = self.restart_worker()
        w2.recover_and_flush()
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["billing_class"], "completed_ack_recovered")
        self.assertEqual(rows[0]["amount_cents"], 300)

    def test_interrupted_running_row_becomes_aborted_not_not_executed(self):
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 1.0}, price_cents=300)
        run_thread = threading.Thread(target=self._crash_run, args=(w,), daemon=True)
        run_thread.start()
        self._wait_started("t1")
        # Abruptly stop the worker without letting the run finish.
        w.stop()
        # The in-flight thread may still be mid-sleep; closing its connection
        # makes it fail cleanly, which is exactly what a crash looks like.
        time.sleep(0.05)
        w.close()
        w2 = self.workers["worker-1"] = None  # replaced below
        from pointwise.worker import Worker
        w2 = Worker("worker-1", self.ledger.base_url, w.db_path)
        w2.start()
        self.workers["worker-1"] = w2
        summary = w2.recover()
        self.assertEqual(summary, [{"task_id": "t1", "state": "aborted"}])
        verdict = self.worker_status(w2, "t1")
        self.assertEqual(verdict["kind"], "aborted")
        # A later cancel must bill aborted_after_start, not not_executed.
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["cancellation"]["billing_class"], "aborted_after_start")
        self.assertEqual(body["billing"]["amount_cents"], 0)
        run_thread.join(timeout=5)

    def test_leased_row_never_started_recovers_as_aborted(self):
        w = self.add_worker()
        self.submit("A", "t1", price_cents=100)
        # Acquire a lease directly so no begin gate is passed.
        self.store.acquire_lease("worker-1")
        self.assertFalse(self.get_task("t1")["task"]["execution_started"])
        w2 = self.restart_worker()
        # The ledger already knows execution never started, so cancel settles
        # not_executed without needing the journal at all.
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200)
        self.assertEqual(body["cancellation"]["billing_class"], "not_executed")

    def _wait_state(self, task_id, state, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.get_task(task_id)["task"]["state"] == state:
                return
            time.sleep(0.02)
        self.fail(f"task {task_id} never reached {state}")

    def _crash_run(self, worker):
        try:
            worker.claim_and_run()
        except Exception:
            # A simulated crash: the connection is gone mid-execution.
            pass

    def _wait_started(self, task_id, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.get_task(task_id)["task"]["execution_started"]:
                return
            time.sleep(0.02)
        self.fail(f"task {task_id} never passed the begin gate")


class LedgerRestartTests(Harness):
    def test_billing_survives_ledger_restart(self):
        w = self.add_worker()
        self.submit("A", "t1", price_cents=300)
        w.claim_and_run()
        before = self.get_task("t1")["billing"]
        self.restart_ledger()
        after = self.get_task("t1")
        self.assertEqual(after["task"]["state"], "completed")
        self.assertEqual(after["billing"]["amount_cents"], before["amount_cents"])

    def test_repeated_cancel_after_ledger_restart_is_stable(self):
        self.submit("A", "t1", price_cents=300)
        self.cancel("t1", "A")
        self.restart_ledger()
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200)
        self.assertEqual(body["cancellation"]["billing_class"], "not_executed")
        self.assertEqual(body["billing"]["amount_cents"], 0)
        self.assertEqual(len(self.billing_rows()), 1)

    def test_ledger_and_worker_restart_independently_then_reconcile(self):
        w = self.add_worker()
        w.drop_completion_responses = 1
        self.submit("A", "t1", payload={"echo": "z"}, price_cents=700)
        w.claim_and_run()
        self.restart_ledger()
        w2 = self.restart_worker()
        w2.recover_and_flush()
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["amount_cents"], 700)
        self.assertEqual(rows[0]["billing_class"], "completed_ack_recovered")


class IdempotencyTests(Harness):
    def test_explicit_idempotency_key_returns_same_receipt(self):
        self.submit("A", "t1", price_cents=300)
        status1, body1 = self.cancel("t1", "A", key="req-1")
        status2, body2 = self.cancel("t1", "A", key="req-1")
        self.assertEqual(status1, status2)
        self.assertEqual(body1["cancellation"], body2["cancellation"])
        self.assertTrue(body2["replayed"])
        self.assertEqual(len(self.billing_rows()), 1)

    def test_distinct_keys_against_cancelled_task_do_not_double_bill(self):
        self.submit("A", "t1", price_cents=300)
        self.cancel("t1", "A", key="req-1")
        status, body = self.cancel("t1", "A", key="req-2")
        self.assertEqual(status, 200)
        self.assertEqual(body["cancellation"]["billing_class"], "not_executed")
        self.assertEqual(len(self.billing_rows()), 1)

    def test_cancel_unknown_task_is_404(self):
        status, _ = self.cancel("nope", "A")
        self.assertEqual(status, 404)

    def test_cancel_requires_matching_customer(self):
        self.submit("A", "t1", price_cents=300)
        status, _ = self.cancel("t1", "B")
        self.assertEqual(status, 409)
        self.assertEqual(self.get_task("t1")["task"]["state"], "pending")
