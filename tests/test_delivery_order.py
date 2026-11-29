"""Tests for the exact ordering described in the brief:

client receives the cancel receipt first, worker restarts later and delivers
an old result, then repeated requests must agree on external state and the
billing boundary.
"""

from __future__ import annotations

from .harness import Harness


class ReceiptBeforeRedeliveryTests(Harness):
    def test_indeterminate_receipt_then_old_result_bills_delivery(self):
        w = self.add_worker()
        w.max_delivery_attempts = 1
        w.drop_completion_requests = 1
        self.submit("A", "t1", payload={"echo": "old"}, price_cents=400)

        run = w.claim_and_run()
        self.assertEqual(run["outcome"], "spooled")
        self.assertEqual(run["delivery_failures"], 1)
        self.assertIsNone(self.get_task("t1")["billing"])

        # Worker is gone.  Cancel must not claim not_executed.
        w.close()
        self.workers.pop("worker-1")
        status, receipt = self.cancel("t1", "A")
        self.assertEqual(status, 202, receipt)
        self.assertEqual(receipt["cancellation"]["verdict"], "indeterminate")
        self.assertIsNone(receipt["billing"])

        # Worker restarts, re-delivers, and the delivery is billed.
        w2 = self.restart_worker()
        summary = w2.recover_and_flush()
        self.assertEqual(summary["flushed"][0]["outcome"], "completed")
        task = self.get_task("t1")
        self.assertEqual(task["task"]["state"], "completed")
        self.assertEqual(task["billing"]["billing_class"], "completed_ack_recovered")
        self.assertEqual(task["billing"]["amount_cents"], 400)

        # Repeating the cancel is consistent and does not double bill.
        for _ in range(3):
            status, again = self.cancel("t1", "A", key="k1")
            self.assertEqual(status, 200)
            self.assertEqual(again["cancellation"]["verdict"], "too_late_completed")
            self.assertEqual(again["billing"]["amount_cents"], 400)
        self.assertEqual(len(self.billing_rows()), 1)

    def test_old_result_delivered_after_cancel_never_marks_not_executed(self):
        w = self.add_worker()
        w.max_delivery_attempts = 1
        w.drop_completion_requests = 1
        self.submit("A", "t1", price_cents=100)
        w.claim_and_run()
        w.close()
        self.workers.pop("worker-1")

        # A distinct idempotency key: the ledger must still not settle a
        # cancellation because execution had started.
        status, receipt = self.cancel("t1", "A", key="first-cancel")
        self.assertEqual(status, 202)
        self.assertIsNone(receipt["billing"])

        w2 = self.restart_worker()
        w2.recover_and_flush()
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["billing_class"], "completed_ack_recovered")

    def test_late_old_result_for_never_started_task_is_rejected(self):
        # The worker leased the task but never passed the gate; cancel settles
        # not_executed.  If the (stale) worker then tries to deliver, the
        # ledger must reject it as a stale lease and bill nothing extra.
        w = self.add_worker()
        self.submit("A", "t1", price_cents=100)
        task = w.claim()
        # Lease is held, execution not started.
        status, body = self.cancel("t1", "A")
        self.assertEqual(status, 200)
        self.assertEqual(body["cancellation"]["billing_class"], "not_executed")

        # Now the worker, unaware, tries to run the already-cancelled task.
        run = w.execute(task, deliver=True)
        self.assertIn(run["outcome"], ("not_started", "rejected"), run)
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["billing_class"], "not_executed")
        self.assertEqual(rows[0]["amount_cents"], 0)
        self.assertEqual(self.journal_state(w, "t1"), "aborted")

    @staticmethod
    def journal_state(worker, task_id):
        rows = worker.journal(task_id)
        return rows[0]["state"] if rows else None
