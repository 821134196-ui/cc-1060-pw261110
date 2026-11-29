"""Concurrency and multi-customer isolation tests."""

from __future__ import annotations

from .harness import Harness


class MultiCustomerTests(Harness):
    def test_one_worker_serves_two_customers_without_cross_billing(self):
        w = self.add_worker()
        for i in range(6):
            customer = "A" if i % 2 == 0 else "B"
            self.submit(customer, f"{customer}-{i}", payload={"i": i}, price_cents=100 + i)

        # Run the worker until every task is settled.
        for _ in range(10):
            if w.claim_and_run() is None:
                break

        tasks = self.get_task("A-0")
        self.assertEqual(tasks["task"]["customer_id"], "A")
        rows = self.billing_rows()
        self.assertEqual(len(rows), 6)
        for row in rows:
            expected_customer = "A" if row["task_id"].startswith("A-") else "B"
            self.assertEqual(row["customer_id"], expected_customer)
            self.assertEqual(row["billing_class"], "completed")

        only_a = self.billing_rows("A")
        self.assertEqual({r["customer_id"] for r in only_a}, {"A"})
        self.assertEqual(len(only_a), 3)

    def test_concurrent_claims_never_lease_a_task_twice(self):
        w1 = self.add_worker("worker-1")
        w2 = self.add_worker("worker-2")
        self.submit("A", "t1", price_cents=100)
        tasks = [self.store.acquire_lease("worker-1"), self.store.acquire_lease("worker-2")]
        leased = [t for t in tasks if t is not None]
        self.assertEqual(len(leased), 1)
        self.assertEqual(leased[0]["task_id"], "t1")

    def test_cancelled_task_is_not_leased(self):
        w = self.add_worker()
        self.submit("A", "t1", price_cents=100)
        self.cancel("t1", "A")
        self.assertIsNone(w.claim())
        self.assertEqual(self.get_task("t1")["task"]["state"], "cancelled")

    def test_payload_is_not_shared_between_customers(self):
        w = self.add_worker()
        self.submit("A", "a1", payload={"secret": "A-only"}, price_cents=100)
        self.submit("B", "b1", payload={"secret": "B-only"}, price_cents=100)
        w.claim_and_run()
        w.claim_and_run()
        a = self.get_task("a1")["task"]
        b = self.get_task("b1")["task"]
        self.assertEqual(a["result"]["echo"]["secret"], "A-only")
        self.assertEqual(b["result"]["echo"]["secret"], "B-only")


class ConcurrentCancelTests(Harness):
    def test_concurrent_cancels_of_a_queued_task_settle_once(self):
        import threading
        from pointwise.httputil import request_json
        self.submit("A", "t1", price_cents=100)
        results = []

        def shoot(i):
            status, body = request_json(
                f"{self.ledger.base_url}/tasks/t1/cancel",
                method="POST",
                body={"customer_id": "A", "idempotency_key": f"k{i}"},
            )
            results.append((status, body["cancellation"]["verdict"]))

        threads = [threading.Thread(target=shoot, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertTrue(all(s == 200 for s, _ in results), results)
        self.assertEqual(len(self.billing_rows()), 1)
        self.assertEqual(self.get_task("t1")["billing"]["amount_cents"], 0)

    def test_concurrent_cancels_while_running_are_all_indeterminate(self):
        import threading
        import time
        from pointwise.httputil import request_json
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 0.6}, price_cents=100)
        run = threading.Thread(target=w.claim_and_run, daemon=True)
        run.start()
        deadline = time.time() + 5
        while time.time() < deadline:
            if self.get_task("t1")["task"]["execution_started"]:
                break
            time.sleep(0.01)
        results = []

        def shoot(i):
            status, body = request_json(
                f"{self.ledger.base_url}/tasks/t1/cancel",
                method="POST",
                body={"customer_id": "A", "idempotency_key": f"r{i}"},
            )
            results.append(status)

        threads = [threading.Thread(target=shoot, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        run.join(timeout=10)
        self.assertTrue(all(s == 202 for s in results), results)
        self.assertEqual(len(self.billing_rows()), 1)
        self.assertEqual(self.get_task("t1")["billing"]["billing_class"], "completed")


class CancelCompleteRaceTests(Harness):
    def test_interleaved_cancel_and_completion_never_violates_billing(self):
        import threading
        import time
        from pointwise.httputil import request_json
        w = self.add_worker()
        self.submit("A", "t1", payload={"sleep": 0.05}, price_cents=100)
        run = threading.Thread(target=w.claim_and_run, daemon=True)
        run.start()
        time.sleep(0.01)
        request_json(
            f"{self.ledger.base_url}/tasks/t1/cancel",
            method="POST",
            body={"customer_id": "A"},
        )
        run.join(timeout=10)
        task = self.get_task("t1")
        rows = self.billing_rows()
        self.assertEqual(len(rows), 1, rows)
        if task["task"]["state"] == "completed":
            self.assertEqual(rows[0]["amount_cents"], 100)
            self.assertIn(rows[0]["billing_class"], ("completed", "completed_ack_recovered"))
        else:
            self.assertEqual(task["task"]["state"], "cancelled")
            self.assertEqual(rows[0]["amount_cents"], 0)
            self.assertIn(rows[0]["billing_class"], ("not_executed", "aborted_after_start"))
