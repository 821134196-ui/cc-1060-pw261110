"""End-to-end settlement demonstration.

Scenario (mirrors the brief, in the brief's order):

1. Two customers submit tasks to the same worker machine.
2. A still-queued task is cancelled: the receipt handed back already carries
   the durable ``not_executed`` settlement (zero bytes billed).
3. A second task runs to completion on the worker, but the *first*
   confirmation of that result is lost in transit, so the worker keeps the
   result spooled and the ledger has not been told.  The worker then goes down.

   The client now asks to cancel.  Because execution had already started, the
   ledger refuses to guess: it returns a 202 ``indeterminate`` receipt and
   settles nothing.  This is the receipt the client sees first.

4. The worker restarts, recovers its journal and re-delivers the old result.
   The ledger accepts it exactly once and classifies the billing as
   ``completed_ack_recovered`` -- the bytes were delivered and the confirmation
   had merely been lost, so this is not a free cancellation.

5. Repeating the cancel request returns the same external state and the same
   single billing row.  The ledger and the worker can each be restarted
   independently; the assertions at the end check the billing boundary holds.

Run with ``python -m pointwise demo [WORKDIR]``.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile

from .api import LedgerServer
from .httputil import request_json
from .store import LedgerStore
from .worker import Worker


def _pp(label, value):
    print(f"\n### {label}")
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def run_demo(workdir=None, verbose=True):
    workdir = workdir or tempfile.mkdtemp(prefix="pointwise-demo-")
    os.makedirs(workdir, exist_ok=True)
    ledger_db = os.path.join(workdir, "ledger.sqlite3")
    worker_db = os.path.join(workdir, "worker-1.sqlite3")

    # The resolver is a closure over a mutable holder so that a worker restart
    # (which binds a new port) is visible to the ledger immediately.
    workers = {}

    def resolve(worker_id):
        w = workers.get(worker_id)
        return w.base_url if w else None

    store = LedgerStore(ledger_db)
    store.worker_resolver = resolve
    ledger = LedgerServer(store).start()

    workers["worker-1"] = Worker("worker-1", ledger.base_url, worker_db).start()
    worker = workers["worker-1"]

    report = {}
    try:
        # -- 1. two customers, one shared worker machine ---------------------
        a = _submit(ledger, "customer-A", "a-run", {"compute": 7}, 400)
        b = _submit(ledger, "customer-B", "b-queued", {"compute": 9}, 900)
        report["submitted"] = {"customer-A": a, "customer-B": b}

        # -- 2. cancel a still-queued task -----------------------------------
        status, receipt = request_json(
            f"{ledger.base_url}/tasks/b-queued/cancel",
            method="POST",
            body={"customer_id": "customer-B", "reason": "customer changed mind"},
        )
        assert status == 200, (status, receipt)
        assert receipt["cancellation"]["billing_class"] == "not_executed"
        assert receipt["billing"]["amount_cents"] == 0
        report["queued_cancel_receipt"] = {
            "http_status": status,
            "verdict": receipt["cancellation"]["verdict"],
            "billing_class": receipt["cancellation"]["billing_class"],
            "amount_cents": receipt["billing"]["amount_cents"],
        }

        # -- 3a. the task runs; the confirmation never reaches the ledger ----
        # The worker performs the work, its delivery attempt is lost before
        # reaching the ledger, and the result is parked in its durable journal
        # with delivery_failures=1.  The ledger knows only that the lease
        # started; it has no settlement.
        worker.max_delivery_attempts = 1
        worker.drop_completion_requests = 1
        run = worker.claim_and_run()
        assert run["outcome"] == "spooled", run
        assert run["delivery_failures"] == 1, run
        assert store.billing_of("a-run") is None  # ledger has no idea yet

        # -- 3b. worker goes down --------------------------------------------
        worker.close()
        workers.pop("worker-1")

        # -- 3c. client cancels: receipt is indeterminate, nothing settled ---
        status, receipt = request_json(
            f"{ledger.base_url}/tasks/a-run/cancel",
            method="POST",
            body={"customer_id": "customer-A", "reason": "client gave up waiting"},
        )
        assert status == 202, (status, receipt)
        assert receipt["cancellation"]["verdict"] == "indeterminate"
        assert receipt["billing"] is None
        report["cancel_receipt_before_redelivery"] = {
            "http_status": status,
            "verdict": receipt["cancellation"]["verdict"],
            "task_state": receipt["task"]["state"],
            "billing": receipt["billing"],
        }

        # -- 4. worker restarts and re-delivers the old result ---------------
        worker = Worker("worker-1", ledger.base_url, worker_db).start()
        workers["worker-1"] = worker
        recovery = worker.recover_and_flush()
        assert len(recovery["flushed"]) == 1, recovery
        assert recovery["flushed"][0]["outcome"] == "completed", recovery
        settled = store.billing_of("a-run")
        assert settled["billing_class"] == "completed_ack_recovered", settled
        assert settled["amount_cents"] == 400, settled
        report["worker_restart_redelivery"] = {
            "recovered": recovery["recovered"],
            "redelivery": recovery["flushed"][0],
            "billing": settled,
        }

        # -- 5. repeated cancel requests against the settled task ------------
        repeats = []
        for _ in range(3):
            status, again = request_json(
                f"{ledger.base_url}/tasks/a-run/cancel",
                method="POST",
                body={"customer_id": "customer-A", "idempotency_key": "cancel-a-run"},
            )
            repeats.append({
                "http_status": status,
                "verdict": again["cancellation"]["verdict"],
                "billing_class": again["billing"]["billing_class"],
                "amount_cents": again["billing"]["amount_cents"],
                "replayed": again.get("replayed"),
            })
        report["repeat_cancel"] = repeats

        # -- 6. external state and the billing boundary ----------------------
        report["final_tasks"] = [
            {"task_id": t["task_id"], "customer_id": t["customer_id"], "state": t["state"]}
            for t in store.list_tasks()
        ]
        report["final_billing"] = store.list_billing()
        report["billing_totals_cents"] = _totals(store.list_billing())
        report["invariants"] = _assert_invariants(store)

        if verbose:
            for key in (
                "submitted",
                "queued_cancel_receipt",
                "cancel_receipt_before_redelivery",
                "worker_restart_redelivery",
                "repeat_cancel",
                "final_tasks",
                "billing_totals_cents",
                "invariants",
            ):
                _pp(key, report[key])
        return report
    finally:
        for w in list(workers.values()):
            w.close()
        ledger.stop()
        store.close()


def _submit(ledger, customer_id, task_id, payload, price_cents):
    status, body = request_json(
        f"{ledger.base_url}/tasks",
        method="POST",
        body={
            "customer_id": customer_id,
            "task_id": task_id,
            "payload": payload,
            "price_cents": price_cents,
        },
    )
    assert status == 201, (status, body)
    return {"task_id": task_id, "customer_id": customer_id, "price_cents": price_cents}


def _totals(billing):
    out = {}
    for row in billing:
        bucket = out.setdefault(row["billing_class"], {"count": 0, "amount_cents": 0})
        bucket["count"] += 1
        bucket["amount_cents"] += row["amount_cents"]
    return out


def _assert_invariants(store):
    billing = store.list_billing()
    by_task = {}
    for row in billing:
        assert row["task_id"] not in by_task, "double billed: " + row["task_id"]
        by_task[row["task_id"]] = row

    for task in store.list_tasks():
        row = by_task.get(task["task_id"])
        assert row is not None, "unsettled task " + task["task_id"]
        if task["state"] == "cancelled":
            assert row["billing_class"] in ("not_executed", "aborted_after_start")
            assert row["amount_cents"] == 0
        if task["state"] == "completed":
            assert row["amount_cents"] == task["price_cents"]
    return {
        "one_billing_row_per_task": True,
        "cancelled_never_billed": True,
        "completed_billed_once": True,
        "billing_rows": len(billing),
        "tasks": len(store.list_tasks()),
    }


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    run_demo(workdir=args[0] if args else None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
