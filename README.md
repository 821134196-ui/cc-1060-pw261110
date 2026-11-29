# pointwise — cancellable task delivery with a decidable billing boundary

A tiny, dependency-free Python demo of a control plane (the **ledger**) and one
or more **worker** machines that can be restarted independently.  Its point is
the hard part of cancellation: deciding, for every task, whether the customer
is billed for delivered service, for an unacknowledged confirmation that was
recovered, or not at all — and doing so *before* the cancel request is allowed
to return success.

## The rule that makes billing decidable

A worker may only touch a task after the ledger grants an execution lease
**and** the worker passes a `begin_execution` gate.  So:

| State when cancel arrives | What the ledger knows | Settlement |
|---|---|---|
| `pending` / `queued` | no lease was issued | `not_executed`, $0, settled before returning |
| lease issued, gate never passed | `execution_started = false` | `not_executed`, $0, settled before returning |
| gate passed, worker reachable and still running | may still finish | **202 `indeterminate`**, nothing settled |
| gate passed, worker unreachable | may have finished | **202 `indeterminate`**, nothing settled |
| worker journal says `aborted` | started, no result | `aborted_after_start`, $0 |
| worker journal says `finished` / late result | service was delivered | `completed` / `completed_ack_recovered`, billed once |

A completion that arrives more than once (lost confirmation, lost ack, worker
restart) is accepted idempotently: `UNIQUE(task_id)` on the billing table plus a
result digest mean the service is billed exactly once.  A late result that
arrives after an *honestly* `not_executed` cancellation is rejected as a stale
lease and changes nothing.

## Billing classes

* `completed` — delivered, confirmation accepted on the first delivery attempt.
* `completed_ack_recovered` — delivered, but a delivery attempt went unacknowledged
  (or the result was spooled and redelivered after a restart).  Still billed,
  and the `basis` says why.
* `not_executed` — cancellation settled before execution could have begun.  $0.
* `aborted_after_start` — execution began, no result.  $0.
* `failed` — the worker reported an execution failure.  $0.

Amounts are integer minor units (cents) to avoid float drift.

## Run

```bash
python3 -m pointwise demo /tmp/pointwise-demo
```

The demo follows the brief's ordering:

1. two customers submit tasks to the same worker;
2. a queued task is cancelled — the receipt already carries `not_executed`, $0;
3. a task runs and its confirmation is lost, then the worker dies; the client's
   cancel returns **202 indeterminate** with nothing settled;
4. the worker restarts and re-delivers the old result, which is billed once as
   `completed_ack_recovered`;
5. repeated cancel requests return the same external state and the same single
   billing row.

Individual processes:

```bash
python3 -m pointwise ledger --db /tmp/ledger.db --port 8080 --worker w1=http://127.0.0.1:8081
python3 -m pointwise worker --ledger http://127.0.0.1:8080 --id w1 --db /tmp/w1.db --port 8081
```

## HTTP API

Ledger:

| Method & path | Purpose |
|---|---|
| `POST /tasks` | submit `{customer_id, task_id?, payload?, price_cents?}` |
| `GET /tasks?customer_id=` | list tasks (optionally for one customer) |
| `GET /tasks/{id}` | task plus its billing row (`null` until settled) |
| `POST /tasks/{id}/cancel` | cancel; body `{customer_id, reason?, idempotency_key?}` |
| `GET /tasks/{id}/events` | audit trail for one task |
| `GET /billing?customer_id=` | settled billing rows |
| `POST /workers/{id}/lease` | worker claims the oldest pending task (204 if none) |
| `POST /workers/{id}/begin` | worker passes the execution gate |
| `POST /workers/{id}/complete` | worker reports a durable result |
| `POST /workers/{id}/fail` | worker reports an execution failure |
| `POST /workers/{id}/renew` | worker renews its lease |

Worker (for reconciliation by the ledger):

| Method & path | Purpose |
|---|---|
| `GET /journal/{task_id}/status` | kind: `not_started` / `running` / `finished` / `aborted` / `failed` |
| `GET /journal` | full local journal |

Cancel responses: `200` with a settled `cancellation` + `billing`, `202` with
`verdict: "indeterminate"` and `billing: null`, `409` for another customer's
task, `404` for an unknown task.

## Tests

```bash
python3 -m unittest discover -s tests -t . -v
```

40 tests cover submission/idempotency, cancellation in every state, lost
confirmations and lost requests, both kinds of restart, multi-customer isolation,
and the receipt-before-redelivery ordering.

```
pointwise/
  ledger.py    schema, constants, validation
  store.py     task lifecycle, leases, cancellation settlement, billing
  api.py       ledger HTTP API
  worker.py    worker with its own durable journal and delivery spool
  demo.py      end-to-end settlement demonstration
tests/         unittest suites over real HTTP
```

Both stores use SQLite with `journal_mode=WAL` and `synchronous=FULL`, so each
process can be stopped and restarted without the other.

## Deliberate limits

* Reads on the ledger take the same lock as writes — this is a demo where the
  correctness of the cancellation boundary matters more than read parallelism.
* A running task is never force-killed; the worker stops at its next checkpoint.
  If it is mid-work when cancelled, the cancel honestly reports `indeterminate`.
* Leases have a fixed `LEASE_SECONDS`; there is no reaper yet for a worker that
  disappears while holding one and never comes back.  The ledger stays
  conservative (it always answers `indeterminate`, never a free cancellation).
