"""Authoritative control plane, cancellation protocol and billing ledger.

Design summary
--------------

The ledger owns task state.  A worker may only execute a task after it has
obtained an execution lease from the ledger.  This single rule makes the
cancellation boundary sound:

* If a task never obtained a lease it can never have run, so the ledger can
  settle a cancellation as ``not_executed`` *before* returning success.
* If a lease exists, cancellation must be resolved with the worker journal
  (is the result finished, or was execution aborted?) before the ledger claims
  success.  While that is unknown the API returns ``202 indeterminate`` and
  settles nothing.
* A completion is settled exactly once (``UNIQUE(task_id)`` on billing).  The
  worker reports how many delivery attempts failed, which lets the ledger put
  a completed service whose confirmation was lost in transit into its own
  billing class/basis while still billing it exactly once.

All state lives in SQLite with ``synchronous=FULL`` so both the ledger and the
workers can be stopped and restarted independently.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone

CURRENCY = "USD"

TASK_STATES = (
    "pending",
    "queued",
    "running",
    "cancel_requested",
    "completed",
    "failed",
    "cancelled",
)
TERMINAL_STATES = ("completed", "failed", "cancelled")

# Billing classes distinguish what happened to the service, not just the task
# state.  ``aborted_after_start`` exists because an abort that follows the
# execution lease may still have performed partial work; the ledger records it
# explicitly instead of silently folding it into "not executed".
BILLING_CLASSES = (
    "completed",                # delivered, confirmation seen on first try
    "completed_ack_recovered",  # delivered, confirmation was lost in transit
    "not_executed",             # cancelled before any execution lease
    "aborted_after_start",      # started, aborted, no billable delivery
    "failed",                   # worker reported failure
)

_MAX_ID = 128
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]*$")


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _validate_id(value, field):
    if not isinstance(value, str) or not value or len(value) > _MAX_ID or not _ID_RE.match(value):
        raise BadRequest(f"{field} must be a non-empty identifier (max {_MAX_ID} chars)")
    return value


class BadRequest(Exception):
    pass


class Conflict(Exception):
    pass


class NotFound(Exception):
    pass


SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS tasks (
    task_id        TEXT PRIMARY KEY,
    customer_id    TEXT NOT NULL,
    worker_id      TEXT,
    payload        TEXT NOT NULL,
    -- price in integer minor units to avoid float drift
    price_cents    INTEGER NOT NULL CHECK (price_cents >= 0),
    state          TEXT NOT NULL,
    lease          INTEGER NOT NULL DEFAULT 0,
    -- monotonic per-task version; every state change bumps it
    version        INTEGER NOT NULL DEFAULT 1,
    -- set once the worker confirms it is about to execute; from then on a
    -- cancellation must be resolved with the worker, never assumed
    execution_started INTEGER NOT NULL DEFAULT 0,
    -- number of failed delivery attempts recorded by the worker
    delivery_failures INTEGER NOT NULL DEFAULT 0,
    cancel_reason  TEXT,
    result         TEXT,
    result_digest  TEXT,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    leased_at      TEXT,
    -- advisory lease deadline; renewed by a live worker.  Expiry is not used
    -- to force a verdict: cancellation still reconciles with the journal.
    lease_expires_at TEXT,
    settled_at     TEXT,
    CHECK (state IN ('pending','queued','running','cancel_requested','completed','failed','cancelled'))
);

CREATE INDEX IF NOT EXISTS tasks_customer ON tasks(customer_id, created_at);
CREATE INDEX IF NOT EXISTS tasks_worker   ON tasks(worker_id, state);

CREATE TABLE IF NOT EXISTS billing (
    task_id        TEXT PRIMARY KEY REFERENCES tasks(task_id),
    customer_id    TEXT NOT NULL,
    worker_id      TEXT,
    -- billing class is deterministic from the resolution, see BILLING_CLASSES
    billing_class  TEXT NOT NULL,
    -- amount actually chargeable in integer minor units
    amount_cents   INTEGER NOT NULL CHECK (amount_cents >= 0),
    currency       TEXT NOT NULL,
    basis          TEXT NOT NULL,
    delivery_failures INTEGER NOT NULL DEFAULT 0,
    settled_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS billing_customer ON billing(customer_id, settled_at);

-- Durable record of every cancellation verdict, kept even when the task itself
-- was never cancelled (e.g. already completed) so repeated cancel calls can be
-- answered identically.
CREATE TABLE IF NOT EXISTS cancellations (
    request_id     TEXT PRIMARY KEY,
    task_id        TEXT NOT NULL,
    customer_id    TEXT NOT NULL,
    verdict        TEXT NOT NULL,
    billing_class  TEXT,
    detail         TEXT NOT NULL,
    created_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id     TEXT NOT NULL,
    kind        TEXT NOT NULL,
    detail      TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
"""
