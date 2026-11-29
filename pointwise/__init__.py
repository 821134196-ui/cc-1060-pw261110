"""Pointwise task delivery, cancellation and billing boundary demo.

The package contains three durable components:

* :mod:`pointwise.ledger`  - the authoritative control plane and billing ledger.
* :mod:`pointwise.worker`  - a worker machine with its own durable task journal.
* :mod:`pointwise.demo`    - an end-to-end settlement demonstration.

Both stores are SQLite databases and can be restarted independently.
"""

__version__ = "1.0.0"
