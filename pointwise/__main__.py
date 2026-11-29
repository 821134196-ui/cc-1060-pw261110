"""``python -m pointwise`` entry point.

Subcommands:

    ledger --db PATH [--port PORT] [--worker ID=URL ...]
    worker --ledger URL --id ID --db PATH [--port PORT]
    demo   [WORKDIR]
"""

from __future__ import annotations

import sys

USAGE = __doc__


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help", "help"):
        print(USAGE)
        return 0
    cmd, rest = argv[0], argv[1:]
    if cmd == "ledger":
        from .api import main as run
        return run(rest)
    if cmd == "worker":
        from .worker import main as run
        return run(rest)
    if cmd == "demo":
        from .demo import main as run
        return run(rest)
    print(USAGE, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
