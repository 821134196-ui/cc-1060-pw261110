"""Small JSON-over-HTTP helpers shared by the ledger, workers and tests."""

from __future__ import annotations

import json
import urllib.error
import urllib.request


class TransportError(Exception):
    """The request did not produce an HTTP response (lost / refused)."""


def request_json(url, method="GET", body=None, timeout=2.0, headers=None):
    """Perform one JSON request.

    Returns ``(status_code, decoded_body)``.  HTTP error statuses are returned
    normally (they are not transport failures).  Connection errors, timeouts
    and dropped responses raise :class:`TransportError`.
    """

    data = None
    hdrs = {"Accept": "application/json", "Connection": "close"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)

    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            if not raw:
                return resp.status, None
            return resp.status, json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as exc:  # a real response, just not 2xx
        raw = exc.read()
        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            parsed = {"error": raw.decode("utf-8", "replace")}
        return exc.code, parsed
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, ValueError) as exc:
        raise TransportError(str(exc)) from exc
