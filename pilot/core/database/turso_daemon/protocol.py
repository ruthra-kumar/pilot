"""JSON wire format for the Turso daemon's HTTP API, shared by the daemon and
its client.

A caller opens a session for one site, runs any number of statements against
it one at a time - including bare `BEGIN`/`BEGIN CONCURRENT`/`COMMIT`/
`ROLLBACK`/`SAVEPOINT ...` as literal SQL text, exactly as Frappe's own
database layer already does - then closes it. This mirrors a normal DB-API
connection instead of batching a transaction's statements in one call, since
callers decide each statement from the previous one's result and may not
know the whole transaction upfront.

POST /v1/session/open
    {"site": str} -> 200 {"session_id": str}

POST /v1/session/execute
    {"session_id": str, "sql": str, "params": [...]}
    -> 200 {"columns": [...], "rows": [...], "affected_rows": int, "truncated": bool}
    -> 404 {"error": str}                     (no such session)
    -> 409 {"error": str, "retryable": true}  (write-write conflict or busy)
    -> 4xx/5xx {"error": str}

POST /v1/session/close
    {"session_id": str} -> 200 {"status": "ok"}

POST /v1/site/drop
    {"site": str} -> 200 {"status": "ok"}
    Forgets the site's resident Database, if any, so a later session/open
    reopens its file instead of reusing a handle to a file that was deleted
    or replaced out from under the daemon. Always 200, whether or not
    anything was cached for the site.

GET /v1/health
    200 {"status": "ok"}
"""

from __future__ import annotations

OPEN_PATH = "/v1/session/open"
EXECUTE_PATH = "/v1/session/execute"
CLOSE_PATH = "/v1/session/close"
DROP_PATH = "/v1/site/drop"
HEALTH_PATH = "/v1/health"


def validate_open_request(data: dict) -> None:
    if not isinstance(data.get("site"), str) or not data["site"]:
        raise ValueError("'site' must be a non-empty string")


def validate_execute_request(data: dict) -> None:
    if not isinstance(data.get("session_id"), str) or not data["session_id"]:
        raise ValueError("'session_id' must be a non-empty string")
    if not isinstance(data.get("sql"), str) or not data["sql"]:
        raise ValueError("'sql' must be a non-empty string")


def validate_close_request(data: dict) -> None:
    if not isinstance(data.get("session_id"), str) or not data["session_id"]:
        raise ValueError("'session_id' must be a non-empty string")


def validate_drop_request(data: dict) -> None:
    if not isinstance(data.get("site"), str) or not data["site"]:
        raise ValueError("'site' must be a non-empty string")
