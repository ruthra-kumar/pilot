"""JSON wire format for the Turso daemon's HTTP API, shared by the daemon and
its client.

POST /v1/query
    {"site": str, "mode": "read" | "write" | "ddl", "statements": [{"sql": str, "params": [...]}]}

    "write" runs under BEGIN CONCURRENT (MVCC, non-blocking); "ddl" runs under
    a plain exclusive BEGIN, since Turso's MVCC does not allow DDL under
    BEGIN CONCURRENT.

    200 {"results": [{"columns": [...], "rows": [...], "affected_rows": int, "truncated": bool}, ...]}
    409 {"error": str, "retryable": true}
    4xx/5xx {"error": str}

GET /v1/health
    200 {"status": "ok"}
"""

from __future__ import annotations

READ = "read"
WRITE = "write"
DDL = "ddl"
MODES = (READ, WRITE, DDL)

QUERY_PATH = "/v1/query"
HEALTH_PATH = "/v1/health"


def validate_request(data: dict) -> None:
    """Raise ValueError when the request body does not match the wire format."""
    if not isinstance(data.get("site"), str) or not data["site"]:
        raise ValueError("'site' must be a non-empty string")
    if data.get("mode") not in MODES:
        raise ValueError(f"'mode' must be one of {MODES}")
    statements = data.get("statements")
    if not isinstance(statements, list) or not statements:
        raise ValueError("'statements' must be a non-empty list")
    for statement in statements:
        if not isinstance(statement, dict) or not isinstance(statement.get("sql"), str):
            raise ValueError("each statement needs a 'sql' string")
