"""Entry point for the Turso daemon process: one per bench, reached over a
Unix socket by every process that needs a site's database (gunicorn workers,
the scheduler, queue workers, `bench console`, `bench migrate`)."""

from __future__ import annotations

import argparse
import http.server
import json
import socketserver
from pathlib import Path
from typing import Any

from pilot.core.database.engines.helpers import MAX_ROWS
from pilot.core.database.turso_daemon.protocol import DDL, HEALTH_PATH, QUERY_PATH, WRITE, validate_request
from pilot.core.database.turso_daemon.registry import DatabaseRegistry

# Substrings pyturso's own conflict/busy errors are known to contain; anything
# else is a genuine failure, not something the caller should retry as-is.
RETRYABLE_MESSAGES = ("conflict", "busy")


class UnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True

    def __init__(self, socket_path: Path, registry: DatabaseRegistry) -> None:
        super().__init__(str(socket_path), RequestHandler)
        self.registry = registry


class RequestHandler(http.server.BaseHTTPRequestHandler):
    server: UnixHTTPServer

    def address_string(self) -> str:
        """A Unix socket's client_address is not a (host, port) tuple, which
        the base class's version assumes when logging every request."""
        return "unix-socket"

    def do_GET(self) -> None:
        if self.path == HEALTH_PATH:
            self._respond(200, {"status": "ok"})
        else:
            self._respond(404, {"error": f"no such route: {self.path}"})

    def do_POST(self) -> None:
        if self.path != QUERY_PATH:
            self._respond(404, {"error": f"no such route: {self.path}"})
            return
        length = int(self.headers.get("Content-Length", 0))
        try:
            request = json.loads(self.rfile.read(length))
            validate_request(request)
        except (ValueError, json.JSONDecodeError) as exc:
            self._respond(400, {"error": str(exc)})
            return
        try:
            results = run_query(self.server.registry, request)
            self._respond(200, {"results": results})
        except Exception as exc:  # reported to the caller as an HTTP error, not raised here
            retryable = any(m in str(exc).lower() for m in RETRYABLE_MESSAGES)
            self._respond(409 if retryable else 500, {"error": str(exc), "retryable": retryable})

    def _respond(self, status: int, body: dict) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


BEGIN_BY_MODE = {WRITE: "BEGIN CONCURRENT", DDL: "BEGIN"}


def run_query(registry: DatabaseRegistry, request: dict) -> list[dict[str, Any]]:
    """Run every statement of one logical transaction and return their results.
    DDL needs a plain, exclusive BEGIN: Turso's MVCC does not allow it under
    BEGIN CONCURRENT."""
    mode = request["mode"]
    begin = BEGIN_BY_MODE.get(mode)
    conn = registry.connect(request["site"])
    try:
        if begin:
            conn.execute(begin)
        results = [_execute(conn, statement) for statement in request["statements"]]
        if begin:
            conn.commit()
        return results
    except Exception:
        if begin:
            conn.rollback()
        raise
    finally:
        conn.close()


def _execute(conn: Any, statement: dict) -> dict[str, Any]:
    cursor = conn.execute(statement["sql"], statement.get("params", []))
    if cursor.description:
        columns = [d[0] for d in cursor.description]
        raw = cursor.fetchmany(MAX_ROWS + 1)
        truncated = len(raw) > MAX_ROWS
        rows = [list(r) for r in raw[:MAX_ROWS]]
    else:
        columns, rows, truncated = [], [], False
    return {"columns": columns, "rows": rows, "affected_rows": cursor.rowcount or 0, "truncated": truncated}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--bench-root", required=True, type=Path)
    args = parser.parse_args()

    registry = DatabaseRegistry(args.bench_root)
    server = UnixHTTPServer(args.socket, registry)
    try:
        server.serve_forever()
    finally:
        registry.close()


if __name__ == "__main__":
    main()
