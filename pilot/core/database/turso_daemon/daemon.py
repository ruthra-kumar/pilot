"""Entry point for the Turso daemon process: one per bench, reached over a
Unix socket by every process that needs a site's database (gunicorn workers,
the scheduler, queue workers, `bench console`, `bench migrate`)."""

from __future__ import annotations

import argparse
import http.server
import json
import socketserver
from pathlib import Path

from pilot.core.database.turso_daemon.protocol import (
    CLOSE_PATH,
    DROP_PATH,
    EXECUTE_PATH,
    HEALTH_PATH,
    OPEN_PATH,
    validate_close_request,
    validate_drop_request,
    validate_execute_request,
    validate_open_request,
)
from pilot.core.database.turso_daemon.registry import DatabaseRegistry
from pilot.core.database.turso_daemon.sessions import SessionManager, UnknownSessionError

# Substrings pyturso's own conflict/busy errors are known to contain; anything
# else is a genuine failure, not something the caller should retry as-is.
RETRYABLE_MESSAGES = ("conflict", "busy")


class UnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True

    def __init__(self, socket_path: Path, registry: DatabaseRegistry) -> None:
        # Set before super().__init__(): a bind failure makes socketserver's
        # own constructor call server_close() for cleanup before this method
        # gets to run anything after that call.
        self.sessions = SessionManager(registry)
        super().__init__(str(socket_path), RequestHandler)

    def server_close(self) -> None:
        self.sessions.close_all()
        super().server_close()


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
        routes = {
            OPEN_PATH: self._open,
            EXECUTE_PATH: self._execute,
            CLOSE_PATH: self._close,
            DROP_PATH: self._drop,
        }
        handler = routes.get(self.path)
        if handler is None:
            self._respond(404, {"error": f"no such route: {self.path}"})
            return
        length = int(self.headers.get("Content-Length", 0))
        try:
            request = json.loads(self.rfile.read(length))
        except json.JSONDecodeError as exc:
            self._respond(400, {"error": str(exc)})
            return
        handler(request)

    def _open(self, request: dict) -> None:
        try:
            validate_open_request(request)
            session_id = self.server.sessions.open(request["site"])
        except ValueError as exc:
            self._respond(400, {"error": str(exc)})
        except FileNotFoundError as exc:
            self._respond(404, {"error": str(exc)})
        except Exception as exc:  # reported to the caller as an HTTP error, not raised here
            self._respond(500, {"error": str(exc)})
        else:
            self._respond(200, {"session_id": session_id})

    def _execute(self, request: dict) -> None:
        try:
            validate_execute_request(request)
            result = self.server.sessions.execute(request["session_id"], request["sql"], request.get("params", []))
        except ValueError as exc:
            self._respond(400, {"error": str(exc)})
        except UnknownSessionError as exc:
            self._respond(404, {"error": str(exc)})
        except Exception as exc:  # reported to the caller as an HTTP error, not raised here
            retryable = any(m in str(exc).lower() for m in RETRYABLE_MESSAGES)
            self._respond(409 if retryable else 500, {"error": str(exc), "retryable": retryable})
        else:
            self._respond(200, result)

    def _close(self, request: dict) -> None:
        try:
            validate_close_request(request)
            self.server.sessions.close(request["session_id"])
        except ValueError as exc:
            self._respond(400, {"error": str(exc)})
        except Exception as exc:  # reported to the caller as an HTTP error, not raised here
            self._respond(500, {"error": str(exc)})
        else:
            self._respond(200, {"status": "ok"})

    def _drop(self, request: dict) -> None:
        try:
            validate_drop_request(request)
            self.server.sessions.drop(request["site"])
        except ValueError as exc:
            self._respond(400, {"error": str(exc)})
        except Exception as exc:  # reported to the caller as an HTTP error, not raised here
            self._respond(500, {"error": str(exc)})
        else:
            self._respond(200, {"status": "ok"})

    def _respond(self, status: int, body: dict) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--bench-root", required=True, type=Path)
    args = parser.parse_args()

    # A socket file from a previous run blocks bind(); the process manager
    # removes it before each start where it can (systemd's ExecStartPre), but
    # not every manager does, so the daemon removes it itself too.
    args.socket.unlink(missing_ok=True)

    registry = DatabaseRegistry(args.bench_root)
    server = UnixHTTPServer(args.socket, registry)
    try:
        server.serve_forever()
    finally:
        server.server_close()
        registry.close()


if __name__ == "__main__":
    main()
