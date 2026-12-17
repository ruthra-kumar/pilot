"""Stdlib-only client for the Turso daemon, connecting over its Unix socket."""

from __future__ import annotations

import http.client
import json
import socket
from pathlib import Path

from pilot.core.database.turso_daemon.protocol import HEALTH_PATH, QUERY_PATH
from pilot.exceptions import DatabaseError


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: Path, timeout: float) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = str(socket_path)

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._socket_path)


class TursoDaemonClient:
    """Talks to one bench's Turso daemon over its Unix socket."""

    def __init__(self, socket_path: Path, timeout: float = 10) -> None:
        self.socket_path = socket_path
        self._timeout = timeout

    def query(self, site: str, mode: str, statements: list[dict]) -> list[dict]:
        """POST one logical transaction; raises DatabaseError on any failure."""
        body = json.dumps({"site": site, "mode": mode, "statements": statements}).encode()
        conn = _UnixHTTPConnection(self.socket_path, self._timeout)
        try:
            conn.request("POST", QUERY_PATH, body=body, headers={"Content-Type": "application/json"})
            response = conn.getresponse()
            payload = json.loads(response.read())
            if response.status != 200:
                raise DatabaseError(payload.get("error", f"Turso daemon returned {response.status}"))
            return payload["results"]
        except OSError as exc:
            raise DatabaseError(f"Cannot reach the Turso daemon at {self.socket_path}: {exc}") from exc
        finally:
            conn.close()

    def healthy(self) -> bool:
        """Whether the daemon is reachable and responding."""
        conn = _UnixHTTPConnection(self.socket_path, self._timeout)
        try:
            conn.request("GET", HEALTH_PATH)
            return conn.getresponse().status == 200
        except OSError:
            return False
        finally:
            conn.close()
