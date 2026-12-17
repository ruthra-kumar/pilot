"""Stdlib-only client for the Turso daemon, connecting over its Unix socket."""

from __future__ import annotations

import http.client
import json
import socket
from pathlib import Path
from typing import Any

from pilot.core.database.turso_daemon.protocol import (
    CLOSE_PATH,
    DROP_PATH,
    EXECUTE_PATH,
    HEALTH_PATH,
    OPEN_PATH,
)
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

    def open_session(self, site: str) -> str:
        """A new session for this site; raises DatabaseError if the daemon or site is unreachable."""
        return self._post(OPEN_PATH, {"site": site})["session_id"]

    def execute(self, session_id: str, sql: str, params: list[Any] = ()) -> dict[str, Any]:
        """Run one statement against an open session and return its result.
        Raises DatabaseError on failure; the message contains "conflict" or
        "busy" when the caller should retry the whole transaction."""
        return self._post(EXECUTE_PATH, {"session_id": session_id, "sql": sql, "params": list(params)})

    def close_session(self, session_id: str) -> None:
        self._post(CLOSE_PATH, {"session_id": session_id})

    def drop_site(self, site: str) -> None:
        """Forget this site's resident Database, so a later session reopens
        its file instead of reusing a handle to a file deleted or replaced
        out from under the daemon (a site drop, or a failed install's
        rollback followed by a fresh new-site)."""
        self._post(DROP_PATH, {"site": site})

    def _post(self, path: str, body: dict) -> dict:
        payload = json.dumps(body).encode()
        conn = _UnixHTTPConnection(self.socket_path, self._timeout)
        try:
            conn.request("POST", path, body=payload, headers={"Content-Type": "application/json"})
            response = conn.getresponse()
            result = json.loads(response.read())
            if response.status != 200:
                raise DatabaseError(result.get("error", f"Turso daemon returned {response.status}"))
            return result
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
