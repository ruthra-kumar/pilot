"""Sessions: one per open connection a caller is actively using, each a
lightweight `Connection` minted from its site's resident `Database` (see
`registry.py`). A caller opens a session, runs statements against it one at
a time, and closes it - mirroring how Frappe holds one connection open for
a whole request."""

from __future__ import annotations

import contextlib
import threading
import time
import uuid
from typing import TYPE_CHECKING, Any

from pilot.core.database.engines.helpers import MAX_ROWS
from pilot.core.database.turso_daemon.registry import DatabaseRegistry

if TYPE_CHECKING:
    from turso.lib import Connection

# A session whose caller crashed or forgot to close it (a dead worker, a
# killed console) is reaped after this many idle seconds, so its connection
# and any transaction it left open do not leak forever.
IDLE_TIMEOUT_SECONDS = 600
REAPER_INTERVAL_SECONDS = 60


class UnknownSessionError(Exception):
    pass


class _Session:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection
        self.last_used = time.monotonic()


class SessionManager:
    def __init__(self, registry: DatabaseRegistry) -> None:
        self._registry = registry
        self._lock = threading.Lock()
        self._sessions: dict[str, _Session] = {}
        self._stop = threading.Event()
        self._reaper = threading.Thread(target=self._reap_idle_sessions, daemon=True)
        self._reaper.start()

    def open(self, site: str) -> str:
        """A new session for this site; raises FileNotFoundError for an unknown site."""
        session_id = uuid.uuid4().hex
        connection = self._registry.connect(site)
        with self._lock:
            self._sessions[session_id] = _Session(connection)
        return session_id

    def execute(self, session_id: str, sql: str, params: list[Any]) -> dict[str, Any]:
        """Run one statement against the session's connection and return its result."""
        session = self._get(session_id)
        session.last_used = time.monotonic()
        cursor = session.connection.execute(sql, params)
        if cursor.description:
            columns = [d[0] for d in cursor.description]
            raw = cursor.fetchmany(MAX_ROWS + 1)
            truncated = len(raw) > MAX_ROWS
            rows = [list(r) for r in raw[:MAX_ROWS]]
        else:
            columns, rows, truncated = [], [], False
        return {"columns": columns, "rows": rows, "affected_rows": cursor.rowcount or 0, "truncated": truncated}

    def close(self, session_id: str) -> None:
        """Roll back anything left open and release the session's connection."""
        with self._lock:
            session = self._sessions.pop(session_id, None)
        if session is not None:
            self._close_connection(session.connection)

    def drop(self, site: str) -> None:
        """Forget this site's resident Database; see DatabaseRegistry.drop()."""
        self._registry.drop(site)

    def close_all(self) -> None:
        self._stop.set()
        with self._lock:
            sessions, self._sessions = list(self._sessions.values()), {}
        for session in sessions:
            self._close_connection(session.connection)

    def _get(self, session_id: str) -> _Session:
        with self._lock:
            session = self._sessions.get(session_id)
        if session is None:
            raise UnknownSessionError(f"No such session: {session_id}")
        return session

    @staticmethod
    def _close_connection(connection: Connection) -> None:
        with contextlib.suppress(Exception):
            if connection.in_transaction:
                connection.rollback()
        connection.close()

    def _reap_idle_sessions(self) -> None:
        while not self._stop.wait(REAPER_INTERVAL_SECONDS):
            cutoff = time.monotonic() - IDLE_TIMEOUT_SECONDS
            with self._lock:
                expired = [(sid, s) for sid, s in self._sessions.items() if s.last_used < cutoff]
                for sid, _ in expired:
                    del self._sessions[sid]
            for _, session in expired:
                self._close_connection(session.connection)
