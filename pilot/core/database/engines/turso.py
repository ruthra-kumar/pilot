from __future__ import annotations

import contextlib
import time
from collections.abc import Sequence
from pathlib import Path

from pilot.core.database.base import Database, QueryResult
from pilot.core.database.engines.helpers import DEFAULT_CONNECT_TIMEOUT
from pilot.core.database.turso_daemon.client import TursoDaemonClient
from pilot.exceptions import DatabaseError

# Turso's MVCC does not allow DDL under BEGIN CONCURRENT; it needs a plain
# exclusive BEGIN, so a write statement's own text decides which one to use.
_DDL_KEYWORDS = ("CREATE", "ALTER", "DROP", "REINDEX", "VACUUM")

# Turso's own MVCC bookkeeping table; not part of the site's schema.
_INTERNAL_TABLE_PREFIX = "__turso_internal_"


def _is_ddl(query: str) -> bool:
    return query.lstrip().split(None, 1)[0].upper() in _DDL_KEYWORDS if query.strip() else False


class Turso(Database):
    placeholder = "?"

    def __init__(self, socket_path: str | Path, site: str, connect_timeout: int = DEFAULT_CONNECT_TIMEOUT) -> None:
        self._client = TursoDaemonClient(Path(socket_path), timeout=connect_timeout)
        self._site = site

    @property
    def connection_settings(self) -> dict:
        """How to connect, for a query run by another interpreter."""
        return {"socket_path": str(self._client.socket_path), "site": self._site}

    def execute(self, query: str, read_only: bool = True, *, params: Sequence = ()) -> QueryResult:
        """Run the query, in its own session, and return its result."""
        start = time.monotonic()
        session_id = self._client.open_session(self._site)
        try:
            if not read_only:
                self._client.execute(session_id, "BEGIN" if _is_ddl(query) else "BEGIN CONCURRENT")
            result = self._client.execute(session_id, query, list(params))
            if not read_only:
                self._client.execute(session_id, "COMMIT")
        except DatabaseError:
            if not read_only:
                self._rollback_quietly(session_id)
            raise
        finally:
            self._client.close_session(session_id)
        return QueryResult(
            columns=result["columns"],
            rows=result["rows"],
            duration_ms=(time.monotonic() - start) * 1000,
            truncated=result.get("truncated", False),
            affected_rows=result.get("affected_rows", 0),
        )

    def _rollback_quietly(self, session_id: str) -> None:
        with contextlib.suppress(DatabaseError):
            self._client.execute(session_id, "ROLLBACK")

    def get_tables(self) -> list[str]:
        """The table names."""
        result = self.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE ? ORDER BY name",
            params=(f"{_INTERNAL_TABLE_PREFIX}%",),
        )
        return [row[0] for row in result.rows]

    def get_table_columns(self, table: str) -> list[dict]:
        """The columns of a table."""
        result = self.execute(f"PRAGMA table_info({self.quote_identifier(table)})")
        name = result.columns.index("name")
        kind = result.columns.index("type")
        return [{"name": row[name], "type": row[kind]} for row in result.rows]

    def get_schema(self) -> list[dict]:
        """Every table with its columns."""
        result = self.execute(
            "SELECT m.name AS tbl, p.name AS col, p.type AS typ "
            "FROM sqlite_master m JOIN pragma_table_info(m.name) p "
            "WHERE m.type = 'table' AND m.name NOT LIKE ? ORDER BY m.name, p.cid",
            params=(f"{_INTERNAL_TABLE_PREFIX}%",),
        )
        tbl, col, typ = (result.columns.index(c) for c in ("tbl", "col", "typ"))
        columns_by_table: dict[str, list[dict]] = {}
        for row in result.rows:
            columns_by_table.setdefault(row[tbl], []).append({"name": row[col], "type": row[typ]})
        return [{"name": t, "columns": cols} for t, cols in columns_by_table.items()]

    def is_healthy(self) -> bool:
        """Whether the bench's Turso daemon is reachable."""
        return self._client.healthy()

    # The daemon is the only real server here; process list, connections, lock
    # waits and binary log fall back to Database's NotImplementedError defaults.
