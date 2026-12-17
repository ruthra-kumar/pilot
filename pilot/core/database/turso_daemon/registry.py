"""Opens each site's Turso database once and shares it across every request."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import TYPE_CHECKING

from pilot.core.database import read_site_config

if TYPE_CHECKING:
    from turso._turso import PyTursoDatabase
    from turso.lib import Connection

# The SET statement's own result must be read or it silently has no effect
# (pyturso 0.8.4). Idempotent on a file already in mvcc mode, so this runs
# unconditionally on every open rather than only on a file's first-ever open.
MVCC_PRAGMA = "PRAGMA journal_mode='mvcc'"


class DatabaseRegistry:
    """One resident `PyTursoDatabase` per site, opened on first use and held
    for the registry's life. A connection minted later from an already-open
    Database inherits its MVCC state; a fresh top-level `turso.connect()` per
    request would not, since that opens an unrelated Database instance."""

    def __init__(self, bench_root: Path) -> None:
        self._bench_root = Path(bench_root)
        self._lock = threading.Lock()
        self._databases: dict[str, PyTursoDatabase] = {}

    def connect(self, site: str) -> Connection:
        """A fresh lightweight connection sharing this site's resident Database."""
        from turso.lib import Connection

        return Connection(self._database(site).connect())

    def close(self) -> None:
        """Drop every resident Database so the daemon can shut down cleanly."""
        with self._lock:
            self._databases.clear()

    def drop(self, site: str) -> None:
        """Forget this site's resident Database, if any, so the next connect()
        reopens its file. Call this whenever the file on disk may have been
        replaced or deleted out from under the registry: a dropped site, a
        failed install's rollback, or bootstrapping from a backup. A session
        connection minted before the drop keeps working, held alive by its own
        reference to the old Database."""
        with self._lock:
            self._databases.pop(site, None)

    def _database(self, site: str) -> PyTursoDatabase:
        with self._lock:
            db = self._databases.get(site)
            if db is None:
                db = self._open(site)
                self._databases[site] = db
            return db

    def _open(self, site: str) -> PyTursoDatabase:
        from turso._turso import PyTursoDatabaseConfig, py_turso_database_open
        from turso.lib import Connection

        db = py_turso_database_open(PyTursoDatabaseConfig(path=str(self._db_path(site))))
        Connection(db.connect()).execute(MVCC_PRAGMA).fetchall()
        return db

    def _db_path(self, site: str) -> Path:
        """Where this site's Turso database file lives."""
        config = read_site_config(self._bench_root, site)
        db_name = config.get("db_name", site)
        return self._bench_root / "sites" / site / "db" / f"{db_name}.db"
