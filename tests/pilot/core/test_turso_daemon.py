"""Tests for the Turso daemon: the registry, the wire protocol, and the Turso
engine talking to a live daemon over a Unix socket."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from pilot.core.database.engines.turso import Turso
from pilot.core.database.turso_daemon import protocol
from pilot.core.database.turso_daemon.daemon import UnixHTTPServer
from pilot.core.database.turso_daemon.registry import DatabaseRegistry
from pilot.exceptions import DatabaseError

pytest.importorskip("turso")

SITE = "test.local"


def _make_site(bench_root: Path, site: str) -> None:
    site_dir = bench_root / "sites" / site
    (site_dir / "db").mkdir(parents=True)
    (site_dir / "site_config.json").write_text(json.dumps({"db_type": "turso", "db_name": site}))


@pytest.fixture
def bench_root(tmp_path: Path) -> Path:
    _make_site(tmp_path, SITE)
    return tmp_path


@pytest.fixture
def daemon_socket(bench_root: Path):
    socket_path = bench_root / "turso.sock"
    registry = DatabaseRegistry(bench_root)
    server = UnixHTTPServer(socket_path, registry)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield socket_path
    finally:
        server.shutdown()
        server.server_close()
        registry.close()
        thread.join(timeout=5)


class TestProtocolValidation:
    def test_rejects_missing_site(self) -> None:
        with pytest.raises(ValueError, match="site"):
            protocol.validate_request({"mode": "read", "statements": [{"sql": "x"}]})

    def test_rejects_bad_mode(self) -> None:
        with pytest.raises(ValueError, match="mode"):
            protocol.validate_request({"site": "a", "mode": "nope", "statements": [{"sql": "x"}]})

    def test_rejects_empty_statements(self) -> None:
        with pytest.raises(ValueError, match="statements"):
            protocol.validate_request({"site": "a", "mode": "read", "statements": []})

    def test_accepts_well_formed_request(self) -> None:
        protocol.validate_request({"site": "a", "mode": "write", "statements": [{"sql": "x", "params": [1]}]})


class TestDatabaseRegistry:
    def test_shares_one_database_across_connections(self, bench_root: Path) -> None:
        registry = DatabaseRegistry(bench_root)
        try:
            first = registry.connect(SITE)
            first.execute("BEGIN")
            first.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            first.commit()
            first.close()

            second = registry.connect(SITE)
            second.execute("BEGIN CONCURRENT")
            second.execute("INSERT INTO t VALUES (1)")
            second.commit()
            second.close()

            third = registry.connect(SITE)
            assert list(third.execute("SELECT * FROM t").fetchall()) == [(1,)]
            third.close()
        finally:
            registry.close()

    def test_unknown_site_raises_file_not_found(self, bench_root: Path) -> None:
        registry = DatabaseRegistry(bench_root)
        with pytest.raises(FileNotFoundError):
            registry.connect("missing.local")


class TestTursoEngine:
    def test_read_write_round_trip(self, daemon_socket: Path) -> None:
        db = Turso(socket_path=daemon_socket, site=SITE)
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", read_only=False)
        db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')", read_only=False)

        result = db.execute("SELECT * FROM t ORDER BY id")
        assert result.columns == ["id", "val"]
        assert result.rows == [[1, "a"], [2, "b"]]

    def test_get_tables_excludes_internal_mvcc_table(self, daemon_socket: Path) -> None:
        db = Turso(socket_path=daemon_socket, site=SITE)
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", read_only=False)
        assert db.get_tables() == ["t"]

    def test_concurrent_writes_to_different_rows_both_succeed(self, daemon_socket: Path) -> None:
        db = Turso(socket_path=daemon_socket, site=SITE)
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", read_only=False)
        db.execute("INSERT INTO t VALUES (1, 'orig'), (2, 'orig')", read_only=False)

        results: list[str | None] = [None, None]

        def writer(row_id: int, label: str, idx: int) -> None:
            client = Turso(socket_path=daemon_socket, site=SITE)
            try:
                client.execute("UPDATE t SET val=? WHERE id=?", read_only=False, params=(label, row_id))
                results[idx] = "ok"
            except DatabaseError as exc:
                results[idx] = f"error: {exc}"

        threads = [threading.Thread(target=writer, args=(i + 1, label, i)) for i, label in enumerate(["A", "B"])]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert results == ["ok", "ok"]

    def test_same_row_conflict_is_reported_not_silently_lost(self, daemon_socket: Path) -> None:
        db = Turso(socket_path=daemon_socket, site=SITE)
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", read_only=False)
        db.execute("INSERT INTO t VALUES (1, 'orig')", read_only=False)

        results: list[str | None] = [None, None]

        def writer(label: str, idx: int) -> None:
            client = Turso(socket_path=daemon_socket, site=SITE)
            try:
                client.execute("UPDATE t SET val=? WHERE id=1", read_only=False, params=(label,))
                results[idx] = "ok"
            except DatabaseError as exc:
                results[idx] = f"error: {exc}"

        threads = [threading.Thread(target=writer, args=(label, i)) for i, label in enumerate(["X", "Y"])]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert sorted(results) == ["error: Write-write conflict", "ok"]

    def test_health_check(self, daemon_socket: Path) -> None:
        assert Turso(socket_path=daemon_socket, site=SITE).is_healthy() is True

    def test_unreachable_daemon_raises_database_error(self, tmp_path: Path) -> None:
        db = Turso(socket_path=tmp_path / "no-such.sock", site=SITE)
        assert db.is_healthy() is False
        with pytest.raises(DatabaseError):
            db.execute("SELECT 1")
