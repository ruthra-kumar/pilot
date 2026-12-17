"""Tests for the Turso daemon: the registry, the session protocol, and the
Turso engine talking to a live daemon over a Unix socket."""

from __future__ import annotations

import json
import threading
import time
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
        thread.join(timeout=5)


class TestProtocolValidation:
    def test_open_rejects_missing_site(self) -> None:
        with pytest.raises(ValueError, match="site"):
            protocol.validate_open_request({})

    def test_execute_rejects_missing_session_id(self) -> None:
        with pytest.raises(ValueError, match="session_id"):
            protocol.validate_execute_request({"sql": "select 1"})

    def test_execute_rejects_missing_sql(self) -> None:
        with pytest.raises(ValueError, match="sql"):
            protocol.validate_execute_request({"session_id": "a"})

    def test_close_rejects_missing_session_id(self) -> None:
        with pytest.raises(ValueError, match="session_id"):
            protocol.validate_close_request({})

    def test_drop_rejects_missing_site(self) -> None:
        with pytest.raises(ValueError, match="site"):
            protocol.validate_drop_request({})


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

    def test_drop_forgets_cached_database_so_a_replaced_file_is_reopened(self, bench_root: Path) -> None:
        """Reproduces a failed install's rollback followed by a fresh new-site
        of the same name: without drop(), the registry would keep serving the
        old file's resident Database, and a retry's CREATE TABLE would fail
        as 'already exists' against tables the old attempt left behind."""
        registry = DatabaseRegistry(bench_root)
        try:
            first = registry.connect(SITE)
            first.execute("BEGIN")
            first.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            first.commit()
            first.close()

            db_path = registry._db_path(SITE)
            for sidecar in db_path.parent.glob(f"{db_path.name}*"):
                sidecar.unlink()
            db_path.touch()

            registry.drop(SITE)

            second = registry.connect(SITE)
            second.execute("BEGIN")
            second.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            second.commit()
            second.close()
        finally:
            registry.close()

    def test_drop_of_unknown_site_is_a_no_op(self, bench_root: Path) -> None:
        registry = DatabaseRegistry(bench_root)
        registry.drop("never-opened.local")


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
        """Starting both threads is not enough to force a real overlap - a fast
        round trip can let one writer finish before the other even begins, which
        correctly produces no conflict. Use a barrier and a held-open write to
        force both transactions to genuinely overlap, so this tests the conflict
        path deterministically instead of by timing luck.

        Setup must create the row inside an explicit transaction, matching how
        Turso.execute() always talks to the daemon in production: a row written
        by a bare autocommit statement does not get MVCC version tracking, so a
        later concurrent write to it never conflicts - confirmed directly against
        the daemon, not a theory."""
        from pilot.core.database.turso_daemon.client import TursoDaemonClient

        setup = TursoDaemonClient(daemon_socket)
        setup_session = setup.open_session(SITE)
        setup.execute(setup_session, "BEGIN")
        setup.execute(setup_session, "CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        setup.execute(setup_session, "INSERT INTO t VALUES (1, 'orig')")
        setup.execute(setup_session, "COMMIT")
        setup.close_session(setup_session)

        results: list[str | None] = [None, None]
        barrier = threading.Barrier(2)

        def writer(label: str, idx: int) -> None:
            client = TursoDaemonClient(daemon_socket)
            session_id = client.open_session(SITE)
            try:
                client.execute(session_id, "BEGIN CONCURRENT")
                barrier.wait()  # both transactions open before either writes
                client.execute(session_id, "UPDATE t SET val=? WHERE id=1", params=(label,))
                time.sleep(0.3)  # hold the write open to force real overlap
                client.execute(session_id, "COMMIT")
                results[idx] = "ok"
            except DatabaseError as exc:
                results[idx] = f"error: {exc}"
            finally:
                client.close_session(session_id)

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


class TestSessionLifecycle:
    def test_statements_across_separate_execute_calls_share_one_transaction(self, daemon_socket: Path) -> None:
        """The whole point of sessions: BEGIN, several separate execute calls,
        then COMMIT, all against the SAME held-open connection - exactly how
        Frappe's own database layer streams statements one at a time."""
        from pilot.core.database.turso_daemon.client import TursoDaemonClient

        client = TursoDaemonClient(daemon_socket)
        session_id = client.open_session(SITE)
        client.execute(session_id, "CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        client.execute(session_id, "BEGIN CONCURRENT")
        client.execute(session_id, "INSERT INTO t VALUES (1, 'a')")
        client.execute(session_id, "SAVEPOINT sp1")
        client.execute(session_id, "UPDATE t SET val='b' WHERE id=1")
        client.execute(session_id, "ROLLBACK TO SAVEPOINT sp1")
        client.execute(session_id, "RELEASE SAVEPOINT sp1")
        client.execute(session_id, "COMMIT")
        client.close_session(session_id)

        other = TursoDaemonClient(daemon_socket)
        verify_session = other.open_session(SITE)
        result = other.execute(verify_session, "SELECT * FROM t")
        other.close_session(verify_session)
        assert result["rows"] == [[1, "a"]]

    def test_execute_against_unknown_session_returns_404(self, daemon_socket: Path) -> None:
        from pilot.core.database.turso_daemon.client import TursoDaemonClient

        client = TursoDaemonClient(daemon_socket)
        with pytest.raises(DatabaseError, match="No such session"):
            client.execute("does-not-exist", "SELECT 1")

    def test_closing_a_session_with_an_open_transaction_rolls_it_back(self, daemon_socket: Path) -> None:
        from pilot.core.database.turso_daemon.client import TursoDaemonClient

        client = TursoDaemonClient(daemon_socket)
        session_id = client.open_session(SITE)
        client.execute(session_id, "CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        client.execute(session_id, "BEGIN CONCURRENT")
        client.execute(session_id, "INSERT INTO t VALUES (1, 'a')")
        client.close_session(session_id)  # never committed

        other = TursoDaemonClient(daemon_socket)
        verify_session = other.open_session(SITE)
        result = other.execute(verify_session, "SELECT * FROM t")
        other.close_session(verify_session)
        assert result["rows"] == []

    def test_drop_site_lets_a_replaced_file_be_reopened(self, bench_root: Path, daemon_socket: Path) -> None:
        from pilot.core.database.turso_daemon.client import TursoDaemonClient

        client = TursoDaemonClient(daemon_socket)
        session_id = client.open_session(SITE)
        client.execute(session_id, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
        client.close_session(session_id)

        db_path = bench_root / "sites" / SITE / "db" / f"{SITE}.db"
        for sidecar in db_path.parent.glob(f"{db_path.name}*"):
            sidecar.unlink()
        db_path.touch()
        client.drop_site(SITE)

        session_id = client.open_session(SITE)
        client.execute(session_id, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
        client.close_session(session_id)
