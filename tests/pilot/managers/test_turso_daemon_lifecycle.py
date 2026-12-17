from __future__ import annotations

from pathlib import Path

from pilot.config import AppConfig, BenchConfig, MariaDBConfig, RedisConfig, WorkerConfig
from pilot.core.bench import Bench
from pilot.managers.processes.definitions import ProcessDefinitionBuilder


def make_bench(tmp_path: Path, db_type: str = "turso") -> Bench:
    return Bench(
        BenchConfig(
            name="test-bench",
            python_version="3.14",
            db_type=db_type,
            apps=[AppConfig(name="frappe", repo="https://github.com/frappe/frappe", branch="version-16")],
            mariadb=MariaDBConfig(root_password="root"),
            redis=RedisConfig(cache_port=13000, queue_port=11000),
            workers=WorkerConfig(),
        ),
        tmp_path,
    )


def test_turso_socket_path_for_a_turso_bench(tmp_path: Path) -> None:
    bench = make_bench(tmp_path, db_type="turso")

    assert bench.turso_socket == bench.config_path / "turso.sock"


def test_no_turso_socket_for_a_mariadb_bench(tmp_path: Path) -> None:
    bench = make_bench(tmp_path, db_type="mariadb")

    assert bench.turso_socket is None


def test_turso_daemon_runs_in_production_for_a_turso_bench(tmp_path: Path) -> None:
    bench = make_bench(tmp_path, db_type="turso")
    builder = ProcessDefinitionBuilder(bench, Path("/env/bin/python"), watch_admin_js=False)

    names = [pd.name for pd in builder.prod_process_definitions()]

    assert "turso" in names


def test_no_turso_daemon_for_a_mariadb_bench(tmp_path: Path) -> None:
    bench = make_bench(tmp_path, db_type="mariadb")
    builder = ProcessDefinitionBuilder(bench, Path("/env/bin/python"), watch_admin_js=False)

    names = [pd.name for pd in builder.prod_process_definitions()]

    assert "turso" not in names


def test_turso_daemon_definition_points_at_the_bench_root_and_socket(tmp_path: Path) -> None:
    bench = make_bench(tmp_path, db_type="turso")
    builder = ProcessDefinitionBuilder(bench, Path("/env/bin/python"), watch_admin_js=False)

    definition = builder.turso_daemon_definition()

    assert str(bench.turso_socket) in definition.argv
    assert str(bench.path) in definition.argv
    assert definition.socket_file == bench.turso_socket
