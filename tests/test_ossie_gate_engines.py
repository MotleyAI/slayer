"""Spec: compatibility/ossie-compliance › The gate runs every claimed suite on every Tier-1 database: MotherDuck is
a Tier-1 server engine whose dialect is DuckDB's; Spark is one with its own dialect, run once per image."""

from __future__ import annotations

import datetime

import pytest

import tests._ossie_gate as gate
import tests._ossie_l2_appendix as appendix
import tests._ossie_gate_suite as suite
import tests.integration._ossie_gate_servers as servers
from tests._dev2446_required_manifest import ROWS
from tests._ossie_gate import expand
from tests._ossie_gate_fixtures import (
    APPENDIX_SCHEMA, CUSTOMER, EXACT_SCHEMA, LEDGER, ODD_ORDERS, Placement, Table, gate_schemas, gate_tables, literal,
    read_back, schema_statements, seed_statements, select_statement, table_statements,
)
from tests.integration import _spark_container as spark_container

TOKEN = "t0ken1"


def test_motherduck_is_a_tier1_server_engine() -> None:
    assert "motherduck" in gate.SERVER
    assert "motherduck" not in gate.IN_PROCESS
    assert len(gate.TIER1) == 14
    assert gate.DISPLAY["motherduck"] == "MotherDuck"


def test_each_engine_maps_to_its_dialect() -> None:
    assert gate.dialect_of("motherduck") == "duckdb"
    assert all(gate.dialect_of(e) == e for e in gate.TIER1 if e != "motherduck")


def test_duckdbs_dialect_counts_once() -> None:
    """Spec scenario: DuckDB's dialect compiles once."""
    assert gate.TIER1_DIALECTS == tuple(dict.fromkeys(gate.dialect_of(e) for e in gate.TIER1))
    assert len(gate.TIER1_DIALECTS) == 13
    assert gate.TIER1_DIALECTS.count("duckdb") == 1
    assert "motherduck" not in gate.TIER1_DIALECTS


def test_the_gate_engines_setting_accepts_motherduck(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(gate.ENGINES_ENV, "motherduck")
    assert gate.required_servers() == ("motherduck",)
    assert gate.selected_servers() == ("motherduck",)


@pytest.mark.parametrize("fixture", sorted(gate_tables()))
def test_motherduck_seeds_every_fixture_as_duckdb(fixture: str) -> None:
    tables = gate_tables()[fixture]
    assert seed_statements(Placement(engine="motherduck", token=TOKEN), tables) == seed_statements(
        Placement(engine="duckdb", token=TOKEN), tables)


@pytest.mark.parametrize("table", [t for group in gate_tables().values() for t in group],
                         ids=lambda t: f"{t.schema_name or ''}.{t.name}")
def test_motherduck_reads_back_as_duckdb(table: Table) -> None:
    assert [table.stored(k, "motherduck") for _, k in table.columns] == [table.stored(k, "duckdb") for _, k in table.columns]
    for row in table.rows:
        assert read_back(table, row, engine="motherduck") == read_back(table, row, engine="duckdb")
    duckdb, motherduck = Placement(engine="duckdb", token=TOKEN), Placement(engine="motherduck", token=TOKEN)
    assert motherduck.ref(table) == duckdb.ref(table)
    assert motherduck.source("s", table.name) == duckdb.source("s", table.name)


@pytest.mark.parametrize("case", sorted(suite.CASE_STATES))
def test_every_motherduck_wide_table_cell_passes(case: str) -> None:
    assert suite.case_state(case, "motherduck").state == "pass"


@pytest.mark.parametrize("case", sorted(suite.QUERY_CASE_STATES))
def test_every_motherduck_query_case_cell_passes(case: str) -> None:
    assert expand(case, suite.QUERY_CASE_STATES[case])["motherduck"].state == "pass"


def test_the_motherduck_exact_aggregates_cell_passes() -> None:
    assert suite.exact_aggregates_state("motherduck").state == "pass"


@pytest.mark.parametrize("key", ["TOKEN", "REGION", "DATABASE"])
def test_a_required_motherduck_without_its_settings_fails_the_run(monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    """Spec scenario: MotherDuck runs on the schedule only (the job fails without the token)."""
    for name in ("TOKEN", "REGION", "DATABASE"):
        monkeypatch.setenv(f"SLAYER_MOTHERDUCK_{name}", "x")
    monkeypatch.delenv(f"SLAYER_MOTHERDUCK_{key}")
    monkeypatch.setenv(gate.ENGINES_ENV, "motherduck")
    with pytest.raises(pytest.fail.Exception, match="motherduck"):
        with servers.motherduck_provider():
            pass


def test_an_unrequired_motherduck_without_its_token_skips(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SLAYER_MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.setenv(gate.ENGINES_ENV, "postgres")
    with pytest.raises(pytest.skip.Exception, match="motherduck"):
        with servers.motherduck_provider():
            pass


# --------------------------------------------------------------------------- #
# Spark
# --------------------------------------------------------------------------- #
SPARK = Placement(engine="spark", token=TOKEN)


def test_spark_is_a_tier1_server_engine_with_its_own_dialect() -> None:
    assert "spark" in gate.SERVER
    assert "spark" not in gate.IN_PROCESS
    assert gate.DISPLAY["spark"] == "Spark"
    assert gate.dialect_of("spark") == "spark"
    assert "spark" in gate.TIER1_DIALECTS
    assert "databricks" not in gate.TIER1


def test_the_gate_engines_setting_accepts_spark(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(gate.ENGINES_ENV, "spark")
    assert gate.required_servers() == ("spark",)
    assert gate.selected_servers() == ("spark",)


def test_the_gate_runs_spark_once_per_image(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: The gate runs on Spark (3.5 and the newest 4)."""
    monkeypatch.setenv(gate.ENGINES_ENV, "spark")
    monkeypatch.delenv(spark_container.IMAGE_ENV, raising=False)
    runs = servers.server_runs()
    assert [run.image for run in runs] == list(spark_container.IMAGES)
    assert [run.id for run in runs] == ["spark-3.5.10", "spark-4.3.0"]
    assert {run.engine for run in runs} == {"spark"}


@pytest.mark.parametrize("image", spark_container.IMAGES)
def test_one_spark_image_narrows_the_gate_to_it(monkeypatch: pytest.MonkeyPatch, image: str) -> None:
    monkeypatch.setenv(gate.ENGINES_ENV, "spark")
    monkeypatch.setenv(spark_container.IMAGE_ENV, image)
    assert [run.image for run in servers.server_runs()] == [image]


def test_every_other_server_engine_runs_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(gate.ENGINES_ENV, raising=False)
    monkeypatch.delenv(spark_container.IMAGE_ENV, raising=False)
    runs = servers.server_runs()
    assert [run.id for run in runs if run.engine != "spark"] == [e for e in gate.SERVER if e != "spark"]
    assert len({run.id for run in runs}) == len(runs) == len(gate.SERVER) + 1


def _no_docker() -> None:
    raise RuntimeError("no daemon")


def test_a_required_spark_without_docker_fails_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A Spark version that cannot start fails the run."""
    monkeypatch.setenv(gate.ENGINES_ENV, "spark")
    monkeypatch.setattr(spark_container, "IMPORT_ERROR", None)
    monkeypatch.setattr(servers.docker, "from_env", _no_docker)
    with pytest.raises(pytest.fail.Exception, match="spark"):
        with servers.spark_provider(spark_container.IMAGES[0]):
            pass


def test_a_required_spark_without_its_driver_fails_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A Spark version that cannot start fails the run."""
    monkeypatch.setenv(gate.ENGINES_ENV, "spark")
    monkeypatch.setattr(spark_container, "IMPORT_ERROR", ImportError("No module named 'impala'"))
    with pytest.raises(pytest.fail.Exception, match="spark.*impala"):
        with servers.spark_provider(spark_container.IMAGES[0]):
            pass


def test_an_unrequired_spark_without_docker_skips(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(gate.ENGINES_ENV, "postgres")
    monkeypatch.setattr(spark_container, "IMPORT_ERROR", None)
    monkeypatch.setattr(servers.docker, "from_env", _no_docker)
    with pytest.raises(pytest.skip.Exception, match="spark"):
        with servers.spark_provider(spark_container.IMAGES[0]):
            pass


def test_an_unknown_spark_image_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(spark_container.IMAGE_ENV, "apache/spark:2.4.0")
    with pytest.raises(AssertionError, match=spark_container.IMAGE_ENV):
        spark_container.images()


def test_spark_keeps_each_fixture_schema_in_a_database() -> None:
    assert schema_statements(SPARK, EXACT_SCHEMA) == [f"CREATE DATABASE {EXACT_SCHEMA}_{TOKEN}"]
    statements = seed_statements(SPARK)
    assert [s for s in statements if s.startswith("CREATE DATABASE")] == [
        f"CREATE DATABASE {name}_{TOKEN}" for name in gate_schemas()]
    assert not [s for s in statements if s.startswith("CREATE SCHEMA")]
    assert SPARK.source(APPENDIX_SCHEMA, "orders") == f"{APPENDIX_SCHEMA}_{TOKEN}.orders"


def test_spark_tables_are_parquet_with_sparks_types() -> None:
    create, insert = table_statements(SPARK, LEDGER)
    assert create == f"CREATE TABLE {EXACT_SCHEMA}_{TOKEN}.ledger (id INT, amount DECIMAL(18,4)) USING parquet"
    assert insert.startswith(f"INSERT INTO {EXACT_SCHEMA}_{TOKEN}.ledger VALUES (1, 12345678901234.5678)")
    creates = [s for s in seed_statements(SPARK) if s.startswith("CREATE TABLE")]
    assert creates
    assert all(s.endswith(" USING parquet") for s in creates)
    typed = Table(name="t", columns=(("i", "INT"), ("d", "DOUBLE"), ("s", "TEXT"), ("b", "BOOLEAN"), ("day", "DATE"),
                                     ("at", "TIMESTAMP"), ("n", "DECIMAL")))
    assert table_statements(SPARK, typed) == [
        "CREATE TABLE t (i INT, d DOUBLE, s STRING, b BOOLEAN, day DATE, at TIMESTAMP_NTZ, n DECIMAL(18,4)) "
        "USING parquet"]


def test_spark_quotes_odd_and_mixed_case_names_with_backticks() -> None:
    assert table_statements(SPARK, ODD_ORDERS)[0] == (
        "CREATE TABLE odd_orders (id STRING, `Order Total` INT, `1st` INT, `Select` STRING) USING parquet")
    assert select_statement(SPARK, CUSTOMER) == "SELECT id, `externalId` FROM `Customer`"


def test_spark_literals() -> None:
    """A quote and a backslash are backslash-escaped; a naive timestamp is a ``TIMESTAMP_NTZ`` literal."""
    assert literal("a'b", "TEXT", "spark") == r"'a\'b'"
    assert literal("a\\b", "TEXT", "spark") == r"'a\\b'"
    assert literal(datetime.datetime(2024, 1, 2, 3, 4, 5), "TIMESTAMP", "spark") == "TIMESTAMP_NTZ '2024-01-02 03:04:05'"
    assert literal(datetime.date(2024, 1, 2), "DATE", "spark") == "DATE '2024-01-02'"
    assert literal(True, "BOOLEAN", "spark") == "TRUE"
    assert literal(None, "TEXT", "spark") == "NULL"


@pytest.mark.parametrize("row", ROWS, ids=lambda r: r.id)
def test_every_spark_layer1_cell_passes(row) -> None:
    assert row.state("spark").state == "pass"


@pytest.mark.parametrize("case", sorted(suite.CASE_STATES))
def test_every_spark_wide_table_cell_passes(case: str) -> None:
    assert suite.case_state(case, "spark").state == "pass"


@pytest.mark.parametrize("case", sorted(suite.QUERY_CASE_STATES))
def test_every_spark_query_case_cell_passes(case: str) -> None:
    assert expand(case, suite.QUERY_CASE_STATES[case])["spark"].state == "pass"


@pytest.mark.parametrize("example", sorted(appendix.EXAMPLE_STATES))
def test_every_spark_appendix_cell_passes(example: str) -> None:
    assert appendix.example_state(example, "spark").state == "pass"


@pytest.mark.parametrize("family", sorted(suite.GENERATED_FAMILY_STATES))
def test_every_spark_generated_family_cell_passes(family: str) -> None:
    assert expand(family, suite.GENERATED_FAMILY_STATES[family])["spark"].state == "pass"


def test_the_spark_exact_aggregates_cell_passes() -> None:
    assert suite.exact_aggregates_state("spark").state == "pass"
