"""Spec: compatibility/ossie-compliance › The gate runs every claimed suite on every Tier-1 database: MotherDuck is
a Tier-1 server engine whose dialect is DuckDB's."""

from __future__ import annotations

import pytest

import tests._ossie_gate as gate
import tests._ossie_gate_suite as suite
import tests.integration._ossie_gate_servers as servers
from tests._ossie_gate import expand
from tests._ossie_gate_fixtures import Placement, Table, gate_tables, read_back, seed_statements

TOKEN = "t0ken1"


def test_motherduck_is_a_tier1_server_engine() -> None:
    assert "motherduck" in gate.SERVER
    assert "motherduck" not in gate.IN_PROCESS
    assert len(gate.TIER1) == 13
    assert gate.DISPLAY["motherduck"] == "MotherDuck"


def test_each_engine_maps_to_its_dialect() -> None:
    assert gate.dialect_of("motherduck") == "duckdb"
    assert all(gate.dialect_of(e) == e for e in gate.TIER1 if e != "motherduck")


def test_duckdbs_dialect_counts_once() -> None:
    """Spec scenario: DuckDB's dialect compiles once."""
    assert gate.TIER1_DIALECTS == tuple(dict.fromkeys(gate.dialect_of(e) for e in gate.TIER1))
    assert len(gate.TIER1_DIALECTS) == 12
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
