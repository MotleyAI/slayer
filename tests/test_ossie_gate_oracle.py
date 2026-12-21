"""Spec: compatibility/ossie-compliance › Oracle in the gate: release selection, one declaration per cell, the
empty-text rule, boolean normalisation per release, its seed, and names Oracle identifiers cannot hold."""

from __future__ import annotations

import datetime
from decimal import Decimal
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

import tests._ossie_gate_suite as suite
from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import store_document
import tests._ossie_l2_appendix as appendix
from tests._dev2446_required_manifest import ROWS
from tests._ossie_gate import (
    DISPLAY, ENGINES_ENV, ORACLE_RELEASE_ENV, ORACLE_RELEASES, PASS, SERVER, TIER1, declaration_problems, int_booleans,
    logical_problem, multiset_problem, oracle_release, passes, release_problem, selected_servers,
)
from tests._ossie_gate_fixtures import (
    LEDGER, ODD_NAMES_DS, ODD_NAMES_MODEL, Placement, Table, column_type, seed_statements, table_statements,
)
from tests._ossie_gate_suite import ODD_NAMES_QUERY, case_state, cases, exact_aggregates_state, query_cases

ORACLE = "oracle"


# --------------------------------------------------------------------------- #
# One Tier-1 entry, every release
# --------------------------------------------------------------------------- #
def test_oracle_is_one_tier1_server_engine() -> None:
    assert TIER1.count(ORACLE) == 1
    assert ORACLE in SERVER
    assert DISPLAY[ORACLE] == "Oracle"
    assert ORACLE_RELEASES == (18, 21, 23)


@pytest.mark.parametrize(("value", "release"), [("18", 18), ("21", 21), ("23", 23), (" 21 ", 21)])
def test_the_release_env_selects_the_release(monkeypatch: pytest.MonkeyPatch, value: str, release: int) -> None:
    monkeypatch.setenv(ORACLE_RELEASE_ENV, value)
    assert oracle_release() == release


def test_an_unset_release_is_23ai(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ORACLE_RELEASE_ENV, raising=False)
    assert oracle_release() == 23


@pytest.mark.parametrize("value", ["19", "23ai", "12", "x"])
def test_an_unknown_release_fails_the_run(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(ORACLE_RELEASE_ENV, value)
    monkeypatch.setenv(ENGINES_ENV, ORACLE)
    with pytest.raises(ValueError, match=ORACLE_RELEASE_ENV):
        oracle_release()
    with pytest.raises(ValueError, match=ORACLE_RELEASE_ENV):
        selected_servers()


def test_an_unknown_release_is_ignored_when_oracle_is_not_selected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ORACLE_RELEASE_ENV, "19")
    monkeypatch.setenv(ENGINES_ENV, "postgres")
    assert selected_servers() == ("postgres",)


def test_a_release_differing_from_the_selection_fails() -> None:
    """The provider reports the release it started; any other than the selected one fails the run."""
    assert release_problem(ORACLE, started=21, selected=21) is None
    assert release_problem(ORACLE, started=21, selected=18) is not None


def test_a_cell_has_one_oracle_state_not_one_per_release() -> None:
    """A release whose result differs from the one declared state fails its strict cell."""
    assert declaration_problems({"x": (PASS,)}, ["x"]) == []
    per_release = (passes(*(e for e in TIER1 if e != ORACLE)), passes("oracle-18"))
    assert declaration_problems({"x": per_release}, ["x"]) == ["x: no state on oracle", "x: unknown engine oracle-18"]


def test_every_oracle_wide_table_query_case_and_exact_aggregates_cell_passes() -> None:
    assert all(case_state(c.name, ORACLE).state == "pass" for c in cases())
    assert all(suite.query_case_state(c.name, ORACLE).state == "pass" for c in query_cases())
    assert exact_aggregates_state(ORACLE) == PASS
    assert all(appendix.example_state(e.name, ORACLE).state == "pass" for e in appendix.EXAMPLES)


def test_every_oracle_layer1_cell_passes() -> None:
    """Oracle translates every construct of the gate, ``REGEXP_COUNT`` of a pattern that cannot match empty included."""
    assert [r.id for r in ROWS if r.kind != "reserved" and r.state(ORACLE).state != "pass"] == []


# --------------------------------------------------------------------------- #
# Comparison
# --------------------------------------------------------------------------- #
def test_an_empty_string_on_oracle() -> None:
    """Spec scenario: An empty string on Oracle."""
    assert logical_problem(None, "", engine=ORACLE) is None
    assert logical_problem(None, "", engine="postgres") is not None


def test_the_empty_text_rule_matches_null_only() -> None:
    assert logical_problem("x", "", engine=ORACLE) is not None
    assert logical_problem(0, "", engine=ORACLE) is not None
    assert logical_problem(None, "a", engine=ORACLE) is not None
    assert logical_problem("", "", engine="postgres") is None
    assert multiset_problem([("a", None)], [("a", "")], engine=ORACLE) is None
    assert multiset_problem([("a", None)], [("a", "")], engine="duckdb") is not None


@pytest.mark.parametrize(("release", "integer"), [(18, True), (21, True), (23, False)])
def test_oracle_booleans_are_integers_before_23ai(release: int, integer: bool) -> None:
    assert int_booleans(ORACLE, release=release) is integer
    assert (logical_problem(1, True, engine=ORACLE, release=release) is None) is integer
    assert (logical_problem(0, False, engine=ORACLE, release=release) is None) is integer
    assert logical_problem(True, True, engine=ORACLE, release=release) is None
    assert logical_problem(1, False, engine=ORACLE, release=release) is not None


@pytest.mark.parametrize(("value", "integer"), [("18", True), ("21", True), ("23", False), (None, False)])
def test_boolean_normalisation_follows_the_selected_release(monkeypatch: pytest.MonkeyPatch, value: str | None,
                                                            integer: bool) -> None:
    if value is None:
        monkeypatch.delenv(ORACLE_RELEASE_ENV, raising=False)
    else:
        monkeypatch.setenv(ORACLE_RELEASE_ENV, value)
    assert (logical_problem(1, True, engine=ORACLE) is None) is integer


def test_other_engines_keep_their_boolean_representation() -> None:
    assert int_booleans("sqlite")
    assert int_booleans("mysql")
    assert int_booleans("tsql")
    assert not int_booleans("postgres")
    assert not int_booleans("duckdb")


# --------------------------------------------------------------------------- #
# Seeding
# --------------------------------------------------------------------------- #
FLAGS = Table(schema_name="appendix", name="flags",
              columns=(("id", "INT"), ("ok", "BOOLEAN"), ("note", "TEXT"), ("d", "DATE"), ("ts", "TIMESTAMP"),
                       ("x", "DOUBLE")),
              rows=((1, True, "it's", datetime.date(2024, 1, 31), datetime.datetime(2024, 1, 15, 10, 30), 2.5),
                    (2, False, None, None, None, None)))


@pytest.mark.parametrize("release", ORACLE_RELEASES)
def test_oracle_seeds_with_insert_all_on_every_release(release: int) -> None:
    """Multi-row ``VALUES`` needs 23ai: every release gets ``INSERT ALL … SELECT 1 FROM dual``."""
    placement = Placement(engine=ORACLE, token="t", release=release)
    create, insert = table_statements(placement, FLAGS)
    assert create.startswith("CREATE TABLE appendix_t.flags (")
    assert insert.startswith("INSERT ALL INTO appendix_t.flags VALUES (1, ")
    assert insert.count("INTO appendix_t.flags VALUES") == 2
    assert insert.endswith(" SELECT 1 FROM dual")
    assert "DATE '2024-01-31'" in insert
    assert "TIMESTAMP '2024-01-15 10:30:00'" in insert
    assert "'it''s'" in insert


@pytest.mark.parametrize(("release", "column", "true"), [(18, "NUMBER(1)", "1"), (21, "NUMBER(1)", "1"),
                                                         (23, "BOOLEAN", "TRUE")])
def test_oracle_booleans_are_integers_in_the_seed_before_23ai(release: int, column: str, true: str) -> None:
    placement = Placement(engine=ORACLE, release=release)
    assert column_type(placement, "BOOLEAN") == column
    create, insert = table_statements(placement, FLAGS)
    assert f"ok {column}" in create
    assert insert.startswith(f"INSERT ALL INTO appendix.flags VALUES (1, {true}, ")


def test_a_long_oracle_seed_is_split() -> None:
    table = Table(name="many", columns=(("id", "INT"),), rows=tuple((i,) for i in range(250)))
    inserts = table_statements(Placement(engine=ORACLE, release=18), table)[1:]
    assert [s.count("INTO many VALUES") for s in inserts] == [100, 100, 50]


def test_oracle_keeps_every_digit_of_the_exact_amounts() -> None:
    _, create, insert = seed_statements(Placement(engine=ORACLE, release=18), [LEDGER])
    assert create == "CREATE TABLE exact.ledger (id NUMBER(19), amount NUMBER(18,4))"
    assert all(f", {a})" in insert for a in (Decimal("12345678901234.5678"), Decimal("12345678901234.5681")))


def test_an_oracle_schema_is_a_user() -> None:
    (create_user,) = seed_statements(Placement(engine=ORACLE, token="t", release=21), [FLAGS])[:1]
    assert create_user.startswith("CREATE USER appendix_t IDENTIFIED BY ")


@pytest.mark.parametrize("release", ORACLE_RELEASES)
def test_every_oracle_seed_statement_parses(release: int) -> None:
    for statement in seed_statements(Placement(engine=ORACLE, token="abc", release=release)):
        assert sqlglot.parse_one(statement, read=ORACLE) is not None, statement


# --------------------------------------------------------------------------- #
# Names Oracle identifiers cannot hold
# --------------------------------------------------------------------------- #
async def test_no_oracle_identifier_holds_a_double_quote(tmp_path: Path) -> None:
    """Result aliases spelled as references hold ``"``; an Oracle quoted identifier cannot (ORA-01741)."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(DatasourceConfig(name=ODD_NAMES_DS, type=ORACLE, host="h", username="u",
                                                   password="p", service_name="s"))
    await store_document(storage, ODD_NAMES_MODEL, data_source=ODD_NAMES_DS)
    odd = SlayerQueryEngine(storage=storage)
    try:
        response = await odd.execute(ODD_NAMES_QUERY, dry_run=True)
    finally:
        await odd.aclose()
    assert response.sql is not None
    names = [i.this for i in sqlglot.parse_one(response.sql, read=ORACLE).find_all(exp.Identifier)]
    assert [n for n in names if '"' in n] == [], response.sql
