"""Spec: compatibility/ossie-compliance › The gate runs every claimed suite on every Tier-1 database: a case script's
data and model are the ones the script names, and the gate keeps no fixture list of its own."""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

import pytest

import tests._dev2217_fixtures as wide_fixtures
import tests._ossie_case_scripts as scripts
import tests._ossie_gate_fixtures as gate_fixtures
from tests._ossie_case_scripts import CaseScriptError, read_case, read_query_cases

REPO = Path(__file__).resolve().parent.parent
#: The gate harness: none of it may name a fixture.
HARNESS = ("tests/_ossie_gate.py", "tests/_ossie_gate_fixtures.py", "tests/_ossie_gate_spec.py",
           "tests/_ossie_gate_suite.py", "tests/_ossie_case_scripts.py", "tests/_dev2217_fixtures.py",
           "tests/test_ossie_gate.py", "tests/test_ossie_gate_compile.py", "tests/integration/_ossie_gate_servers.py",
           "tests/integration/test_integration_ossie_gate.py")
HISTORY_CASES = ("a29_cardinality_violated_by_group", "a30_cardinality_violated_by_filter",
                 "a31_cardinality_violated_by_group_and_filter")
WIDE_SCRIPT = ('connect("{data}");\nmodelFile("{model}", "{path}");\n'
               'executeLower("{model}", {{"dimensions": [], "metrics": ["orders.n"]}});\n> error: E_NAME_NOT_FOUND\n')
QUERY_SCRIPT = ('connect("{data}");\nmodelFile("{model}", "{path}");\nexecuteExpand(SELECT 1);\n'
                '> error: unknown\n')


def inventory(root: Path | None = None) -> list[Any]:
    """The fixture inventory built from the case scripts under ``root`` (default: the corpus root)."""
    build = getattr(importlib.import_module("tests._ossie_case_scripts"), "fixture_inventory")
    return build() if root is None else build(root)


def _fixture(directory: Path, name: str, *, model: str | None = None) -> None:
    (directory / name).mkdir(parents=True, exist_ok=True)
    (directory / name / f"{name}.sql").write_text("CREATE TABLE t (x INTEGER);\n", encoding="utf-8")
    (directory / name / f"{model or name + '_model'}.ossie.yaml").write_text("name: m\n", encoding="utf-8")


def _script(directory: Path, case: str, *, data: str, model: str, path: str, query: bool = False) -> Path:
    script = directory / f"{case}.ost"
    script.write_text((QUERY_SCRIPT if query else WIDE_SCRIPT).format(data=data, model=model, path=path),
                      encoding="utf-8")
    return script


def _root(tmp_path: Path) -> tuple[Path, Path, Path]:
    root = tmp_path / "ossie"
    wide, query = root / "compliance" / "wide_table", root / "compliance" / "query"
    wide.mkdir(parents=True)
    query.mkdir(parents=True)
    return root, wide, query


# --------------------------------------------------------------------------- #
# A script names its own fixture
# --------------------------------------------------------------------------- #
def test_a_script_reads_the_fixture_beside_it(tmp_path: Path) -> None:
    _, wide, _ = _root(tmp_path)
    _fixture(wide, "zoo")
    case = read_case(_script(wide, "a01_zoo", data="zoo", model="zoo_model", path="zoo/zoo_model.ossie.yaml"))
    assert (case.data, case.data_path) == ("zoo", wide / "zoo" / "zoo.sql")
    assert (case.model, case.model_path) == ("zoo_model", wide / "zoo" / "zoo_model.ossie.yaml")


def test_a_query_script_reads_the_fixture_beside_it(tmp_path: Path) -> None:
    _, _, query = _root(tmp_path)
    _fixture(query, "zoo")
    (case,) = read_query_cases(_script(query, "a01_zoo", data="zoo", model="zoo_model",
                                       path="zoo/zoo_model.ossie.yaml", query=True))
    assert (case.data, case.data_path) == ("zoo", query / "zoo" / "zoo.sql")


def test_a_script_naming_a_missing_fixture_fails_naming_the_script_and_the_fixture(tmp_path: Path) -> None:
    """A script naming a missing fixture fails the gate."""
    _, wide, _ = _root(tmp_path)
    _fixture(wide, "zoo")
    script = _script(wide, "a01_nowhere", data="nowhere", model="zoo_model", path="zoo/zoo_model.ossie.yaml")
    with pytest.raises(CaseScriptError) as raised:
        read_case(script)
    assert str(script) in str(raised.value)
    assert "nowhere" in str(raised.value)


def test_a_script_naming_a_missing_model_fails_naming_the_script(tmp_path: Path) -> None:
    _, wide, _ = _root(tmp_path)
    _fixture(wide, "zoo")
    script = _script(wide, "a01_zoo", data="zoo", model="gone_model", path="zoo/gone_model.ossie.yaml")
    with pytest.raises(CaseScriptError) as raised:
        read_case(script)
    assert str(script) in str(raised.value)
    assert "gone_model" in str(raised.value)


# --------------------------------------------------------------------------- #
# The inventory
# --------------------------------------------------------------------------- #
def test_the_inventory_is_every_fixture_and_model_the_scripts_name(tmp_path: Path) -> None:
    root, wide, query = _root(tmp_path)
    _fixture(wide, "zoo")
    _fixture(wide, "zoo", model="zoo_alt_model")
    _fixture(query, "farm")
    _script(wide, "a01_zoo", data="zoo", model="zoo_model", path="zoo/zoo_model.ossie.yaml")
    _script(wide, "a02_zoo", data="zoo", model="zoo_model", path="zoo/zoo_model.ossie.yaml")
    _script(wide, "a03_zoo_alt", data="zoo", model="zoo_alt_model", path="zoo/zoo_alt_model.ossie.yaml")
    _script(query, "a01_farm", data="farm", model="farm_model", path="farm/farm_model.ossie.yaml", query=True)
    entries = {(e.connect, e.sql_path, e.model, e.model_path) for e in inventory(root)}
    assert entries == {
        ("zoo", wide / "zoo" / "zoo.sql", "zoo_model", wide / "zoo" / "zoo_model.ossie.yaml"),
        ("zoo", wide / "zoo" / "zoo.sql", "zoo_alt_model", wide / "zoo" / "zoo_alt_model.ossie.yaml"),
        ("farm", query / "farm" / "farm.sql", "farm_model", query / "farm" / "farm_model.ossie.yaml"),
    }


def test_a_model_name_loaded_from_two_files_fails_naming_both_scripts(tmp_path: Path) -> None:
    root, wide, _ = _root(tmp_path)
    _fixture(wide, "zoo")
    _fixture(wide, "zoo", model="other")
    first = _script(wide, "a01_zoo", data="zoo", model="zoo_model", path="zoo/zoo_model.ossie.yaml")
    second = _script(wide, "a02_zoo", data="zoo", model="zoo_model", path="zoo/other.ossie.yaml")
    with pytest.raises(CaseScriptError) as raised:
        inventory(root)
    assert first.name in str(raised.value)
    assert second.name in str(raised.value)


def test_the_corpus_inventory_holds_every_fixture_its_scripts_connect_to() -> None:
    entries = {(e.connect, e.model) for e in inventory()}
    assert {("retail", "retail_model"), ("stores", "stores_model"), ("stores", "stores_ambiguous_model"),
            ("history", "history_model"), ("scott", "scott_model")} <= entries


# --------------------------------------------------------------------------- #
# No fixture list in the gate
# --------------------------------------------------------------------------- #
def test_a_new_upstream_fixture_runs_with_no_gate_declaration() -> None:
    """A new upstream fixture runs with no change to the gate: history is seeded, its model stored, its cases run."""
    history = {c.name: c for c in scripts.cases() if c.data == "history"}
    assert set(history) == set(HISTORY_CASES)
    assert {c.model for c in history.values()} == {"history_model"}
    assert "history" in gate_fixtures.gate_tables()
    assert all("history" not in (REPO / path).read_text(encoding="utf-8") for path in HARNESS)


def test_the_gate_keeps_no_fixture_map() -> None:
    kept = [f"{module.__name__}.{name}" for module, names in (
        (wide_fixtures, ("DATA", "FIXTURES")), (scripts, ("QUERY_DATA",)), (gate_fixtures, ("QUERY_MODELS",)))
        for name in names if hasattr(module, name)]
    assert kept == []
