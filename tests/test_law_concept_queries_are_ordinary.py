"""Law (ontology §3.5): a query over an ontology is rewritten into a query over the mapped datasets before it is
planned; nothing downstream of the rewrite reads a concept."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from slayer.core.query import SlayerQuery
from tests._dev2474_fixtures import FLIGHTS_DS, SAP, SAP_DS
from tests._dev2476_fixtures import (
    IS_DELAYED_RULE, PEOPLE, PEOPLE_DS, SHOP, SHOP_DS, TAX_10, TAX_12, Documents, concept_query, derived, dim,
    flights, flights_with, metric, offline_engine_store, people, read_names, rewritten, sap, shop,
)

SLAYER = Path(__file__).resolve().parent.parent / "slayer"
#: Everything that plans, lowers or runs a query.
DOWNSTREAM = ("sql", "database", "ir", "engine/compile", "engine/population", "engine/cardinality", "engine/plan.py",
              "engine/ranked_planner.py", "engine/binding.py", "engine/bind_inputs.py", "engine/elaborate.py",
              "engine/stage_ordering.py", "engine/bundle_builder.py")


def downstream_files() -> list[Path]:
    found: list[Path] = []
    for entry in DOWNSTREAM:
        path = SLAYER / entry
        assert path.exists(), entry
        found += sorted(path.rglob("*.py")) if path.is_dir() else [path]
    return found


def imported(tree: ast.AST, *, path: Path) -> set[str]:
    """The modules ``tree`` (the source of ``path``) imports, relative imports resolved."""
    package = path.relative_to(SLAYER.parent).with_suffix("").parts[:-1]
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            base = package[: len(package) - (node.level - 1)] if node.level else ()
            module = ".".join([*base, *([node.module] if node.module else [])])
            names |= {module, *(f"{module}.{alias.name}" for alias in node.names)}
    return names


def test_a_relative_import_is_resolved() -> None:
    path = SLAYER / "engine" / "compile" / "planner.py"
    assert "slayer.ontology.rewrite" in imported(ast.parse("from ...ontology import rewrite"), path=path)


@pytest.mark.parametrize("path", downstream_files(), ids=lambda p: p.relative_to(SLAYER).as_posix())
def test_nothing_downstream_reads_a_concept(path: Path) -> None:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    assert not {name for name in imported(tree, path=path) if name.startswith("slayer.ontology")}
    assert not [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr == "ontology"]


CASES: dict[str, tuple[Any, str, dict[str, Any]]] = {
    "a value": (flights, FLIGHTS_DS, concept_query(dimensions=[dim("Airport.code", "c"), dim("Airport.name", "n")])),
    "a path": (flights, FLIGHTS_DS, concept_query(dimensions=[dim("Flight.route.departure.city.name", "c")],
                                                 metrics=[metric("count(Flight.*)", "n")])),
    "a unary relationship": (flights, FLIGHTS_DS, concept_query(metrics=[metric("count(Flight.*)", "n")],
                                                               filter=["NOT Flight.canceled"])),
    "an aggregate rule": (flights, FLIGHTS_DS, concept_query(dimensions=[dim("Route.average_arrival_delay", "d")])),
    "a rule over a rule": (
        lambda: flights(ontology=flights_with("Airport", derived("is_delayed", rules=[IS_DELAYED_RULE]))), FLIGHTS_DS,
        concept_query(dimensions=[dim("Airport.is_delayed", "d")])),
    "a derived concept": (sap, SAP_DS, concept_query(ontology=SAP, metrics=[metric("count(Customer.*)", "n")])),
    "a union of rules": (lambda: people(taxed_at=[TAX_10, TAX_12], taxed_multiplicity=None), PEOPLE_DS,
                         concept_query(ontology=PEOPLE, dimensions=[dim("Person.taxed_at", "t")])),
    "a ternary relationship": (shop, SHOP_DS, concept_query(ontology=SHOP,
                                                            dimensions=[dim("Item.sold_in_for.Store.nr", "s")])),
    "a root-less query": (flights, FLIGHTS_DS, concept_query(
        dimensions=[dim("Carrier.name", "c")], metrics=[metric("count(Flight.operated_by.code)", "n")])),
}


@pytest.mark.parametrize("case", CASES)
async def test_the_rewrite_emits_an_ordinary_query(tmp_path: Path, case: str) -> None:
    make, data_source, query = CASES[case]
    documents: Documents = make()
    storage = await offline_engine_store(documents, tmp_path)
    entries = rewritten([query], await storage.ontology_use(data_source))
    known = set(await storage.list_datasets(data_source)) | {e.name for e in entries if e.name} | {"time_spine"}
    assert entries
    for entry in entries:
        assert "ontology" not in entry.model_dump(mode="json", exclude_none=True), entry
        assert read_names(entry) <= known, entry


async def test_a_query_without_an_ontology_is_not_rewritten(tmp_path: Path) -> None:
    storage = await offline_engine_store(flights(), tmp_path)
    ordinary = {"population": "FLIGHT", "metrics": [metric("count(FLIGHT.*)", "n")]}
    assert rewritten([ordinary], await storage.ontology_use(FLIGHTS_DS)) == [SlayerQuery.model_validate(ordinary)]
