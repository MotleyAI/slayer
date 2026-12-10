"""Reading ``requires`` through the formula reader changes no check.

Spec: ontologies/concept-queries › Reading requires through the formula reader changes no check. The expectations
were captured before the change: the matrix from ``read_requires``, the goldens from ``captured``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from slayer.core.syntax import read_requires, requires_violation
from tests._dev2474_fixtures import FLIGHTS_DS, SAP_DS
from tests._dev2475_fixtures import flights_engine, inspect_json, ontology_findings, validate
from tests._dev2476_fixtures import documents_engine, sap

GOLDENS = Path(__file__).parent / "fixtures" / "dev2476_requires_before"

#: entry → (kind, variable, path), as classified before the change.
MATRIX: dict[str, tuple[str, str | None, tuple[str, ...]]] = {
    "X > 1": ("plain", "X", ()),
    "1 <= X": ("plain", "X", ()),
    "X == 'A' OR X == 'B'": ("plain", "X", ()),
    "NOT (X > 50)": ("plain", "X", ()),
    "Airport.latitude": ("path", None, ("Airport", "latitude")),
    "Flight.route.departure": ("other", None, ()),
    "X <> 1": ("plain", "X", ()),
    "X = 1": ("plain", "X", ()),
    "X IN (1, 2)": ("plain", "X", ()),
    "X NOT IN (1, 2)": ("plain", "X", ()),
    "X IN [1, 2]": ("plain", "X", ()),
    "X NOT IN [1, 2]": ("plain", "X", ()),
    "X IN[1,2]": ("plain", "X", ()),
    "X IN (1, 2,)": ("plain", "X", ()),
    "X == NULL": ("plain", "X", ()),
    "X != NULL": ("plain", "X", ()),
    "X IN (NULL)": ("plain", "X", ()),
    "X > 1 -- a comment": ("plain", "X", ()),
    "X > /* a comment */ 1": ("plain", "X", ()),
    "X > +1": ("plain", "X", ()),
    "X > 1e9999999999999999999": ("other", None, ()),
    "X > " + " + ".join(["1"] * 1500): ("other", None, ()),
    "X >= -5": ("plain", "X", ()),
    "-X > 0": ("other", None, ()),
    "LENGTH(X) <= 10": ("other", None, ()),
    '"X" > 1': ("other", None, ()),
    "X < Y": ("other", None, ()),
    "COUNT[Airport] > 0": ("other", None, ()),
    "Flight.operated_by(Aircraft.carrier)": ("other", None, ()),
    "NOT Route.departure(Airport)": ("other", None, ()),
    "Person.earns >": ("other", None, ()),
}


@pytest.mark.parametrize("entry", MATRIX)
def test_the_classification_matrix(entry: str) -> None:
    """Spec scenario: The classification matrix."""
    reading = read_requires(entry)
    assert (reading.kind, reading.variable, tuple(reading.path)) == MATRIX[entry]


def test_a_bracketed_list_is_checked_like_a_parenthesised_one() -> None:
    bracketed = requires_violation("Score IN [1, 2]", variable="Score", expression="score")
    assert bracketed == requires_violation("Score IN (1, 2)", variable="Score", expression="score")


def test_equals_and_not_equals_keep_their_checked_meaning() -> None:
    assert read_requires("X = 1").tree == read_requires("X == 1").tree
    assert read_requires("X <> 1").tree == read_requires("X != 1").tree


async def captured(engine: Any, data_source: str) -> dict[str, Any]:
    """The ontology findings of ``data_source`` and each field's domains and not-checked entries."""
    findings = sorted(json.dumps(f.model_dump(mode="json"), sort_keys=True, default=str)
                      for f in ontology_findings(await validate(engine, data_source)))
    fields: dict[str, Any] = {}
    for name in sorted(await engine.storage.list_datasets(data_source)):
        payload = await inspect_json(engine.storage, f"{data_source}.{name}", "dataset", sections=["fields"],
                                     compact=False)
        for field in payload.get("fields") or []:
            noted = [[c["concept"], c.get("domains"), c.get("not_checked")] for c in field.get("concepts") or []]
            if noted:
                fields[f"{name}.{field['name']}"] = noted
    return {"findings": [json.loads(f) for f in findings], "fields": fields}


def golden(name: str) -> dict[str, Any]:
    return json.loads((GOLDENS / f"{name}.json").read_text(encoding="utf-8"))


async def test_flights_are_unchanged(tmp_path: Path) -> None:
    """Spec scenario: Flights and SAP are unchanged."""
    async with flights_engine("yaml", tmp_path) as engine:
        assert await captured(engine, FLIGHTS_DS) == golden("flights")


async def test_sap_is_unchanged(tmp_path: Path) -> None:
    """Spec scenario: Flights and SAP are unchanged."""
    async with documents_engine(sap(), "duckdb", tmp_path) as engine:
        assert await captured(engine, SAP_DS) == golden("sap")
