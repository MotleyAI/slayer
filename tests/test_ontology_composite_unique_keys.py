"""Spec: ontologies/ontology-use › Identifiers are checked against dataset keys — unique keys of any width count; and
the concept-query rewrite reads a dataset directly when a composite unique key proves its identifier unique."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import dump, load
from tests._dev2475_fixtures import flights_engine, flights_model, ontology_findings, validate
from tests._dev2476_fixtures import BACKENDS, concept_query, flights, documents_engine, metric, rows_of, run

#: A one-field key of ``RUNWAY`` besides its identifying ``designator`` and ``airport_code``.
RUNWAY_ID = {"name": "id", "expression": {"sql": "airport_code || '-' || designator"}, "datatype": "String"}
IDENTIFIER = ["designator", "airport_code"]


def runway_model(*, unique_keys: list[list[str]] | None = None, typed: bool = False) -> str:
    """The flights model with ``RUNWAY.id`` its primary key, and ``unique_keys`` on ``RUNWAY`` when given."""
    document = load(flights_model(typed=typed))
    [runway] = [d for d in document["datasets"] if d["name"] == "RUNWAY"]
    runway["fields"].append(dict(RUNWAY_ID))
    runway["primary_key"] = ["id"]
    if unique_keys is not None:
        runway["unique_keys"] = unique_keys
    return dump(document)


def runway_findings(findings: list[Any]) -> list[Any]:
    return [f for f in ontology_findings(findings, "identifier") if (f.concept, f.dataset_name) == ("Runway", "RUNWAY")]


# --------------------------------------------------------------------------- #
# Identifier checks
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composite_unique_key_agrees(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A composite unique key agrees."""
    async with flights_engine(kind, tmp_path, model=runway_model(unique_keys=[IDENTIFIER])) as engine:
        runway = await engine.storage.get_dataset("RUNWAY", data_source="flights")
        assert runway is not None
        assert (list(runway.primary_key), [list(k) for k in runway.unique_keys]) == (["id"], [IDENTIFIER])
        findings = await validate(engine)
    assert ontology_findings(findings)
    assert runway_findings(findings) == []


async def test_a_reordered_composite_unique_key_agrees(tmp_path: Path) -> None:
    async with flights_engine("yaml", tmp_path, model=runway_model(unique_keys=[["airport_code", "designator"]])) \
            as engine:
        assert runway_findings(await validate(engine)) == []


async def test_a_unique_key_wider_than_the_identifier_does_not_agree(tmp_path: Path) -> None:
    model = runway_model(unique_keys=[["designator", "airport_code", "length"]])
    async with flights_engine("yaml", tmp_path, model=model) as engine:
        [found] = runway_findings(await validate(engine))
    assert sorted(found.fields) == sorted(IDENTIFIER)


async def test_an_identifier_beside_another_primary_key_is_suggested_as_a_unique_key(tmp_path: Path) -> None:
    async with flights_engine("yaml", tmp_path, model=runway_model()) as engine:
        [found] = runway_findings(await validate(engine))
    assert sorted(found.fields) == sorted(IDENTIFIER)
    assert "unique key" in found.suggestion
    assert all(name in found.suggestion for name in IDENTIFIER)
    assert "cannot" not in found.suggestion


# --------------------------------------------------------------------------- #
# The concept-query rewrite
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_composite_unique_key_reads_rows_directly(tmp_path: Path, backend: str) -> None:
    query = concept_query(metrics=[metric("count(Runway.*)", "n")])
    keyed = flights(model=runway_model(unique_keys=[IDENTIFIER], typed=True))
    async with documents_engine(keyed, backend, tmp_path / "keyed") as engine:
        assert await rows_of(engine, query) == [(2,)]
        direct = (await run(engine, query, dry_run=True)).sql or ""
    async with documents_engine(flights(model=runway_model(typed=True)), backend, tmp_path / "bare") as engine:
        assert await rows_of(engine, query) == [(2,)]
        deduplicated = (await run(engine, query, dry_run=True)).sql or ""
    assert "GROUP BY" in deduplicated.upper() or "DISTINCT" in deduplicated.upper()
    assert "RUNWAYS" in direct
    assert "DISTINCT" not in direct.upper()
    assert "GROUP BY" not in direct.upper()
