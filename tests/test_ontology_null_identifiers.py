"""A concept query reading a dataset directly through a proving key drops rows with a NULL identifier field.

Spec: ontologies/concept-queries › An ontology reads as data through its mappings (direct reads and NULL identifiers).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2474_fixtures import FLIGHTS_DS
from tests._dev2476_fixtures import BACKENDS, Documents, concept_query, documents_engine, flights, metric, rows_of, run
from tests._dev2475_fixtures import validate
from tests.test_ontology_composite_unique_keys import IDENTIFIER, runway_findings, runway_model

#: Two runways, and two rows with no ``airport_code``.
RUNWAYS = [("ATL", 9000.0, None, "08L"), ("ATL", 9000.0, None, "26R"), (None, 8000.0, None, "09"),
           (None, 8000.0, None, "27")]
COUNT = concept_query(metrics=[metric("count(Runway.*)", "n")])


def keyed_runways() -> Documents:
    """The flights trio with ``RUNWAY`` keyed by ``[designator, airport_code]`` over ``RUNWAYS``."""
    base = flights(model=runway_model(unique_keys=[IDENTIFIER], typed=True))
    return Documents(data_source=base.data_source, ontology=base.ontology, model=base.model, mappings=base.mappings,
                     tables=base.tables, rows={**base.rows, "RUNWAYS": RUNWAYS})


async def declare_not_null(engine: SlayerQueryEngine, *names: str) -> None:
    runway = await engine.storage.get_dataset("RUNWAY", data_source=FLIGHTS_DS)
    assert runway is not None
    fields = [f.model_copy(update={"not_null": True}) if f.name in names else f for f in runway.fields]
    await engine.storage.save_dataset(runway.model_copy(update={"fields": fields}))


def normalized(sql: str | None) -> str:
    return " ".join((sql or "").upper().split())


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_direct_read_drops_null_identifiers(tmp_path: Path, backend: str) -> None:
    """Scenario: A direct read drops NULL identifiers."""
    async with documents_engine(keyed_runways(), backend, tmp_path) as engine:
        assert await rows_of(engine, COUNT) == [(2,)]
        sql = normalized((await run(engine, COUNT, dry_run=True)).sql)
    assert "RUNWAYS" in sql
    assert "DISTINCT" not in sql
    assert "GROUP BY" not in sql
    assert "AIRPORT_CODE IS NULL" in sql.replace('"', "")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_field_with_non_null_evidence_is_not_tested(tmp_path: Path, backend: str) -> None:
    """Scenario: A field with non-null evidence is not tested."""
    async with documents_engine(keyed_runways(), backend, tmp_path) as engine:
        await declare_not_null(engine, "designator", "airport_code")
        sql = normalized((await run(engine, COUNT, dry_run=True)).sql)
    assert "RUNWAYS" in sql
    assert "IS NULL" not in sql
    assert "DISTINCT" not in sql


@pytest.mark.parametrize("backend", BACKENDS)
async def test_only_the_field_without_evidence_is_tested(tmp_path: Path, backend: str) -> None:
    async with documents_engine(keyed_runways(), backend, tmp_path) as engine:
        await declare_not_null(engine, "designator")
        assert await rows_of(engine, COUNT) == [(2,)]
        sql = normalized((await run(engine, COUNT, dry_run=True)).sql)
    assert sql.count("IS NULL") == 1, sql
    assert "NOT RUNWAY.AIRPORT_CODE IS NULL" in sql.replace('"', ""), sql


async def test_a_nullable_unique_key_still_agrees_as_an_identifier(tmp_path: Path) -> None:
    """Scenario: A nullable unique key still agrees as an identifier."""
    async with documents_engine(keyed_runways(), "duckdb", tmp_path) as engine:
        runway = await engine.storage.get_dataset("RUNWAY", data_source=FLIGHTS_DS)
        assert runway is not None
        assert not [f.name for f in runway.fields if f.not_null]
        findings = await validate(engine)
    assert runway_findings(findings) == []
