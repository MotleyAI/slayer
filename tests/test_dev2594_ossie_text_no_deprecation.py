"""Ossie text (mapping expressions, formulas) is read without Mode B deprecated-spelling warnings.

Spec: ontologies/ontology-documents › Mapping expressions are row-level Layer 1 over the referenced semantic model
(Ossie's == warns nowhere).
"""

from __future__ import annotations

import json
import warnings
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from slayer.core.deprecation import DeprecatedSpellingFutureWarning
from tests._dev2474_fixtures import FLIGHTS_DS, FLIGHTS_MAPPING, example
from tests._dev2475_fixtures import validate
from tests._dev2476_fixtures import concept_query, flights_engine, metric, run

DIVERTED = concept_query(filter=["Flight.diverted"], metrics=[metric("count(Flight.*)", "n")])


@contextmanager
def no_spelling_warning() -> Generator[None]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield
    assert not [w for w in caught if isinstance(w.message, DeprecatedSpellingFutureWarning)], [
        str(w.message) for w in caught]


def no_spelling_payload(notes: list[Any]) -> bool:
    return "deprecated_spelling" not in json.dumps(
        [n.model_dump(mode="json") if hasattr(n, "model_dump") else n for n in notes], default=str)


async def test_saving_the_flights_mapping(tmp_path: Path) -> None:
    """Spec scenario: Ossie's == warns nowhere (saving the mapping)."""
    async with flights_engine("duckdb", tmp_path) as engine:
        notes: list[Any] = []
        with no_spelling_warning():
            await engine.storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING,
                                                            text=example("flights.mapping.yaml"), warnings_out=notes)
    assert no_spelling_payload(notes)


async def test_a_concept_query_filtering_diverted(tmp_path: Path) -> None:
    """Spec scenario: Ossie's == warns nowhere (a concept query reading ``FLIGHT.diverted == TRUE``)."""
    async with flights_engine("duckdb", tmp_path) as engine:
        with no_spelling_warning():
            response = await run(engine, DIVERTED)
    assert [row["n"] for row in response.data] == [2]
    assert no_spelling_payload(list(response.warnings))


async def test_validate_datasets(tmp_path: Path) -> None:
    """Spec scenario: Ossie's == warns nowhere (``validate_datasets``)."""
    async with flights_engine("duckdb", tmp_path) as engine:
        with no_spelling_warning():
            found = await validate(engine)
    assert no_spelling_payload(found)
