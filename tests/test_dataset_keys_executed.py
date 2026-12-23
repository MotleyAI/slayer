"""Composite keys count wherever a key does, by executed values on SQLite and DuckDB.

Spec: models/dataset-keys › Every use of a key reads the dataset's key sets. Data and expectations:
``tests/_dataset_keys_fixtures.py``.
"""

from __future__ import annotations

import pytest

from slayer.core.errors import AssociationError
from slayer.core.warnings import AssociatedWarningPayload
from tests._dataset_keys_fixtures import (
    BACKENDS,
    FULL,
    PART,
    by,
    keyless_people_datasets,
    keys_engine,
    order_datasets,
    people_datasets,
    query,
    seed_keyless_people,
    warning_kinds,
)

PERSON = ["people.first_name", "people.last_name", "people.city"]
LINE = ["order_lines.order_id", "order_lines.line_no", "order_lines.sku"]
PER_PERSON = {("Ann", "Lee", "Paris"): 30.0, ("Ann", "Moss", "Rome"): 40.0, ("Bob", "Hart", "Paris"): 240.0,
              ("Cy", "Lee", "Oslo"): None}
PER_LINE = {(1, 1, "A"): 3.0, (1, 2, "B"): 12.0, (2, 1, "A"): 48.0}


@pytest.fixture(params=BACKENDS)
def dialect(request: pytest.FixtureRequest) -> str:
    return request.param


def _no_fan_warnings(kinds: list[str]) -> None:
    assert "associated" not in kinds, kinds
    assert "broadcast" not in kinds, kinds


async def test_a_composite_unique_key_proves_a_to_one_hop(dialect: str) -> None:
    """Scenario: A composite unique key proves a to-one hop."""
    body = query(population="badges", dimensions=["people.city"], metrics={"p": "sum(badges.points)"})
    async with keys_engine(dialect, datasets=people_datasets(on=FULL)) as engine:
        resp = await engine.execute(body)
        strict = await engine.execute({**body, "to_many_handling": "error"})
    assert by(resp, "people.city", value="p") == {"Paris": 270.0, "Rome": 40.0}
    _no_fan_warnings(warning_kinds(resp))
    assert by(strict, "people.city", value="p") == {"Paris": 270.0, "Rome": 40.0}


async def test_part_of_a_composite_unique_key_proves_nothing(dialect: str) -> None:
    """Scenario: Part of a composite unique key proves nothing."""
    body = query(population="badges", dimensions=["people.city"], metrics={"p": "sum(badges.points)"})
    async with keys_engine(dialect, datasets=people_datasets(on=PART)) as engine:
        resp = await engine.execute(body)
        with pytest.raises(AssociationError, match="city"):
            await engine.execute({**body, "to_many_handling": "error"})
    assert by(resp, "people.city", value="p") == {"Paris": 310.0, "Rome": 70.0}
    [associated] = [w for w in resp.warnings if isinstance(w, AssociatedWarningPayload)]
    assert any("city" in d for d in associated.dimensions)


@pytest.mark.parametrize("metric", [
    pytest.param("sum(badges.points)", id="plain"),
    pytest.param("sum(sum(badges.points, partition_by=[people.first_name, people.last_name]))", id="grain-of-the-key"),
])
async def test_a_grain_covering_a_composite_unique_key_determines_the_dataset(dialect: str, metric: str) -> None:
    """Scenario: A grain covering a composite unique key determines the dataset."""
    body = query(population="people", dimensions=PERSON, metrics={"p": metric})
    async with keys_engine(dialect, datasets=people_datasets(on=FULL, not_null=FULL)) as engine:
        resp = await engine.execute(body)
        strict = await engine.execute({**body, "to_many_handling": "error"})
    assert by(resp, *PERSON, value="p") == PER_PERSON
    _no_fan_warnings(warning_kinds(resp))
    assert by(strict, *PERSON, value="p") == PER_PERSON


async def test_a_local_grain_covering_a_composite_unique_key_determines_its_fields(dialect: str) -> None:
    """The ``(first_name, last_name)`` cells determine ``city``: re-aggregating them by city needs no association."""
    body = query(population="people", dimensions=PERSON, to_many_handling="error",
                 metrics={"n": "sum(count(people.*, partition_by=[people.first_name, people.last_name]))"})
    async with keys_engine(dialect, datasets=people_datasets(on=FULL, not_null=FULL)) as engine:
        resp = await engine.execute(body)
    assert by(resp, *PERSON, value="n") == dict.fromkeys(PER_PERSON, 1)


@pytest.mark.parametrize("metric", [
    pytest.param("sum(shipments.weight)", id="plain"),
    pytest.param("sum(sum(shipments.weight, partition_by=[order_lines.order_id, order_lines.line_no]))",
                 id="grain-of-the-key"),
])
async def test_a_composite_primary_key_determines(dialect: str, metric: str) -> None:
    """Scenario: A composite primary key determines and associates (the determining query)."""
    body = query(population="shipments", dimensions=LINE, metrics={"w": metric})
    async with keys_engine(dialect, datasets=order_datasets()) as engine:
        resp = await engine.execute(body)
        strict = await engine.execute({**body, "to_many_handling": "error"})
    assert by(resp, *LINE, value="w") == PER_LINE
    _no_fan_warnings(warning_kinds(resp))
    assert by(strict, *LINE, value="w") == PER_LINE


async def test_a_composite_primary_key_associates(dialect: str) -> None:
    """Scenario: A composite primary key determines and associates (each line once per carrier)."""
    body = query(population="shipments", dimensions=["shipments.carrier"], metrics={"n": "count(order_lines.*)"})
    async with keys_engine(dialect, datasets=order_datasets()) as engine:
        resp = await engine.execute(body)
    assert by(resp, "shipments.carrier", value="n") == {"UPS": 3, "DHL": 2}


async def test_distinct_counting_over_a_composite_primary_key(dialect: str) -> None:
    """Scenario: Distinct counting over a composite primary key."""
    body = query(population="shipments", dimensions=["shipments.carrier"],
                 metrics={"n": "count(order_lines.*)", "skus": "count_distinct(order_lines.sku)"})
    async with keys_engine(dialect, datasets=order_datasets()) as engine:
        resp = await engine.execute(body)
    assert by(resp, "shipments.carrier", value=("n", "skus")) == {"UPS": (3, 2), "DHL": (2, 2)}


@pytest.mark.parametrize(("on", "expected"), [
    pytest.param(PART, {"gold": 4, "silver": 3}, id="related-on-first-name"),
    pytest.param(FULL, {"gold": 2, "silver": 2, None: 2}, id="related-on-the-unique-key"),
])
async def test_distinct_counting_over_a_composite_unique_key_only(
    dialect: str, on: list[str], expected: dict[str | None, int],
) -> None:
    """Scenario: Distinct counting over a dataset with a composite unique key only."""
    body = query(population="people", dimensions=["badges.kind"], metrics={"n": "count(people.*)"})
    async with keys_engine(dialect, datasets=keyless_people_datasets(on=on), seed=seed_keyless_people) as engine:
        resp = await engine.execute(body)
    assert by(resp, "badges.kind", value="n") == expected
