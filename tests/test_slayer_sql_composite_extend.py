"""``WITH EXTEND`` extends a composite dataset as the statement reads it.

Spec: lang/extensions › WITH EXTEND extends a composite dataset as the statement reads it; lang/printer › A printed
query converts back to an equivalent query (An extension on a composite dataset). Data: ``tests/_dev2219_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.core.errors import RelationshipKeyError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2219_fixtures import DIALECTS, DS, shop
from tests._slayer_sql_fixtures import result_rows
from tests._slayer_sql_roundtrip import round_trip_problem

_MEMBERS = [{"dataset": "orders", "on": {"customer_id": "customer_id"}},
            {"dataset": "events", "on": {"customer_id": "customer_id"}}]
#: Composite ``pc`` exposing ``customer_id``: by a key, by a shared field, and over a base member.
COMPOSITES: dict[str, dict[str, Any]] = {
    "key": {"members": _MEMBERS, "key": ["customer_id"]},
    "shared": {"members": _MEMBERS, "shared": [{"name": "customer_id"}]},
    "base": {"base": {"dataset": "orders", "flatten": True},
             "members": [{"dataset": "customers", "on": {"customer_id": "id"}}]},
}


@pytest.fixture(params=[(d, c) for d in DIALECTS for c in COMPOSITES], ids=lambda p: f"{p[0]}-{p[1]}")
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    dialect, composite = request.param
    async with shop(dialect) as eng:
        await eng.save_dataset(SlayerDataset.model_validate(
            {"name": "pc", "data_source": DS, "composite": COMPOSITES[composite]}))
        yield eng


def _statement(key: str) -> str:
    return f"WITH EXTEND pc (RELATIONSHIP TO customers ON ({key}) = (id)) SELECT pc.customer_id FROM pc"


def _native(key: str) -> dict[str, Any]:
    return {"population": "pc", "dimensions": ["pc.customer_id"], "distinct_dimension_values": False,
            "extensions": [{"dataset": "pc", "relationships": [
                {"to": "customers", "from_columns": [key], "to_columns": ["id"]}]}]}


def _rows(response: Any) -> list[tuple[Any, ...]]:
    return sorted(result_rows(response), key=repr)


async def test_a_relationship_keyed_on_a_composites_field(engine: SlayerQueryEngine) -> None:
    want = _rows(await engine.execute(_native("customer_id")))
    assert _rows(await engine.execute_slayer_sql(_statement("customer_id"))) == want


async def test_a_key_the_composite_does_not_expose(engine: SlayerQueryEngine) -> None:
    query, text = _native("no_such_field"), _statement("no_such_field")
    with pytest.raises(RelationshipKeyError) as native:
        await engine.execute(query)
    with pytest.raises(RelationshipKeyError) as statement:
        await engine.execute_slayer_sql(text)
    assert str(statement.value) == str(native.value)


async def test_an_extension_on_a_composite_dataset_round_trips(engine: SlayerQueryEngine) -> None:
    assert await round_trip_problem(engine, _native("customer_id")) is None
