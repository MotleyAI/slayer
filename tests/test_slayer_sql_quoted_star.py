"""A quoted ``*`` is the field named ``*``; only an unquoted one is the row wildcard.

Spec: lang/relations › A quoted star is a name; lang/printer › A printed query converts back to an equivalent query
(A field named star).
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1737_fixtures import TableSpec
from tests._dev2457_fixtures import BACKENDS, window_engine
from tests._slayer_sql_fixtures import result_rows
from tests._slayer_sql_harvest import strict_round_trip

STARS = TableSpec(name="stars", columns=[("id", "INT"), ("amount", "INT")], rows=[(1, 5), (2, 7), (3, 2)])
#: The orders reach stars 1 and 2 only: the least ``*`` over the join is 5; past the relationship, over every star, 2.
ORDERS = TableSpec(name="orders", columns=[("id", "INT"), ("star_id", "INT")], rows=[(1, 1), (2, 2), (3, 2)])


def _int(name: str) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.INTEGER)


STARS_DATASET = SlayerDataset(name="stars", data_source="test", source="stars", primary_key=["id"],
                              fields=[_int("id"), DatasetField(name="*", expression="amount", datatype=DataType.INTEGER)])
ORDERS_DATASET = SlayerDataset(
    name="orders", data_source="test", source="orders", primary_key=["id"], fields=[_int("id"), _int("star_id")],
    relationships=[DatasetRelationship(to="stars", from_columns=["star_id"], to_columns=["id"],
                                       cardinality=RelationshipCardinality.MANY_TO_ONE)])


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with window_engine(request.param, datasets=[STARS_DATASET, ORDERS_DATASET], tables=[STARS, ORDERS]) as eng:
        yield eng


async def _one(engine: SlayerQueryEngine, text: str) -> int:
    ((value,),) = result_rows(await engine.execute_slayer_sql(text))
    return int(value)


async def test_an_aggregate_of_the_field_named_star(engine: SlayerQueryEngine) -> None:
    native = await engine.execute({"population": "stars", "metrics": [{"metric": 'min(stars."*")', "alias": "m"}]})
    assert await _one(engine, 'SELECT min(stars."*") AS m FROM stars') == int(native.data[0]["m"]) == 2
    assert await _one(engine, "SELECT count(stars.*) FROM stars") == 3


async def test_past_a_relationship(engine: SlayerQueryEngine) -> None:
    native = await engine.execute({"population": "orders",
                                   "metrics": [{"metric": 'min(orders.stars."*")', "alias": "m"}]})
    assert await _one(engine, 'SELECT min(orders.stars."*") AS m FROM orders') == int(native.data[0]["m"]) == 2


async def test_over_a_join(engine: SlayerQueryEngine) -> None:
    assert await _one(engine, 'SELECT min(s."*") AS m FROM orders o JOIN stars s ON o.star_id = s.id') == 5


async def test_a_field_named_star_round_trips(engine: SlayerQueryEngine) -> None:
    with strict_round_trip(rows=True):
        await engine.execute({"population": "stars", "metrics": [{"metric": 'min(stars."*")', "alias": "m"}]})
