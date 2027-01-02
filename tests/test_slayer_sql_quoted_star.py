"""A quoted ``*`` is the field named ``*``; only an unquoted one is the row wildcard.

Spec: lang/relations › A quoted star is a name; lang/printer › A printed query converts back to an equivalent query
(A field named star).
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import DistinctDimensionValuesError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.syntax import DottedRef, parse_expr
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.naming import NameField, NameStar, parsed_tree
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
    assert await _one(engine, 'SELECT AGG(min(orders.stars."*")) AS m FROM orders') == int(native.data[0]["m"]) == 2
    with pytest.raises(DistinctDimensionValuesError, match=r'no value of orders\.stars\."\*"'):
        await engine.execute_slayer_sql('SELECT min(orders.stars."*") AS m FROM orders')


async def test_over_a_join(engine: SlayerQueryEngine) -> None:
    assert await _one(engine, 'SELECT min(s."*") AS m FROM orders o JOIN stars s ON o.star_id = s.id') == 5


@pytest.mark.parametrize(("text", "expected"), [
    ('SELECT DISTINCT stars."*" FROM stars GROUP BY stars."*", stars.id ORDER BY 1', [(2,), (5,), (7,)]),
    ('SELECT DISTINCT s."*" FROM orders o JOIN stars s ON o.star_id = s.id GROUP BY s."*", o.id ORDER BY 1',
     [(5,), (7,)]),
    ('SELECT DISTINCT orders.star_id AS "*" FROM orders GROUP BY orders.star_id, orders.id ORDER BY 1', [(1,), (2,)]),
    ('WITH t AS (SELECT stars."*", stars.id FROM stars) SELECT a."*", b."*" FROM t a JOIN t b ON a.id = b.id '
     'ORDER BY 1', [(2, 2), (5, 5), (7, 7)]),
], ids=["projected_stage", "projected_join", "projected_alias", "joined_stages"])
async def test_a_stage_column_named_star_stays_a_name(engine: SlayerQueryEngine, text: str,
                                                      expected: list[tuple[int, ...]]) -> None:
    rows = [tuple(int(v) for v in row) for row in result_rows(await engine.execute_slayer_sql(text))]
    assert rows == expected


async def test_a_field_named_star_round_trips(engine: SlayerQueryEngine) -> None:
    with strict_round_trip(rows=True):
        await engine.execute({"population": "stars", "metrics": [{"metric": 'min(stars."*")', "alias": "m"}]})


def test_the_name_tree_of_a_quoted_star_is_a_field() -> None:
    assert parsed_tree(parse_expr('stars."*"')) == NameField(parts=("stars", "*"))
    assert parsed_tree(DottedRef(parts=("stars", "*"))) == NameStar(path=("stars",))
