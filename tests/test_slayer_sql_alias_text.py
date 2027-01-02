"""A select alias is the converted query's alias, whatever characters it holds.

Spec: lang/result-names › An alias is the converted query's alias; lang/printer › A printed query converts back to an
equivalent query (Aliases that are no identifiers). Data: ``tests/_dev2219_fixtures.py``.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2219_fixtures import DIALECTS, DS, base_datasets, shop
from tests._slayer_sql_fixtures import MODULE_LOOP, converted, scott_fixtures
from tests._slayer_sql_roundtrip import round_trip_problem, to_slayer_sql

backend, scott = scott_fixtures()

#: ``lib.s`` reads the customer names; ``t`` the events.
LIB = SlayerDataset(name="lib", data_source=DS, source="customers", primary_key=["id"],
                    fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                            DatasetField(name="s", expression="name", datatype=DataType.STRING)])
T = SlayerDataset(name="t", data_source=DS, source="events", primary_key=["id"],
                  fields=[DatasetField(name="id", datatype=DataType.INTEGER)])


@pytest.fixture(params=DIALECTS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with shop(request.param, [*base_datasets(), LIB, T]) as eng:
        yield eng


def _aliases(queries: list[dict[str, Any]]) -> list[str | None]:
    final = queries[-1]
    return [e.get("alias") if isinstance(e, dict) else None
            for kind in ("dimensions", "time_dimensions", "metrics") for e in final.get(kind, [])]


CONVERTED = {
    'a"b': 'SELECT DISTINCT lib.s AS "a""b" FROM lib',
    "Grand Total": 'SELECT sum(orders.amount) AS "Grand Total" FROM orders',
    "a.b%": 'SELECT count(t.*) AS "a.b%" FROM t',
}


@pytest.mark.parametrize("alias", list(CONVERTED))
async def test_aliases_that_are_no_identifiers(engine: SlayerQueryEngine, alias: str) -> None:
    assert _aliases(await converted(engine, CONVERTED[alias])) == [alias]


def _quoted(alias: str) -> str:
    return '"' + alias.replace('"', '""') + '"'


@pytest.mark.parametrize("alias", ["Grand Total", "a.b%"])
@pytest.mark.parametrize("shape", ["grouped", "wrapped"])
async def test_an_alias_read_by_order_by_having_and_an_outer_query(
        engine: SlayerQueryEngine, alias: str, shape: str) -> None:
    name = _quoted(alias)
    inner = (f"SELECT orders.status, sum(orders.amount) AS {name} FROM orders GROUP BY 1 HAVING {name} > 0 "
             f"ORDER BY {name} DESC")
    text = inner if shape == "grouped" else f"SELECT {name} FROM ({inner}) t ORDER BY {name} DESC"
    response = await engine.execute_slayer_sql(text)
    assert alias in response.columns, response.columns
    assert [r[alias] for r in response.data] == [67.0, 60.0]
    queries = await converted(engine, text)
    assert _aliases(queries[:1]) == [None, alias], queries
    assert [alias in f for f in queries[0]["filters"]] == [True], queries
    assert [alias in o["field"] for o in queries[-1]["order"]] == [True], queries
    assert _minted(alias) not in json.dumps(queries), queries


def _minted(alias: str) -> str:
    """The prefix of the name the converter mints for ``alias`` today."""
    return alias.replace(" ", "_").replace(".", "_").replace("%", "_").replace('"', "_")


@MODULE_LOOP
async def test_two_quoted_aliases_that_repeat(scott: SlayerQueryEngine) -> None:
    text = 'SELECT job AS "x(y)", ename AS "X(Y)" FROM scott_model.emp'
    first, second = _aliases(await converted(scott, text))
    assert first == "x(y)"
    assert second is not None
    assert second.lower() != "x(y)"
    assert (await scott.execute_slayer_sql(text)).columns == ["x(y)", "X(Y)_1"]


@MODULE_LOOP
async def test_a_dotted_alias_on_a_stage_column(scott: SlayerQueryEngine) -> None:
    text = ('WITH s AS (SELECT deptno, SUM(sal) AS "a.b" FROM scott_model.emp GROUP BY deptno) '
            'SELECT s."a.b" FROM s')
    response = await scott.execute_slayer_sql(text)
    assert response.columns == ["a.b"]
    assert sorted(float(r["a.b"]) for r in response.data) == [8750.0, 9400.0, 10875.0]


PRINTED: dict[str, Any] = {
    "a dimension aliased a\"b": {"population": "customers", "dimensions": [{"field": "customers.name", "alias": 'a"b'}]},
    "a metric aliased Grand Total": {"population": "orders", "dimensions": ["orders.status"],
                                     "metrics": [{"metric": "sum(orders.amount)", "alias": "Grand Total"}]},
    "a metric aliased a.b% named by an order entry": {
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "count(orders.*)", "alias": "a.b%"}],
        "order": [{"field": '"a.b%"', "direction": "desc"}]},
    "a later stage reading a column aliased Grand Total": [
        {"name": "s", "population": "orders", "dimensions": ["orders.status"],
         "metrics": [{"metric": "sum(orders.amount)", "alias": "Grand Total"}]},
        {"population": "s", "metrics": [{"metric": 'max(s."Grand Total")', "alias": "top"}]}],
    "a metric reading a metric aliased Grand Total": {
        "population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "Grand Total"},
                                            {"metric": '"Grand Total" * 2', "alias": "Twice"}]},
}
#: Each printed query's aliases: at its final query, and at its first stage when it has stages.
PRINTED_ALIASES = {"a dimension aliased a\"b": ['a"b'], "a metric aliased Grand Total": [None, "Grand Total"],
                   "a metric aliased a.b% named by an order entry": [None, "a.b%"],
                   "a later stage reading a column aliased Grand Total": [None, "Grand Total"],
                   "a metric reading a metric aliased Grand Total": ["Grand Total", "Twice"]}


@pytest.mark.parametrize("name", list(PRINTED))
async def test_aliases_that_are_no_identifiers_round_trip(engine: SlayerQueryEngine, name: str) -> None:
    query = PRINTED[name]
    back = await converted(engine, to_slayer_sql(query))
    assert _aliases(back[:1]) == PRINTED_ALIASES[name], back
    aliases = [a for a in PRINTED_ALIASES[name] if a is not None and _minted(a) != a]
    assert not [a for a in aliases if _minted(a) in json.dumps(back)], back
    assert await round_trip_problem(engine, query) is None
