"""The printer shop (``tests._slayer_sql_shop``) plus ``returns``, a dataset saved outside the shop's semantic model
that relates to ``customers``; and the checks comparing a statement with the JSON query it stands for."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import converted, result_rows, run, seal_database
from tests._slayer_sql_shop import CUSTOMERS, ORDERS, SHOP_DS, SHOP_MODEL

Query = dict[str, Any]
RETURNS = Table(name="returns", columns=(("id", "INT"), ("customer_id", "INT"), ("amount", "DOUBLE")),
                rows=((1, 1, 25.0), (2, 4, 10.0), (3, 1, 4.0)))


def returns_dataset() -> SlayerDataset:
    """``returns``, many-to-one to ``customers``; the relationship is declared here only."""
    return SlayerDataset(
        name="returns", source="returns", data_source=SHOP_DS, primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT)],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)])


@contextlib.asynccontextmanager
async def capture_engine(base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop model and ``returns`` on DuckDB."""
    provider = file_provider("duckdb", base / "db", [ORDERS, CUSTOMERS, RETURNS])
    async with gate_engine(provider, base / "engine", data_source=SHOP_DS, documents=[SHOP_MODEL],
                           datasets=[returns_dataset()]) as engine:
        yield engine


def capture_fixture() -> Any:
    """Module fixture ``shop``: the capture engine."""

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
    async def shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with capture_engine(tmp_path_factory.mktemp("capture")) as engine:
            yield engine

    return shop


class Reference(BaseModel):
    """A reference a JSON query reads: a statement holding it and the JSON query holding it in the same position."""

    text: str
    statement: str
    query: Query | list[Query]
    #: Its head names a relation of the statement's ``FROM``.
    captured: bool = False


_N = {"metric": "count(orders.*)", "alias": "n"}
_BY_STATUS = {"population": "orders", "dimensions": ["orders.status"]}
_BY_REGION = {"population": "orders", "dimensions": ["customers.region"]}


def _dimension(text: str) -> Reference:
    return Reference(text=text, statement=f"SELECT {text} AS r, COUNT(*) AS n FROM orders GROUP BY 1",
                     query={"population": "orders", "dimensions": [{"field": text, "alias": "r"}], "metrics": [_N]})


#: Kind → a reference of that kind, read from ``orders``; ``returns`` is reached over ``customers`` by the
#: relationship ``returns`` declares.
REFERENCES: dict[str, Reference] = {
    "a reached dataset": _dimension("customers.region"),
    "a route from a reached dataset": _dimension("customers.orders.status"),
    "a relationship declared on the other side": _dimension("returns.amount"),
    "a relationship declared on the other side, in a condition": Reference(
        text="returns.amount", statement="SELECT id FROM orders WHERE returns.amount > 5",
        query={"population": "orders", "dimensions": ["orders.id"], "filters": ["returns.amount > 5"],
               "distinct_dimension_values": False}),
    "a relationship declared on the other side, inside AGG": Reference(
        text="returns.amount", statement="SELECT status, AGG(sum(returns.amount)) AS s FROM orders GROUP BY 1",
        query={**_BY_STATUS, "metrics": [{"metric": "sum(returns.amount)", "alias": "s"}]}),
    "a route that returns to a dataset": _dimension("returns.customers.region"),
    "a head quoted in another case": _dimension('"CUSTOMERS".region'),
    "a declared name written with its dataset": Reference(
        text="customers.tier_max",
        statement="SELECT status, AGG(max(customers.tier)), customers.tier_max || 'x' AS t FROM orders GROUP BY 1",
        query={**_BY_STATUS, "metrics": ["max(customers.tier)", {"metric": "customers.tier_max || 'x'", "alias": "t"}]}),
    "a declared name written with the relation": Reference(
        text="orders.amount_sum", captured=True,
        statement="SELECT status, sum(amount) FROM orders GROUP BY 1 HAVING orders.amount_sum > 100",
        query={**_BY_STATUS, "metrics": ["sum(orders.amount)"], "filters": ["orders.amount_sum > 100"]}),
    "a stage column by an earlier spelling": Reference(
        text="s1.sum_amount_1_2", captured=True,
        statement="WITH s1 AS (SELECT sum(orders.amount - 1) * 2 FROM orders) SELECT s1.sum_amount_1_2 AS v FROM s1",
        query=[{"name": "s1", "population": "orders", "metrics": ["sum(orders.amount - 1) * 2"]},
               {"population": "s1", "dimensions": [{"field": "s1.sum_amount_1_2", "alias": "v"}]}]),
    "a model-scoped metric": Reference(
        text="revenue_per_customer",
        statement="SELECT customers.region, revenue_per_customer AS m FROM orders GROUP BY 1",
        query={**_BY_REGION, "metrics": [{"metric": "revenue_per_customer", "alias": "m"}]}),
    "a model-scoped metric inside an aggregate": Reference(
        text="revenue_per_customer",
        statement="SELECT customers.region, max(revenue_per_customer) AS m FROM orders GROUP BY 1",
        query={**_BY_REGION, "metrics": [{"metric": "max(revenue_per_customer)", "alias": "m"}]}),
    "a related dataset's metric": Reference(
        text="customers.customer_count",
        statement="SELECT status, customers.customer_count AS k FROM orders GROUP BY 1",
        query={**_BY_STATUS, "metrics": [{"metric": "customers.customer_count", "alias": "k"}]}),
}


def _multiset(rows: Sequence[Sequence[Any]]) -> list[str]:
    return sorted(repr(tuple(row)) for row in rows)


async def json_rows(engine: SlayerQueryEngine, query: Query | list[Query]) -> list[tuple[Any, ...]]:
    return result_rows(await engine.execute(query if isinstance(query, dict) else [*query]))


async def assert_reads_as(engine: SlayerQueryEngine, text: str, query: Query | list[Query]) -> None:
    """``text`` returns the rows ``query`` returns, and those are some rows."""
    want = await json_rows(engine, query)
    assert want, query
    assert _multiset(result_rows(await run(engine, text))) == _multiset(want)


async def final_query(engine: SlayerQueryEngine, text: str) -> Query:
    """The last JSON query ``text`` converts to."""
    return (await converted(engine, text))[-1]


def entry_texts(query: Query) -> list[str]:
    """Every expression text ``query`` holds: its dimensions, metrics, filters and order keys."""
    texts: list[str] = []
    for key, part in (("dimensions", "field"), ("time_dimensions", "field"), ("metrics", "metric"),
                      ("order", "field")):
        texts += [entry if isinstance(entry, str) else entry[part] for entry in query.get(key, [])]
    return [*texts, *query.get("filters", [])]


async def refused_unread(engine: SlayerQueryEngine, text: str, kind: type[Exception] = SlayerError, *,
                         conformance: str = "slayer") -> Any:
    """``text`` fails with ``kind`` before any database is read; returns the error."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(kind) as raised:
            await run(engine, text, conformance=conformance)
    return raised.value
