"""An aggregate runs beside a field named like its derived name (`queries/measure-naming`)."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import UnknownReferenceError
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")
F, INT, S, D = DataType.FLOAT, DataType.INTEGER, DataType.STRING, DataType.DATE

_CUSTOMERS = [(1, "E", 50.0), (2, "W", 20.0), (3, "E", 7.0)]
_ORDERS = [
    (1, 1, "a", 10.0, "2024-01-05"), (2, 1, "a", 20.0, "2024-02-05"),
    (3, 2, "b", 5.0, "2024-02-07"), (4, 3, "b", 30.0, "2024-03-01"),
]
TOTAL = {"a": 30.0, "b": 35.0}


def _seed(db_path: str) -> None:
    seed_tables(db_path, {
        "customers": ("id INTEGER, region VARCHAR, credit DOUBLE", _CUSTOMERS),
        "orders": ("id INTEGER, customer_id INTEGER, status VARCHAR, amount DOUBLE, created_at DATE", _ORDERS),
    })


def _datasets(*, shadowed: bool) -> list[SlayerDataset]:
    """``shadowed`` adds ``orders.amount_sum`` / ``orders._count`` / ``customers.credit_sum``."""
    customers = [DatasetField(name="id", datatype=INT, primary_key=True), DatasetField(name="region", datatype=S),
                 DatasetField(name="credit", datatype=F)]
    orders = [DatasetField(name="id", datatype=INT, primary_key=True), DatasetField(name="customer_id", datatype=INT),
              DatasetField(name="status", datatype=S), DatasetField(name="amount", datatype=F),
              DatasetField(name="created_at", datatype=D)]
    if shadowed:
        customers.append(DatasetField(name="credit_sum", datatype=F, expression="credit * 100"))
        orders += [DatasetField(name="amount_sum", datatype=F, expression="amount * 100"),
                   DatasetField(name="_count", datatype=INT, expression="id * 100")]
    return [
        SlayerDataset(name="customers", sql_table="customers", data_source="test", fields=customers),
        SlayerDataset(name="orders", sql_table="orders", data_source="test", fields=orders,
                      metrics=[DatasetMetric(name="revenue", expression="sum(amount)")],
                      relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"],
                                                         to_columns=["id"],
                                                         cardinality=RelationshipCardinality.MANY_TO_ONE)]),
    ]


@asynccontextmanager
async def _engine(dialect: str, *, shadowed: bool) -> AsyncGenerator[SlayerQueryEngine]:
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=_seed, datasets=_datasets(shadowed=shadowed)) as pair:
        yield pair[0]


@pytest.fixture(params=BACKENDS)
async def engines(request: pytest.FixtureRequest) -> AsyncGenerator[tuple[SlayerQueryEngine, SlayerQueryEngine]]:
    """(plain, shadowed) engines over one backend."""
    async with _engine(request.param, shadowed=False) as plain, _engine(request.param, shadowed=True) as shadowed:
        yield plain, shadowed


@pytest.fixture(params=BACKENDS)
async def plain(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with _engine(request.param, shadowed=False) as eng:
        yield eng


def m(metric: str, alias: str | None = None) -> dict[str, Any] | str:
    return {"metric": metric, "alias": alias} if alias else metric


def _cell(value: Any) -> Any:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return round(float(value), 6)
    return str(value)[:10] if value is not None else None


def _rows(resp: SlayerResponse, *, ordered: bool = False) -> list[tuple[tuple[str, Any], ...]]:
    rows = [tuple(sorted((k, _cell(v)) for k, v in row.items())) for row in resp.data]
    return rows if ordered else sorted(rows, key=repr)


def _by(resp: SlayerResponse, *, key: str, value: str) -> dict[Any, Any]:
    return {row[key]: _cell(row[value]) for row in resp.data}


async def _same_as_plain(engines: tuple[SlayerQueryEngine, SlayerQueryEngine], query: Any,
                         *, ordered: bool = False) -> SlayerResponse:
    plain, shadowed = engines
    expected = await plain.execute(query)
    got = await shadowed.execute(query)
    assert _rows(got, ordered=ordered) == _rows(expected, ordered=ordered)
    return got


@pytest.mark.parametrize("population", ["orders", None])
async def test_aliased_aggregates_beside_fields_of_their_derived_names(engines, population: str | None) -> None:
    query: dict[str, Any] = {"dimensions": ["orders.status"],
                             "metrics": [m("sum(orders.amount)", "total"), m("count(orders.*)", "n")]}
    if population is not None:
        query["population"] = population
    resp = await _same_as_plain(engines, query)
    assert _by(resp, key="orders.status", value="total") == TOTAL
    assert _by(resp, key="orders.status", value="n") == {"a": 2.0, "b": 2.0}


async def test_a_saved_metric_beside_a_field_of_its_formulas_derived_name(engines) -> None:
    resp = await _same_as_plain(engines, {"population": "orders", "dimensions": ["orders.status"],
                                          "metrics": ["orders.revenue", m("orders.revenue", "r")]})
    assert _by(resp, key="orders.status", value="orders.revenue") == TOTAL
    assert _by(resp, key="orders.status", value="r") == TOTAL


async def test_an_unaliased_aggregate_beside_a_field_of_its_derived_name(engines) -> None:
    resp = await _same_as_plain(engines, {"population": "orders", "metrics": ["sum(orders.amount)"]})
    assert [_cell(row["orders.amount_sum"]) for row in resp.data] == [65.0]


@pytest.mark.parametrize(("population", "region"), [
    ("orders", "orders.customers.region"), ("customers", "customers.region"),
])
async def test_a_cross_dataset_aggregate_beside_a_field_of_its_derived_name(engines, population: str,
                                                                           region: str) -> None:
    await _same_as_plain(engines, {"population": population, "dimensions": [region],
                                   "metrics": [m("sum(customers.credit)", "c"), m("sum(orders.amount)", "t")]})


def _statuses(resp: SlayerResponse) -> Any:
    return [row["orders.status"] for row in resp.data]


def _running(resp: SlayerResponse) -> Any:
    return sorted((_cell(row["total"]), _cell(row["running"])) for row in resp.data)


_HIDDEN_AND_TRANSFORM = {
    "hidden-order": ({"population": "orders", "dimensions": ["orders.status"], "metrics": [m("count(orders.*)", "n")],
                      "order": [{"field": "sum(orders.amount)", "direction": "desc"}]}, True,
                     _statuses, ["b", "a"]),
    "hidden-filter": ({"population": "orders", "dimensions": ["orders.status"],
                       "metrics": [m("sum(orders.amount)", "total")], "filter": ["sum(orders.amount) > 15"]}, False,
                      lambda resp: _by(resp, key="orders.status", value="total"), TOTAL),
    "transform": ({"population": "orders",
                   "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
                   "metrics": [m("sum(orders.amount)", "total"), m("cumsum(total)", "running")]}, False,
                  _running, [(10.0, 10.0), (25.0, 35.0), (30.0, 65.0)]),
}


@pytest.mark.parametrize("case", list(_HIDDEN_AND_TRANSFORM))
async def test_hidden_and_transform_dependencies_beside_fields_of_their_derived_names(engines, case: str) -> None:
    query, ordered, observe, expected = _HIDDEN_AND_TRANSFORM[case]
    resp = await _same_as_plain(engines, query, ordered=ordered)
    assert observe(resp) == expected


async def test_a_later_stage_reads_an_aliased_aggregate_beside_a_same_named_field(engines) -> None:
    stages = [
        {"name": "s1", "population": "orders", "dimensions": ["orders.status"],
         "metrics": [m("sum(orders.amount)", "total")]},
        {"population": "s1", "metrics": [m("sum(s1.total)", "grand")]},
    ]
    resp = await _same_as_plain(engines, stages)
    assert [_cell(v) for row in resp.data for k, v in row.items() if k == "grand" or k.endswith(".grand")] == [65.0]


async def test_the_derived_name_of_an_aliased_aggregate_reads_the_field(engines) -> None:
    _, shadowed = engines
    resp = await shadowed.execute({"population": "orders", "dimensions": ["orders.status"],
                                   "metrics": [m("sum(orders.amount)", "total")],
                                   "filter": ["orders.amount_sum > 1500"]})
    assert _by(resp, key="orders.status", value="total") == {"a": 20.0, "b": 30.0}


@pytest.mark.parametrize("position", [
    {"filter": ["amount_sum > 15"]},
    {"order": [{"field": "amount_sum", "direction": "desc"}]},
], ids=["filter", "order"])
async def test_the_derived_name_of_an_aliased_aggregate_is_no_name_of_the_query(plain, position) -> None:
    query = {"population": "orders", "dimensions": ["orders.status"], "metrics": [m("sum(orders.amount)", "total")],
             **position}
    with pytest.raises(UnknownReferenceError, match="amount_sum"):
        await plain.execute(query)
