"""Fixtures for metric-name position parity: every saved metric reference equals its formula written out.

``orders`` (id, region, city, status, amount, created_at):
   1 North A ok  45 2024-01-05
   2 North B ok  20 2024-01-15
   3 North B new 20 2024-02-10
   4 North B ok  20 2024-02-20
   5 South C new 25 2024-01-25
   6 South C ok  25 2024-03-01
   7 South D ok  60 2024-03-15

sum(amount) by (region, city): A 45, B 60, C 50, D 60; by region North 105, South 110; by status ok 170, new 45.

The pointer-back pair (``shop_*``): orders 11 (ann, 10), 12 (ann, 20), 21 (bob, 5); ann's last order is 12, bob's 21.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1836_fixtures import _seed_duckdb as _seed_1836_duckdb
from tests._dev1836_fixtures import _seed_sqlite as _seed_1836_sqlite
from tests._dev1842_fixtures import dev1842_datasets
from tests._dev2212_fixtures import orders_dataset as seed_orders_dataset
from tests._dev2212_fixtures import seed_datasets, seed_engine
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")
M2O = RelationshipCardinality.MANY_TO_ONE

ORDERS_ROWS = [
    (1, "North", "A", "ok", 45.0, "2024-01-05"),
    (2, "North", "B", "ok", 20.0, "2024-01-15"),
    (3, "North", "B", "new", 20.0, "2024-02-10"),
    (4, "North", "B", "ok", 20.0, "2024-02-20"),
    (5, "South", "C", "new", 25.0, "2024-01-25"),
    (6, "South", "C", "ok", 25.0, "2024-03-01"),
    (7, "South", "D", "ok", 60.0, "2024-03-15"),
]

ORDERS_METRICS = [
    DatasetMetric(name="rev", expression="sum(amount)"),
    DatasetMetric(name="city_total", expression="sum(amount, partition_by=city)"),
    DatasetMetric(name="rc_total", expression="sum(amount, partition_by=[region, city])"),
    DatasetMetric(name="by_status", expression="sum(amount, partition_by=status)"),
    DatasetMetric(name="grp", expression="status"),
    DatasetMetric(name="placed", expression="created_at"),
    DatasetMetric(name="cnt", expression="count(*)"),
    DatasetMetric(name="x", expression="rev"),
    DatasetMetric(name="y", expression="rev * 2"),
    DatasetMetric(name="twice", expression="x + y"),
    DatasetMetric(name="cyc_a", expression="sum(cyc_b)"),
    DatasetMetric(name="cyc_b", expression="avg(cyc_a)"),
]

#: A metric reading the variable ``k``; any query over a dataset holding it needs ``k``.
SCALED = DatasetMetric(name="scaled", expression="sum(amount) * {k}")

#: (reference, formula written out, comparison literal) per metric kind on ``orders``.
LOCAL_KINDS: dict[str, tuple[str, str, str]] = {
    "ungrained": ("orders.rev", "sum(orders.amount)", "50"),
    "partitioned": ("orders.city_total", "sum(orders.amount, partition_by=orders.city)", "50"),
    "row_level": ("orders.grp", "orders.status", "'new'"),
    "agg_spelling": ("AGG(orders.rev)", "sum(orders.amount)", "50"),
    "bare": ("rev", "sum(orders.amount)", "50"),
}

#: A model-scoped metric of the ``SALES`` document (``_dev2243_fixtures``) and its formula written out.
MODEL_KINDS: dict[str, tuple[str, str, str]] = {
    "model_scoped": ("revenue_per_customer", "sum(orders.amount) / count(distinct customers.customer_id)", "200"),
    "agg_in_query": ("AGG(orders.total_revenue)", "sum(orders.amount)", "200"),
}

#: The same kinds on ``customers``, read from an ``orders``-rooted query (``_dev1836_fixtures`` data).
CROSS_KINDS: dict[str, tuple[str, str, str]] = {
    "ungrained": ("customers.aov", "sum(customers.spend) / count(customers.*)", "70"),
    "partitioned": ("customers.spend_by_tier", "sum(customers.spend, partition_by=customers.tier)", "100"),
    "row_level": ("customers.tier_m", "customers.tier", "'gold'"),
    "agg_spelling": ("AGG(customers.aov)", "sum(customers.spend) / count(customers.*)", "70"),
}

CROSS_EXTRA_METRICS = [DatasetMetric(name="tier_m", expression="tier")]


class Frame(BaseModel):
    """The dimensions a position template groups by in one fixture."""

    dims: list[str]
    dim: str
    time_field: str
    #: An aggregate over a dataset other than the operand's.
    beside: str = "count(orders.*)"


LOCAL = Frame(dims=["orders.region", "orders.city"], dim="orders.region", time_field="orders.created_at")
CROSS = Frame(dims=["customers.tier", "orders.status"], dim="customers.tier", time_field="orders.ordered_at",
              beside="sum(orders.amount)")
#: ``SALES`` has no time field, so the transform positions there compare refusals only.
MODEL = Frame(dims=["customers.region", "orders.status"], dim="customers.region", time_field="orders.status",
              beside="count(distinct customers.customer_id)")

_N = {"metric": "count(orders.*)", "alias": "n"}


def _x(metric: str) -> dict[str, str]:
    return {"metric": metric, "alias": "x"}


def _month(field: str) -> list[dict[str, str]]:
    return [{"field": field, "granularity": "month"}]


Query = dict[str, Any] | list[dict[str, Any]]

#: Query templates per position: ``(frame, operand, literal) -> query``; the operand is a reference or its formula.
POSITIONS: dict[str, Callable[[Frame, str, str], Query]] = {
    "filter": lambda f, m, v: {"population": "orders", "dimensions": f.dims, "metrics": [_N],
                               "filter": [f"{m} > {v}"]},
    "order_key": lambda f, m, v: {"population": "orders", "dimensions": f.dims, "metrics": [_N],
                                  "order": [{"field": m, "direction": "desc"}, {"field": f.dims[1]}]},
    "agg_source": lambda f, m, v: {"population": "orders", "dimensions": [f.dim], "metrics": [_x(f"avg({m})")]},
    "case_in_source": lambda f, m, v: {
        "population": "orders", "dimensions": [f.dim],
        "metrics": [_x(f"sum(CASE WHEN {m} > {v} THEN orders.amount ELSE 0 END)")]},
    "agg_positional_arg": lambda f, m, v: {"population": "orders", "dimensions": [f.dim],
                                           "metrics": [_x(f"last(orders.amount, {m})")]},
    "agg_keyword_arg": lambda f, m, v: {"population": "orders", "dimensions": [f.dim],
                                        "metrics": [_x(f"weighted_avg(orders.amount, weight={m})")]},
    "transform_input": lambda f, m, v: {"population": "orders", "time_dimensions": _month(f.time_field),
                                        "metrics": [_x(f"cumsum({m})")]},
    "transform_arg": lambda f, m, v: {
        "population": "orders", "dimensions": [f.dims[1]], "time_dimensions": _month(f.time_field),
        "metrics": [_x(f"rank(sum(orders.amount), partition_by={m}, direction='desc')")]},
    "partition_key": lambda f, m, v: {"population": "orders", "dimensions": f.dims,
                                      "metrics": [_x(f"sum(orders.amount, partition_by={m})")]},
    "filter_clause": lambda f, m, v: {"population": "orders", "dimensions": [f.dim],
                                      "metrics": [_x(f"sum(orders.amount) FILTER (WHERE {m} > {v})")]},
    "raw_filter": lambda f, m, v: {"population": "orders", "dimensions": f.dims, "distinct_dimension_values": False,
                                   "filter": [f"{m} > {v}"]},
    "raw_order": lambda f, m, v: {"population": "orders", "dimensions": f.dims, "distinct_dimension_values": False,
                                  "order": [{"field": m, "direction": "desc"}]},
    "rootless_filter": lambda f, m, v: {"dimensions": [f.dims[1]], "filter": [f"{m} > {v}"]},
    "downstream_filter": lambda f, m, v: [
        {"name": "s1", "population": "orders", "dimensions": [f.dim], "metrics": [_x("count(orders.*)")]},
        {"population": "orders", "dimensions": [f.dim], "metrics": [_N, _x("sum(s1.x)")],
         "filter": [f"{m} > {v}"]},
    ],
}

#: Root-less aggregation sources reading the operand beside another dataset's aggregate, in both operand orders.
ROOTLESS_BESIDE: dict[str, Callable[[Frame, str, str], Query]] = {
    "operand_first": lambda f, m, v: {"dimensions": [f.dim], "metrics": [_x(f"max({m} + {f.beside})")]},
    "operand_second": lambda f, m, v: {"dimensions": [f.dim], "metrics": [_x(f"max({f.beside} + {m})")]},
}

#: Positions whose result key is the operand as written, so a reference and its formula key differently.
KEYED_AS_WRITTEN = {"dimension", "time_dimension"}

#: Dimension positions: the operand is the dimension itself.
DIMENSION_POSITIONS: dict[str, Callable[[Frame, str, str], Query]] = {
    "dimension": lambda f, m, v: {"population": "orders", "dimensions": [f.dim, m], "metrics": [_N]},
    "time_dimension": lambda f, m, v: {"population": "orders", "time_dimensions": _month(m), "metrics": [_N]},
}


def orders_dataset(*, metrics: Sequence[DatasetMetric] = ORDERS_METRICS,
                   aggregations: Sequence[Aggregation] = ()) -> SlayerDataset:
    return SlayerDataset(
        name="orders", data_source="test", sql_table="orders", default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="city", datatype=DataType.STRING),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
        ],
        metrics=list(metrics),
        aggregations=list(aggregations),
    )


def _seed_orders(db_path: str) -> None:
    ts = "TIMESTAMP" if db_path.endswith(".duckdb") else "TEXT"
    seed_tables(db_path, {"orders": (
        f"id INTEGER, region VARCHAR, city VARCHAR, status VARCHAR, amount DOUBLE, created_at {ts}", ORDERS_ROWS,
    )})


@asynccontextmanager
async def orders_engine(dialect: str, *, metrics: Sequence[DatasetMetric] = ORDERS_METRICS,
                        aggregations: Sequence[Aggregation] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the ``orders`` table."""
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=_seed_orders,
                                  datasets=[orders_dataset(metrics=metrics, aggregations=aggregations)]) as (engine, _db):
        yield engine


def cross_datasets() -> list[SlayerDataset]:
    """The ``_dev1842_fixtures`` datasets plus a row-level ``customers.tier_m``."""
    datasets = dev1842_datasets()
    return [d.model_copy(update={"metrics": list(d.metrics) + CROSS_EXTRA_METRICS}) if d.name == "customers" else d
            for d in datasets]


@asynccontextmanager
async def cross_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the ``_dev1836_fixtures`` data with ``cross_datasets``."""
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    seed = _seed_1836_duckdb if dialect == "duckdb" else _seed_1836_sqlite
    async with seeded_exec_engine(dialect=dialect, seed=seed, datasets=cross_datasets()) as (engine, _db):
        yield engine


#: Per dataset, a field spelled like one of its saved metrics in another case.
CASE_VARIANT_FIELDS = {"customers": "AOV", "orders": "HOST_MIX"}


def case_variant_datasets() -> list[SlayerDataset]:
    """``cross_datasets`` with ``CASE_VARIANT_FIELDS`` added."""
    return [d.model_copy(update={"fields": [*d.fields, DatasetField(name=CASE_VARIANT_FIELDS[d.name],
                                                                     datatype=DataType.FLOAT)]})
            if d.name in CASE_VARIANT_FIELDS else d for d in cross_datasets()]


@asynccontextmanager
async def case_variant_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    """``cross_engine`` over ``case_variant_datasets``."""
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    seed = _seed_1836_duckdb if dialect == "duckdb" else _seed_1836_sqlite
    async with seeded_exec_engine(dialect=dialect, seed=seed, datasets=case_variant_datasets()) as (engine, _db):
        yield engine


_SHOP_ORDERS = [(11, 1, 10.0), (12, 1, 20.0), (21, 2, 5.0)]
_SHOP_CUSTOMERS = [(1, "ann", 12), (2, "bob", 21)]


def _seed_shop(db_path: str) -> None:
    seed_tables(db_path, {
        "orders": ("id INTEGER, customer_id INTEGER, amount DOUBLE", _SHOP_ORDERS),
        "customers": ("id INTEGER, name VARCHAR, last_order_id INTEGER", _SHOP_CUSTOMERS),
    })


def shop_datasets() -> list[SlayerDataset]:
    """``orders.customer`` (m:1) and ``customers.last_order`` (m:1) back to ``orders``."""
    orders = SlayerDataset(
        name="orders", data_source="test", sql_table="orders",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT)],
        relationships=[DatasetRelationship(to="customers", name="customer", from_columns=["customer_id"],
                                           to_columns=["id"], cardinality=M2O)],
    )
    customers = SlayerDataset(
        name="customers", data_source="test", sql_table="customers",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="name", datatype=DataType.STRING),
                DatasetField(name="last_order_id", datatype=DataType.INTEGER)],
        relationships=[DatasetRelationship(to="orders", name="last_order", from_columns=["last_order_id"],
                                           to_columns=["id"], cardinality=M2O)],
        metrics=[DatasetMetric(name="latest_total", expression="sum(last_order.amount)")],
    )
    return [orders, customers]


@asynccontextmanager
async def shop_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=_seed_shop, datasets=shop_datasets()) as (engine, _db):
        yield engine


@asynccontextmanager
async def nested_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    """The Appendix B seed as standalone datasets, ``orders.doubled_revenue`` reading ``orders.total_revenue``."""
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    base = seed_orders_dataset()
    orders = base.model_copy(update={"metrics": [
        *base.metrics, DatasetMetric(name="doubled_revenue", expression="total_revenue * 2")]})
    async with seed_engine(dialect, datasets=seed_datasets(orders=orders)) as engine:
        yield engine


class Outcome:
    """What a query gave: its result keys, rows and row sources, or the type of the error it raised."""

    def __init__(self, *, columns: Sequence[str] = (), rows: Iterable[tuple[Any, ...]] = (),
                 error: type[BaseException] | None = None, sql: str | None = None,
                 row_sources: Sequence[str] = ()) -> None:
        self.columns = list(columns)
        self.rows = list(rows)
        self.error = error
        self.sql = sql
        self.row_sources = list(row_sources)

    def __repr__(self) -> str:
        return (f"Outcome(error={self.error}, columns={self.columns}, rows={self.rows}, "
                f"row_sources={self.row_sources})")


def _cell(value: Any) -> Any:
    if isinstance(value, float):
        return round(value, 6)
    if value is not None and not isinstance(value, (int, str, bool)):
        return str(value)[:19]
    return value


async def outcome(engine: SlayerQueryEngine, query: Mapping[str, Any] | Sequence[Mapping[str, Any]], *,
                  variables: Mapping[str, Any] | None = None) -> Outcome:
    """Execute ``query``; capture its keys, rows (values in column order) and SQL, or its error type."""
    def parse(q: Any) -> Any:
        return [SlayerQuery.model_validate(s) for s in q] if isinstance(q, list) else SlayerQuery.model_validate(q)

    try:
        resp = await engine.execute(parse(query), variables=dict(variables) if variables else None)
    except Exception as exc:  # noqa: BLE001 — the outcome IS the error type
        return Outcome(error=type(exc))
    return Outcome(columns=resp.columns, rows=[tuple(_cell(r[c]) for c in resp.columns) for r in resp.data],
                   sql=resp.sql, row_sources=resp.row_sources)


def assert_same_outcome(name: Outcome, longhand: Outcome, *, ordered: bool = False, same_keys: bool = True,
                        same_sql: bool = True, same_row_sources: bool = False) -> None:
    """The reference and its formula written out give the same rows and values, or the same error type."""
    assert name.error is longhand.error, f"reference: {name!r}\nlonghand: {longhand!r}"
    if longhand.error is not None:
        return
    if same_keys:
        assert name.columns == longhand.columns
    if ordered:
        assert name.rows == longhand.rows
    else:
        assert sorted(name.rows, key=repr) == sorted(longhand.rows, key=repr)
    if same_sql:
        assert name.sql == longhand.sql
    if same_row_sources:
        assert name.row_sources == longhand.row_sources


def by_key(o: Outcome, *keys: str) -> dict[tuple[Any, ...], tuple[Any, ...]]:
    """Rows indexed by the given result keys; the value is the rest of the row."""
    idx = [o.columns.index(k) for k in keys]
    rest = [i for i in range(len(o.columns)) if i not in idx]
    return {tuple(r[i] for i in idx): tuple(r[i] for i in rest) for r in o.rows}
