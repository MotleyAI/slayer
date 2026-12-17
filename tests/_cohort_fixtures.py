"""A customers → orders → lineitem chain for cohort queries: each lineitem has one order, each order one customer.

``orders`` (order_key, customer_key, order_date, total_price) and ``lineitem`` (line_key, order_key, price,
part_key, ship_date); ``lineitem.revenue = sum(price)``. Cohort (first order year) per customer: 1 → 1992,
2 → 1992, 3 → 1993, 4 → 1994. Revenue by (cohort, order year): (1992, 1992) 350, (1992, 1993) 120,
(1992, 1994) 180, (1993, 1993) 140, (1993, 1994) 70, (1994, 1994) 50. All 1992 revenue is 350.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from typing import Any

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")
POPULATIONS = ("orders", "lineitem", None)
M2O = RelationshipCardinality.MANY_TO_ONE

_CUSTOMERS = [(1, "a"), (2, "b"), (3, "c"), (4, "d")]
_ORDERS = [
    (1, 1, "1992-03-01", 10.0), (2, 1, "1993-05-01", 20.0), (3, 1, "1994-02-01", 30.0),
    (4, 2, "1992-07-01", 40.0), (5, 2, "1994-06-01", 50.0),
    (6, 3, "1993-02-01", 60.0), (7, 3, "1993-09-01", 70.0), (8, 3, "1994-11-01", 80.0),
    (9, 4, "1994-04-01", 90.0),
]
_LINEITEM = [
    (1, 1, 100.0, 1, "1992-03-05"), (2, 1, 50.0, 2, "1992-03-06"), (3, 2, 120.0, 1, "1993-05-03"),
    (4, 3, 90.0, 2, "1994-02-03"), (5, 3, 30.0, 3, "1994-02-04"), (6, 4, 200.0, 3, "1992-07-02"),
    (7, 5, 60.0, 1, "1994-06-02"), (8, 6, 80.0, 2, "1993-02-02"), (9, 7, 40.0, 3, "1993-09-02"),
    (10, 7, 20.0, 1, "1993-09-03"), (11, 8, 70.0, 2, "1994-11-02"), (12, 9, 50.0, 3, "1994-04-02"),
]

COHORT = "min(orders.order_date, partition_by=orders.customer_key)"
#: (cohort year, order year) → revenue.
REVENUE = {("1992", "1992"): 350.0, ("1992", "1993"): 120.0, ("1992", "1994"): 180.0,
           ("1993", "1993"): 140.0, ("1993", "1994"): 70.0, ("1994", "1994"): 50.0}
#: (cohort year, order year) → revenue / the cohort's first-year revenue.
INDEX = {("1992", "1992"): 1.0, ("1992", "1993"): round(120 / 350, 6), ("1992", "1994"): round(180 / 350, 6),
         ("1993", "1993"): 1.0, ("1993", "1994"): 0.5, ("1994", "1994"): 1.0}
#: The cohort ``date_range`` keeps the first two cohort years.
COHORT_RANGE = ["1992-01-01", "1993-12-31"]


def _seed(db_path: str) -> None:
    seed_tables(db_path, {
        "customers": ("customer_key INTEGER, name VARCHAR", _CUSTOMERS),
        "orders": ("order_key INTEGER, customer_key INTEGER, order_date DATE, total_price DOUBLE", _ORDERS),
        "lineitem": ("line_key INTEGER, order_key INTEGER, price DOUBLE, part_key INTEGER, ship_date DATE", _LINEITEM),
    })


def cohort_datasets(*, trusted: bool = False) -> list[SlayerDataset]:
    """``lineitem → orders → customers``, many-to-one; ``trusted`` marks the lineitem → orders hop."""
    def field(name: str, datatype: DataType) -> DatasetField:
        return DatasetField(name=name, datatype=datatype)

    return [
        SlayerDataset(name="customers", data_source="test", source="customers", primary_key=["customer_key"], fields=[
            field("customer_key", DataType.INTEGER), field("name", DataType.STRING)]),
        SlayerDataset(name="orders", data_source="test", source="orders", primary_key=["order_key"], fields=[
            field("order_key", DataType.INTEGER), field("customer_key", DataType.INTEGER),
            field("order_date", DataType.DATE), field("total_price", DataType.FLOAT)],
            relationships=[DatasetRelationship(to="customers", from_columns=["customer_key"],
                                               to_columns=["customer_key"], cardinality=M2O)]),
        SlayerDataset(name="lineitem", data_source="test", source="lineitem", primary_key=["line_key"], fields=[
            field("line_key", DataType.INTEGER), field("order_key", DataType.INTEGER),
            field("price", DataType.FLOAT), field("part_key", DataType.INTEGER), field("ship_date", DataType.DATE)],
            metrics=[DatasetMetric(name="revenue", expression="sum(price)")],
            relationships=[DatasetRelationship(to="orders", from_columns=["order_key"], to_columns=["order_key"],
                                               cardinality=M2O, trusted=trusted)]),
    ]


@asynccontextmanager
async def cohort_engine(dialect: str, *, trusted: bool = False) -> AsyncGenerator[SlayerQueryEngine]:
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=_seed, datasets=cohort_datasets(trusted=trusted)) as pair:
        yield pair[0]


def cohort_query(metric: str, *, population: str | None, cohort_range: bool = False,
                 cohort: str = COHORT, **extra: Any) -> dict[str, Any]:
    """Cohort year and order year (main), one metric aliased ``x``."""
    cohort_td: dict[str, Any] = {"field": cohort, "granularity": "year", "alias": "first_order_year"}
    if cohort_range:
        cohort_td["date_range"] = COHORT_RANGE
    query: dict[str, Any] = {
        "time_dimensions": [cohort_td, {"field": "orders.order_date", "granularity": "year", "alias": "order_year"}],
        "main_time_dimension": "order_year", "metrics": [{"metric": metric, "alias": "x"}], **extra}
    if population is not None:
        query["population"] = population
    return query


async def run(engine: SlayerQueryEngine, query: Mapping[str, Any], **kwargs: Any) -> SlayerResponse:
    return await engine.execute(SlayerQuery.model_validate(dict(query)), **kwargs)


def year(value: Any) -> str:
    return str(value)[:4]


def cells(resp: SlayerResponse, *keys: str) -> dict[tuple[str, ...], Any]:
    """``{(year of each key): x}``, values rounded."""
    out = {}
    for row in resp.data:
        value = row["x"]
        out[tuple(year(row[k]) for k in keys)] = round(float(value), 6) if value is not None else None
    return out
