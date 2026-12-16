"""The dated fixture of queries/partitioned-aggregates › Re-aggregation consumes attached operands as datasets.

orders (id, region, city, amount, ordered_at); ``orders.city → cities.name`` is many-to-one:
   1 North Alpha  10 2024-01-10 | 2 North Alpha 20 2024-02-10 | 3 North Alpha  30 2024-02-12
   4 North Beta    5 2024-02-20 | 5 South Alpha 40 2024-01-15 | 6 South Gamma 100 2024-03-05
   7 North Beta    7 2024-03-25 | 8 South Alpha  1 2024-04-02
cities: Alpha UK | Beta FR | Gamma UK. Derived: ``is_alpha`` (city = 'Alpha'), ``big`` (amount > 15);
custom ``dsum`` (SUM({value})).

CRM cells (city, region, month): (Alpha, North, Jan) 10, (Alpha, North, Feb) 50, (Beta, North, Feb) 5,
(Alpha, South, Jan) 40, (Gamma, South, Mar) 100, (Beta, North, Mar) 7, (Alpha, South, Apr) 1.
CR cells (city, region): (Alpha, North) 60, (Beta, North) 12, (Alpha, South) 41, (Gamma, South) 100.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.models import Aggregation, DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery, TimeDimension
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._engine_helpers import seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")

REGION = "orders.region"
CITY = "orders.city"
DATE = "orders.ordered_at"
CRM = f"sum(orders.amount, partition_by=[{CITY}, {REGION}, {DATE}])"
CR = f"sum(orders.amount, partition_by=[{CITY}, {REGION}])"
JAN, FEB, MAR, APR, MAY, JUN = "2024-01", "2024-02", "2024-03", "2024-04", "2024-05", "2024-06"

ORDERS = TableSpec(
    name="orders",
    columns=[("id", "INT"), ("region", "TEXT"), ("city", "TEXT"), ("amount", "DOUBLE"), ("ordered_at", "DATE")],
    rows=[
        (1, "North", "Alpha", 10.0, "2024-01-10"),
        (2, "North", "Alpha", 20.0, "2024-02-10"),
        (3, "North", "Alpha", 30.0, "2024-02-12"),
        (4, "North", "Beta", 5.0, "2024-02-20"),
        (5, "South", "Alpha", 40.0, "2024-01-15"),
        (6, "South", "Gamma", 100.0, "2024-03-05"),
        (7, "North", "Beta", 7.0, "2024-03-25"),
        (8, "South", "Alpha", 1.0, "2024-04-02"),
    ],
)
CITIES = TableSpec(
    name="cities", columns=[("name", "TEXT"), ("country", "TEXT")],
    rows=[("Alpha", "UK"), ("Beta", "FR"), ("Gamma", "UK")],
)


def orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders", sql_table="orders", data_source="test", default_time_dimension="ordered_at",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="city", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="ordered_at", datatype=DataType.DATE),
            DatasetField(name="is_alpha", expression="city = 'Alpha'", datatype=DataType.BOOLEAN),
            DatasetField(name="big", expression="amount > 15", datatype=DataType.BOOLEAN),
        ],
        relationships=[DatasetRelationship(to="cities", from_columns=["city"], to_columns=["name"])],
        aggregations=[Aggregation(name="dsum", expression="SUM({value})")],
    )


def cities_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="cities", sql_table="cities", data_source="test",
        fields=[
            DatasetField(name="name", datatype=DataType.STRING, primary_key=True),
            DatasetField(name="country", datatype=DataType.STRING),
        ],
    )


async def make_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """Body for a ``params=BACKENDS`` fixture."""
    backend = request.param
    if backend == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(
        dialect=backend, seed=lambda p: seed_backend(backend, p, [ORDERS, CITIES]),
        datasets=[orders_dataset(), cities_dataset()],
    ) as (engine, _):
        yield engine


# --------------------------------------------------------------------------- #
# Query shorthands and readers
# --------------------------------------------------------------------------- #
def m(expression: str, name: str = "v") -> QueryMetric:
    return QueryMetric(metric=expression, alias=name)


def month_td() -> list[TimeDimension]:
    return [TimeDimension(field=DATE, granularity=TimeGranularity.MONTH)]


def orders_q(**kw: Any) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


def by_region_month(*metrics: QueryMetric, **kw: Any) -> SlayerQuery:
    return orders_q(dimensions=[REGION], time_dimensions=month_td(), metrics=list(metrics), **kw)


def by_region(*metrics: QueryMetric, **kw: Any) -> SlayerQuery:
    return orders_q(dimensions=[REGION], metrics=list(metrics), **kw)


def num(value: Any) -> Optional[float]:
    return None if value is None else float(value)


def month_col(resp: SlayerResponse) -> str:
    return next(k for k in resp.columns if "ordered_at" in k or "timestamp" in k)


def region_month(resp: SlayerResponse, name: str = "v") -> dict:
    """``{(region, YYYY-MM): value}``, asserting one row per cell."""
    tkey = month_col(resp)
    out = {(r[REGION], str(r[tkey])[:7]): num(r[name]) for r in resp.data}
    assert len(out) == len(resp.data), "duplicate result rows for one (region, month)"
    return out


def per_region(resp: SlayerResponse, name: str = "v") -> dict:
    """``{region: value}``, asserting one row per region."""
    out = {r[REGION]: num(r[name]) for r in resp.data}
    assert len(out) == len(resp.data), "duplicate result rows for one region"
    return out


def per_month(resp: SlayerResponse, name: str = "v") -> dict:
    tkey = month_col(resp)
    out = {str(r[tkey])[:7]: num(r[name]) for r in resp.data}
    assert len(out) == len(resp.data), "duplicate result rows for one month"
    return out


def cells(per_region_values: dict[str, dict[str, Optional[float]]]) -> dict:
    """``{(region, month): value}`` from ``{region: {month: value}}``."""
    return {(reg, mo): v for reg, months in per_region_values.items() for mo, v in months.items()}


def assert_cells(got: dict, want: dict) -> None:
    assert set(got) == set(want), (sorted(got, key=repr), sorted(want, key=repr))
    for k, v in want.items():
        assert got[k] == (None if v is None else pytest.approx(v)), (k, got[k], v)
