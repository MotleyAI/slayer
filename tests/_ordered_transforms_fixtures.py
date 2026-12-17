"""Seeds for ordered transforms over an explicit order (spec: queries/transforms).

sales (id, store, size, amount) — "the size seed": A 1 10 | A 3 30 | B 1 5 | B 2 15 | B 3 25
orders (id, customer_id, amount, created_at) — "the Pareto seed":
  1 350 2024-01-10 | 2 70 2024-03-10 | 3 30 2024-02-10 | 4 70 2024-03-20
ships (id, rev, created_at, shipped_at), no default time dimension; created→shipped month:
  100 Jan→Feb | 50 Jan→Mar | 250 Feb→Feb | 400 Feb→Apr
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Sequence
from typing import Any

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev1737_fixtures import TableSpec, seed_backend, server_table_statements
from tests._engine_helpers import _engine_generate, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")

SALES = TableSpec(
    name="sales",
    columns=[("id", "INT"), ("store", "TEXT"), ("size", "INT"), ("amount", "INT")],
    rows=[(1, "A", 1, 10), (2, "A", 3, 30), (3, "B", 1, 5), (4, "B", 2, 15), (5, "B", 3, 25)],
)
NULL_SIZE_ROW = (6, "A", None, 7)
ORDERS = TableSpec(
    name="orders",
    columns=[("id", "INT"), ("customer_id", "INT"), ("amount", "INT"), ("created_at", "TIMESTAMP")],
    rows=[(1, 1, 350, "2024-01-10 09:00:00"), (2, 2, 70, "2024-03-10 09:00:00"),
          (3, 3, 30, "2024-02-10 09:00:00"), (4, 4, 70, "2024-03-20 09:00:00")],
)
SHIPS = TableSpec(
    name="ships",
    columns=[("id", "INT"), ("rev", "INT"), ("created_at", "TIMESTAMP"), ("shipped_at", "TIMESTAMP")],
    rows=[(1, 100, "2025-01-15 09:00:00", "2025-02-01 09:00:00"),
          (2, 50, "2025-01-20 09:00:00", "2025-03-05 09:00:00"),
          (3, 250, "2025-02-15 09:00:00", "2025-02-20 09:00:00"),
          (4, 400, "2025-02-18 09:00:00", "2025-04-01 09:00:00")],
)
TABLES = (SALES, ORDERS, SHIPS)

SIZE_CELLS = [("A", 1), ("A", 3), ("B", 1), ("B", 2), ("B", 3)]
#: Cells in (size, store) order: (1, A), (1, B), (2, B), (3, A), (3, B).
WHOLE_RESULT_ORDER = [("A", 1), ("B", 1), ("B", 2), ("A", 3), ("B", 3)]
AMOUNT = "sum(sales.amount)"
REVENUE = "sum(orders.amount)"
PARETO = f"cumsum({REVENUE}, order_by={REVENUE} DESC, partition_by=[])"
PARETO_OVER = (f"SUM({REVENUE}) OVER (ORDER BY {REVENUE} DESC, orders.customer_id "
               "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")
PARETO_TOTALS = {1: 350, 2: 420, 4: 490, 3: 520}
STREAK = f"consecutive_periods({AMOUNT} > 8, order_by=sales.size)"
STREAK_OF_CELL = {("A", 1): 1, ("A", 3): 2, ("B", 1): 0, ("B", 2): 1, ("B", 3): 2}


def _col(name: str, datatype: DataType = DataType.INTEGER, **kw: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **kw)


def sales_dataset(*, data_source: str = "test", **kw: Any) -> SlayerDataset:
    return SlayerDataset(name="sales", data_source=data_source, sql_table="sales", fields=[
        _col("id", primary_key=True), _col("store", DataType.STRING), _col("size"), _col("amount")], **kw)


def orders_dataset(*, data_source: str = "test") -> SlayerDataset:
    return SlayerDataset(name="orders", data_source=data_source, sql_table="orders", fields=[
        _col("id", primary_key=True), _col("customer_id"), _col("amount"), _col("created_at", DataType.DATETIME)])


def ships_dataset(*, data_source: str = "test") -> SlayerDataset:
    return SlayerDataset(name="ships", data_source=data_source, sql_table="ships", fields=[
        _col("id", primary_key=True), _col("rev"), _col("created_at", DataType.DATETIME),
        _col("shipped_at", DataType.DATETIME)])


def ordered_datasets(*, data_source: str = "test") -> list[SlayerDataset]:
    return [sales_dataset(data_source=data_source), orders_dataset(data_source=data_source),
            ships_dataset(data_source=data_source)]


def server_datasets(*, data_source: str) -> list[SlayerDataset]:
    return [sales_dataset(data_source=data_source), orders_dataset(data_source=data_source)]


def server_statements(backend: str) -> list[str]:
    """Every statement seeding the size and Pareto seeds on a server backend."""
    return [s for table in (SALES, ORDERS) for s in server_table_statements(table, backend=backend)]


@contextlib.asynccontextmanager
async def ordered_engine(backend: str, *, tables: Sequence[TableSpec] = TABLES) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(
        dialect=backend, seed=lambda p: seed_backend(backend, p, tables), datasets=ordered_datasets(),
    ) as (engine, _):
        yield engine


def size_query(*metrics: str, dimensions: Sequence[Any] = ("sales.store", "sales.size"), **extra: Any) -> SlayerQuery:
    """The size seed grouped by store and size, metrics aliased ``v0``, ``v1``, …"""
    return SlayerQuery.model_validate({
        "population": "sales", "dimensions": list(dimensions),
        "metrics": [{"metric": m, "alias": f"v{i}"} for i, m in enumerate(metrics)], **extra})


def pareto_query(*metrics: str, **extra: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.customer_id"],
        "metrics": [{"metric": m, "alias": f"v{i}"} for i, m in enumerate(metrics)], **extra})


def num(value: Any) -> Any:
    """An int where the value is whole, a rounded float otherwise, NULL kept."""
    if value is None:
        return None
    as_float = round(float(value), 3)
    return int(as_float) if as_float == int(as_float) else as_float


def by_cell(resp: SlayerResponse, value: str = "v0") -> dict[tuple[str, Any], Any]:
    """``value`` per (store, size) cell, failing on a duplicated cell."""
    got = {(r["sales.store"], num(r["sales.size"])): num(r[value]) for r in resp.data}
    assert len(got) == len(resp.data), resp.data
    return got


def by_customer(resp: SlayerResponse, value: str = "v0") -> dict[int, Any]:
    got = {int(r["orders.customer_id"]): num(r[value]) for r in resp.data}
    assert len(got) == len(resp.data), resp.data
    return got


async def generate(query: SlayerQuery, *, dialect: str = "duckdb") -> str:
    """Dry-run SQL for ``query``; the plan-time refusals raise here."""
    datasets = ordered_datasets()
    return await _engine_generate(
        query=query, dataset=next(d for d in datasets if d.name == query.population),
        extra_datasets=[d for d in datasets if d.name != query.population], dialect=dialect, validate=False)


async def assert_cell_streak(engine: SlayerQueryEngine) -> None:
    assert by_cell(await engine.execute(size_query(STREAK))) == STREAK_OF_CELL


async def assert_pareto_running_total(engine: SlayerQueryEngine) -> None:
    assert by_customer(await engine.execute(pareto_query(PARETO))) == PARETO_TOTALS
