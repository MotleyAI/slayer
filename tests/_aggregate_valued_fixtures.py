"""One store for the statements whose aggregate reading the engine decides, on SQLite or DuckDB.

fn    (id, amount): 1 1.4 | 2 2.6 | 3 4.2      aggregations nvl, round, to_date, dow, each MAX({value})
plain (id, amount): 1 1.4 | 2 2.6 | 3 2.6      no aggregation
orders (id, region, amount): EU 10 20 30 | US 40 50 60 | AS 70      metric revenue_rank, a window over an aggregate
sales: the rank-direction rows
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1847_fixtures import _SALES_ROWS_WIDE, sales_dataset
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import Backend

DS = "agg"
#: Aggregation names a library function, spelling, cast or date part also has.
LIBRARY_NAMED = ("nvl", "round", "to_date", "dow")
MAX_AMOUNT = 4.2
#: ``round(amount)`` of each ``plain`` row.
PLAIN_ROUNDED = [(1,), (3,), (3,)]
RANK_OF_REGION = {"US": 1, "AS": 2, "EU": 3}

FN = Table(name="fn", columns=(("id", "INT"), ("amount", "DOUBLE")), rows=((1, 1.4), (2, 2.6), (3, 4.2)))
PLAIN = Table(name="plain", columns=(("id", "INT"), ("amount", "DOUBLE")), rows=((1, 1.4), (2, 2.6), (3, 2.6)))
ORDERS = Table(name="orders", columns=(("id", "INT"), ("region", "TEXT"), ("amount", "INT")), rows=(
    (1, "EU", 10), (2, "EU", 20), (3, "EU", 30), (4, "US", 40), (5, "US", 50), (6, "US", 60), (7, "AS", 70)))
SALES = Table(name="sales", columns=(
    ("id", "INT"), ("region", "TEXT"), ("city", "TEXT"), ("product", "TEXT"), ("amount", "DOUBLE"),
    ("quantity", "DOUBLE"), ("unit_price", "DOUBLE")), rows=tuple(_SALES_ROWS_WIDE))


def _amounts(name: str, *, aggregations: tuple[str, ...] = ()) -> SlayerDataset:
    return SlayerDataset(
        name=name, data_source=DS, source=name, primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="amount", datatype=DataType.FLOAT)],
        aggregations=[Aggregation(name=a, expression="MAX({value})") for a in aggregations])


def datasets() -> list[SlayerDataset]:
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="region", datatype=DataType.STRING),
                DatasetField(name="amount", datatype=DataType.INTEGER)],
        metrics=[DatasetMetric(name="revenue_rank", expression="RANK() OVER (ORDER BY SUM(amount) DESC)")])
    return [_amounts("fn", aggregations=LIBRARY_NAMED), _amounts("plain"), orders,
            sales_dataset().model_copy(update={"data_source": DS})]


@contextlib.asynccontextmanager
async def aggregate_valued_engine(backend: Backend, base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    provider = file_provider(backend, base / "db", [FN, PLAIN, ORDERS, SALES])
    async with gate_engine(provider, base / "engine", data_source=DS, datasets=datasets()) as engine:
        yield engine
