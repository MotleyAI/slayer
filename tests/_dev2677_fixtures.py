"""Shapes whose order names one sorted value more than once, over upstream's ``retail`` data and ``retail_model``."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any, Literal

import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2217_fixtures import DS, NATIVE, STRICT, fixture_texts, run_as
from tests._dev2243_fixtures import make_storage, store_document
from tests._engine_helpers import owned_query_engine
from tests._ossie_case_scripts import WIDE_TABLE
from tests._ossie_gate_suite import read_case

SALES_SQL = """
CREATE SCHEMA IF NOT EXISTS shop;
CREATE TABLE shop.sales (sale_id INTEGER PRIMARY KEY, sold_on DATE NOT NULL, amount INTEGER NOT NULL);
INSERT INTO shop.sales VALUES (1, DATE '2025-01-05', 10), (2, DATE '2025-01-20', 5), (3, DATE '2025-02-03', 7),
  (4, DATE '2025-03-11', 4);
"""
SAVED = "regions_saved"
REGIONS = [("EAST",), ("NORTH",), ("WEST",)]
REGION_PAIRS = [("EAST", "EAST"), ("NORTH", "NORTH"), ("WEST", "WEST")]
BARE_AND_ALIASED = ["customers.region", {"field": "customers.region", "alias": "area"}]
N = {"metric": "count(customers.*)", "alias": "n"}
FIRST = ("asc", "default")


def sales_dataset(data_source: str = DS) -> SlayerDataset:
    return SlayerDataset(name="sales", source="shop.sales", data_source=data_source, fields=[
        DatasetField(name="sale_id", datatype=DataType.INTEGER),
        DatasetField(name="sold_on", datatype=DataType.DATE),
        DatasetField(name="amount", datatype=DataType.INTEGER)], primary_key=['sale_id'])


class Shape(BaseModel):
    """A query, the rows it answers in order over ``keys``, and its final plan's order as (direction, nulls)."""

    model_config = ConfigDict(frozen=True)

    name: str
    query: Any
    keys: tuple[str, ...]
    rows: list[tuple[Any, ...]]
    planned: list[tuple[str, str]]
    #: The same query with only each sorted value's first order entry.
    first_only: Any = None
    kind: Literal["query", "sql", "saved"] = "query"
    conformance: str = NATIVE
    #: A spec scenario (run on SQL Server too).
    scenario: bool = True


def _a09(conformance: str) -> Shape:
    return Shape(name=f"a09_aliases_{conformance}", query=read_case(WIDE_TABLE / "a09_aliases.ost").query,
                 keys=("customers.region",), rows=REGIONS, planned=[FIRST], conformance=conformance)


SHAPES: list[Shape] = [
    _a09(NATIVE),
    _a09(STRICT),
    Shape(name="field_and_alias",
          query={"dimensions": BARE_AND_ALIASED,
                 "order": [{"field": "customers.region"}, {"field": "area", "direction": "desc"}]},
          first_only={"dimensions": BARE_AND_ALIASED, "order": [{"field": "customers.region"}]},
          keys=("customers.region", "area"), rows=REGION_PAIRS, planned=[FIRST]),
    Shape(name="asc_then_desc",
          query={"dimensions": ["customers.region"],
                 "order": [{"field": "customers.region"}, {"field": "customers.region", "direction": "desc"}]},
          first_only={"dimensions": ["customers.region"], "order": [{"field": "customers.region"}]},
          keys=("customers.region",), rows=REGIONS, planned=[FIRST]),
    Shape(name="two_metric_aliases",
          query={"dimensions": ["customers.region"], "metrics": [N, {"metric": "count(customers.*)", "alias": "m"}],
                 "order": [{"field": "n"}, {"field": "m"}]},
          first_only={"dimensions": ["customers.region"], "metrics": [N, {"metric": "count(customers.*)", "alias": "m"}],
                      "order": [{"field": "n"}]},
          keys=("n",), rows=[(1,), (1,), (2,)], planned=[FIRST]),
    Shape(name="repeat_after_distinct",
          query={"dimensions": BARE_AND_ALIASED, "metrics": [N],
                 "order": [{"field": "customers.region"}, {"field": "n", "direction": "desc"},
                           {"field": "area", "direction": "desc"}]},
          first_only={"dimensions": BARE_AND_ALIASED, "metrics": [N],
                      "order": [{"field": "customers.region"}, {"field": "n", "direction": "desc"}]},
          keys=("customers.region", "n"), rows=[("EAST", 2), ("NORTH", 1), ("WEST", 1)],
          planned=[FIRST, ("desc", "default")]),
    Shape(name="unprojected_min_max",
          query={"dimensions": ["customers.region"],
                 "order": [{"field": "customers.customer_id"},
                           {"field": "customers.customer_id", "direction": "desc"}]},
          keys=("customers.region",), rows=[("EAST",), ("WEST",), ("NORTH",)],
          planned=[FIRST, ("desc", "default")]),
    Shape(name="sql_column_and_alias", kind="sql",
          query="SELECT customers.region, customers.region AS area FROM retail_model.customers "
                "GROUP BY customers.region ORDER BY customers.region, area",
          keys=("region", "area"), rows=REGION_PAIRS, planned=[("asc", "last")]),
    Shape(name="first_entry_keeps_its_nulls", scenario=False,
          query={"dimensions": BARE_AND_ALIASED,
                 "order": [{"field": "customers.region", "nulls": "first"},
                           {"field": "area", "direction": "desc", "nulls": "last"}]},
          first_only={"dimensions": BARE_AND_ALIASED, "order": [{"field": "customers.region", "nulls": "first"}]},
          keys=("customers.region", "area"), rows=REGION_PAIRS, planned=[("asc", "first")]),
    Shape(name="transform_time_dimension_bare_and_aliased", scenario=False,
          query={"time_dimensions": [{"field": "sales.sold_on", "granularity": "month"}],
                 "dimensions": [{"field": "date_trunc('month', sales.sold_on)", "alias": "month"}],
                 "metrics": [{"metric": "cumsum(sum(sales.amount))", "alias": "running"}]},
          keys=("month", "running"),
          rows=[(datetime.date(2025, 1, 1), 15), (datetime.date(2025, 2, 1), 22), (datetime.date(2025, 3, 1), 26)],
          planned=[FIRST]),
    Shape(name="query_list_final_stage", scenario=False,
          query=[{"name": "per_region", "dimensions": BARE_AND_ALIASED, "metrics": [N]},
                 {"population": "per_region", "dimensions": ["per_region.area", {"field": "per_region.area",
                                                                                 "alias": "a2"}],
                  "metrics": [{"metric": "sum(per_region.n)", "alias": "total"}]}],
          keys=("a2", "total"), rows=[("EAST", 2), ("NORTH", 1), ("WEST", 1)], planned=[FIRST]),
    Shape(name="saved_query_by_name", scenario=False, kind="saved",
          query={"dimensions": BARE_AND_ALIASED, "order": [{"field": "customers.region"}, {"field": "area"}]},
          keys=("customers.region", "area"), rows=REGION_PAIRS, planned=[FIRST]),
]
SCENARIOS = [s for s in SHAPES if s.scenario]


async def run_shape(engine: SlayerQueryEngine, shape: Shape, query: Any = None, **kwargs: Any) -> SlayerResponse:
    """Run ``shape`` (or ``query`` in its place) through the shape's front end."""
    query = shape.query if query is None else query
    if shape.kind == "sql":
        return await engine.execute_slayer_sql(query, **kwargs)
    if shape.kind == "saved":
        await engine.create_dataset_from_query(query=query, name=SAVED)
        return await engine.execute(SAVED, **kwargs)
    return await run_as(engine, query, shape.conformance, **kwargs)


def ordered_rows(response: SlayerResponse, keys: Sequence[str]) -> list[tuple[Any, ...]]:
    return [tuple(_plain(row[k]) for k in keys) for row in response.data]


def _plain(value: Any) -> Any:
    if isinstance(value, datetime.datetime):
        return value.date()
    return value


def sql_of(response: SlayerResponse) -> str:
    assert response.sql is not None
    return response.sql


def order_terms(sql: str, *, dialect: str) -> list[str]:
    """The statement-level ``ORDER BY`` terms, without direction."""
    order = sqlglot.parse_one(sql, read=dialect).args.get("order")
    return [o.this.sql(dialect=dialect) for o in order.expressions] if order else []


def order_lists(sql: str, *, dialect: str) -> list[list[str]]:
    """Every non-window ``ORDER BY``'s terms, without direction."""
    return [[o.this.sql(dialect=dialect) for o in order.expressions]
            for order in sqlglot.parse_one(sql, read=dialect).find_all(exp.Order)
            if not isinstance(order.parent, exp.Window)]


def unread_ctes(sql: str, *, dialect: str) -> set[str]:
    statement = sqlglot.parse_one(sql, read=dialect)
    return {c.alias for c in statement.find_all(exp.CTE)} - {t.name for t in statement.find_all(exp.Table)}


@contextlib.asynccontextmanager
async def emission_engine(base: Path, *, ds_type: str = "mssql") -> AsyncGenerator[SlayerQueryEngine]:
    """A dry-run engine over ``retail_model`` and ``sales`` on a ``ds_type`` datasource it never connects to."""
    storage = make_storage("yaml", base)
    await storage.save_datasource(DatasourceConfig(name=DS, type=ds_type, host="h", database="d", username="u",
                                                   password="p"))
    await store_document(storage, fixture_texts("retail")[1], data_source=DS)
    await storage.save_dataset(sales_dataset())
    async with owned_query_engine(storage=storage) as engine:
        yield engine


@contextlib.asynccontextmanager
async def retail_engine(base: Path, datasource: DatasourceConfig,
                        datasets: Sequence[SlayerDataset] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over ``retail_model`` stored on ``datasource``, which already holds ``retail``."""
    storage = make_storage("yaml", base)
    async with owned_query_engine(storage=storage, datasources=[datasource]) as engine:
        await store_document(storage, fixture_texts("retail")[1], data_source=datasource.name)
        for dataset in datasets:
            await storage.save_dataset(dataset)
        yield engine
