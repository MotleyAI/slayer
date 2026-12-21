"""A stored definition's references are read from its declaring dataset, whatever the spelling of the path it is
composed onto — including the reverse hop ``customer`` back into the population ``customers``.

Customers 1 → 3 orders, 2 → 1 order, 3 → none; credits 10 / 20 / 40; tiers gold / silver / bronze; every order's
``status`` is ``ok`` and ``tier`` is ``o``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import AssociationError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.reference_closure import fragment_closure
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type
from tests._dev2420_fixtures import BACKENDS
from tests._engine_helpers import seed_tables, seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked


def _seed(db_path: str) -> None:
    seed_tables(db_path, {
        "customers": ("customer_key INTEGER, credit DOUBLE, tier VARCHAR",
                      [(1, 10.0, "gold"), (2, 20.0, "silver"), (3, 40.0, "bronze")]),
        "orders": ("order_key INTEGER, customer_key INTEGER, status VARCHAR, tier VARCHAR",
                   [(1, 1, "ok", "o"), (2, 1, "ok", "o"), (3, 1, "ok", "o"), (4, 2, "ok", "o")]),
    })


def _datasets() -> list[SlayerDataset]:
    customers = SlayerDataset(
        name="customers", data_source="test", source="customers",
        fields=[DatasetField(name="customer_key", datatype=DataType.INTEGER),
                DatasetField(name="credit", datatype=DataType.FLOAT),
                DatasetField(name="tier", datatype=DataType.STRING),
                DatasetField(name="utier", datatype=DataType.STRING, expression="upper(tier)")], primary_key=['customer_key'])
    orders = SlayerDataset(
        name="orders", data_source="test", source="orders",
        fields=[DatasetField(name="order_key", datatype=DataType.INTEGER),
                DatasetField(name="customer_key", datatype=DataType.INTEGER),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="tier", datatype=DataType.STRING),
                DatasetField(name="ccred", datatype=DataType.FLOAT, expression="customer.credit"),
                DatasetField(name="ctier", datatype=DataType.STRING, expression="customer.tier"),
                DatasetField(name="cutier", datatype=DataType.STRING, expression="customer.utier"),
                DatasetField(name="rich", datatype=DataType.STRING, expression="status",
                             filter="customer.credit >= 20"),
                DatasetField(name="ustatus", datatype=DataType.STRING, expression="upper(orders.status)")], primary_key=['order_key'],
        relationships=[
            DatasetRelationship(name="customer", to="customers", from_columns=["customer_key"],
                                to_columns=["customer_key"], cardinality=RelationshipCardinality.MANY_TO_ONE)])
    return [customers, orders]


class _Seeded:
    def __init__(self, engine: SlayerQueryEngine, dialect: str) -> None:
        self.engine = engine
        self.dialect = dialect


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def shop(request: pytest.FixtureRequest) -> AsyncGenerator[_Seeded]:
    async with checked(seeded_exec_engine(dialect=request.param, seed=_seed, datasets=_datasets())) as (engine, _db):
        yield _Seeded(engine, request.param)


def _q(metric: str, dimension: str, *, mode: str = "associate", population: str = "customers") -> SlayerQuery:
    return SlayerQuery.model_validate({"population": population, "dimensions": [dimension],
                                       "to_many_handling": mode, "metrics": [{"metric": metric, "alias": "x"}]})


async def _rows(engine: SlayerQueryEngine, query: SlayerQuery) -> list[tuple[Any, ...]]:
    resp = await engine.execute(query)
    return sorted((tuple(r[c] for c in resp.columns) for r in resp.data), key=repr)


def _sorted(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return sorted(rows, key=repr)


CREDIT = "sum(customers.credit)"
COUNT = "count(customers.*)"


# --------------------------------------------------------------------------- #
# Reading back into the population over the reverse hop.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("metric", "rows"), [
    (CREDIT, [(10.0, 10.0), (20.0, 20.0), (None, 40.0)]),
    (COUNT, [(10.0, 1), (20.0, 1), (None, 1)]),
], ids=["sum", "count"])
async def test_a_definition_reads_back_into_the_population(shop: _Seeded, metric: str,
                                                          rows: list[tuple[Any, ...]]) -> None:
    assert await _rows(shop.engine, _q(metric, "orders.ccred")) == _sorted(rows)


def _joined_table(join: exp.Join) -> str | None:
    src = join.this
    if isinstance(src, exp.Subquery):
        src = src.this.find(exp.Table)
    return src.name if isinstance(src, exp.Table) else None


@MODULE_LOOP
async def test_reading_back_joins_the_population_dataset_again(shop: _Seeded) -> None:
    planned = await shop.engine.execute(_q(CREDIT, "orders.ccred"), dry_run=True)
    assert planned.sql is not None
    tree = sqlglot.parse_one(planned.sql, dialect=dialect_for_ds_type(shop.dialect).sqlglot_name)
    table_of = {t.alias_or_name: t.name for t in tree.find_all(exp.Table)}
    credits = [c for c in tree.find_all(exp.Column) if c.name == "credit" and c.table]
    assert credits, planned.sql
    assert all(table_of.get(c.table) == "customers" for c in credits), planned.sql
    for select in tree.find_all(exp.Select):
        joined = [_joined_table(j) for j in select.args.get("joins") or []]
        if "orders" in joined:
            assert "customers" in joined[joined.index("orders") + 1:], planned.sql


@MODULE_LOOP
@pytest.mark.parametrize("metric", [CREDIT, COUNT])
async def test_reading_back_stays_refused_under_error(shop: _Seeded, metric: str) -> None:
    query = _q(metric, "orders.ccred", mode="error")
    with pytest.raises(AssociationError):
        await shop.engine.execute(query)


@MODULE_LOOP
@pytest.mark.parametrize(("dimension", "rows"), [
    ("orders.ctier", [("gold", 1), ("silver", 1), (None, 1)]),
    ("orders.cutier", [("GOLD", 1), ("SILVER", 1), (None, 1)]),
    ("orders.rich", [("ok", 1), (None, 2)]),
    ("orders.ustatus", [("OK", 2), (None, 1)]),
], ids=["same_named_column_never_read_instead", "derived_field_read_back", "field_filter_read_back",
        "own_dataset_qualifier"])
async def test_a_definition_is_read_from_its_own_dataset(shop: _Seeded, dimension: str,
                                                         rows: list[tuple[Any, ...]]) -> None:
    assert await _rows(shop.engine, _q(COUNT, dimension)) == _sorted(rows)


@MODULE_LOOP
async def test_the_same_field_from_its_own_dataset_is_unchanged(shop: _Seeded) -> None:
    rows = await _rows(shop.engine, _q("count(orders.*)", "orders.ccred", population="orders"))
    assert rows == _sorted([(10.0, 3), (20.0, 1)])


# --------------------------------------------------------------------------- #
# The planner's dependency closure reads the definition the same way.
# --------------------------------------------------------------------------- #
def test_the_closure_of_a_definition_read_back_crosses_its_own_relationship() -> None:
    customers, orders = _datasets()
    bundle = ResolvedSourceBundle(dialect="duckdb", population=customers, referenced_datasets=[customers, orders])
    closure = fragment_closure(sql="customer.credit", dataset=orders, owner_path=("customer",),
                               anchor_relation="customer", bundle=bundle)
    assert closure is not None
    assert ("customer", "customer") in closure
