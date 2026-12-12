"""A derived field reading no column of its own dataset keeps that dataset's row in its dependency closure.

Customers 1 → 3 orders, 2 → 1 order, 3 → none; credits 10 / 20 / 40 (total 70). ``orders.one`` is ``1`` and
``orders.kst`` is ``'k'``: by either, ``sum(customers.credit)`` is 70 under ``associate``, never 90.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import sqlite3
import tempfile
from collections.abc import AsyncGenerator
from typing import Any

import duckdb
import pytest
import pytest_asyncio
from sqlalchemy.exc import DBAPIError

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import AssociationError, PartitionKeyError
from slayer.core.keys import FieldKey, FieldSqlKey
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.cardinality.relationship_safety import undetermined_witness
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.source_bundle import ResolvedSourceBundle
from tests._dev2420_fixtures import BACKENDS
from tests._engine_helpers import seed_tables, seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked

MODES = ("error", "associate")


def _seed(db_path: str) -> None:
    seed_tables(db_path, {
        "customers": ("customer_key INTEGER, credit DOUBLE", [(1, 10.0), (2, 20.0), (3, 40.0)]),
        "orders": ("order_key INTEGER, customer_key INTEGER, shop_key INTEGER, status VARCHAR",
                   [(1, 1, 1, "ok"), (2, 1, 1, "ok"), (3, 1, 1, "ok"), (4, 2, 1, "ok")]),
        "shops": ("shop_key INTEGER, label VARCHAR", [(1, "x")]),
    })


def _datasets() -> list[SlayerDataset]:
    customers = SlayerDataset(
        name="customers", data_source="test", sql_table="customers",
        fields=[DatasetField(name="customer_key", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="credit", datatype=DataType.FLOAT),
                DatasetField(name="cone", datatype=DataType.INTEGER, expression="1"),
                DatasetField(name="ca", datatype=DataType.INTEGER, expression="cb + 1"),
                DatasetField(name="cb", datatype=DataType.INTEGER, expression="ca + 1")])
    orders = SlayerDataset(
        name="orders", data_source="test", sql_table="orders",
        fields=[DatasetField(name="order_key", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_key", datatype=DataType.INTEGER),
                DatasetField(name="shop_key", datatype=DataType.INTEGER),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="one", datatype=DataType.INTEGER, expression="1"),
                DatasetField(name="kst", datatype=DataType.STRING, expression="'k'"),
                DatasetField(name="ustatus", datatype=DataType.STRING, expression="upper(status)"),
                DatasetField(name="slabel", datatype=DataType.STRING, expression="shop.label"),
                DatasetField(name="ccred", datatype=DataType.FLOAT, expression="customer.credit")],
        relationships=[
            DatasetRelationship(name="customer", to="customers", from_columns=["customer_key"],
                                to_columns=["customer_key"], cardinality=RelationshipCardinality.MANY_TO_ONE),
            DatasetRelationship(name="shop", to="shops", from_columns=["shop_key"], to_columns=["shop_key"],
                                cardinality=RelationshipCardinality.MANY_TO_ONE)])
    shops = SlayerDataset(
        name="shops", data_source="test", sql_table="shops",
        fields=[DatasetField(name="shop_key", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="label", datatype=DataType.STRING)])
    return [customers, orders, shops]


class _Seeded:
    def __init__(self, engine: SlayerQueryEngine, db_path: str) -> None:
        self.engine = engine
        self.db_path = db_path


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def shop(request: pytest.FixtureRequest) -> AsyncGenerator[_Seeded]:
    async with checked(seeded_exec_engine(dialect=request.param, seed=_seed, datasets=_datasets())) as (engine, db):
        yield _Seeded(engine, db)


def _q(metric: str, *dimensions: str, mode: str, population: str = "customers") -> SlayerQuery:
    return SlayerQuery.model_validate({"population": population, "dimensions": list(dimensions),
                                       "to_many_handling": mode, "metrics": [{"metric": metric, "alias": "x"}]})


async def _rows(engine: SlayerQueryEngine, query: SlayerQuery) -> list[tuple[Any, ...]]:
    resp = await engine.execute(query)
    return sorted((tuple(r[c] for c in resp.columns) for r in resp.data), key=repr)


CREDIT = "sum(customers.credit)"
BY_ONE = "sum(customers.credit, partition_by=orders.one)"
BY_CONE = "sum(customers.credit, partition_by=customers.cone)"


# --------------------------------------------------------------------------- #
# A constant (or other-dataset-only) derived field of a to-many dataset.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("dimension", ["orders.status", "orders.one", "orders.kst", "orders.slabel", "orders.ccred"])
async def test_error_refuses_a_to_many_dimension(shop: _Seeded, dimension: str) -> None:
    query = _q(CREDIT, dimension, mode="error")
    with pytest.raises(AssociationError):
        await shop.engine.execute(query)


@MODULE_LOOP
@pytest.mark.parametrize("dimensions", [(), ("orders.one",)], ids=["no_dimension", "as_dimension"])
async def test_error_refuses_a_to_many_constant_partition_key(shop: _Seeded, dimensions: tuple[str, ...]) -> None:
    query = _q(BY_ONE, *dimensions, mode="error")
    with pytest.raises(PartitionKeyError):
        await shop.engine.execute(query)


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "dimension", "rows"), [
    (CREDIT, "orders.one", [(1, 70.0)]),
    (CREDIT, "orders.kst", [("k", 70.0)]),
    (BY_ONE, "orders.one", [(1, 70.0)]),
    (CREDIT, "orders.slabel", [("x", 30.0), (None, 40.0)]),
], ids=["constant", "string_constant", "constant_partition_key", "related_column_only"])
async def test_associate_counts_each_customer_once(shop: _Seeded, metric: str, dimension: str,
                                                   rows: list[tuple[Any, ...]]) -> None:
    assert await _rows(shop.engine, _q(metric, dimension, mode="associate")) == sorted(rows, key=repr)


@MODULE_LOOP
@pytest.mark.xfail(strict=True, raises=DBAPIError,
                   reason="DEV-2656: a field whose relationship leads back to the population fails in the database")
async def test_a_field_reading_back_into_the_population(shop: _Seeded) -> None:
    rows = await _rows(shop.engine, _q(CREDIT, "orders.ccred", mode="associate"))
    assert rows == sorted([(10.0, 10.0), (20.0, 20.0), (None, 40.0)], key=repr)


@MODULE_LOOP
async def test_associate_refuses_a_to_many_constant_partition_key_without_its_dimension(shop: _Seeded) -> None:
    query = _q(BY_ONE, mode="associate")
    with pytest.raises(PartitionKeyError):
        await shop.engine.execute(query)


# --------------------------------------------------------------------------- #
# Unchanged: host constants and derived fields over grain members stay determined.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("metric", [CREDIT, BY_CONE, "sum(sum(customers.credit, partition_by=customers.customer_key))"])
async def test_a_host_constant_dimension_is_determined(shop: _Seeded, mode: str, metric: str) -> None:
    assert await _rows(shop.engine, _q(metric, "customers.cone", mode=mode)) == [(1, 70.0)]


@MODULE_LOOP
@pytest.mark.parametrize("mode", MODES)
async def test_a_derived_partition_key_over_a_grain_member_is_determined(shop: _Seeded, mode: str) -> None:
    rows = await _rows(shop.engine, _q("count(orders.*, partition_by=orders.ustatus)", "orders.status", mode=mode,
                                       population="orders"))
    assert rows == [("ok", 4)]


# --------------------------------------------------------------------------- #
# A partition key the empty grain determines adds no partition.
# --------------------------------------------------------------------------- #
def _runs(db_path: str, sql: str) -> list[tuple[Any, ...]]:
    connect = duckdb.connect if db_path.endswith(".duckdb") else sqlite3.connect
    # A copy: DuckDB refuses a second in-process connection to the engine's file under another configuration.
    with tempfile.TemporaryDirectory() as tmp:
        copy = shutil.copy(db_path, os.path.join(tmp, os.path.basename(db_path)))
        with contextlib.closing(connect(copy)) as con:
            return list(con.execute(sql).fetchall())


@MODULE_LOOP
@pytest.mark.parametrize("mode", MODES)
async def test_a_host_constant_partition_key_without_dimensions_is_the_total(shop: _Seeded, mode: str) -> None:
    assert await _rows(shop.engine, _q(BY_CONE, mode=mode)) == [(70.0,)]
    assert await _rows(shop.engine, _q("sum(customers.credit, partition_by=[])", mode=mode)) == [(70.0,)]
    planned = await shop.engine.execute(_q(BY_CONE, mode=mode), dry_run=True)
    assert planned.sql is not None
    assert _runs(shop.db_path, planned.sql) == [(70.0,)]


@MODULE_LOOP
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(("dimension", "rows"), [
    ("customers.customer_key", [(1, 70.0), (2, 70.0), (3, 70.0)]),
    ("customers.cone", [(1, 70.0)]),
])
async def test_a_host_constant_partition_key_beside_a_dimension(shop: _Seeded, mode: str, dimension: str,
                                                                rows: list[tuple[Any, ...]]) -> None:
    assert await _rows(shop.engine, _q(BY_CONE, dimension, mode=mode)) == rows


# --------------------------------------------------------------------------- #
# The determination witness.
# --------------------------------------------------------------------------- #
def _witness(key: Any, *, determined: Any) -> Any:
    datasets = _datasets()
    bundle = ResolvedSourceBundle(dialect="duckdb", population=datasets[0], referenced_datasets=datasets)
    return undetermined_witness(key=key, leaf_determined=determined, anchor_dataset=datasets[0], bundle=bundle)


def _fields_only(key: Any) -> bool:
    return isinstance(key, FieldKey)


@pytest.mark.parametrize("field", ["one", "kst", "slabel"])
def test_a_derived_field_reading_no_own_column_is_its_own_witness(field: str) -> None:
    assert _witness(FieldSqlKey(path=("orders",), dataset="orders", field_name=field),
                    determined=lambda _k: False) is not None


def test_a_host_constant_is_determined() -> None:
    assert _witness(FieldSqlKey(path=(), dataset="customers", field_name="cone"), determined=lambda _k: False) is None


def test_a_derived_field_over_a_determined_column_is_determined() -> None:
    assert _witness(FieldSqlKey(path=("orders",), dataset="orders", field_name="ustatus"),
                    determined=_fields_only) is None


def test_a_cyclic_derived_field_fails_closed() -> None:
    assert _witness(FieldSqlKey(path=(), dataset="customers", field_name="ca"), determined=_fields_only) is not None
