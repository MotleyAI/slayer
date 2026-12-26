"""Spec: database/execution › A MotherDuck datasource behaves as a DuckDB datasource — the scenarios no shared server
check covers, as mixins over a ``family`` provider (``tests/_duckdb_family.py``)."""

from __future__ import annotations

from datetime import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from tests._duckdb_family import FamilyProvider, family_storage, fresh_namespace

_DS = "family"


async def _ingested(datasource: DatasourceConfig) -> dict[str, SlayerDataset]:
    client = SlayerSQLClient(datasource=datasource)
    try:
        return {d.name: d for d in await ingestion.ingest_datasource_async(datasource, client=client)}
    finally:
        await client.aclose()
        client.close()


def _rows(datasource: DatasourceConfig, sql: str) -> list[dict[str, Any]]:
    client = SlayerSQLClient(datasource=datasource)
    try:
        return client.execute_sync(sql).rows
    finally:
        client.close()


class ProviderRoundTripChecks:
    def test_a_seeded_table_reads_back(self, family: FamilyProvider) -> None:
        namespace = fresh_namespace("round_trip")
        family.run(namespace, ["CREATE TABLE t (id INTEGER, label VARCHAR)", "INSERT INTO t VALUES (1, 'a'), (2, 'b')"])
        assert _rows(family.datasource(namespace, name=_DS), "SELECT id, label FROM t ORDER BY id") == [
            {"id": 1, "label": "a"}, {"id": 2, "label": "b"}]


class TimeOfDayChecks:
    """Spec scenario: A time of day keeps its microseconds."""

    @pytest.fixture(scope="class")
    def shifts(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> Any:
        namespace = fresh_namespace("time_of_day")
        family.run(namespace, [
            "CREATE TABLE shifts (id INTEGER PRIMARY KEY, starts_at TIME)",
            "INSERT INTO shifts VALUES (1, TIME '12:34:56.123456'), (2, NULL)",
        ])
        shifts = SlayerDataset.model_validate({
            "name": "shifts", "source": "shifts", "data_source": _DS, "primary_key": ["id"],
            "fields": [{"name": "id", "datatype": "Integer"}, {"name": "starts_at", "datatype": "Time"}]})
        return family_storage(family, namespace, tmp_path_factory.mktemp("time_of_day"), name=_DS,
                              datasets=[shifts])

    async def test_a_time_column_keeps_its_microseconds(self, shifts: Any) -> None:
        response = await SlayerQueryEngine(storage=shifts).execute(query=SlayerQuery.model_validate(
            {"population": "shifts", "dimensions": ["shifts.id", "shifts.starts_at"]}))
        got = {int(r["shifts.id"]): r["shifts.starts_at"] for r in response.data}
        assert got == {1: time(12, 34, 56, 123456), 2: None}
        assert type(got[1]) is time

    async def test_a_time_literal_keeps_its_microseconds(self, shifts: Any) -> None:
        response = await SlayerQueryEngine(storage=shifts).execute(query=SlayerQuery.model_validate({
            "population": "shifts", "dimensions": [{"field": "TIME '12:34:56.123456'", "alias": "v"}],
            "filters": ["shifts.id = 1"]}))
        assert response.data == [{"v": time(12, 34, 56, 123456)}]


#: DuckDB's values for nested types; MotherDuck's endpoint sends them as text.
NESTED = [
    ("[[1, 2], [3]]", [[1, 2], [3]]),
    ("[[]]::INTEGER[][]", [[]]),
    ("NULL::INTEGER[][]", None),
    ("[['a', NULL], ['b']]::VARCHAR[][]", [["a", None], ["b"]]),
    ("{'a': 1, 'b': 'x'}", {"a": 1, "b": "x"}),
    ("{'a': 'it''s, {x}'}", {"a": "it's, {x}"}),
    ("{'a': [1, 2]}", {"a": [1, 2]}),
    ("[{'a': 1}]", [{"a": 1}]),
    ("MAP {'k': 1}", {"k": 1}),
    ("[1.5, 2.25]::DECIMAL(10,2)[]", [Decimal("1.50"), Decimal("2.25")]),
    ("1.2::FLOAT", 1.2000000476837158),
    ("{'f': [1.2::FLOAT]}", {"f": [1.2000000476837158]}),
    ("MAP {[1, 2]: 3}", {"key": [[1, 2]], "value": [3]}),
    ("[MAP {1: 2}, NULL]", [{1: 2}, None]),
    ("['a'::ENUM('a', 'b'), NULL]", ["a", None]),
]


def _typed(value: Any) -> Any:
    """``value`` with each leaf beside its type, so ``Decimal('1.5')`` and ``1.5`` differ."""
    if isinstance(value, list):
        return [_typed(v) for v in value]
    if isinstance(value, dict):
        return {k: _typed(v) for k, v in value.items()}
    return (type(value), value)


class NestedValueChecks:
    """Spec scenario: A nested list reads as a list (and a STRUCT or MAP as DuckDB's value)."""

    @pytest.fixture(scope="class")
    def nested(self, family: FamilyProvider) -> DatasourceConfig:
        namespace = fresh_namespace("nested")
        family.run(namespace, ["CREATE TABLE grid (id INTEGER, cells INTEGER[][])",
                               "INSERT INTO grid VALUES (1, [[1, 2], [3]]), (2, NULL)"])
        return family.datasource(namespace, name=_DS)

    @pytest.mark.parametrize(("sql", "expected"), NESTED, ids=[s for s, _ in NESTED])
    def test_a_nested_value_reads_as_duckdb_returns_it(self, nested: DatasourceConfig, sql: str,
                                                       expected: Any) -> None:
        [row] = _rows(nested, f"SELECT {sql} AS v")
        assert _typed(row["v"]) == _typed(expected)

    def test_a_nested_list_column_reads_as_a_list(self, nested: DatasourceConfig) -> None:
        rows = _rows(nested, "SELECT id, cells FROM grid ORDER BY id")
        assert rows == [{"id": 1, "cells": [[1, 2], [3]]}, {"id": 2, "cells": None}]


class IngestionScenarioChecks:
    """Spec scenario: Ingestion matches DuckDB."""

    @pytest.fixture(scope="class")
    def shop(self, family: FamilyProvider) -> dict[str, SlayerDataset]:
        namespace = fresh_namespace("ingest_shop")
        family.run(namespace, [
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR)",
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id), "
            "amount DECIMAL(10,2), placed_at TIMESTAMP, tags VARCHAR[], grid INTEGER[][])",
            "COMMENT ON TABLE orders IS 'Customer orders'",
            "COMMENT ON COLUMN orders.amount IS 'Order amount'",
            "INSERT INTO customers VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO orders VALUES (1, 1, 10.50, TIMESTAMP '2024-01-01 10:00:00', ['x'], [[1]]), "
            "(2, 2, 25.25, TIMESTAMP '2024-01-02 11:00:00', [], NULL)",
        ])
        return run_sync(_ingested(family.datasource(namespace, name=_DS)))

    def test_columns_carry_duckdbs_types(self, shop: dict[str, SlayerDataset]) -> None:
        types = {f.name: f.datatype for f in shop["orders"].fields}
        assert {k: types[k] for k in ("id", "customer_id", "amount", "placed_at", "tags", "grid")} == {
            "id": DataType.INTEGER, "customer_id": DataType.INTEGER, "amount": DataType.DECIMAL,
            "placed_at": DataType.DATETIME, "tags": DataType.ARRAY, "grid": DataType.ARRAY}
        assert {f.name: f.datatype for f in shop["customers"].fields}["name"] is DataType.STRING

    def test_keys_and_relationships(self, shop: dict[str, SlayerDataset]) -> None:
        assert shop["orders"].primary_key == ["id"]
        (relationship,) = shop["orders"].relationships
        assert relationship.to.lower().endswith("customers")
        assert (relationship.from_columns, relationship.to_columns) == (["customer_id"], ["id"])

    def test_comments_become_descriptions(self, shop: dict[str, SlayerDataset]) -> None:
        assert shop["orders"].description == "Customer orders"
        assert {f.name: f.description for f in shop["orders"].fields}["amount"] == "Order amount"


class DriftScenarioChecks:
    """Spec scenario: Drift is detected."""

    async def test_a_query_reading_a_dropped_column_fails_with_drift(self, family: FamilyProvider,
                                                                     tmp_path: Path) -> None:
        namespace = fresh_namespace("drift_query")
        family.run(namespace, ["CREATE TABLE products (id INTEGER PRIMARY KEY, sku VARCHAR, description VARCHAR)",
                               "INSERT INTO products VALUES (1, 'a', 'x')"])
        datasource = family.datasource(namespace, name=_DS)
        datasets = list((await _ingested(datasource)).values())
        storage = family_storage(family, namespace, tmp_path, name=_DS, datasets=datasets)
        query = SlayerQuery.model_validate({"population": "products", "dimensions": ["products.description"]})
        assert (await SlayerQueryEngine(storage=storage).execute(query=query)).data == [
            {"products.description": "x"}]
        family.run(namespace, ["ALTER TABLE products DROP COLUMN description"])
        engine = SlayerQueryEngine(storage=storage)
        with pytest.raises(SchemaDriftError, match="products"):
            await engine.execute(query=query)
