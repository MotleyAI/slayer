"""``INFORMATION_SCHEMA`` as Flight SQL serves it: schemata, tables and columns of the relation catalog."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from tests.facade._served_catalog import ServedCatalog, served

ORDERS = SlayerDataset(
    name="orders",
    data_source="jaffle",
    sql_table="orders",
    fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="revenue", datatype=DataType.FLOAT, description="revenue cents"),
        DatasetField(name="status", datatype=DataType.STRING, label="Status"),
        DatasetField(name="ordered_at", datatype=DataType.DATETIME),
    ],
    metrics=[
        DatasetMetric(name="aov", expression="sum(revenue) / count(*)", datatype=DataType.FLOAT),
    ],
    relationships=[DatasetRelationship(to="customers", from_columns=["id"], to_columns=["id"])],
)
CUSTOMERS = SlayerDataset(
    name="customers",
    data_source="jaffle",
    sql_table="customers",
    fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="region", datatype=DataType.STRING),
    ],
)


@pytest.fixture(scope="module")
def catalog(tmp_path_factory: pytest.TempPathFactory) -> Iterator[ServedCatalog]:
    with served(tmp_path_factory.mktemp("info_schema"), {"jaffle": [ORDERS, CUSTOMERS]}) as running:
        yield running


def _columns(catalog: ServedCatalog, table: str) -> dict[str, dict[str, Any]]:
    rows = catalog.flight("SELECT * FROM INFORMATION_SCHEMA.COLUMNS")
    return {r["column_name"]: r for r in rows if r["table_name"] == table}


@pytest.mark.parametrize("table", ["SCHEMATA", "TABLES", "COLUMNS"])
def test_supported_tables_answer(catalog: ServedCatalog, table: str) -> None:
    assert catalog.flight(f"SELECT * FROM INFORMATION_SCHEMA.{table}")


@pytest.mark.parametrize("table", ["METRICS", "DIMENSIONS"])
def test_the_metric_and_dimension_registries_are_gone(catalog: ServedCatalog, table: str) -> None:
    for sql in (f"SELECT * FROM INFORMATION_SCHEMA.{table}", f"SELECT * FROM slayer.INFORMATION_SCHEMA.{table}"):
        with pytest.raises(Exception, match=f"(?i){table}"):
            catalog.flight(sql)


def test_unknown_info_schema_table_is_refused(catalog: ServedCatalog) -> None:
    with pytest.raises(Exception, match="(?i)bogus|information_schema"):
        catalog.flight("SELECT * FROM information_schema.bogus")


def test_foreign_catalog_information_schema_is_refused(catalog: ServedCatalog) -> None:
    with pytest.raises(Exception, match="(?i)other|information_schema"):
        catalog.flight("SELECT * FROM other.INFORMATION_SCHEMA.TABLES")
    assert catalog.flight("SELECT * FROM slayer.INFORMATION_SCHEMA.TABLES")


@pytest.mark.parametrize("qualifier", ["SLAYER", "Slayer", "slayer"])
def test_catalog_qualifier_is_case_insensitive(catalog: ServedCatalog, qualifier: str) -> None:
    assert catalog.flight(f"SELECT * FROM {qualifier}.INFORMATION_SCHEMA.TABLES") == catalog.flight(
        "SELECT * FROM INFORMATION_SCHEMA.TABLES")


def test_foreign_schema_with_slayer_catalog_is_no_info_schema(catalog: ServedCatalog) -> None:
    with pytest.raises(pa.ArrowInvalid):  # a data statement naming no relation
        catalog.flight("SELECT * FROM slayer.public.TABLES")


def test_tables_table_shape(catalog: ServedCatalog) -> None:
    rows = catalog.flight("SELECT * FROM INFORMATION_SCHEMA.TABLES")
    assert list(rows[0]) == ["table_catalog", "table_schema", "table_name", "table_type"]
    assert {(r["table_schema"], r["table_name"]): r["table_type"] for r in rows} == {
        ("jaffle", "orders"): "TABLE", ("jaffle", "customers"): "TABLE"}


def test_schemata_table(catalog: ServedCatalog) -> None:
    rows = catalog.flight("SELECT * FROM INFORMATION_SCHEMA.SCHEMATA")
    assert rows == [{"catalog_name": "slayer", "schema_name": "jaffle"}]


def test_columns_table_lists_fields_then_measures(catalog: ServedCatalog) -> None:
    rows = catalog.flight("SELECT * FROM INFORMATION_SCHEMA.COLUMNS")
    assert {"table_catalog", "table_schema", "table_name", "column_name", "ordinal_position", "data_type",
            "is_nullable", "column_kind"} <= set(rows[0])
    orders = sorted((r for r in rows if r["table_name"] == "orders"), key=lambda r: r["ordinal_position"])
    assert [(r["column_name"], r["column_kind"]) for r in orders] == [
        ("id", "FIELD"), ("revenue", "FIELD"), ("status", "FIELD"), ("ordered_at", "FIELD"), ("aov", "MEASURE")]
    assert [r["ordinal_position"] for r in orders] == [1, 2, 3, 4, 5]
    assert {r["column_kind"] for r in rows} == {"FIELD", "MEASURE"}


def test_no_generated_or_joined_name_is_a_column(catalog: ServedCatalog) -> None:
    names = {r["column_name"] for r in catalog.flight("SELECT * FROM INFORMATION_SCHEMA.COLUMNS")}
    assert {"id", "revenue", "status", "ordered_at", "aov", "region"} == names


@pytest.mark.parametrize("sql", [
    "SELECT * FROM INFORMATION_SCHEMA.TABLES",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM Information_Schema.Tables",
])
def test_case_insensitive_information_schema_match(catalog: ServedCatalog, sql: str) -> None:
    assert {r["table_name"] for r in catalog.flight(sql)} == {"orders", "customers"}


def test_field_data_type_renders_as_jdbc_string(catalog: ServedCatalog) -> None:
    orders = _columns(catalog, "orders")
    assert {name: orders[name]["data_type"] for name in ("id", "revenue", "status", "ordered_at")} == {
        "id": "BIGINT", "revenue": "DOUBLE", "status": "VARCHAR", "ordered_at": "TIMESTAMP"}


def test_measure_data_type_carries_the_marker(catalog: ServedCatalog) -> None:
    orders = _columns(catalog, "orders")
    assert orders["aov"]["data_type"] == f"{orders['revenue']['data_type']} MEASURE"
