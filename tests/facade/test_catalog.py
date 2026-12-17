"""What the wire catalog lists for stored datasets: schemas, tables, and each table's fields then measures."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from slayer.core.enums import DataType
from slayer.core.models import (
    Aggregation,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    SlayerDataset,
)
from tests.facade._served_catalog import ServedCatalog, served

SYSTEM_SCHEMAS = {"pg_catalog", "information_schema"}


def _dataset(
    *,
    name: str,
    data_source: str = "ds1",
    fields: list[DatasetField] | None = None,
    metrics: list[DatasetMetric] | None = None,
    aggregations: list[Aggregation] | None = None,
    relationships: list[DatasetRelationship] | None = None,
    hidden: bool = False,
    sql: str | None = None,
    description: str | None = None,
    primary_key: list[str] | None = None,
) -> SlayerDataset:
    return SlayerDataset(
        name=name,
        data_source=data_source,
        source=sql or name,
        fields=fields or [],
        primary_key=primary_key or [],
        metrics=metrics or [],
        aggregations=aggregations or [],
        relationships=relationships or [],
        hidden=hidden,
        description=description,
    )


def _tables(catalog: ServedCatalog) -> set[tuple[str, str]]:
    rows = catalog.pg("SELECT table_schema, table_name FROM information_schema.tables")
    return {(r["table_schema"], r["table_name"]) for r in rows}


def _columns(catalog: ServedCatalog, *, schema: str, table: str) -> list[dict[str, Any]]:
    return catalog.pg("SELECT column_name, data_type, udt_name, column_kind, description, label "
                      f"FROM information_schema.columns WHERE table_schema = '{schema}' "
                      f"AND table_name = '{table}' ORDER BY ordinal_position")


def _names(catalog: ServedCatalog, *, schema: str, table: str) -> list[str]:
    return [c["column_name"] for c in _columns(catalog, schema=schema, table=table)]


def test_empty_catalog_lists_no_schema(tmp_path: Path) -> None:
    with served(tmp_path, {"ds1": []}) as catalog:
        schemas = {r["schema_name"] for r in catalog.pg("SELECT schema_name FROM information_schema.schemata")}
        assert schemas - SYSTEM_SCHEMAS == set()
        assert _tables(catalog) == set()
        assert catalog.flight_schemas() == []


def test_single_table_lists_its_fields_and_nothing_generated(tmp_path: Path) -> None:
    model = _dataset(
        name="orders",
        primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="revenue", datatype=DataType.FLOAT),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="ordered_at", datatype=DataType.DATETIME),
        ],
    )
    with served(tmp_path, {"ds1": [model]}) as catalog:
        columns = _columns(catalog, schema="ds1", table="orders")
        assert [(c["column_name"], c["column_kind"], c["data_type"]) for c in columns] == [
            ("id", "FIELD", "int8"), ("revenue", "FIELD", "float8"), ("status", "FIELD", "text"),
            ("ordered_at", "FIELD", "timestamp")]
        everywhere = {r["attname"] for r in catalog.pg("SELECT attname FROM pg_catalog.pg_attribute")}
        everywhere |= {name for schema in catalog.flight_tables().values() for name in schema.names}
        assert everywhere == {"id", "revenue", "status", "ordered_at"}


def test_hidden_model_excluded(tmp_path: Path) -> None:
    visible = _dataset(name="orders", fields=[DatasetField(name="x", datatype=DataType.INTEGER)])
    hidden = _dataset(name="ghost", hidden=True, fields=[DatasetField(name="x", datatype=DataType.INTEGER)])
    with served(tmp_path, {"ds1": [visible, hidden]}) as catalog:
        assert _tables(catalog) == {("ds1", "orders")}
        assert set(catalog.flight_tables()) == {("ds1", "orders")}


def test_a_field_named_row_count_is_an_ordinary_field(tmp_path: Path) -> None:
    model = _dataset(name="orders", fields=[DatasetField(name="row_count", datatype=DataType.INTEGER)])
    with served(tmp_path, {"ds1": [model]}) as catalog:
        assert [(c["column_name"], c["column_kind"]) for c in _columns(catalog, schema="ds1", table="orders")] == [
            ("row_count", "FIELD")]


def test_saved_model_measure_listed_with_declared_type(tmp_path: Path) -> None:
    measure = DatasetMetric(name="aov", expression="sum(revenue) / count(*)", datatype=DataType.FLOAT,
                            label="AOV", description="Avg order value")
    model = _dataset(
        name="orders",
        fields=[DatasetField(name="revenue", datatype=DataType.FLOAT)],
        metrics=[measure],
    )
    with served(tmp_path, {"ds1": [model]}) as catalog:
        revenue, aov = _columns(catalog, schema="ds1", table="orders")
        assert (revenue["column_name"], revenue["column_kind"], revenue["data_type"]) == ("revenue", "FIELD", "float8")
        assert aov == {"column_name": "aov", "data_type": "float8 MEASURE", "udt_name": "float8",
                       "column_kind": "MEASURE", "description": "Avg order value", "label": "AOV"}


def test_no_aggregation_is_a_column(tmp_path: Path) -> None:
    model = _dataset(
        name="orders",
        fields=[DatasetField(name="revenue", datatype=DataType.FLOAT, allowed_aggregations=["sum", "avg"]),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="ordered_at", datatype=DataType.DATETIME)],
        aggregations=[Aggregation(name="my_count", expression="COUNT(DISTINCT {value})")],
    )
    with served(tmp_path, {"ds1": [model]}) as catalog:
        assert _names(catalog, schema="ds1", table="orders") == ["revenue", "status", "ordered_at"]


def test_a_related_datasets_fields_are_not_columns(tmp_path: Path) -> None:
    orders = _dataset(
        name="orders",
        fields=[DatasetField(name="customer_id", datatype=DataType.INTEGER)],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )
    customers = _dataset(
        name="customers",
        primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
        ],
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
    )
    regions = _dataset(
        name="regions",
        primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="name", datatype=DataType.STRING)],
    )
    with served(tmp_path, {"ds1": [orders, customers, regions]}) as catalog:
        assert _names(catalog, schema="ds1", table="orders") == ["customer_id"]
        assert _names(catalog, schema="ds1", table="customers") == ["id", "region_id"]
        assert _names(catalog, schema="ds1", table="regions") == ["id", "name"]
        assert {name: schema.names for (_, name), schema in catalog.flight_tables().items()} == {
            "orders": ["customer_id"], "customers": ["id", "region_id"], "regions": ["id", "name"]}


def test_table_type_view_for_sql_backed_model(tmp_path: Path) -> None:
    view_model = SlayerDataset(
        name="custom_view",
        data_source="ds1",
        source="SELECT 1 AS id, 'a' AS label",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="label", datatype=DataType.STRING),
        ],
    )
    with served(tmp_path, {"ds1": [view_model]}) as catalog:
        assert catalog.pg("SELECT table_schema, table_name, table_type FROM information_schema.tables") == [
            {"table_schema": "ds1", "table_name": "custom_view", "table_type": "VIEW"}]


def test_multiple_datasources_keep_disjoint_schemas(tmp_path: Path) -> None:
    m1 = _dataset(name="t", data_source="dsA", fields=[DatasetField(name="x", datatype=DataType.INTEGER)])
    m2 = _dataset(name="t", data_source="dsB", fields=[DatasetField(name="y", datatype=DataType.INTEGER)])
    with served(tmp_path, {"dsA": [m1], "dsB": [m2]}) as catalog:
        assert _tables(catalog) == {("dsA", "t"), ("dsB", "t")}
        assert _names(catalog, schema="dsA", table="t") == ["x"]
        assert _names(catalog, schema="dsB", table="t") == ["y"]
        assert set(catalog.flight_tables()) == {("dsA", "t"), ("dsB", "t")}
