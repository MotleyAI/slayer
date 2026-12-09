"""Standalone datasets are listed under the schema named as their datasource; ``public`` and a datasource's
``postgres_schema`` are never advertised."""

from __future__ import annotations

from pathlib import Path

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from tests.facade._served_catalog import ServedCatalog, served

SYSTEM_SCHEMAS = {"pg_catalog", "information_schema"}


def _dataset(name: str, ds: str, *, relationships=None) -> SlayerDataset:
    return SlayerDataset(
        name=name, data_source=ds, sql_table=name,
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="val", datatype=DataType.FLOAT),
        ],
        relationships=relationships or [],
    )


def _schemas(catalog: ServedCatalog) -> set[str]:
    listed = {r["schema_name"] for r in catalog.pg("SELECT schema_name FROM information_schema.schemata")}
    namespaces = {r["nspname"] for r in catalog.pg("SELECT nspname FROM pg_catalog.pg_namespace")}
    assert listed - SYSTEM_SCHEMAS == namespaces - SYSTEM_SCHEMAS == set(catalog.flight_schemas()) - SYSTEM_SCHEMAS
    return listed - SYSTEM_SCHEMAS


def _tables(catalog: ServedCatalog, schema: str) -> set[str]:
    rows = catalog.pg(f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{schema}'")
    return {r["table_name"] for r in rows}


def test_each_datasource_is_its_own_schema(tmp_path: Path) -> None:
    with served(tmp_path, {"sales": [_dataset("orders", "sales")], "hr": [_dataset("people", "hr")]}) as catalog:
        assert _schemas(catalog) == {"sales", "hr"}
        assert _tables(catalog, "sales") == {"orders"}
        assert _tables(catalog, "hr") == {"people"}


def test_a_postgres_schema_is_not_advertised(tmp_path: Path) -> None:
    with served(tmp_path, {"sales": [_dataset("orders", "sales")], "hr": [_dataset("people", "hr")]},
                fields={"hr": {"postgres_schema": "hr_schema"}}) as catalog:
        assert _schemas(catalog) == {"sales", "hr"}
        assert _tables(catalog, "hr") == {"people"}
        assert _tables(catalog, "hr_schema") == set()


def test_datasets_of_one_name_are_each_listed(tmp_path: Path) -> None:
    with served(tmp_path, {"primary": [_dataset("orders", "primary")],
                           "secondary": [_dataset("orders", "secondary")]}) as catalog:
        assert _schemas(catalog) == {"primary", "secondary"}
        assert _tables(catalog, "primary") == _tables(catalog, "secondary") == {"orders"}
        assert set(catalog.flight_tables()) == {("primary", "orders"), ("secondary", "orders")}


def test_a_relationship_targets_its_own_datasources_dataset(tmp_path: Path) -> None:
    orders = _dataset(
        "orders", "sales",
        relationships=[DatasetRelationship(name="order_customer", to="customers", from_columns=["id"],
                                           to_columns=["id"])],
    )
    with served(tmp_path, {"sales": [orders, _dataset("customers", "sales")],
                           "hr": [_dataset("customers", "hr")]}) as catalog:
        assert catalog.pg("SELECT table_schema, table_name, target_table_schema, target_table_name "
                          "FROM information_schema.table_constraints WHERE constraint_type = 'RELATIONSHIP'") == [
            {"table_schema": "sales", "table_name": "orders", "target_table_schema": "sales",
             "target_table_name": "customers"}]
