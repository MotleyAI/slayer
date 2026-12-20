"""A dataset's stored relationships in the wire catalog: ``RELATIONSHIP`` rows of ``table_constraints``."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from tests.facade._served_catalog import ServedCatalog, served


def _dataset(
    *,
    name: str,
    data_source: str = "ds1",
    fields: list[DatasetField] | None = None,
    relationships: list[DatasetRelationship] | None = None,
    primary_key: list[str] | None = None,
) -> SlayerDataset:
    return SlayerDataset(
        name=name,
        data_source=data_source,
        source=name,
        fields=fields or [],
        primary_key=primary_key or [],
        relationships=relationships or [],
    )


def _stores() -> SlayerDataset:
    return _dataset(
        name="stores",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="name", datatype=DataType.STRING),
        ],
        primary_key=["id"],
    )


def _orders(*relationships: DatasetRelationship) -> SlayerDataset:
    return _dataset(
        name="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="store_id", datatype=DataType.INTEGER),
        ],
        primary_key=["id"],
        relationships=list(relationships),
    )


def _relationships(catalog: ServedCatalog) -> list[dict[str, Any]]:
    return catalog.pg("SELECT table_schema, table_name, constraint_name, target_table_schema, target_table_name, "
                      "target_columns, relationship_cardinality FROM information_schema.table_constraints "
                      "WHERE constraint_type = 'RELATIONSHIP'")


def _row(name: str, *, cardinality: str = "MANY_TO_ONE") -> dict[str, Any]:
    return {"table_schema": "ds1", "table_name": "orders", "constraint_name": name, "target_table_schema": "ds1",
            "target_table_name": "stores", "target_columns": "id", "relationship_cardinality": cardinality}


def test_a_table_lists_its_relationship_as_a_constraint(tmp_path: Path) -> None:
    orders = _orders(DatasetRelationship(name="order_store", to="stores", from_columns=["store_id"],
                                         to_columns=["id"]))
    with served(tmp_path, {"ds1": [orders, _stores()]}) as catalog:
        assert _relationships(catalog) == [_row("order_store")]
        assert catalog.pg("SELECT table_name, column_name FROM information_schema.key_column_usage "
                          "WHERE constraint_name = 'order_store'") == [
            {"table_name": "orders", "column_name": "store_id"}]


def test_the_join_type_does_not_change_the_constraint(tmp_path: Path) -> None:
    orders = _orders(DatasetRelationship(name="order_store", to="stores", from_columns=["store_id"],
                                         to_columns=["id"], join_type=JoinType.INNER))
    with served(tmp_path, {"ds1": [orders, _stores()]}) as catalog:
        assert _relationships(catalog) == [_row("order_store")]


def test_a_stored_cardinality_is_reported(tmp_path: Path) -> None:
    orders = _orders(DatasetRelationship(name="order_store", to="stores", from_columns=["store_id"],
                                         to_columns=["id"], cardinality=RelationshipCardinality.ONE_TO_ONE))
    with served(tmp_path, {"ds1": [orders, _stores()]}) as catalog:
        assert _relationships(catalog) == [_row("order_store", cardinality="ONE_TO_ONE")]


def test_a_relationship_is_listed_on_its_source_only(tmp_path: Path) -> None:
    orders = _orders(DatasetRelationship(name="order_store", to="stores", from_columns=["store_id"],
                                         to_columns=["id"]))
    with served(tmp_path, {"ds1": [orders, _stores()]}) as catalog:
        assert [r["table_name"] for r in _relationships(catalog)] == ["orders"]
        keys = catalog.pg("SELECT conname, contype FROM pg_catalog.pg_constraint")
        assert sorted((r["conname"], r["contype"]) for r in keys) == [
            ("order_store_fkey", "f"), ("orders_pkey", "p"), ("stores_pkey", "p")]
