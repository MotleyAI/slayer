"""The flat column views BI tools introspect (``information_schema.columns``, ``pg_attribute``, ``pg_class``,
``pg_description``) list a relation's own fields and measures only, and number them alike."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import (
    Aggregation,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    SlayerDataset,
)
from tests.facade._served_catalog import ServedCatalog, served


def _dataset(
    *,
    name: str,
    fields: list[DatasetField],
    relationships: list[DatasetRelationship] | None = None,
    metrics: list[DatasetMetric] | None = None,
    aggregations: list[Aggregation] | None = None,
    primary_key: list[str] | None = None,
) -> SlayerDataset:
    return SlayerDataset(
        name=name,
        data_source="jaffle",
        source=name,
        fields=fields,
        primary_key=primary_key or [],
        relationships=relationships or [],
        metrics=metrics or [],
        aggregations=aggregations or [],
    )


ORDERS = _dataset(
    name="orders",
    fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, description="order pk"),
        DatasetField(name="customer_id", datatype=DataType.INTEGER, description="fk"),
        DatasetField(name="total", datatype=DataType.FLOAT, description="ord total"),
        DatasetField(name="ordered_at", datatype=DataType.DATETIME),
    ],
    primary_key=["id"],
    relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    metrics=[DatasetMetric(name="aov", expression="sum(total) / count(*)", datatype=DataType.FLOAT,
                           description="avg order")],
    aggregations=[Aggregation(name="my_count", expression="COUNT(DISTINCT {value})")],
)
CUSTOMERS = _dataset(
    name="customers",
    fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, description="cust pk"),
        DatasetField(name="name", datatype=DataType.STRING, description="cust name"),
        DatasetField(name="email", datatype=DataType.STRING),
    ],
    primary_key=["id"],
)
#: Each relation's own columns: fields in dataset order, then measures.
OWN = {"orders": ["id", "customer_id", "total", "ordered_at", "aov"], "customers": ["id", "name", "email"]}


@pytest.fixture(scope="module")
def catalog(tmp_path_factory: pytest.TempPathFactory) -> Iterator[ServedCatalog]:
    with served(tmp_path_factory.mktemp("flat_views"), {"jaffle": [ORDERS, CUSTOMERS]}) as running:
        yield running


def _attributes(catalog: ServedCatalog) -> list[dict[str, Any]]:
    return catalog.pg("SELECT c.relname, c.relnatts, a.attname, a.attnum FROM pg_catalog.pg_attribute a "
                      "JOIN pg_catalog.pg_class c ON a.attrelid = c.oid ORDER BY c.relname, a.attnum")


def test_information_schema_columns_lists_own_columns_only(catalog: ServedCatalog) -> None:
    rows = catalog.pg("SELECT table_name, column_name, ordinal_position FROM information_schema.columns "
                      "ORDER BY table_name, ordinal_position")
    assert {t: [r["column_name"] for r in rows if r["table_name"] == t] for t in OWN} == OWN
    assert {t: [r["ordinal_position"] for r in rows if r["table_name"] == t] for t in OWN} == {
        t: list(range(1, len(names) + 1)) for t, names in OWN.items()}
    assert len(rows) == sum(len(names) for names in OWN.values())


def test_flight_information_schema_columns_lists_own_columns_only(catalog: ServedCatalog) -> None:
    rows = sorted(catalog.flight("SELECT * FROM INFORMATION_SCHEMA.COLUMNS"), key=lambda r: r["ordinal_position"])
    assert {t: [r["column_name"] for r in rows if r["table_name"] == t] for t in OWN} == OWN


def test_pg_attribute_lists_own_columns_only(catalog: ServedCatalog) -> None:
    rows = _attributes(catalog)
    assert {t: [r["attname"] for r in rows if r["relname"] == t] for t in OWN} == OWN
    assert {t: [r["attnum"] for r in rows if r["relname"] == t] for t in OWN} == {
        t: list(range(1, len(names) + 1)) for t, names in OWN.items()}


def test_pg_class_relnatts_matches_the_column_count(catalog: ServedCatalog) -> None:
    rows = catalog.pg("SELECT relname, relnatts FROM pg_catalog.pg_class WHERE relkind <> 'i'")
    assert {r["relname"]: r["relnatts"] for r in rows} == {t: len(names) for t, names in OWN.items()}


def test_pg_description_numbers_columns_as_pg_attribute_does(catalog: ServedCatalog) -> None:
    rows = catalog.pg("SELECT c.relname, d.objsubid, d.description FROM pg_catalog.pg_description d "
                      "JOIN pg_catalog.pg_class c ON d.objoid = c.oid WHERE d.objsubid <> 0")
    assert {(r["relname"], r["objsubid"]): r["description"] for r in rows} == {
        ("orders", 1): "order pk", ("orders", 2): "fk", ("orders", 3): "ord total", ("orders", 5): "avg order",
        ("customers", 1): "cust pk", ("customers", 2): "cust name"}


def test_no_view_lists_a_joined_or_generated_name(catalog: ServedCatalog) -> None:
    names = {r["column_name"] for r in catalog.pg("SELECT column_name FROM information_schema.columns")}
    names |= {r["attname"] for r in _attributes(catalog)}
    names |= {name for schema in catalog.flight_tables().values() for name in schema.names}
    assert names == {name for own in OWN.values() for name in own}
