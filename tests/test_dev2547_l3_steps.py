"""The strict binding steps a relationship in each direction its declared cardinality keeps to-one.

Spec: queries/ossie-l3-binding › The strict binding reads the model as an Ossie model;
models/semantic-model-documents › A many-to-many relationship gives no Ossie step.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from tests._dev2217_fixtures import DS, rows, sql_engine, strict, strict_error
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship

SQL = """
CREATE TABLE customers (customer_id VARCHAR PRIMARY KEY, region VARCHAR);
INSERT INTO customers VALUES ('C1', 'EAST'), ('C2', 'EAST'), ('C3', 'WEST'), ('C4', 'NORTH');
CREATE TABLE tags (tag_id VARCHAR PRIMARY KEY, label VARCHAR);
INSERT INTO tags VALUES ('T1', 'gift'), ('T2', 'bulk');
CREATE TABLE orders (order_id VARCHAR PRIMARY KEY, customer_id VARCHAR, tag_id VARCHAR, amount INTEGER);
INSERT INTO orders VALUES ('O1', 'C1', 'T1', 100), ('O2', 'C1', 'T2', 200), ('O3', 'C2', 'T1', 50),
                          ('O4', 'C3', 'T2', 300);
CREATE TABLE invoices (order_id VARCHAR PRIMARY KEY, customer_id VARCHAR, status VARCHAR);
INSERT INTO invoices VALUES ('O1', 'C1', 'paid'), ('O2', 'C1', 'open'), ('O3', 'C2', 'paid'), ('O4', 'C3', 'paid');
CREATE TABLE visits (visit_id VARCHAR PRIMARY KEY, customer_id VARCHAR);
INSERT INTO visits VALUES ('V1', 'C1'), ('V2', 'C1'), ('V3', 'C3'), ('V4', 'C4');
"""
REVENUE_BY_REGION = {"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}
BY_REGION = [("EAST", 350.0), ("WEST", 300.0)]
REVENUE_BY_STATUS = {"dimensions": ["invoices.status"], "metrics": ["orders.total_revenue"]}
BY_STATUS = [("open", 200.0), ("paid", 450.0)]
INVOICES_BY_CUSTOMER = {"dimensions": ["orders.customer_id"], "metrics": ["invoices.invoice_count"]}
BY_CUSTOMER = [("C1", 2.0), ("C2", 1.0), ("C3", 1.0)]
ORDER_KEYS: dict[str, Any] = {"from_columns": ["order_id"], "to_columns": ["order_id"]}
CUSTOMER_KEYS: dict[str, Any] = {"from_columns": ["customer_id"], "to_columns": ["customer_id"]}

# --------------------------------------------------------------------------- #
# Standalone datasets
# --------------------------------------------------------------------------- #


def _standalone(name: str, *relationships: DatasetRelationship) -> SlayerDataset:
    keys = {"customers": ["customer_id", "region"], "orders": ["order_id", "customer_id", "tag_id"],
            "invoices": ["order_id", "customer_id", "status"]}[name]
    metrics = {"orders": [DatasetMetric(name="total_revenue", expression="sum(amount)")],
               "invoices": [DatasetMetric(name="invoice_count", expression="count(*)")]}.get(name, [])
    fields = [DatasetField(name=key, datatype=DataType.STRING, primary_key=(i == 0)) for i, key in enumerate(keys)]
    if name == "orders":
        fields.append(DatasetField(name="amount", datatype=DataType.INTEGER))
    return SlayerDataset(name=name, sql_table=name, data_source=DS, fields=fields, metrics=metrics,
                         relationships=list(relationships))


def _rel(to: str, cardinality: Optional[RelationshipCardinality], *, key: str = "customer_id") -> DatasetRelationship:
    return DatasetRelationship(to=to, from_columns=[key], to_columns=[key], cardinality=cardinality)


# --------------------------------------------------------------------------- #
# Documents
# --------------------------------------------------------------------------- #
CUSTOMERS = dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")],
                    metrics=[metric("customer_count", "COUNT(*)")])
TAGS = dataset("tags", primary_key=["tag_id"], fields=[field("tag_id"), field("label")])
ORDERS = dataset("orders", primary_key=["order_id"],
                 fields=[field("order_id"), field("customer_id"), field("tag_id"), field("amount", datatype="Integer")],
                 metrics=[metric("total_revenue", "SUM(amount)")])
INVOICES = dataset("invoices", primary_key=["order_id"],
                   fields=[field("order_id"), field("customer_id"), field("status")],
                   metrics=[metric("invoice_count", "COUNT(*)")])
VISITS = dataset("visits", primary_key=["visit_id"], fields=[field("visit_id"), field("customer_id")],
                 metrics=[metric("visit_count", "COUNT(*)")])


def _declared(name: str, *, src: str, to: str, cardinality: Optional[str] = None, **keys: Any) -> dict[str, Any]:
    """A document relationship, with its ``cardinality`` key when given."""
    out = relationship(name, src=src, to=to, **keys)
    return out if cardinality is None else {**out, "cardinality": cardinality}


VISITS_DOCUMENT = document_text(name="sales", datasets=[CUSTOMERS, VISITS], relationships=[
    _declared("customers_to_visits", src="customers", to="visits", cardinality="OneToMany", **CUSTOMER_KEYS)])
ONE_TO_ONE_DOCUMENT = document_text(name="sales", datasets=[ORDERS, INVOICES], relationships=[
    _declared("orders_to_invoices", src="orders", to="invoices", cardinality="OneToOne", **ORDER_KEYS)])
AMBIGUOUS_DOCUMENT = document_text(name="sales", datasets=[CUSTOMERS, ORDERS, INVOICES], relationships=[
    _declared("orders_to_customers", src="orders", to="customers", **CUSTOMER_KEYS),
    _declared("invoices_to_orders", src="invoices", to="orders", cardinality="OneToOne", **ORDER_KEYS),
    _declared("invoices_to_customers", src="invoices", to="customers", **CUSTOMER_KEYS)])
TAGS_DOCUMENT = document_text(name="sales", datasets=[ORDERS, TAGS])


def _ambiguous_standalone() -> list[SlayerDataset]:
    m2o = RelationshipCardinality.MANY_TO_ONE
    return [_standalone("customers"), _standalone("orders", _rel("customers", m2o)),
            _standalone("invoices", _rel("orders", RelationshipCardinality.ONE_TO_ONE, key="order_id"),
                        _rel("customers", m2o))]


# --------------------------------------------------------------------------- #
# Declared cardinalities
# --------------------------------------------------------------------------- #


async def test_a_one_to_many_relationship_is_a_backward_step(tmp_path: Path) -> None:
    """A one-to-many relationship is a backward step."""
    datasets = [_standalone("customers", _rel("orders", RelationshipCardinality.ONE_TO_MANY)), _standalone("orders")]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        assert rows(await strict(engine, REVENUE_BY_REGION)) == BY_REGION


async def test_a_many_to_many_relationship_gives_no_path(tmp_path: Path) -> None:
    """A many-to-many relationship gives no path."""
    datasets = [_standalone("customers"), _standalone("orders", _rel("customers", RelationshipCardinality.MANY_TO_MANY))]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        await strict_error(engine, REVENUE_BY_REGION, "E_NO_PATH")


async def test_a_document_relationship_keeps_its_direction(tmp_path: Path) -> None:
    """A document relationship keeps its direction."""
    async with sql_engine(tmp_path, sql=SQL, documents=[VISITS_DOCUMENT]) as engine:
        answered = await strict(engine, {"dimensions": ["customers.region"], "metrics": ["visits.visit_count"]})
        assert rows(answered) == [("EAST", 2.0), ("NORTH", 1.0), ("WEST", 1.0)]
        await strict_error(engine, {"dimensions": ["visits.visit_id"], "metrics": ["customers.customer_count"]},
                           "E_NO_PATH")


async def test_a_document_one_to_one_relationship_steps_both_ways(tmp_path: Path) -> None:
    """A one-to-one relationship steps both ways."""
    async with sql_engine(tmp_path, sql=SQL, documents=[ONE_TO_ONE_DOCUMENT]) as engine:
        assert rows(await strict(engine, REVENUE_BY_STATUS)) == BY_STATUS
        assert rows(await strict(engine, INVOICES_BY_CUSTOMER)) == BY_CUSTOMER


async def test_a_standalone_one_to_one_relationship_steps_both_ways(tmp_path: Path) -> None:
    datasets = [_standalone("orders", _rel("invoices", RelationshipCardinality.ONE_TO_ONE, key="order_id")),
                _standalone("invoices")]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        assert rows(await strict(engine, REVENUE_BY_STATUS)) == BY_STATUS
        assert rows(await strict(engine, INVOICES_BY_CUSTOMER)) == BY_CUSTOMER


@pytest.mark.parametrize("stored", [{"documents": [AMBIGUOUS_DOCUMENT]}, {"datasets": _ambiguous_standalone()}],
                         ids=["document", "standalone"])
async def test_a_one_to_one_step_can_make_a_path_ambiguous(tmp_path: Path, stored: dict[str, Any]) -> None:
    """A one-to-one step can make a path ambiguous."""
    async with sql_engine(tmp_path, sql=SQL, **stored) as engine:
        await strict_error(engine, REVENUE_BY_REGION, "E_AMBIGUOUS_PATH")


async def test_a_document_many_to_many_relationship_gives_no_ossie_step(tmp_path: Path) -> None:
    """A many-to-many relationship gives no Ossie step."""
    async with sql_engine(tmp_path, sql=SQL, documents=[TAGS_DOCUMENT]) as engine:
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        added = _rel("tags", RelationshipCardinality.MANY_TO_MANY, key="tag_id")
        await engine.storage.save_dataset(orders.model_copy(update={"relationships": [added]}))
        await strict_error(engine, {"dimensions": ["tags.label"], "metrics": ["orders.total_revenue"]}, "E_NO_PATH")


# --------------------------------------------------------------------------- #
# Undetermined cardinality
# --------------------------------------------------------------------------- #


async def test_an_unset_relationship_steps_towards_its_keyed_target(tmp_path: Path) -> None:
    datasets = [_standalone("customers"), _standalone("orders", _rel("customers", None))]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        assert rows(await strict(engine, REVENUE_BY_REGION)) == BY_REGION


async def test_an_unset_relationship_steps_towards_its_keyed_declaring_side(tmp_path: Path) -> None:
    datasets = [_standalone("customers", _rel("orders", None)), _standalone("orders")]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        assert rows(await strict(engine, REVENUE_BY_REGION)) == BY_REGION


async def test_an_unset_relationship_steps_towards_each_keyed_side(tmp_path: Path) -> None:
    """Both sides' keys are primary keys, so the relationship steps both ways."""
    datasets = [_standalone("orders", _rel("invoices", None, key="order_id")), _standalone("invoices")]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        assert rows(await strict(engine, REVENUE_BY_STATUS)) == BY_STATUS
        assert rows(await strict(engine, INVOICES_BY_CUSTOMER)) == BY_CUSTOMER


async def test_an_unset_relationship_with_no_keyed_side_gives_no_step(tmp_path: Path) -> None:
    """``customer_id`` is a key of neither ``orders`` nor ``invoices``."""
    datasets = [_standalone("orders"), _standalone("invoices", _rel("orders", None))]
    async with sql_engine(tmp_path, sql=SQL, datasets=datasets) as engine:
        await strict_error(engine, REVENUE_BY_STATUS, "E_NO_PATH")
        await strict_error(engine, INVOICES_BY_CUSTOMER, "E_NO_PATH")
