"""Spec: models/semantic-model-documents — a document relationship's core ``cardinality`` key, its declared direction,
and the relationships Ossie cannot express (many-to-many, unset), held in the declaring dataset's ``SLAYER`` entry."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import JoinType, RelationshipCardinality
from slayer.core.models import DatasetRelationship, DatasourceConfig
from slayer.osi.exporter import export_osi
from slayer.storage.base import StorageBackend
from tests._dataset_access_fixtures import mcp_text
from tests._dev1737_fixtures import TableSpec
from tests._dev2243_fixtures import (
    DS, SALES, STORAGES, dataset, document_engine, document_text, field, make_storage, place_document, relationship,
    store_document, upstream_validate,
)
from tests._dev2277_fixtures import CUSTOMERS, by
from tests._stored_format_fixtures import folder, model_file
from tests.test_dev2243_document_edits import doc_of, entry, must_get, slayer_text, text_of

_M2O = RelationshipCardinality.MANY_TO_ONE
_O2M = RelationshipCardinality.ONE_TO_MANY
_O2O = RelationshipCardinality.ONE_TO_ONE
_M2M = RelationshipCardinality.MANY_TO_MANY

#: Document ``sales``: ``orders`` → ``customers`` (many-to-one), plus unrelated ``invoices`` and ``tags``.
SHOP = document_text(
    datasets=[
        dataset("orders", primary_key=["order_id"],
                fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float")]),
        dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
        dataset("invoices", primary_key=["order_id"], fields=[field("order_id")]),
        dataset("tags", primary_key=["tag_id"], fields=[field("tag_id"), field("order_id")]),
    ],
    relationships=[relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                to_columns=["customer_id"])],
)
#: ``SALES`` whose relationship spells the default cardinality.
SALES_EXPLICIT = SALES.replace("    to_columns: [customer_id]\n", "    to_columns: [customer_id]\n"
                               "    cardinality: ManyToOne\n")
TO_CUSTOMERS = relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                            to_columns=["customer_id"])

VISITS = TableSpec(name="visits", columns=[("visit_id", "TEXT"), ("customer_id", "TEXT")],
                   rows=[("V1", "C1"), ("V2", "C1"), ("V3", "C3")])
CUSTOMERS_TO_VISITS = relationship("customers_to_visits", src="customers", to="visits", from_columns=["customer_id"],
                                   to_columns=["customer_id"])


def visits_doc(cardinality: str) -> str:
    """Document ``sales``: ``customers`` → ``visits`` declaring ``cardinality`` in core."""
    return document_text(
        datasets=[dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
                  dataset("visits", primary_key=["visit_id"], fields=[field("visit_id"), field("customer_id")])],
        relationships=[{**CUSTOMERS_TO_VISITS, "cardinality": cardinality}],
    )


def edit(name: str, *, to: str, columns: list[str], cardinality: str | None, **extra: Any) -> dict[str, Any]:
    """An ``edit_dataset`` relationship argument."""
    return {"name": name, "to": to, "from_columns": columns, "to_columns": columns, "cardinality": cardinality, **extra}


async def edit_relationship(storage: StorageBackend, dataset_name: str, rel: dict[str, Any]) -> None:
    await mcp_text(storage, "edit_dataset", dataset_name=dataset_name, data_source=DS, relationships=[rel])


def top_level(doc: dict[str, Any], *, between: set[str]) -> list[dict[str, Any]]:
    """The document's top-level relationships joining the two datasets ``between``."""
    return [r for r in doc.get("relationships") or [] if {r["from"], r["to"]} == between]


async def with_datasource(storage: StorageBackend, base: Path) -> None:
    """Store the ``DS`` datasource config, so ``inspect`` resolves a datasource-qualified reference."""
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(base / "absent.duckdb")))


async def read(storage: StorageBackend, dataset_name: str, name: str) -> DatasetRelationship:
    [found] = [r for r in (await must_get(storage, dataset_name)).relationships if r.name == name]
    return found


# --------------------------------------------------------------------------- #
# A relationship is written in its declared direction
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_one_to_one_relationship_needs_no_slayer_entry(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A one-to-one relationship needs no SLAYER entry."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SHOP)
    await edit_relationship(storage, "orders", edit("orders_to_invoices", to="invoices", columns=["order_id"],
                                                    cardinality="one_to_one"))
    assert top_level(await doc_of(storage), between={"orders", "invoices"}) == [
        {**relationship("orders_to_invoices", src="orders", to="invoices", from_columns=["order_id"],
                        to_columns=["order_id"]), "cardinality": "OneToOne"}]
    for reader in (storage, make_storage(kind, tmp_path)):
        assert (await read(reader, "orders", "orders_to_invoices")).cardinality is _O2O


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_explicit_default_survives_an_unrelated_edit(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An explicit default survives an unrelated edit."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES_EXPLICIT)
    await mcp_text(storage, "edit_dataset", dataset_name="orders", data_source=DS,
                   fields=[{"name": "amount", "description": "Order amount."}])
    saved = await text_of(storage)
    assert "Order amount." in saved
    assert "cardinality: ManyToOne" in saved


@pytest.mark.parametrize("kind", STORAGES)
async def test_changing_the_cardinality_rewrites_the_key(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Changing the cardinality rewrites the key."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES_EXPLICIT)
    await edit_relationship(storage, "orders", edit("orders_to_customers", to="customers", columns=["customer_id"],
                                                    cardinality="one_to_many"))
    [first] = (await doc_of(storage))["relationships"]
    assert first["cardinality"] == "OneToMany"
    await edit_relationship(storage, "orders", edit("orders_to_customers", to="customers", columns=["customer_id"],
                                                    cardinality="many_to_one"))
    [second] = (await doc_of(storage))["relationships"]
    assert "cardinality" not in second


# --------------------------------------------------------------------------- #
# Relationships Ossie cannot express live in the dataset's SLAYER entry
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_many_to_many_relationship_stays_out_of_the_core_list(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A many-to-many relationship stays out of the core list."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SHOP)
    await edit_relationship(storage, "orders", edit("orders_to_tags", to="tags", columns=["order_id"],
                                                    cardinality="many_to_many"))
    doc = await doc_of(storage)
    assert top_level(doc, between={"orders", "tags"}) == []
    assert "orders_to_tags" in slayer_text(entry(doc, "orders"))
    for reader in (storage, make_storage(kind, tmp_path)):
        rel = await read(reader, "orders", "orders_to_tags")
        assert (rel.to, rel.cardinality) == ("tags", _M2M)
    path = tmp_path / "upstream" / "sales.yaml"
    path.parent.mkdir()
    path.write_text(await text_of(storage), encoding="utf-8")
    run = upstream_validate([path], tmp=tmp_path)
    assert "Validation PASSED" in run.stdout, run.stdout + run.stderr


# --------------------------------------------------------------------------- #
# Relationships decompose into named relationships of their declared cardinality
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("declared", "native"), [("ManyToOne", _M2O), ("OneToMany", _O2M), ("OneToOne", _O2O)])
async def test_a_declared_cardinality_loads_as_its_native_cardinality(
    tmp_path: Path, kind: str, declared: str, native: RelationshipCardinality,
) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, visits_doc(declared))
    [rel] = (await must_get(storage, "customers")).relationships
    assert (rel.name, rel.to, rel.cardinality, rel.join_type, rel.trusted) == (
        "customers_to_visits", "visits", native, JoinType.LEFT, False)
    assert (await must_get(storage, "visits")).relationships == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_one_to_many_relationship_loads_on_its_from_dataset(kind: str) -> None:
    """Spec scenario: A one-to-many relationship loads on its from dataset."""
    async with document_engine(kind=kind, documents=(visits_doc("OneToMany"),), tables=[CUSTOMERS, VISITS]) as engine:
        [rel] = (await must_get(engine.storage, "customers")).relationships
        assert (rel.name, rel.to, rel.cardinality) == ("customers_to_visits", "visits", _O2M)
        assert (await must_get(engine.storage, "visits")).relationships == []
        resp = await engine.execute({"dimensions": ["customers.region"],
                                     "metrics": [{"metric": "count(visits.visit_id)", "alias": "v"}]})
    assert by(resp, "customers.region", "v") == {"EAST": 2, "WEST": 1}


async def test_an_unknown_cardinality_refuses_the_document(tmp_path: Path) -> None:
    """Spec scenario: An unknown cardinality refuses the document."""
    place_document(tmp_path, visits_doc("ManyToMany"), name="sales")
    loaded, errs = await make_storage("yaml", tmp_path).load_datasets(data_source=DS)
    assert not {d.name for d in loaded} & {"customers", "visits"}
    [cause] = [e.cause_text for e in errs if (e.kind, e.name) == ("semantic_model", "sales")]
    assert "customers_to_visits" in cause
    assert "ManyToMany" in cause


# --------------------------------------------------------------------------- #
# SLAYER entries are read on every load
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_relationship_keeps_its_declared_cardinality(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A relationship keeps its declared cardinality."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES)
    await edit_relationship(storage, "customers", edit("customer_orders", to="orders", columns=["customer_id"],
                                                       cardinality="one_to_many"))
    for reader in (storage, make_storage(kind, tmp_path)):
        assert (await read(reader, "customers", "customer_orders")).cardinality is _O2M
    [held] = [r for r in (await doc_of(storage))["relationships"] if r["name"] == "customer_orders"]
    assert (held["from"], held["to"], held.get("cardinality")) == ("customers", "orders", "OneToMany")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_relationship_entry_declares_no_cardinality(tmp_path: Path, kind: str) -> None:
    """A trusted one-to-one keeps its trust in the entry and its cardinality in core alone."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES)
    await edit_relationship(storage, "orders", edit("orders_to_customers", to="customers", columns=["customer_id"],
                                                    cardinality="one_to_one", trusted=True))
    [held] = (await doc_of(storage))["relationships"]
    assert held.get("cardinality") == "OneToOne"
    assert "trusted" in slayer_text(held)
    assert "cardinality" not in slayer_text(held)
    rel = await read(storage, "orders", "orders_to_customers")
    assert (rel.cardinality, rel.trusted) == (_O2O, True)


async def test_a_hand_edited_cardinality_makes_the_entry_stale(tmp_path: Path) -> None:
    """Spec scenario: A hand-edited cardinality makes the entry stale."""
    storage = make_storage("yaml", tmp_path)
    await with_datasource(storage, tmp_path)
    await store_document(storage, SALES)
    await edit_relationship(storage, "orders", edit("orders_to_customers", to="customers", columns=["customer_id"],
                                                    cardinality="many_to_one", trusted=True))
    assert (await read(storage, "orders", "orders_to_customers")).trusted is True
    doc = await doc_of(storage)
    [held] = doc["relationships"]
    assert "trusted" in slayer_text(held)
    held["cardinality"] = "OneToOne"
    (folder(tmp_path) / model_file("yaml", tmp_path, "sales")).write_text(yaml.safe_dump(doc, sort_keys=False),
                                                                         encoding="utf-8")
    reader = make_storage("yaml", tmp_path)
    loaded, errs = await reader.load_datasets(data_source=DS)
    assert errs == []
    [rel] = next(d for d in loaded if d.name == "orders").relationships
    assert (rel.name, rel.to, rel.cardinality, rel.trusted, rel.join_type) == (
        "orders_to_customers", "customers", _O2O, False, JoinType.LEFT)
    inspected = await mcp_text(reader, "inspect", reference=f"{DS}.orders", entity_type="dataset", compact=False)
    assert "orders_to_customers" in inspected
    assert re.search(r"edited|stale|fingerprint", inspected, re.IGNORECASE), inspected


# --------------------------------------------------------------------------- #
# Dataset tools edit a document's datasets through the document
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("cardinality", "core_key"), [("one_to_many", "OneToMany"), ("one_to_one", "OneToOne")])
async def test_an_expressible_relationship_edit_lands_at_the_top_level(
    tmp_path: Path, kind: str, cardinality: str, core_key: str,
) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES)
    await edit_relationship(storage, "orders", edit("orders_to_customers", to="customers", columns=["customer_id"],
                                                    cardinality=cardinality))
    doc = await doc_of(storage)
    assert doc["relationships"] == [{**TO_CUSTOMERS, "cardinality": core_key}]
    assert "orders_to_customers" not in slayer_text(entry(doc, "orders"))
    assert (await read(storage, "orders", "orders_to_customers")).cardinality == cardinality


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("cardinality", ["many_to_many", None], ids=["many-to-many", "unset"])
async def test_an_inexpressible_relationship_edit_lands_in_the_datasets_slayer_entry(
    tmp_path: Path, kind: str, cardinality: str | None,
) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES)
    await edit_relationship(storage, "orders", edit("orders_to_customers", to="customers", columns=["customer_id"],
                                                    cardinality=cardinality))
    doc = await doc_of(storage)
    assert top_level(doc, between={"orders", "customers"}) == []
    assert "orders_to_customers" in slayer_text(entry(doc, "orders"))
    for reader in (storage, make_storage(kind, tmp_path)):
        assert (await read(reader, "orders", "orders_to_customers")).cardinality == cardinality


# --------------------------------------------------------------------------- #
# Deleting document entities runs the dataset cascades
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_deleting_the_target_of_a_many_to_many_relationship(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Deleting the target of a many-to-many relationship."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SHOP)
    await edit_relationship(storage, "orders", edit("orders_to_tags", to="tags", columns=["order_id"],
                                                    cardinality="many_to_many"))
    assert "orders_to_tags" in slayer_text(entry(await doc_of(storage), "orders"))
    assert await storage.delete_dataset("tags", data_source=DS) is True
    doc = await doc_of(storage)
    assert "orders_to_tags" not in slayer_text(entry(doc, "orders"))
    for reader in (storage, make_storage(kind, tmp_path)):
        loaded, errs = await reader.load_datasets(data_source=DS)
        assert errs == []
        orders = next(d for d in loaded if d.name == "orders")
        assert [r.name for r in orders.relationships] == ["orders_to_customers"]
        assert orders.extension_notes == []


# --------------------------------------------------------------------------- #
# Trust, enforced keys and an unset cardinality round-trip
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unset_cardinality_round_trips(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An unset cardinality round-trips."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES)
    orders = await must_get(storage, "orders")
    [rel] = orders.relationships
    await storage.save_dataset(orders.model_copy(update={"relationships": [rel.model_copy(
        update={"cardinality": None})]}), _validate=False)
    for reader in (storage, make_storage(kind, tmp_path)):
        assert [(r.name, r.cardinality) for r in (await must_get(reader, "orders")).relationships] == [
            ("orders_to_customers", None)]
    assert top_level(await doc_of(storage), between={"orders", "customers"}) == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unset_cardinality_exports_as_the_one_its_keys_prove(kind: str) -> None:
    """Spec scenario: An unset cardinality exports as the one its keys prove."""
    async with document_engine(kind=kind) as engine:
        orders = await must_get(engine.storage, "orders")
        [rel] = orders.relationships
        await engine.storage.save_dataset(orders.model_copy(update={"relationships": [rel.model_copy(
            update={"cardinality": None})]}), _validate=False)
        exported = await export_osi(engine=engine, datasource=DS)
    [held] = top_level(yaml.safe_load(exported.text), between={"orders", "customers"})
    assert "cardinality" not in held
    async with document_engine(kind=kind, documents=(exported.text,)) as engine:
        assert [(r.name, r.cardinality) for r in (await must_get(engine.storage, "orders")).relationships] == [
            ("orders_to_customers", _M2O)]


# --------------------------------------------------------------------------- #
# Direction readers: inspect reads a core cardinality
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("declared", "shown"), [("OneToMany", "one_to_many"), ("OneToOne", "one_to_one")])
async def test_inspect_shows_a_core_cardinality(tmp_path: Path, kind: str, declared: str, shown: str) -> None:
    storage = make_storage(kind, tmp_path)
    await with_datasource(storage, tmp_path)
    await store_document(storage, visits_doc(declared))
    inspected = await mcp_text(storage, "inspect", reference=f"{DS}.customers", entity_type="dataset", compact=False)
    [row] = [line for line in inspected.splitlines() if line.startswith("| customers_to_visits |")]
    assert [cell.strip() for cell in row.strip("|").split("|")] == [
        "customers_to_visits", "visits", "customer_id = customer_id", shown]
