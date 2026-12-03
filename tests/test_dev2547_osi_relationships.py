"""Spec: importers/osi-export "Relationships" and importers/osi-import "Relationship cardinality imports"."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.osi.models import OSIRelationship
from slayer.storage.base import StorageBackend
from tests._dev2243_fixtures import (
    DS, dataset, document_text, field, importer_module, make_storage, relationship, upstream_validate,
)
from tests._osi_export_fixtures import BASIC_METRICS, DATASOURCE, EXPORT_DDL, col, customers, orders, to_customers, \
    visits
from tests._osi_export_helpers import Env, export_datasets, export_text, make_env, mentions, relationships

CARDINALITY = "cardinality"
INVOICES_DDL = ["CREATE TABLE invoices (order_id INTEGER PRIMARY KEY, total DOUBLE)",
                "INSERT INTO invoices VALUES (1, 10.0), (2, 5.0)"]


@pytest.fixture
async def env(tmp_path: Path) -> Env:
    return await make_env(tmp_path, statements=[*EXPORT_DDL, *INVOICES_DDL])


def _shape(rel: dict[str, Any]) -> tuple[str, str, list[str], list[str]]:
    return rel["from"], rel["to"], rel["from_columns"], rel["to_columns"]


def _to_orders(cardinality: RelationshipCardinality | None, **extra: Any) -> DatasetRelationship:
    return DatasetRelationship(to="orders", from_columns=["id"], to_columns=["customer_id"], cardinality=cardinality,
                               **extra)


def _invoices() -> SlayerDataset:
    return SlayerDataset(name="invoices", sql_table="invoices", data_source=DATASOURCE,
                         fields=[col("order_id", DataType.INTEGER, primary_key=True), col("total")])


def _to_invoices(cardinality: RelationshipCardinality | None) -> DatasetRelationship:
    return DatasetRelationship(to="invoices", from_columns=["id"], to_columns=["order_id"], cardinality=cardinality)


_FK = ("orders", "customers", ["customer_id"], ["id"])
_REVERSE = ("customers", "orders", ["id"], ["customer_id"])
_INVOICE = ("orders", "invoices", ["id"], ["order_id"])


# --------------------------------------------------------------------------- #
# Export: Relationships
# --------------------------------------------------------------------------- #
async def test_many_to_one_join_exports_without_a_cardinality_key(env: Env) -> None:
    """Many-to-one join."""
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS))
    [rel] = relationships(result.document)
    assert _shape(rel) == _FK
    assert CARDINALITY not in rel


async def test_one_to_many_join_keeps_its_declared_direction(env: Env) -> None:
    """One-to-many join."""
    result = await export_datasets(env, customers(relationships=[_to_orders(RelationshipCardinality.ONE_TO_MANY)]),
                                   orders(metrics=BASIC_METRICS, relationships=[]))
    [rel] = relationships(result.document)
    assert _shape(rel) == _REVERSE
    assert rel[CARDINALITY] == "OneToMany"


@pytest.mark.parametrize("extensions", [True, False])
async def test_one_to_one_join_exports_its_cardinality_unreported(env: Env, extensions: bool) -> None:
    """One-to-one join."""
    model = orders(metrics=BASIC_METRICS, relationships=[_to_invoices(RelationshipCardinality.ONE_TO_ONE)])
    result = await export_datasets(env, _invoices(), model, extensions=extensions)
    [rel] = relationships(result.document)
    assert (rel["from"], rel["to"]) == ("orders", "invoices")
    assert rel[CARDINALITY] == "OneToOne"
    assert [e.message for e in result.entries if "invoices" in e.message] == []


async def test_one_to_many_join_is_not_reported_lossy_for_its_cardinality(env: Env) -> None:
    result = await export_datasets(env, customers(relationships=[_to_orders(RelationshipCardinality.ONE_TO_MANY)]),
                                   orders(metrics=BASIC_METRICS, relationships=[]), extensions=False)
    assert [e.message for e in result.entries] == []


async def test_a_named_mirror_exports_as_a_second_relationship(env: Env) -> None:
    """A named mirror exports as a second relationship."""
    mirror = _to_orders(RelationshipCardinality.ONE_TO_MANY, name="placed_orders")
    result = await export_datasets(env, customers(relationships=[mirror]), orders(metrics=BASIC_METRICS))
    exported = relationships(result.document)
    assert sorted(_shape(r) for r in exported) == sorted([_FK, _REVERSE])
    [placed] = [r for r in exported if r["name"] == "placed_orders"]
    assert _shape(placed) == _REVERSE
    assert placed[CARDINALITY] == "OneToMany"


async def test_undetermined_cardinality_proven_by_the_target_key(env: Env) -> None:
    """Undetermined cardinality proven by keys."""
    model = orders(metrics=BASIC_METRICS, relationships=[to_customers(cardinality=None)])
    result = await export_datasets(env, customers(), model)
    [rel] = relationships(result.document)
    assert _shape(rel) == _FK
    assert CARDINALITY not in rel


async def test_undetermined_cardinality_proven_by_the_source_key_is_one_to_many(env: Env) -> None:
    result = await export_datasets(env, customers(relationships=[_to_orders(None)]),
                                   orders(metrics=BASIC_METRICS, relationships=[]))
    [rel] = relationships(result.document)
    assert _shape(rel) == _REVERSE
    assert rel[CARDINALITY] == "OneToMany"


async def test_undetermined_cardinality_proven_by_both_keys_is_one_to_one(env: Env) -> None:
    model = orders(metrics=BASIC_METRICS, relationships=[_to_invoices(None)])
    result = await export_datasets(env, _invoices(), model)
    [rel] = relationships(result.document)
    assert _shape(rel) == _INVOICE
    assert rel[CARDINALITY] == "OneToOne"


async def test_undetermined_cardinality_not_provable_is_not_exported(env: Env) -> None:
    """Undetermined cardinality not provable."""
    unkeyed = DatasetRelationship(to="orders", from_columns=["status"], to_columns=["status"])
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS), visits(relationships=[unkeyed]))
    assert [_shape(r) for r in relationships(result.document)] == [_FK]
    [entry] = mentions(result, "visits", severity="dropped")
    assert entry.suggestion is not None
    assert CARDINALITY in entry.suggestion


async def test_many_to_many_join_is_reported_and_not_exported(env: Env) -> None:
    m2m = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                              cardinality=RelationshipCardinality.MANY_TO_MANY)
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS, relationships=[]),
                                   visits(relationships=[m2m]))
    assert relationships(result.document) == []
    assert mentions(result, "visits", severity="dropped")


async def test_an_export_with_cardinalities_passes_the_upstream_validator(env: Env, tmp_path: Path) -> None:
    """Runs the vendored ``validate.py``, which accepts ``cardinality`` only once the corpus is re-vendored."""
    result = await export_datasets(
        env, customers(relationships=[_to_orders(RelationshipCardinality.ONE_TO_MANY)]), _invoices(),
        orders(metrics=BASIC_METRICS, relationships=[_to_invoices(RelationshipCardinality.ONE_TO_ONE)]))
    assert {(r["from"], r["to"]): r.get(CARDINALITY) for r in relationships(result.document)} == {
        ("customers", "orders"): "OneToMany", ("orders", "invoices"): "OneToOne"}
    path = tmp_path / "exported.osi.yaml"
    path.write_text(export_text(result), encoding="utf-8")
    done = upstream_validate([path], tmp=tmp_path)
    assert done.returncode == 0, done.stdout + done.stderr


# --------------------------------------------------------------------------- #
# Import: Relationship cardinality imports
# --------------------------------------------------------------------------- #
def _visits_document(**relationship_extra: Any) -> str:
    """``customers`` and ``visits`` related by ``customers_to_visits``, declared from ``customers``."""
    declared = relationship("customers_to_visits", src="customers", to="visits", from_columns=["customer_id"],
                            to_columns=["customer_id"])
    return document_text(
        name="crm",
        datasets=[dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
                  dataset("visits", primary_key=["visit_id"], fields=[field("visit_id"), field("customer_id")])],
        relationships=[{**declared, **relationship_extra}])


async def _import(base: Path, text: str) -> tuple[StorageBackend, Any]:
    """Import ``text`` into a YAML storage whose datasource has no database."""
    storage = make_storage("yaml", base)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(base / "absent.duckdb")))
    path = base / "in" / "crm.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(text, encoding="utf-8")
    return storage, await importer_module().import_osi(storage=storage, path=path, data_source=DS, engine=None)


async def _customers_relationship(storage: StorageBackend) -> DatasetRelationship:
    model = await storage.get_dataset("customers", data_source=DS)
    assert model is not None
    [found] = model.relationships
    return found


async def test_a_one_to_many_relationship_imports(tmp_path: Path) -> None:
    """A one-to-many relationship imports."""
    text = _visits_document(cardinality="OneToMany")
    storage, result = await _import(tmp_path, text)
    assert result.refused == []
    assert result.stored == ["crm"]
    stored = await storage.get_semantic_model_text("crm", DS)
    assert stored is not None
    assert yaml.safe_load(stored)["relationships"] == yaml.safe_load(text)["relationships"]
    found = await _customers_relationship(storage)
    assert found.to == "visits"
    assert found.cardinality is RelationshipCardinality.ONE_TO_MANY


async def test_an_unknown_cardinality_is_refused(tmp_path: Path) -> None:
    """An unknown cardinality is refused."""
    storage, result = await _import(tmp_path, _visits_document(cardinality="ManyToMany"))
    [refusal] = result.refused
    reasons = "\n".join(refusal.reasons)
    assert "customers_to_visits" in reasons
    assert "ManyToMany" in reasons
    assert result.stored == []
    assert await storage.list_semantic_models(DS) == []


async def test_a_relationship_without_the_key_imports_as_many_to_one(tmp_path: Path) -> None:
    storage, result = await _import(tmp_path, _visits_document())
    assert result.refused == []
    found = await _customers_relationship(storage)
    assert found.to == "visits"
    assert found.cardinality is RelationshipCardinality.MANY_TO_ONE


# --------------------------------------------------------------------------- #
# The legacy relationship model
# --------------------------------------------------------------------------- #
_LEGACY = {"name": "customers_to_visits", "from": "customers", "to": "visits", "from_columns": ["customer_id"],
           "to_columns": ["customer_id"]}


@pytest.mark.parametrize("value", ["ManyToOne", "OneToMany", "OneToOne"])
def test_the_legacy_relationship_reads_the_cardinality(value: str) -> None:
    assert OSIRelationship.model_validate({**_LEGACY, CARDINALITY: value}).cardinality == value


def test_the_legacy_relationship_without_the_key_has_no_cardinality() -> None:
    assert OSIRelationship.model_validate(_LEGACY).cardinality is None
