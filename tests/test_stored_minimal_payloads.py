"""A ``SLAYER`` payload is written minimally, fingerprinted over its minimal form, and a fuller one reads as minimal.

Spec: models/stored-format › Each Ossie construct is stored as Ossie defines it.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.storage.base import StorageBackend
from tests._stored_entry_fixtures import field_entry, relationship_entry, write_text
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_file, model_documents, recorded, reopen, slayer_entry, store_with_datasource,
    stored_dataset, texts, upgrade_warning_names,
)

#: The field payload keys the stored format freezes.
FROZEN_FIELD_KEYS = {"expression", "filter", "datatype", "format", "granularity", "time_zone", "allowed_aggregations",
                     "meta", "element_type", "db_type", "sampled", "sampled_values", "distinct_count"}
#: What a 2.x dataset payload holds when nothing is set.
DATASET_DEFAULTS = {"hidden": False, "access_tags": [], "aggregations": [], "fields": [], "metrics": [],
                    "relationships": [], "enforced_keys": []}


def _is_default(value: Any) -> bool:
    return value is None or value is False or value in ([], {})


def defaults(node: Any, *, path: str = "") -> Iterator[str]:
    """The path of every default value (``false``, an empty list or mapping, ``null``) at any depth of ``node``."""
    if isinstance(node, dict):
        for key, value in node.items():
            here = f"{path}.{key}"
            if _is_default(value):
                yield here
            yield from defaults(value, path=here)
    elif isinstance(node, list):
        for n, value in enumerate(node):
            yield from defaults(value, path=f"{path}[{n}]")


def keys(node: Any) -> Iterator[str]:
    if isinstance(node, dict):
        for key, value in node.items():
            yield key
            yield from keys(value)
    elif isinstance(node, list):
        for value in node:
            yield from keys(value)


def entries(node: Any) -> Iterator[dict[str, Any]]:
    """Every ``SLAYER`` payload at any depth of a stored document."""
    if isinstance(node, dict):
        for entry in node.get("nonportable_extensions") or []:
            if isinstance(entry, dict) and entry.get("vendor_name") == "SLAYER":
                yield entry["data"]
        for value in node.values():
            yield from entries(value)
    elif isinstance(node, list):
        for value in node:
            yield from entries(value)


def orders(**extra: Any) -> SlayerDataset:
    return SlayerDataset(name="orders", data_source=DS, source="orders", fields=[
        DatasetField(name="order_id"), DatasetField(name="customer_id"),
        DatasetField(name="status"), DatasetField(name="amount", datatype=DataType.INTEGER),
        DatasetField(name="created_at", datatype=DataType.DATETIME, time_zone="Europe/Berlin")], primary_key=['order_id'], **extra)


def customers(**extra: Any) -> SlayerDataset:
    return SlayerDataset(name="customers", data_source=DS, source="customers", fields=[
        DatasetField(name="customer_id"), DatasetField(name="region")], primary_key=['customer_id'], **extra)


def stored_field(kind: str, base: Path, dataset: str, field: str) -> dict[str, Any]:
    [hit] = [f for f in stored_dataset(kind, base, dataset)["fields"] if f["name"] == field]
    return hit


async def loaded(storage: StorageBackend, name: str) -> SlayerDataset:
    dataset = await storage.get_dataset(name, data_source=DS)
    assert dataset is not None
    return dataset


# --------------------------------------------------------------------------- #
# Written minimally
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_payload_holds_no_defaults(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A payload holds no defaults."""
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(orders(filters=["status <> 'test'"]), _validate=False)
    stored = stored_dataset(kind, tmp_path, "orders")
    payload = slayer_entry(stored)
    assert payload is not None
    assert payload["source"]["filters"] == ["status <> 'test'"]
    assert (slayer_entry(stored_field(kind, tmp_path, "orders", "created_at")) or {})["field"] == {
        "time_zone": "Europe/Berlin"}
    for data in entries(stored):
        assert list(defaults(data)) == [], data
        assert "query_variables" not in set(keys(data)), data


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_relationship_with_default_settings_has_no_slayer_entry(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A relationship with default settings has no SLAYER entry."""
    storage = await store_with_datasource(kind, tmp_path)
    link = DatasetRelationship(name="customers_orders", to="orders", from_columns=["customer_id"],
                               to_columns=["customer_id"], cardinality=RelationshipCardinality.ONE_TO_MANY)
    await storage.save_dataset(orders(), _validate=False)
    await storage.save_dataset(customers(relationships=[link]), _validate=False)
    [stored] = [r for doc in model_documents(kind, tmp_path).values() for r in doc.get("relationships") or []]
    assert stored["cardinality"] == "OneToMany"
    assert slayer_entry(stored) is None
    [back] = (await loaded(reopen(kind, tmp_path), "customers")).relationships
    assert (back.name, back.to, back.join_type, back.trusted, back.cardinality) == (
        "customers_orders", "orders", JoinType.LEFT, False, RelationshipCardinality.ONE_TO_MANY)


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unnamed_relationship_keeps_its_entry_and_loads_unnamed(tmp_path: Path, kind: str) -> None:
    """Core names every relationship; only the entry says it had no name, which its query columns depend on."""
    storage = await store_with_datasource(kind, tmp_path)
    link = DatasetRelationship(to="orders", from_columns=["customer_id"], to_columns=["customer_id"],
                               cardinality=RelationshipCardinality.ONE_TO_MANY)
    await storage.save_dataset(orders(), _validate=False)
    await storage.save_dataset(customers(relationships=[link]), _validate=False)
    [stored] = [r for doc in model_documents(kind, tmp_path).values() for r in doc.get("relationships") or []]
    assert slayer_entry(stored) is not None
    [back] = (await loaded(reopen(kind, tmp_path), "customers")).relationships
    assert (back.name, back.to) == (None, "orders")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_plain_dataset_metric_has_no_slayer_entry(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A plain dataset metric has no SLAYER entry."""
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(orders(metrics=[DatasetMetric(name="total", expression="SUM(amount)")]),
                               _validate=False)
    [total] = stored_dataset(kind, tmp_path, "orders")["metrics"]
    assert total["expression"] == {"sql": "SUM(amount)"}
    assert slayer_entry(total) is None
    assert [(m.name, m.expression) for m in (await loaded(reopen(kind, tmp_path), "orders")).metrics] == [
        ("total", "SUM(amount)")]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_field_payload_writes_only_frozen_keys(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    dataset = orders()
    fields = [f.model_copy(update={"format": NumberFormat(type=NumberFormatType.CURRENCY), "meta": {"owner": "fin"},
                                   "allowed_aggregations": ["sum"], "db_type": "INTEGER", "distinct_count": 4})
              if f.name == "amount" else f for f in dataset.fields]
    await storage.save_dataset(dataset.model_copy(update={"fields": fields}), _validate=False)
    content = (slayer_entry(stored_field(kind, tmp_path, "orders", "amount")) or {})["field"]
    assert set(content) == {"format", "meta", "allowed_aggregations", "db_type", "distinct_count"}
    assert set(content) <= FROZEN_FIELD_KEYS
    time_zoned = (slayer_entry(stored_field(kind, tmp_path, "orders", "created_at")) or {})["field"]
    assert set(time_zoned) == {"time_zone"}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_field_allowing_no_aggregation_keeps_it(tmp_path: Path, kind: str) -> None:
    """An empty ``allowed_aggregations`` (none allowed) is not the unset default (all allowed)."""
    storage = await store_with_datasource(kind, tmp_path)
    dataset = orders()
    fields = [f.model_copy(update={"allowed_aggregations": []}) if f.name == "amount" else f for f in dataset.fields]
    await storage.save_dataset(dataset.model_copy(update={"fields": fields}), _validate=False)
    amount = (await loaded(reopen(kind, tmp_path), "orders")).get_field("amount")
    assert amount is not None
    assert amount.allowed_aggregations == []


# --------------------------------------------------------------------------- #
# A fuller payload, as 2.x and earlier builds wrote it
# --------------------------------------------------------------------------- #
def _core_field(name: str, datatype: str = "String") -> dict[str, Any]:
    return {"name": name, "expression": {"sql": name}, "datatype": datatype}


def fuller_document() -> str:
    amount = _core_field("amount", "Integer")
    amount["nonportable_extensions"] = [field_entry({
        "version": 4, "entity": "amount", "kind": "field",
        "field": {"hidden": False, "format": {"type": "currency"}}},
        core_expression=amount["expression"])]
    relationship = {"name": "customers_orders", "from": "customers", "to": "orders", "from_columns": ["customer_id"],
                    "to_columns": ["customer_id"], "cardinality": "OneToMany"}
    relationship["nonportable_extensions"] = [relationship_entry({
        "version": 4, "entity": "customers_orders", "kind": "relationship", "declarations": [{
            "dataset": "customers", "relationship": {"to": "orders", "from_columns": ["customer_id"],
                                                     "to_columns": ["customer_id"], "join_type": "left",
                                                     "trusted": False}}]}, relationship=relationship)]
    document = {"version": "0.3.0.dev0", "name": "fuller", "datasets": [
        {"name": "customers", "source": "customers", "primary_key": ["customer_id"],
         "fields": [_core_field("customer_id"), _core_field("region")]},
        {"name": "orders", "source": "orders", "primary_key": ["order_id"],
         "fields": [_core_field("order_id"), _core_field("customer_id"), amount]}],
        "relationships": [relationship]}
    return yaml.safe_dump(document, sort_keys=False)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_fuller_payload_reads_as_its_minimal_form(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A fuller payload reads as its minimal form."""
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_semantic_model_text(data_source=DS, name="fuller", text=fuller_document())
    with recorded() as record:
        reloaded = reopen(kind, tmp_path)
        orders_ds, customers_ds = await loaded(reloaded, "orders"), await loaded(reloaded, "customers")
    assert upgrade_warning_names(record) == []
    assert orders_ds.extension_notes == []
    assert customers_ds.extension_notes == []
    amount = orders_ds.get_field("amount")
    assert amount is not None
    assert amount.format == NumberFormat(type=NumberFormatType.CURRENCY)
    assert (amount.hidden, amount.allowed_aggregations) == (False, None)
    [link] = customers_ds.relationships
    assert (link.to, link.join_type, link.trusted, link.cardinality) == (
        "orders", JoinType.LEFT, False, RelationshipCardinality.ONE_TO_MANY)


def _minimal(node: Any) -> Any:
    if isinstance(node, dict):
        return {k: _minimal(v) for k, v in node.items() if not _is_default(v)}
    if isinstance(node, list):
        return [_minimal(v) for v in node]
    return node


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("shape", ["minimal", "fuller"])
async def test_a_fuller_and_a_minimal_payload_share_one_fingerprint(tmp_path: Path, kind: str, shape: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(orders(filters=["status <> 'test'"]), _validate=False)
    before = await loaded(reopen(kind, tmp_path), "orders")
    file = dataset_file(kind, tmp_path, "orders")
    document = yaml.safe_load(texts(kind, tmp_path)[file])
    [entry] = [e for e in document["dataset"]["nonportable_extensions"] if e["vendor_name"] == "SLAYER"]
    data = _minimal(copy.deepcopy(entry["data"]))
    if shape == "fuller":
        data = {**data, **DATASET_DEFAULTS, "source": {**data["source"], "query_variables": {}}}
    entry["data"] = {**data, "fingerprint": entry["data"]["fingerprint"]}
    write_text(kind, tmp_path, file=file, text=yaml.safe_dump(document, sort_keys=False))
    after = await loaded(reopen(kind, tmp_path), "orders")
    assert after.extension_notes == []
    assert after.filters == ["status <> 'test'"]
    assert after == before
