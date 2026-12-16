"""This change's rules on DEV-2463's stored format: where each relationship is held, and the closed list of earlier
stored forms.

Specs: models/stored-format › The datasource model holds every dataset not in a named document, › Each Ossie construct
is stored as Ossie defines it; models/stored-upgrade › Stored documents in an earlier form SLayer wrote upgrade.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetField
from slayer.core.ossie_expression import OSIExpression
from slayer.sql.ossie_dialects import expression_digest, source_digest
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests._storage_upgrade_cli import store_path, upgrade
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_documents, dataset_file, folder, link, model_documents, recorded, reopen, slayer_entry,
    sqlite_path, store_with_datasource, table_dataset, texts, upgrade_warning_names,
)
from tests.test_stored_format_recovery import dataset_doc, failed, place, split_model

M2O = RelationshipCardinality.MANY_TO_ONE
O2M = RelationshipCardinality.ONE_TO_MANY
O2O = RelationshipCardinality.ONE_TO_ONE
M2M = RelationshipCardinality.MANY_TO_MANY
EVERY_CARDINALITY = pytest.mark.parametrize("cardinality", [M2O, O2M, O2O, M2M, None],
                                            ids=["m2o", "o2m", "o2o", "m2m", "unset"])
DOUBLED = [{"dialect": "DUCKDB", "expression": "amount * 2"}]


def _named(items: Any, name: str) -> bool:
    return any(isinstance(i, dict) and i.get("name") == name for i in items or [])


def holders(kind: str, base: Path, name: str) -> list[str]:
    """Where relationship ``name`` is stored: ``core:<model>``, ``model:<model>`` (its ``SLAYER`` entry) or
    ``dataset:<dataset>`` (its ``SLAYER`` entry)."""
    out: list[str] = []
    for model, doc in model_documents(kind, base).items():
        if _named(doc.get("relationships"), name):
            out.append(f"core:{model}")
        if _named([d.get("relationship") for d in (slayer_entry(doc) or {}).get("relationships") or []], name):
            out.append(f"model:{model}")
        out += [f"dataset:{e['name']}" for e in doc.get("datasets") or []
                if "iri" not in e and _named((slayer_entry(e) or {}).get("relationships"), name)]
    out += [f"dataset:{d['dataset']['name']}" for d in dataset_documents(kind, base).values()
            if _named((slayer_entry(d["dataset"]) or {}).get("relationships"), name)]
    return sorted(out)


async def related(kind: str, base: Path, *, cardinality: RelationshipCardinality | None) -> StorageBackend:
    """Datasource model ``shop``: ``orders`` relating to ``customers`` by ``buyer`` of ``cardinality``."""
    storage = await store_with_datasource(kind, base)
    await storage.save_dataset(table_dataset("customers", fields=["id", "region"], primary_key=["id"]),
                               _validate=False)
    await storage.save_dataset(table_dataset("orders", fields=["id", "customer_id"], primary_key=["id"], relationships=[
        link("customers", from_columns=["customer_id"], to_columns=["id"], name="buyer", cardinality=cardinality)]),
        _validate=False)
    return storage


async def buyer(storage: StorageBackend) -> RelationshipCardinality | None:
    """The cardinality ``orders``'s ``buyer`` loads with."""
    orders = await storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    [rel] = [r for r in orders.relationships if r.name == "buyer"]
    return rel.cardinality


# --------------------------------------------------------------------------- #
# The datasource model holds every dataset not in a named document
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("cardinality", "core_key"), [(M2O, None), (O2M, "OneToMany"), (O2O, "OneToOne")],
                         ids=["m2o", "o2m", "o2o"])
async def test_an_expressible_relationship_is_core_in_the_datasource_model(
    tmp_path: Path, kind: str, cardinality: RelationshipCardinality, core_key: str | None,
) -> None:
    await related(kind, tmp_path, cardinality=cardinality)
    assert holders(kind, tmp_path, "buyer") == [f"core:{DS}"]
    [held] = model_documents(kind, tmp_path)[DS]["relationships"]
    assert (held["from"], held["to"], held.get("cardinality")) == ("orders", "customers", core_key)
    assert await buyer(reopen(kind, tmp_path)) == cardinality


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("cardinality", [M2M, None], ids=["m2m", "unset"])
async def test_an_inexpressible_relationship_is_held_by_its_dataset_in_the_datasource_model(
    tmp_path: Path, kind: str, cardinality: RelationshipCardinality | None,
) -> None:
    await related(kind, tmp_path, cardinality=cardinality)
    assert holders(kind, tmp_path, "buyer") == ["dataset:orders"]
    assert not model_documents(kind, tmp_path)[DS].get("relationships")
    assert await buyer(reopen(kind, tmp_path)) == cardinality


# --------------------------------------------------------------------------- #
# A relationship between two models' datasets, whatever its cardinality
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@EVERY_CARDINALITY
async def test_a_cross_model_relationship_is_held_by_the_model_of_its_from_dataset(
    tmp_path: Path, kind: str, cardinality: RelationshipCardinality | None,
) -> None:
    storage = await related(kind, tmp_path, cardinality=cardinality)
    await storage.create_semantic_model(name="sales", data_source=DS, datasets=["orders"])
    assert holders(kind, tmp_path, "buyer") == ["model:sales"]
    assert await buyer(reopen(kind, tmp_path)) == cardinality


@pytest.mark.parametrize("kind", STORAGES)
@EVERY_CARDINALITY
async def test_saving_the_from_dataset_keeps_a_cross_model_relationship_with_its_model(
    tmp_path: Path, kind: str, cardinality: RelationshipCardinality | None,
) -> None:
    storage = await related(kind, tmp_path, cardinality=cardinality)
    await storage.create_semantic_model(name="sales", data_source=DS, datasets=["orders"])
    orders = await storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    await storage.save_dataset(orders.model_copy(update={"description": "Edited."}), _validate=False)
    assert holders(kind, tmp_path, "buyer") == ["model:sales"]
    assert await buyer(reopen(kind, tmp_path)) == cardinality


# --------------------------------------------------------------------------- #
# Stored documents in an earlier form SLayer wrote upgrade
# --------------------------------------------------------------------------- #
def _old_key_model(name: str) -> str:
    """Flat model ``name`` whose dataset ``orders`` has a field spelled with the earlier key ``dialects``."""
    entry = yaml.safe_load(dataset_doc("orders", fields=("id", "amount")))["dataset"]
    entry["fields"].append({"name": "doubled", "expression": {"dialects": DOUBLED}, "datatype": "Integer"})
    return yaml.safe_dump({"version": "0.3.0.dev0", "name": name, "datasets": [entry]}, sort_keys=False)


def _old_key_dataset(name: str) -> str:
    """Dataset document ``name`` whose field ``doubled`` is spelled with the earlier key ``dialects``."""
    doc = yaml.safe_load(dataset_doc(name, fields=("id", "amount")))
    doc["dataset"]["fields"].append({"name": "doubled", "expression": {"dialects": DOUBLED}, "datatype": "Integer"})
    return yaml.safe_dump(doc, sort_keys=False)


@pytest.mark.parametrize("kind", STORAGES)
async def test_only_listed_forms_upgrade(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Only listed forms upgrade."""
    storage = await store_with_datasource(kind, tmp_path)
    refs = split_model("refs", refs=[]).replace("datasets: []\n", "datasets:\n- name: stores\n  source: stores\n")
    place(kind, tmp_path, {
        "sales.semantic_model.yaml": _old_key_model("sales"),
        "refs.semantic_model.yaml": refs + "dataset_refs:\n- name: returns\n  iri: returns.dataset.yaml\n",
        "returns.dataset.yaml": dataset_doc("returns")})
    with recorded() as record:
        loaded, errs = await storage.load_datasets(data_source=DS)
    assert {d.name for d in loaded} == {"orders"}
    assert upgrade_warning_names(record) == ["sales"]
    assert "unknown key 'dataset_refs'" in failed(errs, "semantic_model")["refs"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_earlier_key_in_a_dataset_document_warns(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {
        "sales.semantic_model.yaml": split_model("sales", refs=[("orders", "orders.dataset.yaml")]),
        "orders.dataset.yaml": _old_key_dataset("orders")})
    before = texts(kind, tmp_path)
    with recorded() as record:
        orders = await storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    [doubled] = [f for f in orders.fields if f.name == "doubled"]
    assert doubled.model_dump(mode="json", exclude_none=True)["expression"] == {"nonportable_dialects": DOUBLED}
    assert upgrade_warning_names(record) == ["sales"]
    assert [w for w in record if issubclass(w.category, FutureWarning)] == []
    assert texts(kind, tmp_path) == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_upgrade_keeps_the_rest_of_the_text(tmp_path: Path, kind: str) -> None:
    """Spec scenario: The upgrade keeps the rest of the text."""
    storage = await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {
        "sales.semantic_model.yaml": split_model("sales", refs=[("orders", "orders.dataset.yaml"),
                                                                 ("customers", "customers.dataset.yaml")],
                                                 description="Orders and customers."),
        "orders.dataset.yaml": _old_key_dataset("orders"), "customers.dataset.yaml": dataset_doc("customers")})
    before = texts(kind, tmp_path)
    result = await asyncio.to_thread(upgrade, store_path(storage))
    assert result.code == 0, result
    after = texts(kind, tmp_path)
    assert after == {**before, "orders.dataset.yaml": before["orders.dataset.yaml"].replace(
        "dialects:", "nonportable_dialects:")}
    with recorded() as record:
        await reopen(kind, tmp_path).load_datasets(data_source=DS)
    assert upgrade_warning_names(record) == []


def _stamped(data: dict[str, Any], *, ossie: Any) -> dict[str, Any]:
    """``data`` as an earlier release wrote it: its fingerprint over its content as written."""
    data = {k: v for k, v in data.items() if k != "fingerprint"}
    return {**data, "fingerprint": ext.fingerprint(ext.decode(data), ossie=ossie)}


def _slayer(entity: dict[str, Any]) -> dict[str, Any]:
    [entry] = [e for e in entity["nonportable_extensions"] if e["vendor_name"] == "SLAYER"]
    return entry


def _v1_vocabulary(dataset: dict[str, Any]) -> None:
    """Field ``paid``'s payload in version 1, its member under the version-1 key ``column``."""
    [paid] = [f for f in dataset["fields"] if f["name"] == "paid"]
    entry = _slayer(paid)
    data = {**{k: v for k, v in entry["data"].items() if k != "field"}, "version": 1, "column": entry["data"]["field"]}
    entry["data"] = _stamped(data, ossie=expression_digest(OSIExpression.model_validate(paid["expression"])))


def _v2_field_sql(dataset: dict[str, Any]) -> None:
    """The dataset payload in version 2, holding a SLayer-only field ``doubled`` by its ``sql``."""
    entry = _slayer(dataset)
    data = {**entry["data"], "version": 2, "fields": [{"name": "doubled", "sql": "amount"}]}
    entry["data"] = _stamped(data, ossie=source_digest(dataset["source"], reader="duckdb"))


def _v3_without_source_kind(dataset: dict[str, Any]) -> None:
    """The dataset payload in version 3, whose ``source`` has no ``source_kind``."""
    entry = _slayer(dataset)
    source = {k: v for k, v in entry["data"].get("source", {}).items() if k != "source_kind"}
    entry["data"] = _stamped({**entry["data"], "version": 3, "source": source},
                             ossie=source_digest(dataset["source"], reader="duckdb"))


def _overwrite(kind: str, base: Path, *, file: str, text: str) -> None:
    """A hand edit of stored document ``file``."""
    if kind == "yaml":
        (folder(base) / file).write_text(text, encoding="utf-8")
        return
    with transaction(str(sqlite_path(base))) as con:
        con.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?", (text, DS, file))


STEPS = {"v1-vocabulary": _v1_vocabulary, "v2-field-sql": _v2_field_sql, "v3-without-source-kind": _v3_without_source_kind}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("step", list(STEPS))
async def test_a_structural_payload_version_step_reads_silently(tmp_path: Path, kind: str, step: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    orders = table_dataset("orders", fields=["id", "amount"], hidden=True)
    paid = DatasetField(name="paid", expression="amount", filter="amount > 1", hidden=True)
    await storage.save_dataset(orders.model_copy(update={"fields": [*orders.fields, paid]}), _validate=False)
    file = dataset_file(kind, tmp_path, "orders")
    doc = yaml.safe_load(texts(kind, tmp_path)[file])
    STEPS[step](doc["dataset"])
    _overwrite(kind, tmp_path, file=file, text=yaml.safe_dump(doc, sort_keys=False))
    with recorded() as record:
        loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert (loaded.hidden, loaded.extension_notes) == (True, [])
    fields = {f.name: f for f in loaded.fields}
    assert (fields["paid"].hidden, fields["paid"].filter) == (True, "amount > 1")
    if step == "v2-field-sql":
        assert fields["doubled"].model_dump(mode="json", exclude_none=True)["expression"] == "amount"
    assert upgrade_warning_names(record) == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_listed_form_inside_an_older_payload_warns(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("orders", fields=["id", "amount"], hidden=True), _validate=False)
    file = dataset_file(kind, tmp_path, "orders")
    doc = yaml.safe_load(texts(kind, tmp_path)[file])
    entry = _slayer(doc["dataset"])
    entry["data"] = _stamped({**entry["data"], "version": 3, "fields": [
        {"name": "doubled", "expression": {"dialects": DOUBLED}}]},
        ossie=source_digest(doc["dataset"]["source"], reader="duckdb"))
    _overwrite(kind, tmp_path, file=file, text=yaml.safe_dump(doc, sort_keys=False))
    with recorded() as record:
        loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert loaded.extension_notes == []
    [doubled] = [f for f in loaded.fields if f.name == "doubled"]
    assert doubled.model_dump(mode="json", exclude_none=True)["expression"] == {"nonportable_dialects": DOUBLED}
    assert upgrade_warning_names(record) == [DS]
