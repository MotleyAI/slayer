"""The dataset writer applies every edit, checks the result once, and falls back to placing entity by entity only when
that check finds a new Ossie validity error."""

from __future__ import annotations

import copy
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage import document_mapping as dm
from slayer.storage.semantic_models import decompose
from slayer.storage.yaml_storage import YAMLStorage
from tests._stored_format_fixtures import (
    DS, STORAGES, slayer_entry, store_with_datasource, stored_dataset,
)

READER = "duckdb"
CORPUS = Path(__file__).parent / "fixtures" / "format_freeze" / "yaml"


def _customers_doc() -> dict[str, Any]:
    return {"version": "0.3.0.dev0", "name": "m", "datasets": [
        {"name": "customers", "source": "public.customers", "primary_key": ["id"],
         "fields": [{"name": "id", "expression": {"sql": "id"}}, {"name": "code", "expression": {"sql": "code"}}]}]}


def _orders(*, relationships: list[DatasetRelationship] | None = None) -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="public.orders", data_source=DS,
        fields=[DatasetField(name="id"), DatasetField(name="number"),
                DatasetField(name="customer_id"), DatasetField(name="amount"),
                DatasetField(name="doubled", expression="amount * 2")], primary_key=['id'], unique_keys=[['number']],
        metrics=[DatasetMetric(name="revenue", expression="SUM(amount)"),
                 DatasetMetric(name="orders_count", expression="COUNT(*)")],
        relationships=relationships if relationships is not None else [DatasetRelationship(
            to="customers", from_columns=["customer_id"], to_columns=["id"],
            cardinality=RelationshipCardinality.MANY_TO_ONE)],
    )


def _decomposed(doc: dict[str, Any]) -> list[SlayerDataset]:
    return decompose(text=json.dumps(doc), name=doc["name"], data_source=DS, ds_type=READER, granularities=[]).datasets


def _loaded(doc: dict[str, Any], name: str) -> SlayerDataset:
    return next(d for d in _decomposed(doc) if d.name == name)


def per_entity(doc: dict[str, Any], *, old: SlayerDataset | None, new: SlayerDataset, reader: str = READER,
               known: list[str] | None = None) -> dict[str, Any]:
    """``with_dataset``'s writer placing entity by entity, as its fallback does."""
    return dm._Writer(doc, old=dm._without_ossie_meta(old) if old is not None else None,
                      new=dm._without_ossie_meta(new), reader=reader, lifted=new, known=known or [],
                      per_entity=True).run()


@pytest.fixture
def checks(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """One entry per whole-document Ossie validity check the writer runs."""
    calls: list[int] = []
    real = dm.ossie_validity_errors
    monkeypatch.setattr(dm, "ossie_validity_errors", lambda data: calls.append(1) or real(data))
    return calls


# ---- one check per writer run -------------------------------------------------


def test_a_new_dataset_is_checked_at_most_twice(checks: list[int]) -> None:
    out = dm.with_dataset(_customers_doc(), old=None, new=_orders(), reader=READER)
    assert 1 <= len(checks) <= 2
    orders = next(d for d in out["datasets"] if d["name"] == "orders")
    assert [f["name"] for f in orders["fields"]] == ["id", "number", "customer_id", "amount", "doubled"]
    assert [m["name"] for m in orders["metrics"]] == ["revenue", "orders_count"]
    assert [r["to"] for r in out["relationships"]] == ["customers"]


def test_an_edited_dataset_is_checked_at_most_twice(checks: list[int]) -> None:
    doc = dm.with_dataset(_customers_doc(), old=None, new=_orders(), reader=READER)
    old = _loaded(doc, "orders")
    new = old.model_copy(update={
        "description": "edited", "fields": [*old.fields, DatasetField(name="tax", expression="amount * 0.2")],
        "metrics": [*old.metrics, DatasetMetric(name="tax_total", expression="SUM(tax)")]})
    checks.clear()
    dm.with_dataset(doc, old=old, new=new, reader=READER)
    assert 1 <= len(checks) <= 2


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_field_replacing_a_core_metric_of_its_name_is_written_in_core(kind: str, tmp_path: Path) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[DatasetField(name="id"), DatasetField(name="amount", datatype=DataType.FLOAT)], primary_key=['id'],
        metrics=[DatasetMetric(name="x", expression="SUM(amount)")]))
    assert [m["name"] for m in stored_dataset(kind, tmp_path, "orders")["metrics"]] == ["x"]
    current = await storage.get_dataset("orders", data_source=DS)
    assert current is not None
    await storage.save_dataset(current.model_copy(update={
        "metrics": [], "fields": [*current.fields, DatasetField(name="x", expression="amount * 2")]}))
    entry = stored_dataset(kind, tmp_path, "orders")
    assert "x" in [f["name"] for f in entry["fields"]]
    assert not entry.get("metrics")
    assert "x" not in [f["name"] for f in (slayer_entry(entry) or {}).get("fields") or []]


# ---- the fallback -------------------------------------------------------------


def _unresolvable() -> DatasetRelationship:
    """A relationship to a field core's ``customers`` does not declare: never valid in core."""
    return DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["absent"],
                               cardinality=RelationshipCardinality.MANY_TO_ONE)


def test_a_result_adding_an_error_is_the_per_entity_writers(checks: list[int]) -> None:
    new = _orders(relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                                     cardinality=RelationshipCardinality.MANY_TO_ONE, name="buyer"),
                                 _unresolvable()])
    out = dm.with_dataset(_customers_doc(), old=None, new=new, reader=READER)
    assert out == per_entity(_customers_doc(), old=None, new=new)
    orders = next(d for d in out["datasets"] if d["name"] == "orders")
    assert [f["name"] for f in orders["fields"]] == ["id", "number", "customer_id", "amount", "doubled"]
    assert [r["name"] for r in out["relationships"]] == ["buyer"]
    held = (slayer_entry(orders) or {}).get("relationships") or []
    assert [r["to_columns"] for r in held] == [["absent"]]


def test_the_fallback_writes_from_the_document_it_was_given() -> None:
    doc = _customers_doc()
    given = copy.deepcopy(doc)
    dm.with_dataset(doc, old=None, new=_orders(relationships=[_unresolvable()]), reader=READER)
    assert doc == given


# ---- optimistic against per-entity --------------------------------------------


def _stored_key_fields(doc: dict[str, Any], name: str) -> set[str]:
    entry = next(d for d in doc["datasets"] if d["name"] == name)
    return {str(n) for k in [entry.get("primary_key") or [], *(entry.get("unique_keys") or [])] for n in k}


def _added_field(dataset: SlayerDataset, *, keyed: set[str]) -> SlayerDataset:
    column = dataset.fields[0].name
    metrics = [] if dataset.source_queries else [DatasetMetric(name="zz_total", expression="COUNT(*)")]
    return dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="zz_added", expression=column)],
        "metrics": [*dataset.metrics, *metrics]})


def _renamed_field(dataset: SlayerDataset, *, keyed: set[str]) -> SlayerDataset:
    """A field no key or relationship names, renamed."""
    used = keyed | {c for r in dataset.relationships for c in r.from_columns}
    field = next((f for f in dataset.fields if f.name not in dataset.primary_key and [f.name] not in dataset.unique_keys
                  and f.name not in used and f.name != "zz_added"), None)
    if field is None:
        return dataset
    renamed = DatasetField(name=f"{field.name}_renamed", expression=field.expression or field.name,
                           datatype=field.datatype)
    return dataset.model_copy(update={"fields": [renamed if f is field else f for f in dataset.fields]})


def _keyed_new_field(dataset: SlayerDataset, *, keyed: set[str]) -> SlayerDataset:
    return dataset.model_copy(update={"fields": [
        *dataset.fields, DatasetField(name="zz_key", expression=dataset.fields[0].name),
        DatasetField(name="zz_ref", expression=dataset.fields[0].name)], "unique_keys": [*dataset.unique_keys, ["zz_key"]]})


def _relationship_to_new_key(dataset: SlayerDataset, *, keyed: set[str]) -> SlayerDataset:
    return dataset.model_copy(update={"relationships": [*dataset.relationships, DatasetRelationship(
        to=dataset.name, from_columns=["zz_ref"], to_columns=["zz_key"], name="zz_self",
        cardinality=RelationshipCardinality.MANY_TO_ONE)]})


STEPS = [_added_field, _renamed_field, _keyed_new_field, _relationship_to_new_key]


async def _corpus_documents(tmp_path: Path) -> list[tuple[dict[str, Any], str]]:
    """Every resolved model document of the format-freeze corpus, with its datasource type."""
    shutil.copytree(CORPUS, tmp_path / "store")
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    out = []
    for ds in await storage.list_datasources():
        config = await storage.get_datasource(ds)
        for _, name in await storage.list_semantic_models(ds):
            found = await storage.semantic_model_document(name, data_source=ds)
            if found is not None:
                out.append((found[1], config.type if config is not None else READER))
    return out


def _loaded_all(doc: dict[str, Any], *, ds_type: str) -> list[SlayerDataset]:
    return decompose(text=json.dumps(doc), name=doc["name"], data_source=DS, ds_type=ds_type,
                     granularities=[]).datasets


async def test_both_placements_write_and_load_the_same(tmp_path: Path) -> None:
    documents = [(_customers_doc(), READER), *await _corpus_documents(tmp_path)]
    ran = 0
    for start, ds_type in documents:
        reader = dialect_for_ds_type(ds_type).sqlglot_name
        for name in [d.name for d in _loaded_all(start, ds_type=ds_type) if d.fields]:
            optimistic, entity_wise = copy.deepcopy(start), copy.deepcopy(start)
            for step in STEPS:
                current = next(d for d in _loaded_all(optimistic, ds_type=ds_type) if d.name == name)
                new = step(current, keyed=_stored_key_fields(optimistic, name))
                known = [str(d["name"]) for d in optimistic["datasets"]]
                optimistic = dm.with_dataset(optimistic, old=current, new=new, reader=reader, known=known)
                entity_wise = per_entity(entity_wise, old=current, new=new, reader=reader, known=known)
                where = f"{start['name']}.{name} after {step.__name__}"
                assert optimistic == entity_wise, where  # no step here is an edit-order case
                assert _loaded_all(optimistic, ds_type=ds_type) == _loaded_all(entity_wise, ds_type=ds_type), where
                ran += 1
    assert ran >= 20


# ---- the validity baseline ----------------------------------------------------


def test_concurrent_baseline_hits_share_one_frozenset() -> None:
    doc = dm.with_dataset(_customers_doc(), old=None, new=_orders(), reader=READER)
    first = dm.validity_errors(doc)
    assert isinstance(first, frozenset)
    with ThreadPoolExecutor(max_workers=8) as pool:
        found = list(pool.map(lambda _: dm.validity_errors(copy.deepcopy(doc)), range(32)))
    assert all(f is first for f in found)


def test_the_document_one_run_checked_is_the_next_runs_baseline(checks: list[int]) -> None:
    doc = dm.with_dataset(_customers_doc(), old=None, new=_orders(), reader=READER)
    old = _loaded(doc, "orders")
    checks.clear()
    dm.with_dataset(doc, old=old, new=old.model_copy(update={"fields": [*old.fields, DatasetField(name="next")]}),
                    reader=READER)
    assert checks == [1]  # the result only: the baseline is the first run's checked result


def test_the_baseline_cache_is_bounded(monkeypatch: pytest.MonkeyPatch, checks: list[int]) -> None:
    monkeypatch.setattr(dm, "_VALIDITY_CACHE_SIZE", 2, raising=False)
    docs = [{**_customers_doc(), "name": f"bounded_{i}"} for i in range(3)]
    for doc in docs:
        dm.validity_errors(doc)
    checks.clear()
    dm.validity_errors(docs[2])
    assert checks == []
    dm.validity_errors(docs[0])
    assert checks == [1]
