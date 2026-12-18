"""Spec: models/stored-format — the format-freeze corpus loads with no migration.

Corpus layout: ``tests/fixtures/format_freeze/yaml/`` is a YAML store root and ``tests/fixtures/format_freeze/store.db``
a SQLite store, each written in the stored format, with its datasources registered (no live database needed).
"""

from __future__ import annotations

import hashlib
import re
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import JoinType, RelationshipCardinality
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import open_connection
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests import _release_stores as rs
from tests._stored_format_fixtures import (
    STORAGES, dataset_documents, model_documents, recorded, refs, slayer_entry, snapshot, texts,
    holds_key, parse, upgrade_warning_names, validate_dataset_document, validate_document, validate_split_model,
    writes_no_dataset_refs,
)

CORPUS = Path(__file__).parent / "fixtures" / "format_freeze"
FILE_SAFE = re.compile(r"^[A-Za-z0-9_-]+$")
PORTABLE_DIALECTS = {"ANSI_SQL", "OSSIE_SQL_2026"}

REQUIRED = {
    "table source", "query-backed source in SLAYER", "row filter in SLAYER",
    "composite primary_key", "multi-field unique_keys",
    *(f"foreign extension on {level}" for level in ("model", "dataset", "field", "metric", "relationship")),
    *(f"ai_context on {level}" for level in ("model", "dataset", "field", "metric", "relationship")),
    "is_time true", "is_time false", "is_time unset",
    "dialect entry SLayer cannot run",
    "datatype Decimal", "datatype Time", "datatype DateTimeTz", "list type as Opaque",
    "field label", "metric display_name", "structured source", "extended_metadata on field",
    "extended_metadata on metric", "OSSIE_SQL_2026 entry",
    "datasource model split", "datasource model flat", "split named model", "flat named model", "mixed named model",
    "switched named model", "name that is not a file name", "name cut and hash-suffixed", "case-twin names",
    "relationship OneToMany", "relationship OneToOne", "relationship ManyToOne spelled",
    "relationship ManyToOne unspelled", "many-to-many relationship in SLAYER",
    "unset-cardinality relationship in SLAYER", "relationship between two models", "hidden dataset metric",
    "ontology document", "mapping document",
}
#: Every key of every payload kind (models/stored-format); ``source.*`` are the dataset payload's source keys.
FROZEN_KEYS = {
    "field": {"expression", "filter", "datatype", "format", "granularity", "time_zone", "allowed_aggregations",
              "meta", "element_type", "db_type", "sampled", "sampled_values", "distinct_count"},
    "dataset": {"source.sql_table", "source.source_kind", "source.sql", "source.filters", "source.source_queries",
                "source.query_variables", "hidden", "access_tags", "default_time_dimension", "meta", "aggregations",
                "fields", "metrics", "relationships", "enforced_keys", "primary_key", "unique_keys"},
    "metric": {"dataset", "metric"},
    "relationship": {"declarations"},
    "semantic_model": {"metrics", "relationships", "documents"},
}
REQUIRED |= {f"{kind} payload key {key}" for kind, keys in FROZEN_KEYS.items() for key in keys}
COMMON = {"version", "kind", "entity", "fingerprint"}
#: The named model the corpus switches from flat to split after creating it.
SWITCHED = "switched"
#: The file-name rule's cut: a readable stem longer than this is hash-suffixed.
STEM_BYTES = 120
FULLER = CORPUS / "fuller"


def corpus_store(kind: str, tmp: Path, *, root: Path = CORPUS) -> tuple[StorageBackend, Path]:
    """A copy of the committed ``kind`` store under ``root``, opened; and the base ``texts`` reads it under."""
    assert root.is_dir(), f"the format-freeze corpus is missing: {root}"
    if kind == "yaml":
        shutil.copytree(root / "yaml", tmp / "store")
        return YAMLStorage(base_dir=str(tmp / "store")), tmp
    shutil.copyfile(root / "store.db", tmp / "store.db")
    return SQLiteStorage(db_path=str(tmp / "store.db")), tmp


async def all_texts(storage: StorageBackend, *, kind: str, base: Path) -> dict[str, dict[str, str]]:
    return {ds: texts(kind, base, data_source=ds) for ds in await storage.list_datasources()}


async def load_everything(storage: StorageBackend) -> list[Any]:
    """Load every datasource, model and dataset; the load failures."""
    failures: list[Any] = []
    for ds in await storage.list_datasources():
        assert await storage.get_datasource(ds) is not None
        for _, name in await storage.list_semantic_models(ds):
            assert await storage.get_semantic_model_text(name, data_source=ds) is not None
            assert await storage.semantic_model_document(name, ds) is not None
        for name in await storage.list_datasets(data_source=ds):
            assert await storage.get_dataset(name, data_source=ds) is not None
        _, errs = await storage.load_datasets(data_source=ds)
        failures += errs
    failures += (await storage.load_ontologies())[1]
    failures += (await storage.load_ontology_mappings())[1]
    return failures


def _keys(node: Any) -> Iterator[tuple[str, Any]]:
    if isinstance(node, dict):
        for key, value in node.items():
            yield key, value
            yield from _keys(value)
    elif isinstance(node, list):
        for value in node:
            yield from _keys(value)


def _has(node: Any, key: str) -> bool:
    return any(k == key and v not in (None, [], {}, "") for k, v in _keys(node))


def _foreign(entity: dict[str, Any]) -> bool:
    return any(e.get("vendor_name") != "SLAYER" for e in entity.get("nonportable_extensions") or [])


def _entity_features(entity: dict[str, Any], *, level: str) -> set[str]:
    out = {f"ai_context on {level}"} if entity.get("ai_context") is not None else set()
    return out | ({f"foreign extension on {level}"} if _foreign(entity) else set())


def _field_features(entry: dict[str, Any], *, runnable: set[str]) -> set[str]:
    out = _entity_features(entry, level="field")
    is_time = (entry.get("dimension") or {}).get("is_time")
    out.add({True: "is_time true", False: "is_time false", None: "is_time unset"}[is_time])
    if any(d["dialect"] not in runnable for d in (entry.get("expression") or {}).get("nonportable_dialects") or []):
        out.add("dialect entry SLayer cannot run")
    if entry.get("datatype") in ("Decimal", "Time", "DateTimeTz"):
        out.add(f"datatype {entry['datatype']}")
    if entry.get("datatype") == "Opaque" and _has(slayer_entry(entry), "element_type"):
        out.add("list type as Opaque")
    if entry.get("extended_metadata"):
        out.add("extended_metadata on field")
    if any(d["dialect"] == "OSSIE_SQL_2026" for d in (entry.get("expression") or {}).get("nonportable_dialects") or []):
        out.add("OSSIE_SQL_2026 entry")
    return out | ({"field label"} if entry.get("label") else set())


def _dataset_features(entry: dict[str, Any], *, runnable: set[str]) -> set[str]:
    out = _entity_features(entry, level="dataset")
    payload = slayer_entry(entry)
    if _has(payload, "source_queries"):
        out.add("query-backed source in SLAYER")
    elif isinstance(entry.get("source"), str):
        out.add("table source")
    elif isinstance(entry.get("source"), dict):
        out.add("structured source")
    if _has(payload, "filters"):
        out.add("row filter in SLAYER")
    if len(entry.get("primary_key") or []) > 1:
        out.add("composite primary_key")
    if any(len(k) > 1 for k in entry.get("unique_keys") or []):
        out.add("multi-field unique_keys")
    for item in entry.get("fields") or []:
        out |= _field_features(item, runnable=runnable)
    for item in entry.get("metrics") or []:
        out |= _metric_features(item)
        if (item.get("extended_metadata") or {}).get("hidden") is True:
            out.add("hidden dataset metric")
    for item in (payload or {}).get("relationships") or []:
        out.add("many-to-many relationship in SLAYER" if item.get("cardinality") == "many_to_many"
                else "unset-cardinality relationship in SLAYER" if item.get("cardinality") is None else "")
    return out - {""}


def _payload_keys(entity: Any) -> set[str]:
    """``<kind> payload key <key>`` for every non-default key of every ``SLAYER`` payload at any depth of ``entity``."""
    out: set[str] = set()
    for data in _payloads(entity):
        kind = data.get("kind")
        content = data.get("field") if kind == "field" else data
        for key, value in (content or {}).items():
            if key in COMMON or value in (None, False, [], {}):
                continue
            if kind == "dataset" and key == "source":
                out |= {f"dataset payload key source.{k}" for k, v in value.items() if v not in (None, False, [], {})}
            else:
                out.add(f"{kind} payload key {key}")
    return out


def _payloads(node: Any) -> Iterator[dict[str, Any]]:
    if isinstance(node, dict):
        for entry in node.get("nonportable_extensions") or []:
            if isinstance(entry, dict) and entry.get("vendor_name") == "SLAYER":
                yield entry["data"]
        for value in node.values():
            yield from _payloads(value)
    elif isinstance(node, list):
        for value in node:
            yield from _payloads(value)


def _relationship_features(entry: dict[str, Any]) -> set[str]:
    out = _entity_features(entry, level="relationship")
    cardinality = entry.get("cardinality")
    out.add(f"relationship {cardinality} spelled" if cardinality == "ManyToOne"
            else f"relationship {cardinality}" if cardinality else "relationship ManyToOne unspelled")
    return out


def _hashed_file_name(file_name: str, name: str) -> bool:
    suffix = "-" + hashlib.sha256(name.encode("utf-8")).hexdigest()[:12]
    return suffix in file_name and len(name.encode("utf-8")) > STEM_BYTES


def _case_twins(names: list[str]) -> bool:
    return len({n.casefold() for n in names}) < len(set(names))


def _metric_features(entry: dict[str, Any]) -> set[str]:
    return _entity_features(entry, level="metric") | ({"metric display_name"} if entry.get("display_name") else set()) \
        | ({"extended_metadata on metric"} if entry.get("extended_metadata") else set())


async def covered(storage: StorageBackend, *, kind: str, base: Path) -> set[str]:
    """Every construct of the stored-format construct list the stored documents hold."""
    out: set[str] = set()
    for ds in await storage.list_datasources():
        config = await storage.get_datasource(ds)
        runnable = PORTABLE_DIALECTS | {(config.type or "").upper() if config else ""}
        datasets = dataset_documents(kind, base, data_source=ds)
        names: list[str] = []
        for file_name, doc in datasets.items():
            out |= _dataset_features(doc["dataset"], runnable=runnable) | _payload_keys(doc)
            names.append(doc["dataset"]["name"])
            if not FILE_SAFE.match(doc["dataset"]["name"]) and "%" in file_name:
                out.add("name that is not a file name")
            if _hashed_file_name(file_name, doc["dataset"]["name"]):
                out.add("name cut and hash-suffixed")
        for name, doc in model_documents(kind, base, data_source=ds).items():
            out |= _entity_features(doc, level="model") | _payload_keys(doc)
            names += [e["name"] for e in doc.get("datasets") or [] if "iri" not in e]
            for entry in doc.get("datasets") or []:
                if "iri" not in entry:
                    out |= _dataset_features(entry, runnable=runnable)
            for entry in doc.get("relationships") or []:
                out |= _relationship_features(entry)
            for entry in doc.get("metrics") or []:
                out |= _metric_features(entry)
            if (slayer_entry(doc) or {}).get("relationships"):
                out.add("relationship between two models")
            inline = [e for e in doc.get("datasets") or [] if "iri" not in e]
            layout = "mixed" if refs(doc) and inline else "split" if refs(doc) else "flat"
            if name == ds:
                out.add(f"datasource model {layout}")
            else:
                out.add(f"{layout} named model")
                if name == SWITCHED and layout == "split":
                    out.add("switched named model")
            if not FILE_SAFE.match(name):
                out.add("name that is not a file name")
            if _hashed_file_name(model_file_name(kind, base, ds, name), name):
                out.add("name cut and hash-suffixed")
        if _case_twins(names) or _case_twins([n for _, n in await storage.list_semantic_models(ds)]):
            out.add("case-twin names")
    if await storage.list_ontologies():
        out.add("ontology document")
    if await storage.list_ontology_mappings():
        out.add("mapping document")
    return out


def model_file_name(kind: str, base: Path, data_source: str, name: str) -> str:
    [hit] = [f for f, t in texts(kind, base, data_source=data_source).items()
             if isinstance(d := parse(t), dict) and "dataset" not in d and d.get("name") == name]
    return hit


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_corpus_covers_every_construct(tmp_path: Path, kind: str) -> None:
    storage, base = corpus_store(kind, tmp_path)
    assert REQUIRED - await covered(storage, kind=kind, base=base) == set()


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_corpus_is_current(tmp_path: Path, kind: str) -> None:
    """Spec scenario: The corpus is current."""
    storage, base = corpus_store(kind, tmp_path)
    before = await all_texts(storage, kind=kind, base=base)
    files = snapshot(tmp_path)
    assert before
    assert all(before.values())
    with recorded() as record:
        assert await load_everything(storage) == []
    assert upgrade_warning_names(record) == []
    for ds in await storage.list_datasources():
        for name in await storage.list_datasets(data_source=ds):
            dataset = await storage.get_dataset(name, data_source=ds)
            assert dataset is not None
            await storage.save_dataset(dataset, _validate=False)
        for _, name in await storage.list_semantic_models(ds):
            text = await storage.get_semantic_model_text(name, data_source=ds)
            assert text is not None
            await storage.save_semantic_model_text(data_source=ds, name=name, text=text)
    ontologies = {n: await storage.get_ontology_text(n) for n in await storage.list_ontologies()}
    mappings = {(ds, n): await storage.get_ontology_mapping_text(n, ds) for ds, n in await storage.list_ontology_mappings()}
    for name, text in ontologies.items():
        await storage.save_ontology_text(name=name, text=text or "")
    for (ds, name), text in mappings.items():
        await storage.save_ontology_mapping_text(data_source=ds, name=name, text=text or "")
    assert await all_texts(storage, kind=kind, base=base) == before
    assert {n: await storage.get_ontology_text(n) for n in ontologies} == ontologies
    assert {k: await storage.get_ontology_mapping_text(k[1], k[0]) for k in mappings} == mappings
    if kind == "yaml":
        after = snapshot(tmp_path)
        assert {k: v for k, v in after.items() if "semantic_models" in k} == {
            k: v for k, v in files.items() if "semantic_models" in k}



@pytest.mark.parametrize("kind", STORAGES)
async def test_the_corpus_holds_references_as_datasets_entries(tmp_path: Path, kind: str) -> None:
    storage, base = corpus_store(kind, tmp_path)
    stored = await all_texts(storage, kind=kind, base=base)
    assert stored
    assert all(writes_no_dataset_refs(kind, base, data_source=ds) for ds in stored)
    referenced = []
    for ds in stored:
        models = model_documents(kind, base, data_source=ds)
        referenced += [r for doc in models.values() for r in refs(doc)]
        for doc in models.values():
            validate_split_model(doc)
        for doc in dataset_documents(kind, base, data_source=ds).values():
            validate_dataset_document(doc)
    assert referenced


def test_no_corpus_file_holds_dataset_refs() -> None:
    hits = [str(p.relative_to(CORPUS)) for p in sorted((CORPUS / "yaml").rglob("*.yaml"))
            if holds_key(yaml.safe_load(p.read_text(encoding="utf-8")), "dataset_refs")]
    with open_connection(CORPUS / "store.db") as con:
        hits += [f"store.db:{ds}/{name}" for ds, name, text in con.execute(
            "SELECT data_source, file_name, text FROM documents") if holds_key(parse(text), "dataset_refs")]
    assert hits == []


# --------------------------------------------------------------------------- #
# Minimal and valid
# --------------------------------------------------------------------------- #
def _defaults(node: Any, *, path: str = "") -> Iterator[str]:
    if isinstance(node, dict):
        for key, value in node.items():
            if value is None or value is False or value in ([], {}):
                yield f"{path}.{key}"
            yield from _defaults(value, path=f"{path}.{key}")
    elif isinstance(node, list):
        for n, value in enumerate(node):
            yield from _defaults(value, path=f"{path}[{n}]")


def _repeats_core(data: dict[str, Any], entity: dict[str, Any]) -> bool:
    """Whether a payload holds nothing core does not: an empty field entry, a default relationship, a plain metric."""
    kind = data.get("kind")
    if kind == "field":
        return not data.get("field")
    if kind == "relationship":
        return all(set(d.get("relationship") or {}) <= {"name", "to", "from_columns", "to_columns", "join_type",
                                                        "trusted"}
                   and d["relationship"].get("name") == entity.get("name")
                   and (d["relationship"].get("join_type") in (None, "left"))
                   and not d["relationship"].get("trusted") for d in data.get("declarations") or [])
    if kind == "metric":
        metric = data.get("metric") or {}
        core = entity.get("expression") or {}
        return set(metric) <= {"name", "expression"} and metric.get("expression") == core.get("sql")
    return not set(data) - COMMON


def _entities(node: Any) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    """``(payload, entity holding it)`` for every ``SLAYER`` payload at any depth of ``node``."""
    if isinstance(node, dict):
        for entry in node.get("nonportable_extensions") or []:
            if isinstance(entry, dict) and entry.get("vendor_name") == "SLAYER":
                yield entry["data"], node
        for value in node.values():
            yield from _entities(value)
    elif isinstance(node, list):
        for value in node:
            yield from _entities(value)


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_corpus_is_minimal_and_valid(tmp_path: Path, kind: str) -> None:
    """Spec scenario: The corpus is minimal and valid."""
    storage, base = corpus_store(kind, tmp_path)
    found: list[str] = []
    for ds in await storage.list_datasources():
        for text in texts(kind, base, data_source=ds).values():
            for data, entity in _entities(parse(text)):
                found += [f"{ds}: {data.get('kind')} {data.get('entity')}: default at {p}" for p in _defaults(data)]
                if _repeats_core(data, entity):
                    found.append(f"{ds}: {data.get('kind')} {data.get('entity')}: repeats core")
    assert found == []
    items = await rs.stored_documents(storage, tmp=tmp_path / "upstream")
    assert {i.kind for i in items} == {"model", "ontology", "mapping"}
    for item in items:
        if item.kind == "model":
            validate_document(item.document)
    errors = rs.upstream_errors(items, tmp=tmp_path)
    assert {k: v for k, v in errors.items() if v} == {}


# --------------------------------------------------------------------------- #
# The fuller-payload compatibility corpus
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_the_fuller_payload_corpus_reads_as_minimal_and_resaves_unchanged(tmp_path: Path, kind: str) -> None:
    storage, base = corpus_store(kind, tmp_path, root=FULLER)
    before = await all_texts(storage, kind=kind, base=base)
    assert "hidden: false" in "".join(before["shop"].values()) or '"hidden": false' in "".join(before["shop"].values())
    with recorded() as record:
        assert await load_everything(storage) == []
        orders = await storage.get_dataset("orders", data_source="shop")
        customers = await storage.get_dataset("customers", data_source="shop")
    assert upgrade_warning_names(record) == []
    assert orders is not None
    assert customers is not None
    assert (orders.extension_notes, customers.extension_notes) == ([], [])
    assert orders.filters == ["status <> 'test'"]
    [link] = customers.relationships
    assert (link.join_type, link.trusted, link.cardinality) == (JoinType.LEFT, False,
                                                                 RelationshipCardinality.ONE_TO_MANY)
    for dataset in (orders, customers):
        await storage.save_dataset(dataset)
    assert await all_texts(storage, kind=kind, base=base) == before
