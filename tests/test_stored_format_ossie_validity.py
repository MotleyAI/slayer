"""Spec: models/stored-format — every stored model is Ossie-valid."""

from __future__ import annotations

import copy
import hashlib
import os
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import jsonschema
import pytest
import yaml

from slayer.storage.base import StorageBackend
from tests._dev2243_fixtures import SALES, store_document, upstream_validate
from tests._ossie_gate import CORPUS_ENV, corpus_root
from tests._stored_format_fixtures import (
    DS, PR827, STORAGES, dataset_documents, link, model_documents, reference, refs, store_with_datasource,
    table_dataset, texts, validate_dataset, validate_dataset_document, validate_document, validate_split_model,
    writes_no_dataset_refs,
)

SPLIT = "support"
FLAT = "sales"


async def mixed_store(kind: str, base: Path) -> StorageBackend:
    """A datasource model with two dataset documents, the split model ``support`` and the flat model ``sales``."""
    base.mkdir(parents=True, exist_ok=True)
    storage = await store_with_datasource(kind, base)
    managers = table_dataset("managers", fields=["manager_id", "name"], primary_key=["manager_id"])
    stores = table_dataset("stores", fields=["store_id", "customer_id", "manager_id"], primary_key=["store_id"],
                           relationships=[link("managers", from_columns=["manager_id"], to_columns=["manager_id"])])
    returns = table_dataset("returns", fields=["return_id", "customer_id", "amount"], primary_key=["return_id"])
    for dataset in (managers, stores, returns):
        await storage.save_dataset(dataset, _validate=False)
    await storage.create_semantic_model(data_source=DS, name=SPLIT, datasets=["returns"])
    await store_document(storage, SALES)
    return storage


def resolved(kind: str, base: Path) -> dict[str, dict[str, Any]]:
    """Every stored model with each reference entry replaced, in place, by the dataset its document holds."""
    files = dataset_documents(kind, base)
    out: dict[str, dict[str, Any]] = {}
    for name, stored in model_documents(kind, base).items():
        doc = copy.deepcopy(stored)
        doc["datasets"] = [files[unquote(e["iri"])]["dataset"] if "iri" in e else e for e in doc["datasets"]]
        out[name] = doc
    return out


@pytest.mark.parametrize("kind", STORAGES)
async def test_every_stored_model_resolves_and_passes_the_core_schema(tmp_path: Path, kind: str) -> None:
    await mixed_store(kind, tmp_path)
    models = model_documents(kind, tmp_path)
    assert set(models) == {DS, SPLIT, FLAT}
    assert refs(models[DS])
    assert refs(models[SPLIT])
    assert refs(models[FLAT]) == []
    documents = resolved(kind, tmp_path)
    assert sorted(d["name"] for d in documents[DS]["datasets"]) == ["managers", "stores"]
    assert [d["name"] for d in documents[SPLIT]["datasets"]] == ["returns"]
    for doc in documents.values():
        validate_document(doc)
    datasets = dataset_documents(kind, tmp_path)
    assert sorted(d["dataset"]["name"] for d in datasets.values()) == ["managers", "returns", "stores"]
    for doc in datasets.values():
        assert set(doc) == {"version", "dataset"}
        validate_dataset(doc["dataset"])


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_store_passes_upstreams_validator(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A store passes upstream's validator."""
    await mixed_store(kind, tmp_path / "s")
    documents = resolved(kind, tmp_path / "s")
    assert set(documents) == {DS, SPLIT, FLAT}
    paths = []
    for name, doc in sorted(documents.items()):
        path = tmp_path / "resolved" / f"{len(paths)}.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), encoding="utf-8")
        paths.append(path)
        assert doc["name"] == name
    done = upstream_validate(paths, tmp=tmp_path)
    assert done.returncode == 0, done.stdout + done.stderr


@pytest.mark.parametrize("kind", STORAGES)
async def test_stored_documents_pass_the_multi_file_schemas(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Stored documents pass the multi-file schemas."""
    await mixed_store(kind, tmp_path)
    models = model_documents(kind, tmp_path)
    assert set(models) == {DS, SPLIT, FLAT}
    for doc in models.values():
        validate_split_model(doc)
    datasets = dataset_documents(kind, tmp_path)
    assert len(datasets) == 3
    for doc in datasets.values():
        validate_dataset_document(doc)
    assert writes_no_dataset_refs(kind, tmp_path)


def test_the_split_model_schema_takes_references_in_datasets_only() -> None:
    entry = {"name": "orders", "source": "orders", "fields": [{"name": "id", "expression": {"nonportable_dialects": [
        {"dialect": "ANSI_SQL", "expression": "id"}]}}]}
    base = {"version": "0.3.0.dev0", "name": "sales"}
    validate_split_model({**base, "datasets": [entry, reference("returns")]})
    for bad in ({**base, "dataset_refs": [reference("returns")]},
                {**base, "datasets": [entry], "dataset_refs": [reference("returns")]},
                {**base, "datasets": [{"iri": "returns.dataset.yaml"}]},
                {**base, "datasets": [{**reference("returns"), "description": "x"}]}):
        with pytest.raises(jsonschema.ValidationError):
            validate_split_model(bad)


@pytest.mark.skipif(bool(os.environ.get(CORPUS_ENV)),
                    reason="pins the vendored revision; another corpus root may have no provenance")
def test_the_vendored_multi_file_schemas_match_their_provenance() -> None:
    provenance = yaml.safe_load((PR827 / "provenance.yaml").read_text(encoding="utf-8"))
    assert provenance["repository"] == "apache/ossie"
    assert provenance["pull_request"] == 827
    assert provenance["commit"] == "bb216abe3ac7915e30b87e5a4626edbe7f09606c"
    assert sorted(provenance["files"]) == sorted(str(p.relative_to(PR827)) for p in PR827.rglob("*")
                                                 if p.is_file() and p.name != "provenance.yaml")
    assert {"core-spec/ossie-dataset-schema.json", "core-spec/ossie-split-model-schema.json",
            "examples/tpcds_semantic_model.yaml", "examples/tpcds_split/tpcds.semantic_model.yaml"} <= set(
        provenance["files"])
    for path, sha in provenance["files"].items():
        data = (PR827 / path).read_bytes()
        assert hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest() == sha, path
    core = yaml.safe_load((corpus_root() / "provenance.yaml").read_text(encoding="utf-8"))
    assert not [f for f in core["files"] if "split-model" in f or "dataset-schema" in f]


@pytest.mark.xfail(strict=True, reason="upstream's multi-file resolver is not vendored yet; DEV-2484 re-vendors it")
@pytest.mark.parametrize("kind", STORAGES)
async def test_stored_folders_pass_upstreams_own_multi_file_resolution(tmp_path: Path, kind: str) -> None:
    await mixed_store(kind, tmp_path / "s")
    folder = tmp_path / "folder"
    folder.mkdir()
    for name, text in texts(kind, tmp_path / "s").items():
        (folder / name).write_text(text, encoding="utf-8")
    models = [folder / f for f, t in texts(kind, tmp_path / "s").items() if "dataset" not in (yaml.safe_load(t) or {})]
    assert any(refs(yaml.safe_load(m.read_text(encoding="utf-8"))) for m in models)
    done = upstream_validate(models, tmp=tmp_path)
    assert done.returncode == 0, done.stdout + done.stderr
