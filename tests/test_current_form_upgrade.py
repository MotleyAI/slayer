"""Spec: models/semantic-model-documents › A document in the current form loads with no upgrade warning."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.sql.dialects import SQLGLOT_NAMES
from slayer.storage.document_upgrade import upgraded_document
from slayer.storage.sqlite_conn import open_connection
from tests._dev2243_fixtures import DS, STORAGES, dataset, document_text, field, make_storage, store_document
from tests._ossie_gate import corpus_root
from tests._stored_format_fixtures import recorded, upgrade_warning_names

ROOT = corpus_root()
FREEZE = Path(__file__).parent / "fixtures" / "format_freeze"
CORPUS_SOURCES = ("examples/*.yaml", "examples/*.json", "compliance/portability/m[0-8]/*.ossie.yaml",
                  "compliance/wide_table/*/*.ossie.yaml", "compliance/query/scott/*.ossie.yaml", "harvested/*.yaml")


def _parse(text: str) -> Any:
    return json.loads(text) if text.lstrip().startswith("{") else yaml.safe_load(text)


def _corpus_documents() -> dict[str, Any]:
    found = {p.relative_to(ROOT).as_posix(): _parse(p.read_text(encoding="utf-8"))
             for pattern in CORPUS_SOURCES for p in ROOT.glob(pattern)}
    return {k: d for k, d in sorted(found.items()) if isinstance(d, dict) and "datasets" in d}


def _freeze_documents() -> dict[str, Any]:
    """Every stored document of the format-freeze corpus: the YAML stores' files and the SQLite stores' rows."""
    out = {p.relative_to(FREEZE).as_posix(): _parse(p.read_text(encoding="utf-8"))
           for p in FREEZE.rglob("semantic_models/*/*.yaml")}
    for db in FREEZE.rglob("store.db"):
        with open_connection(db) as con:
            rows = con.execute("SELECT data_source, file_name, text FROM documents").fetchall()
        out |= {f"{db.relative_to(FREEZE).as_posix()}:{ds}/{name}": _parse(text) for ds, name, text in rows}
    return dict(sorted(out.items()))


DOCUMENTS = {**{f"corpus:{k}": v for k, v in _corpus_documents().items()},
             **{f"freeze:{k}": v for k, v in _freeze_documents().items()}}


def test_the_documents_cover_both_corpora() -> None:
    assert "corpus:examples/minimal.json" in DOCUMENTS
    assert any(k.startswith("corpus:harvested/") for k in DOCUMENTS)
    assert any(k.startswith("freeze:yaml/") for k in DOCUMENTS)
    assert any(k.startswith("freeze:store.db:") for k in DOCUMENTS)


@pytest.mark.parametrize("doc_id", DOCUMENTS)
def test_every_current_form_document_is_a_fixed_point_of_the_upgrade(doc_id: str) -> None:
    """Spec scenario: Every current-form document is a fixed point of the upgrade."""
    data = DOCUMENTS[doc_id]
    for reader in SQLGLOT_NAMES:
        upgraded = upgraded_document(data, reader=reader)
        assert upgraded == data, reader
        assert upgraded is data, reader


def _one_dataset_doc() -> str:
    return document_text(datasets=[dataset("orders", primary_key=["order_id"],
                                           fields=[field("order_id"), field("amount", datatype="Float")])],
                         relationships=[])


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_empty_relationships_list_loads_quietly(kind: str, tmp_path: Path) -> None:
    """Spec scenario: An empty relationships list loads quietly."""
    text = _one_dataset_doc()
    assert "relationships: []" in text
    storage = make_storage(kind, tmp_path)
    await store_document(storage, text)
    with recorded() as record:
        orders = await storage.get_dataset("orders", data_source=DS)
    assert upgrade_warning_names(record) == []
    assert orders is not None
    await storage.save_dataset(orders)
    assert await storage.get_semantic_model_text("sales", DS) == text
