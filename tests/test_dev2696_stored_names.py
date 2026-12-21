"""Every name class round-trips on both built-in stores, and loads live.

Spec: models/stored-format › Names are stored as written (Every name class round-trips on both built-in stores).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from tests._dev2243_fixtures import DS, STORAGES, dataset, document_text, field, metric, relationship, store_document
from tests._dev2696_fixtures import quoted
from tests._stored_format_fixtures import payloads, recorded, reopen, store_with_datasource

#: One name per class: space, dot, colon, double quote, slash, non-ASCII letter, keyword, leading digit.
NAMES = ["My Orders", "a.b", "c:d", 'say "hi"', "x/y", "Größe", "select", "1st"]


def _document() -> str:
    datasets = [dataset(n, source="my_orders", primary_key=["order_id"],
                        fields=[field("order_id"), *(field(f, quoted("Order Total"), datatype="Float") for f in NAMES)],
                        metrics=[metric(f"{m} m", 'SUM("My Orders")') for m in NAMES])
                for n in NAMES]
    relationships = [relationship(f"{n} r", src=n, to="My Orders", from_columns=["order_id"], to_columns=["order_id"])
                     for n in NAMES[1:]]
    return document_text(name="every name", datasets=datasets, relationships=relationships)


def _names(doc: dict[str, Any]) -> dict[str, list[str]]:
    return {"datasets": [d["name"] for d in doc["datasets"]],
            "fields": sorted(f["name"] for d in doc["datasets"] for f in d["fields"]),
            "metrics": sorted(m["name"] for d in doc["datasets"] for m in d.get("metrics") or []),
            "relationships": [r["name"] for r in doc["relationships"]]}


@pytest.mark.parametrize("kind", STORAGES)
async def test_every_name_class_round_trips_on_both_built_in_stores(kind: str, tmp_path: Path) -> None:
    """Spec scenario: Every name class round-trips on both built-in stores."""
    text = _document()
    storage = await store_with_datasource(kind, tmp_path)
    with recorded() as record:
        await store_document(storage, text)
        reopened = reopen(kind, tmp_path)
        stored = await reopened.get_semantic_model_text("every name", data_source=DS)
        loaded, errors = await reopened.load_datasets(data_source=DS)
    assert stored is not None
    assert _names(yaml.safe_load(stored)) == _names(yaml.safe_load(text))
    assert errors == []
    assert sorted(d.name for d in loaded) == sorted(NAMES)
    for got in loaded:
        assert sorted(f.name for f in got.fields) == sorted(["order_id", *NAMES])
        assert sorted(m.name for m in got.metrics) == sorted(f"{m} m" for m in NAMES)
    assert [p.human_message() for p in payloads(record)] == []


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("name", NAMES)
async def test_a_dataset_of_any_name_reads_back_by_name(kind: str, name: str, tmp_path: Path) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await store_document(storage, _document())
    got = await reopen(kind, tmp_path).get_dataset(name, data_source=DS)
    assert got is not None
    assert got.name == name
