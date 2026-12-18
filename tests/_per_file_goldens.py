"""Scenarios whose stored texts and loads are pinned: interacting edits (admission among every kind of peer) and
names claimed by more than one model.

``python -m tests._per_file_goldens`` rewrites ``tests/fixtures/per_file_goldens.json``; it was recorded before saves
and loads worked per dataset file.
"""

from __future__ import annotations

import asyncio
import json
import re
import tempfile
import warnings
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import yaml

from slayer.core.models import DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.storage.base import StorageBackend
from tests._per_file_fixtures import loaded_state, put
from tests._stored_format_fixtures import (
    DS, STORAGES, legacy_folder, link, save_in_own_model, sqlite_path, store_with_datasource, table_dataset, texts,
)
from tests._stored_upgrade_fixtures import regions_v10
from slayer.storage.sqlite_conn import transaction

GOLDEN = Path(__file__).parent / "fixtures" / "per_file_goldens.json"
Scenario = Callable[[str, Path, StorageBackend], Awaitable[None]]
# Pydantic's docs URL carries its version; latest-deps CI resolves a newer one.
_PYDANTIC_DOCS_VERSION = re.compile(r"errors\.pydantic\.dev/[\d.]+/")


def _orders(**extra: Any) -> SlayerDataset:
    return table_dataset("orders", fields=["id", "customer_id", "amount"], primary_key=["id"],
                         relationships=[link("customers", from_columns=["customer_id"], to_columns=["id"])],
                         metrics=[DatasetMetric(name="revenue", expression="SUM(amount)"),
                                  DatasetMetric(name="double_revenue", expression="revenue * 2")], **extra)


def _standalone(kind: str, base: Path, data: dict[str, Any]) -> None:
    """A 2.0 standalone dataset row or file."""
    if kind == "yaml":
        legacy_folder(base).mkdir(parents=True, exist_ok=True)
        (legacy_folder(base) / f"{data['name']}.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
        return
    with transaction(sqlite_path(base)) as con:
        con.execute("INSERT INTO models (data_source, name, data) VALUES (?, ?, ?)", (DS, data["name"], json.dumps(data)))


async def interacting_edits(kind: str, base: Path, storage: StorageBackend) -> None:
    await storage.save_dataset(table_dataset("customers", fields=["id", "name", "region"], primary_key=["id"]))
    await storage.save_dataset(_orders())
    await storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders"])  # orders → customers crosses
    await storage.save_dataset(table_dataset("items", fields=["id", "order_id", "qty"], primary_key=["id"],
                                             relationships=[link("orders", from_columns=["order_id"], to_columns=["id"])],
                                             metrics=[DatasetMetric(name="order_revenue", expression="SUM(orders.amount)")]))
    await storage.edit_semantic_model("sales", data_source=DS, metrics=[
        {"name": "revenue_per_order", "expression": "SUM(orders.amount) / COUNT(orders.id)"}])
    await storage.save_dataset(SlayerDataset(name="by_region", data_source=DS, source_queries=[SlayerQuery.model_validate(
        {"population": "orders", "dimensions": ["customers.region"], "metrics": [{"metric": "orders.revenue"}]})]))
    await save_in_own_model(storage, table_dataset("Customers", fields=["id"]), model="crm")
    _standalone(kind, base, regions_v10())
    _standalone(kind, base, {"version": 14, "name": "broken", "data_source": DS, "columns": [{"name": "id"}]})
    current = await storage.get_dataset("orders", data_source=DS)
    assert current is not None
    await storage.save_dataset(current.model_copy(update={"description": "saved among every kind of peer"}))
    await storage.save_dataset(table_dataset("regions_link", fields=["id", "region"], primary_key=["id"],
                                             relationships=[link("regions", from_columns=["region"], to_columns=["name"])]))
    items = await storage.get_dataset("items", data_source=DS)
    assert items is not None
    await storage.save_dataset(items.model_copy(update={"relationships": [
        *items.relationships, link("customers", from_columns=["id"], to_columns=["id"], name="buyer")]}))


async def twins_readable(_kind: str, _base: Path, storage: StorageBackend) -> None:
    await save_in_own_model(storage, table_dataset("Foo"), model="a")
    await storage.save_dataset(table_dataset("foo"), _validate=False)


def _model(name: str, *datasets: str, refs: tuple[str, ...] = ()) -> str:
    doc: dict[str, Any] = {"version": "0.3.0.dev0", "name": name,
                           "datasets": [*({"name": d, "source": d.lower()} for d in datasets),
                                        *({"name": r, "iri": f"{r}.dataset.yaml"} for r in refs)]}
    return yaml.safe_dump(doc, sort_keys=False)


async def twins_failed(kind: str, base: Path, storage: StorageBackend) -> None:
    await storage.save_dataset(table_dataset("foo"), _validate=False)
    put(kind, base, "a.semantic_model.yaml", _model("a", "Foo", refs=("missing",)))


async def twins_standalone(kind: str, base: Path, storage: StorageBackend) -> None:
    await save_in_own_model(storage, table_dataset("Foo"), model="a")
    _standalone(kind, base, {**regions_v10(name="foo")})


async def twins_duplicate(kind: str, base: Path, storage: StorageBackend) -> None:
    await storage.save_dataset(table_dataset("seed"), _validate=False)
    put(kind, base, "a.semantic_model.yaml", _model("a", "Foo", "bar"))
    put(kind, base, "b.semantic_model.yaml", _model("b", "Foo"))
    put(kind, base, "c.semantic_model.yaml", _model("c", "foo"))


SCENARIOS: dict[str, Scenario] = {f.__name__: f for f in (
    interacting_edits, twins_readable, twins_failed, twins_standalone, twins_duplicate)}


async def outcome(name: str, kind: str, base: Path) -> dict[str, Any]:
    """Scenario ``name`` run on a new store at ``base``: its stored texts and what a load of it reports."""
    storage = await store_with_datasource(kind, base)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        await SCENARIOS[name](kind, base, storage)
        state = await loaded_state(storage)
    state_json = _PYDANTIC_DOCS_VERSION.sub("errors.pydantic.dev/<version>/", json.dumps(state))
    return {"texts": texts(kind, base), "state": json.loads(state_json)}


async def _record() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name in SCENARIOS:
        for kind in STORAGES:
            with tempfile.TemporaryDirectory() as tmp:
                out[f"{name}/{kind}"] = await outcome(name, kind, Path(tmp))
    return out


if __name__ == "__main__":
    GOLDEN.write_text(json.dumps(asyncio.run(_record()), indent=1, ensure_ascii=False, sort_keys=True) + "\n",
                      encoding="utf-8")
