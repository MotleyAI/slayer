"""Spec: models/stored-format › Each Ossie construct is stored as Ossie defines it — dataset keys in core, a key naming
a field core does not hold in the dataset's ``SLAYER`` entry, field members carrying no key flag, and a released
payload's field flags read as keys."""

from __future__ import annotations

import contextlib
import hashlib
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.sql.ossie_dialects import source_digest
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_file, folder, make_storage, parse, recorded, reopen, slayer_entry, sqlite_path,
    store_with_datasource, stored_dataset, table_dataset, texts, upgrade_warning_names,
)

#: ``region`` reads the joined ``customers``, so core cannot hold it.
CORE_FIELDS = ["order_id", "line_number", "customer_id"]
TO_CUSTOMERS = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["customer_id"])


def orders(**keys: Any) -> SlayerDataset:
    return SlayerDataset(name="orders", data_source=DS, source="orders", relationships=[TO_CUSTOMERS], fields=[
        *(DatasetField(name=n) for n in CORE_FIELDS), DatasetField(name="region", expression="customers.region")],
        **keys)


async def saved(kind: str, base: Path, dataset: SlayerDataset) -> StorageBackend:
    storage = await store_with_datasource(kind, base)
    await storage.save_dataset(table_dataset("customers", fields=["customer_id", "region", "name"],
                                             primary_key=["customer_id"]), _validate=False)
    await storage.save_dataset(dataset, _validate=False)
    return storage


async def reloaded(kind: str, base: Path, name: str = "orders") -> SlayerDataset:
    found = await reopen(kind, base).get_dataset(name, data_source=DS)
    assert found is not None, name
    return found


def key_set(keys: Any) -> set[tuple[str, ...]]:
    return {tuple(k) for k in keys}


def payload_members_flagless(payload: dict[str, Any]) -> bool:
    return not any({"primary_key", "unique"} & set(m) for m in payload.get("fields") or [])


# --------------------------------------------------------------------------- #
# A key over a SLayer-only field
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_key_over_a_slayer_only_field_is_stored_in_the_slayer_entry(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A key over a SLayer-only field is stored in the SLAYER entry."""
    await saved(kind, tmp_path, orders(unique_keys=[["order_id"], ["region", "line_number"]]))
    stored = stored_dataset(kind, tmp_path, "orders")
    assert [f["name"] for f in stored["fields"]] == CORE_FIELDS
    assert stored["unique_keys"] == [["order_id"]]
    payload = slayer_entry(stored)
    assert payload is not None
    assert payload["unique_keys"] == [["region", "line_number"]]
    assert "primary_key" not in payload
    assert payload_members_flagless(payload)
    loaded = await reloaded(kind, tmp_path)
    assert key_set(loaded.unique_keys) == {("order_id",), ("region", "line_number")}
    assert list(loaded.primary_key) == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_primary_key_over_a_slayer_only_field_is_stored_in_the_slayer_entry(tmp_path: Path, kind: str) -> None:
    await saved(kind, tmp_path, orders(primary_key=["order_id", "region"]))
    stored = stored_dataset(kind, tmp_path, "orders")
    assert "primary_key" not in stored
    payload = slayer_entry(stored)
    assert payload is not None
    assert payload["primary_key"] == ["order_id", "region"]
    assert payload_members_flagless(payload)
    loaded = await reloaded(kind, tmp_path)
    assert list(loaded.primary_key) == ["order_id", "region"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_key_over_core_fields_is_stored_in_core_only(tmp_path: Path, kind: str) -> None:
    await saved(kind, tmp_path, orders(primary_key=["order_id", "line_number"], unique_keys=[["customer_id",
                                                                                            "line_number"]]))
    stored = stored_dataset(kind, tmp_path, "orders")
    assert (stored["primary_key"], stored["unique_keys"]) == (["order_id", "line_number"],
                                                               [["customer_id", "line_number"]])
    payload = slayer_entry(stored) or {}
    assert not {"primary_key", "unique_keys"} & set(payload)
    assert payload_members_flagless(payload)


# --------------------------------------------------------------------------- #
# A released payload's field flags
# --------------------------------------------------------------------------- #
def _fingerprint_v1(data: dict[str, Any], *, ossie: Any) -> str:
    """Fingerprint version 1, as 2.x wrote it: over the payload as written."""
    content = {k: v for k, v in data.items() if k != "fingerprint"}
    blob = json.dumps({"v": 1, "ossie": ossie, "content": content}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def overwrite(kind: str, base: Path, *, file: str, text: str) -> None:
    if kind == "yaml":
        (folder(base) / file).write_text(text, encoding="utf-8")
        return
    with transaction(str(sqlite_path(base))) as con:
        con.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?", (text, DS, file))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_released_payloads_field_flags_read_as_keys(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A released payload's field flags read as keys."""
    legacy = SlayerDataset.model_validate({
        "name": "orders", "data_source": DS, "sql_table": "orders", "relationships": [TO_CUSTOMERS], "fields": [
            {"name": "customer_id"}, {"name": "a", "expression": "customers.region"},
            {"name": "b", "expression": "customers.name"}]})
    await saved(kind, tmp_path, legacy)
    file = dataset_file(kind, tmp_path, "orders")
    doc = parse(texts(kind, tmp_path)[file])
    [entry] = [e for e in doc["dataset"]["nonportable_extensions"] if e["vendor_name"] == "SLAYER"]
    data = entry["data"]
    data["version"] = 3
    for member in data["fields"]:
        assert member["name"] in ("a", "b")
        member.update(primary_key=True, unique=False)
    data["fingerprint"] = _fingerprint_v1(data, ossie=source_digest(doc["dataset"]["source"], reader="duckdb"))
    overwrite(kind, tmp_path, file=file, text=yaml.safe_dump(doc, sort_keys=False))

    with recorded() as record:
        loaded = await reloaded(kind, tmp_path)
    assert upgrade_warning_names(record) == []
    assert loaded.extension_notes == []
    assert {f.name for f in loaded.fields} == {"customer_id", "a", "b"}
    assert list(loaded.primary_key) == ["a", "b"]
    assert list(loaded.unique_keys) == []


# --------------------------------------------------------------------------- #
# Constructs survive a round trip: the composite keys
# --------------------------------------------------------------------------- #
KEYED_ORDERS: dict[str, Any] = {
    "name": "orders", "source": "seed.main.orders", "primary_key": ["order_id", "line"],
    "unique_keys": [["order_id", "line"], ["code", "region"]],
    "fields": [{"name": n, "expression": {"sql": n}, "datatype": t}
               for n, t in (("order_id", "String"), ("line", "Integer"), ("code", "String"), ("region", "String"))],
}
KEYED_DOC: dict[str, Any] = {"version": "0.3.0.dev0", "name": "sales", "datasets": [KEYED_ORDERS]}


@pytest.mark.parametrize("kind", STORAGES)
async def test_composite_keys_survive_a_round_trip(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Constructs survive a round trip (composite primary_key, two-field unique_keys)."""
    db = tmp_path / "seed.duckdb"
    with contextlib.closing(duckdb.connect(str(db))) as con:
        con.execute("CREATE TABLE orders (order_id VARCHAR, line INTEGER, code VARCHAR, region VARCHAR)")
    source = tmp_path / "import.yaml"
    source.write_text(yaml.safe_dump(KEYED_DOC, sort_keys=False), encoding="utf-8")
    storage = make_storage(kind, tmp_path)
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]) as engine:
        await import_osi(storage=storage, path=source, data_source=DS, engine=engine)
        loaded = await storage.get_dataset("orders", data_source=DS)
        assert loaded is not None
        assert list(loaded.primary_key) == KEYED_ORDERS["primary_key"]
        assert [list(k) for k in loaded.unique_keys] == KEYED_ORDERS["unique_keys"]
        await storage.save_dataset(SlayerDataset.model_validate(loaded.model_dump(mode="json")))
        [exported] = [d for d in (await export_osi(engine=engine, datasource=DS)).document["datasets"]
                      if d["name"] == "orders"]
    assert (exported["primary_key"], exported["unique_keys"]) == (KEYED_ORDERS["primary_key"],
                                                                   KEYED_ORDERS["unique_keys"])
