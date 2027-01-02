"""Conditions and range keys are stored in the ``SLAYER`` entry, in a version-5 payload (spec: models/stored-format ›
Conditions and range keys are stored in the SLAYER entry; models/relationship-conditions › A string is shorthand for
the object)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core import slayer_extension as ext
from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetRelationship, SlayerDataset
from tests._conditioned_fixtures import DS, TIER_AT_SALE, orders_dataset, rel, tier_at_sale, tier_history_dataset
from tests._point_fixtures import POINT_KEY, levels_dataset
from tests._stored_format_fixtures import (
    STORAGES,
    dataset_documents,
    model_documents,
    reopen,
    save_in_own_model,
    slayer_entry,
    store_with_datasource,
    stored_dataset,
    texts,
    validate_dataset_document,
    validate_split_model,
)

OBJECT_CONDITION = {"sql": TIER_AT_SALE, "nonportable_dialects": [{"dialect": "POSTGRES", "expression": TIER_AT_SALE}]}
RANGE_KEY = {"key": ["customer_id"], "start": "valid_from", "end": "valid_to"}


@pytest.fixture(params=STORAGES)
def kind(request: pytest.FixtureRequest) -> str:
    return request.param


def tier_history() -> SlayerDataset:
    return tier_history_dataset(relationships=[])


def plain_tier_at_sale() -> DatasetRelationship:
    return rel("tier_history", pairs=[("customer_id", "customer_id")], name="tier_at_sale",
               cardinality=RelationshipCardinality.MANY_TO_ONE)


def with_condition(relationship: DatasetRelationship, condition: Any) -> DatasetRelationship:
    return DatasetRelationship.model_validate({**relationship.model_dump(exclude_none=True), "condition": condition})


def core_relationship_names(kind: str, base: Path) -> list[str]:
    return [r.get("name") or r["to"] for doc in model_documents(kind, base, data_source=DS).values()
            for r in doc.get("relationships") or []]


def payload_relationships(kind: str, base: Path, dataset: str) -> list[dict[str, Any]]:
    payload = slayer_entry(stored_dataset(kind, base, dataset, data_source=DS)) or {}
    return list(payload.get("relationships") or [])


def held_names(kind: str, base: Path, dataset: str) -> list[str]:
    return [r.get("name") or r["to"] for r in payload_relationships(kind, base, dataset)]


def assert_ossie_valid(kind: str, base: Path) -> None:
    for doc in model_documents(kind, base, data_source=DS).values():
        validate_split_model(doc)
    for doc in dataset_documents(kind, base, data_source=DS).values():
        validate_dataset_document(doc)


def flags_default(entry: dict[str, Any]) -> bool:
    return not entry.get("end_inclusive", False) and not entry.get("contiguous", False)


# --------------------------------------------------------------------------- #
# A conditioned relationship round-trips
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("condition", [TIER_AT_SALE, OBJECT_CONDITION], ids=["string", "object"])
async def test_a_conditioned_relationship_and_a_range_key_round_trip(tmp_path: Path, kind: str, condition: Any) -> None:
    storage = await store_with_datasource(kind, tmp_path, data_source=DS)
    history, orders = tier_history(), orders_dataset(relationships=[tier_at_sale(condition)])
    await storage.save_dataset(history)
    await storage.save_dataset(orders)
    assert "tier_at_sale" not in core_relationship_names(kind, tmp_path)
    orders_payload = slayer_entry(stored_dataset(kind, tmp_path, "orders", data_source=DS))
    history_payload = slayer_entry(stored_dataset(kind, tmp_path, "tier_history", data_source=DS))
    assert orders_payload is not None
    assert history_payload is not None
    assert (orders_payload["version"], history_payload["version"]) == (5, 5)
    [held] = [r for r in orders_payload["relationships"] if r.get("name") == "tier_at_sale"]
    assert held["condition"] == condition
    [key] = history_payload["range_keys"]
    assert {k: key[k] for k in ("key", "start", "end")} == RANGE_KEY
    assert flags_default(key)
    assert_ossie_valid(kind, tmp_path)
    fresh = reopen(kind, tmp_path)
    loaded_orders = await fresh.get_dataset("orders", data_source=DS)
    loaded_history = await fresh.get_dataset("tier_history", data_source=DS)
    assert loaded_orders is not None
    assert loaded_history is not None
    assert [r.model_dump() for r in loaded_orders.relationships] == [r.model_dump() for r in orders.relationships]
    assert loaded_history.model_dump()["range_keys"] == history.model_dump()["range_keys"]


async def test_a_conditioned_relationship_across_models_is_held_by_its_document(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path, data_source=DS)
    await storage.save_dataset(tier_history())
    await save_in_own_model(storage, orders_dataset(relationships=[tier_at_sale()]), model="sales")
    sales = model_documents(kind, tmp_path, data_source=DS)["sales"]
    assert [r for r in sales.get("relationships") or [] if r.get("name") == "tier_at_sale"] == []
    payload = slayer_entry(sales)
    assert payload is not None
    assert payload["version"] == 5
    [declared] = [d for d in payload["relationships"] if d["relationship"].get("name") == "tier_at_sale"]
    assert declared["relationship"]["condition"] == TIER_AT_SALE
    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert [getattr(r, "condition", None) for r in loaded.relationships] == [TIER_AT_SALE]


# --------------------------------------------------------------------------- #
# A list bound is stored as written, in a version-7 payload
# --------------------------------------------------------------------------- #
async def test_a_list_bound_round_trips_in_a_version_7_payload(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path, data_source=DS)
    levels = levels_dataset(relationships=[])
    await storage.save_dataset(levels)
    payload = slayer_entry(stored_dataset(kind, tmp_path, "levels", data_source=DS))
    assert payload is not None
    assert payload["version"] == 7
    [key] = payload["range_keys"]
    assert {k: key[k] for k in ("key", "start", "end")} == POINT_KEY
    assert_ossie_valid(kind, tmp_path)
    loaded = await reopen(kind, tmp_path).get_dataset("levels", data_source=DS)
    assert loaded is not None
    assert loaded.model_dump()["range_keys"] == levels.model_dump()["range_keys"]
    assert [f.model_dump() for f in loaded.fields] == [f.model_dump() for f in levels.fields]


async def test_a_range_key_of_single_fields_keeps_its_version_5_text(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path, data_source=DS)
    await storage.save_dataset(tier_history())
    before = texts(kind, tmp_path, data_source=DS)
    fresh = reopen(kind, tmp_path)
    loaded = await fresh.get_dataset("tier_history", data_source=DS)
    assert loaded is not None
    await fresh.save_dataset(loaded)
    assert texts(kind, tmp_path, data_source=DS) == before
    payload = slayer_entry(stored_dataset(kind, tmp_path, "tier_history", data_source=DS))
    assert payload is not None
    [key] = payload["range_keys"]
    assert (payload["version"], key["start"], key["end"]) == (5, "valid_from", "valid_to")


def test_a_version_5_payload_is_written_back_as_it_was_stored() -> None:
    written = {"version": 5, "entity": "tier_history", "kind": "dataset", "range_keys": [RANGE_KEY]}
    assert ext.decode(written).minimal() == written


def test_a_version_7_payload_reads_its_list_bounds() -> None:
    payload = ext.decode({"version": 7, "entity": "levels", "kind": "dataset", "range_keys": [POINT_KEY]})
    assert isinstance(payload, ext.DatasetPayload)
    assert payload.written_version == 7
    [key] = getattr(payload, "range_keys")
    assert (key.start, key.end) == (["date", "seq"], ["next_date", "next_seq"])


@pytest.mark.parametrize(("entry", "version"), [(POINT_KEY, 7), (RANGE_KEY, 5),
                                                ({**RANGE_KEY, "start": ["valid_from"]}, 7)],
                         ids=["list bounds", "field names", "a list of one"])
def test_the_least_version_reading_a_range_key(entry: dict[str, Any], version: int) -> None:
    payload = ext.DatasetPayload.model_validate({"entity": "levels", "range_keys": [entry]})
    assert payload.least_version() == version
    assert payload.minimal()["version"] == version


# --------------------------------------------------------------------------- #
# A dataset with neither is unchanged
# --------------------------------------------------------------------------- #
async def test_a_dataset_with_neither_is_saved_byte_for_byte_at_version_4(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path, data_source=DS)
    await storage.save_dataset(tier_history_dataset(with_range_key=False, relationships=[]), _validate=False)
    await storage.save_dataset(orders_dataset(relationships=[rel("tier_history", pairs=[("customer_id", "customer_id")],
                                                                 name="history")], hidden=True), _validate=False)
    before = texts(kind, tmp_path, data_source=DS)
    fresh = reopen(kind, tmp_path)
    for name in ("tier_history", "orders"):
        loaded = await fresh.get_dataset(name, data_source=DS)
        assert loaded is not None
        await fresh.save_dataset(loaded, _validate=False)
    assert texts(kind, tmp_path, data_source=DS) == before
    payload = slayer_entry(stored_dataset(kind, tmp_path, "orders", data_source=DS))
    assert payload is not None
    assert payload["version"] == 4


# --------------------------------------------------------------------------- #
# A condition is added to, then removed from, a stored relationship
# --------------------------------------------------------------------------- #
async def test_a_condition_moves_a_relationship_out_of_core_and_back(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path, data_source=DS)
    await storage.save_dataset(tier_history())
    await storage.save_dataset(orders_dataset(relationships=[plain_tier_at_sale()]))
    assert "tier_at_sale" in core_relationship_names(kind, tmp_path)
    assert "tier_at_sale" not in held_names(kind, tmp_path, "orders")

    await storage.save_dataset(orders_dataset(relationships=[with_condition(plain_tier_at_sale(), TIER_AT_SALE)]))
    assert "tier_at_sale" not in core_relationship_names(kind, tmp_path)
    assert held_names(kind, tmp_path, "orders") == ["tier_at_sale"]

    await storage.save_dataset(orders_dataset(relationships=[plain_tier_at_sale()]))
    assert "tier_at_sale" in core_relationship_names(kind, tmp_path)
    assert "tier_at_sale" not in held_names(kind, tmp_path, "orders")
    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert [getattr(r, "condition", None) for r in loaded.relationships] == [None]


# --------------------------------------------------------------------------- #
# Payload versions and the fingerprint
# --------------------------------------------------------------------------- #
def _dumped(relationship: DatasetRelationship) -> dict[str, Any]:
    return relationship.model_dump(mode="json", exclude_none=True)


def test_a_version_4_payload_reads_with_no_condition_and_no_range_key() -> None:
    plain = {"to": "tier_history", "from_columns": ["customer_id"], "to_columns": ["customer_id"], "name": "history"}
    payload = ext.decode({"version": 4, "entity": "orders", "kind": "dataset", "relationships": [plain]})
    assert isinstance(payload, ext.DatasetPayload)
    assert payload.written_version == 4
    assert getattr(payload, "range_keys") == []
    assert [getattr(r, "condition") for r in payload.relationships] == [None]


def test_a_version_5_payload_reads_its_condition_and_range_key() -> None:
    payload = ext.decode({"version": 5, "entity": "tier_history", "kind": "dataset", "range_keys": [RANGE_KEY]})
    assert isinstance(payload, ext.DatasetPayload)
    assert payload.written_version == 5
    [key] = getattr(payload, "range_keys")
    assert (list(key.key), key.start, key.end) == (["customer_id"], "valid_from", "valid_to")
    held = ext.decode({"version": 5, "entity": "orders", "kind": "dataset",
                       "relationships": [_dumped(tier_at_sale())]})
    assert isinstance(held, ext.DatasetPayload)
    assert [getattr(r, "condition") for r in held.relationships] == [TIER_AT_SALE]


def test_a_condition_in_a_saved_querys_extension_writes_version_5() -> None:
    query = {"population": "orders", "dimensions": ["orders.id"],
             "extensions": [{"dataset": "orders", "relationships": [_dumped(tier_at_sale())]}]}
    payload = ext.DatasetPayload(entity="sales", source=ext.SourceStructure(source_queries=[query]))
    assert payload.holds_new_content()
    plain = {**query, "extensions": [{"dataset": "orders", "relationships": [_dumped(plain_tier_at_sale())]}]}
    assert not ext.DatasetPayload(entity="sales", source=ext.SourceStructure(source_queries=[plain])).holds_new_content()


def test_the_fingerprint_covers_the_condition() -> None:
    def fingerprint(condition: str) -> str:
        payload = ext.decode({"version": 5, "entity": "orders", "kind": "dataset",
                              "relationships": [_dumped(tier_at_sale(condition))]})
        return ext.fingerprint(payload, ossie=["orders"])

    assert fingerprint(TIER_AT_SALE) != fingerprint(TIER_AT_SALE.replace(">=", ">"))


def test_the_fingerprint_covers_a_range_key() -> None:
    def fingerprint(entry: dict[str, Any]) -> str:
        payload = ext.decode({"version": 5, "entity": "tier_history", "kind": "dataset", "range_keys": [entry]})
        return ext.fingerprint(payload, ossie=["tier_history"])

    assert fingerprint(RANGE_KEY) != fingerprint({**RANGE_KEY, "contiguous": True})
