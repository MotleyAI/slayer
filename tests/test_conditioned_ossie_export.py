"""A conditioned relationship and a range key export only in the ``SLAYER`` extension (spec: importers/osi-export ›
Conditioned relationships and range keys export only in the SLAYER extension)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from slayer.osi.exporter import OsiExportResult
from tests._conditioned_fixtures import (
    TIER_AT_SALE,
    customers_dataset,
    orders_dataset,
    tier_at_sale,
    tier_history_dataset,
    to_customer,
)
from tests._osi_export_helpers import (
    Env,
    dataset,
    entities,
    export_datasets,
    make_env,
    mentions,
    payload,
    reimport,
    relationships,
    slayer_entries,
    stored,
    validate,
)
from tests._point_fixtures import spans_dataset

DDL = [
    "CREATE TABLE orders (id INTEGER, customer_id INTEGER, account_id INTEGER, order_date DATE, amount DOUBLE)",
    "CREATE TABLE customers (id INTEGER, name VARCHAR)",
    "CREATE TABLE tier_history (customer_id INTEGER, tier VARCHAR, valid_from DATE, valid_to DATE)",
]
RANGE_KEY = {"key": ["customer_id"], "start": "valid_from", "end": "valid_to"}


@pytest.fixture
async def env(tmp_path: Path) -> Env:
    return await make_env(tmp_path, statements=DDL)


async def exported(env: Env, *, extensions: bool) -> OsiExportResult:
    return await export_datasets(env, customers_dataset(relationships=[]), tier_history_dataset(),
                                 orders_dataset(relationships=[tier_at_sale(), to_customer("buyer")]), extensions=extensions)


def into_history(document: dict[str, Any]) -> list[dict[str, Any]]:
    return [r for r in relationships(document) if r["from"] == "orders" and r["to"] == "tier_history"]


def range_key_of(entry: dict[str, Any]) -> list[dict[str, Any]]:
    return [{k: key[k] for k in ("key", "start", "end")} for key in entry.get("range_keys") or []]


def range_key_entries(result: OsiExportResult) -> list[Any]:
    """Report entries about the range key: naming ``tier_history`` and its bounds, not ``tier_at_sale``."""
    return [e for e in result.entries if "tier_at_sale" not in e.message
            and (e.dataset_name == "tier_history" or "tier_history" in e.message)
            and "valid_from" in e.message and "valid_to" in e.message]


async def test_export_with_extensions_carries_both_in_the_slayer_entries(env: Env) -> None:
    result = await exported(env, extensions=True)
    document = result.document
    validate(document)
    assert into_history(document) == []
    held = payload(dataset(document, "orders"))["relationships"]
    [relationship] = [r for r in held if r.get("name") == "tier_at_sale"]
    assert relationship["condition"] == TIER_AT_SALE
    assert range_key_of(payload(dataset(document, "tier_history"))) == [RANGE_KEY]
    [entry] = mentions(result, "tier_at_sale")
    assert entry.severity == "info", entry
    assert "order_date" in entry.message, entry
    assert range_key_entries(result) == []


async def test_reimporting_the_export_restores_both(env: Env) -> None:
    result = await exported(env, extensions=True)
    imported, _ = await reimport(env, result.document)
    orders = await stored(imported, "orders")
    history = await stored(imported, "tier_history")
    [relationship] = [r for r in orders.relationships if r.name == "tier_at_sale"]
    assert getattr(relationship, "condition", None) == TIER_AT_SALE
    assert range_key_of(history.model_dump(mode="json")) == [RANGE_KEY]


async def test_export_without_extensions_omits_both_and_reports_each(env: Env) -> None:
    result = await exported(env, extensions=False)
    document = result.document
    validate(document)
    assert into_history(document) == []
    assert all(not slayer_entries(e) for e in entities(document))
    assert mentions(result, "tier_at_sale", severity="dropped")
    assert any("order_date" in e.message for e in mentions(result, "tier_at_sale")), result.entries
    assert range_key_entries(result), result.entries


SPAN_KEY = {"key": ["k"], "start": ["d", "s"], "end": ["e", "es"]}


@pytest.fixture
async def spans_env(tmp_path: Path) -> Env:
    return await make_env(tmp_path, statements=["CREATE TABLE spans (k INTEGER, d DATE, s INTEGER, e DATE, es INTEGER)"])


async def test_a_list_bound_exports_in_the_slayer_entry(spans_env: Env) -> None:
    result = await export_datasets(spans_env, spans_dataset(), extensions=True)
    validate(result.document)
    assert range_key_of(payload(dataset(result.document, "spans"))) == [SPAN_KEY]
    imported, _ = await reimport(spans_env, result.document)
    assert range_key_of((await stored(imported, "spans")).model_dump(mode="json")) == [SPAN_KEY]


async def test_a_list_bound_left_out_of_core_is_reported_naming_its_fields(spans_env: Env) -> None:
    result = await export_datasets(spans_env, spans_dataset(), extensions=False)
    validate(result.document)
    assert [e for e in result.entries
            if all(re.search(rf"\b{name}\b", e.message) for name in ("d", "s", "e", "es"))], result.entries


THROUGH_CONDITION = [{"name": "mixed", "expression": "sum(amount) + count(tier_at_sale.tier)"},
                     {"name": "tiers", "expression": "count(tier_at_sale.tier)"}]


@pytest.mark.parametrize("extensions", [True, False], ids=["extensions", "core only"])
async def test_a_metric_reading_through_a_condition_stays_out_of_core(env: Env, extensions: bool) -> None:
    orders = orders_dataset(relationships=[tier_at_sale(), to_customer("buyer")], metrics=THROUGH_CONDITION)
    result = await export_datasets(env, customers_dataset(relationships=[]), tier_history_dataset(), orders,
                                   extensions=extensions)
    document = result.document
    validate(document)
    core = [m["name"] for m in document.get("metrics") or []]
    core += [m["name"] for d in document["datasets"] for m in d.get("metrics") or []]
    assert not [n for n in core if n in {"mixed", "tiers", "orders_tiers"}], core
    for name in ("mixed", "tiers"):
        [entry] = [e for e in result.entries if e.metric_name == name]
        assert entry.severity == ("info" if extensions else "dropped"), entry
