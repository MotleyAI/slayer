"""A store written by 2.1.0 spells an expression's dialect entries ``dialects``; it loads as ``nonportable_dialects``.

Specs: models/stored-upgrade › Stored dialects keys are renamed; models/semantic-model-documents › Only Ossie's current
document shape is accepted natively (The earlier dialects key still loads), › The native validity check agrees with
upstream's validator (A released document with a tightened construct is unloadable).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.semantic_model import OSSIE_VERSION
from slayer.storage import migrations
from slayer.storage.migrations import CURRENT_VERSIONS
from tests import _dev2547_stored_upgrade as fx
from tests._deprecated_input_helpers import recorded
from tests._dev2175_fixtures import dumped_field, entry

STORES = pytest.mark.parametrize("backend", fx.BACKENDS)
DOUBLED = [entry("DUCKDB", "amount * 2")]
#: ``ledger``'s ``doubled`` field as stored, and the same field carrying both keys.
_OLD_KEY = "      dialects:\n      - dialect: DUCKDB\n        expression: amount * 2\n"
_BOTH_KEYS = _OLD_KEY + _OLD_KEY.replace("dialects:", "nonportable_dialects:")


def test_the_versions_this_change_introduces() -> None:
    # SlayerModel 33 renames derived names; 34 is this change's; 35 is ``ARRAY_AGG``'s; 36 quotes names; 37 types Spark
    # TIMESTAMP fields DateTimeTz.
    assert (ext.PAYLOAD_VERSION, CURRENT_VERSIONS["SlayerModel"]) == (4, 37)


def test_a_dataset_stored_after_the_derived_names_step_is_respelled() -> None:
    """A v33 dataset (derived names renamed, ``dialects`` still written) still has its dialects key respelled."""
    stored = {"version": 33, "name": "ledger", "data_source": "shop", "sql_table": "ledger",
              "fields": [{"name": "doubled", "expression": {"dialects": [{"dialect": "DUCKDB",
                                                                           "expression": "amount * 2"}]}}]}
    upgraded = migrations.migrate("SlayerModel", migrations.stamp_stored(stored))
    assert upgraded["version"] == CURRENT_VERSIONS["SlayerModel"]
    assert upgraded["fields"][0]["expression"] == {
        "nonportable_dialects": [{"dialect": "DUCKDB", "expression": "amount * 2"}]}


def _keys(value: Any) -> set[str]:
    """Every mapping key in ``value``, at any depth."""
    if isinstance(value, dict):
        return set(value) | {k for v in value.values() for k in _keys(v)}
    if isinstance(value, list):
        return {k for v in value for k in _keys(v)}
    return set()


def _names_the_document(payloads: list[Any], *, name: str) -> None:
    """Exactly one upgrade warning names ``name`` and the command that persists the upgrade."""
    found = [p for p in payloads if p.name == name]
    assert len(found) == 1, payloads
    assert name in found[0].human_message()
    assert "slayer storage upgrade" in found[0].human_message()


# --------------------------------------------------------------------------- #
# Stored dialects keys are renamed
# --------------------------------------------------------------------------- #
@STORES
async def test_a_stored_dataset(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A stored dataset."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.dataset_text(tmp_path, backend=backend, data_source="shop", name="items")
        with recorded() as caught:
            loaded = await storage.get_dataset("items", data_source="shop")
        assert loaded is not None
        assert dumped_field(loaded, "doubled")["expression"] == {"nonportable_dialects": DOUBLED}
        _names_the_document(fx.upgrade_warnings(caught, data_source="shop"), name="items")
        assert fx.future_warnings(caught) == []
        assert fx.dataset_text(tmp_path, backend=backend, data_source="shop", name="items") == before
        assert await fx.recorded_rows(storage, "dataset_dialect_field") == fx.released_rows("dataset_dialect_field")


@STORES
async def test_a_stored_semantic_model_document(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A stored semantic-model document."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        assert "dialect: SNOWFLAKE\n        expression: amount::NUMBER" in before
        with recorded() as caught:
            datasets = await fx.load(storage, data_source="shop")
        assert {"orders", "customers"} <= set(datasets)
        _names_the_document(fx.upgrade_warnings(caught, data_source="shop"), name="ledger")
        assert fx.future_warnings(caught) == []
        assert fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger") == before
        key = "document_sql_and_dialect_field"
        assert await fx.recorded_rows(storage, key) == fx.released_rows(key)


@STORES
async def test_the_upgrade_persists_the_new_key(tmp_path: Path, backend: str) -> None:
    """Spec scenario: The upgrade persists the new key."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        result = await fx.run_upgrade(storage, data_source="shop")
        assert result.code == 0, result
        items = fx.dataset_document(tmp_path, backend=backend, data_source="shop", name="items")
        [doubled] = [f for f in items["dataset"]["fields"] if f["name"] == "doubled"]
        assert doubled["expression"] == {"nonportable_dialects": DOUBLED}
        assert items["version"] == OSSIE_VERSION
        after = fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        assert after == before.replace("dialects:", "nonportable_dialects:")
        assert after != before
        reopened = fx.reopen(tmp_path, backend=backend)
        with recorded() as caught:
            datasets = await fx.load(reopened, data_source="shop")
        assert {"items", "orders", "customers"} <= set(datasets)
        assert fx.upgrade_warnings(caught, data_source="shop") == []
        for key in ("dataset_dialect_field", "document_dialect_field"):
            assert await fx.recorded_rows(reopened, key) == fx.released_rows(key)


def _names_both_keys(cause: str) -> None:
    """The failure states the two spellings together, not that either key is unknown."""
    assert "nonportable_dialects" in cause
    assert "dialects" in cause.replace("nonportable_dialects", "")
    assert "unknown key" not in cause
    assert "Extra inputs are not permitted" not in cause


@STORES
async def test_a_stored_document_expression_carrying_both_keys_is_unloadable(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        text = fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        assert text.count(_OLD_KEY) == 1
        fx.write_document_text(tmp_path, backend=backend, data_source="shop", name="ledger",
                               text=text.replace(_OLD_KEY, _BOTH_KEYS))
        loaded, failures = await storage.load_datasets(data_source="shop")
        assert {d.name for d in loaded} == {"items"}
        [failure] = failures
        assert (failure.kind, failure.name) == ("semantic_model", "ledger")
        _names_both_keys(failure.cause_text)


@STORES
async def test_a_stored_dataset_expression_carrying_both_keys_is_unloadable(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        doc = fx.stored_dataset(tmp_path, backend=backend, data_source="shop", name="items")
        [doubled] = [f for f in doc["fields"] if f["name"] == "doubled"]
        doubled["expression"]["nonportable_dialects"] = doubled["expression"]["dialects"]
        fx.write_stored_dataset(tmp_path, backend=backend, data_source="shop", doc=doc)
        loaded, failures = await storage.load_datasets(data_source="shop")
        assert {d.name for d in loaded} == {"orders", "customers"}
        [failure] = failures
        assert (failure.kind, failure.name) == ("dataset", "items")
        _names_both_keys(failure.cause_text)


@STORES
async def test_the_key_inside_a_slayer_payload_is_read(tmp_path: Path, backend: str) -> None:
    """The metric's ``SLAYER`` payload repeats its expression with the old key; it still matches and restores."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="payload", name="labelled")
        with recorded() as caught:
            orders = (await fx.load(storage, data_source="payload"))["orders"]
        [metric] = [m for m in orders.metrics if m.name == "labelled_total"]
        assert metric.label == "Total"
        assert orders.extension_notes == []
        assert metric.model_dump(mode="json", exclude_none=True)["expression"] == {
            "sql": "SUM(amount)", "nonportable_dialects": [entry("SNOWFLAKE", "SUM(amount)::NUMBER")]}
        _names_the_document(fx.upgrade_warnings(caught, data_source="payload"), name="labelled")
        assert fx.future_warnings(caught) == []
        assert fx.document_text(tmp_path, backend=backend, data_source="payload", name="labelled") == before
        assert await fx.recorded_rows(storage, "payload_dialect_metric") == fx.released_rows("payload_dialect_metric")


@STORES
async def test_the_upgrade_renames_the_key_inside_a_slayer_payload(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        result = await fx.run_upgrade(storage, data_source="payload")
        assert result.code == 0, result
        doc = yaml.safe_load(fx.document_text(tmp_path, backend=backend, data_source="payload", name="labelled"))
        assert "dialects" not in _keys(doc)
        [metric] = [m for m in doc["datasets"][0]["metrics"] if m["name"] == "labelled_total"]
        assert "nonportable_dialects" in metric["expression"]
        assert '"nonportable_dialects"' in fx.slayer_text(metric)
        reopened = fx.reopen(tmp_path, backend=backend)
        with recorded() as caught:
            orders = (await fx.load(reopened, data_source="payload"))["orders"]
        [restored] = [m for m in orders.metrics if m.name == "labelled_total"]
        assert restored.label == "Total"
        assert orders.extension_notes == []
        assert fx.upgrade_warnings(caught, data_source="payload") == []


# --------------------------------------------------------------------------- #
# Semantic-model documents
# --------------------------------------------------------------------------- #
@STORES
async def test_the_earlier_dialects_key_still_loads(tmp_path: Path, backend: str) -> None:
    """Spec scenario: The earlier dialects key still loads."""
    async with fx.store(tmp_path, backend=backend) as storage:
        assert _OLD_KEY in fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        with recorded() as caught:
            orders = (await fx.load(storage, data_source="shop"))["orders"]
            rows = await fx.recorded_rows(storage, "document_dialect_field")
        assert dumped_field(orders, "doubled")["expression"] == {"nonportable_dialects": DOUBLED}
        assert rows == fx.released_rows("document_dialect_field")
        _names_the_document(fx.upgrade_warnings(caught, data_source="shop"), name="ledger")


@STORES
async def test_a_released_document_with_a_tightened_construct_is_unloadable(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A released document with a tightened construct is unloadable."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="casts", name="casting")
        assert "sql: amount::int" in before
        loaded, failures = await storage.load_datasets(data_source="casts")
        assert {d.name for d in loaded} == {"customers", "raw_orders"}
        [failure] = failures
        assert (failure.kind, failure.name) == ("semantic_model", "casting")
        assert "amount_int" in failure.cause_text
        assert "::" in failure.cause_text
        assert "CAST(x AS type)" in failure.cause_text
        assert fx.document_text(tmp_path, backend=backend, data_source="casts", name="casting") == before
