"""Spec: models/composite-datasets › Stored composites stay valid."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.errors import StoredDependentBreakError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.service import InspectService
from slayer.storage.dependents import StoredDependentUnresolvedWarning
from tests._composite_shop import (
    SHOP_DS, UNRESOLVED_ERROR, Backend, composite, customer_def, error, order_desk_def, plain_datasets,
    plain_definitions, sales_def, shop_engine, shop_fixtures, shop_provider,
)
from tests._dev2243_fixtures import store_document
from tests._slayer_sql_fixtures import assert_rows
from tests._stored_format_fixtures import STORAGES, make_storage

backend, shop = shop_fixtures()

CUSTOMER_MEMBERS = ("profiles", "acquisition", "delivery")


def _names(text: str, name: str) -> bool:
    return re.search(rf"\b{re.escape(name)}\b", text) is not None


async def _stored(engine: SlayerQueryEngine, name: str) -> SlayerDataset:
    found = await engine.storage.get_dataset(name, data_source=SHOP_DS)
    assert found is not None, f"{name} is not stored"
    return found


def _field_names(dataset: SlayerDataset) -> list[str]:
    return [f.name for f in dataset.fields]


def _without_field(dataset: SlayerDataset, name: str) -> SlayerDataset:
    return dataset.model_copy(update={"fields": [f for f in dataset.fields if f.name != name]})


def _composite_part(dataset: SlayerDataset) -> dict[str, Any]:
    return dataset.model_dump(mode="json", exclude_none=True, by_alias=True)["composite"]


def _member_aliases(dataset: SlayerDataset) -> list[str]:
    return [m.get("alias", m.get("dataset")) for m in _composite_part(dataset)["members"]]


def _distinct_returns() -> dict[str, Any]:
    """``returns`` with field names distinct from ``orders``'."""
    out = plain_definitions()["returns"]
    out.update(fields=[{"name": "return_id", "expression": "id", "datatype": "Integer"},
                       {"name": "returner_id", "expression": "customer_id", "datatype": "Integer"},
                       {"name": "refund", "expression": "amount", "datatype": "Decimal"},
                       {"name": "return_date", "datatype": "Date"},
                       {"name": "processed_at", "datatype": "Date"}],
               primary_key=["return_id"], relationships=[],
               metrics=[{"name": "return_amount", "expression": "sum(refund)"}])
    return out


def _flat_def() -> dict[str, Any]:
    """A ``shared`` composite flattening every field of ``orders`` and ``returns``."""
    return {"name": "flat", "data_source": SHOP_DS,
            "composite": {"shared": [{"name": "date", "time": True}], "members": [
                {"dataset": "orders", "on": {"date": "order_date"}, "fields": ["*"], "flatten": True},
                {"dataset": "returns", "on": {"date": "processed_at"}, "fields": ["*"], "flatten": True}]}}


def _composite_first(document: dict[str, Any]) -> str:
    """``document`` cut to ``customer`` and its members, ``customer`` written first."""
    by_name = {d["name"]: d for d in document["datasets"]}
    kept = [by_name["customer"], *(by_name[n] for n in CUSTOMER_MEMBERS)]
    out = {k: v for k, v in document.items() if k not in ("relationships", "metrics")}
    out.update(name="customer_doc", datasets=kept)
    return yaml.safe_dump(out, sort_keys=False)


# --------------------------------------------------------------------------- #
# Explicit changes are refused
# --------------------------------------------------------------------------- #
async def test_deleting_a_member_is_refused_naming_the_composite(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        with pytest.raises(StoredDependentBreakError) as info:
            await engine.storage.delete_dataset("delivery", data_source=SHOP_DS)
        assert _names(str(info.value), "customer"), str(info.value)
        await _stored(engine, "delivery")
        assert _member_aliases(await _stored(engine, "customer")) == list(CUSTOMER_MEMBERS)


async def test_removing_a_bound_field_is_refused_naming_the_composite_and_the_field(
        backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[sales_def()]) as engine:
        returns = await _stored(engine, "returns")
        edited_returns = _without_field(returns, "processed_at")
        with pytest.raises(StoredDependentBreakError) as info:
            await engine.storage.save_dataset(edited_returns)
        text = str(info.value)
        assert _names(text, "sales"), text
        assert "processed_at" in text
        assert "processed_at" in _field_names(await _stored(engine, "returns"))


async def test_a_new_field_that_collides_in_a_flattening_composite_is_refused(
        backend: Backend, tmp_path: Path) -> None:
    datasets = plain_datasets(returns=_distinct_returns())
    async with shop_engine(backend, tmp_path, composites=[_flat_def()], datasets=datasets) as engine:
        await _stored(engine, "flat")
        returns = await _stored(engine, "returns")
        payer = DatasetField.model_validate({"name": "payer_id", "expression": "customer_id", "datatype": "Integer"})
        grown = returns.model_copy(update={"fields": [*returns.fields, payer]})
        with pytest.raises(StoredDependentBreakError) as info:
            await engine.storage.save_dataset(grown)
        text = str(info.value)
        assert _names(text, "flat"), text
        assert "payer_id" in text
        assert "payer_id" not in _field_names(await _stored(engine, "returns"))


@pytest.mark.parametrize("name", ["customer", "sales", "order_desk"])
async def test_deleting_a_composite_nothing_reads_is_allowed(backend: Backend, tmp_path: Path, name: str) -> None:
    async with shop_engine(backend, tmp_path) as engine:
        assert await engine.storage.delete_dataset(name, data_source=SHOP_DS) is True
        assert await engine.storage.get_dataset(name, data_source=SHOP_DS) is None
        listed = await engine.storage.list_datasets(SHOP_DS)
        assert set(plain_definitions()) <= set(listed)



async def test_deleting_a_composite_another_composite_reads_is_refused(backend: Backend, tmp_path: Path) -> None:
    sales = sales_def()
    sales["composite"]["shared"][1]["to"] = "customer"
    async with shop_engine(backend, tmp_path, composites=[customer_def(), sales]) as engine:
        with pytest.raises(StoredDependentBreakError) as info:
            await engine.storage.delete_dataset("customer", data_source=SHOP_DS)
        assert _names(str(info.value), "sales"), str(info.value)
        await _stored(engine, "customer")

# --------------------------------------------------------------------------- #
# A save of several datasets is judged on the state it leaves
# --------------------------------------------------------------------------- #
async def test_a_batch_save_with_the_composite_before_its_members_saves(backend: Backend, tmp_path: Path) -> None:
    others = [d for d in plain_datasets() if d.name not in CUSTOMER_MEMBERS]
    members = [d for d in plain_datasets() if d.name in CUSTOMER_MEMBERS]
    async with shop_engine(backend, tmp_path, composites=[], datasets=others) as engine:
        failures = await engine.storage.save_datasets([composite(customer_def()), *members])
        assert failures == []
        assert _composite_part(await _stored(engine, "customer"))["key"] == ["id"]
        assert_rows(await engine.execute({"population": "customer", "metrics": ["count(customer.*)"]}), [(5,)],
                    backend=backend)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_batch_into_a_new_datasource_saves_the_composite_with_its_members(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind=kind, base=tmp_path)
    failures = await storage.save_datasets([composite(order_desk_def()), *plain_datasets()])
    assert failures == []
    assert (await storage.get_dataset("order_desk", data_source=SHOP_DS)) is not None


async def test_a_document_holding_the_composite_before_its_members_saves(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path / "written", composites=[customer_def()]) as engine:
        found = await engine.storage.semantic_model_document(SHOP_DS, SHOP_DS)
    assert found is not None
    text = _composite_first(found[1])
    async with shop_engine(backend, tmp_path / "read", composites=[], datasets=[]) as engine:
        await store_document(engine.storage, text, data_source=SHOP_DS)
        customer = await _stored(engine, "customer")
        assert _composite_part(customer)["key"] == ["id"]
        assert _member_aliases(customer) == list(CUSTOMER_MEMBERS)
        assert_rows(await engine.execute({"population": "customer", "metrics": ["count(customer.*)"]}), [(5,)],
                    backend=backend)


# --------------------------------------------------------------------------- #
# A change that follows the database applies, warns, and leaves the composite unresolved
# --------------------------------------------------------------------------- #
async def test_drift_removing_a_bound_column_applies_and_leaves_the_composite_unresolved(
        backend: Backend, tmp_path: Path) -> None:
    provider = shop_provider(backend, tmp_path)
    async with shop_engine(backend, tmp_path, composites=[sales_def(), order_desk_def()], provider=provider):
        pass
    provider.run(["ALTER TABLE returns DROP COLUMN processed_at"])
    async with shop_engine(backend, tmp_path, composites=[], datasets=[], provider=provider) as engine:
        entries = await engine.validate_datasets(data_source=SHOP_DS)
        with pytest.warns(StoredDependentUnresolvedWarning, match=r"\bsales\b") as caught:
            result = await engine.apply_drift_deletes(entries)
        assert result.errors == []
        assert any("processed_at" in str(w.message) for w in caught)
        assert "processed_at" not in _field_names(await _stored(engine, "returns"))

        assert "sales" in await engine.storage.list_datasets(SHOP_DS)
        inspected = await InspectService(storage=engine.storage, engine=engine).inspect(
            reference="sales", entity_type="dataset")
        assert "unresolved" in inspected.lower()
        assert "processed_at" in inspected
        listing = await InspectService(storage=engine.storage, engine=engine).inspect(
            reference=None, entity_type="dataset")
        assert _names(listing, "sales")
        assert "unresolved" in listing.lower()

        with pytest.raises(error(UNRESOLVED_ERROR)) as info:
            await engine.execute({"population": "sales", "metrics": ["count(sales.*)"]})
        assert _names(str(info.value), "sales")
        assert "processed_at" in str(info.value)
        # A composite the drift does not touch still reads.
        assert_rows(await engine.execute({"population": "order_desk", "metrics": ["count(order_desk.*)"]}),
                    [(3,)], backend=backend)
