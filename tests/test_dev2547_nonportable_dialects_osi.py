"""``slayer import-osi`` reads the earlier expression key ``dialects``; the export writes ``nonportable_dialects``.

Specs: importers/osi-import › The earlier dialects key keeps importing; importers/osi-export › Each expression form
exports as itself; models/field-expressions › dialects is a deprecated spelling of nonportable_dialects.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.importer import OsiImportResult, import_osi
from slayer.storage.yaml_storage import YAMLStorage
from tests._deprecated_input_helpers import recorded
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2243_fixtures import DS, STORAGES, document_text, field, make_storage
from tests._dev2243_fixtures import dataset as ossie_dataset
from tests._engine_helpers import owned_query_engine
from tests._osi_export_fixtures import DATASOURCE
from tests._osi_export_helpers import Env, export, make_env, same_sql, save
from tests._osi_export_helpers import dataset as exported_dataset
from tests._osi_export_helpers import field as exported_field

NEW = "nonportable_dialects"
OLD = "dialects"
_OLD_KEY = re.compile(r"(?<![\w])dialects(?![\w])")
CURRENT = "0.3.0.dev0"
ORDERS = TableSpec(name="orders", columns=[("order_id", "TEXT"), ("amount", "DOUBLE"), ("qty", "INT")],
                   rows=[("O1", 10.0, 4), ("O2", 30.0, 3)])
RATIO = [{"dialect": "POSTGRES", "expression": "amount / qty"}]
REVENUE = [{"dialect": "ANSI_SQL", "expression": "SUM(orders.amount)"}]
PORTABLE_REVENUE = {"sql": "SUM(orders.amount)"}


def keys_of(node: Any) -> set[str]:
    """Every mapping key anywhere in ``node``."""
    if isinstance(node, dict):
        return set(node) | {k for v in node.values() for k in keys_of(v)}
    if isinstance(node, list):
        return {k for v in node for k in keys_of(v)}
    return set()


def shop(*, ratio: dict[str, Any], revenue: dict[str, Any] = PORTABLE_REVENUE, version: str = CURRENT,
         **root: Any) -> str:
    """Document ``shop``: ``orders`` with the field ``ratio`` and the model-scoped metric ``revenue``."""
    text = document_text(
        name="shop", **root,
        datasets=[ossie_dataset("orders", primary_key=["order_id"], fields=[
            field("order_id"), field("amount", datatype="Float"), field("qty", datatype="Integer"),
            {"name": "ratio", "expression": ratio, "datatype": "Float"}])],
        metrics=[{"name": "revenue", "expression": revenue}],
    )
    return text.replace(f"version: {CURRENT}", f"version: '{version}'", 1)


@contextlib.asynccontextmanager
async def seeded(base: Path, *, kind: str = "yaml") -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over a DuckDB holding ``orders(order_id, amount, qty)``."""
    base.mkdir(parents=True, exist_ok=True)
    db = base / "seed.duckdb"
    seed_backend("duckdb", str(db), [ORDERS])
    config = DatasourceConfig(name=DS, type="duckdb", database=str(db))
    async with owned_query_engine(storage=make_storage(kind, base), datasources=[config]) as engine:
        yield engine


async def run_import(engine: SlayerQueryEngine, base: Path, text: str, *, file: str = "shop.yaml") -> OsiImportResult:
    path = base / "in" / file
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return await import_osi(storage=engine.storage, path=path, data_source=DS, engine=engine)


async def stored_doc(engine: SlayerQueryEngine, name: str = "shop") -> dict[str, Any]:
    text = await engine.storage.get_semantic_model_text(name, DS)
    assert text is not None, f"document {name!r} not stored"
    return yaml.safe_load(text)


def expression_of(doc: dict[str, Any], *, field_name: str | None = None, metric_name: str | None = None) -> Any:
    if metric_name is not None:
        [found] = [m for m in doc["metrics"] if m["name"] == metric_name]
        return found["expression"]
    [found] = [f for f in doc["datasets"][0]["fields"] if f["name"] == field_name]
    return found["expression"]


async def total(engine: SlayerQueryEngine, metric: str) -> float:
    [row] = (await engine.execute({"population": "orders", "metrics": [{"metric": metric, "alias": "v"}]})).data
    return float(row["v"])


# ── import ────────────────────────────────────────────────────────────────

class TestTheEarlierKeyImports:
    @pytest.mark.parametrize("kind", STORAGES)
    async def test_a_2_1_export_restores(self, tmp_path: Path, kind: str) -> None:
        async with seeded(tmp_path, kind=kind) as engine:
            result = await run_import(engine, tmp_path, shop(ratio={OLD: RATIO}))
            assert (result.stored, result.refused) == (["shop"], [])
            doc = await stored_doc(engine)
            assert expression_of(doc, field_name="ratio") == {NEW: RATIO}
            assert OLD not in keys_of(doc)
            assert await total(engine, "sum(orders.ratio)") == pytest.approx(12.5)
            [entry] = result.entries
            assert entry.document == "shop"

    async def test_one_entry_for_a_document_using_it_twice(self, tmp_path: Path) -> None:
        async with seeded(tmp_path) as engine:
            result = await run_import(engine, tmp_path, shop(ratio={OLD: RATIO}, revenue={OLD: REVENUE}))
            assert (result.stored, result.refused) == (["shop"], [])
            doc = await stored_doc(engine)
            assert expression_of(doc, field_name="ratio") == {NEW: RATIO}
            assert expression_of(doc, metric_name="revenue") == {NEW: REVENUE}
            assert OLD not in keys_of(doc)
            assert await total(engine, "revenue") == pytest.approx(40.0)
            [entry] = result.entries
            assert entry.document == "shop"

    @pytest.mark.parametrize("version", ["0.2.0.dev0", "0.1.1"])
    async def test_an_earlier_version_adds_one_entry(self, tmp_path: Path, version: str) -> None:
        async with seeded(tmp_path / "portable") as engine:
            baseline = await run_import(engine, tmp_path / "portable", shop(ratio={"sql": "amount / qty"},
                                                                            version=version))
            assert baseline.stored == ["shop"]
        async with seeded(tmp_path / "earlier") as engine:
            result = await run_import(engine, tmp_path / "earlier", shop(ratio={OLD: RATIO}, version=version))
            assert (result.stored, result.refused) == (["shop"], [])
            doc = await stored_doc(engine)
            assert doc["version"] == CURRENT
            assert expression_of(doc, field_name="ratio") == {NEW: RATIO}
            assert OLD not in keys_of(doc)
            assert await total(engine, "sum(orders.ratio)") == pytest.approx(12.5)
        assert len(result.entries) == len(baseline.entries) + 1

    async def test_a_legacy_wrapper_is_respelled(self, tmp_path: Path) -> None:
        wrapper = {"version": "0.2.0.dev0", "semantic_model": [{"name": "shop", "datasets": [{
            "name": "orders", "source": "orders", "primary_key": ["order_id"], "fields": [
                {"name": "order_id", "expression": {OLD: [{"dialect": "ANSI_SQL", "expression": "order_id"}]}},
                {"name": "amount", "expression": {OLD: [{"dialect": "ANSI_SQL", "expression": "amount"}]}},
                {"name": "ratio", "expression": {OLD: RATIO}}]}],
            "metrics": [{"name": "revenue", "expression": {OLD: [
                {"dialect": "ANSI_SQL", "expression": "SUM(amount)"}]}}]}]}
        async with seeded(tmp_path) as engine:
            result = await run_import(engine, tmp_path, yaml.safe_dump(wrapper, sort_keys=False))
            assert (result.stored, result.refused) == (["shop"], [])
            doc = await stored_doc(engine)
            assert expression_of(doc, field_name="ratio") == {NEW: RATIO}
            assert OLD not in keys_of(doc)
            assert await total(engine, "sum(orders.ratio)") == pytest.approx(12.5)
            assert await total(engine, "revenue") == pytest.approx(40.0)

    async def test_both_keys_on_one_expression(self, tmp_path: Path) -> None:
        both = {OLD: REVENUE, NEW: REVENUE}
        async with seeded(tmp_path) as engine:
            result = await run_import(engine, tmp_path, shop(ratio={"sql": "amount / qty"}, revenue=both))
            assert result.stored == []
            [refusal] = result.refused
            reasons = "\n".join(refusal.reasons)
            assert "revenue" in reasons
            assert _OLD_KEY.search(reasons), reasons
            assert NEW in reasons
            assert await engine.storage.list_semantic_models(DS) == []

    async def test_the_new_key_imports_verbatim(self, tmp_path: Path) -> None:
        text = shop(ratio={NEW: RATIO}, revenue={NEW: REVENUE})
        async with seeded(tmp_path) as engine:
            result = await run_import(engine, tmp_path, text)
            assert (result.stored, result.refused, result.entries) == (["shop"], [], [])
            assert await engine.storage.get_semantic_model_text("shop", DS) == text
            assert await total(engine, "sum(orders.ratio)") == pytest.approx(12.5)
            assert await total(engine, "revenue") == pytest.approx(40.0)


async def test_the_root_level_declaration_is_another_key(tmp_path: Path) -> None:
    """An earlier document shape's root ``dialects`` list is dropped as before, with no entry for the expression key."""
    async with seeded(tmp_path / "plain") as engine:
        plain = await run_import(engine, tmp_path / "plain", shop(ratio={"sql": "amount / qty"}, version="0.1.1"))
    async with seeded(tmp_path / "declared") as engine:
        with recorded() as caught:
            declared = await run_import(engine, tmp_path / "declared", shop(
                ratio={"sql": "amount / qty"}, version="0.1.1", dialects=["ANSI_SQL"]))
        assert (declared.stored, declared.refused) == (["shop"], [])
        doc = await stored_doc(engine)
        assert OLD not in doc
        assert NEW not in keys_of(doc)
        assert await total(engine, "sum(orders.ratio)") == pytest.approx(12.5)
    assert [w for w in caught if issubclass(w.category, FutureWarning)] == []
    assert len(declared.entries) == len(plain.entries) + 1


# ── export ────────────────────────────────────────────────────────────────

def _orders(*fields: dict[str, Any]) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "orders", "sql_table": "orders", "data_source": DATASOURCE,
        "fields": [{"name": "id", "expression": "o_orderkey", "datatype": "Integer", "primary_key": True}, *fields]})


async def _postgres_export(base: Path, *fields: dict[str, Any]) -> dict[str, Any]:
    """The exported ``orders`` of a Postgres datasource that is never connected to."""
    store = base / "store"
    storage = YAMLStorage(base_dir=str(store))
    await storage.save_datasource(DatasourceConfig(name=DATASOURCE, type="postgres", host="127.0.0.1", port=1,
                                                   database="none"))
    await storage.save_dataset(_orders(*fields), _validate=False)
    result = await export(Env(db=base / "unused", store=store, dialect="postgres"))
    return exported_dataset(result.document, "orders")


class TestExportedKey:
    async def test_portable_expression(self, tmp_path: Path) -> None:
        env = await make_env(tmp_path)
        await save(env, _orders({"name": "price"}, {"name": "quantity", "datatype": "Integer"},
                                {"name": "gross", "expression": "price * quantity"}))
        gross = exported_field(exported_dataset((await export(env)).document, "orders"), "gross")
        assert gross is not None
        assert gross["expression"] == {"sql": "price * quantity"}

    async def test_dialect_only_expression(self, tmp_path: Path) -> None:
        part = {"name": "part", "datatype": "Float", "expression": {NEW: RATIO}}
        exported = exported_field(await _postgres_export(tmp_path, {"name": "amount"}, {"name": "qty"}, part), "part")
        assert exported is not None
        assert exported["expression"] == {NEW: [{"dialect": "POSTGRES", "expression": "amount / qty"}]}

    async def test_a_portable_field_over_a_dialect_field(self, tmp_path: Path) -> None:
        part = {"name": "part", "datatype": "Float", "expression": {NEW: RATIO}}
        ratio = {"name": "ratio", "datatype": "Float", "expression": "orders.part * 2"}
        exported = exported_field(
            await _postgres_export(tmp_path, {"name": "amount"}, {"name": "qty"}, part, ratio), "ratio")
        assert exported is not None
        assert "sql" not in exported["expression"]
        [entry] = exported["expression"][NEW]
        assert entry["dialect"] == "POSTGRES"
        assert same_sql(entry["expression"], "(amount / qty) * 2", read_dialect="postgres")

    async def test_a_dataset_given_with_the_old_key_exports_the_new_one(self, tmp_path: Path) -> None:
        env = await make_env(tmp_path)
        with recorded():
            model = _orders({"name": "amount"}, {"name": "quantity", "datatype": "Integer"},
                            {"name": "per_unit", "expression": {OLD: [
                                {"dialect": "DUCKDB", "expression": "amount / quantity"}]}})
            await save(env, model)
        document = (await export(env)).document
        per_unit = exported_field(exported_dataset(document, "orders"), "per_unit")
        assert per_unit is not None
        assert per_unit["expression"] == {NEW: [{"dialect": "DUCKDB", "expression": "amount / quantity"}]}
        assert OLD not in keys_of(document)
