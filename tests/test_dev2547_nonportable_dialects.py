"""The expression key ``nonportable_dialects`` on fresh input, and its deprecated spelling ``dialects``.

Spec: models/field-expressions › A field is defined by one expression; dialects is a deprecated spelling of
nonportable_dialects.
"""

from __future__ import annotations

import json
import re
import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml
from mcp.server.mcpserver.exceptions import ToolError

from slayer.core.errors import SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetMetric
from slayer.core.warnings import SlayerWarning
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import deprecated_in, errors_in, recorded
from tests._dev2175_fixtures import BACKENDS, by_id, dataset, dumped_field, engine_with, entry, fld, metric_value, orders_doc
from tests._dev2243_fixtures import DS, SALES, STORAGES, document_engine, document_text, field
from tests._dev2243_fixtures import dataset as ossie_dataset

BACKEND = pytest.mark.parametrize("dialect", BACKENDS)
STORAGE = pytest.mark.parametrize("kind", STORAGES)
NEW = "nonportable_dialects"
OLD = "dialects"
_OLD_KEY = re.compile(r"(?<![\w])dialects(?![\w])")

RATIO = [entry("DUCKDB", "amount / 4")]
RATIO_VALUES = [2.5, 5.0, 1.25]
REVENUE = [entry("ANSI_SQL", "SUM(orders.amount)")]
HALF = [entry("DUCKDB", "amount / 2")]


def names_the_rename(text: str) -> bool:
    """``text`` names the old key, the new key and SLayer 3.0."""
    return bool(_OLD_KEY.search(text)) and NEW in text and "3.0" in text


def names_both_keys(text: str) -> bool:
    return bool(_OLD_KEY.search(text)) and NEW in text


def futures(caught: list[warnings.WarningMessage]) -> list[warnings.WarningMessage]:
    return [w for w in caught if issubclass(w.category, FutureWarning)]


def assert_one_future(caught: list[warnings.WarningMessage]) -> None:
    [future] = futures(caught)
    assert names_the_rename(str(future.message)), str(future.message)


def assert_one_payload(notes: list[SlayerWarning]) -> None:
    [warning] = deprecated_in(notes)
    assert names_the_rename(warning.human_message()), warning.human_message()


def deprecation_lines(lines: list[str]) -> list[str]:
    return [line for line in lines if "deprecated" in line]


def assert_one_line(lines: list[str]) -> None:
    [line] = deprecation_lines(lines)
    assert names_the_rename(line), line


def assert_both_keys_refused(exc: BaseException) -> None:
    """``exc`` is, or wraps, a typed SLayer error naming both keys."""
    typed = [e for e in errors_in(exc) if isinstance(e, SlayerError)]
    assert typed, f"expected a SlayerError, got {exc!r}"
    assert any(names_both_keys(str(e)) for e in typed), [str(e) for e in typed]


def typed_refusal(doc: dict[str, Any]) -> str:
    """The message of the typed error refusing dataset ``doc`` for carrying both keys."""
    with pytest.raises(ValueError) as caught:
        dataset(doc)
    assert_both_keys_refused(caught.value)
    return next(str(e) for e in errors_in(caught.value) if isinstance(e, SlayerError) and names_both_keys(str(e)))


async def tool_reply(storage: StorageBackend, tool: str, **arguments: Any) -> str:
    """The MCP ``tool``'s reply, or the text of the tool error it raised."""
    try:
        return await mcp_text(storage, tool, **arguments)
    except ToolError as exc:
        return str(exc)


def keys_of(node: Any) -> set[str]:
    """Every mapping key anywhere in ``node``."""
    if isinstance(node, dict):
        return set(node) | {k for v in node.values() for k in keys_of(v)}
    if isinstance(node, list):
        return {k for v in node for k in keys_of(v)}
    return set()


async def stored_dataset(storage: StorageBackend, name: str = "orders") -> dict[str, Any]:
    """Dataset ``name`` of datasource ``shop`` as its stored dataset document holds it."""
    folder = await storage._read_folder("shop")
    [found] = [d["dataset"] for t in folder.texts.values()
               if isinstance(d := yaml.safe_load(t), dict) and d.get("dataset", {}).get("name") == name]
    return found


async def raw_field(storage: StorageBackend, name: str, *, dataset_name: str = "orders") -> dict[str, Any]:
    """The field ``name`` as the store holds it."""
    [found] = [f for f in (await stored_dataset(storage, dataset_name))["fields"] if f["name"] == name]
    return found


def sales(*, revenue: dict[str, Any], half: dict[str, Any] | None = None) -> str:
    """Document ``sales``: ``orders`` (plus field ``half`` when given) and the model-scoped metric ``gross_revenue``."""
    fields = [field("order_id"), field("customer_id"), field("amount", datatype="Float")]
    if half is not None:
        fields.append({"name": "half", "expression": half, "datatype": "Float"})
    return document_text(datasets=[ossie_dataset("orders", primary_key=["order_id"], fields=fields)],
                         metrics=[{"name": "gross_revenue", "expression": revenue}])


async def stored_document(storage: StorageBackend, name: str = "sales") -> dict[str, Any]:
    text = await storage.get_semantic_model_text(name, data_source=DS)
    assert text is not None
    return yaml.safe_load(text)


def model_metric(doc: dict[str, Any], name: str) -> dict[str, Any]:
    [found] = [m for m in doc["metrics"] if m["name"] == name]
    return found


async def bare_metric(engine: SlayerQueryEngine, name: str) -> float:
    [row] = (await engine.execute({"population": "orders", "metrics": [name]})).data
    return float(row[name])


# ── the new key in fresh input ────────────────────────────────────────────

class TestTheNewKey:
    @BACKEND
    async def test_shorthand_and_object_are_stored_as_written(self, dialect: str) -> None:
        triple = {"sql": "amount * 3", NEW: [entry("SNOWFLAKE", "amount * 3")]}
        doc = orders_doc(fld("amount"), fld("double", "amount * 2"), fld("triple", triple))
        async with engine_with(dialect=dialect, docs=[doc]) as (engine, storage, _):
            stored = await storage.get_dataset("orders")
            assert stored is not None
            assert dumped_field(stored, "double")["expression"] == "amount * 2"
            assert dumped_field(stored, "triple")["expression"] == triple
            assert (await raw_field(storage, "triple"))["expression"] == triple
            assert await by_id(engine, field="double") == [20, 40, 10]
            assert await by_id(engine, field="triple") == [30, 60, 15]

    async def test_a_dataset_metric_is_stored_as_written(self) -> None:
        total = {"sql": "sum(amount)", NEW: [entry("SNOWFLAKE", "SUM(amount)")]}
        doc = orders_doc(fld("amount", datatype="Integer"), metrics=[{"name": "total", "expression": total}])
        async with engine_with(dialect="duckdb", docs=[doc]) as (engine, storage, _):
            assert await metric_value(engine, metric="orders.total") == 35
            stored = await storage.get_dataset("orders")
        assert stored is not None
        [metric] = stored.model_dump(mode="json", exclude_none=True)["metrics"]
        assert metric["expression"] == total

    def test_constructed_in_python(self) -> None:
        with recorded() as caught:
            built = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="amount / 4")])
        assert futures(caught) == []
        assert [(e.dialect, e.expression) for e in built.nonportable_dialects or []] == [("DUCKDB", "amount / 4")]
        assert built.model_dump(exclude_none=True) == {NEW: RATIO}

    async def test_the_dataset_tools_take_it_without_a_warning(self) -> None:
        fields = [{"name": "id", "primary_key": True, "datatype": "Integer"}, fld("ratio", {NEW: RATIO})]
        async with engine_with(dialect="duckdb") as (engine, storage, _):
            with recorded() as caught:
                created = await mcp_text(storage, "create_dataset", name="orders", sql_table="orders",
                                         data_source="shop", fields=fields)
                assert created.startswith("Dataset 'orders' created."), created
                edited = json.loads(await mcp_text(storage, "edit_dataset", dataset_name="orders",
                                                   fields=[fld("quarter", {NEW: RATIO})]))
            assert futures(caught) == []
            assert deprecation_lines(created.splitlines()) == []
            assert deprecation_lines(edited.get("warnings") or []) == []
            assert (await raw_field(storage, "ratio"))["expression"] == {NEW: RATIO}
            assert (await raw_field(storage, "quarter"))["expression"] == {NEW: RATIO}
            assert await by_id(engine, field="quarter") == RATIO_VALUES

    @STORAGE
    async def test_a_document_is_created_with_its_text_kept(self, tmp_path: Path, kind: str) -> None:
        text = sales(revenue={NEW: REVENUE}, half={NEW: HALF})
        notes: list[SlayerWarning] = []
        async with document_engine(kind=kind, documents=(), base=tmp_path) as engine:
            with recorded() as caught:
                await engine.storage.create_semantic_model(data_source=DS, name="sales", content=text,
                                                           warnings_out=notes)
            assert futures(caught) == []
            assert deprecated_in(notes) == []
            assert await engine.storage.get_semantic_model_text("sales", data_source=DS) == text
            assert await bare_metric(engine, "gross_revenue") == 650.0
            assert await metric_value(engine, metric="sum(orders.half)") == 325.0

    @STORAGE
    async def test_a_document_edit_takes_it(self, tmp_path: Path, kind: str) -> None:
        notes: list[SlayerWarning] = []
        async with document_engine(kind=kind, base=tmp_path) as engine:
            with recorded() as caught:
                await engine.storage.edit_semantic_model(
                    "sales", data_source=DS, metrics=[{"name": "gross_revenue", "expression": {NEW: REVENUE}}],
                    warnings_out=notes)
            assert futures(caught) == []
            assert deprecated_in(notes) == []
            added = model_metric(await stored_document(engine.storage), "gross_revenue")
            assert added["expression"] == {NEW: REVENUE}
            assert await bare_metric(engine, "gross_revenue") == 650.0


# ── the deprecated spelling: datasets ─────────────────────────────────────

class TestTheOldKeyOnADataset:
    async def test_a_fresh_dataset_with_the_old_key(self) -> None:
        notes: list[SlayerWarning] = []
        async with engine_with(dialect="duckdb") as (engine, storage, _):
            with recorded() as caught:
                await engine.save_dataset(dataset(orders_doc(fld("ratio", {OLD: RATIO}))), warnings_out=notes)
            stored = await storage.get_dataset("orders")
            assert stored is not None
            assert_one_future(caught)
            assert_one_payload(notes)
            assert dumped_field(stored, "ratio")["expression"] == {NEW: RATIO}
            assert (await raw_field(storage, "ratio"))["expression"] == {NEW: RATIO}
            assert await by_id(engine, field="ratio") == RATIO_VALUES

    async def test_one_warning_for_the_whole_dataset(self) -> None:
        doc = orders_doc(fld("amount", datatype="Integer"), fld("ratio", {OLD: RATIO}), fld("again", {OLD: RATIO}),
                         metrics=[{"name": "total", "expression": {"sql": "sum(amount)",
                                                                   OLD: [entry("SNOWFLAKE", "SUM(amount)")]}}])
        notes: list[SlayerWarning] = []
        async with engine_with(dialect="duckdb") as (engine, storage, _):
            with recorded() as caught:
                await engine.save_dataset(dataset(doc), warnings_out=notes)
            raw = await stored_dataset(storage)
        assert_one_future(caught)
        assert_one_payload(notes)
        assert OLD not in keys_of(raw)
        assert NEW in keys_of(raw)

    @pytest.mark.parametrize(("model", "doc"), [
        (DatasetField, {"name": "ratio", "expression": {OLD: RATIO}}),
        (DatasetMetric, {"name": "total", "expression": {"sql": "sum(amount)",
                                                         OLD: [entry("SNOWFLAKE", "SUM(amount)")]}}),
    ], ids=["field", "metric"])
    def test_a_field_or_metric_given_alone(self, model: type[DatasetField] | type[DatasetMetric],
                                           doc: dict[str, Any]) -> None:
        with recorded() as caught:
            built = model.model_validate(doc)
        assert_one_future(caught)
        dumped = built.model_dump(mode="json", exclude_none=True)["expression"]
        assert dumped == {("sql" if k == "sql" else NEW): v for k, v in doc["expression"].items()}

    async def test_create_dataset_reports_it_once(self) -> None:
        fields = [{"name": "id", "primary_key": True, "datatype": "Integer"}, fld("ratio", {OLD: RATIO})]
        async with engine_with(dialect="duckdb") as (engine, storage, _):
            with recorded() as caught:
                reply = await mcp_text(storage, "create_dataset", name="orders", sql_table="orders",
                                       data_source="shop", fields=fields)
            assert_one_future(caught)
            assert_one_line(reply.splitlines())
            assert (await raw_field(storage, "ratio"))["expression"] == {NEW: RATIO}
            assert await by_id(engine, field="ratio") == RATIO_VALUES

    async def test_edit_dataset_reports_it_once(self) -> None:
        async with engine_with(dialect="duckdb", docs=[orders_doc(fld("amount"))]) as (engine, storage, _):
            with recorded() as caught:
                reply = json.loads(await mcp_text(storage, "edit_dataset", dataset_name="orders",
                                                  fields=[fld("ratio", {OLD: RATIO})]))
            assert_one_future(caught)
            assert_one_line(reply.get("warnings") or [])
            assert (await raw_field(storage, "ratio"))["expression"] == {NEW: RATIO}
            assert await by_id(engine, field="ratio") == RATIO_VALUES


# ── the deprecated spelling: semantic-model documents ─────────────────────

class TestTheOldKeyInADocument:
    @STORAGE
    async def test_a_fresh_document_with_the_old_key(self, tmp_path: Path, kind: str) -> None:
        notes: list[SlayerWarning] = []
        async with document_engine(kind=kind, documents=(), base=tmp_path) as engine:
            with recorded() as caught:
                await engine.storage.create_semantic_model(data_source=DS, name="sales",
                                                           content=sales(revenue={OLD: REVENUE}), warnings_out=notes)
            assert_one_future(caught)
            assert_one_payload(notes)
            doc = await stored_document(engine.storage)
            assert model_metric(doc, "gross_revenue")["expression"] == {NEW: REVENUE}
            assert OLD not in keys_of(doc)
            assert await bare_metric(engine, "gross_revenue") == 650.0

    async def test_one_warning_for_the_whole_document(self, tmp_path: Path) -> None:
        notes: list[SlayerWarning] = []
        async with document_engine(documents=(), base=tmp_path) as engine:
            with recorded() as caught:
                await engine.storage.create_semantic_model(
                    data_source=DS, name="sales", content=sales(revenue={OLD: REVENUE}, half={OLD: HALF}),
                    warnings_out=notes)
            assert_one_future(caught)
            assert_one_payload(notes)
            assert OLD not in keys_of(await stored_document(engine.storage))
            orders = await engine.storage.get_dataset("orders", data_source=DS)
            assert orders is not None
            assert dumped_field(orders, "half")["expression"] == {NEW: HALF}
            assert await metric_value(engine, metric="sum(orders.half)") == 325.0

    async def test_create_semantic_model_reports_it_once(self, tmp_path: Path) -> None:
        async with document_engine(documents=(), base=tmp_path) as engine:
            with recorded() as caught:
                reply = await mcp_text(engine.storage, "create_semantic_model", name="sales", data_source=DS,
                                       content=sales(revenue={OLD: REVENUE}))
            assert reply.startswith("Semantic model 'sales' created."), reply
            assert_one_future(caught)
            assert_one_line(reply.splitlines())
            doc = await stored_document(engine.storage)
            assert model_metric(doc, "gross_revenue")["expression"] == {NEW: REVENUE}
            assert await bare_metric(engine, "gross_revenue") == 650.0

    @STORAGE
    async def test_a_document_edit_with_the_old_key(self, tmp_path: Path, kind: str) -> None:
        notes: list[SlayerWarning] = []
        async with document_engine(kind=kind, base=tmp_path) as engine:
            with recorded() as caught:
                await engine.storage.edit_semantic_model(
                    "sales", data_source=DS, metrics=[{"name": "gross_revenue", "expression": {OLD: REVENUE}}],
                    warnings_out=notes)
            assert_one_future(caught)
            assert_one_payload(notes)
            doc = await stored_document(engine.storage)
            assert model_metric(doc, "gross_revenue")["expression"] == {NEW: REVENUE}
            assert OLD not in keys_of(doc)
            assert await bare_metric(engine, "gross_revenue") == 650.0

    async def test_edit_semantic_model_reports_it_once(self, tmp_path: Path) -> None:
        async with document_engine(base=tmp_path) as engine:
            with recorded() as caught:
                reply = await mcp_text(engine.storage, "edit_semantic_model", name="sales", data_source=DS,
                                       metrics=[{"name": "gross_revenue", "expression": {OLD: REVENUE}}])
            assert reply.startswith("Semantic model 'sales' edited."), reply
            assert_one_future(caught)
            assert_one_line(reply.splitlines())
            doc = await stored_document(engine.storage)
            assert model_metric(doc, "gross_revenue")["expression"] == {NEW: REVENUE}
            assert await bare_metric(engine, "gross_revenue") == 650.0


# ── both keys ─────────────────────────────────────────────────────────────

BOTH_RATIO = {OLD: RATIO, NEW: RATIO}
BOTH_REVENUE = {OLD: REVENUE, NEW: REVENUE}


class TestBothKeys:
    @pytest.mark.parametrize("doc", [
        orders_doc(fld("ratio", BOTH_RATIO)),
        orders_doc(fld("amount"), metrics=[{"name": "total", "expression": {
            "sql": "sum(amount)", OLD: [entry("SNOWFLAKE", "SUM(amount)")], NEW: [entry("SNOWFLAKE", "SUM(amount)")]}}]),
    ], ids=["field", "metric"])
    def test_a_dataset_is_refused(self, doc: dict[str, Any]) -> None:
        with pytest.raises(ValueError) as caught:
            dataset(doc)
        assert_both_keys_refused(caught.value)

    async def test_create_dataset_is_refused(self) -> None:
        fields = [{"name": "id", "primary_key": True, "datatype": "Integer"}, fld("ratio", BOTH_RATIO)]
        refusal = typed_refusal(orders_doc(fld("ratio", BOTH_RATIO)))
        async with engine_with(dialect="duckdb") as (_, storage, _db):
            with recorded():
                reply = await tool_reply(storage, "create_dataset", name="orders", sql_table="orders",
                                         data_source="shop", fields=fields)
            assert refusal in reply, reply
            assert await storage.get_dataset("orders") is None

    async def test_edit_dataset_is_refused(self) -> None:
        refusal = typed_refusal(orders_doc(fld("ratio", BOTH_RATIO)))
        async with engine_with(dialect="duckdb", docs=[orders_doc(fld("amount"))]) as (_, storage, _db):
            with recorded():
                reply = await tool_reply(storage, "edit_dataset", dataset_name="orders",
                                         fields=[fld("ratio", BOTH_RATIO)])
            assert refusal in reply, reply
            stored = await storage.get_dataset("orders")
        assert stored is not None
        assert stored.get_field("ratio") is None

    @STORAGE
    async def test_a_document_is_refused(self, tmp_path: Path, kind: str) -> None:
        async with document_engine(kind=kind, documents=(), base=tmp_path) as engine:
            content = sales(revenue=BOTH_REVENUE)
            with recorded(), pytest.raises(SlayerError) as caught:
                await engine.storage.create_semantic_model(data_source=DS, name="sales", content=content)
            assert_both_keys_refused(caught.value)
            assert await engine.storage.get_semantic_model_text("sales", data_source=DS) is None

    async def test_a_document_edit_is_refused(self, tmp_path: Path) -> None:
        async with document_engine(base=tmp_path) as engine:
            with recorded(), pytest.raises(SlayerError) as caught:
                await engine.storage.edit_semantic_model(
                    "sales", data_source=DS, metrics=[{"name": "gross_revenue", "expression": BOTH_REVENUE}])
            assert_both_keys_refused(caught.value)
            assert await engine.storage.get_semantic_model_text("sales", data_source=DS) == SALES

    @pytest.mark.parametrize(("tool", "documents", "arguments"), [
        ("create_semantic_model", (), {"name": "sales", "content": sales(revenue=BOTH_REVENUE)}),
        ("edit_semantic_model", (SALES,), {"name": "sales", "metrics": [
            {"name": "gross_revenue", "expression": BOTH_REVENUE}]}),
    ], ids=["create", "edit"])
    async def test_the_semantic_model_tools_refuse_it(self, tmp_path: Path, tool: str, documents: tuple[str, ...],
                                                      arguments: dict[str, Any]) -> None:
        async with document_engine(documents=documents, base=tmp_path) as engine:
            with recorded():
                reply = await mcp_text(engine.storage, tool, data_source=DS, **arguments)
            assert reply.startswith("Error"), reply
            assert names_both_keys(reply), reply
            assert await engine.storage.list_semantic_models(DS) == [(DS, name) for name in ("sales",) if documents]
            if documents:
                assert await engine.storage.get_semantic_model_text("sales", data_source=DS) == SALES
