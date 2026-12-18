"""Metrics calling a function SLayer does not know, at load, at save and in queries.

Spec: models/semantic-model-documents › Entities SLayer cannot evaluate yet still load; queries/model-scoped-metrics ›
References inside a model-scoped metric read like a query. Shop seed: ``orders.amount`` totals 650 over 4 orders.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.errors import UnevaluableEntityError
from slayer.core.models import Aggregation, DatasetMetric, DatasetRelationship, DatasourceConfig
from slayer.core.ossie_expression import OSIExpression
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from slayer.sql.ossie_dialects import expression_digest, source_digest
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import (
    DS, dataset, document_engine, document_text, field, importer_module, make_storage, metric, relationship,
    store_document,
)
from tests._mcp_results import text_blocks

BACKENDS = ("sqlite", "duckdb")
DOC = "shop_doc"
REASON = "calls foo, which SLayer does not know"
DOUBLED = Aggregation(name="doubled_total", expression="SUM({value}) * 2")
#: Dataset metrics of ``orders`` calling functions no dataset declares, and each one's reason.
UNKNOWN = {
    "unk": ("foo(amount)", REASON),
    "upper_unk": ("FOO(amount)", "calls FOO, which SLayer does not know"),
    "nested_unk": ("SUM(foo(amount))", REASON),
    "empty_unk": ("foo()", REASON),
    "two_unk": ("foo(amount) + bar(amount)", "calls foo, bar, which SLayer does not know"),
}
#: The datasource dialect's Ossie token per backend.
TOKENS = {"sqlite": "SQLITE", "duckdb": "DUCKDB"}
OLD_REASONS = ("outside an aggregate", "only inside an aggregate", "unqualified", "SLayer can parse")


def _entry(name: str, aggregations: Sequence[Aggregation], backend: str, *,
           metrics: Sequence[DatasetMetric] = ()) -> list[dict[str, Any]]:
    """Dataset ``name``'s ``SLAYER`` entry declaring ``aggregations`` and holding ``metrics``, or none."""
    if not aggregations and not metrics:
        return []
    payload = ext.DatasetPayload(entity=name, aggregations=list(aggregations), metrics=list(metrics))
    return [ext.encode(payload, ossie=source_digest(name, reader=backend))]


def shop_doc(backend: str, *, orders_metrics: Sequence[dict[str, Any]] = (), model: Sequence[dict[str, Any]] = (),
             customers_aggs: Sequence[Aggregation] = (), orders_held: Sequence[DatasetMetric] = ()) -> str:
    """``orders`` (holding ``orders_held`` in its ``SLAYER`` entry) related to ``customers``, which declares
    ``customers_aggs``."""
    return document_text(name=DOC, datasets=[
        dataset("orders", primary_key=["order_id"], nonportable_extensions=_entry("orders", [], backend,
                                                                                  metrics=orders_held),
                fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float"), field("status")],
                metrics=list(orders_metrics)),
        dataset("customers", primary_key=["customer_id"],
                nonportable_extensions=_entry("customers", list(customers_aggs), backend),
                fields=[field("customer_id"), field("region")]),
    ], relationships=[relationship("orders_to_customers", src="orders", to="customers",
                                   from_columns=["customer_id"], to_columns=["customer_id"])],
        metrics=list(model) or None)


def unknown_doc(backend: str) -> str:
    return shop_doc(backend, orders_metrics=[metric(n, sql) for n, (sql, _) in UNKNOWN.items()],
                    model=[metric("munk", "foo(orders.amount)")])


async def orders_warnings(engine: SlayerQueryEngine) -> dict[str, str | None]:
    orders = await engine.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    return {m.name: m.load_warning for m in orders.metrics}


async def model_warnings(engine: SlayerQueryEngine) -> dict[str, str | None]:
    return {m.name: m.load_warning for m in await engine.storage.list_model_scoped_metrics(DS)}


async def value(engine: SlayerQueryEngine, name: str) -> float:
    resp = await engine.execute({"metrics": [name]})
    [row] = resp.data
    return float(row[name])


async def inline_total(engine: SlayerQueryEngine) -> float:
    resp = await engine.execute({"population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "v"}]})
    [row] = resp.data
    return float(row["v"])


async def stored_text(engine: SlayerQueryEngine) -> str:
    text = await engine.storage.get_semantic_model_text(name=DOC, data_source=DS)
    assert text is not None
    return text


async def mcp_reply(engine: SlayerQueryEngine, tool: str, **arguments: Any) -> str:
    """One MCP ``tool`` call: its text, or the raised error's text."""
    server = create_mcp_server(storage=engine.storage, _seed_help=False)
    try:
        blocks = text_blocks(await server.call_tool(name=tool, arguments=arguments))
        return getattr(next(iter(blocks)), "text")
    except Exception as exc:  # noqa: BLE001 — the refusal text is the assertion subject
        return f"{type(exc).__name__}: {exc}"
    finally:
        await getattr(server, "_slayer_engine").aclose()


def assert_refused(reply: str, *, name: str, reason: str = REASON) -> None:
    assert "UnevaluableEntityError" in reply, reply
    assert name in reply, reply
    assert reason in reply, reply
    for old in OLD_REASONS:
        assert old not in reply, reply


def orders_metric_entry(text: str, name: str) -> dict[str, Any]:
    doc = yaml.safe_load(text)
    [orders] = [d for d in doc["datasets"] if d["name"] == "orders"]
    return next(m for m in orders["metrics"] if m["name"] == name)


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_metric_calling_a_function_slayer_does_not_know_loads_not_evaluable(backend: str) -> None:
    """Spec scenario: A metric calling a function SLayer does not know loads not evaluable."""
    async with document_engine(backend=backend, documents=(unknown_doc(backend),)) as engine:
        _, errs = await engine.storage.load_datasets(data_source=DS)
        assert errs == []
        expected = {name: reason for name, (_, reason) in UNKNOWN.items()}
        assert await orders_warnings(engine) == expected
        assert (await model_warnings(engine))["munk"] == REASON
        for name, reason in expected.items():
            inspected = await mcp_text(engine.storage, "inspect", reference=f"{DS}.orders.{name}",
                                       entity_type="metric", compact=False)
            assert reason in inspected, inspected
            with pytest.raises(UnevaluableEntityError, match=name) as info:
                await value(engine, f"orders.{name}")
            assert info.value.reason == reason
        assert REASON in await mcp_text(engine.storage, "inspect", reference="munk", entity_type="metric",
                                        compact=False)
        with pytest.raises(UnevaluableEntityError, match="munk") as info:
            await value(engine, "munk")
        assert info.value.reason == REASON
        assert await inline_total(engine) == 650.0


async def test_import_osi_reports_unknown_functions_as_not_evaluable(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    path = tmp_path / f"{DOC}.yaml"
    path.write_text(unknown_doc("duckdb"), encoding="utf-8")
    result = await importer_module().import_osi(storage=storage, path=path, data_source=DS)
    assert result.stored == [DOC]
    reported = {e.entity: e.message for e in result.entries if e.kind == "not_evaluable"}
    expected = {**{n: r for n, (_, r) in UNKNOWN.items()}, "munk": REASON}
    assert set(expected) <= set(reported), result.entries
    for name, reason in expected.items():
        assert reported[name] == f"{name!r} {reason}"


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_reason_is_the_load_translations(backend: str) -> None:
    """Spec scenario: The reason is the load translation's."""
    tr = {"name": "tr", "expression": {"nonportable_dialects": [{"dialect": "ANSI_SQL", "expression": "foo(amount)"}]}}
    doc = shop_doc(backend, orders_metrics=[tr, metric("unk", "foo(amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        warnings = await orders_warnings(engine)
        assert warnings["unk"] == REASON
        assert warnings["tr"] is not None
        assert warnings["tr"].endswith(f"the ANSI_SQL entry {REASON}"), warnings["tr"]
        with pytest.raises(UnevaluableEntityError, match="tr") as info:
            await value(engine, "orders.tr")
        assert info.value.reason == warnings["tr"]


def held_and_restored_doc(backend: str, *, n_dialect: str) -> str:
    """``p`` (portable ``sql`` beside a ``SNOWFLAKE`` entry), ``n`` (only an own-dialect entry), and the model-scoped
    ``held`` (held in the document's ``SLAYER`` entry) and ``restored`` (core ``SUM``, restored to ``foo``)."""
    p = {"name": "p", "expression": {"sql": "SUM(amount)", "nonportable_dialects": [
        {"dialect": "SNOWFLAKE", "expression": "foo(amount)"}]}}
    n = {"name": "n", "expression": {"nonportable_dialects": [{"dialect": n_dialect, "expression": "foo(amount)"}]}}
    data = yaml.safe_load(shop_doc(backend, orders_metrics=[p, n]))
    restore = ext.MetricPayload(entity="restored", dataset="orders",
                                metric=DatasetMetric(name="restored", expression="foo(amount)"))
    data["metrics"] = [{**metric("restored", "SUM(orders.amount)"), "nonportable_extensions": [
        ext.encode(restore, ossie=expression_digest(OSIExpression(sql="SUM(orders.amount)")))]}]
    held = ext.DocumentPayload(entity=DOC, metrics=[ext.ModelMetricContent(name="held", expression="foo(orders.amount)")])
    data["nonportable_extensions"] = [ext.encode(held, ossie=DOC)]
    return yaml.safe_dump(data, sort_keys=False)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_text_the_load_runs_is_the_one_judged(backend: str) -> None:
    """Spec scenario: The text the load runs is the one judged."""
    doc = held_and_restored_doc(backend, n_dialect=TOKENS[backend])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        warnings = await orders_warnings(engine)
        models = await model_warnings(engine)
        assert warnings["p"] is None
        assert await value(engine, "orders.p") == 650.0
    assert warnings["n"] is not None
    assert TOKENS[backend] in warnings["n"], warnings["n"]
    assert REASON in warnings["n"], warnings["n"]
    assert models["held"] == REASON
    assert models["restored"] == REASON


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_value_reading_several_datasets_still_gets_the_unknown_reason(backend: str) -> None:
    """The unknown verdict needs no single owner of the call's value."""
    doc = shop_doc(backend, orders_held=[DatasetMetric(name="multi", expression="foo(customer_id || customers.region)")],
                   model=[metric("mmulti", "foo(orders.customer_id || customers.region)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        assert (await orders_warnings(engine))["multi"] == REASON
        assert (await model_warnings(engine))["mmulti"] == REASON


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_value_qualified_by_its_own_dataset_or_source_gets_the_unknown_reason(backend: str) -> None:
    held = [DatasetMetric(name="own", expression="foo(orders.amount)"),
            DatasetMetric(name="src", expression="foo(source.amount)")]
    async with document_engine(backend=backend, documents=(shop_doc(backend, orders_held=held),)) as engine:
        warnings = await orders_warnings(engine)
    assert (warnings["own"], warnings["src"]) == (REASON, REASON)


def crossing_docs(backend: str) -> tuple[str, str]:
    """``ext_doc``'s ``ext`` (over the ``orders`` table) declares ``foo``; ``shop_doc``'s ``orders`` relates to it
    through its ``SLAYER`` entry and holds ``x = foo(ext.amount)``."""
    foo = Aggregation(name="foo", expression="SUM({value}) * 3")
    other = document_text(name="ext_doc", datasets=[dataset(
        "ext", source="orders", primary_key=["order_id"], nonportable_extensions=_entry("ext", [foo], backend),
        fields=[field("order_id"), field("amount", datatype="Float")])])
    data = yaml.safe_load(shop_doc(backend, orders_held=[DatasetMetric(name="x", expression="foo(ext.amount)")]))
    link = DatasetRelationship(name="orders_to_ext", to="ext", from_columns=["order_id"], to_columns=["order_id"])
    payload = ext.DocumentPayload(entity=DOC, relationships=[ext.RelationshipDeclaration(dataset="orders",
                                                                                          relationship=link)])
    data["nonportable_extensions"] = [ext.encode(payload, ossie=DOC)]
    return other, yaml.safe_dump(data, sort_keys=False)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_metric_over_another_models_dataset_gets_no_unknown_function_warning(backend: str) -> None:
    """Spec scenario: A metric over another model's dataset gets no unknown-function warning."""
    async with document_engine(backend=backend, documents=crossing_docs(backend)) as engine:
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        assert [r.name for r in orders.relationships] == ["orders_to_customers", "orders_to_ext"]
        warning = (await orders_warnings(engine))["x"]
        assert warning is None
        assert await value(engine, "orders.x") == 1950.0


# --------------------------------------------------------------------------- #
# Regressions: a declared name keeps the ownership reason
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_name_another_dataset_declares_keeps_the_ownership_reason(backend: str) -> None:
    doc = shop_doc(backend, customers_aggs=[DOUBLED], orders_metrics=[metric("dt", "doubled_total(amount)")],
                   model=[metric("mdt", "doubled_total(orders.amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        dt = (await orders_warnings(engine))["dt"]
        mdt = (await model_warnings(engine))["mdt"]
    for warning in (dt, mdt):
        assert warning is not None
        assert "`doubled_total`, which `orders` does not declare" in warning, warning
        assert "does not know" not in warning, warning


# --------------------------------------------------------------------------- #
# Save doors
# --------------------------------------------------------------------------- #
#: ``added``: ``orders`` holds no metric; ``changed``: it holds a valid ``unk``, which the save rewrites.
EDITS = ("added", "changed")


def seeded_doc(backend: str, edit: str) -> str:
    return shop_doc(backend, orders_metrics=[metric("unk", "SUM(amount)")] if edit == "changed" else [],
                    model=[metric("munk", "SUM(orders.amount)")] if edit == "changed" else [])


@pytest.mark.parametrize("edit", EDITS)
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dataset_tool_refuses_a_metric_calling_a_function_slayer_does_not_know(
        backend: str, edit: str) -> None:
    """Spec scenario: Saving a metric calling a function SLayer does not know is refused (tool)."""
    async with document_engine(backend=backend, documents=(seeded_doc(backend, edit),)) as engine:
        before = await stored_text(engine)
        reply = await mcp_reply(engine, "edit_dataset", dataset_name="orders", data_source=DS,
                                metrics=[{"name": "unk", "expression": "foo(amount)"}])
        assert_refused(reply, name="unk")
        assert await stored_text(engine) == before


@pytest.mark.parametrize("edit", EDITS)
@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_storage_dataset_save_refuses_a_metric_calling_a_function_slayer_does_not_know(
        backend: str, edit: str) -> None:
    """Spec scenario: Saving a metric calling a function SLayer does not know is refused (storage)."""
    async with document_engine(backend=backend, documents=(seeded_doc(backend, edit),)) as engine:
        before = await stored_text(engine)
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        saved = orders.model_copy(update={"metrics": [DatasetMetric(name="unk", expression="foo(amount)")]})
        with pytest.raises(UnevaluableEntityError, match="unk") as info:
            await engine.storage.save_dataset(saved)
        assert info.value.reason == REASON
        assert await stored_text(engine) == before


@pytest.mark.parametrize("edit", EDITS)
@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_engine_dataset_save_refuses_a_metric_calling_a_function_slayer_does_not_know(
        backend: str, edit: str) -> None:
    async with document_engine(backend=backend, documents=(seeded_doc(backend, edit),)) as engine:
        before = await stored_text(engine)
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        saved = orders.model_copy(update={"metrics": [DatasetMetric(name="unk", expression="SUM(foo(amount))")]})
        with pytest.raises(UnevaluableEntityError, match="unk") as info:
            await engine.save_dataset(saved)
        assert info.value.reason == REASON
        assert await stored_text(engine) == before


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_unrelated_edit_keeps_a_metric_calling_a_function_slayer_does_not_know(backend: str) -> None:
    """Spec scenario: An unrelated edit keeps a metric calling a function SLayer does not know."""
    doc = shop_doc(backend, orders_metrics=[metric("unk", "foo(amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        before = await stored_text(engine)
        reply = await mcp_reply(engine, "edit_dataset", dataset_name="orders", data_source=DS,
                                fields=[{"name": "order_id", "description": "The order key."}])
        after = await stored_text(engine)
    assert "Error" not in reply, reply
    assert orders_metric_entry(after, "unk") == orders_metric_entry(before, "unk")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_whole_document_save_keeps_a_metric_calling_a_function_slayer_does_not_know(backend: str) -> None:
    """Spec scenario: A whole-document save keeps a metric calling a function SLayer does not know."""
    doc = shop_doc(backend, orders_metrics=[metric("unk", "foo(amount)")], model=[metric("munk", "foo(orders.amount)")])
    async with document_engine(backend=backend, documents=()) as engine:
        await store_document(engine.storage, doc)
        assert (await orders_warnings(engine))["unk"] == REASON
        assert (await model_warnings(engine))["munk"] == REASON


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(("edit", "name", "expression"), [
    ("added", "munk", "foo(orders.amount)"),
    ("added", "munk2", "foo(orders.amount) + SUM(amount)"),
    ("changed", "munk", "foo(orders.amount)"),
])
async def test_a_model_metric_calling_a_function_slayer_does_not_know_is_refused_at_save(
        backend: str, edit: str, name: str, expression: str) -> None:
    """Spec scenario: A metric calling a function SLayer does not know is refused at save."""
    async with document_engine(backend=backend, documents=(seeded_doc(backend, edit),)) as engine:
        before = await stored_text(engine)
        reply = await mcp_reply(engine, "edit_semantic_model", name=DOC, data_source=DS,
                                metrics=[metric(name, expression)])
        assert_refused(reply, name=name)
        assert await stored_text(engine) == before
