"""Metrics calling an aggregation a dataset of their document declares, at load, at save and in queries.

Spec: models/semantic-model-documents › Entities SLayer cannot evaluate yet still load; queries/model-scoped-metrics ›
References inside a model-scoped metric read like a query. Shop seed: ``orders.amount`` totals 650 over 4 orders,
150 of it ``completed``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.errors import UnevaluableEntityError
from slayer.core.models import Aggregation, AggregationParam, DatasetMetric, DatasourceConfig
from slayer.core.ossie_expression import OSIExpression
from slayer.core.semantic_model import ModelScopedMetric
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from slayer.search.service import SearchService
from slayer.sql.ossie_dialects import expression_digest, source_digest
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import (
    DS, dataset, document_engine, document_text, field, importer_module, make_storage, metric, relationship,
)
from tests._mcp_results import text_blocks

BACKENDS = ("sqlite", "duckdb")
DOC = "shop_doc"
DOUBLED = Aggregation(name="doubled_total", expression="SUM({value}) * 2")
WSUM = Aggregation(name="wsum", expression="SUM({value} * {weight})", params=[AggregationParam(name="weight", sql="1")])
ROUND = Aggregation(name="round", expression="SUM({value}) * 10")
COMPLETED_DOUBLED = "doubled_total(orders.amount) FILTER (WHERE orders.status = 'completed')"
#: Model-scoped metrics over ``orders``' declarations and their values on the seed.
EVALUATED = {
    "mdt": ("doubled_total(orders.amount)", 1300.0),
    "upper": ("DOUBLED_TOTAL(orders.amount)", 1300.0),
    "per_order": ("doubled_total(orders.amount) / COUNT(orders.order_id)", 325.0),
    "with_agg": ("AGG(orders.dt) + doubled_total(orders.amount)", 2600.0),
    "unweighted": ("wsum(orders.amount)", 650.0),
    "shadowing": ("round(orders.amount)", 6500.0),
    "nested": ("SUM(doubled_total(orders.amount))", 1300.0),
}
WEIGHTED = "wsum(orders.amount, weight = orders.amount)"


def _entry(name: str, aggregations: Sequence[Aggregation], backend: str, *, entity: str | None = None,
           metrics: Sequence[DatasetMetric] = ()) -> list[dict[str, Any]]:
    """Dataset ``name``'s ``SLAYER`` entry (describing ``entity``) declaring ``aggregations``, or none."""
    if not aggregations and not metrics:
        return []
    payload = ext.DatasetPayload(entity=entity or name, aggregations=list(aggregations), metrics=list(metrics))
    return [ext.encode(payload, ossie=source_digest(name, reader=backend))]


def restored_metric(name: str, *, expression: str, core: str) -> dict[str, Any]:
    """Dataset metric ``name`` of ``orders`` written ``core``, whose matching ``SLAYER`` entry restores ``expression``."""
    payload = ext.MetricPayload(entity=name, dataset="orders", metric=DatasetMetric(name=name, expression=expression))
    entry = ext.encode(payload, ossie=expression_digest(OSIExpression(sql=core)))
    return {**metric(name, core), "nonportable_extensions": [entry]}


def shop_doc(backend: str, *, orders_aggs: Sequence[Aggregation] = (), customers_aggs: Sequence[Aggregation] = (),
             orders_metrics: Sequence[dict[str, Any]] = (), model: Sequence[dict[str, Any]] = (),
             orders_entry: list[dict[str, Any]] | None = None) -> str:
    """``orders`` related to ``customers``, each declaring its ``*_aggs`` in its ``SLAYER`` entry (``orders_entry``
    replaces ``orders``')."""
    orders_ext = _entry("orders", orders_aggs, backend) if orders_entry is None else orders_entry
    return document_text(name=DOC, datasets=[
        dataset("orders", primary_key=["order_id"], nonportable_extensions=orders_ext,
                fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float"), field("status")],
                metrics=list(orders_metrics)),
        dataset("customers", primary_key=["customer_id"],
                nonportable_extensions=_entry("customers", customers_aggs, backend),
                fields=[field("customer_id"), field("region")]),
    ], relationships=[relationship("orders_to_customers", src="orders", to="customers",
                                   from_columns=["customer_id"], to_columns=["customer_id"])],
        metrics=list(model) or None)


def declared_doc(backend: str, *extra: dict[str, Any]) -> str:
    """``orders`` declares ``doubled_total``, ``wsum`` and ``round``, with ``dt`` and every metric of ``EVALUATED``."""
    model = [metric(n, sql) for n, (sql, _) in EVALUATED.items()]
    return shop_doc(backend, orders_aggs=[DOUBLED, WSUM, ROUND], orders_metrics=[metric("dt", "doubled_total(amount)")],
                    model=[*model, metric("weighted", WEIGHTED), *extra])


def undeclared_doc(backend: str, *, with_metrics: bool = True) -> str:
    """Only ``customers`` declares ``doubled_total``; ``orders.dt`` and ``mdt`` call it on ``orders.amount``."""
    return shop_doc(backend, customers_aggs=[DOUBLED],
                    orders_metrics=[metric("dt", "doubled_total(amount)")] if with_metrics else (),
                    model=[metric("mdt", "doubled_total(orders.amount)")] if with_metrics else ())


async def model_metrics(engine: SlayerQueryEngine) -> dict[str, ModelScopedMetric]:
    return {m.name: m for m in await engine.storage.list_model_scoped_metrics(DS)}


async def orders_metric_warning(engine: SlayerQueryEngine, name: str) -> str | None:
    orders = await engine.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    return next(m for m in orders.metrics if m.name == name).load_warning


async def value(engine: SlayerQueryEngine, name: str, **kwargs: Any) -> float:
    resp = await engine.execute({"metrics": [name]}, **kwargs)
    [row] = resp.data
    return float(row[name])


async def inline(engine: SlayerQueryEngine, expression: str) -> float:
    resp = await engine.execute({"population": "orders", "metrics": [{"metric": expression, "alias": "v"}]})
    [row] = resp.data
    return float(row["v"])


async def assert_loaded(engine: SlayerQueryEngine) -> None:
    _, errs = await engine.storage.load_datasets(data_source=DS)
    assert errs == []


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


def slayer_entries(entity: dict[str, Any]) -> list[Any]:
    return [e.get("data") for e in entity.get("nonportable_extensions") or [] if e.get("vendor_name") == "SLAYER"]


def names_dataset(text: str, name: str) -> bool:
    """``text`` names dataset ``name`` as a token of its own, not as a reference's qualifier."""
    return re.search(rf"(?<![\w.]){re.escape(name)}(?![\w.])", text) is not None


def assert_names_owner(text: str | None, *, owner: str = "orders", agg: str = "doubled_total") -> None:
    """``text`` names ``agg`` and the dataset ``owner`` that does not declare it."""
    assert text is not None
    assert agg in text, text
    assert names_dataset(text, owner), text


# --------------------------------------------------------------------------- #
# A declared aggregation's model-scoped metric loads and evaluates
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_model_scoped_metric_calling_a_declared_aggregation_loads_and_evaluates(backend: str) -> None:
    """Spec scenario: A model-scoped metric calling a declared aggregation loads and evaluates."""
    async with document_engine(backend=backend, documents=(declared_doc(backend),)) as engine:
        await assert_loaded(engine)
        warnings = {n: m.load_warning for n, m in (await model_metrics(engine)).items()}
        assert warnings == dict.fromkeys([*EVALUATED, "weighted"], None)
        assert await orders_metric_warning(engine, "dt") is None
        values = {name: await value(engine, name) for name in EVALUATED}
        assert values == {name: expected for name, (_, expected) in EVALUATED.items()}
        assert await value(engine, "weighted") == pytest.approx(
            await inline(engine, "wsum(orders.amount, weight=orders.amount)"))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_declared_aggregations_model_scoped_metric_evaluates_under_ossie_layer_3(backend: str) -> None:
    """Spec scenario: A declared aggregation's model-scoped metric evaluates under Ossie Layer 3."""
    async with document_engine(backend=backend, documents=(declared_doc(backend),)) as engine:
        assert await value(engine, "orders.dt", conformance="ossie-l3") == 1300.0
        assert await value(engine, "mdt", conformance="ossie-l3") == 1300.0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_filter_on_a_declared_aggregation_evaluates(backend: str) -> None:
    """Spec scenario: A FILTER on a declared aggregation evaluates."""
    doc = declared_doc(backend, metric("completed_doubled", COMPLETED_DOUBLED))
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert (await model_metrics(engine))["completed_doubled"].load_warning is None
        assert await value(engine, "completed_doubled") == 300.0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_filter_over_an_unknown_function_leaves_the_document_loading(backend: str) -> None:
    """Spec scenario: A FILTER over a function SLayer does not know leaves the document loading."""
    doc = shop_doc(backend, model=[metric("odd", "foo(orders.amount) FILTER (WHERE orders.status = 'completed')"),
                                   metric("total", "SUM(orders.amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert (await model_metrics(engine))["odd"].load_warning
        assert await value(engine, "total") == 650.0


# --------------------------------------------------------------------------- #
# A call its owning dataset does not declare loads not evaluable
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_metric_calling_an_aggregation_its_dataset_does_not_declare_loads_not_evaluable(backend: str) -> None:
    """Spec scenario: A metric calling an aggregation its dataset does not declare loads not evaluable."""
    async with document_engine(backend=backend, documents=(undeclared_doc(backend),)) as engine:
        await assert_loaded(engine)
        dt_warning = await orders_metric_warning(engine, "dt")
        mdt_warning = (await model_metrics(engine))["mdt"].load_warning
        assert_names_owner(dt_warning)
        assert_names_owner(mdt_warning)
        assert dt_warning is not None
        assert mdt_warning is not None
        assert dt_warning in await mcp_text(engine.storage, "inspect", reference=f"{DS}.orders.dt",
                                            entity_type="metric", compact=False)
        assert mdt_warning in await mcp_text(engine.storage, "inspect", reference="mdt", entity_type="metric",
                                             compact=False)
        for name, warning in (("orders.dt", dt_warning), ("mdt", mdt_warning)):
            with pytest.raises(UnevaluableEntityError, match=name.split(".")[-1]) as info:
                await value(engine, name)
            assert info.value.reason == warning
        assert await inline(engine, "sum(orders.amount)") == 650.0


async def test_an_undeclared_calls_warning_shows_on_summary_and_search() -> None:
    async with document_engine(documents=(undeclared_doc("duckdb"),)) as engine:
        warning = await orders_metric_warning(engine, "dt")
        assert warning is not None
        assert warning in await mcp_text(engine.storage, "datasets_summary", datasource_name=DS, compact=False)
        hits = await SearchService(storage=engine.storage).search(question="dt", compact=False, max_results=20)
        [hit] = [h for h in hits.results if h.id == f"{DS}.orders.dt"]
        assert warning in f"{hit.text} {hit.description or ''}"


async def test_import_osi_reports_undeclared_calls_as_not_evaluable(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    path = tmp_path / f"{DOC}.yaml"
    path.write_text(undeclared_doc("duckdb"), encoding="utf-8")
    result = await importer_module().import_osi(storage=storage, path=path, data_source=DS)
    assert result.stored == [DOC]
    reported = {e.entity: e.message for e in result.entries if e.kind == "not_evaluable"}
    assert {"dt", "mdt"} <= set(reported), result.entries
    for name in ("dt", "mdt"):
        assert_names_owner(reported[name])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_ignored_dataset_entry_declares_nothing(backend: str) -> None:
    """Ownership reads the datasets as loaded: ``orders``' entry describing another entity is ignored."""
    ignored = _entry("orders", [DOUBLED], backend, entity="other")
    doc = shop_doc(backend, customers_aggs=[DOUBLED], orders_entry=ignored,
                   model=[metric("mdt", "doubled_total(orders.amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert_names_owner((await model_metrics(engine))["mdt"].load_warning)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stale_dataset_entry_still_declares(backend: str) -> None:
    """A stale entry's aggregations load, so they count."""
    payload = ext.DatasetPayload(entity="orders", aggregations=[DOUBLED])
    stale = [ext.encode(payload, ossie=source_digest("other_table", reader=backend))]
    doc = shop_doc(backend, orders_entry=stale, model=[metric("mdt", "doubled_total(orders.amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert (await model_metrics(engine))["mdt"].load_warning is None
        assert await value(engine, "mdt") == 1300.0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dataset_metric_is_judged_by_its_restored_expression(backend: str) -> None:
    """The check reads the expression the load runs, after its ``SLAYER`` entry's restoration."""
    doc = shop_doc(backend, customers_aggs=[DOUBLED], orders_metrics=[
        restored_metric("core_calls", expression="SUM(amount)", core="doubled_total(amount)"),
        restored_metric("restored_calls", expression="doubled_total(amount)", core="SUM(amount)"),
    ])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        assert {m.name: (m.expression, m.load_warning) for m in orders.metrics} == {
            "core_calls": ("SUM(amount)", None), "restored_calls": ("SUM(amount)", None)}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_path_operands_terminal_dataset_owns_the_call(backend: str) -> None:
    """A dataset metric's call on ``customers.customer_id`` resolves on ``customers``, not on its home ``orders``."""
    reaching = DatasetMetric(name="pt", expression="doubled_total(customers.customer_id)")
    doc = shop_doc(backend, orders_entry=_entry("orders", [DOUBLED], backend, metrics=[reaching]))
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert_names_owner(await orders_metric_warning(engine, "pt"), owner="customers")
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        added = orders.model_copy(update={"metrics": [
            *orders.metrics, DatasetMetric(name="pt2", expression="doubled_total(customers.customer_id)")]})
        with pytest.raises(UnevaluableEntityError, match="pt2") as info:
            await engine.storage.save_dataset(added)
        assert_names_owner(str(info.value), owner="customers")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_path_operand_whose_terminal_dataset_declares_the_call_saves(backend: str) -> None:
    async with document_engine(backend=backend, documents=(shop_doc(backend, customers_aggs=[DOUBLED]),)) as engine:
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        await engine.storage.save_dataset(orders.model_copy(update={"metrics": [
            DatasetMetric(name="pt", expression="doubled_total(customers.customer_id)")]}))
        assert await orders_metric_warning(engine, "pt") is None


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_source_operand_is_owned_by_its_own_dataset(backend: str) -> None:
    """``source.amount`` reads ``orders``' own source column, so ``orders`` owns the call."""
    sourced = DatasetMetric(name="sdt", expression="doubled_total(source.amount)")
    doc = shop_doc(backend, orders_entry=_entry("orders", [], backend, metrics=[sourced]), customers_aggs=[DOUBLED])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert_names_owner(await orders_metric_warning(engine, "sdt"))
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        added = orders.model_copy(update={"metrics": [
            *orders.metrics, DatasetMetric(name="sdt2", expression="doubled_total(source.amount)")]})
        with pytest.raises(UnevaluableEntityError, match="sdt2") as info:
            await engine.storage.save_dataset(added)
        assert_names_owner(str(info.value))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_library_function_named_like_another_datasets_aggregation_stays_the_library_function(
        backend: str) -> None:
    """Spec scenario: A library function named like another dataset's aggregation stays the library function."""
    doc = shop_doc(backend, customers_aggs=[ROUND], orders_metrics=[metric("r", "round(SUM(amount))")],
                   model=[metric("mr", "round(SUM(orders.amount))")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        assert await orders_metric_warning(engine, "r") is None
        assert (await model_metrics(engine))["mr"].load_warning is None
        assert await value(engine, "orders.r") == 650.0
        assert await value(engine, "mr") == 650.0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_saving_a_library_function_named_like_another_datasets_aggregation_succeeds(backend: str) -> None:
    async with document_engine(backend=backend, documents=(shop_doc(backend, customers_aggs=[ROUND]),)) as engine:
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        await engine.storage.save_dataset(orders.model_copy(update={"metrics": [
            DatasetMetric(name="r", expression="round(SUM(amount))")]}))
        reply = await mcp_reply(engine, "edit_semantic_model", name=DOC, data_source=DS,
                                metrics=[metric("mr", "round(SUM(orders.amount))")])
        assert "Error" not in reply, reply
        assert await value(engine, "orders.r") == 650.0
        assert await value(engine, "mr") == 650.0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_keyword_label_is_no_dependency_on_a_model_metric_of_its_name(backend: str) -> None:
    """``weight=`` names ``wsum``'s parameter, not the warned model-scoped metric ``weight``."""
    doc = shop_doc(backend, orders_aggs=[WSUM], model=[metric("weight", "foo(orders.amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        assert (await model_metrics(engine))["weight"].load_warning
        reply = await mcp_reply(engine, "edit_semantic_model", name=DOC, data_source=DS,
                                metrics=[metric("ws", "wsum(orders.amount, weight = 1)")])
        assert "Error" not in reply, reply
        assert await value(engine, "ws") == 650.0


def held_document(backend: str, *held: tuple[str, str]) -> str:
    """``undeclared_doc``'s datasets, with ``held`` model-scoped metrics in the document's ``SLAYER`` entry, beside
    the core metric ``rmdt`` whose entry restores ``doubled_total(amount)`` on ``orders``."""
    data = yaml.safe_load(shop_doc(backend, customers_aggs=[DOUBLED]))
    payload = ext.DocumentPayload(entity=DOC, metrics=[ext.ModelMetricContent(name=n, expression=e) for n, e in held])
    data["metrics"] = [restored_metric("rmdt", expression="doubled_total(amount)", core="SUM(orders.amount)")]
    data["nonportable_extensions"] = [ext.encode(payload, ossie=DOC)]
    return yaml.safe_dump(data, sort_keys=False)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_held_and_restored_model_metrics_get_the_declared_call_warnings(backend: str) -> None:
    """A model-scoped metric SLayer holds or restores loads not evaluable as a core one does, and so do its readers."""
    doc = held_document(backend, ("hmdt", "doubled_total(orders.amount)"),
                        ("hwd", "doubled_total(orders.amount) OVER ()"), ("dep", "hmdt * 2"))
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        warnings = {n: m.load_warning for n, m in (await model_metrics(engine)).items()}
        assert_names_owner(warnings["hmdt"])
        assert_names_owner(warnings["rmdt"])
        assert warnings["hwd"] is not None
        assert "`doubled_total` cannot run under OVER" in warnings["hwd"], warnings["hwd"]
        assert warnings["dep"] is not None
        assert "hmdt" in warnings["dep"], warnings["dep"]
        for name in ("hmdt", "rmdt", "hwd"):
            with pytest.raises(UnevaluableEntityError, match=name) as info:
                await value(engine, name)
            assert info.value.reason == warnings[name]


AMBIGUOUS = [Aggregation(name="Doubled", expression="SUM({value}) * 2"),
             Aggregation(name="doubled", expression="SUM({value}) * 3")]


def assert_ambiguous(text: str | None) -> None:
    """``text`` reports ``DOUBLED`` as ambiguous on ``orders``."""
    assert text is not None
    assert "ambiguous" in text.lower(), text
    assert "DOUBLED" in text, text
    assert names_dataset(text, "orders"), text


@pytest.mark.filterwarnings("ignore::slayer.core.warnings.SlayerNameCollisionWarning")
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_declaration_ambiguous_by_case_loads_not_evaluable(backend: str) -> None:
    """Spec scenario: A declaration ambiguous by case loads not evaluable."""
    doc = shop_doc(backend, orders_aggs=AMBIGUOUS, orders_metrics=[metric("dd", "DOUBLED(amount)")],
                   model=[metric("md", "DOUBLED(orders.amount)")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        warning = (await model_metrics(engine))["md"].load_warning
        assert_ambiguous(warning)
        assert warning is not None
        assert warning in await mcp_text(engine.storage, "inspect", reference="md", entity_type="metric",
                                         compact=False)
        with pytest.raises(UnevaluableEntityError, match="md") as info:
            await value(engine, "md")
        assert info.value.reason == warning
        assert_ambiguous(await orders_metric_warning(engine, "dd"))


@pytest.mark.filterwarnings("ignore::slayer.core.warnings.SlayerNameCollisionWarning")
@pytest.mark.parametrize("backend", BACKENDS)
async def test_saving_a_metric_calling_an_ambiguous_declaration_is_refused(backend: str) -> None:
    async with document_engine(backend=backend, documents=(shop_doc(backend, orders_aggs=AMBIGUOUS),)) as engine:
        before = await stored_text(engine)
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        added = orders.model_copy(update={"metrics": [DatasetMetric(name="dd", expression="DOUBLED(amount)")]})
        with pytest.raises(UnevaluableEntityError, match="dd") as info:
            await engine.storage.save_dataset(added)
        assert_ambiguous(str(info.value))
        reply = await mcp_reply(engine, "edit_semantic_model", name=DOC, data_source=DS,
                                metrics=[metric("md", "DOUBLED(orders.amount)")])
        assert "UnevaluableEntityError" in reply, reply
        assert_ambiguous(reply)
        assert await stored_text(engine) == before


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_declared_aggregation_under_over_loads_not_evaluable(backend: str) -> None:
    """Spec scenario: A declared aggregation under OVER loads not evaluable."""
    doc = shop_doc(backend, orders_aggs=[DOUBLED], model=[metric("wd", "doubled_total(orders.amount) OVER ()")])
    async with document_engine(backend=backend, documents=(doc,)) as engine:
        await assert_loaded(engine)
        warning = (await model_metrics(engine))["wd"].load_warning
        assert warning is not None
        assert "`doubled_total` cannot run under OVER" in warning, warning
        assert warning in await mcp_text(engine.storage, "inspect", reference="wd", entity_type="metric",
                                         compact=False)
        with pytest.raises(UnevaluableEntityError, match="wd") as info:
            await value(engine, "wd")
        assert info.value.reason == warning


# --------------------------------------------------------------------------- #
# Save doors
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dataset_tool_refuses_a_dataset_metric_its_dataset_does_not_declare(backend: str) -> None:
    """Spec scenario: Saving a dataset metric calling an aggregation its dataset does not declare is refused (tool)."""
    async with document_engine(backend=backend, documents=(undeclared_doc(backend, with_metrics=False),)) as engine:
        before = await stored_text(engine)
        reply = await mcp_reply(engine, "edit_dataset", dataset_name="orders", data_source=DS,
                                metrics=[{"name": "dt", "expression": "doubled_total(amount)"}])
        assert "UnevaluableEntityError" in reply, reply
        assert "dt" in reply
        assert_names_owner(reply)
        assert await stored_text(engine) == before


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_storage_dataset_save_refuses_a_dataset_metric_its_dataset_does_not_declare(backend: str) -> None:
    """Spec scenario: Saving a dataset metric calling an aggregation its dataset does not declare is refused (storage)."""
    async with document_engine(backend=backend, documents=(undeclared_doc(backend, with_metrics=False),)) as engine:
        before = await stored_text(engine)
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        added = orders.model_copy(update={"metrics": [DatasetMetric(name="dt", expression="doubled_total(amount)")]})
        with pytest.raises(UnevaluableEntityError, match="dt") as info:
            await engine.storage.save_dataset(added)
        assert_names_owner(str(info.value))
        assert await stored_text(engine) == before


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_metric_over_a_declared_aggregation_saves_and_stays_slayer_only(backend: str) -> None:
    """Spec scenario: A metric over a declared aggregation saves and stays SLayer-only."""
    async with document_engine(backend=backend, documents=(shop_doc(backend, orders_aggs=[DOUBLED]),)) as engine:
        reply = await mcp_reply(engine, "edit_semantic_model", name=DOC, data_source=DS,
                                metrics=[metric("mdt", "doubled_total(orders.amount)"),
                                         metric("completed_doubled", COMPLETED_DOUBLED)])
        assert "Error" not in reply, reply
        assert await value(engine, "mdt") == 1300.0
        assert await value(engine, "completed_doubled") == 300.0
        doc = yaml.safe_load(await stored_text(engine))
    assert [m["name"] for m in doc.get("metrics") or []] == []
    held = yaml.safe_dump(slayer_entries(doc))
    assert "mdt" in held
    assert "completed_doubled" in held


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_metric_over_an_aggregation_its_dataset_does_not_declare_is_refused_at_save(backend: str) -> None:
    """Spec scenario: A metric over an aggregation its dataset does not declare is refused at save."""
    async with document_engine(backend=backend, documents=(undeclared_doc(backend, with_metrics=False),)) as engine:
        before = await stored_text(engine)
        reply = await mcp_reply(engine, "edit_semantic_model", name=DOC, data_source=DS,
                                metrics=[metric("mdt", "doubled_total(orders.amount)")])
        assert "UnevaluableEntityError" in reply, reply
        assert "mdt" in reply
        assert_names_owner(reply)
        assert await stored_text(engine) == before


# --------------------------------------------------------------------------- #
# The expression digest
# --------------------------------------------------------------------------- #
def test_the_digest_of_a_filter_over_an_unknown_function_normalises() -> None:
    digest = expression_digest(OSIExpression(sql="foo(x) FILTER (WHERE y = 1)"))
    assert digest == expression_digest(OSIExpression(sql="foo( x ) FILTER(WHERE y=1)"))
