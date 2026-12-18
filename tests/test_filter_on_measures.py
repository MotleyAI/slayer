"""FILTER on an aggregate-valued term equals the term with the condition on every aggregation that reads rows.

Spec: aggregations/functional-form › FILTER applies to every aggregate-valued term; queries/model-scoped-metrics ›
AGG evaluates a dataset metric as one component. ``orders`` data: ``tests/_dev2420_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from typing import Any

import pytest
import pytest_asyncio
import yaml

from slayer.core import syntax
from slayer.core.errors import AggregationFilterError, SlayerError
from slayer.core.models import DatasetMetric
from slayer.core.query import SlayerQuery
from slayer.engine import field_dependency
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.sql.naming import name_of_parsed
from tests._dev1954_fixtures import execution_spy
from tests._dev2243_fixtures import DS, SALES, document_engine, metric, semantic_model_module, store_document
from tests._dev2394_fixtures import mcp_reply, stored_text
from tests._dev2420_fixtures import (
    BACKENDS, DIMENSION_POSITIONS, LOCAL, MODEL, ORDERS_METRICS, POSITIONS, Frame, Query, assert_same_outcome, by_key,
    cross_engine, orders_dataset, orders_engine, outcome,
)
from tests._module_engines import MODULE_LOOP, checked

OK = "orders.status = 'ok'"
NEW = "orders.status = 'new'"
REV_OK = f"sum(orders.amount) FILTER (WHERE {OK})"
CNT_OK = f"count(orders.*) FILTER (WHERE {OK})"

EXTRA_METRICS = [
    DatasetMetric(name="aov", expression="sum(amount) / count(*)"),
    DatasetMetric(name="paid_rev", expression="sum(amount) FILTER (WHERE status = 'ok')"),
    DatasetMetric(name="trailing", expression="sum(amount, window='2m')"),
    DatasetMetric(name="avg_city", expression="avg(rc_total)"),
    DatasetMetric(name="latest", expression="last(amount, created_at)"),
]
#: Saved through the engine, which refuses the shared fixture's deliberate ``cyc_a`` / ``cyc_b`` cycle.
METRICS = [m for m in [*ORDERS_METRICS, *EXTRA_METRICS] if m.name not in ("cyc_a", "cyc_b")]

#: Shape → (the term with FILTER, its formula with the condition on every aggregation that reads rows).
SHAPES: dict[str, tuple[str, str]] = {
    "dataset_metric": (f"orders.rev FILTER (WHERE {OK})", REV_OK),
    "agg": (f"AGG(orders.rev) FILTER (WHERE {OK})", REV_OK),
    "derived_metric": (f"orders.aov FILTER (WHERE {OK})", f"{REV_OK} / {CNT_OK}"),
    "parenthesised": (f"(sum(orders.amount) / count(orders.*)) FILTER (WHERE {OK})", f"{REV_OK} / {CNT_OK}"),
    "nested_metric": (f"orders.twice FILTER (WHERE {OK})", f"{REV_OK} + {REV_OK} * 2"),
    "own_filter": ("orders.paid_rev FILTER (WHERE orders.amount > 20)",
                   f"sum(orders.amount) FILTER (WHERE {OK} AND orders.amount > 20)"),
    "nested_filter": (f"(orders.rev FILTER (WHERE orders.amount > 20)) FILTER (WHERE {OK})",
                      f"sum(orders.amount) FILTER (WHERE orders.amount > 20 AND {OK})"),
    "partition_by": (f"orders.city_total FILTER (WHERE {OK})",
                     f"sum(orders.amount, partition_by=orders.city) FILTER (WHERE {OK})"),
    "window": (f"orders.trailing FILTER (WHERE {OK})", f"sum(orders.amount, window='2m') FILTER (WHERE {OK})"),
    "second_order": (f"(avg(sum(orders.amount, partition_by=orders.city))) FILTER (WHERE {OK})",
                     f"avg(sum(orders.amount, partition_by=orders.city) FILTER (WHERE {OK}))"),
    "second_order_metric": (f"orders.avg_city FILTER (WHERE {OK})",
                            f"avg(sum(orders.amount, partition_by=[orders.region, orders.city]) FILTER (WHERE {OK}))"),
    "ranked_rows": (f"orders.latest FILTER (WHERE {OK})",
                    f"last(orders.amount, orders.created_at) FILTER (WHERE {OK})"),
    "ranked_aggregate": (f"(orders.rev / first(orders.rev)) FILTER (WHERE {OK})", f"{REV_OK} / first({REV_OK})"),
    "transform": (f"cumsum(orders.rev) FILTER (WHERE {OK})", f"cumsum({REV_OK})"),
}

#: The metric position, beside the shared position templates.
METRIC_POSITION: Callable[[Frame, str, str], Query] = lambda f, m, _v: {  # noqa: E731
    "population": "orders", "dimensions": [f.dim], "metrics": [{"metric": m, "alias": "x"}]}
#: The order position with a last tie-break on the frame's other dimension: rows the filter leaves NULL tie otherwise.
ORDER_POSITION: Callable[[Frame, str, str], Query] = lambda f, m, _v: {  # noqa: E731
    "population": "orders", "dimensions": f.dims, "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
    "order": [{"field": m, "direction": "desc"}, {"field": f.dims[1]}, {"field": f.dim}]}
TERM_POSITIONS: dict[str, Callable[[Frame, str, str], Query]] = {
    "metric": METRIC_POSITION,
    "order_key": ORDER_POSITION,
    **{p: POSITIONS[p] for p in ("filter", "agg_source", "agg_keyword_arg", "transform_input")},
}
ORDERED = {"order_key"}

BY_REGION = {"population": "orders", "dimensions": ["orders.region"]}
BY_MONTH = {"population": "orders", "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}]}

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(orders_engine(request.param, metrics=METRICS)) as engine:
        yield engine


@SHARED
async def cross(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cross_engine(request.param)) as engine:
        yield engine


@pytest.fixture(params=BACKENDS)
async def private_local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with orders_engine(request.param, metrics=METRICS) as engine:
        yield engine


@pytest.fixture
async def shop() -> AsyncGenerator[SlayerQueryEngine]:
    async with document_engine(documents=()) as engine:
        await store_document(engine.storage, SALES)
        yield engine


def _x(term: str) -> dict[str, str]:
    return {"metric": term, "alias": "x"}


# --------------------------------------------------------------------------- #
# Every shape × position: the same outcome as the formula filtered per aggregation.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("position", list(TERM_POSITIONS))
@pytest.mark.parametrize("shape", list(SHAPES))
async def test_a_filtered_term_equals_its_formula_filtered_in_every_position(
        local: SlayerQueryEngine, shape: str, position: str) -> None:
    term, longhand = SHAPES[shape]
    build = TERM_POSITIONS[position]
    assert_same_outcome(await outcome(local, build(LOCAL, term, "50")), await outcome(local, build(LOCAL, longhand, "50")),
                        ordered=position in ORDERED, same_sql=False)


@MODULE_LOOP
@pytest.mark.parametrize("shape", ["partition_by", "dataset_metric"])
async def test_a_filtered_term_as_a_dimension_equals_its_formula_filtered(local: SlayerQueryEngine, shape: str) -> None:
    term, longhand = SHAPES[shape]
    build = DIMENSION_POSITIONS["dimension"]
    assert_same_outcome(await outcome(local, build(LOCAL, term, "")), await outcome(local, build(LOCAL, longhand, "")),
                        same_keys=False, same_sql=False)


@MODULE_LOOP
@pytest.mark.parametrize("shape", [s for s in SHAPES if s != "partition_by"])
async def test_a_filtered_term_equals_its_formula_filtered_by_month(local: SlayerQueryEngine, shape: str) -> None:
    """Transforms, windows and ranked picks read the time axis; ``partition_by=city`` is ungrouped by month."""
    term, longhand = SHAPES[shape]
    hand = await outcome(local, {**BY_MONTH, "metrics": [_x(longhand)]})
    assert hand.error is None, hand
    assert_same_outcome(await outcome(local, {**BY_MONTH, "metrics": [_x(term)]}), hand, same_sql=False)


# --------------------------------------------------------------------------- #
# The spec's scenarios, values pinned.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_filtered_metric_equals_its_expression_filtered(local: SlayerQueryEngine) -> None:
    results = [await outcome(local, {**BY_REGION, "metrics": [_x(t)]})
               for t in (f"orders.rev FILTER (WHERE {OK})", f"AGG(orders.rev) FILTER (WHERE {OK})", REV_OK)]
    for result in results[:2]:
        assert_same_outcome(result, results[2], same_sql=False)
    assert by_key(results[0], "orders.region") == {("North",): (85.0,), ("South",): (85.0,)}


@MODULE_LOOP
async def test_a_derived_metric_is_filtered_in_every_aggregation(local: SlayerQueryEngine) -> None:
    results = [await outcome(local, {**BY_REGION, "metrics": [_x(t)]}) for t in (
        f"orders.aov FILTER (WHERE {OK})", f"(sum(orders.amount) / count(orders.*)) FILTER (WHERE {OK})",
        f"{REV_OK} / {CNT_OK}")]
    for result in results[:2]:
        assert_same_outcome(result, results[2], same_sql=False)
    assert by_key(results[0], "orders.region") == {("North",): (round(85 / 3, 6),), ("South",): (42.5,)}


@MODULE_LOOP
async def test_a_metrics_own_condition_is_conjoined(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_REGION, "metrics": [_x("orders.paid_rev FILTER (WHERE orders.amount > 20)")]})
    hand = await outcome(local, {**BY_REGION, "metrics": [
        _x(f"sum(orders.amount) FILTER (WHERE {OK} AND orders.amount > 20)")]})
    assert_same_outcome(name, hand, same_sql=False)
    assert by_key(name, "orders.region") == {("North",): (45.0,), ("South",): (85.0,)}


@MODULE_LOOP
async def test_a_ranked_pick_over_a_filtered_metric(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_MONTH, "metrics": [_x(SHAPES["ranked_aggregate"][0])]})
    assert_same_outcome(name, await outcome(local, {**BY_MONTH, "metrics": [_x(SHAPES["ranked_aggregate"][1])]}),
                        same_sql=False)
    assert [r[1] for r in sorted(name.rows)] == [1.0, round(20 / 65, 6), round(85 / 65, 6)]


@MODULE_LOOP
async def test_a_transform_over_a_filtered_metric_keeps_every_bucket(local: SlayerQueryEngine) -> None:
    """March has orders but none new: it keeps its place and the sum's empty value."""
    name = await outcome(local, {**BY_MONTH, "metrics": [_x(f"cumsum(orders.rev) FILTER (WHERE {NEW})")]})
    hand = await outcome(local, {**BY_MONTH, "metrics": [_x(f"cumsum(sum(orders.amount) FILTER (WHERE {NEW}))")]})
    assert hand.error is None, hand
    assert_same_outcome(name, hand, ordered=True, same_sql=False)
    assert len(name.rows) == 3


@MODULE_LOOP
async def test_a_windowed_metric_reads_only_the_passing_interval_rows(local: SlayerQueryEngine) -> None:
    term, longhand = SHAPES["window"]
    hand = await outcome(local, {**BY_MONTH, "metrics": [_x(longhand)]})
    assert hand.error is None, hand
    assert_same_outcome(await outcome(local, {**BY_MONTH, "metrics": [_x(term)]}), hand, same_sql=False)


@MODULE_LOOP
@pytest.mark.parametrize("condition", ["customers.tier = 'gold'", "orders.status = 'ok'"],
                         ids=["the_denominators_dataset", "the_numerators_dataset"])
async def test_components_homed_apart_are_each_filtered(cross: SlayerQueryEngine, condition: str) -> None:
    def query(term: str) -> dict[str, Any]:
        return {"population": "orders", "dimensions": ["customers.tier"], "metrics": [_x(term)]}

    name = await outcome(cross, query(f"(sum(orders.amount) / count(customers.*)) FILTER (WHERE {condition})"))
    hand = await outcome(cross, query(f"sum(orders.amount) FILTER (WHERE {condition}) / "
                                      f"count(customers.*) FILTER (WHERE {condition})"))
    assert_same_outcome(name, hand, same_sql=False)


@MODULE_LOOP
async def test_a_query_alias_of_another_metric_entry_in_a_filter(local: SlayerQueryEngine) -> None:
    def query(condition: str) -> dict[str, Any]:
        return {**BY_REGION, "metrics": [{"metric": "orders.rev", "alias": "r"}], "filter": [condition]}

    name = await outcome(local, query(f"r FILTER (WHERE {OK}) > 80"))
    hand = await outcome(local, query(f"{REV_OK} > 80"))
    assert hand.error is None, hand
    assert_same_outcome(name, hand, same_sql=False)
    assert len(name.rows) == 2


@MODULE_LOOP
async def test_a_query_alias_of_another_metric_entry(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_REGION, "metrics": [{"metric": "orders.rev", "alias": "r"},
                                                          _x(f"r FILTER (WHERE {OK})")]})
    hand = await outcome(local, {**BY_REGION, "metrics": [{"metric": "orders.rev", "alias": "r"}, _x(REV_OK)]})
    assert hand.error is None, hand
    assert_same_outcome(name, hand, same_sql=False)


@MODULE_LOOP
async def test_a_field_is_refused_before_sql(local: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    sent = execution_spy(monkeypatch)
    query = SlayerQuery.model_validate({**BY_REGION, "metrics": [_x(f"orders.amount FILTER (WHERE {OK})")]})
    with pytest.raises(AggregationFilterError, match="FILTER"):
        await local.execute(query, dry_run=True)
    with pytest.raises(AggregationFilterError, match="FILTER"):
        await local.execute(query)
    assert sent == []


@MODULE_LOOP
async def test_filtered_and_unfiltered_stay_apart(local: SlayerQueryEngine) -> None:
    resp = await outcome(local, {**BY_REGION, "metrics": [f"orders.rev FILTER (WHERE {OK})", "orders.rev"]})
    assert resp.error is None, resp
    assert len(resp.columns) == 3
    assert len(set(resp.columns)) == 3
    assert by_key(resp, "orders.region") == {("North",): (85.0, 105.0), ("South",): (85.0, 110.0)}


@MODULE_LOOP
async def test_a_filtered_metric_beside_its_formula_is_one_producer(local: SlayerQueryEngine) -> None:
    def sql(*terms: str) -> Any:
        return local.execute(SlayerQuery.model_validate(
            {**BY_REGION, "metrics": [{"metric": t, "alias": f"m{i}"} for i, t in enumerate(terms)]}), dry_run=True)

    assert (await sql(SHAPES["dataset_metric"][0], REV_OK)).sql == (await sql(REV_OK, REV_OK)).sql


@MODULE_LOOP
async def test_filtered_siblings_under_different_conditions_stay_apart(local: SlayerQueryEngine) -> None:
    resp = await outcome(local, {**BY_REGION, "metrics": [
        {"metric": f"orders.rev FILTER (WHERE {OK})", "alias": "ok"},
        {"metric": f"orders.rev FILTER (WHERE {NEW})", "alias": "new"}]})
    assert resp.error is None, resp
    assert by_key(resp, "orders.region") == {("North",): (85.0, 20.0), ("South",): (85.0, 25.0)}


# --------------------------------------------------------------------------- #
# Stored definitions.
# --------------------------------------------------------------------------- #
async def test_a_stored_metric_filters_a_metric(private_local: SlayerQueryEngine) -> None:
    await private_local.save_dataset(orders_dataset(metrics=[
        *METRICS, DatasetMetric(name="paid", expression="AGG(rev) FILTER (WHERE status = 'ok')")]))
    name = await outcome(private_local, {**BY_REGION, "metrics": [_x("orders.paid")]})
    assert_same_outcome(name, await outcome(private_local, {**BY_REGION, "metrics": [_x(REV_OK)]}), same_sql=False)
    assert by_key(name, "orders.region") == {("North",): (85.0,), ("South",): (85.0,)}


async def test_a_stored_derived_metric_filters_every_aggregation(private_local: SlayerQueryEngine) -> None:
    await private_local.save_dataset(orders_dataset(metrics=[
        *METRICS, DatasetMetric(name="paid_aov", expression="aov FILTER (WHERE status = 'ok')")]))
    name = await outcome(private_local, {**BY_REGION, "metrics": [_x("orders.paid_aov")]})
    assert_same_outcome(name, await outcome(private_local, {**BY_REGION, "metrics": [_x(f"{REV_OK} / {CNT_OK}")]}),
                        same_sql=False)


@pytest.mark.parametrize("expression", [
    "AGG(rev) FILTER (WHERE amount > avg(amount))",
    "x FILTER (WHERE amount > avg(amount))",
    "sum(amount) FILTER (WHERE amount > avg(amount))",
    "AGG(rev) FILTER (WHERE amount > avg(amount) + {threshold})",
], ids=["agg", "nested_metric", "written_out", "placeholder"])
async def test_a_stored_metrics_condition_is_checked_at_save(private_local: SlayerQueryEngine, expression: str) -> None:
    bad = orders_dataset(metrics=[*METRICS, DatasetMetric(name="bad", expression=expression)])
    with pytest.raises(AggregationFilterError, match="FILTER"):
        await private_local.save_dataset(bad)
    stored = await private_local.storage.get_dataset("orders", data_source="test")
    assert stored is not None
    assert "bad" not in {m.name for m in stored.metrics}


async def test_a_stored_filter_on_a_field_is_refused_at_save(private_local: SlayerQueryEngine) -> None:
    bad = orders_dataset(metrics=[*METRICS, DatasetMetric(name="bad", expression="amount FILTER (WHERE status = 'ok')")])
    with pytest.raises(SlayerError, match="FILTER"):
        await private_local.save_dataset(bad)


def _slayer_entries(entity: dict[str, Any]) -> list[Any]:
    return [e.get("data") for e in entity.get("nonportable_extensions") or [] if e.get("vendor_name") == "SLAYER"]


def _ds(doc: dict[str, Any], name: str) -> dict[str, Any]:
    return next(d for d in doc["datasets"] if d["name"] == name)


async def test_a_document_dataset_metric_with_filter_is_kept_and_exported_in_its_slayer_entry(
        shop: SlayerQueryEngine) -> None:
    reply = await mcp_reply(shop.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                            metrics=[{"name": "done", "expression": "AGG(total_revenue) FILTER (WHERE status = 'completed')"}])
    assert "Error" not in reply, reply
    resp = await shop.execute({"dimensions": ["customers.region"], "metrics": [{"metric": "orders.done", "alias": "v"}]})
    assert {r["customers.region"]: r["v"] for r in resp.data if r["v"] is not None} == {"EAST": 150.0}
    for doc in (yaml.safe_load(await stored_text(shop)), yaml.safe_load((await export_osi(
            engine=shop, datasource=DS, datasets=None, extensions=True)).text)):
        orders = _ds(doc, "orders")
        assert [m["name"] for m in orders["metrics"]] == ["total_revenue", "done"]
        done = next(m for m in orders["metrics"] if m["name"] == "done")
        assert done["expression"]["sql"] == "SUM(CASE WHEN status = 'completed' THEN amount ELSE NULL END)"
        assert any("done" in yaml.safe_dump(data) for data in _slayer_entries(done))
        assert semantic_model_module().ossie_validity_errors(doc) == []


# --------------------------------------------------------------------------- #
# Model-scoped metrics (queries/model-scoped-metrics › AGG evaluates a dataset metric as one component).
# --------------------------------------------------------------------------- #
BY_CR = {"dimensions": ["customers.region"]}
COMPLETED = "orders.status = 'completed'"


async def test_agg_with_filter_in_a_model_scoped_metric_evaluates_the_filtered_metric(shop: SlayerQueryEngine) -> None:
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS,
                            metrics=[metric("paid_revenue", f"AGG(orders.total_revenue) FILTER (WHERE {COMPLETED})")])
    assert "Error" not in reply, reply
    name = await outcome(shop, {**BY_CR, "metrics": [_x("paid_revenue")]})
    ref = await outcome(shop, {**BY_CR, "metrics": [_x(f"orders.total_revenue FILTER (WHERE {COMPLETED})")]})
    assert_same_outcome(name, ref, same_sql=False)
    assert by_key(name, "customers.region")[("EAST",)] == (150.0,)
    doc = yaml.safe_load(await stored_text(shop))
    assert all(m["name"] != "paid_revenue" for m in doc.get("metrics") or [])
    assert any("paid_revenue" in yaml.safe_dump(data) for data in _slayer_entries(doc))


async def test_agg_with_filter_reading_an_aggregate_is_refused_at_save(shop: SlayerQueryEngine) -> None:
    before = await stored_text(shop)
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS, metrics=[metric(
        "bad", "AGG(orders.total_revenue) FILTER (WHERE orders.amount > avg(orders.amount))")])
    assert "AggregationFilterError" in reply, reply
    assert await stored_text(shop) == before


MODEL_TERM = f"revenue_per_customer FILTER (WHERE {COMPLETED})"
MODEL_LONGHAND = (f"sum(orders.amount) FILTER (WHERE {COMPLETED}) / count(distinct customers.customer_id) "
                  f"FILTER (WHERE {COMPLETED})")

#: Model-scoped FILTERs a query reading them refuses.
REFUSED_MODEL_FILTERS = {
    "parenthesised_agg": "(AGG(orders.total_revenue)) FILTER (WHERE orders.amount > AVG(orders.amount))",
    "metric_in_condition": "AGG(orders.total_revenue) FILTER (WHERE revenue_per_customer > 0)",
    "named_metric": "revenue_per_customer FILTER (WHERE orders.amount > AVG(orders.amount))",
}
#: Model-scoped FILTERs Ossie does not define, so they are kept in the document's SLAYER entry.
SLAYER_ONLY_MODEL_FILTERS = {
    "named_metric": MODEL_TERM,
    "scalar_over_agg": f"COALESCE(AGG(orders.total_revenue), 0) FILTER (WHERE {COMPLETED})",
    "condition_on_another_dataset": "SUM(orders.amount) FILTER (WHERE customers.region = 'EAST')",
    "parenthesised_aggregate": f"(SUM(orders.amount)) FILTER (WHERE {COMPLETED})",
}


@pytest.mark.parametrize("expression", list(REFUSED_MODEL_FILTERS.values()), ids=list(REFUSED_MODEL_FILTERS))
async def test_a_model_scoped_filter_a_query_refuses_is_refused_at_save(shop: SlayerQueryEngine,
                                                                        expression: str) -> None:
    before = await stored_text(shop)
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS,
                            metrics=[metric("bad", expression)])
    assert "AggregationFilterError" in reply, reply
    assert await stored_text(shop) == before


@pytest.mark.parametrize("expression", list(SLAYER_ONLY_MODEL_FILTERS.values()), ids=list(SLAYER_ONLY_MODEL_FILTERS))
async def test_a_model_scoped_filter_ossie_does_not_define_is_kept_in_the_slayer_entry(
        shop: SlayerQueryEngine, expression: str) -> None:
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS,
                            metrics=[metric("probe", expression)])
    assert "Error" not in reply, reply
    doc = yaml.safe_load(await stored_text(shop))
    assert all(m["name"] != "probe" for m in doc.get("metrics") or [])
    assert any("probe" in yaml.safe_dump(data) for data in _slayer_entries(doc))


async def test_a_saved_filtered_model_scoped_metric_answers_its_formula(shop: SlayerQueryEngine) -> None:
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS,
                            metrics=[metric("paid_rpc", MODEL_TERM)])
    assert "Error" not in reply, reply
    assert_same_outcome(await outcome(shop, {**BY_CR, "metrics": [_x("paid_rpc")]}),
                        await outcome(shop, {**BY_CR, "metrics": [_x(MODEL_LONGHAND)]}), same_sql=False)


async def test_a_model_scoped_filter_on_a_field_is_refused_as_a_field_outside_an_aggregate(
        shop: SlayerQueryEngine) -> None:
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS,
                            metrics=[metric("bad", f"orders.amount FILTER (WHERE {COMPLETED})")])
    assert "ModelMetricReferenceError" in reply, reply
    assert "does not parse" not in reply, reply


@pytest.mark.parametrize("population", ["orders", "customers"])
@pytest.mark.parametrize(("expression", "refused"), [
    (f"AGG(orders.total_revenue) FILTER (WHERE {COMPLETED})", False),
    (MODEL_TERM, False),
    ("COUNT(DISTINCT customers.customer_id) FILTER (WHERE orders.status = 'paid')", False),
    *((e, True) for e in REFUSED_MODEL_FILTERS.values()),
], ids=["agg", "named_metric_own_condition", "other_dataset_condition", *REFUSED_MODEL_FILTERS])
async def test_the_save_time_filter_verdict_is_the_same_from_every_member(
        shop: SlayerQueryEngine, population: str, expression: str, refused: bool) -> None:
    datasets = [d for n in ("orders", "customers") if (d := await shop.storage.get_dataset(n, data_source=DS))]
    metrics = await shop.storage.list_model_scoped_metrics(DS)

    def check() -> None:
        field_dependency.check_model_metric_filters(
            name="probe", text=expression, datasets=datasets, metrics=metrics, dialect="duckdb",
            population=next(d for d in datasets if d.name == population))

    if refused:
        with pytest.raises(AggregationFilterError, match="probe"):
            check()
    else:
        check()


@SHARED
async def sales(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(document_engine(backend=request.param)) as engine:
        yield engine


@MODULE_LOOP
@pytest.mark.parametrize("position", list(TERM_POSITIONS))
async def test_a_filtered_model_scoped_metric_equals_its_formula_filtered_in_every_position(
        sales: SlayerQueryEngine, position: str) -> None:
    build = TERM_POSITIONS[position]
    assert_same_outcome(await outcome(sales, build(MODEL, MODEL_TERM, "200")),
                        await outcome(sales, build(MODEL, MODEL_LONGHAND, "200")),
                        ordered=position in ORDERED, same_sql=False)


async def test_a_filtered_model_scoped_metric_in_a_query(shop: SlayerQueryEngine) -> None:
    name = await outcome(shop, {**BY_CR, "metrics": [_x(MODEL_TERM)]})
    hand = await outcome(shop, {**BY_CR, "metrics": [_x(MODEL_LONGHAND)]})
    assert hand.error is None, hand
    assert_same_outcome(name, hand, same_sql=False)


# --------------------------------------------------------------------------- #
# The Filtered parse node.
# --------------------------------------------------------------------------- #
def _filtered() -> type:
    return getattr(syntax, "Filtered")


@pytest.mark.parametrize("text", [
    "orders.rev FILTER (WHERE status = 'ok')", "AGG(orders.rev) FILTER (WHERE status = 'ok')",
    "(sum(amount) / count(*)) FILTER (WHERE status = 'ok')", "cumsum(rev) FILTER (WHERE status = 'ok')",
    "amount FILTER (WHERE status = 'ok')",
])
def test_a_filter_on_a_non_aggregation_parses_to_filtered(text: str) -> None:
    parsed = syntax.parse_expr(text)
    assert isinstance(parsed, _filtered())
    assert parsed == syntax.parse_expr(text)
    assert hash(parsed) == hash(syntax.parse_expr(text))


def test_an_aggregation_call_keeps_its_own_filter() -> None:
    assert isinstance(syntax.parse_expr("sum(amount) FILTER (WHERE status = 'ok')"), syntax.AggCall)


def test_filter_comes_before_over_on_an_aggregate() -> None:
    parsed = syntax.parse_expr("sum(amount) FILTER (WHERE status = 'ok') OVER (ORDER BY amount)")
    assert isinstance(parsed, syntax.WindowCall)
    assert isinstance(parsed.function, syntax.AggCall)
    assert parsed.function.filter is not None


def test_filter_after_over_stays_refused() -> None:
    with pytest.raises(ValueError, match="FILTER"):
        syntax.parse_expr("sum(amount) OVER (ORDER BY amount) FILTER (WHERE status = 'ok')")


def test_filtered_terms_differ_by_condition_and_nest() -> None:
    ok = syntax.parse_expr("rev FILTER (WHERE status = 'ok')")
    assert ok != syntax.parse_expr("rev FILTER (WHERE status = 'new')")
    assert ok != syntax.parse_expr("rev")
    nested = syntax.parse_expr("(rev FILTER (WHERE amount > 1)) FILTER (WHERE status = 'ok')")
    assert isinstance(nested, _filtered())


@pytest.mark.parametrize(("text", "name"), [
    ("rev FILTER (WHERE status = 'ok')", "rev_filter_status_ok"),
    ("(sum(amount) / count(*)) FILTER (WHERE status = 'ok')", "amount_sum_count_filter_status_ok"),
])
def test_a_filtered_term_is_named_by_its_term_and_condition(text: str, name: str) -> None:
    assert name_of_parsed(syntax.parse_expr(text)) == name
