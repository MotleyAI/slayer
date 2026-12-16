"""One query namespace: every position reads the names a query's entries declare.

Spec: queries/references › A bare name is a metric; › Pre-2.0 root-relative spellings convert;
queries/model-scoped-metrics › A bare name resolves as alias, then model-scoped metric.
Seed: ``tests/_query_namespace_fixtures.py``; Appendix B: ``sum(orders.amount)`` = 650 over 4 customers.
"""

from __future__ import annotations

import warnings
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import (
    ComputedDimensionError,
    DuplicateMetricNameError,
    MetricCycleError,
    NameCollisionError,
    UnknownMetricError,
)
from slayer.core.query import SlayerQuery
from slayer.engine.extensions import query_names
from slayer.engine.legacy_references import AnchorNames, Conversions, convert_text
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import document_engine
from tests._dev2420_fixtures import assert_same_outcome, by_key, outcome
from tests._deprecated_input_helpers import deprecated_in
from tests._module_engines import MODULE_LOOP, checked
from tests._query_namespace_fixtures import BACKENDS, m, tpch_engine

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
RPC = "revenue_per_customer"
TD_MONTH = {"field": "orders.ordered_at", "granularity": "month"}


@SHARED
async def seed(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(tpch_engine(request.param)) as engine:
        yield engine


@SHARED
async def with_amount_sum_field(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(tpch_engine(request.param, orders_amount_sum_field=True)) as engine:
        yield engine


@SHARED
async def with_short_form_metrics(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(tpch_engine(request.param, orders_short_form_metrics=True)) as engine:
        yield engine


@SHARED
async def sales(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(document_engine(backend=request.param)) as engine:
        yield engine


def orders(**body: Any) -> dict[str, Any]:
    return {"population": "orders", **body}


async def execute(engine: SlayerQueryEngine, query: dict[str, Any]) -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return await engine.execute(SlayerQuery.model_validate(query))


# --------------------------------------------------------------------------- #
# queries/references › A bare name is a metric
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestDeclaredNames:
    async def test_an_alias_is_referenced_bare(self, seed: SlayerQueryEngine) -> None:
        o = await outcome(seed, orders(dimensions=["orders.status"], metrics=[m("orders.total_revenue", "revenue")],
                                       filters=["revenue > 100"], order=[{"field": "revenue"}]))
        assert by_key(o, "orders.status") == {("ok",): (170.0,)}

    async def test_an_unknown_bare_name_suggests_qualified_names(self, seed: SlayerQueryEngine) -> None:
        with pytest.raises(UnknownMetricError) as err:
            await execute(seed, {"metrics": ["max(amount)"]})
        message = str(err.value)
        assert "'amount'" in message
        assert "orders.amount" in message
        assert "returns.amount" in message

    async def test_a_metric_reads_sibling_metric_aliases(self, seed: SlayerQueryEngine) -> None:
        named = await outcome(seed, orders(dimensions=["orders.status"], metrics=[
            m("sum(orders.quantity)", "qty"), m("count(orders.*)", "n"), m("qty / n", "qty_per_order")]))
        longhand = await outcome(seed, orders(dimensions=["orders.status"], metrics=[
            m("sum(orders.quantity)", "qty"), m("count(orders.*)", "n"),
            m("sum(orders.quantity) / count(orders.*)", "qty_per_order")]))
        assert_same_outcome(named, longhand, same_sql=False)
        assert by_key(named, "orders.status") == {("new",): (6, 2, 3.0), ("ok",): (17, 5, 3.4)}

    async def test_a_transform_reads_a_metric_alias(self, seed: SlayerQueryEngine) -> None:
        named = await outcome(seed, orders(time_dimensions=[TD_MONTH], metrics=[
            m("orders.total_revenue", "rev"), m("change_pct(rev)", "growth")]))
        longhand = await outcome(seed, orders(time_dimensions=[TD_MONTH], metrics=[
            m("orders.total_revenue", "rev"), m("change_pct(orders.total_revenue)", "growth")]))
        assert longhand.error is None
        assert_same_outcome(named, longhand, same_sql=False)

    async def test_a_forward_reference_resolves(self, seed: SlayerQueryEngine) -> None:
        forward = await outcome(seed, orders(dimensions=["orders.status"], metrics=[
            m("qty / n", "qty_per_order"), m("sum(orders.quantity)", "qty"), m("count(orders.*)", "n")]))
        assert forward.columns == ["orders.status", "qty_per_order", "qty", "n"]
        assert by_key(forward, "orders.status") == {("new",): (3.0, 6, 2), ("ok",): (3.4, 17, 5)}

    async def test_names_reading_each_other_in_a_cycle_are_refused(self, seed: SlayerQueryEngine) -> None:
        query = orders(metrics=[m("b + 1", "a"), m("a * 2", "b")])
        with pytest.raises(MetricCycleError) as err:
            await execute(seed, query)
        assert err.value.chain == ["a", "b", "a"]

    async def test_an_entry_never_reads_its_own_name(self, seed: SlayerQueryEngine) -> None:
        resp = await execute(seed, orders(metrics=[m("total_revenue", "total_revenue")]))
        assert resp.columns == ["total_revenue"]
        assert [float(r["total_revenue"]) for r in resp.data] == [215.0]
        assert [w.old for w in deprecated_in(resp.warnings)] == ["total_revenue"]

    async def test_a_filter_and_an_order_key_read_a_time_dimension_name(self, seed: SlayerQueryEngine) -> None:
        rest = {"metrics": ["count(orders.*)"], "filters": ["order_year >= DATE '2024-01-01'"],
                "order": [{"field": "order_year", "direction": "desc"}]}
        named = await outcome(seed, orders(
            time_dimensions=[{"field": "orders.ordered_at", "granularity": "year", "alias": "order_year"}], **rest))
        longhand = await outcome(seed, orders(
            dimensions=[{"field": "date_trunc('year', orders.ordered_at)", "alias": "order_year"}], **rest))
        assert_same_outcome(named, longhand, ordered=True, same_sql=False)
        assert [r[1] for r in named.rows] == [2, 4]

    async def test_an_unaliased_time_dimension_key_reads_its_field(self, seed: SlayerQueryEngine) -> None:
        o = await outcome(seed, orders(time_dimensions=[TD_MONTH], metrics=["count(orders.*)"],
                                       filters=["orders.ordered_at >= DATE '2024-01-15'"]))
        assert by_key(o, "orders.ordered_at") == {
            ("2024-01-01 00:00:00",): (1,), ("2024-02-01 00:00:00",): (1,), ("2024-03-01 00:00:00",): (1,),
            ("2025-01-01 00:00:00",): (1,), ("2025-02-01 00:00:00",): (1,)}

    async def test_a_metric_reads_a_dimension_and_a_time_dimension_name(self, seed: SlayerQueryEngine) -> None:
        frame = {"dimensions": [{"field": "orders.status", "alias": "st"}],
                 "time_dimensions": [{**TD_MONTH, "alias": "m"}]}
        named = await outcome(seed, orders(**frame, metrics=[m("count_distinct(st)", "cd"), m("max(m)", "mx")]))
        longhand = await outcome(seed, orders(**frame, metrics=[
            m("count_distinct(orders.status)", "cd"), m("max(date_trunc('month', orders.ordered_at))", "mx")]))
        assert longhand.error is None
        assert_same_outcome(named, longhand, same_sql=False)

    async def test_a_computed_dimension_reads_another_dimension_name(self, seed: SlayerQueryEngine) -> None:
        def query(second: str) -> dict[str, Any]:
            return orders(dimensions=[{"field": "upper(orders.status)", "alias": "us"},
                                      {"field": second, "alias": "us_x"}], metrics=["count(orders.*)"])

        named = await outcome(seed, query("us || '-x'"))
        assert_same_outcome(named, await outcome(seed, query("upper(orders.status) || '-x'")), same_sql=False)
        assert by_key(named, "us_x") == {("NEW-x",): ("NEW", 2), ("OK-x",): ("OK", 5)}

    async def test_a_computed_dimension_reading_a_metric_name_keeps_the_grain_rule(
            self, seed: SlayerQueryEngine) -> None:
        def query(dimension: str) -> dict[str, Any]:
            return orders(dimensions=[{"field": dimension, "alias": "d"}], metrics=[m("sum(orders.amount)", "tot")])

        named = await outcome(seed, query("tot * 2"))
        longhand = await outcome(seed, query("sum(orders.amount) * 2"))
        assert longhand.error is ComputedDimensionError
        assert named.error is ComputedDimensionError

    async def test_a_derived_result_key_is_a_name(self, seed: SlayerQueryEngine) -> None:
        o = await outcome(seed, orders(dimensions=["orders.status"],
                                       metrics=["sum(orders.amount)", m("orders.amount_sum * 2", "twice")]))
        assert by_key(o, "orders.status") == {("new",): (45.0, 90.0), ("ok",): (170.0, 340.0)}

    async def test_a_field_reads_before_a_derived_key_of_the_same_spelling(
            self, with_amount_sum_field: SlayerQueryEngine) -> None:
        o = await outcome(with_amount_sum_field, orders(dimensions=["orders.status"], metrics=["sum(orders.amount)"],
                                                        filters=["orders.amount_sum > 0"]))
        assert o.columns == ["orders.status", "orders.amount_sum"]
        assert by_key(o, "orders.status") == {("ok",): (65.0,)}

    async def test_a_name_two_entries_share_is_refused_where_read(self, seed: SlayerQueryEngine) -> None:
        expr = "coalesce(orders.shipped_at, orders.ordered_at)"
        query = orders(time_dimensions=[{"field": expr, "granularity": "month"}, {"field": expr, "granularity": "year"}],
                       metrics=["count(orders.*)"])
        assert (await outcome(seed, query)).error is None
        with pytest.raises(NameCollisionError) as err:
            await execute(seed, {**query, "filters": ["orders.coalesce_shipped_at_ordered_at >= DATE '2024-01-01'"]})
        message = str(err.value)
        assert "month" in message
        assert "year" in message


# --------------------------------------------------------------------------- #
# Collision precedence
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestCollisions:
    async def test_identical_entries_merge_into_one_name(self, seed: SlayerQueryEngine) -> None:
        o = await outcome(seed, orders(dimensions=["orders.status"], metrics=[
            "sum(orders.amount)", "sum(orders.amount)", m("orders.amount_sum * 2", "twice")]))
        assert o.columns == ["orders.status", "orders.amount_sum", "twice"]
        assert by_key(o, "orders.status") == {("new",): (45.0, 90.0), ("ok",): (170.0, 340.0)}

    @pytest.mark.parametrize(("query", "error"), [
        (orders(metrics=[m("sum(orders.amount)", "x"), m("count(orders.*)", "x")]), DuplicateMetricNameError),
        (orders(dimensions=[{"field": "orders.status", "alias": "x"}], metrics=[m("count(orders.*)", "x")]),
         NameCollisionError),
        (orders(dimensions=["orders.status"], metrics=[m("sum(orders.amount)", "s"), m("sum(orders.amount)", "s")]),
         NameCollisionError),
    ], ids=["two_metric_aliases", "dimension_and_metric_alias", "two_identical_aliased_metrics"])
    async def test_declaration_time_collisions_are_unchanged(self, seed: SlayerQueryEngine, query: dict[str, Any],
                                                             error: type[Exception]) -> None:
        assert (await outcome(seed, query)).error is error


# --------------------------------------------------------------------------- #
# queries/references › Pre-2.0 root-relative spellings convert
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_result_key_short_form_converts(seed: SlayerQueryEngine) -> None:
    frame = {"dimensions": ["orders.status"], "metrics": ["sum(orders.amount)", "count(orders.*)"]}
    resp = await execute(seed, orders(**frame, filters=["amount_sum > 10"], order=[{"field": "count"}]))
    twin = await execute(seed, orders(**frame, filters=["orders.amount_sum > 10"], order=[{"field": "orders._count"}]))
    assert resp.columns == twin.columns
    assert resp.data == twin.data
    assert sorted((w.old, w.new) for w in deprecated_in(resp.warnings)) == [("count", "orders._count")]
    assert not deprecated_in(twin.warnings)


@MODULE_LOOP
async def test_a_qualified_count_short_form_converts(seed: SlayerQueryEngine) -> None:
    frame = {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}
    resp = await execute(seed, orders(**frame, order=[{"field": "orders.count", "direction": "desc"}]))
    twin = await execute(seed, orders(**frame, order=[{"field": "orders._count", "direction": "desc"}]))
    assert resp.data == twin.data
    assert [(w.old, w.new) for w in deprecated_in(resp.warnings)] == [("orders.count", "orders._count")]


@MODULE_LOOP
async def test_a_templated_metric_key_is_a_name(seed: SlayerQueryEngine) -> None:
    o = await outcome(seed, orders(dimensions=["orders.status"], variables={"factor": 2}, metrics=[
        "sum(orders.amount) * {factor}", m("orders.amount_sum_factor + 1", "plus_one")]))
    assert o.error is None
    assert by_key(o, "orders.status") == {("new",): (90.0, 91.0), ("ok",): (340.0, 341.0)}


@MODULE_LOOP
async def test_main_time_dimension_reads_a_dimension_name(seed: SlayerQueryEngine) -> None:
    def query(main: str) -> dict[str, Any]:
        return orders(time_dimensions=[{**TD_MONTH, "alias": "m"},
                                       {"field": "orders.shipped_at", "granularity": "month", "alias": "s"}],
                      dimensions=[{"field": "m", "alias": "axis"}],
                      metrics=[m("cumsum(count(orders.*))", "c")], main_time_dimension=main)
    named, direct = await outcome(seed, query("axis")), await outcome(seed, query("m"))
    assert direct.error is None
    assert_same_outcome(named, direct)


@MODULE_LOOP
async def test_a_name_read_inside_another_datasets_aggregation(seed: SlayerQueryEngine) -> None:
    st = {"field": "orders.status", "alias": "st"}
    named = await outcome(seed, orders(dimensions=[st], metrics=[
        m("sum(lineitem.extended_price) FILTER (WHERE st = 'ok')", "v")]))
    longhand = await outcome(seed, orders(dimensions=[st], metrics=[
        m("sum(lineitem.extended_price) FILTER (WHERE lineitem.orders.status = 'ok')", "v")]))
    assert longhand.error is None
    assert_same_outcome(named, longhand, same_sql=False)


@MODULE_LOOP
@pytest.mark.parametrize("weight", ["weight='wt'", "'wt'"], ids=["keyword", "positional"])
async def test_a_quoted_argument_reads_a_later_name(seed: SlayerQueryEngine, weight: str) -> None:
    band = {"field": f"coalesce(weighted_avg(orders.amount, {weight}, partition_by=[]), 0)", "alias": "band"}
    wt = {"field": "orders.quantity", "alias": "wt"}
    forward = await outcome(seed, orders(dimensions=[band, wt], metrics=["count(orders.*)"]))
    backward = await outcome(seed, orders(dimensions=[wt, band], metrics=["count(orders.*)"]))
    assert forward.error is None
    assert by_key(forward, "wt") == by_key(backward, "wt")


def test_a_short_form_converts_to_a_quoted_key() -> None:
    query = SlayerQuery.model_validate({"population": "Order Items", "metrics": ['count("Order Items".*)']})
    shorts = dict(next(e for e in query_names(query) if e.kind == "metric").short_forms)
    assert shorts == {"count": '"Order Items"._count'}
    converted = convert_text("count > 100", population="Order Items", aliases=[],
                             anchors=AnchorNames(names=frozenset()), conversions=Conversions(report=False),
                             short_forms=shorts)
    assert converted == '"Order Items"._count > 100'


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "short", "key"), [
    ("count(orders.*)", "count", "orders._count"), ("count(orders.*)", "orders.count", "orders._count")])
async def test_a_short_form_spelling_a_population_metric_is_refused(
        with_short_form_metrics: SlayerQueryEngine, metric: str, short: str, key: str) -> None:
    query = orders(dimensions=["orders.status"], metrics=[metric], filters=[f"{short} > 100"])
    with pytest.raises(NameCollisionError) as raised:
        await execute(with_short_form_metrics, query)
    assert f"'{metric}'" in str(raised.value)
    assert f"'{key}'" in str(raised.value)


@MODULE_LOOP
async def test_a_filter_reads_a_derived_name_before_a_population_metric(
        with_short_form_metrics: SlayerQueryEngine) -> None:
    named = await outcome(with_short_form_metrics, orders(dimensions=["orders.status"], metrics=["sum(orders.amount)"],
                                                          filters=["amount_sum > 100"]))
    assert by_key(named, "orders.status") == {("ok",): (170.0,)}


@MODULE_LOOP
async def test_an_entry_still_reads_the_population_metric_of_its_short_form(
        with_short_form_metrics: SlayerQueryEngine) -> None:
    """Inside an entry the population's metric reads first, so no short form is read there."""
    o = await outcome(with_short_form_metrics, orders(dimensions=["orders.status"], metrics=[
        "sum(orders.amount)", m("amount_sum * 1", "n")]))
    assert by_key(o, "orders.status") == {("new",): (45.0, 2), ("ok",): (170.0, 5)}


# --------------------------------------------------------------------------- #
# queries/references › An order key reads the result column first
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestOrderKeysReadResultColumns:
    async def test_an_order_key_on_a_time_dimension_key_sorts_by_its_bucket(self, seed: SlayerQueryEngine) -> None:
        resp = await execute(seed, orders(time_dimensions=[TD_MONTH], metrics=["count(orders.*)"],
                                          order=[{"field": "orders.ordered_at", "direction": "desc"}]))
        months = [r["orders.ordered_at"] for r in resp.data]
        assert months == sorted(months, reverse=True)
        assert "max(" not in resp.sql.lower()

    async def test_an_order_key_reads_a_flattened_column_name(self, seed: SlayerQueryEngine) -> None:
        q = {"population": "lineitem", "dimensions": ["lineitem.orders.status"], "metrics": ["count(lineitem.*)"]}
        flat = await execute(seed, {**q, "order": [{"field": "lineitem.orders__status", "direction": "desc"}]})
        dotted = await execute(seed, {**q, "order": [{"field": "lineitem.orders.status", "direction": "desc"}]})
        assert flat.data == dotted.data
        assert [r["lineitem.orders.status"] for r in flat.data] == ["ok", "new"]

    async def test_a_filter_on_the_same_key_still_reads_the_field(self, seed: SlayerQueryEngine) -> None:
        resp = await execute(seed, orders(time_dimensions=[TD_MONTH], metrics=["count(orders.*)"],
                                          filters=["orders.ordered_at >= DATE '2024-01-15'"],
                                          order=[{"field": "orders.ordered_at"}]))
        assert "date_trunc" not in resp.sql.lower().split("where", 1)[1].split("group by", 1)[0]


# --------------------------------------------------------------------------- #
# queries/model-scoped-metrics
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestModelScopedMetrics:
    async def test_a_sibling_alias_shadows_a_model_scoped_metric_inside_a_metric(
            self, sales: SlayerQueryEngine) -> None:
        resp = await execute(sales, {"metrics": [m("sum(orders.amount)", RPC), m(f"{RPC} * 2", "twice")]})
        assert [float(r["twice"]) for r in resp.data] == [1300.0]

    async def test_an_entry_aliased_as_a_model_scoped_metric_reads_the_metric(self, sales: SlayerQueryEngine) -> None:
        resp = await execute(sales, {"metrics": [m(RPC, RPC)]})
        assert resp.columns == [RPC]
        assert [float(r[RPC]) for r in resp.data] == [162.5]


# --------------------------------------------------------------------------- #
# Reported repros over the TPC-H shape
# --------------------------------------------------------------------------- #
LINEITEM_YEAR = {"population": "lineitem", "time_dimensions": [{"field": "orders.ordered_at", "granularity": "year"}]}


@MODULE_LOOP
class TestReportedRepros:
    async def test_metric_reads_metric_alias(self, seed: SlayerQueryEngine) -> None:
        resp = await execute(seed, {"population": "lineitem", "metrics": [
            m("sum(lineitem.quantity)", "qty"), m("count(lineitem.*)", "line_count"),
            m("qty / line_count", "qty_per_line")]})
        assert [float(r["qty_per_line"]) for r in resp.data] == [4.0]

    async def test_transform_reads_metric_alias(self, seed: SlayerQueryEngine) -> None:
        named = await outcome(seed, {**LINEITEM_YEAR, "metrics": [m("lineitem.revenue", "rev"),
                                                                  m("change_pct(rev)", "g")]})
        longhand = await outcome(seed, {**LINEITEM_YEAR, "metrics": [m("lineitem.revenue", "rev"),
                                                                     m("change_pct(lineitem.revenue)", "g")]})
        assert longhand.error is None
        assert_same_outcome(named, longhand, same_sql=False)

    async def test_entry_aliased_as_the_population_metric_is_unchanged(self, seed: SlayerQueryEngine) -> None:
        resp = await execute(seed, {**LINEITEM_YEAR, "metrics": [m("revenue", "revenue"),
                                                                 m("change_pct(revenue)", "g")]})
        twin = await execute(seed, {**LINEITEM_YEAR, "metrics": [m("lineitem.revenue", "revenue"),
                                                                 m("change_pct(lineitem.revenue)", "g")]})
        assert resp.data == twin.data
        assert {w.old for w in deprecated_in(resp.warnings)} == {"revenue"}

    async def test_filter_reads_time_dimension_alias(self, seed: SlayerQueryEngine) -> None:
        rest = {"population": "lineitem", "metrics": [m("lineitem.revenue", "rev")],
                "filters": ["order_year >= DATE '2024-01-01'"], "order": [{"field": "order_year"}]}
        named = await outcome(seed, {**rest, "time_dimensions": [
            {"field": "orders.ordered_at", "granularity": "year", "alias": "order_year"}]})
        longhand = await outcome(seed, {**rest, "dimensions": [
            {"field": "date_trunc('year', orders.ordered_at)", "alias": "order_year"}]})
        assert_same_outcome(named, longhand, ordered=True, same_sql=False)
        assert [r[1] for r in named.rows] == [150.0, 70.0]
