"""A saved metric reference is legal wherever its formula is, and equals the formula written out there.

Spec: queries/saved-measures › Position parity and resolution order; queries/model-scoped-metrics.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import (
    AggArgumentError,
    AggregationFilterError,
    ComputedDimensionError,
    DistinctDimensionValuesError,
    MetricCycleError,
)
from slayer.core.models import DatasetMetric
from slayer.core.query import SlayerQuery
from slayer.engine.field_dependency import check_evaluated_metrics
from slayer.engine.population.inference import _is_saved_metric_ref
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1866_fixtures import make_inference_storage
from tests._dev2243_fixtures import document_engine
from tests._dev2277_fixtures import response_conversions
from tests._dev2420_fixtures import (
    BACKENDS,
    CROSS,
    CROSS_KINDS,
    DIMENSION_POSITIONS,
    LOCAL,
    LOCAL_KINDS,
    MODEL,
    MODEL_KINDS,
    ORDERS_METRICS,
    POSITIONS,
    ROOTLESS_BESIDE,
    SCALED,
    assert_same_outcome,
    by_key,
    case_variant_datasets,
    case_variant_engine,
    cross_engine,
    nested_engine,
    orders_dataset,
    orders_engine,
    outcome,
    shop_engine,
)
from tests._engine_helpers import owned_query_engine
from tests._module_engines import MODULE_LOOP, checked
from tests._slayer_sql_harvest import strict_round_trip

N = {"metric": "count(orders.*)", "alias": "n"}
BY_RC = {"population": "orders", "dimensions": ["orders.region", "orders.city"], "metrics": [N]}
BY_REGION = {"population": "orders", "dimensions": ["orders.region"]}
ORDERED = {"order_key"}


@pytest.fixture(autouse=True)
def _through_slayer_sql() -> Generator[None]:
    """Every query a test runs prints as a SLayer SQL statement returning its rows and SQL."""
    with strict_round_trip(rows=True):
        yield


#: Read-only engines, one per backend per module; a test that writes takes a private one.
SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(orders_engine(request.param)) as engine:
        yield engine


@pytest.fixture(params=BACKENDS)
async def private_local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with orders_engine(request.param) as engine:
        yield engine


@SHARED
async def cross(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cross_engine(request.param)) as engine:
        yield engine


@SHARED
async def scaled(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(orders_engine(request.param, metrics=[*ORDERS_METRICS, SCALED])) as engine:
        yield engine


@SHARED
async def shop(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(shop_engine(request.param)) as engine:
        yield engine


@SHARED
async def sales(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(document_engine(backend=request.param)) as engine:
        yield engine


@SHARED
async def nested(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(nested_engine(request.param)) as engine:
        yield engine


@SHARED
async def case_variant(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(case_variant_engine(request.param)) as engine:
        yield engine


def _x(metric: str) -> dict[str, str]:
    return {"metric": metric, "alias": "x"}


# --------------------------------------------------------------------------- #
# Every position × metric kind: same rows and SQL as the formula, or the same error type.
# --------------------------------------------------------------------------- #
#: A bare name converts only when the query names a population.
_LOCAL_CASES = [(p, k) for p in POSITIONS for k in LOCAL_KINDS if not (k == "bare" and p == "rootless_filter")]


@MODULE_LOOP
@pytest.mark.parametrize(("position", "kind"), _LOCAL_CASES)
async def test_a_local_reference_equals_its_formula_in_every_position(
        local: SlayerQueryEngine, position: str, kind: str) -> None:
    ref, longhand, lit = LOCAL_KINDS[kind]
    build = POSITIONS[position]
    assert_same_outcome(await outcome(local, build(LOCAL, ref, lit)), await outcome(local, build(LOCAL, longhand, lit)),
                        ordered=position in ORDERED)


@MODULE_LOOP
@pytest.mark.parametrize("kind", list(CROSS_KINDS))
@pytest.mark.parametrize("position", list(POSITIONS))
async def test_a_cross_dataset_reference_equals_its_formula_in_every_position(
        cross: SlayerQueryEngine, position: str, kind: str) -> None:
    ref, longhand, lit = CROSS_KINDS[kind]
    build = POSITIONS[position]
    assert_same_outcome(await outcome(cross, build(CROSS, ref, lit)), await outcome(cross, build(CROSS, longhand, lit)),
                        ordered=position in ORDERED)


@MODULE_LOOP
@pytest.mark.parametrize("kind", list(MODEL_KINDS))
@pytest.mark.parametrize("position", list(POSITIONS))
async def test_a_model_scoped_reference_equals_its_formula_in_every_position(
        sales: SlayerQueryEngine, position: str, kind: str) -> None:
    ref, longhand, lit = MODEL_KINDS[kind]
    build = POSITIONS[position]
    assert_same_outcome(await outcome(sales, build(MODEL, ref, lit)), await outcome(sales, build(MODEL, longhand, lit)),
                        ordered=position in ORDERED, same_sql=False)


@MODULE_LOOP
@pytest.mark.parametrize("kind", [k for k in LOCAL_KINDS if k != "bare"])
@pytest.mark.parametrize("position", list(DIMENSION_POSITIONS))
async def test_a_reference_as_a_dimension_equals_its_formula_keyed_as_written(
        local: SlayerQueryEngine, position: str, kind: str) -> None:
    ref, longhand, lit = LOCAL_KINDS[kind]
    build = DIMENSION_POSITIONS[position]
    name, hand = await outcome(local, build(LOCAL, ref, lit)), await outcome(local, build(LOCAL, longhand, lit))
    assert_same_outcome(name, hand, same_keys=False, same_sql=False)
    if hand.error is None:
        assert ref in name.columns


@MODULE_LOOP
@pytest.mark.parametrize("kind", list(CROSS_KINDS))
async def test_a_cross_dataset_reference_as_a_dimension_equals_its_formula(cross: SlayerQueryEngine, kind: str) -> None:
    ref, longhand, lit = CROSS_KINDS[kind]
    build = DIMENSION_POSITIONS["dimension"]
    frame = CROSS.model_copy(update={"dim": "orders.status"})
    assert_same_outcome(await outcome(cross, build(frame, ref, lit)), await outcome(cross, build(frame, longhand, lit)),
                        same_keys=False, same_sql=False)


# --------------------------------------------------------------------------- #
# The issue's queries and the spec's scenarios, with their values pinned.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_saved_metric_in_a_filter_equals_its_formula(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_RC, "filter": ["orders.rev > 50"]})
    assert_same_outcome(name, await outcome(local, {**BY_RC, "filter": ["sum(orders.amount) > 50"]}))
    assert name.columns == ["orders.region", "orders.city", "n"]
    assert set(by_key(name, "orders.region", "orders.city")) == {("North", "B"), ("South", "D")}


@MODULE_LOOP
async def test_a_saved_metric_as_an_order_key_equals_its_formula(local: SlayerQueryEngine) -> None:
    def query(key: str) -> dict[str, Any]:
        return {**BY_RC, "order": [{"field": key, "direction": "desc"}, {"field": "orders.city"}]}

    name = await outcome(local, query("orders.rev"))
    assert_same_outcome(name, await outcome(local, query("sum(orders.amount)")), ordered=True)
    assert name.columns == ["orders.region", "orders.city", "n"]
    assert [r[:2] for r in name.rows] == [("North", "B"), ("South", "D"), ("South", "C"), ("North", "A")]


@MODULE_LOOP
async def test_a_saved_metric_as_an_aggregation_source_equals_its_formula(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_REGION, "metrics": [_x("avg(orders.rc_total)")]})
    hand = await outcome(local, {**BY_REGION, "metrics": [
        _x("avg(sum(orders.amount, partition_by=[orders.region, orders.city]))")]})
    assert_same_outcome(name, hand)
    assert by_key(name, "orders.region") == {("North",): (52.5,), ("South",): (55.0,)}


@MODULE_LOOP
async def test_a_saved_metric_as_an_aggregation_argument_equals_its_formula(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_REGION, "metrics": [_x("weighted_avg(orders.amount, weight=orders.city_total)")]})
    hand = await outcome(local, {**BY_REGION, "metrics": [
        _x("weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.city))")]})
    assert_same_outcome(name, hand)
    assert by_key(name, "orders.region") == {("North",): (25.0,), ("South",): (38.125,)}


@MODULE_LOOP
async def test_a_saved_metric_inside_an_expression_in_an_aggregation_source(local: SlayerQueryEngine) -> None:
    def query(operand: str) -> dict[str, Any]:
        return {**BY_REGION, "metrics": [_x(f"sum(CASE WHEN {operand} > 50 THEN orders.amount ELSE 0 END)")]}

    hand = await outcome(local, query("sum(orders.amount, partition_by=orders.city)"))
    assert hand.error is None
    assert_same_outcome(await outcome(local, query("orders.city_total")), hand)


@MODULE_LOOP
async def test_an_aggregating_saved_metric_over_another_aggregation(cross: SlayerQueryEngine) -> None:
    name = await outcome(cross, {"population": "orders", "dimensions": ["customers.tier"],
                                 "metrics": [_x("sum(customers.aov)")]})
    hand = await outcome(cross, {"population": "orders", "dimensions": ["customers.tier"],
                                 "metrics": [_x("sum(sum(customers.spend) / count(customers.*))")]})
    assert_same_outcome(name, hand)


@MODULE_LOOP
async def test_a_partition_key_follows_the_formulas_type(local: SlayerQueryEngine) -> None:
    def query(key: str) -> dict[str, Any]:
        return {"population": "orders", "dimensions": ["orders.region", "orders.status"],
                "metrics": [_x(f"sum(orders.amount, partition_by={key})")]}

    grp = await outcome(local, query("orders.grp"))
    assert_same_outcome(grp, await outcome(local, query("orders.status")))
    assert by_key(grp, "orders.region", "orders.status")[("North", "ok")] == (170.0,)
    rev, hand = await outcome(local, query("orders.rev")), await outcome(local, query("sum(orders.amount)"))
    assert hand.error is None
    assert hand.rows == [("North", "new", 20.0), ("North", "ok", 170.0), ("South", "new", 25.0), ("South", "ok", 170.0)]
    assert_same_outcome(rev, hand)


@MODULE_LOOP
async def test_a_partition_key_naming_a_saved_metric_dimension(local: SlayerQueryEngine) -> None:
    def query(dim: str) -> dict[str, Any]:
        return {"population": "orders", "dimensions": ["orders.region", "orders.status", dim],
                "metrics": [{"metric": f"sum(orders.amount, partition_by={dim})", "alias": "s"}]}

    name = await outcome(local, query("orders.by_status"))
    hand = await outcome(local, query("sum(orders.amount, partition_by=orders.status)"))
    assert hand.error is None
    assert_same_outcome(name, hand, same_keys=False, same_sql=False)


@MODULE_LOOP
async def test_a_plain_dimension_entry_naming_a_saved_metric(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {"population": "orders", "dimensions": ["orders.status", "orders.by_status"]})
    hand = await outcome(local, {"population": "orders",
                                 "dimensions": ["orders.status", "sum(orders.amount, partition_by=orders.status)"]})
    assert_same_outcome(name, hand, same_keys=False, same_sql=False)
    assert name.columns == ["orders.status", "orders.by_status"]
    assert set(name.rows) == {("new", 45.0), ("ok", 170.0)}
    rev = await outcome(local, {"population": "orders", "dimensions": ["orders.rev"], "metrics": [N]})
    hand = await outcome(local, {"population": "orders", "dimensions": ["sum(orders.amount)"], "metrics": [N]})
    assert hand.error is ComputedDimensionError
    assert_same_outcome(rev, hand)


@MODULE_LOOP
async def test_a_time_dimension_field_naming_a_saved_metric(local: SlayerQueryEngine) -> None:
    def query(field: str) -> dict[str, Any]:
        return {"population": "orders", "time_dimensions": [{"field": field, "granularity": "month"}], "metrics": [N]}

    placed = await outcome(local, query("orders.placed"))
    assert_same_outcome(placed, await outcome(local, query("orders.created_at")), same_keys=False, same_sql=False)
    assert placed.columns == ["orders.placed", "n"]
    assert [r[1] for r in sorted(placed.rows)] == [3, 2, 2]
    rev, hand = await outcome(local, query("orders.rev")), await outcome(local, query("sum(orders.amount)"))
    assert hand.error is ComputedDimensionError
    assert_same_outcome(rev, hand)


@MODULE_LOOP
@pytest.mark.parametrize("variant", [
    {"granularity": "week"},
    {"granularity": "fortnight"},
    {"granularity": "month", "date_range": ["2024-02-01", "2024-03-31"]},
    {"granularity": "day", "time_zone": "America/New_York"},
], ids=["week", "unknown_granularity", "date_range", "time_zone"])
async def test_a_row_level_metric_time_dimension_keeps_the_fields_checks(
        local: SlayerQueryEngine, variant: dict[str, Any]) -> None:
    def query(field: str) -> dict[str, Any]:
        td = {k: v for k, v in variant.items() if k != "time_zone"}
        zone = {"time_zone": variant["time_zone"]} if "time_zone" in variant else {}
        return {"population": "orders", "time_dimensions": [{"field": field, **td}], "metrics": [N], **zone}

    assert_same_outcome(await outcome(local, query("orders.placed")), await outcome(local, query("orders.created_at")),
                        same_keys=False, same_sql=False)


@MODULE_LOOP
async def test_a_saved_metric_in_a_filter_clause_is_refused_as_its_formula_is(local: SlayerQueryEngine) -> None:
    name = await outcome(local, {**BY_REGION, "metrics": [_x("sum(orders.amount) FILTER (WHERE orders.rev > 100)")]})
    hand = await outcome(local, {**BY_REGION, "metrics": [
        _x("sum(orders.amount) FILTER (WHERE sum(orders.amount) > 100)")]})
    assert hand.error is AggregationFilterError
    assert_same_outcome(name, hand)


@MODULE_LOOP
async def test_a_metric_crossing_a_relationship_as_an_aggregation_source_reads_the_same_dataset(
        cross: SlayerQueryEngine) -> None:
    def query(source: str) -> dict[str, Any]:
        return {"population": "orders", "dimensions": ["customers.tier"], "metrics": [_x(f"max({source})")]}

    hand = await outcome(cross, query("sum(customers.regions.pop)"))
    assert hand.error is None
    assert_same_outcome(await outcome(cross, query("customers.pop_total")), hand)


@MODULE_LOOP
async def test_a_composing_metric_in_a_filter(shop: SlayerQueryEngine) -> None:
    base = {"population": "orders", "dimensions": ["orders.customer.name"], "to_many_handling": "associate"}
    entry = await outcome(shop, {**base, "metrics": ["orders.customer.latest_total"]})
    expected = {r[0] for r in entry.rows if r[1] is not None and r[1] > 10}
    assert expected == {"ann"}
    filtered = await outcome(shop, {**base, "metrics": [N], "filter": ["orders.customer.latest_total > 10"]})
    assert filtered.error is None, filtered
    assert {r[0] for r in filtered.rows} == expected


@MODULE_LOOP
async def test_a_downstream_stage_reads_a_saved_metric(local: SlayerQueryEngine) -> None:
    def stages(cond: str) -> list[dict[str, Any]]:
        return [{"name": "s1", "population": "orders", "dimensions": ["orders.region"], "metrics": [_x("count(orders.*)")]},
                {"population": "orders", "dimensions": ["orders.region"], "metrics": [N], "filter": [cond]}]

    hand = await outcome(local, stages("sum(orders.amount) > 0"))
    assert hand.error is None
    assert_same_outcome(await outcome(local, stages("orders.rev > 0")), hand)


async def test_a_stored_metric_aggregates_another(private_local: SlayerQueryEngine) -> None:
    await private_local.save_dataset(orders_dataset(metrics=[
        *ORDERS_METRICS[:3], DatasetMetric(name="avg_city", expression="avg(rc_total)")]))
    resp = await outcome(private_local, {**BY_REGION, "metrics": ["orders.avg_city"]})
    assert resp.columns == ["orders.region", "orders.avg_city"]
    assert by_key(resp, "orders.region") == {("North",): (52.5,), ("South",): (55.0,)}


# --------------------------------------------------------------------------- #
# Cycles, siblings and diamonds; variables.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("query", [
    {**BY_REGION, "metrics": ["orders.cyc_a"]},
    {**BY_RC, "filter": ["orders.cyc_a > 0"]},
    {**BY_REGION, "metrics": [_x("weighted_avg(orders.amount, weight=orders.cyc_a)")]},
], ids=["metric_entry", "filter", "aggregation_argument"])
async def test_cycles_are_found_through_any_position(local: SlayerQueryEngine, query: dict[str, Any]) -> None:
    parsed = SlayerQuery.model_validate(query)
    with pytest.raises(MetricCycleError) as ei:
        await local.execute(parsed)
    assert "cyc_a" in str(ei.value)
    assert "cyc_b" in str(ei.value)


@MODULE_LOOP
@pytest.mark.parametrize(("ref", "longhand"), [
    ("orders.rev + orders.rev > 100", "sum(orders.amount) + sum(orders.amount) > 100"),
    ("orders.twice > 150", "sum(orders.amount) + sum(orders.amount) * 2 > 150"),
], ids=["sibling", "diamond"])
async def test_a_metric_referenced_twice_is_not_a_cycle(local: SlayerQueryEngine, ref: str, longhand: str) -> None:
    name = await outcome(local, {**BY_RC, "filter": [ref]})
    hand = await outcome(local, {**BY_RC, "filter": [longhand]})
    assert hand.error is None
    assert_same_outcome(name, hand, same_sql=False)
    assert set(by_key(name, "orders.region", "orders.city")) == {("North", "B"), ("South", "D")}


@MODULE_LOOP
@pytest.mark.parametrize("variables", [{"k": 2}, {"other": 1}], ids=["supplied", "missing"])
@pytest.mark.parametrize("position", ["filter", "order_key", "agg_keyword_arg"])
async def test_variables_inside_a_saved_metric_bind_in_every_position(
        scaled: SlayerQueryEngine, position: str, variables: dict[str, Any]) -> None:
    build = POSITIONS[position]
    assert_same_outcome(await outcome(scaled, build(LOCAL, "orders.scaled", "100"), variables=variables),
                        await outcome(scaled, build(LOCAL, "sum(orders.amount) * {k}", "100"), variables=variables),
                        ordered=position in ORDERED)


# --------------------------------------------------------------------------- #
# Spellings: bare names, AGG, result keys.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_bare_name_converts_in_a_filter_and_an_order_key(local: SlayerQueryEngine) -> None:
    def query(m: str) -> dict[str, Any]:
        return {**BY_RC, "filter": [f"{m} > 50"], "order": [{"field": m, "direction": "desc"}, {"field": "orders.city"}]}

    bare_query = SlayerQuery.model_validate(query("rev"))
    with pytest.warns(FutureWarning):
        bare = await local.execute(bare_query)
    assert ("rev", "orders.rev") in response_conversions(bare)
    qualified = await local.execute(SlayerQuery.model_validate(query("orders.rev")))
    assert bare.data == qualified.data


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "key"), [
    ("avg(orders.rc_total)", "orders.rc_total_avg"),
    ("AGG(orders.rev)", "orders.rev"),
    ({"metric": "avg(orders.rc_total)", "alias": "a"}, "a"),
], ids=["bare_source", "agg", "alias"])
async def test_a_reference_in_a_new_position_keys_by_its_spelling(
        local: SlayerQueryEngine, metric: Any, key: str) -> None:
    resp = await outcome(local, {**BY_REGION, "metrics": [metric]})
    assert resp.columns == ["orders.region", key], resp


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "key"), [
    ("avg(customers.aov)", "customers.aov_avg"),
    ("avg(orders.customers.aov)", "orders.customers.aov_avg"),
], ids=["short_form", "routed"])
async def test_a_cross_dataset_reference_as_a_source_keys_by_its_route(
        cross: SlayerQueryEngine, metric: str, key: str) -> None:
    resp = await outcome(cross, {"population": "orders", "dimensions": ["customers.tier"], "metrics": [metric]})
    assert resp.columns == ["customers.tier", key], resp


@MODULE_LOOP
async def test_a_hidden_order_key_adds_no_column(local: SlayerQueryEngine) -> None:
    resp = await outcome(local, {**BY_REGION, "metrics": [N], "order": [{"field": "orders.rev", "direction": "desc"}]})
    assert resp.columns == ["orders.region", "n"]
    assert resp.rows == [("South", 3), ("North", 4)]


# --------------------------------------------------------------------------- #
# A filter-only metric (formerly refused unless also projected), root-less included.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("extra", [
    {}, {"metrics": ["sum(orders.amount)"]}, {"dimensions": ["orders.status"]}, {"metrics": ["orders.revenue"]},
], ids=["filter_only", "other_metric", "dimension", "same_metric"])
async def test_a_root_less_filter_on_a_saved_metric_equals_its_formula(extra: dict[str, Any]) -> None:
    storage = await make_inference_storage()
    async with owned_query_engine(storage=storage) as engine:
        name = await engine.execute(SlayerQuery.model_validate({**extra, "filters": ["orders.revenue > 100"]}),
                                    dry_run=True)
        hand = await engine.execute(SlayerQuery.model_validate({**extra, "filters": ["sum(orders.amount) > 100"]}),
                                    dry_run=True)
    assert name.sql == hand.sql
    assert name.population == hand.population


# --------------------------------------------------------------------------- #
# Model-scoped metrics and AGG(d.m) in every position.
# --------------------------------------------------------------------------- #
RPC = "revenue_per_customer"
INLINE_RPC = "sum(orders.amount) / count(distinct customers.customer_id)"
BY_CR = {"dimensions": ["customers.region"]}


@MODULE_LOOP
async def test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source(
        sales: SlayerQueryEngine) -> None:
    def ordered(m: str) -> dict[str, Any]:
        return {**BY_CR, "metrics": [{"metric": "sum(orders.amount)", "alias": "t"}],
                "order": [{"field": m, "direction": "desc"}]}

    def sourced(m: str) -> dict[str, Any]:
        return {**BY_CR, "metrics": [_x(f"max({m})")]}

    for build, is_ordered in ((ordered, True), (sourced, False)):
        assert_same_outcome(await outcome(sales, build(RPC)), await outcome(sales, build(INLINE_RPC)),
                            ordered=is_ordered, same_sql=False)


@MODULE_LOOP
@pytest.mark.parametrize("position", ["filter", "order_key", "agg_source"])
async def test_agg_in_a_filter_an_order_key_and_an_aggregation_source(sales: SlayerQueryEngine, position: str) -> None:
    def query(m: str) -> dict[str, Any]:
        t = {"metric": "sum(orders.amount)", "alias": "t"}
        return {
            "filter": {**BY_CR, "metrics": [t], "filter": [f"{m} > 200"]},
            "order_key": {**BY_CR, "metrics": [t], "order": [{"field": m, "direction": "desc"}]},
            "agg_source": {**BY_CR, "metrics": [_x(f"max({m})")]},
        }[position]

    assert_same_outcome(await outcome(sales, query("AGG(orders.total_revenue)")),
                        await outcome(sales, query("sum(orders.amount)")),
                        ordered=position == "order_key", same_sql=False)


@MODULE_LOOP
async def test_a_model_scoped_metric_filter_reads_its_formula(sales: SlayerQueryEngine) -> None:
    query = {**BY_CR, "metrics": [{"metric": "sum(orders.amount)", "alias": "t"}]}
    name = await outcome(sales, {**query, "filter": [f"{RPC} > 200"]})
    assert_same_outcome(name, await outcome(sales, {**query, "filter": [f"{INLINE_RPC} > 200"]}), same_sql=False)
    assert name.rows == [("WEST", 300.0)]


@MODULE_LOOP
@pytest.mark.parametrize("spelling", ["customers.aov", "AGG(customers.aov)"])
@pytest.mark.parametrize("clause", ["filter", "order"])
async def test_raw_row_queries_refuse_every_dataset_metric_spelling(
        cross: SlayerQueryEngine, spelling: str, clause: str) -> None:
    query: dict[str, Any] = {"population": "orders", "dimensions": ["customers.tier"], "distinct_dimension_values": False}
    query[clause] = [f"{spelling} > 0"] if clause == "filter" else [{"field": spelling}]
    parsed = SlayerQuery.model_validate(query)
    with pytest.raises(DistinctDimensionValuesError):
        await cross.execute(parsed)


@MODULE_LOOP
@pytest.mark.parametrize("clause", ["filter", "order"])
async def test_raw_row_queries_refuse_a_model_scoped_metric(sales: SlayerQueryEngine, clause: str) -> None:
    query: dict[str, Any] = {**BY_CR, "distinct_dimension_values": False}
    query[clause] = [f"{RPC} > 0"] if clause == "filter" else [{"field": RPC}]
    parsed = SlayerQuery.model_validate(query)
    with pytest.raises(DistinctDimensionValuesError):
        await sales.execute(parsed)


@MODULE_LOOP
async def test_a_dimension_aliased_with_a_model_scoped_metric_name_is_the_dimension_in_raw_rows(
        sales: SlayerQueryEngine) -> None:
    def query(alias: str) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "dimensions": ["customers.region", {"field": "orders.amount * 10", "alias": alias}],
            "order": [{"field": alias, "direction": "desc"}], "limit": 1, "distinct_dimension_values": False})

    resp, plain = await sales.execute(query(RPC)), await sales.execute(query("d10"))
    assert [list(r.values()) for r in resp.data] == [list(r.values()) for r in plain.data]
    assert list(resp.data[0]) == ["customers.region", RPC]


# --------------------------------------------------------------------------- #
# Root-less: a saved metric inside an aggregation source beside another dataset's aggregate.
# --------------------------------------------------------------------------- #
DISTINCT_CUSTOMERS = "count(distinct customers.customer_id)"


def _rootless_max(source: str) -> dict[str, Any]:
    return {**BY_CR, "metrics": [_x(f"max({source})")]}


def _north(o: Any) -> tuple[Any, ...]:
    return by_key(o, "customers.region")[("NORTH",)]


@MODULE_LOOP
@pytest.mark.parametrize("first", [True, False], ids=["reference_first", "reference_second"])
@pytest.mark.parametrize("ref", ["orders.total_revenue", "AGG(orders.total_revenue)"], ids=["dotted", "agg"])
async def test_a_dataset_metric_beside_another_datasets_aggregate_in_a_root_less_source(
        sales: SlayerQueryEngine, ref: str, first: bool) -> None:
    def source(m: str) -> str:
        return f"{m} + {DISTINCT_CUSTOMERS}" if first else f"{DISTINCT_CUSTOMERS} + {m}"

    name = await outcome(sales, _rootless_max(source(ref)))
    hand = await outcome(sales, _rootless_max(source("sum(orders.amount)")))
    assert_same_outcome(name, hand, same_sql=False, same_row_sources=True)
    assert _north(name) == (None,)


@MODULE_LOOP
async def test_a_model_scoped_metric_in_a_root_less_source_reports_its_formulas_row_sources(
        sales: SlayerQueryEngine) -> None:
    name, hand = await outcome(sales, _rootless_max(RPC)), await outcome(sales, _rootless_max(INLINE_RPC))
    assert_same_outcome(name, hand, same_sql=False, same_row_sources=True)
    assert _north(name) == (None,)


@MODULE_LOOP
@pytest.mark.parametrize(("ref", "longhand"), [
    ("orders.doubled_revenue", "sum(orders.amount) * 2"),
    ("orders.total_revenue + orders.total_revenue", "sum(orders.amount) + sum(orders.amount)"),
], ids=["metric_reading_a_metric", "metric_referenced_twice"])
async def test_a_composed_metric_beside_another_datasets_aggregate_in_a_root_less_source(
        nested: SlayerQueryEngine, ref: str, longhand: str) -> None:
    name = await outcome(nested, _rootless_max(f"{ref} + {DISTINCT_CUSTOMERS}"))
    hand = await outcome(nested, _rootless_max(f"{longhand} + {DISTINCT_CUSTOMERS}"))
    assert_same_outcome(name, hand, same_sql=False, same_row_sources=True)
    assert _north(name) == (None,)


@MODULE_LOOP
@pytest.mark.parametrize("kind", list(CROSS_KINDS))
@pytest.mark.parametrize("order", list(ROOTLESS_BESIDE))
async def test_a_cross_dataset_reference_beside_another_datasets_aggregate_in_a_root_less_source(
        cross: SlayerQueryEngine, order: str, kind: str) -> None:
    ref, longhand, lit = CROSS_KINDS[kind]
    build = ROOTLESS_BESIDE[order]
    hand = await outcome(cross, build(CROSS, longhand, lit))
    assert hand.error is None, hand
    assert_same_outcome(await outcome(cross, build(CROSS, ref, lit)), hand, same_sql=False, same_row_sources=True)


@MODULE_LOOP
@pytest.mark.parametrize("kind", list(MODEL_KINDS))
@pytest.mark.parametrize("order", list(ROOTLESS_BESIDE))
async def test_a_model_scoped_reference_beside_another_datasets_aggregate_in_a_root_less_source(
        sales: SlayerQueryEngine, order: str, kind: str) -> None:
    ref, longhand, lit = MODEL_KINDS[kind]
    build = ROOTLESS_BESIDE[order]
    hand = await outcome(sales, build(MODEL, longhand, lit))
    assert hand.error is None, hand
    assert_same_outcome(await outcome(sales, build(MODEL, ref, lit)), hand, same_sql=False, same_row_sources=True)


@MODULE_LOOP
@pytest.mark.parametrize("order", list(ROOTLESS_BESIDE))
async def test_a_routed_metric_beside_another_datasets_aggregate_in_a_root_less_source(
        cross: SlayerQueryEngine, order: str) -> None:
    build = ROOTLESS_BESIDE[order]
    hand = await outcome(cross, build(CROSS, "sum(orders.customers.spend) / count(orders.customers.*)", ""))
    assert hand.error is None, hand
    name = await outcome(cross, build(CROSS, "orders.customers.aov", ""))
    assert_same_outcome(name, hand, same_sql=False, same_row_sources=True)
    # the orphan order's group exists on the orders side only
    assert (None, None) in name.rows


@MODULE_LOOP
@pytest.mark.parametrize("population", [None, "customers"], ids=["root_less", "host_population"])
async def test_a_routed_metric_back_at_the_host_equals_its_formula(
        cross: SlayerQueryEngine, population: str | None) -> None:
    def query(m: str) -> dict[str, Any]:
        return {**({"population": population} if population else {}), "dimensions": ["customers.tier"],
                "metrics": [{"metric": m, "alias": "x"}]}

    hand = await outcome(cross, query("sum(orders.customers.spend) / count(orders.customers.*)"))
    assert hand.error is None, hand
    assert_same_outcome(await outcome(cross, query("orders.customers.aov")), hand,
                        same_sql=False, same_row_sources=True)


@MODULE_LOOP
@pytest.mark.parametrize("first", [True, False], ids=["reference_first", "reference_second"])
@pytest.mark.parametrize("dim", ["orders.customer_id", "customers.name"])
async def test_a_relationship_crossing_metric_beside_another_datasets_aggregate_in_a_root_less_source(
        shop: SlayerQueryEngine, dim: str, first: bool) -> None:
    def query(m: str) -> dict[str, Any]:
        source = f"{m} + sum(orders.amount)" if first else f"sum(orders.amount) + {m}"
        return {"dimensions": [dim], "metrics": [_x(f"max({source})")]}

    hand = await outcome(shop, query("sum(customers.last_order.amount)"))
    assert hand.error is None, hand
    assert_same_outcome(await outcome(shop, query("customers.latest_total")), hand,
                        same_sql=False, same_row_sources=True)


@MODULE_LOOP
@pytest.mark.parametrize("ref", ["orders.cyc_a", "AGG(orders.cyc_a)"], ids=["dotted", "agg"])
async def test_a_cycle_through_a_root_less_aggregation_source_is_refused(local: SlayerQueryEngine, ref: str) -> None:
    parsed = SlayerQuery.model_validate({"dimensions": ["orders.region"], "metrics": [_x(f"avg({ref})")]})
    with pytest.raises(MetricCycleError) as ei:
        await local.execute(parsed)
    assert "cyc_a" in str(ei.value)
    assert "cyc_b" in str(ei.value)


# --------------------------------------------------------------------------- #
# A field spelled like a saved metric in another case: every classifier reads a name as binding does.
# Spec: queries/identifier-case › The exact spelling wins.
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("order", list(ROOTLESS_BESIDE))
async def test_an_exactly_spelled_metric_beside_a_case_variant_field_in_a_root_less_source(
        case_variant: SlayerQueryEngine, order: str) -> None:
    build = ROOTLESS_BESIDE[order]
    hand = await outcome(case_variant, build(CROSS, "sum(customers.spend) / count(customers.*)", ""))
    assert hand.error is None, hand
    name = await outcome(case_variant, build(CROSS, "customers.aov", ""))
    assert_same_outcome(name, hand, same_sql=False, same_row_sources=True)
    # the orphan order's group exists on the orders side only
    assert (None, None) in name.rows


def test_an_exactly_spelled_metric_beside_a_case_variant_field_is_a_saved_metric_reference() -> None:
    datasets = {d.name: d for d in case_variant_datasets()}
    assert _is_saved_metric_ref("customers.aov", datasets_by_name=datasets)
    assert not _is_saved_metric_ref("customers.AOV", datasets_by_name=datasets)


@MODULE_LOOP
async def test_agg_of_a_field_spelled_like_a_metric_in_another_case_is_refused_at_save_as_at_query_time(
        case_variant: SlayerQueryEngine) -> None:
    datasets = case_variant_datasets()
    customers = next(d for d in datasets if d.name == "customers")
    probe = customers.model_copy(update={"metrics": [
        *customers.metrics, DatasetMetric(name="agg_probe", expression="AGG(AOV)")]})
    with pytest.raises(AggArgumentError, match="is a field"):
        check_evaluated_metrics(dataset=probe, reachable={d.name: d for d in datasets if d.name != "customers"})
    queried = await outcome(case_variant, {"population": "orders", "dimensions": ["customers.tier"],
                                           "metrics": [_x("AGG(customers.AOV)")]})
    assert queried.error is AggArgumentError


@MODULE_LOOP
@pytest.mark.parametrize("operand", ['"CUSTOMERS".aov', 'sum("CUSTOMERS".spend) / count("CUSTOMERS".*)'],
                         ids=["reference", "formula"])
async def test_a_quoted_anchor_in_a_root_less_source_reads_its_dataset(cross: SlayerQueryEngine, operand: str) -> None:
    build = ROOTLESS_BESIDE["operand_first"]
    hand = await outcome(cross, build(CROSS, "sum(customers.spend) / count(customers.*)", ""))
    assert hand.error is None, hand
    assert_same_outcome(await outcome(cross, build(CROSS, operand, "")), hand, same_sql=False, same_row_sources=True)


def test_the_save_time_agg_check_reads_a_quoted_path_segment_exactly() -> None:
    datasets = {d.name: d for d in case_variant_datasets()}
    orders = datasets.pop("orders")

    def check(argument: str) -> None:
        probe = orders.model_copy(update={"metrics": [
            *orders.metrics, DatasetMetric(name="agg_probe", expression=f"AGG({argument})")]})
        check_evaluated_metrics(dataset=probe, reachable=datasets)

    check('"Customers".spend')  # the quoted segment misses: left to query time
    with pytest.raises(AggArgumentError, match="is a field"):
        check('"customers".spend')


def test_the_save_time_agg_check_reads_a_quoted_model_scoped_metric_name_exactly() -> None:
    datasets = {d.name: d for d in case_variant_datasets()}
    orders = datasets.pop("orders")

    def check(argument: str) -> None:
        probe = orders.model_copy(update={"metrics": [
            *orders.metrics, DatasetMetric(name="agg_probe", expression=f"AGG({argument})")]})
        check_evaluated_metrics(dataset=probe, reachable=datasets, model_metrics={"revenue"})

    check('"Revenue"')  # the quoted name misses: left to query time
    with pytest.raises(AggArgumentError, match="model-scoped metric"):
        check("Revenue")


@MODULE_LOOP
async def test_an_exactly_spelled_metric_beside_a_case_variant_field_is_a_recommend_population_attachment(
        case_variant: SlayerQueryEngine) -> None:
    rec = await case_variant.recommend_population(["customers.tier", "orders.host_mix"])
    assert {p.input_item: p.attachment for p in rec.item_paths} == {"customers.tier": False, "orders.host_mix": True}
    assert rec.population == "customers"
