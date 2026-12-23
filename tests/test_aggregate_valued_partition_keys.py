"""Aggregate- and transform-valued partition keys of nested aggregations compute.

Specs: queries/partitioned-aggregates › Attached parameters on row-level sources, › A re-aggregation's outer grain is
judged against its operand dataset, › Determined partition keys execute as their by-name spelling (incl. a key
aggregate carrying its own attached parameter);
queries/measure-naming › Derived names spell every key from the expression.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import (
    PartitionKeyError,
    QueryTypeError,
    SlayerError,
    UnsafeRelationshipInputError,
)
from slayer.core.keys import AggregateKey, Phase
from slayer.core.models import Aggregation, AggregationParam
from slayer.core.query import SlayerQuery
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.ir.planned import slots_in_phase
from tests._dev2015_fixtures import bucket_key, cg_engine
from tests._dev2101_fixtures import engine_for
from tests._dev2420_fixtures import BACKENDS, Outcome, orders_dataset, orders_engine, outcome
from tests._dev2437_fixtures import DUP_C1
from tests._dev2437_fixtures import engine as untrusted_engine
from tests._dev2598_fixtures import folded
from tests._engine_helpers import plan_as_producer
from tests._module_engines import MODULE_LOOP, checked, entered

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    """``_dev2420_fixtures`` orders: (region, status, amount) North ok 45/20/20, North new 20, South new 25, ok 25/60."""
    async with checked(orders_engine(request.param)) as engine:
        yield engine


@SHARED
async def custom(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    """``local`` with the custom aggregation ``wsum(value, weight=amount) = SUM(value * weight)``."""
    wsum = Aggregation(name="wsum", expression="SUM({value} * {weight})",
                       params=[AggregationParam(name="weight", sql="amount")])
    async with checked(orders_engine(request.param, aggregations=[wsum])) as engine:
        yield engine


@SHARED
async def monthly(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    """One order per month: 2024-03 10, 2024-04 20, 2025-03 30, 2025-04 40; fiscal years start in April."""
    async with checked(cg_engine(request.param)) as engine:
        yield engine


@SHARED
async def grammar(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    """``_dev2101_fixtures`` orders: Paris EU 10, Berlin EU 20, NYC US 30, LA US 40, Rome NULL NULL."""
    async with checked(entered(engine_for(request.param))) as engine:
        yield engine


def _q(*, metric: str | None = None, **kw: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"population": "orders", **kw}
    if metric is not None:
        out["metrics"] = [*out.get("metrics", []), {"metric": metric, "alias": "v"}]
    return out


def _values(o: Outcome, key: str, column: str = "v") -> dict[Any, Any]:
    assert o.error is None, o
    i, j = o.columns.index(key), o.columns.index(column)
    out = {r[i]: r[j] for r in o.rows}
    assert len(out) == len(o.rows), o
    return out


def _months(o: Outcome) -> dict[str, Any]:
    return {bucket_key(k): v for k, v in _values(o, "orders.order_date").items()}


def _approx(d: dict[Any, Any]) -> dict[Any, Any]:
    """``outcome`` rounds floats to 6 places."""
    return {k: (None if v is None else pytest.approx(v, abs=1e-6)) for k, v in d.items()}


async def _refused(engine: SlayerQueryEngine, query: dict[str, Any]) -> BaseException:
    parsed = SlayerQuery.model_validate(query)
    with pytest.raises(QueryTypeError) as err:
        await engine.execute(parsed)
    return err.value


# --------------------------------------------------------------------------- #
# Attached parameters on row-level sources › A weight partitioned by an aggregate / a transform
# --------------------------------------------------------------------------- #
BY_STATUS_TOTAL = "sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))"
WEIGHT_BY_STATUS_TOTAL = f"weighted_avg(orders.amount, weight={BY_STATUS_TOTAL})"
WEIGHT_BY_REGION_TOTAL = ("weighted_avg(orders.amount, "
                          "weight=sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.region)))")
#: City totals A 45, B 60, C 50, D 60 rank B 1, D 1, C 3, A 4: weights 120 (B, D rows), 50 (C), 45 (A).
WEIGHT_BY_CITY_RANK = ("weighted_avg(orders.amount, weight=sum(orders.amount, "
                       "partition_by=rank(sum(orders.amount, partition_by=orders.city), direction='desc')))")
FY_SHIFT = "time_shift(sum(orders.amount), -1, 'fiscal_year')"
MONTH = [{"field": "orders.order_date", "granularity": "month"}]


@MODULE_LOOP
class TestWeightPartitionedByAnAggregate:
    async def test_by_region(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, _q(dimensions=["orders.region"], metric=WEIGHT_BY_STATUS_TOTAL))
        assert _values(o, "orders.region") == _approx({"North": 15350 / 555, "South": 15575 / 385})

    async def test_by_status(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, _q(dimensions=["orders.status"], metric=WEIGHT_BY_REGION_TOTAL))
        assert _values(o, "orders.status") == _approx({"new": 4850 / 215, "ok": 18275 / 535})

    async def test_key_aggregate_with_its_own_weight(self, local: SlayerQueryEngine) -> None:
        """The key differs per region, so the weight is each region's total: plain averages."""
        key = ("weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.status), "
               "partition_by=orders.region)")
        parsed = SlayerQuery.model_validate(_q(dimensions=["orders.region"], metric=(
            f"weighted_avg(orders.amount, weight=sum(orders.amount, partition_by={key}))")))
        rows = (await local.execute(parsed)).data
        assert {r["orders.region"]: r["v"] for r in rows} == _approx({"North": 105 / 4, "South": 110 / 3})


@MODULE_LOOP
class TestWeightPartitionedByATransform:
    async def test_one_order_per_cell(self, monthly: SlayerQueryEngine) -> None:
        o = await outcome(monthly, _q(time_dimensions=MONTH, metric=(
            f"weighted_avg(orders.amount, weight=sum(orders.amount, partition_by={FY_SHIFT}))")))
        assert _months(o) == _approx({"2024-03": 10, "2024-04": 20, "2025-03": 30, "2025-04": 40})

    async def test_weight_differs_within_a_yearly_cell(self, monthly: SlayerQueryEngine) -> None:
        """Weights 30 / 30 in 2024 (both keys NULL), 30 / 40 in 2025 (keys 10 and 20)."""
        o = await outcome(monthly, _q(time_dimensions=MONTH, metric=(
            f"weighted_avg(orders.amount, weight=sum(orders.amount, partition_by={FY_SHIFT}), "
            "partition_by=date_trunc('year', orders.order_date))")))
        in_2025 = (30 * 30 + 40 * 40) / (30 + 40)
        assert _months(o) == _approx({"2024-03": 15, "2024-04": 15, "2025-03": in_2025, "2025-04": in_2025})

    async def test_weight_differs_within_a_cell(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, _q(dimensions=["orders.region"], metric=WEIGHT_BY_CITY_RANK))
        assert _values(o, "orders.region") == _approx({
            "North": (45 * 45 + 3 * 20 * 120) / (45 + 3 * 120),
            "South": (2 * 25 * 50 + 60 * 120) / (2 * 50 + 120),
        })


@MODULE_LOOP
async def test_result_key_of_an_aggregate_inside_a_parameter_grain(local: SlayerQueryEngine) -> None:
    """queries/measure-naming › Aggregate partition key inside an aggregate-valued parameter."""
    o = await outcome(local, {"population": "orders", "dimensions": ["orders.region"],
                              "metrics": [WEIGHT_BY_STATUS_TOTAL]})
    assert o.columns == ["orders.region", "orders." + folded(
        "amount_weighted_avg_weight_amount_sum_partition_by_amount_sum_partition_by_status")]


# --------------------------------------------------------------------------- #
# Determined partition keys › A re-aggregation partitioned by its own operand / by a transform
# --------------------------------------------------------------------------- #
FIRST_BY_REGION = "min(orders.created_at, partition_by=orders.region)"
SELF_KEYED = f"max({FIRST_BY_REGION}, partition_by={FIRST_BY_REGION})"
BY_NAME_DIMS = ["orders.region", {"field": FIRST_BY_REGION, "alias": "k"}]
BY_NAME = f"max({FIRST_BY_REGION}, partition_by=k)"
FIRSTS = {"EU": "2024-01-05 10:00:00", "US": "2024-02-10 12:00:00", None: "2024-03-15 08:00:00"}
AFTER_FEB = "TIMESTAMP '2024-02-01 00:00:00'"


@MODULE_LOOP
class TestReaggregationPartitionedByItsOperand:
    async def test_measure(self, grammar: SlayerQueryEngine) -> None:
        o = await outcome(grammar, _q(dimensions=["orders.region"], metric=SELF_KEYED))
        assert o.columns == ["orders.region", "v"]
        assert _values(o, "orders.region") == FIRSTS

    async def test_population_omitted(self, grammar: SlayerQueryEngine) -> None:
        """The operand agrees on no query key: it adds no restriction to the inferred rows."""
        o = await outcome(grammar, {"dimensions": ["orders.region"], "metrics": [{"metric": SELF_KEYED, "alias": "v"}]})
        assert _values(o, "orders.region") == FIRSTS

    async def test_equals_the_by_name_spelling(self, grammar: SlayerQueryEngine) -> None:
        inline = await outcome(grammar, _q(dimensions=["orders.region"], metric=SELF_KEYED))
        named = await outcome(grammar, _q(dimensions=BY_NAME_DIMS, metric=BY_NAME))
        assert _values(inline, "orders.region") == _values(named, "orders.region")

    async def test_measure_typed_filter(self, grammar: SlayerQueryEngine) -> None:
        o = await outcome(grammar, _q(dimensions=["orders.region"], metric="count(orders.*)",
                                      filter=[f"{SELF_KEYED} > {AFTER_FEB}"]))
        named = await outcome(grammar, _q(dimensions=BY_NAME_DIMS, metric="count(orders.*)",
                                          filter=[f"{BY_NAME} > {AFTER_FEB}"]))
        assert _values(o, "orders.region") == {"US": 2, None: 1}
        assert _values(o, "orders.region") == _values(named, "orders.region")

    async def test_order_key(self, grammar: SlayerQueryEngine) -> None:
        o = await outcome(grammar, _q(dimensions=["orders.region"], metric="count(orders.*)",
                                      order=[{"field": SELF_KEYED, "direction": "desc"}]))
        named = await outcome(grammar, _q(dimensions=BY_NAME_DIMS, metric="count(orders.*)",
                                          order=[{"field": BY_NAME, "direction": "desc"}]))
        assert o.error is None, o
        assert [r[0] for r in o.rows] == [None, "US", "EU"]
        assert [r[0] for r in o.rows] == [r[0] for r in named.rows]

    async def test_computed_dimension_value(self, grammar: SlayerQueryEngine) -> None:
        o = await outcome(grammar, _q(dimensions=["orders.region", {"field": SELF_KEYED, "alias": "d"}],
                                      metric="count(orders.*)"))
        assert _values(o, "orders.region", "d") == FIRSTS


@MODULE_LOOP
async def test_temporal_aggregate_key_in_a_measure_typed_filter(grammar: SlayerQueryEngine) -> None:
    """The key's producer answers both the join and the filter; its value is read from that producer."""
    o = await outcome(grammar, _q(dimensions=["orders.region"], metric="count(orders.*)",
                                  filter=[f"max(orders.created_at, partition_by={FIRST_BY_REGION}) > {AFTER_FEB}"]))
    assert _values(o, "orders.region") == {"US": 2, None: 1}


@MODULE_LOOP
@pytest.mark.parametrize("population", ["orders", None], ids=["named", "omitted"])
async def test_reaggregation_partitioned_by_a_transform(monthly: SlayerQueryEngine, population: str | None) -> None:
    query = _q(time_dimensions=MONTH, metric=f"max(sum(orders.amount), partition_by={FY_SHIFT})")
    if population is None:
        del query["population"]
    o = await outcome(monthly, query)
    assert _months(o) == _approx({"2024-03": 20, "2024-04": 20, "2025-03": 30, "2025-04": 40})


# --------------------------------------------------------------------------- #
# A re-aggregation's outer grain › An aggregate outer key the operand grain does not determine
# --------------------------------------------------------------------------- #
CITY_MAX_BY_REGION_TOTAL = ("max(sum(orders.amount, partition_by=orders.city), "
                            "partition_by=sum(orders.amount, partition_by=orders.region))")
CITY_MAX_BY_REGION = "max(sum(orders.amount, partition_by=orders.city), partition_by=orders.region)"


@MODULE_LOOP
class TestUndeterminedAggregateOuterKey:
    @pytest.mark.parametrize("mode", [None, "associate"])
    async def test_associates(self, grammar: SlayerQueryEngine, mode: str | None) -> None:
        extra = {} if mode is None else {"to_many_handling": mode}
        o = await outcome(grammar, _q(dimensions=["orders.region"], metric=CITY_MAX_BY_REGION_TOTAL, **extra))
        twin = await outcome(grammar, _q(dimensions=["orders.region"], metric=CITY_MAX_BY_REGION, **extra))
        assert _values(o, "orders.region") == {"EU": 20.0, "US": 40.0, None: None}
        assert _values(o, "orders.region") == _values(twin, "orders.region")

    @pytest.mark.parametrize("mode", ["broadcast", "error"])
    async def test_refused(self, grammar: SlayerQueryEngine, mode: str) -> None:
        err = await _refused(grammar, _q(dimensions=["orders.region"], metric=CITY_MAX_BY_REGION_TOTAL,
                                         to_many_handling=mode))
        assert isinstance(err, PartitionKeyError)
        assert "sum(amount" in str(err)
        assert "region" in str(err)


# --------------------------------------------------------------------------- #
# A re-aggregation's outer grain › A cross-dataset aggregate outer key
# --------------------------------------------------------------------------- #
TIER_SIZE = "count(orders.customers.id, partition_by=orders.customers.tier)"
TIER = "orders.customers.tier"


def _by_tier(operand_key: str, outer_key: str) -> str:
    return f"max(sum(orders.amount, partition_by={operand_key}), partition_by={outer_key})"


@MODULE_LOOP
class TestCrossDatasetAggregateOuterKey:
    async def test_determined_by_the_operand_grain(self, grammar: SlayerQueryEngine) -> None:
        o = await outcome(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.customer_id", TIER_SIZE)))
        twin = await outcome(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.customer_id", TIER)))
        assert _values(o, TIER) == {"gold": 30.0, "silver": 70.0}
        assert _values(o, TIER) == _values(twin, TIER)

    async def test_local_key_pinned_over_a_to_one_hop(self, grammar: SlayerQueryEngine) -> None:
        """Tier totals gold 30 (customers 1, 3), silver 70: each customer's order count lands in its tier's group."""
        operand = "count(orders.id, partition_by=orders.customer_id)"
        o = await outcome(grammar, _q(dimensions=[TIER], metric=(
            f"sum({operand}, partition_by=sum(orders.amount, partition_by={TIER}))")))
        twin = await outcome(grammar, _q(dimensions=[TIER], metric=f"sum({operand}, partition_by={TIER})"))
        assert _values(o, TIER) == {"gold": 3, "silver": 2}
        assert _values(o, TIER) == _values(twin, TIER)

    async def test_undetermined_associates(self, grammar: SlayerQueryEngine) -> None:
        o = await outcome(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.city", TIER_SIZE)))
        twin = await outcome(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.city", TIER)))
        # Paris 10, Berlin 20, Rome NULL (gold); NYC 30, LA 40 (silver).
        assert _values(o, TIER) == {"gold": 20.0, "silver": 40.0}
        assert _values(o, TIER) == _values(twin, TIER)

    async def test_undetermined_refused_under_broadcast(self, grammar: SlayerQueryEngine) -> None:
        err = await _refused(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.city", TIER_SIZE),
                                         to_many_handling="broadcast"))
        assert isinstance(err, PartitionKeyError)
        assert "count(customers.id" in str(err)

    async def test_undetermined_refused_under_error_as_the_twin(self, grammar: SlayerQueryEngine) -> None:
        # The outer-key rule decides, as for the field twin — not the key's own untrusted-input refusal.
        err = await _refused(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.city", TIER_SIZE),
                                         to_many_handling="error"))
        twin = await _refused(grammar, _q(dimensions=[TIER], metric=_by_tier("orders.city", TIER),
                                          to_many_handling="error"))
        assert isinstance(twin, PartitionKeyError)
        assert isinstance(err, PartitionKeyError)
        assert "count(customers.id" in str(err)


#: Each order's amount times its customer's weight, per customer: reads ``customers`` across the untrusted hop.
WEIGHTED_SPEND = "sum(orders.amount * customers.weight, partition_by=orders.customer_id)"


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("metric", [
    pytest.param(WEIGHTED_SPEND, id="plain"),
    pytest.param(f"max(sum(orders.amount, partition_by=orders.customer_id), partition_by={WEIGHTED_SPEND})",
                 id="outer_key"),
])
async def test_outer_key_input_across_an_untrusted_hop_refused_under_error(backend: str, metric: str) -> None:
    """Only the outer key's grain is the operand dataset's to judge; its input read is refused like any other."""
    async with untrusted_engine(backend, DUP_C1) as eng:
        err = await _refused(eng, _q(dimensions=["orders.customer_id"], metric=metric, to_many_handling="error"))
    assert isinstance(err, UnsafeRelationshipInputError)


# --------------------------------------------------------------------------- #
# Determined partition keys › An aggregate key the query grain does not determine keeps its error in every position
# --------------------------------------------------------------------------- #
A0_POSITIONS: dict[str, dict[str, Any]] = {
    "measure": _q(dimensions=["orders.region"], metric=BY_STATUS_TOTAL),
    "order_key": _q(dimensions=["orders.region"], metric="count(orders.*)",
                    order=[{"field": BY_STATUS_TOTAL, "direction": "desc"}]),
    "transform_input": _q(dimensions=["orders.region"], metric=f"rank({BY_STATUS_TOTAL}, direction='desc')"),
    "reaggregation_outer_key": _q(dimensions=["orders.region"], metric=(
        "max(sum(orders.amount, partition_by=orders.city), "
        "partition_by=sum(orders.amount, partition_by=orders.status))")),
}


@MODULE_LOOP
@pytest.mark.parametrize("position", list(A0_POSITIONS))
async def test_undetermined_aggregate_key_keeps_its_error(local: SlayerQueryEngine, position: str) -> None:
    err = await _refused(local, A0_POSITIONS[position])
    assert isinstance(err, PartitionKeyError)
    assert "sum(amount, partition_by=[status])" in str(err)


# --------------------------------------------------------------------------- #
# Determined partition keys › A key aggregate carrying its own attached parameter
# --------------------------------------------------------------------------- #
#: North 15350/555, South 15575/385: each region its own partition.
K = ("weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.status), "
     "partition_by=orders.region)")
K_UNGRAINED = "weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.status))"
K_VALUES = {"North": 15350 / 555, "South": 15575 / 385}
BY_K = f"sum(orders.amount, partition_by={K})"
WEIGHT_BY_K = f"weighted_avg(orders.amount, weight={BY_K})"
REGION = ["orders.region"]
K_DIMENSION = {"field": K, "alias": "k"}
COUNT = {"metric": "count(orders.*)", "alias": "n"}


@MODULE_LOOP
@pytest.mark.parametrize("key", [K, K_UNGRAINED], ids=["grained", "ungrained"])
@pytest.mark.parametrize(("template", "expected"), [
    ("sum(orders.amount, partition_by={k})", {"North": 105, "South": 110}),
    ("weighted_avg(orders.amount, weight=sum(orders.amount, partition_by={k}))", {"North": 105 / 4, "South": 110 / 3}),
], ids=["outer_key", "weight_key"])
async def test_key_aggregate_with_its_own_parameter(local: SlayerQueryEngine, key: str, template: str,
                                                    expected: dict[str, float]) -> None:
    o = await outcome(local, _q(dimensions=REGION, metric=template.format(k=key)))
    assert _values(o, "orders.region") == _approx(expected)


@MODULE_LOOP
@pytest.mark.parametrize("dimensions", [REGION, [*REGION, K_DIMENSION]], ids=["plain", "k_dimension"])
class TestKeyAggregateWithItsOwnParameterPerPosition:
    async def test_filter(self, local: SlayerQueryEngine, dimensions: list[Any]) -> None:
        o = await outcome(local, _q(dimensions=dimensions, metrics=[COUNT], filter=[f"{BY_K} > 107"]))
        assert _values(o, "orders.region", "n") == {"South": 3}

    async def test_weight_filter(self, local: SlayerQueryEngine, dimensions: list[Any]) -> None:
        o = await outcome(local, _q(dimensions=dimensions, metrics=[COUNT], filter=[f"{WEIGHT_BY_K} > 30"]))
        assert _values(o, "orders.region", "n") == {"South": 3}

    async def test_order_key(self, local: SlayerQueryEngine, dimensions: list[Any]) -> None:
        o = await outcome(local, _q(dimensions=dimensions, metrics=[COUNT],
                                    order=[{"field": BY_K, "direction": "desc"}]))
        assert o.error is None, o
        assert [r[0] for r in o.rows] == ["South", "North"]

    async def test_beside_its_key(self, local: SlayerQueryEngine, dimensions: list[Any]) -> None:
        o = await outcome(local, _q(dimensions=dimensions, metrics=[{"metric": K, "alias": "key"}], metric=BY_K))
        assert _values(o, "orders.region", "key") == _approx(K_VALUES)
        assert _values(o, "orders.region") == {"North": 105, "South": 110}
        if len(dimensions) > 1:
            assert _values(o, "orders.region", "k") == _approx(K_VALUES)


@MODULE_LOOP
async def test_key_aggregate_with_its_own_parameter_inside_an_expression_key(local: SlayerQueryEngine) -> None:
    """Both regions' keys exceed 20: one partition."""
    o = await outcome(local, _q(dimensions=REGION, metric=(
        f"sum(orders.amount, partition_by=CASE WHEN {K} > 20 THEN 1 ELSE 0 END)")))
    assert _values(o, "orders.region") == {"North": 215, "South": 215}


@MODULE_LOOP
async def test_key_aggregate_alone(local: SlayerQueryEngine) -> None:
    o = await outcome(local, _q(dimensions=REGION, metric=K))
    assert _values(o, "orders.region") == _approx(K_VALUES)


def test_key_aggregate_alone_has_no_separate_producer() -> None:
    planned = plan_query(query=SlayerQuery.model_validate(_q(dimensions=REGION, metric=K)), bundle=_BUNDLE)
    assert [s.key.agg for s in slots_in_phase(planned.slots, phase=Phase.AGGREGATE) if isinstance(s.key, AggregateKey)] == ["weighted_avg"]
    for attach in planned.regroup_attach_plans:
        assert all(getattr(s.original_key, "agg", None) != "weighted_avg" for s in attach.substitutions)
        assert all(getattr(a.root, "agg", None) != "weighted_avg" for a in attach.producer_plan.answer_slots)


#: ``K`` alone on DuckDB, as emitted before the inline route kept its grain.
K_ALONE_SQL = '''WITH _cm_amount_sum_partition_by_status AS (
  SELECT
    _stage_inner."status" AS "status",
    _stage_inner."amount_sum_partition_by_status" AS "amount_sum_partition_by_status"
  FROM (
    SELECT
      orders.status AS "status",
      CAST(SUM(orders.amount) AS DOUBLE) AS "amount_sum_partition_by_status"
    FROM orders AS orders
    GROUP BY
      orders.status
  ) AS _stage_inner
)
SELECT
  orders.region AS "orders.region",
  CAST(SUM(
    orders.amount * _cm_amount_sum_partition_by_status."amount_sum_partition_by_status"
  ) * 1.0 / NULLIF(
    SUM(
      CASE
        WHEN NOT orders.amount IS NULL
        THEN _cm_amount_sum_partition_by_status."amount_sum_partition_by_status"
      END
    ),
    0
  ) AS DOUBLE) AS "v"
FROM orders AS orders
LEFT JOIN _cm_amount_sum_partition_by_status
  ON orders.status IS NOT DISTINCT FROM _cm_amount_sum_partition_by_status."status"
GROUP BY
  orders.region
ORDER BY
  "orders.region" ASC'''


async def test_key_aggregate_alone_sql_unchanged() -> None:
    async with orders_engine("duckdb") as engine:
        o = await outcome(engine, _q(dimensions=REGION, metric=K))
    assert o.sql == K_ALONE_SQL


@MODULE_LOOP
@pytest.mark.parametrize("grain", [", partition_by=orders.region", ""], ids=["query_grain", "ungrained"])
async def test_ranked_root_at_the_query_grain(local: SlayerQueryEngine, grain: str) -> None:
    """Each region's earliest order times its status total: North 45 * 170, South 25 * 45."""
    o = await outcome(local, _q(dimensions=REGION, metric=(
        f"first(orders.amount * sum(orders.amount, partition_by=orders.status), orders.created_at{grain})")))
    assert _values(o, "orders.region") == {"North": 7650, "South": 1125}


@MODULE_LOOP
@pytest.mark.parametrize("grain", [", partition_by=orders.region", ""], ids=["query_grain", "ungrained"])
async def test_filtered_custom_root_at_the_query_grain(custom: SlayerQueryEngine, grain: str) -> None:
    """Over the ok orders, amount times its city total: North 45*45 + 2*20*60, South 25*50 + 60*60."""
    o = await outcome(custom, _q(dimensions=REGION, metric=(
        f"wsum(orders.amount, weight=sum(orders.amount, partition_by=orders.city){grain}) "
        "FILTER (WHERE orders.status = 'ok')")))
    assert _values(o, "orders.region") == {"North": 4425, "South": 4850}


@MODULE_LOOP
async def test_key_aggregate_with_its_own_parameter_undetermined(local: SlayerQueryEngine) -> None:
    err = await _refused(local, _q(dimensions=["orders.status"], metric=BY_K))
    assert isinstance(err, PartitionKeyError)
    assert "weighted_avg(amount, weight=sum(amount, partition_by=[status])" in str(err)


@MODULE_LOOP
@pytest.mark.xfail(strict=True, raises=ValueError,
                   reason="DEV-2655: an aggregate partition key in the transform-input position gets no routing")
async def test_key_aggregate_with_its_own_parameter_as_transform_input(local: SlayerQueryEngine) -> None:
    parsed = SlayerQuery.model_validate(_q(dimensions=REGION, metric=f"rank({BY_K}, direction='desc')"))
    rows = (await local.execute(parsed)).data
    assert {r["orders.region"]: r["v"] for r in rows} == {"South": 1, "North": 2}


# --------------------------------------------------------------------------- #
# Producer routing invariant
# --------------------------------------------------------------------------- #
def _producer(*dimensions: str, metric: str) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", "dimensions": list(dimensions), "metrics": [metric]})


_BUNDLE = ResolvedSourceBundle(dialect="duckdb", population=orders_dataset(), referenced_datasets=[])


def test_producer_leaving_an_off_grain_aggregate_inline_raises() -> None:
    """A producer at ``city`` answering a ``region``-partitioned aggregate inline would compute it per city."""
    query = _producer("orders.city", metric="sum(orders.amount, partition_by=orders.region)")
    with pytest.raises(ValueError, match="routing") as err:
        plan_as_producer(query=query, bundle=_BUNDLE)
    assert not isinstance(err.value, SlayerError)
    assert "amount_sum_partition_by_region" in str(err.value)


@pytest.mark.parametrize(("dimensions", "metric"), [
    (("orders.city",), "sum(orders.amount, partition_by=orders.city)"),
    (("orders.city", "orders.region"), "sum(orders.amount, partition_by=orders.region)"),
])
def test_producer_with_determined_aggregates_compiles(dimensions: tuple[str, ...], metric: str) -> None:
    plan_as_producer(query=_producer(*dimensions, metric=metric), bundle=_BUNDLE)
