"""Executed cross-dataset expression aggregation.

Every ``#### Scenario`` of ``aggregations/expression-aggregation`` › *Row-level
expressions can be aggregated* and the execution/typing scenarios of *Expression
source typing*, plus ``queries/cross-model-aggregates``. Executed on SQLite and
DuckDB. Same-dataset shapes and fully-attached / mixed shapes already compile;
the cross-dataset shapes now compile too — all pass here as regression guards.
"""

from __future__ import annotations

import re

import pytest
import sqlglot
from sqlglot import exp

from slayer.sql.scope_check import assert_scope_closed

from slayer.core.query import QueryMetric

from tests._dev1841_fixtures import associated_warnings, broadcast_warnings
from tests._dev1832_fixtures import (
    _CUSTOMERS_ROWS,
    _ORDERS_ROWS,
    _REGIONS_ROWS,
    _STORES_ROWS,
    AVG_CITY_TOTAL_BY_REGION,
    Aggregation,
    DatasetField,
    DataType,
    HOST_DISCOUNT_BY_STATUS,
    MIXED_SUM_BY_REGION,
    dev1832_datasets,
    dev1832_unparseable_datasets,
    gen,
    make_exec_engine,
    month_td,
    orders_q,
    rows_by,
    sales_q,
)
from slayer.engine.query_engine import SlayerQueryEngine

_C_REGION, _C_TIER, _C_SPEND = 1, 3, 4
_O_CUST, _O_STATUS, _O_STORE_CO, _O_STORE_NO = 1, 2, 6, 7
_SPEND = {r[0]: r[_C_SPEND] for r in _CUSTOMERS_ROWS}
_C_REGION_OF = {r[0]: r[_C_REGION] for r in _CUSTOMERS_ROWS}
_C_TIER_OF = {r[0]: r[_C_TIER] for r in _CUSTOMERS_ROWS}
_REGION_POP = {r[0]: r[2] for r in _REGIONS_ROWS}
_RENT = {(r[0], r[1]): r[3] for r in _STORES_ROWS}


def _wsum_anchor_by_tier() -> dict:
    """wsum(customers.spend - customers.regions.pop), home customers, by tier:
    every customer counted once — even one with no orders — exactly as
    ``_spend_minus_pop_by_tier`` (Option 1; consented 2026-09-16)."""
    by: dict = {}
    for cust in _SPEND:
        pop = _REGION_POP.get(_C_REGION_OF[cust])
        spend = _SPEND[cust]
        v = None if pop is None else (spend - pop) * spend
        by.setdefault(_C_TIER_OF[cust], []).append(v)
    return {t: (None if all(x is None for x in vs)
                else sum(x for x in vs if x is not None)) for t, vs in by.items()}


def _spend_minus_pop_by_tier() -> dict:
    """sum(customers.spend - customers.regions.pop), home customers, by tier: every
    customer counted once with its own region's pop (a to-one determined field), NULL
    where the region is absent. Homed at customers, so ALL customers count — even one
    with no orders (metric independence). NOT the colon twin, whose pop:sum homes at
    regions (per-region broadcast); the expression homes the whole term at customers."""
    by: dict = {}
    for r in _CUSTOMERS_ROWS:
        pop = _REGION_POP.get(r[_C_REGION])
        v = None if pop is None else r[_C_SPEND] - pop
        by.setdefault(r[_C_TIER], []).append(v)
    return {t: (None if all(x is None for x in vs)
                else sum(x for x in vs if x is not None)) for t, vs in by.items()}


def _tier_cells(resp, name: str) -> dict:
    return {k[0]: v[name]
            for k, v in rows_by(resp, "customers.tier").items()}


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for e in make_exec_engine(request):
        yield e


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_net(request):
    """Engine whose orders carry a derived ``net`` field and a ``my_agg``."""
    models = dev1832_datasets()
    orders = next(m for m in models if m.name == "orders")
    orders.fields.append(DatasetField(name="net", datatype=DataType.FLOAT, expression="amount - cost"))
    orders.aggregations = [*(orders.aggregations or []),
                           Aggregation(name="my_agg", expression="AVG({value})")]
    async for e in make_exec_engine(request, datasets=models):
        yield e


def _cells(resp, dim: str, name: str, root: str = "orders") -> dict:
    return {k[0]: v[name] for k, v in rows_by(resp, f"{root}.{dim}").items()}


async def _val(engine, expression: str, **q) -> dict:
    """{status cell: value} for a single metric grouped by status."""
    resp = await engine.execute(
        orders_q(dimensions=["orders.status"], metrics=[QueryMetric(metric=expression, alias="m")], **q))
    return _cells(resp, "status", "m")


def _two_branch_by_status() -> dict:
    """sum(customers.spend - stores.rent) homed at orders, by status (raw-row oracle)."""
    by: dict = {}
    for o in _ORDERS_ROWS:
        spend = _SPEND.get(o[_O_CUST]) if o[_O_CUST] is not None else None
        if spend is None:
            continue
        v = spend - _RENT[(o[_O_STORE_CO], o[_O_STORE_NO])]
        by[o[_O_STATUS]] = by.get(o[_O_STATUS], 0.0) + v
    return by


# --------------------------------------------------------------------------- #
# Row-level expressions can be aggregated — same-dataset (regression guards).
# --------------------------------------------------------------------------- #
class TestSameModelExpressions:
    async def test_arithmetic_expression(self, exec_backend):
        got = await _val(exec_backend, "sum(orders.amount - orders.cost)")
        twin = await _val(exec_backend, "sum(orders.amount) - sum(orders.cost)")
        assert got == pytest.approx(twin)

    async def test_scalar_function_inside(self, exec_backend):
        resp = await exec_backend.execute(
            orders_q(metrics=[QueryMetric(metric="count_distinct(upper(orders.channel))", alias="m")]))
        assert int(resp.data[0]["m"]) == 2

    async def test_constant_only_expression(self, exec_backend):
        resp = await exec_backend.execute(
            orders_q(metrics=[QueryMetric(metric="count(1)", alias="m")]))
        assert int(resp.data[0]["m"]) == len(_ORDERS_ROWS)

    async def test_parametric_over_expression(self, exec_backend):
        resp = await exec_backend.execute(
            orders_q(metrics=[QueryMetric(metric="percentile(orders.amount * orders.quantity, p=0.5)", alias="m")]))
        assert resp.data[0]["m"] is not None

    async def test_custom_over_expression(self, exec_net):
        resp = await exec_net.execute(
            orders_q(metrics=[QueryMetric(metric="my_agg(orders.amount * orders.quantity)", alias="m")]))
        assert resp.data[0]["m"] is not None

    async def test_derived_sql_column_operand(self, exec_net):
        # net = amount - cost; sum(net * 2) == 2 * sum(amount - cost).
        got = await _val(exec_net, "sum(orders.net * 2)")
        twin = await _val(exec_net, "sum((orders.amount - orders.cost) * 2)")
        assert got == pytest.approx(twin)

    async def test_post_aggregation_filter(self, exec_backend):
        base = await _val(exec_backend, "sum(orders.amount - orders.cost)")
        resp = await exec_backend.execute(orders_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric="sum(orders.amount - orders.cost)", alias="m")],
            filters=["sum(orders.amount - orders.cost) > 45"]))
        kept = _cells(resp, "status", "m")
        assert set(kept) <= set(base)  # HAVING prunes rows, never invents them
        assert all(v > 45 for v in kept.values())


# --------------------------------------------------------------------------- #
# Cross-dataset expression sources (the lifted boundary — fail on current tree).
# --------------------------------------------------------------------------- #
class TestCrossModelExpressions:
    async def test_host_homed_expression(self, exec_backend):
        assert await _val(exec_backend, "sum(orders.amount - customers.discount)") == \
            pytest.approx(HOST_DISCOUNT_BY_STATUS)

    async def test_target_homed_expression_counts_each_customer_once(self, exec_backend):
        resp = await exec_backend.execute(orders_q(
            dimensions=["customers.tier"],
            metrics=[QueryMetric(metric="sum(customers.spend - customers.regions.pop)", alias="m")]))
        got = _tier_cells(resp, "m")
        for tier, expected in _spend_minus_pop_by_tier().items():
            if expected is None:
                assert got[tier] is None, tier
            else:
                assert got[tier] == pytest.approx(expected), tier

    async def test_spelling_never_moves_the_home(self, exec_backend):
        plain = await _val(exec_backend, "sum(customers.spend)")
        spelled = await _val(exec_backend, "sum(customers.spend + 0)")
        assert plain == pytest.approx(spelled)

    async def test_two_branch_homes_at_common_ancestor(self, exec_backend):
        assert await _val(exec_backend, "sum(customers.spend - stores.rent)") == \
            pytest.approx(_two_branch_by_status())

    async def test_explicit_grain_matches_the_query_grain_value(self, exec_backend):
        # partition_by=status over a status-grouped query == the ungrouped homed value.
        assert await _val(exec_backend, "sum(orders.amount - customers.discount, partition_by=orders.status)") == \
            pytest.approx(HOST_DISCOUNT_BY_STATUS)

    async def test_window_is_cardinality_neutral_and_valued_every_bucket(self, exec_backend):
        base = await exec_backend.execute(orders_q(
            time_dimensions=month_td("orders"), metrics=[QueryMetric(metric="sum(orders.amount)", alias="a")]))
        withw = await exec_backend.execute(orders_q(
            time_dimensions=month_td("orders"),
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="a"),
                      QueryMetric(metric="sum(orders.amount - customers.discount, window='90d')", alias="m")]))
        assert len(withw.data) == len(base.data)
        # Every bucket has orders, so the trailing-window metric is non-NULL throughout.
        assert all(row["m"] is not None for row in withw.data)

    async def test_filter_position_prunes_only(self, exec_backend):
        base = await _val(exec_backend, "sum(orders.amount)")
        resp = await exec_backend.execute(orders_q(
            dimensions=["orders.status"], metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            filters=["sum(orders.amount - customers.discount) > 45"]))
        kept = _cells(resp, "status", "m")
        for cell, v in kept.items():
            assert v == pytest.approx(base[cell])  # surviving values unchanged

    async def test_order_position_sorts_by_the_expression(self, exec_backend):
        # host-discount sums are new=50 > ok=39, so desc order is [new, ok].
        resp = await exec_backend.execute(orders_q(
            dimensions=["orders.status"], metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            order=[{"field": "sum(orders.amount - customers.discount)", "direction": "desc"}]))
        assert [row["orders.status"] for row in resp.data] == ["new", "ok"]

    async def test_computed_dimension_position_bands(self, exec_backend):
        # Both statuses' host-discount sums are positive (39, 50) → band 'hi'.
        resp = await exec_backend.execute(orders_q(
            dimensions=[{"field": "CASE WHEN sum(orders.amount - customers.discount, "
                         "partition_by=orders.status) > 0 THEN 'hi' ELSE 'lo' END", "alias": "band"},
                        "orders.status"],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="a")]))
        assert {row["band"] for row in resp.data} == {"hi"}

    async def test_custom_aggregation_resolves_on_the_anchor(self, exec_backend):
        resp = await exec_backend.execute(orders_q(
            dimensions=["customers.tier"],
            metrics=[QueryMetric(metric="wsum(customers.spend - customers.regions.pop)", alias="m")]))
        got = {k[0]: v["m"] for k, v in rows_by(resp, "customers.tier").items()}
        for tier, expected in _wsum_anchor_by_tier().items():
            if expected is None:
                assert got[tier] is None
            else:
                assert got[tier] == pytest.approx(expected)

    async def test_custom_aggregation_unknown_off_the_anchor(self):
        # wsum is defined on customers, not orders — the orders-anchored spelling is unknown.
        query = orders_q(metrics=[QueryMetric(metric="wsum(orders.amount - orders.cost)", alias="m")])
        with pytest.raises((ValueError,), match="(?i)unknown function"):
            await gen(query)

    async def test_target_homed_scope_closed_no_placeholder_leak(self):
        # The cross-dataset producer closes its scope and leaks no internal placeholder.
        sql = await gen(orders_q(
            dimensions=["customers.tier"],
            metrics=[QueryMetric(metric="sum(customers.spend - customers.regions.pop)", alias="m")]))
        assert_scope_closed(sql, dialect="duckdb")
        tree = sqlglot.parse_one(sql, read="duckdb")
        for group in tree.find_all(exp.Group):
            assert "__regroup__" not in group.sql(), sql
            assert not re.search(r"__agg\d+__", group.sql()), sql

    async def test_stage_scope_expression(self, exec_backend: SlayerQueryEngine):
        # Stage 2 aggregates an expression over stage 1's output column.
        stage1 = orders_q(name="stage1", dimensions=["orders.status"],
                          metrics=[QueryMetric(metric="sum(orders.amount - orders.cost)",
                                                 alias="amount_cost_sum")])
        root = orders_q(population="stage1",
                        metrics=[QueryMetric(metric="sum(stage1.amount_cost_sum - 1)",
                                               alias="total")])
        resp = await exec_backend.execute([stage1, root])
        col = next(c for c in resp.columns if c == "total" or c.endswith(".total"))
        assert float(resp.data[0][col]) == pytest.approx(101.0)  # (51-1)+(52-1)

    async def test_dotted_leaf_derived_key(self, exec_backend: SlayerQueryEngine):
        # No rename → the dotted leaf's dots collapse into the auto-named key.
        resp = await exec_backend.execute(orders_q(
            dimensions=["orders.status"], metrics=["sum(orders.amount - customers.discount)"]))
        assert "orders_amount_customers_discount_sum" in resp.columns


# --------------------------------------------------------------------------- #
# Expression source typing — fail-closed and kept-error scenarios.
# --------------------------------------------------------------------------- #
class TestExpressionSourceTyping:
    async def test_fanning_leaf_fails_closed(self):
        query = orders_q(metrics=[
            QueryMetric(metric="sum(orders.amount - customers.regions.bad_pop)", alias="m")])
        with pytest.raises(ValueError, match="(?i)unproven relationship hop|fanning") as ei:
            await gen(query)
        assert not re.search(r"DEV-\d+", str(ei.value))
        # A source-leaf crossing names the cross-dataset spelling as the remedy.
        assert "region_events" in str(ei.value)
        assert "Aggregate the target field directly" in str(ei.value)

    async def test_unanalysable_leaf_fails_closed(self):
        query = orders_q(metrics=[
            QueryMetric(metric="sum(orders.amount - customers.regions.unparseable)", alias="m")])
        models = dev1832_unparseable_datasets()
        with pytest.raises(ValueError, match="(?i)analy") as ei:
            await gen(query, datasets=models)
        assert "unparseable" in str(ei.value)

    async def test_first_over_expression_is_the_ranked_aggregate(self):
        query = orders_q(metrics=[
            QueryMetric(metric="first(orders.amount - customers.discount, orders.ordered_at)", alias="m")])
        assert "ROW_NUMBER" in (await gen(query)).upper()

    async def test_fully_attached_source_accepted(self, exec_backend):
        # Regression guard: the expression gate must not reject it.
        resp = await exec_backend.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="avg(sum(sales.amount, partition_by=[sales.city, sales.region]))", alias="m")]))
        got = {k[0]: v["m"] for k, v in rows_by(resp, "sales.region").items()
               if v["m"] is not None}
        assert got == pytest.approx(AVG_CITY_TOTAL_BY_REGION)

    async def test_mixed_row_and_attached_source_accepted(self, exec_backend):
        # Regression guard.
        resp = await exec_backend.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[QueryMetric(metric="sum(sales.quantity * avg(sales.unit_price, partition_by=sales.product))", alias="m")]))
        got = {k[0]: v["m"] for k, v in rows_by(resp, "sales.region").items()
               if v["m"] is not None}
        assert got == pytest.approx(MIXED_SUM_BY_REGION)

    _ATTACHED_PARAM = ("weighted_avg(customers.spend, "
                       "weight=sum(orders.amount, partition_by=customers.regions.name))")

    async def test_attached_parameter_accepted_under_associate(self, exec_backend):
        resp = await exec_backend.execute(orders_q(
            to_many_handling="associate", dimensions=["customers.tier"],
            metrics=[QueryMetric(metric=self._ATTACHED_PARAM, alias="m")]))
        vals = {k[0]: v["m"] for k, v in rows_by(resp, "customers.tier").items()}
        # Every REAL tier cell carries a weighted-average value; the orphan-order
        # NULL-tier cell is a normal population group and carries NULL, as in the
        # sibling cross-model-by-tier tests (accepted + compiled, per the spec).
        assert {t: v for t, v in vals.items() if t is not None}
        assert all(v is not None for t, v in vals.items() if t is not None)

    async def test_attached_parameter_identical_in_every_mode(self, exec_backend):
        # Scenario: Attached parameter on a row-level source executes under broadcast —
        # the parameter's producer roots at orders inside the customers-rooted producer.
        cells = {}
        for mode in (None, "broadcast", "associate", "error"):
            kw = {} if mode is None else {"to_many_handling": mode}
            resp = await exec_backend.execute(orders_q(
                dimensions=["customers.tier"],
                metrics=[QueryMetric(metric=self._ATTACHED_PARAM, alias="m")], **kw))
            assert not broadcast_warnings(resp)
            assert not associated_warnings(resp)
            cells[mode] = {k[0]: v["m"]
                           for k, v in rows_by(resp, "customers.tier").items()
                           if k[0] is not None}
            assert cells[mode]
            assert all(v is not None for v in cells[mode].values())
        for mode, got in cells.items():
            assert got == pytest.approx(cells[None]), mode


# --------------------------------------------------------------------------- #
# queries/cross-model-aggregates.
# --------------------------------------------------------------------------- #
class TestCrossModelCardinality:
    async def test_joined_sum_not_multiplied(self, exec_backend):
        # Regression guard: each customer's spend counted once regardless of order count.
        alone = await exec_backend.execute(orders_q(
            dimensions=["customers.tier"], metrics=[QueryMetric(metric="sum(customers.spend)", alias="s")]))
        withm = await exec_backend.execute(orders_q(
            dimensions=["customers.tier"],
            metrics=[QueryMetric(metric="sum(customers.spend)", alias="s"),
                      QueryMetric(metric="sum(orders.amount)", alias="a")]))
        a = {k[0]: v["s"] for k, v in rows_by(alone, "customers.tier").items()}
        b = {k[0]: v["s"] for k, v in rows_by(withm, "customers.tier").items()}
        assert a == pytest.approx(b)

    async def test_expression_homed_at_joined_model_not_multiplied(self, exec_backend):
        # Homed at customers, each customer counted once regardless of order count —
        # the per-customer oracle, not the colon twin (whose pop:sum homes at regions).
        resp = await exec_backend.execute(orders_q(
            dimensions=["customers.tier"],
            metrics=[QueryMetric(metric="sum(customers.spend - customers.regions.pop)", alias="m")]))
        got = _tier_cells(resp, "m")
        for tier, expected in _spend_minus_pop_by_tier().items():
            if expected is None:
                assert got[tier] is None, tier
            else:
                assert got[tier] == pytest.approx(expected), tier

    async def test_adding_cross_model_measure_is_cardinality_neutral(self, exec_backend):
        base = await exec_backend.execute(orders_q(
            dimensions=["orders.status"], metrics=[QueryMetric(metric="sum(orders.amount)", alias="a")]))
        withm = await exec_backend.execute(orders_q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="a"),
                      QueryMetric(metric="sum(orders.amount - customers.discount)", alias="m")]))
        a = {k[0]: v["a"] for k, v in rows_by(base, "orders.status").items()}
        b = {k[0]: v["a"] for k, v in rows_by(withm, "orders.status").items()}
        assert a == pytest.approx(b)
