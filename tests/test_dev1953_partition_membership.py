"""Axiom 11.2: a rank-family transform's own ``partition_by=`` keys must be
determined by its operand grain, in every position; repeated keyword arguments die
in the parser (spec: queries/transforms › Rank-family partition keys are
determined by the operand grain; aggregations/functional-form › Repeated keyword
arguments are rejected)."""

from __future__ import annotations

from typing import Dict, Optional, Tuple

import pytest

from slayer.engine.bind_inputs import bind_query_inputs
from slayer.core.syntax import parse_expr
from slayer.ir.source_bundle import ResolvedSourceBundle

from slayer.core.query import QueryMetric

from tests._dev1840_fixtures import bundle as orders_bundle, q as orders_q
from tests._dev1847_fixtures import (
    _SALES_ROWS_WIDE,
    dev1847_datasets,
    make_exec_engine,
    rows_by,
    sales_q,
)
from tests._dev1953_fixtures import (
    AMOUNT,
    BAND,
    UREG,
    band_of,
    cell_totals,
    rank_within,
)
from tests._dev1919_fixtures import ordered_month_td

CRP = ["sales.city", "sales.region", "sales.product"]
NONMEMBER = "rank(sum(sales.amount, partition_by=[sales.city, sales.region]), partition_by=sales.product, direction='desc')"
MEMBER = "rank(sum(sales.amount, partition_by=[sales.city, sales.region]), partition_by=sales.region, direction='desc')"
UNGRAINED = "rank(sum(sales.amount), partition_by=sales.region, direction='desc')"
LAST_INNER = "last(sum(orders.amount, partition_by=[customers.regions.name, orders.ordered_at]))"
LAST_SHIFT = "last(time_shift(customers.regions.name, -1))"

MEMBER_RANKS = {
    ("East", "Zeta"): 1, ("East", "Delta"): 2, ("East", "Epsilon"): 2,
    ("North", "Beta"): 1, ("North", "Alpha"): 2,
    ("South", "Gamma"): 1, ("South", "Alpha"): 2,
    ("Gap", None): 1, ("Gap", "Kappa"): 2,
    ("Void", "Xi"): None,
}
CITY_NAME_RANKS = {
    ("East", "Zeta"): 1, ("East", "Epsilon"): 2, ("East", "Delta"): 3,
    ("North", "Beta"): 1, ("North", "Alpha"): 2,
    ("South", "Gamma"): 1, ("South", "Alpha"): 2,
    ("Gap", "Kappa"): 1, ("Gap", None): None,
    ("Void", "Xi"): 1,
}
REGION_BAND_RANKS = {
    ("North", "hi"): 1, ("North", "lo"): 2, ("South", "hi"): 1, ("South", "lo"): 2,
    ("East", "hi"): 1, ("Gap", "lo"): 1, ("Void", "lo"): None,
}


def _city_name_ranks() -> Dict[Tuple, Optional[int]]:
    """rank(city, partition_by=region, direction='desc'): city values descending, NULL ranks NULL."""
    cells = {(r[1], r[2]) for r in _SALES_ROWS_WIDE}
    out = {}
    for region, city in cells:
        peers = {c for rg, c in cells if rg == region and c is not None}
        out[(region, city)] = (None if city is None
                               else 1 + sum(1 for c in peers if c > city))
    return out


def _region_band_ranks() -> Dict[Tuple, Optional[int]]:
    band = band_of()
    return rank_within(cell_totals(lambda r: (r[1], band[(r[2], r[1])])))


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request):
    async for e in make_exec_engine(request=request):
        yield e


def _assert_membership_error(msg: str, *, key: str, grain: str, op: str = "rank") -> None:
    assert f"'{op}'" in msg, msg
    assert key in msg, msg
    assert "operand grain" in msg, msg
    assert f"({grain})" in msg, msg
    assert "partition_by=" in msg, msg


def _sales_bundle() -> ResolvedSourceBundle:
    models = dev1847_datasets()
    return ResolvedSourceBundle(dialect="postgres", population=models[0], referenced_datasets=models[1:])


def _metric(expression: str) -> QueryMetric:
    return QueryMetric(metric=expression, alias="r")


class TestOracleSelfCheck:
    def test_oracles_reproduce_spec_constants(self):
        assert rank_within(cell_totals(lambda r: (r[1], r[2]))) == MEMBER_RANKS
        assert _region_band_ranks() == REGION_BAND_RANKS
        assert _city_name_ranks() == CITY_NAME_RANKS


class TestNonMemberRejected:
    async def test_measure(self, engine):
        query = sales_q(dimensions=CRP, metrics=[_metric(NONMEMBER)])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'product'", grain="city, region")

    async def test_filter(self, engine):
        query = sales_q(
            dimensions=CRP, metrics=[AMOUNT], filters=[f"{NONMEMBER} <= 2"])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'product'", grain="city, region")

    async def test_dimension_position_plain_column(self, engine):
        dim = {"field": "rank(sum(sales.amount, partition_by=[sales.city, sales.product]), "
                             "partition_by=sales.region, direction='desc')", "alias": "r"}
        query = sales_q(dimensions=["sales.region", dim], metrics=[AMOUNT])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'region'", grain="city, product")

    async def test_aggregation_parameter(self, engine):
        query = sales_q(dimensions=CRP, metrics=[
            QueryMetric(metric=f"weighted_avg(sales.amount, weight={NONMEMBER})", alias="w")])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'product'", grain="city, region")

    async def test_order(self, engine):
        query = sales_q(
            dimensions=CRP, metrics=[AMOUNT],
            order=[{"field": NONMEMBER, "direction": "asc"}])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'product'", grain="city, region")

    @pytest.mark.parametrize(argnames="op,extra", argvalues=[
        ("dense_rank", ", direction='desc'"), ("percent_rank", ""), ("ntile", ", n=2"),
    ])
    async def test_every_rank_family_op(self, engine, op, extra):
        formula = f"{op}(sum(sales.amount, partition_by=[sales.city, sales.region]){extra}, partition_by=sales.product)"
        query = sales_q(dimensions=CRP, metrics=[_metric(formula)])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'product'", grain="city, region", op=op)

    async def test_composite_union_without_key(self, engine):
        formula = ("rank(sum(sales.amount, partition_by=[sales.city, sales.region]) "
                   "+ sum(sales.amount, partition_by=sales.city), partition_by=sales.product, direction='desc')")
        query = sales_q(dimensions=CRP, metrics=[_metric(formula)])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        _assert_membership_error(msg=str(ei.value), key="'product'", grain="city, region")


class TestMemberAccepted:
    async def test_member_key_executes(self, engine):
        resp = await engine.execute(sales_q(dimensions=CRP, metrics=[_metric(MEMBER)]))
        for (city, region, _), row in rows_by(resp, *CRP).items():
            assert row["r"] == MEMBER_RANKS[(region, city)], (city, region)

    async def test_composite_union_member(self, engine):
        formula = ("rank(sum(sales.amount, partition_by=[sales.city, sales.region]) "
                   "+ sum(sales.amount, partition_by=[sales.city, sales.product]), partition_by=sales.product, direction='desc')")
        resp = await engine.execute(sales_q(dimensions=CRP, metrics=[_metric(formula)]))
        assert resp.data

    async def test_ntile_member_executes(self, engine):
        formula = "ntile(sum(sales.amount, partition_by=[sales.city, sales.region]), n=2, partition_by=sales.region)"
        resp = await engine.execute(sales_q(dimensions=CRP, metrics=[_metric(formula)]))
        assert resp.data

    async def test_ungrained_inner_over_region_and_band(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region", BAND], metrics=[_metric(UNGRAINED)]))
        got = {k: v["r"]
               for k, v in rows_by(resp, "sales.region", "spend_band").items()}
        assert got == REGION_BAND_RANKS

    async def test_dimension_position_computed_dimension_key(self, engine):
        """The operand grain (city, region) determines ``ureg``: ranks equal ``partition_by=region``'s."""
        def rank_dim(key: str) -> dict:
            return {"field": "rank(sum(sales.amount, partition_by=[sales.city, sales.region]), "
                             f"partition_by={key}, direction='desc')", "alias": "r"}

        def totals(resp) -> dict:
            return {k: v["a"] for k, v in rows_by(resp, "ureg", "r").items()}

        got = await engine.execute(sales_q(dimensions=[UREG, rank_dim("ureg")], metrics=[AMOUNT]))
        member = await engine.execute(sales_q(dimensions=[UREG, rank_dim("sales.region")], metrics=[AMOUNT]))
        oracle = cell_totals(lambda r: (r[1].upper(), MEMBER_RANKS[(r[1], r[2])]))
        assert totals(got) == oracle
        assert totals(member) == oracle


class TestAggregateFreeInput:
    async def test_leaf_input_takes_query_grain(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=CRP, metrics=[_metric("rank(sales.city, partition_by=sales.region, direction='desc')")]))
        for (city, region, _), row in rows_by(resp, *CRP).items():
            assert row["r"] == CITY_NAME_RANKS[(region, city)], (city, region)

    # Bind level only: execution is DEV-1962.
    def test_literal_input_takes_query_grain(self):
        query = sales_q(dimensions=["sales.region"],
                        metrics=[_metric("rank(1, partition_by=sales.region, direction='desc')")])
        bind_query_inputs(query=query, bundle=_sales_bundle())


class TestPrecedence:
    async def test_ungrained_inner_keeps_query_dimension_error(self, engine):
        query = sales_q(dimensions=[BAND], metrics=[_metric(UNGRAINED)])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        msg = str(ei.value)
        assert "partition_by field 'region' is not a query dimension" in msg, msg
        assert "spend_band" in msg, msg
        assert "operand grain" not in msg, msg

    async def test_residue_error_precedes_membership(self, engine):
        dim = {"field": UNGRAINED, "alias": "r"}
        query = sales_q(dimensions=["sales.region", dim], metrics=[AMOUNT])
        with pytest.raises(ValueError) as ei:
            await engine.execute(query)
        msg = str(ei.value)
        assert "must declare partition_by= explicitly" in msg, msg
        assert "operand grain" not in msg, msg


def _bind_monthly(expression: str):
    query = orders_q(dimensions=["customers.regions.name"],
                     time_dimensions=ordered_month_td("orders"), metrics=[_metric(expression)])
    return bind_query_inputs(query=query, bundle=orders_bundle())


class TestOperandGrainTimeAxis:
    def test_windowed_inner_admits_active_bucket(self):
        _bind_monthly("rank(sum(orders.amount, window='1y', partition_by=customers.regions.name), "
                      "partition_by=orders.ordered_at, direction='desc')")

    def test_nested_last_drops_its_axis(self):
        with pytest.raises(ValueError) as ei:
            _bind_monthly(f"rank({LAST_INNER}, partition_by=orders.ordered_at, direction='desc')")
        _assert_membership_error(msg=str(ei.value), key="ordered_at",
                                 grain="customers.regions.name")

    def test_nested_last_keeps_remaining_keys(self):
        _bind_monthly(f"rank({LAST_INNER}, partition_by=customers.regions.name, direction='desc')")

    def test_aggregate_free_nested_last_drops_its_axis(self):
        with pytest.raises(ValueError) as ei:
            _bind_monthly(f"rank({LAST_SHIFT}, partition_by=orders.ordered_at, direction='desc')")
        _assert_membership_error(msg=str(ei.value), key="ordered_at",
                                 grain="customers.regions.name")

    def test_aggregate_free_nested_last_keeps_remaining_keys(self):
        _bind_monthly(f"rank({LAST_SHIFT}, partition_by=customers.regions.name, direction='desc')")

    def test_aggregate_free_leaf_beside_nested_last_keeps_the_query_grain(self):
        _bind_monthly(f"rank(customers.regions.name + {LAST_SHIFT}, partition_by=orders.ordered_at, direction='desc')")

    def test_aggregate_free_literal_beside_nested_last_drops_its_axis(self):
        with pytest.raises(ValueError) as ei:
            _bind_monthly(f"rank({LAST_SHIFT} + 1, partition_by=orders.ordered_at, direction='desc')")
        _assert_membership_error(msg=str(ei.value), key="ordered_at",
                                 grain="customers.regions.name")

    def test_aggregate_free_shift_keeps_the_query_grain(self):
        _bind_monthly("rank(time_shift(customers.regions.name, -1), partition_by=orders.ordered_at, direction='desc')")


class TestRepeatedKeyword:
    @pytest.mark.parametrize(argnames="formula,call", argvalues=[
        ("rank(sum(amount), partition_by=region, partition_by=city, direction='desc')", "rank"),
        ("sum(amount, partition_by=region, partition_by=city)", "sum"),
    ])
    def test_rejected_at_parse(self, formula, call):
        self._assert_rejected(expression=formula, call=call, kwarg="partition_by")

    @pytest.mark.parametrize(argnames="formula,call,kwarg", argvalues=[
        ("sum(amount, window='1y', window='2y')", "sum", "window"),
        ("ntile(sum(amount), n=2, n=3)", "ntile", "n"),
    ])
    def test_any_keyword(self, formula, call, kwarg):
        self._assert_rejected(expression=formula, call=call, kwarg=kwarg)

    @staticmethod
    def _assert_rejected(expression: str, *, call: str, kwarg: str) -> None:
        with pytest.raises(ValueError) as ei:
            parse_expr(expression)
        msg = str(ei.value)
        assert f"{call}() got keyword argument '{kwarg}' more than once." in msg, msg
