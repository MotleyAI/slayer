"""Rank-family ordering direction and NULL inputs (spec: queries/transforms › Rank-family
ordering direction; Rank-family NULL inputs rank NULL; queries/measure-naming › Rank
direction spelled as its bare value)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from slayer.core import errors as core_errors
from slayer.core.keys import TransformKey
from slayer.core.models import DatasetMetric
from slayer.core.scope import DatasetScope
from slayer.engine.binding import bind_expr
from slayer.core.syntax import TransformCall, parse_expr
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._dev1847_fixtures import (
    _SALES_ROWS_WIDE,
    corders_dataset,
    customers_dataset,
    dev1847_datasets,
    gen,
    make_exec_engine,
    regions_dataset,
    rows_by,
    sales_dataset,
    sales_q,
)
from tests._rank_direction_fixtures import (
    CITY_DENSE_DESC,
    CITY_NAME_RANK_ASC,
    CITY_RANK_ASC,
    DIALECTS,
    MIN_CITY_RANK_ASC,
    NTILE2,
    PERCENT_RANK,
    RANK_ASC,
    RANK_DESC,
    REGION_TOTALS,
    cell_totals,
    rank_within,
    rank_windows,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.core.query import QueryMetric

BOTH_SPELLINGS = ("direction='asc'", "direction='desc'", "lowest first", "highest first")


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request):
    async for e in make_exec_engine(request=request):
        yield e


def _sales_with_metric(expression: str):
    model = sales_dataset()
    model.metrics = [DatasetMetric(name="saved_rank", expression=expression)]
    return [model, regions_dataset(), customers_dataset(), corders_dataset()]


@pytest.fixture(params=["sqlite", "duckdb"])
async def saved_asc_engine(request):
    async for e in make_exec_engine(
            request=request, datasets=_sales_with_metric("rank(sum(sales.amount), direction='asc')")):
        yield e


@pytest.fixture(params=["sqlite", "duckdb"])
async def saved_bare_engine(request):
    async for e in make_exec_engine(request=request, datasets=_sales_with_metric("rank(sum(sales.amount))")):
        yield e


def _m(expression: str, name: str = "r") -> QueryMetric:
    return QueryMetric(metric=expression, alias=name)


def _by_region(resp, name: str = "r") -> dict:
    return {k[0]: v[name] for k, v in rows_by(resp, "sales.region").items()}


def _by_region_city(resp, name: str = "r") -> dict:
    return {k: v[name] for k, v in rows_by(resp, "sales.region", "sales.city").items()}


def _approx(d: dict) -> dict:
    return {k: (None if v is None else pytest.approx(v)) for k, v in d.items()}


def _bind(expression: str):
    models = dev1847_datasets()
    bundle = ResolvedSourceBundle(dialect="postgres", population=models[0],
                                  referenced_datasets=models[1:])
    return bind_expr(parse_expr(expression), scope=DatasetScope(population=models[0]),
                     bundle=bundle).value_key


def _fails_like_its_comparison_twin(*, expression: str, twin: str) -> str:
    """``expression`` fails like ``twin``, its non-parameter ``name = value`` parenthesised; returns the message."""
    with pytest.raises(ValueError) as twin_info:
        _bind(twin)
    with pytest.raises(ValueError) as info:
        _bind(expression)
    assert type(info.value) is type(twin_info.value), str(info.value)
    assert "==" not in str(info.value)
    return str(info.value)


def _assert_missing_direction(msg: str, op: str = "rank") -> None:
    assert f"'{op}'" in msg or f"{op}(" in msg, msg
    for part in BOTH_SPELLINGS:
        assert part in msg, (part, msg)


class TestOracleSelfCheck:
    def test_region_ranks(self):
        flat = {(None, r): v for r, v in REGION_TOTALS.items()}
        assert {k[1]: v for k, v in rank_within(flat, descending=False).items()} == RANK_ASC
        assert {k[1]: v for k, v in rank_within(flat, descending=True).items()} == RANK_DESC
        assert REGION_TOTALS == {k[0]: v for k, v in cell_totals(lambda r: (r[1],)).items()}

    def test_city_ranks(self):
        totals = cell_totals(lambda r: (r[1], r[2]))
        assert rank_within(totals, descending=False) == CITY_RANK_ASC
        assert rank_within(totals, descending=True, dense=True) == CITY_DENSE_DESC
        names = {(r[1], r[2]): r[2] for r in _SALES_ROWS_WIDE}
        assert rank_within(names, descending=False) == CITY_NAME_RANK_ASC


# --------------------------------------------------------------------------- #
# Direction: executed values.
# --------------------------------------------------------------------------- #
class TestDirectionValues:
    async def test_ascending_rank_lowest_first(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("rank(sum(sales.amount), direction='asc')")]))
        assert _by_region(resp) == RANK_ASC

    async def test_descending_rank_highest_first(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("rank(sum(sales.amount), direction='desc')")]))
        assert _by_region(resp) == RANK_DESC

    async def test_dense_rank_takes_direction(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("dense_rank(sum(sales.amount), direction='asc')")]))
        assert _by_region(resp) == RANK_ASC

    @pytest.mark.parametrize("spelling", ["ASC", "Ascending", " ascending "])
    async def test_synonyms_execute(self, engine, spelling):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m(f"rank(sum(sales.amount), direction='{spelling}')")]))
        assert _by_region(resp) == RANK_ASC

    async def test_non_numeric_inner(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("rank(min(sales.city), direction='asc')")]))
        assert _by_region(resp) == MIN_CITY_RANK_ASC

    async def test_combines_with_partition_by(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region", "sales.city"],
            metrics=[_m("rank(sum(sales.amount), partition_by=sales.region, direction='asc')")]))
        assert _by_region_city(resp) == CITY_RANK_ASC

    async def test_both_directions_stay_distinct(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=["rank(sum(sales.amount), direction='asc')", "rank(sum(sales.amount), direction='desc')"]))
        assert _by_region(resp, "sales.rank_amount_sum_asc") == RANK_ASC
        assert _by_region(resp, "sales.rank_amount_sum_desc") == RANK_DESC

    async def test_ntile_and_percent_rank_ascending(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[_m("ntile(sum(sales.amount), n=2)", "nt"), _m("percent_rank(sum(sales.amount))", "pr")]))
        assert _by_region(resp, "nt") == NTILE2
        assert _by_region(resp, "pr") == _approx(PERCENT_RANK)


class TestDirectionInEveryPosition:
    async def test_filter_keeps_the_cheapest(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("sum(sales.amount)", "a")],
            filters=["rank(sum(sales.amount), direction='asc') <= 1"]))
        assert set(_by_region(resp, "a")) == {"Gap"}

    async def test_order_by_ascending_rank(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("sum(sales.amount)", "a")],
            order=[{"field": "rank(sum(sales.amount), direction='asc')", "direction": "asc"}]))
        assert [r["sales.region"] for r in resp.data] == ["Gap", "North", "South", "East", "Void"]

    async def test_computed_dimension(self, engine):
        dim = {"field": "rank(sum(sales.amount, partition_by=sales.region), direction='asc')", "alias": "rk"}
        resp = await engine.execute(sales_q(
            dimensions=["sales.region", dim], metrics=[_m("sum(sales.amount)", "a")]))
        got = {k[0]: k[1] for k in rows_by(resp, "sales.region", "rk")}
        assert got == RANK_ASC

    @pytest.mark.parametrize(("direction", "want"), [("asc", 1340 / 32), ("desc", 810 / 33)])
    async def test_aggregation_parameter(self, engine, direction, want):
        resp = await engine.execute(sales_q(metrics=[_m(
            f"weighted_avg(sales.amount, weight=rank(sum(sales.amount, partition_by=sales.region), "
            f"direction='{direction}'))", "w")]))
        [row] = resp.data
        assert float(row["w"]) == pytest.approx(want)

    async def test_saved_model_measure(self, saved_asc_engine):
        resp = await saved_asc_engine.execute(sales_q(dimensions=["sales.region"], metrics=["sales.saved_rank"]))
        assert _by_region(resp, "sales.saved_rank") == RANK_ASC


# --------------------------------------------------------------------------- #
# Binding.
# --------------------------------------------------------------------------- #
class TestBinding:
    @pytest.mark.parametrize(("spelling", "canonical"), [
        ("desc", "desc"), ("DESC", "desc"), (" Descending ", "desc"),
        ("asc", "asc"), ("Ascending", "asc"), (" ASCENDING", "asc"),
    ])
    def test_synonyms_normalise(self, spelling, canonical):
        got = _bind(f"rank(sum(sales.amount), direction='{spelling}')")
        want = _bind(f"rank(sum(sales.amount), direction='{canonical}')")
        assert isinstance(got, TransformKey)
        assert got == want
        assert got.descending == (canonical == "desc",)

    def test_directions_are_distinct_values(self):
        assert _bind("rank(sum(amount), direction='asc')") != _bind("rank(sum(amount), direction='desc')")
        assert (_bind("dense_rank(sum(amount), direction='asc')")
                != _bind("dense_rank(sum(amount), direction='desc')"))

    def test_ntile_and_percent_rank_carry_no_direction(self):
        for formula in ("ntile(sum(sales.amount), n=4)", "percent_rank(sum(sales.amount))"):
            key = _bind(formula)
            assert isinstance(key, TransformKey)
            assert all(k != "direction" for k, _v in key.kwargs)

    def test_error_is_a_query_type_error(self):
        assert issubclass(core_errors.TransformArgumentError, core_errors.QueryTypeError)
        assert issubclass(core_errors.TransformArgumentError, ValueError)


# --------------------------------------------------------------------------- #
# Direction errors.
# --------------------------------------------------------------------------- #
_MISSING = [
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("rank(sum(sales.amount))")]},
                 "rank", id="measure"),
    pytest.param({"dimensions": ["sales.region", "sales.city"],
                  "metrics": [_m("dense_rank(sum(sales.amount), partition_by=sales.region)")]},
                 "dense_rank", id="measure-dense-partitioned"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("sum(sales.amount)", "a")],
                  "filters": ["rank(sum(sales.amount)) <= 2"]}, "rank", id="filter"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("sum(sales.amount)", "a")],
                  "order": [{"field": "rank(sum(sales.amount))", "direction": "asc"}]},
                 "rank", id="order"),
    pytest.param({"dimensions": ["sales.region", {"field": "rank(sum(sales.amount, partition_by=sales.region))",
                                            "alias": "rk"}],
                  "metrics": [_m("sum(sales.amount)", "a")]}, "rank", id="computed-dimension"),
    pytest.param({"dimensions": ["sales.region"],
                  "metrics": [_m("weighted_avg(sales.amount, weight=rank(sum(sales.amount, "
                                  "partition_by=sales.region)))", "w")]},
                 "rank", id="aggregation-parameter"),
]


class TestDirectionErrors:
    @pytest.mark.parametrize(("fields", "op"), _MISSING)
    async def test_missing_direction_fails_before_sql(self, engine, fields, op):
        query = sales_q(**fields)
        for dry_run in (True, False):
            with pytest.raises(core_errors.TransformArgumentError) as ei:
                await engine.execute(query, dry_run=dry_run)
            _assert_missing_direction(str(ei.value), op=op)

    async def test_saved_measure_without_direction(self, saved_bare_engine):
        query = sales_q(dimensions=["sales.region"], metrics=["sales.saved_rank"])
        with pytest.raises(core_errors.TransformArgumentError) as ei:
            await saved_bare_engine.execute(query)
        _assert_missing_direction(str(ei.value))

    @pytest.mark.parametrize("formula", [
        "rank(sum(sales.amount), direction='up')",
        "rank(sum(sales.amount), direction=region)",
        "rank(sum(sales.amount), direction=1)",
        "dense_rank(sum(sales.amount), direction='')",
        "ntile(sum(sales.amount), n=2, direction='sideways')",
        "percent_rank(sum(sales.amount), direction=region)",
    ])
    async def test_unrecognised_or_non_literal(self, engine, formula):
        query = sales_q(dimensions=["sales.region"], metrics=[_m(formula)])
        with pytest.raises(core_errors.TransformArgumentError) as ei:
            await engine.execute(query)
        msg = str(ei.value)
        for word in ("asc", "desc", "ascending", "descending"):
            assert word in msg, msg

    @pytest.mark.parametrize(("formula", "op"), [
        ("ntile(n=2, order_by=[desc(sum(sales.amount))], direction='desc')", "ntile"),
        ("percent_rank(order_by=[asc(sum(sales.amount))], direction='asc')", "percent_rank"),
    ])
    async def test_ntile_and_percent_rank_reject_direction(self, engine, formula, op):
        query = sales_q(dimensions=["sales.region"], metrics=[_m(formula)])
        for dry_run in (True, False):
            with pytest.raises(core_errors.TransformArgumentError) as ei:
                await engine.execute(query, dry_run=dry_run)
            msg = str(ei.value)
            assert op in msg, msg
            assert "direction=" in msg, msg
            assert "order_by=" in msg, msg

    @pytest.mark.parametrize("formula", [
        "lag(sum(sales.amount), periods=region)",
        "time_shift(sum(sales.amount), granularity='month')",
        "ntile(sum(sales.amount))",
        "ntile(sum(sales.amount), n=0)",
        "ntile(sum(sales.amount), n=region)",
    ])
    def test_other_transform_argument_errors_are_typed(self, formula):
        with pytest.raises(core_errors.TransformArgumentError):
            _bind(formula)

    @pytest.mark.parametrize(("formula", "twin"), [
        ("rank(sum(sales.amount), foo=1, direction='desc')", "rank(sum(sales.amount), (foo=1), direction='desc')"),
        ("percent_rank(sum(sales.amount), foo=1)", "percent_rank(sum(sales.amount), (foo=1))"),
        ("consecutive_periods(sum(sales.amount) > 0, foo=1)", "consecutive_periods(sum(sales.amount) > 0, (foo=1))"),
        ("rank(sum(sales.amount), foo=1)", "rank(sum(sales.amount), (foo=1))"),
        ("dense_rank(sum(sales.amount), foo=1)", "dense_rank(sum(sales.amount), (foo=1))"),
        ("percent_rank(sum(sales.amount), foo=1)", "percent_rank(sum(sales.amount), (foo=1))"),
    ])
    def test_non_parameter_name_is_a_positional_comparison(self, formula, twin):
        msg = _fails_like_its_comparison_twin(expression=formula, twin=twin)
        assert "keyword argument 'foo'" not in msg, msg

    def test_non_parameter_name_outside_rank_family_lists_no_rank_keywords(self):
        msg = _fails_like_its_comparison_twin(expression="lag(sum(sales.amount), foo=1)", twin="lag(sum(sales.amount), (foo=1))")
        assert "partition_by" not in msg, msg
        assert "direction" not in msg, msg


class TestImporterParity:
    @pytest.mark.parametrize("formula", [
        "rank(sum(sales.amount))",
        "dense_rank(sum(sales.amount), partition_by=sales.region)",
        "rank(sum(sales.amount), direction='sideways')",
        "ntile(sum(sales.amount), n=4, direction='up')",
    ])
    def test_parse_is_pure_syntax_and_the_binder_judges(self, formula):
        assert isinstance(parse_expr(formula), TransformCall)
        with pytest.raises(core_errors.TransformArgumentError):
            _bind(formula)

    @pytest.mark.parametrize(("formula", "want"), [
        ("rank(sum(sales.amount), direction='Ascending')", "asc"),
        ("dense_rank(sum(sales.amount), partition_by=sales.region, direction='DESC')", "desc"),
    ])
    def test_accepts_and_normalises(self, formula, want):
        key = _bind(formula)
        assert isinstance(key, TransformKey)
        assert key.descending == (want == "desc",)

    def test_ntile_keeps_no_direction(self):
        key = _bind("ntile(sum(sales.amount), n=4)")
        assert isinstance(key, TransformKey)
        assert "direction" not in dict(key.kwargs)
        assert dict(key.kwargs)["n"] == Decimal(4)


# --------------------------------------------------------------------------- #
# NULL inputs.
# --------------------------------------------------------------------------- #
class TestNullInputs:
    async def test_mixed_null_and_non_null(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=[_m("rank(sum(sales.amount), direction='desc')", "rk"),
                      _m("percent_rank(sum(sales.amount))", "pr"),
                      _m("ntile(sum(sales.amount), n=2)", "nt")]))
        assert _by_region(resp, "rk") == RANK_DESC
        assert _by_region(resp, "pr") == _approx(PERCENT_RANK)
        assert _by_region(resp, "nt") == NTILE2

    async def test_all_null_partition(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region", "sales.city"],
            metrics=[_m("dense_rank(sum(sales.amount), partition_by=sales.region, direction='desc')")]))
        assert _by_region_city(resp) == CITY_DENSE_DESC

    async def test_null_row_inside_partition_takes_no_position(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region", "sales.city"],
            metrics=[_m("rank(sales.city, partition_by=sales.region, direction='asc')")]))
        assert _by_region_city(resp) == CITY_NAME_RANK_ASC

    async def test_filter_drops_null_ranked_rows(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m("sum(sales.amount)", "a")],
            filters=["rank(sum(sales.amount), direction='asc') <= 5"]))
        assert set(_by_region(resp, "a")) == {"East", "Gap", "North", "South"}

    @pytest.mark.parametrize(("formula", "op"), [
        ("ntile(sum(sales.amount), n=2)", "ntile"),
        ("percent_rank(sum(sales.amount))", "percent_rank"),
        ("dense_rank(sum(sales.amount), direction='asc')", "dense_rank"),
    ])
    async def test_null_inner_is_null_for_every_function(self, engine, formula, op):
        resp = await engine.execute(sales_q(dimensions=["sales.region"], metrics=[_m(formula)]))
        got = _by_region(resp)
        assert got["Void"] is None, (op, got)
        assert all(v is not None for k, v in got.items() if k != "Void"), (op, got)


# --------------------------------------------------------------------------- #
# Emission shape across dialects.
# --------------------------------------------------------------------------- #
_EMISSION = [
    pytest.param("rank(sum(sales.amount), direction='asc')", "RANK", False, id="rank-asc"),
    pytest.param("rank(sum(sales.amount), direction='desc')", "RANK", True, id="rank-desc"),
    pytest.param("dense_rank(sum(sales.amount), direction='asc')", "DENSERANK", False, id="dense-asc"),
    pytest.param("dense_rank(sum(sales.amount), direction='desc')", "DENSERANK", True, id="dense-desc"),
    pytest.param("ntile(sum(sales.amount), n=4)", "NTILE", False, id="ntile"),
    pytest.param("ntile(sum(sales.amount), n=4, direction='desc')", "NTILE", True, id="ntile-desc"),
    pytest.param("percent_rank(sum(sales.amount))", "PERCENTRANK", False, id="percent-rank"),
    pytest.param("percent_rank(sum(sales.amount), direction='desc')", "PERCENTRANK", True, id="percent-rank-desc"),
]


class TestEmission:
    @pytest.mark.parametrize("dialect", DIALECTS)
    @pytest.mark.parametrize(("formula", "fn", "descending"), _EMISSION)
    async def test_window_orders_by_direction_and_isolates_nulls(self, dialect, formula, fn, descending):
        sql = await gen(sales_q(dimensions=["sales.region"], metrics=[_m(formula)]), dialect=dialect)
        [window] = rank_windows(sql, dialect=dialect)
        assert window.fn == fn
        assert window.descending is descending
        assert window.null_flag, sql
        assert window.null_guarded, sql
        assert window.partition_sql == []
        # ntile breaks ties by the cell, so a tile never depends on the plan.
        assert len(window.tie_sql) == (1 if fn == "NTILE" else 0), sql

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_partition_keys_precede_the_null_flag(self, dialect):
        sql = await gen(sales_q(
            dimensions=["sales.region", "sales.city"],
            metrics=[_m("rank(sum(sales.amount), partition_by=sales.region, direction='asc')")]), dialect=dialect)
        [window] = rank_windows(sql, dialect=dialect)
        assert len(window.partition_sql) == 1, sql
        assert "region" in window.partition_sql[0], sql
        assert window.null_flag
        assert window.null_guarded
        assert not window.descending

    @pytest.mark.parametrize("formula", [p.values[0] for p in _EMISSION])
    async def test_tsql_matches_postgres(self, formula):
        query = sales_q(dimensions=["sales.region"], metrics=[_m(formula)])
        [pg] = rank_windows(await gen(query, dialect="postgres"), dialect="postgres")
        [ts] = rank_windows(await gen(query, dialect="tsql"), dialect="tsql")
        assert (ts.fn, ts.descending, ts.null_flag, ts.null_guarded) == (
            pg.fn, pg.descending, True, True)


# --------------------------------------------------------------------------- #
# Result-key naming.
# --------------------------------------------------------------------------- #
class TestNaming:
    @pytest.mark.parametrize(("formula", "key"), [
        ("rank(sum(sales.amount), direction='desc')", "sales.rank_amount_sum_desc"),
        ("rank(sum(sales.amount), direction='Ascending')", "sales.rank_amount_sum_asc"),
        ("rank(sum(sales.amount), partition_by=sales.region, direction='asc')",
         "sales.rank_amount_sum_partition_by_region_asc"),
        ("dense_rank(sum(sales.amount), direction=' DESC ')", "sales.dense_rank_amount_sum_desc"),
        ("ntile(sum(sales.amount), n=4)", "sales.ntile_amount_sum_n_4"),
    ])
    async def test_unnamed_key(self, engine: SlayerQueryEngine, formula, key):
        resp = await engine.execute(sales_q(dimensions=["sales.region", "sales.city"], metrics=[formula]))
        assert key in resp.columns, resp.columns
        assert not any("direction" in c for c in resp.columns), resp.columns
