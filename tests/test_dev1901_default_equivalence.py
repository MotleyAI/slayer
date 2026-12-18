"""A definition default computes exactly as its explicit spelling.

Executed on SQLite and DuckDB against hand-derived oracles: every producer kind
(local, cross-dataset, association, trailing window, second-order), every position
(metric, filter, order key), explicit string fragments, shadowed bare defaults,
quoted mixed-frame defaults, and the fanning default homing like its twin.
"""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.errors import SlayerError
from slayer.core.keys import AggregateKey, anchor_token
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.elaborate import elaborate_query
from slayer.ir.terms import Aggregate
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1840_fixtures import month_key
from tests._dev1901_fixtures import (
    AMOUNT_BY_STATUS,
    CASE_C,
    CASE_O,
    CASE_POP,
    MIX_QUOTED,
    ORACLE_LITERALS,
    SHADOW_ASSOC,
    SHADOW_CM,
    SHADOW_WINDOW,
    W_REGION_ID,
    WCASE_ASSOC,
    WCASE_CM,
    WCASE_LOCAL,
    WCASE_SECOND_ORDER,
    WCASE_WINDOW,
    WCS_BY_STATUS,
    WSUM,
    WSUM_FAN,
    bundle1901,
    derive_oracles,
    dev1901_datasets,
    make_exec_engine,
    orders_q,
    window_param_datasets,
)
from tests import _dev1954_fixtures
from tests._dev1954_fixtures import RNAME, WPOP_BY_RNAME, by_key
from tests._engine_helpers import _engine_generate
from tests._trusted import trusting_all

TD = [{"field": "customers.signup_at", "granularity": "month"}]
CASE_C_Q = CASE_C.replace("spend", "customers.spend")


def test_oracles_re_derive_from_the_raw_rows():
    assert derive_oracles() == ORACLE_LITERALS


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request):
    async for e in make_exec_engine(request):
        yield e


@pytest.fixture(params=["sqlite", "duckdb"])
async def trusted_engine(request):
    """Trusted relationships: the filter/order pins describe the inline join."""
    async for e in make_exec_engine(request, datasets=trusting_all(dev1901_datasets())):
        yield e


async def _value(engine, expression: str) -> float:
    resp = await engine.execute(orders_q(metrics=[{"metric": expression, "alias": "w"}]))
    return float(resp.data[0]["w"])


async def _by(engine, expression: str, *, dim: str, **kw) -> dict:
    resp = await engine.execute(orders_q(
        dimensions=[f"orders.{dim}"], metrics=[{"metric": expression, "alias": "w"}], **kw))
    return {r[f"orders.{dim}"]: float(r["w"]) for r in resp.data}


async def _by_month(engine, expression: str) -> dict:
    resp = await engine.execute(orders_q(
        time_dimensions=TD, metrics=[{"metric": expression, "alias": "w"}]))
    return {month_key(r["customers.signup_at"]): float(r["w"])
            for r in resp.data if r["customers.signup_at"] is not None}


def _home_path(expression: str) -> tuple:
    elab = elaborate_query(
        query=orders_q(metrics=[{"metric": expression, "alias": "m"}]), bundle=bundle1901())
    assert elab.prebound is not None
    root = elab.prebound.declared_metrics[-1].bound.value_key
    assert isinstance(root, AggregateKey), root
    term = elab.terms[root]
    assert isinstance(term, Aggregate), term
    return term.home_path


class TestDefaultEqualsTwin:
    async def test_one_query_both_spellings(self, engine) -> None:
        resp = await engine.execute(orders_q(
            metrics=["wsum(orders.amount)", "wsum(orders.amount, weight=orders.store_no)"]))
        row = resp.data[0]
        assert float(row["orders.amount_wsum"]) == pytest.approx(WSUM)
        assert float(row["orders.amount_wsum_weight_store_no"]) == pytest.approx(WSUM)


class TestExpressionDefaultEveryProducer:
    """``CASE`` defaults equal the expression-source spelling at the same home."""

    async def test_local(self, engine) -> None:
        assert await _value(engine, "wcase(orders.amount)") == pytest.approx(WCASE_LOCAL)
        assert await _value(engine, f"sum(orders.amount * {CASE_O})") == pytest.approx(WCASE_LOCAL)

    async def test_cross_model(self, engine) -> None:
        assert await _value(engine, "wcase_c(customers.spend)") == pytest.approx(WCASE_CM)
        assert await _value(
            engine, f"sum(customers.spend * {CASE_C_Q})") == pytest.approx(WCASE_CM)

    async def test_association(self, engine) -> None:
        kw = dict(dim="status", to_many_handling="associate")
        assert await _by(engine, "wcase_c(customers.spend)", **kw) == WCASE_ASSOC
        assert await _by(engine, f"sum(customers.spend * {CASE_C_Q})", **kw) == WCASE_ASSOC

    async def test_trailing_window(self, engine) -> None:
        assert await _by_month(engine, "wcase_c(customers.spend, window='1y')") == WCASE_WINDOW
        assert await _by_month(
            engine, f"sum(customers.spend * {CASE_C_Q}, window='1y')") == WCASE_WINDOW

    async def test_second_order_outer(self, engine) -> None:
        inner = "sum(orders.amount, partition_by=customers.regions.id)"
        assert await _value(engine, f"wcase_pop({inner})") == pytest.approx(WCASE_SECOND_ORDER)
        assert await _value(
            engine, f"sum({inner} * {CASE_POP})") == pytest.approx(WCASE_SECOND_ORDER)

    async def test_string_fragment_twin(self, engine) -> None:
        assert await _value(engine, f"wsum(orders.amount, weight='{CASE_O}')") \
            == pytest.approx(WCASE_LOCAL)


class TestDefaultInFilterAndOrder:
    """A dotted / derived default evaluates identically outside metric position."""

    @pytest.mark.parametrize("agg", ["wcs", "wcd"])
    async def test_measure_position(self, engine, agg: str) -> None:
        assert await _by(engine, f"{agg}(orders.amount)", dim="status") == WCS_BY_STATUS

    @pytest.mark.parametrize("agg", ["wcs", "wcd"])
    async def test_filter_position(self, trusted_engine, agg: str) -> None:
        threshold = (WCS_BY_STATUS["ok"] + WCS_BY_STATUS["new"]) / 2
        query = orders_q(dimensions=["orders.status"], metrics=[{"metric": "sum(orders.amount)", "alias": "s"}],
                         filters=[f"{agg}(orders.amount) > {threshold}"])
        resp = await trusted_engine.execute(query)
        assert {r["orders.status"]: float(r["s"]) for r in resp.data} \
            == {"ok": AMOUNT_BY_STATUS["ok"]}
        sql = (await trusted_engine.execute(query, dry_run=True)).sql
        assert sql is not None
        assert "JOIN customers" in sql, sql

    @pytest.mark.parametrize("agg", ["wcs", "wcd"])
    async def test_order_key(self, trusted_engine, agg: str) -> None:
        query = orders_q(dimensions=["orders.status"], metrics=[{"metric": "sum(orders.amount)", "alias": "s"}],
                         order=[{"field": f"{agg}(orders.amount)", "direction": "asc"}])
        resp = await trusted_engine.execute(query)
        assert [r["orders.status"] for r in resp.data] == sorted(
            WCS_BY_STATUS, key=WCS_BY_STATUS.__getitem__)
        sql = (await trusted_engine.execute(query, dry_run=True)).sql
        assert sql is not None
        assert "JOIN customers" in sql, sql


class TestStringFragments:
    async def test_string_equals_unquoted(self, engine) -> None:
        assert await _value(engine, "wsum(orders.amount, weight='customers.region_id')") \
            == pytest.approx(W_REGION_ID)
        assert await _value(engine, "wsum(orders.amount, weight=customers.region_id)") \
            == pytest.approx(W_REGION_ID)


class TestShadowedBareDefault:
    """A bare ``factor`` default reads the owner's field, not the root's."""

    async def test_cross_model(self, engine) -> None:
        assert await _value(engine, "wshadow(customers.spend)") == pytest.approx(SHADOW_CM)
        assert await _value(
            engine, "wshadow(customers.spend, weight=customers.factor)") == pytest.approx(SHADOW_CM)

    async def test_association(self, engine) -> None:
        kw = dict(dim="status", to_many_handling="associate")
        assert await _by(engine, "wshadow(customers.spend)", **kw) == SHADOW_ASSOC
        assert await _by(
            engine, "wshadow(customers.spend, weight=customers.factor)", **kw) == SHADOW_ASSOC

    async def test_trailing_window(self, engine) -> None:
        assert await _by_month(engine, "wshadow(customers.spend, window='1y')") == SHADOW_WINDOW
        assert await _by_month(
            engine, "wshadow(customers.spend, window='1y', weight=customers.factor)") \
            == SHADOW_WINDOW


class TestQuotedMixedFrameDefault:
    async def test_quoted_owner_column_plus_root_column(self, engine) -> None:
        assert await _value(engine, "wmix_q(customers.spend)") == pytest.approx(MIX_QUOTED)
        assert await _value(
            engine, "sum(customers.spend * (customers.group + orders.amount))") \
            == pytest.approx(MIX_QUOTED)


class TestFanningDefaultHomesLikeItsTwin:
    """α: a default crossing a fanning hop homes at the fanned dataset, like its twin."""

    def test_home_path(self) -> None:
        home = (anchor_token("customers"), "regions", "region_events")
        assert _home_path("wsum_fan(customers.regions.countries.gdp)") == home
        assert _home_path("wsum_fan(customers.regions.countries.gdp, "
                          "weight=customers.regions.region_events.value)") == home

    async def test_executes(self, engine) -> None:
        assert await _value(engine, "wsum_fan(customers.regions.countries.gdp)") \
            == pytest.approx(WSUM_FAN)
        assert await _value(
            engine, "wsum_fan(customers.regions.countries.gdp, "
                    "weight=customers.regions.region_events.value)") == pytest.approx(WSUM_FAN)
        assert await _value(
            engine, "sum(customers.regions.countries.gdp * customers.regions.region_events.value)") \
            == pytest.approx(WSUM_FAN)


class TestFanningKwarg:
    async def test_fanning_kwarg_homes_on_its_dataset(self) -> None:
        # region_events determines its region's pop: the aggregate is computed over region_events rows.
        sql = await _gen("wsum_cust_spend(regions.pop, weight=region_events.value)", source_dataset="regions")
        total = next(sqlglot.parse_one(sql, read="sqlite").find_all(exp.Sum))
        select = total.find_ancestor(exp.Select)
        assert select is not None
        assert select.args["from_"].this.name == "region_events"


async def _gen(expression: str, *, source_dataset: str = "orders") -> str:
    models = sorted(dev1901_datasets(), key=lambda m: m.name != source_dataset)
    return await _engine_generate(
        query=SlayerQuery(population=source_dataset,
                          metrics=[QueryMetric(metric=expression, alias="w")]),
        dataset=models[0], extra_datasets=models[1:], dialect="sqlite", validate=False)


class TestWindowReservedAtSave:
    @pytest.mark.parametrize("placeholder", [True, False])
    async def test_save_rejects(self, tmp_path, placeholder: bool) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        model = window_param_datasets(placeholder=placeholder)[0]
        with pytest.raises(SlayerError, match="(?s)wwin.*trailing|trailing.*wwin"):
            await storage.save_dataset(model)


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine1954(request):
    async for e in _dev1954_fixtures.make_exec_engine(request):
        yield e


class TestDefaultAndTwinOneProducer:
    """``weight`` defaults to ``customers.hr.pop``: default and twin share one producer."""

    QUERY = {"population": "orders", "dimensions": ["customers.hr.rname"],
             "metrics": [{"metric": "wpop(orders.amount)", "alias": "a"},
                          {"metric": "wpop(orders.amount, weight=customers.hr.pop)", "alias": "b"}]}

    async def test_both_names_one_value(self, engine1954) -> None:
        resp = await engine1954.execute(SlayerQuery.model_validate(self.QUERY))
        assert by_key(resp, RNAME, "a") == WPOP_BY_RNAME
        assert by_key(resp, RNAME, "b") == WPOP_BY_RNAME

    async def test_one_producer(self, engine1954) -> None:
        sql = (await engine1954.execute(SlayerQuery.model_validate(self.QUERY), dry_run=True)).sql
        assert sql is not None
        sums = list(sqlglot.parse_one(sql, dialect="duckdb").find_all(exp.Sum))
        assert len(sums) == 1, sql
