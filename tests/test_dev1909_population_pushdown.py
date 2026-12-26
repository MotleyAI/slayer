"""The query population's row filters restrict by association.

A row-level filter conjunct reaching the population root only across a fanning
(or unproven) hop restricts the population by a correlated semi-join (EXISTS) on
the host base query, so every aggregate over the population rows — inline or in a
host-rooted regroup producer (partitioned, windowed, first/last, host-grain wrap,
nested) — counts each population row once, in every ``to_many_handling`` mode and
whatever the query selects. The interim fanning-filter guard is retired: its fanning
arm becomes the semi-join, its unanalyzable arm a typed error, and an out-of-scope
conjunct (OR/NOT mixing local and cross-path refs, or several branches) fails
closed only when it would multiply the population.

Covers ``queries/semantics`` (Filters restrict by association or fail loudly;
Grain guarantee) and ``queries/cross-model-aggregates`` (Producer filter routing).
Executed dual-engine (SQLite + DuckDB) against the ``_dev1900_fixtures`` graph.
"""

from __future__ import annotations

import re
import warnings as _warnings

import pytest

from slayer.core.enums import TimeGranularity
from slayer.core.errors import (
    AssociatedGrainWarning,
    BroadcastGrainWarning,
    SlayerError,
    TimeAxisError,
)
from slayer.core.models import DatasetField, DataType
from slayer.core.query import QueryMetric, TimeDimension
from slayer.engine.plan import plan_query
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.scope_check import assert_scope_closed

from tests import _conditioned_fixtures as cf
from tests._dev1892_fixtures import assert_ref_free
from tests._dev1914_fixtures import WINDOW_BY_ORDER_MONTH, WINDOW_OK_BY_ORDER_MONTH
from tests._engine_helpers import _join_aliases
from tests._dev1900_fixtures import (
    AMOUNT_SUM,
    POP_FILTER_ASSOC_BY_STATUS,
    POP_FILTER_COUNT_BY_TIER,
    POP_FILTER_DERIVED_ASSOC,
    POP_FILTER_LAST_BY_TIER,
    POP_FILTER_NESTED_INNER_BY_TIER,
    POP_FILTER_OUT_OF_SCOPE_TIERS,
    POP_FILTER_PARTITIONED_BY_TIER,
    POP_FILTER_PRODUCER_ONLY,
    POP_FILTER_RAW_ROWS,
    POP_FILTER_STRUCTURAL_ASSOC,
    POP_FILTER_TWO_BRANCH,
    POP_FILTER_WINDOWED_BY_MONTH,
    TO_ONE_FILTER_AMOUNT,
    cust_q,
    dev1900_datasets,
    make_exec_engine,
    month_key,
    orders_q,
    pushed_filter_infos,
    rows_by,
    unparseable_derived_datasets,
)

MODES = ["broadcast", "associate", "error"]
OK = "orders.status = 'ok'"
OR_MIX = "customers.tier = 'bronze' or orders.status = 'ok'"

SPEND = QueryMetric(metric="sum(customers.spend)", alias="sp")
PARTITIONED = QueryMetric(metric="sum(customers.spend, partition_by=customers.tier)", alias="pt")
COUNT = QueryMetric(metric="count(customers.*)", alias="n")
WINDOWED = QueryMetric(metric="sum(customers.spend, window='1y')", alias="w")
LAST = QueryMetric(metric="last(customers.spend, customers.signup_at)", alias="l")
NESTED = QueryMetric(metric="avg(sum(customers.spend, partition_by=customers.tier))", alias="ac")
ORDERS_AMOUNT = QueryMetric(metric="sum(orders.amount)", alias="oa")

#: Python-warning carriers the semi-join push must never emit.
_SLAYER_WARNS = (
    BroadcastGrainWarning, AssociatedGrainWarning)


def _orders_month_td():
    return [TimeDimension(
        field="orders.ordered_at",
        granularity=TimeGranularity.MONTH)]


def _signup_month_td():
    return [TimeDimension(
        field="customers.signup_at",
        granularity=TimeGranularity.MONTH)]


@pytest.fixture(params=["sqlite", "duckdb"])
async def backend(request):
    async for e in make_exec_engine(request):
        yield request.param, e


@pytest.fixture(params=["sqlite", "duckdb"])
async def unparse_backend(request):
    async for e in make_exec_engine(request, datasets=unparseable_derived_datasets()):
        yield request.param, e


async def _dry(engine, query, dialect: str) -> str:
    dry = await engine.execute(query, dry_run=True)
    assert dry.sql is not None, "dry_run returned no SQL"
    assert_scope_closed(dry.sql, dialect=dialect)
    return dry.sql


def _pop_infos(resp) -> list:
    """The population-push entries: a semi_join_pushed entry naming no aggregate."""
    return [i for i in pushed_filter_infos(resp) if i.metric is None]


def _bundle1900() -> ResolvedSourceBundle:
    m = dev1900_datasets()
    src = next(x for x in m if x.name == "customers")
    return ResolvedSourceBundle(
        dialect="postgres",
        population=src, referenced_datasets=[x for x in m if x.name != "customers"])


class TestDateRangeMaskAccounting:
    """A fanning date-range population filter rides a host-rooted producer's EXISTS
    and drops from the producer's masks."""

    def _producer_plan(self):
        q = cust_q(
            time_dimensions=[{
                "field": "orders.ordered_at", "granularity": "month",
                "date_range": ["2020-01-01", "2020-12-31"]}],
            dimensions=["customers.tier"],
            metrics=[PARTITIONED],
            filters=["customers.tier = 'gold'"])
        planned = plan_query(query=q, bundle=_bundle1900())
        (attach,) = planned.regroup_attach_plans
        return attach.producer_plan

    def test_pushed_date_range_leaves_no_producer_frame_bound(self):
        pp = self._producer_plan()
        assert pp.semi_join_filters, "the fanning date-range must ride the EXISTS"
        assert len(pp.masks) == 1


class TestOrderWrapInheritsPopulation:
    """A host-grain ORDER-BY wrap over a joined sort key is a host-rooted producer;
    it inherits the population disposition (D1) and rides the EXISTS rather than
    inlining the fanning filter (which would multiply its wrapped aggregate)."""

    def _wrap_producer_plan(self):
        q = cust_q(
            dimensions=["customers.tier"], metrics=[SPEND], filters=[OK],
            order=[{"field": "orders.amount", "direction": "asc"}])
        planned = plan_query(query=q, bundle=_bundle1900())
        (attach,) = planned.regroup_attach_plans
        return attach.producer_plan

    def test_wrap_rides_exists_not_inline_fanning_filter(self):
        pp = self._wrap_producer_plan()
        assert pp.semi_join_filters, "the wrap must inherit the population EXISTS"
        # the fanning conjunct rode the EXISTS, so it is not an inline producer mask.
        assert pp.masks == []


class TestWindowedDerivedFanningAxisFailsClosed:
    """Decision 12 is closure-aware: a windowed metric whose active time axis is a
    host-local derived field — pathless in its own coordinates, but whose SQL
    crosses a fanning hop — fans like any other axis: it fails closed outside
    association and associates under it. The bare host-path is empty (reads as
    safe); only the dependency closure reveals the fan."""

    def _bundle(self) -> ResolvedSourceBundle:
        m = dev1900_datasets()
        cust = next(x for x in m if x.name == "customers")
        cust.fields.append(DatasetField(
            name="bad_date", datatype=DataType.DATE,
            expression="CAST(regions.region_events.value AS DATE)"))
        return ResolvedSourceBundle(
            dialect="postgres",
            population=cust, referenced_datasets=[x for x in m if x.name != "customers"])

    def _query(self, mode):
        return cust_q(
            time_dimensions=[{"field": "customers.bad_date", "granularity": "month"}],
            metrics=[WINDOWED], to_many_handling=mode)

    @pytest.mark.parametrize("mode", ["broadcast", "error"])
    def test_pathless_derived_window_axis_raises(self, mode):
        q, bundle = self._query(mode), self._bundle()
        with pytest.raises((SlayerError, ValueError)) as ei:
            plan_query(query=q, bundle=bundle)
        assert "bad_date" in str(ei.value)

    def test_pathless_derived_window_axis_associates(self):
        assert plan_query(query=self._query("associate"), bundle=self._bundle()) is not None


class TestMultiMeasureProducerNamesEveryMeasure:
    """A host-rooted producer carrying several public aggregates under one
    population semi-join reports a semi_join_pushed entry for EACH metric, not
    just the first."""

    async def test_every_producer_measure_named(self, backend):
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"],
            metrics=[
                QueryMetric(metric="sum(customers.spend, partition_by=customers.tier)", alias="ptsum"),
                QueryMetric(metric="max(customers.spend, partition_by=customers.tier)", alias="ptmax"),
            ],
            filters=[OK]))
        named = {i.metric for i in pushed_filter_infos(resp)}
        assert {"ptsum", "ptmax"} <= named


class TestHostBaseRestrictsByAssociation:
    @pytest.mark.parametrize("mode", MODES)
    async def test_structural_fanning_filter(self, backend, mode):
        """customers · orders.status='ok' · spend:sum = 420 (never 520), each mode."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            metrics=[SPEND], filters=[OK], to_many_handling=mode))
        assert float(resp.data[0]["sp"]) == pytest.approx(
            POP_FILTER_STRUCTURAL_ASSOC)
        (info,) = _pop_infos(resp)
        assert "status" in info.filter_text

    @pytest.mark.parametrize("mode", MODES)
    async def test_derived_fanning_filter(self, backend, mode):
        """orders · customers.regions.bad_pop>0 · amount:sum = 120 (never 220)."""
        _, engine = backend
        resp = await engine.execute(orders_q(
            metrics=[AMOUNT_SUM], filters=["customers.regions.bad_pop > 0"],
            to_many_handling=mode))
        assert float(resp.data[0]["amt"]) == pytest.approx(
            POP_FILTER_DERIVED_ASSOC)
        (info,) = _pop_infos(resp)
        assert "bad_pop" in info.filter_text

    async def test_base_restricts_by_exists_and_does_not_join_orders(self, backend):
        """The host base carries a correlated EXISTS and never LEFT JOINs orders."""
        dialect, engine = backend
        sql = await _dry(engine, cust_q(metrics=[SPEND], filters=[OK]), dialect)
        assert "EXISTS" in sql.upper(), sql
        assert "orders" not in _join_aliases(sql, dialect=dialect), sql

    async def test_population_push_is_not_a_python_warning(self, backend):
        """The push is response-only — never a Python-level warning, any mode."""
        _, engine = backend
        with _warnings.catch_warnings(record=True) as caught:
            _warnings.simplefilter("always")
            resp = await engine.execute(cust_q(metrics=[SPEND], filters=[OK]))
        assert _pop_infos(resp), "expected the population semi_join_pushed entry"
        assert [w for w in caught if issubclass(w.category, _SLAYER_WARNS)] == []


class TestSameRowBinding:
    async def test_filter_and_dimension_on_one_branch(self, backend):
        """dims=[orders.status], spend:sum, orders.amount=20 → one cell 'new'."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["orders.status"], metrics=[SPEND],
            filters=["orders.amount = 20"]))
        assert {r["orders.status"] for r in resp.data} == {"new"}


class TestToOneStaysInline:
    async def test_provably_to_one_filter_stays_inline(self, backend):
        """A to-one filter is a plain row restriction: SQL joins, no EXISTS push."""
        dialect, engine = backend
        q = orders_q(metrics=[AMOUNT_SUM], filters=["customers.tier = 'gold'"])
        resp = await engine.execute(q)
        assert float(resp.data[0]["amt"]) == pytest.approx(TO_ONE_FILTER_AMOUNT)
        assert _pop_infos(resp) == []
        assert "EXISTS" not in (await _dry(engine, q, dialect)).upper()


class TestProducersInheritDisposition:
    async def test_partitioned_by_tier(self, backend):
        """sum(spend, partition_by=tier) · ok = gold 190 / silver 230 (never 290);
        two entries: the producer metric and the population (no aggregate)."""
        dialect, engine = backend
        q = cust_q(dimensions=["customers.tier"], metrics=[PARTITIONED], filters=[OK])
        resp = await engine.execute(q)
        by = rows_by(resp, "customers.tier")
        assert set(by) == {(t,) for t in POP_FILTER_PARTITIONED_BY_TIER}
        for tier, spend in POP_FILTER_PARTITIONED_BY_TIER.items():
            assert float(by[(tier,)]["pt"]) == pytest.approx(spend), tier
        measures = {i.metric for i in pushed_filter_infos(resp)}
        assert None in measures, measures
        assert "pt" in measures, measures
        sql = await _dry(engine, q, dialect)
        assert "EXISTS" in sql.upper()
        assert "orders" not in _join_aliases(sql, dialect=dialect), sql

    async def test_count_by_tier(self, backend):
        """*:count over the distinct population per tier = gold 3 / silver 2."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], metrics=[COUNT], filters=[OK]))
        by = rows_by(resp, "customers.tier")
        assert set(by) == {(t,) for t in POP_FILTER_COUNT_BY_TIER}
        for tier, n in POP_FILTER_COUNT_BY_TIER.items():
            assert int(by[(tier,)]["n"]) == n, tier

    async def test_windowed_local_axis_inherits_restriction(self, backend):
        """sum(spend, window='1y') bucketed by customers.signup_at month over the
        ok population: each customer once, trailing-1y cumulative 100/250/310/420;
        the producer carries the EXISTS and never joins orders (both entries)."""
        dialect, engine = backend
        q = cust_q(
            time_dimensions=_signup_month_td(), metrics=[WINDOWED], filters=[OK])
        resp = await engine.execute(q)
        by_month = {
            month_key(r["customers.signup_at"]): r["w"]
            for r in resp.data if r["customers.signup_at"] is not None
        }
        assert set(by_month) == set(POP_FILTER_WINDOWED_BY_MONTH)
        for month, spend in POP_FILTER_WINDOWED_BY_MONTH.items():
            assert float(by_month[month]) == pytest.approx(spend), month
        measures = {i.metric for i in pushed_filter_infos(resp)}
        assert None in measures, measures
        assert "w" in measures, measures
        sql = await _dry(engine, q, dialect)
        assert "EXISTS" in sql.upper()
        assert "orders" not in _join_aliases(sql, dialect=dialect), sql

    @pytest.mark.parametrize("mode", [None, "associate"])
    @pytest.mark.parametrize("with_filter", [True, False])
    async def test_windowed_fanning_axis_associates(self, backend, mode, with_filter):
        """A window over a fanning time axis counts each customer once per month whose frame holds one of its
        (filter-passing) orders."""
        _, engine = backend
        kw = {"filter": [OK]} if with_filter else {}
        resp = await engine.execute(cust_q(
            time_dimensions=_orders_month_td(), metrics=[WINDOWED], to_many_handling=mode, **kw))
        got = {month_key(r["orders.ordered_at"]): float(r["w"]) for r in resp.data if r["orders.ordered_at"]}
        assert got == (WINDOW_OK_BY_ORDER_MONTH if with_filter else WINDOW_BY_ORDER_MONTH)

    @pytest.mark.parametrize("mode", ["broadcast", "error"])
    @pytest.mark.parametrize("with_filter", [True, False])
    async def test_windowed_fanning_axis_fails_closed(self, backend, mode, with_filter):
        """Outside association a window over a fanning time axis fails closed, filter or not, naming the time
        dimension and association among the remedies."""
        _, engine = backend
        kw = {"filter": [OK]} if with_filter else {}
        query = cust_q(
            time_dimensions=_orders_month_td(), metrics=[WINDOWED],
            to_many_handling=mode, **kw)
        with pytest.raises(TimeAxisError) as ei:
            await engine.execute(query)
        msg = str(ei.value)
        assert "ordered_at" in msg, msg
        assert re.search(r"to_many_handling|associat", ei.value.suggestion or "", re.IGNORECASE), msg
        assert_ref_free(msg)

    async def test_first_last_producer_with_sibling_sum(self, backend):
        """A first/last producer over a local axis coexists with the population
        disposition: last(spend) picks are per tier, the sibling sum is unmultiplied."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], metrics=[SPEND, LAST], filters=[OK]))
        by = rows_by(resp, "customers.tier")
        assert set(by) == {(t,) for t in POP_FILTER_PARTITIONED_BY_TIER}
        for tier, spend in POP_FILTER_PARTITIONED_BY_TIER.items():
            assert float(by[(tier,)]["sp"]) == pytest.approx(spend), tier
        for tier, last in POP_FILTER_LAST_BY_TIER.items():
            assert float(by[(tier,)]["l"]) == pytest.approx(last), tier

    async def test_nested_producer_inherits_restriction(self, backend):
        """avg(sum(spend, partition_by=tier)) · dims=[tier]: inner totals count each
        customer once (gold 190, not 290); the EXISTS rides the producer body."""
        dialect, engine = backend
        q = cust_q(dimensions=["customers.tier"], metrics=[NESTED], filters=[OK])
        resp = await engine.execute(q)
        by = rows_by(resp, "customers.tier")
        assert set(by) == {(t,) for t in POP_FILTER_NESTED_INNER_BY_TIER}
        for tier, inner in POP_FILTER_NESTED_INNER_BY_TIER.items():
            assert float(by[(tier,)]["ac"]) == pytest.approx(inner), tier
        sql = await _dry(engine, q, dialect)
        assert "EXISTS" in sql.upper()
        assert "orders" not in _join_aliases(sql, dialect=dialect), sql

    async def test_two_branches_restrict_independently(self, backend):
        """spend:sum · [ok, regions.region_events.value>=50] = 280; one entry each."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            metrics=[SPEND],
            filters=[OK, "regions.region_events.value >= 50"]))
        assert float(resp.data[0]["sp"]) == pytest.approx(POP_FILTER_TWO_BRANCH)
        assert len(_pop_infos(resp)) == 2


class TestProducerOnlySpine:
    async def test_producer_only_value(self, backend):
        """orders.amount:sum over ok orders = 82 (population restriction on the spine)."""
        _, engine = backend
        resp = await engine.execute(cust_q(metrics=[ORDERS_AMOUNT], filters=[OK]))
        assert float(resp.data[0]["oa"]) == pytest.approx(POP_FILTER_PRODUCER_ONLY)

    async def test_producer_only_no_match_yields_one_null_row(self, backend):
        """A predicate no order passes still yields the one row of a query without dimensions (Law 10)."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            metrics=[ORDERS_AMOUNT], filters=["orders.status = 'nonesuch'"]))
        assert resp.data == [{"oa": None}]


class TestRawRowMode:
    async def test_raw_rows_never_multiplied(self, backend):
        """distinct_dimension_values=False · ok = one row per distinct population
        customer (5), never one per matching order (6)."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], filters=[OK], distinct_dimension_values=False))
        assert len(resp.data) == POP_FILTER_RAW_ROWS


class TestOutOfScopeNowPushed:
    """The out-of-scope OR-mix conjunct no longer fails closed or drops —
    it restricts the population/producer by a boolean-total semi-join."""

    async def test_dims_only_keeps_applying(self, backend):
        """An out-of-scope OR conjunct restricts dims-only result rows, no warning."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], filters=[OR_MIX]))
        assert {r["customers.tier"] for r in resp.data} == POP_FILTER_OUT_OF_SCOPE_TIERS

    async def test_host_producer_pushes_not_drops(self, backend):
        """A host-rooted producer pushes the OR-mix conjunct by semi-join: gold 190
        / silver 230 / bronze 40, no dropped warning."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], metrics=[PARTITIONED], filters=[OR_MIX]))
        by = rows_by(resp, "customers.tier")
        for tier, spend in {"gold": 190.0, "silver": 230.0, "bronze": 40.0}.items():
            assert float(by[(tier,)]["pt"]) == pytest.approx(spend), tier

    @pytest.mark.parametrize("mode", MODES)
    async def test_producer_pushes_not_drops(self, backend, mode):
        """The OR-mix conjunct restricts the producer by semi-join in every mode
        (gold 190 / silver 230 / bronze 40), never dropped-and-warned, never an
        error under error mode."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], metrics=[PARTITIONED], filters=[OR_MIX],
            to_many_handling=mode))
        by = rows_by(resp, "customers.tier")
        for tier, spend in {"gold": 190.0, "silver": 230.0, "bronze": 40.0}.items():
            assert float(by[(tier,)]["pt"]) == pytest.approx(spend), tier

    @pytest.mark.parametrize("mode", MODES)
    async def test_inline_aggregate_pushes(self, backend, mode):
        """OR-mix over the population with a plain inline aggregate restricts by
        association = 460 (never 560), every mode; no dropped warning."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            metrics=[SPEND], filters=[OR_MIX], to_many_handling=mode))
        assert float(resp.data[0]["sp"]) == pytest.approx(460.0)

    async def test_raw_row_pushes(self, backend):
        """OR-mix in raw-row mode returns one row per population customer (6)."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["customers.tier"], filters=[OR_MIX], distinct_dimension_values=False))
        assert len(resp.data) == 6


class TestUnanalyzableFailsClosed:
    @pytest.mark.parametrize("with_measure", [True, False])
    @pytest.mark.parametrize("mode", MODES)
    async def test_unanalyzable_dependency(self, unparse_backend, with_measure, mode):
        """A filter on a derived field no dialect can parse fails closed, with or
        without an aggregate, in every mode — naming the filter and the field."""
        _, engine = unparse_backend
        kw = {"filter": ["customers.regions.unparseable > 0"], "to_many_handling": mode}
        q = (orders_q(metrics=[AMOUNT_SUM], **kw) if with_measure
             else orders_q(dimensions=["customers.tier"], **kw))
        with pytest.raises(ValueError) as ei:
            await engine.execute(q)
        msg = str(ei.value)
        assert "analyse" in msg, msg
        assert "unparseable" in msg, msg
        assert_ref_free(msg)


class TestUnaffectedShapes:
    async def test_dimension_only_query_unaffected(self, backend):
        """A fanning filter with no metrics executes, restricted by association."""
        _, engine = backend
        resp = await engine.execute(cust_q(dimensions=["customers.tier"], filters=[OK]))
        assert {r["customers.tier"] for r in resp.data} == {"gold", "silver"}


class TestBoundaryAssociationArmUntouched:
    async def test_association_producer_gets_no_population_semi_join(self, backend):
        """associate spend:sum by orders.status filtered orders.amount in (20,30):
        new 100 / ok 150 (unchanged) and no population entry is added."""
        _, engine = backend
        resp = await engine.execute(cust_q(
            dimensions=["orders.status"], metrics=[SPEND],
            filters=["orders.amount in (20, 30)"], to_many_handling="associate"))
        by = rows_by(resp, "orders.status")
        for status, spend in POP_FILTER_ASSOC_BY_STATUS.items():
            assert float(by[(status,)]["sp"]) == pytest.approx(spend), status
        assert _pop_infos(resp) == [], "no population semi-join on the association arm"


# --------------------------------------------------------------------------- #
# A filter across a conditioned hop restricts by association on its pairs and its condition (spec:
# models/relationship-conditions › Conditioned hops work wherever hops work)
# --------------------------------------------------------------------------- #
_COUNT = {"metric": "count(*)", "alias": "n"}


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_a_filter_across_an_unproven_condition_restricts_by_it(cond_backend: str) -> None:
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(cf.q(population="orders", metrics=[cf.REVENUE],
                                      filters=["orders.later_returns.reason = 'late'"]))
    # Orders 1 and 2 precede a late return; order 3 is after it.
    assert [cf.norm(r["revenue"]) for r in resp.data] == [300.0]


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_a_filter_across_an_unproven_band_restricts_by_it(cond_backend: str) -> None:
    datasets = cf.all_datasets(salgrade=cf.salgrade_dataset(with_range_key=False))
    async with cf.engine(cond_backend, datasets) as eng:
        resp = await eng.execute(cf.q(population="emp", metrics=[_COUNT], filters=["emp.grade.grade = 3"]))
    assert [cf.norm(r["n"]) for r in resp.data] == [1.0]


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_a_filter_across_a_reversed_band_hop_correlates_on_the_condition(cond_backend: str) -> None:
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(cf.q(population="salgrade", dimensions=["salgrade.grade"], metrics=[_COUNT],
                                      filters=["salgrade.emp.ename = 'B'"]))
    assert cf.rows(resp, "salgrade.grade", "n") == [(3.0, 1.0)]


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_a_filter_across_a_reversed_interval_hop_correlates_on_the_condition(cond_backend: str) -> None:
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(cf.q(population="tier_history", dimensions=["tier_history.tier"], metrics=[_COUNT],
                                      filters=["tier_history.tier_at_sale.amount > 250"]))
    # Only order 3 (300, gold at its date) passes; customer 7's silver version is not associated with it.
    assert cf.rows(resp, "tier_history.tier", "n") == [("gold", 1.0)]
