"""One statement-wide typing for attached values: every stage carries it, the renderer reads it, an absent id fails."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.keys import AttachedKey
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine import query_engine as query_engine_module
from slayer.ir.planned import AttachedType
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import get_dialect
from slayer.sql.naming import AliasAllocator
from slayer.sql.scope import ScopeFrame
from tests import _dev1824_fixtures as cohort_fixtures
from tests._dev2000_fixtures import NY, tz_engine
from tests._dev2000_fixtures import default_datasets as tz_default_datasets
from tests._dev2000_fixtures import field as tz_field
from tests._dev2000_fixtures import orders_dataset as tz_orders_dataset
from tests._dev2015_fixtures import JAN_MAR, spine_engine, spine_td
from tests._attached_value_fixtures import (
    COHORT,
    COHORT_FILTER,
    COHORT_YEAR,
    MATRIX_FILTERS,
    Capture,
    attached_engine,
    attached_keys,
    datasets,
    install_capture,
    own_reads,
    revenue_query,
)

DIALECTS = ["sqlite", "duckdb"]


def _assert_parity(cap: Capture) -> None:
    """Every stage carries the one table; each value read anywhere is typed as its minting plan types it."""
    tables = [p.attached_types for p in cap.planned]
    assert all(t == tables[0] for t in tables), tables
    table = tables[0]
    assert set(table) == set(cap.typings)
    read = {a for p in cap.plans() for a in own_reads(p)}
    assert read, "no attached value read"
    assert read <= set(table), read - set(table)
    for attach in read:
        t, typing = table[attach], cap.typings[attach]
        assert isinstance(t, AttachedType)
        assert (t.value, t.element, t.native) == (typing.value(), typing.element(), typing.native()), attach


def _coverage(cap: Capture) -> set[str]:
    out: set[str] = set()
    stages = {id(p) for p in cap.planned}
    ons: dict[str, set[Any]] = {}
    for p in cap.plans():
        if id(p) not in stages and own_reads(p):
            out.add("nested")
        for a in p.regroup_attach_plans:
            if any(isinstance(s.placeholder, AttachedKey) for s in a.substitutions):
                out.add(a.attach_phase)
        for k in attached_keys(p):
            ons.setdefault(k.attach, set()).add(k.on)
    if any(len(v) > 1 for v in ons.values()):
        out.add("several-on")
    return out


ATTACHED_QUERIES: list[SlayerQuery] = [
    *(revenue_query(population=p, filter=[COHORT_FILTER]) for p in ("orders", "lineitem", None)),
    revenue_query(population="orders", filter=[f"year({COHORT}) = 1992"]),
    revenue_query(population="orders", dimensions=[{"field": COHORT_YEAR, "alias": "c"}]),
    *(revenue_query(population="orders", filter=[f]) for f in MATRIX_FILTERS.values()),
]


def _orders_query(**kw: Any) -> SlayerQuery:
    kw.setdefault("metrics", [{"metric": "sum(orders.amount)", "alias": "v"}])
    return SlayerQuery.model_validate({"population": "orders", **kw})


_CB = "date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))"
_CTD = {"field": "min(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month", "alias": "cohort"}
COHORT_QUERIES: list[Any] = [
    _orders_query(time_dimensions=[_CTD]),
    _orders_query(time_dimensions=[_CTD, {"field": "orders.ordered_at", "granularity": "month", "alias": "om"}],
                  main_time_dimension="cohort", metrics=[{"metric": "cumsum(sum(orders.amount))", "alias": "v"}]),
    _orders_query(time_dimensions=[_CTD], metrics=[{"metric": "sum(orders.amount, window='3m')", "alias": "v"}]),
    _orders_query(time_dimensions=[_CTD], filters=[f"{_CB} >= '2024-01-01'"],
                  order=[{"field": _CB, "direction": "desc"}]),
    _orders_query(metrics=[{"metric": f"count_distinct({_CB})", "alias": "v"}]),
    _orders_query(dimensions=["orders.region"],
                  filters=["date_trunc('month', max(customers.signup_at)) >= '2024-02-01'"]),
    _orders_query(time_dimensions=[_CTD], metrics=[{"metric": "last(customers.spend)", "alias": "v"}]),
    _orders_query(time_dimensions=[_CTD], metrics=[{"metric": "last(orders.amount, orders.ordered_at)", "alias": "v"}]),
    _orders_query(dimensions=[{"field": f"coalesce({_CB}, orders.ordered_at)", "alias": "cohort"}]),
    _orders_query(dimensions=["orders.customer_id"], time_dimensions=[{**_CTD, "granularity": "year", "alias": "cy"}],
                  order=[{"field": f"month({_CTD['field']})", "direction": "desc"}]),
    _orders_query(dimensions=["orders.region"],
                  metrics=[{"metric": "date_trunc('month', max(customers.signup_at))", "alias": "v"}]),
    _orders_query(dimensions=["orders.region"], metrics=[{"metric": "date_diff('month', date_trunc('month', "
                  "max(customers.signup_at)), date_trunc('month', max(orders.ordered_at)))", "alias": "v"}]),
    _orders_query(dimensions=["orders.region", "orders.channel"], metrics=[
        {"metric": "date_trunc('month', max(orders.ordered_at, partition_by=orders.region))", "alias": "v"}]),
    SlayerQuery.model_validate({"population": "customers", "dimensions": ["customers.tier"], "metrics": [
        {"metric": "date_trunc('month', max(orders.ordered_at))", "alias": "v"}]}),
    [SlayerQuery.model_validate({"name": "s1", "population": "orders", "time_dimensions": [_CTD],
                                 "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}]}),
     SlayerQuery.model_validate({"population": "s1", "metrics": [{"metric": "sum(s1.rev)", "alias": "v"}],
                                 "time_dimensions": [{"field": "s1.cohort", "granularity": "year"}]})],
    [SlayerQuery.model_validate({"name": "s1", "population": "orders", "dimensions": ["orders.customer_id"],
                                 "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
                                 "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}]}),
     SlayerQuery.model_validate({"population": "s1", "metrics": [{"metric": "sum(s1.rev)", "alias": "v"}],
                                 "time_dimensions": [{"field": "min(s1.ordered_at, partition_by=s1.customer_id)",
                                                      "granularity": "year"}]})],
]


def _buyer_datasets() -> list[SlayerDataset]:
    buyer = tz_field("buyer", DataType.INTEGER, expression="CASE WHEN id IN (1, 3) THEN 1 ELSE 2 END")
    return tz_default_datasets(tz_orders_dataset(extra_fields=[buyer]))


ZONE_COHORT = _orders_query(time_zone=NY, time_dimensions=[
    {"field": "min(orders.ordered_at, partition_by=orders.buyer)", "granularity": "month", "alias": "cohort"}])
SPINE_COHORT = SlayerQuery.model_validate({
    "time_dimensions": [spine_td(date_range=JAN_MAR)], "metrics": [{"metric": "sum(orders.amount)", "alias": "o"}],
    "dimensions": [{"field": "date_trunc('month', min(orders.order_date, partition_by=orders.customer_id))",
                    "alias": "cohort"}],
})


@pytest.fixture
def capture(monkeypatch: pytest.MonkeyPatch) -> Capture:
    return install_capture(monkeypatch)


@pytest.fixture(params=DIALECTS)
async def cohort_engine(request):
    async for e in cohort_fixtures.make_exec_engine(request):
        yield e


class TestStatementTable:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_parity_over_the_scenario_queries(self, dialect: str, capture: Capture) -> None:
        async with attached_engine(dialect) as eng:
            for query in ATTACHED_QUERIES:
                await eng.execute(query, dry_run=True)
                _assert_parity(capture)

    async def test_parity_over_the_cohort_queries(self, cohort_engine, capture: Capture) -> None:
        seen: set[str] = set()
        for query in COHORT_QUERIES:
            await cohort_engine.execute(query, dry_run=True)
            _assert_parity(capture)
            seen |= _coverage(capture)
        assert {"nested", "row", "combined", "several-on"} <= seen, seen

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_parity_over_the_spine_and_zone_cohorts(self, dialect: str, capture: Capture) -> None:
        async with spine_engine(dialect) as eng:
            await eng.execute(SPINE_COHORT, dry_run=True)
            _assert_parity(capture)
        async with tz_engine(dialect, datasets=_buyer_datasets()) as eng:
            await eng.execute(ZONE_COHORT, dry_run=True)
            _assert_parity(capture)

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_render_reads_present_untyped_entries_and_fails_closed_on_absent_ones(
        self, dialect: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        real = query_engine_module.plan_stages
        untyped = AttachedType(value=None, element=None, native=True)
        mode = {"keep": True}

        def retyped(*, queries, bundle):
            planned = real(queries=queries, bundle=bundle)
            table = {a: untyped for a in planned[0].attached_types} if mode["keep"] else {}
            return [p.model_copy(update={"attached_types": table}) for p in planned]

        monkeypatch.setattr(query_engine_module, "plan_stages", retyped)
        query = revenue_query(population="orders", filter=[MATRIX_FILTERS["integer"]])
        async with attached_engine(dialect) as eng:
            resp = await eng.execute(query)
            assert [float(r["rev"]) for r in resp.data] == [330.0]
            mode["keep"] = False
            with pytest.raises(RuntimeError, match="0__order_key_count|1__lineitem"):
                await eng.execute(query, dry_run=True)


def _orders() -> SlayerDataset:
    [orders] = [d for d in datasets() if d.name == "orders"]
    return orders


def _frame(table: dict[str, AttachedType]) -> ScopeFrame:
    alloc = AliasAllocator()
    bundle = ResolvedSourceBundle(dialect="duckdb", population=_orders(), referenced_datasets=datasets())
    return ScopeFrame(scope_id=alloc.next_scope_id("orders"), root_dataset=_orders(), root_relation="orders",
                      bundle=bundle, dialect=get_dialect("duckdb"), allocator=alloc, attached_types=table)


class TestScopeFrameReadsTheTable:
    def test_absent_attach_id_fails_closed(self) -> None:
        frame = _frame({})
        missing = AttachedKey(attach="7__missing")
        with pytest.raises(RuntimeError, match="7__missing"):
            frame.field_type(missing)
        with pytest.raises(RuntimeError, match="7__missing"):
            frame.field_element(missing)

    def test_present_untyped_entry_is_none_beside_an_absent_one_that_fails(self) -> None:
        frame = _frame({"0__v": AttachedType(value=None, element=None, native=True)})
        assert frame.field_type(AttachedKey(attach="0__v")) is None
        assert frame.field_element(AttachedKey(attach="0__v")) is None
        absent = AttachedKey(attach="1__absent")
        with pytest.raises(RuntimeError, match="1__absent"):
            frame.field_type(absent)

    def test_present_entry_types_the_read(self) -> None:
        frame = _frame({"0__v": AttachedType(value=DataType.DECIMAL, element=None, native=False),
                        "1__l": AttachedType(value=DataType.ARRAY, element=DataType.STRING, native=False)})
        assert frame.field_type(AttachedKey(attach="0__v")) == DataType.DECIMAL
        assert frame.field_element(AttachedKey(attach="1__l")) == DataType.STRING
