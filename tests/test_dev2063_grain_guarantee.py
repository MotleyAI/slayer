"""Grain guarantee: a value evaluated only for a filter, an order key or an attach
join never changes the result's grain (spec: ``queries/semantics`` › Grain
guarantee). Executed on SQLite + DuckDB over ``tests/_dev1739_fixtures.py``
(per-customer order totals c1=90, c2=70, c3=50; tiers gold=140, silver=70;
regions RegN=160, RegS=50); plan-level checks read ``PlannedQuery.grain``.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Callable, Optional

import pytest
from pydantic import ValidationError

from slayer.core.errors import MaterialisationStageError
from slayer.core.enums import DataType
from slayer.core.keys import (
    AggregateKey,
    AttachedKey,
    ArithmeticKey,
    FieldKey,
    LiteralKey,
    Phase,
)
from slayer.core.models import SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.plan import plan_query
from slayer.ir.planned import (
    PlannedQuery,
    RegroupAttachPlan,
    RegroupSubstitution,
    Stage,
    StageKind,
    ValueSlot,
    slots_in_phase,
)
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.generator import generate_from_planned

from tests._dev1739_fixtures import dev1739_datasets, make_exec_engine, month_key, month_td


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_engine(request):
    async for engine in make_exec_engine(request):
        yield engine


def _band(key: str, threshold: int) -> dict:
    return {
        "field": f"case when sum(orders.amount, partition_by={key}) > {threshold} "
                      "then 'high' else 'other' end",
        "alias": "band",
    }


REVENUE = QueryMetric(metric="sum(orders.amount)", alias="revenue")


def _q(**kw) -> SlayerQuery:
    return SlayerQuery(population="orders", **kw)


def _rows(resp, *cols) -> list:
    """Every result row as a tuple — a list, so a repeated row stays visible."""
    return sorted((tuple(r[c] for c in cols) for r in resp.data), key=repr)


# --------------------------------------------------------------------------- #
# Shape A — a row filter on a computed dimension's partition key.
# --------------------------------------------------------------------------- #
class TestPartitionKeyFilter:
    @pytest.mark.parametrize("flt", ["orders.customer_id is not null", "orders.customer_id + 0 > 0"])
    async def test_filter_on_partition_key_keeps_band_grain(self, exec_engine, flt) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=[_band("orders.customer_id", 50)], metrics=[REVENUE], filters=[flt],
        ))
        assert _rows(resp, "band", "revenue") == [("high", 160.0), ("other", 50.0)]

    async def test_restricting_filter_keeps_band_grain(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=[_band("orders.customer_id", 50)], metrics=[REVENUE],
            filters=["orders.customer_id = 1 or orders.customer_id = 2"],
        ))
        assert _rows(resp, "band", "revenue") == [("high", 160.0)]

    async def test_single_band_is_one_row(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=[_band("orders.customer_id", 10)], metrics=[REVENUE],
            filters=["orders.customer_id is not null"],
        ))
        assert _rows(resp, "band", "revenue") == [("high", 210.0)]

    async def test_measure_partitioned_by_band_under_partition_key_filter(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", _band("orders.customer_id", 50)],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="s"),
                      QueryMetric(metric="sum(orders.amount, partition_by=band)", alias="bt")],
            filters=["orders.customer_id is not null"],
        ))
        assert _rows(resp, "orders.region", "band", "s", "bt") == [
            ("North", "high", 100.0, 160.0),
            ("South", "other", 50.0, 50.0),
            (None, "high", 60.0, 160.0),
        ]


class TestGrainConsumersUnderPartitionKeyFilter:
    """Each grain consumer (ranked kernel, transform, trailing window, frame bound)
    beside the band; ``customer_id`` is never NULL, so the filter is value-neutral."""

    async def test_ranked_measure(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=[_band("orders.customer_id", 50)],
            metrics=[QueryMetric(metric="last(orders.amount, orders.ordered_at)", alias="v")],
            filters=["orders.customer_id is not null"],
        ))
        assert _rows(resp, "band", "v") == [("high", 60.0), ("other", 25.0)]

    @pytest.mark.parametrize("formula,extra_filters,expected", [
        ("cumsum(sum(orders.amount))", [], [
            ("high", "2024-01", 30.0), ("high", "2024-02", 100.0), ("high", "2024-03", 160.0),
            ("other", "2024-01", 25.0), ("other", "2024-03", 50.0),
        ]),
        ("sum(orders.amount, window='60d')", [], [
            ("high", "2024-01", 30.0), ("high", "2024-02", 100.0), ("high", "2024-03", 130.0),
            ("other", "2024-01", 25.0), ("other", "2024-03", 25.0),
        ]),
        ("sum(orders.amount, window='60d')", ["orders.ordered_at >= '2024-02-01'"], [
            ("high", "2024-02", 100.0), ("high", "2024-03", 130.0), ("other", "2024-03", 25.0),
        ]),
    ])
    async def test_time_ordered_measure(self, exec_engine, formula, extra_filters, expected) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=[_band("orders.customer_id", 50)], time_dimensions=month_td(),
            metrics=[QueryMetric(metric=formula, alias="v")],
            filters=["orders.customer_id is not null", *extra_filters],
        ))
        got = sorted(((r["band"], month_key(r["orders.ordered_at"]), float(r["v"]))
                      for r in resp.data), key=repr)
        assert got == expected


class TestJoinedPartitionKeyFilter:
    @pytest.mark.parametrize("key,threshold", [
        ("customers.tier", 50),
        ("customers.regions.name", 40),
    ])
    async def test_band_spanning_two_key_values_is_one_row(self, exec_engine, key, threshold) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=[_band(key, threshold)], metrics=[REVENUE],
            filters=[f"{key} is not null"],
        ))
        assert _rows(resp, "band", "revenue") == [("high", 210.0)]


# --------------------------------------------------------------------------- #
# Shape B — an order key beside a first/last metric.
# --------------------------------------------------------------------------- #
class TestOrderKeyBesideRankedMeasure:
    @pytest.mark.parametrize("order_col", ["orders.city", "customers.regions.name"])
    @pytest.mark.parametrize("formula,expected", [
        ("last(orders.amount, orders.ordered_at)", 60.0),
        ("first(orders.amount, orders.ordered_at)", 10.0),
    ])
    async def test_zero_dimension_query_is_one_row(
        self, exec_engine, formula, expected, order_col,
    ) -> None:
        resp = await exec_engine.execute(_q(
            metrics=[QueryMetric(metric=formula, alias="v")],
            order=[{"field": order_col, "direction": "desc"}],
        ))
        assert _rows(resp, "v") == [(expected,)]

    async def test_one_row_per_dimension_value(self, exec_engine) -> None:
        # Regression guard: a dimensioned query already wraps the sort key.
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region"],
            metrics=[QueryMetric(metric="last(orders.amount, orders.ordered_at)", alias="v")],
            order=[{"field": "orders.city", "direction": "desc"}],
        ))
        assert _rows(resp, "orders.region", "v") == [("North", 30.0), ("South", 25.0), (None, 60.0)]


# --------------------------------------------------------------------------- #
# Producer whose grain holds a computed dimension (regression guard).
# --------------------------------------------------------------------------- #
class TestProducerGrainCoverage:
    async def test_measure_partitioned_by_computed_dimension(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", _band("orders.customer_id", 50)],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="s"),
                      QueryMetric(metric="sum(orders.amount, partition_by=band)", alias="bt")],
        ))
        assert _rows(resp, "orders.region", "band", "s", "bt") == [
            ("North", "high", 100.0, 160.0),
            ("South", "other", 50.0, 50.0),
            (None, "high", 60.0, 160.0),
        ]


# --------------------------------------------------------------------------- #
# PlannedQuery.grain — the planner-owned grain fact.
# --------------------------------------------------------------------------- #
def _bundle() -> ResolvedSourceBundle:
    models = dev1739_datasets()
    return ResolvedSourceBundle(dialect="duckdb", population=models[0], referenced_datasets=models[1:])


def _plan(**kw) -> PlannedQuery:
    return plan_query(query=_q(**kw), bundle=_bundle())


def _slot_id_by_alias(pq: PlannedQuery, alias: str) -> str:
    [sid] = [s.id for s in slots_in_phase(pq.slots, phase=Phase.ROW) if alias in s.public_aliases]
    return sid


class TestPlannedGrain:
    def test_grain_is_dimension_positions_in_order(self) -> None:
        pq = _plan(
            dimensions=["orders.region", {"field": "orders.region", "alias": "r2"}, _band("orders.customer_id", 50)],
            time_dimensions=month_td(), metrics=[REVENUE],
        )
        assert pq.grain == [
            _slot_id_by_alias(pq, "orders.region"),
            _slot_id_by_alias(pq, "band"),
            _slot_id_by_alias(pq, "orders.ordered_at"),
        ]

    @pytest.mark.parametrize("formula", ["sum(orders.amount)", "last(orders.amount, orders.ordered_at)"])
    def test_grouped_zero_dimension_grain_is_empty(self, formula) -> None:
        pq = _plan(metrics=[QueryMetric(metric=formula, alias="v")])
        assert pq.grain == []

    def test_raw_rows_grain_is_none(self) -> None:
        pq = _plan(dimensions=["orders.region", "orders.city"], distinct_dimension_values=False)
        assert pq.grain is None

    def test_partition_key_filter_column_is_not_a_base_column(self) -> None:
        pq = _plan(
            dimensions=[_band("orders.customer_id", 50)], metrics=[REVENUE],
            filters=["orders.customer_id is not null"],
        )
        assert pq.grain == [_slot_id_by_alias(pq, "band")]
        [hidden] = [s for s in slots_in_phase(pq.slots, phase=Phase.ROW) if s.key == FieldKey(path=(), leaf="customer_id")]
        assert hidden.hidden
        assert hidden.needs_field is False


# --------------------------------------------------------------------------- #
# The grain-determination invariant (hand-built plans).
# --------------------------------------------------------------------------- #
_BASE = Stage(kind=StageKind.BASE)
_REGION = FieldKey(path=(), leaf="region")
_CITY = FieldKey(path=(), leaf="city")
_SUM = AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum")
_PLACEHOLDER = AttachedKey(attach="a0", on=(("p_d", _REGION),))


def _stage_error(build: Callable[[], object]) -> str:
    """The ``MaterialisationStageError`` message ``build`` raises, unwrapped from pydantic."""
    with pytest.raises((MaterialisationStageError, ValidationError)) as ei:
        build()
    err = ei.value
    if isinstance(err, ValidationError):
        err = err.errors()[0].get("ctx", {}).get("error")
    assert isinstance(err, MaterialisationStageError), repr(err)
    return str(err)


def _dim(sid: str = "d", key: FieldKey = _REGION) -> ValueSlot:
    return ValueSlot(type=DataType.INTEGER, id=sid, key=key, declared_name=key.leaf, public_name=key.leaf,
                     public_aliases=[key.leaf], is_dimension=True, phase=Phase.ROW,
                     stage=_BASE, needs_field=True)


def _metric(sid: str = "m") -> ValueSlot:
    return ValueSlot(type=DataType.INTEGER, id=sid, key=_SUM, declared_name="s", public_name="s", public_aliases=["s"],
                     phase=Phase.AGGREGATE, stage=_BASE, needs_field=True)


def _hidden(sid: str, key, *, needs_field: bool = True) -> ValueSlot:
    return ValueSlot(type=DataType.INTEGER, id=sid, key=key, declared_name=f"__{sid}", hidden=True, phase=Phase.ROW,
                     stage=_BASE, needs_field=needs_field)


def _with_hidden_row(pq: PlannedQuery, slot: ValueSlot) -> list:
    """``pq``'s slots with ``slot`` appended to its ROW-phase slots."""
    return [*slots_in_phase(pq.slots, phase=Phase.ROW), slot,
            *slots_in_phase(pq.slots, phase=Phase.AGGREGATE), *slots_in_phase(pq.slots, phase=Phase.POST)]


def _producer() -> PlannedQuery:
    return PlannedQuery(source_relation="orders", slots=[_dim("p_d"), _metric("p_m")],
                        projection=["p_d", "p_m"], grain=["p_d"],
                        render_source_dataset=SlayerDataset(name="orders", source="orders", data_source="test"))


def _row_attach(host_key: FieldKey = _REGION) -> RegroupAttachPlan:
    return RegroupAttachPlan(
        producer_plan=_producer(), alias_hint="p", attach_phase="row",
        join_pairs=[(host_key, "p_d")],
        substitutions=[RegroupSubstitution(placeholder=_PLACEHOLDER, producer_slot_id="p_m",
                                           original_key=_SUM, empty_value=None)],
    )


def _grouped(*extra_rows: ValueSlot, grain: Optional[list] = None,
             attaches: tuple = ()) -> PlannedQuery:
    return PlannedQuery(
        source_relation="orders", slots=[_dim(), *extra_rows, _metric()],
        regroup_attach_plans=list(attaches), projection=["d", "m"],
        grain=["d"] if grain is None else grain,
    )


class TestGrainDeterminationInvariant:
    def test_undetermined_hidden_base_column_is_rejected(self) -> None:
        assert "'h'" in _stage_error(lambda: _grouped(_hidden("h", _CITY)))

    def test_undetermined_composite_is_rejected(self) -> None:
        composite = ArithmeticKey(op="+", operands=(_CITY, LiteralKey(value=Decimal(1))))
        _stage_error(lambda: _grouped(_hidden("h", composite)))

    def test_zero_dimension_grouped_plan_rejects_hidden_base_column(self) -> None:
        _stage_error(lambda: PlannedQuery(
            source_relation="orders", slots=[_hidden("h", _CITY), _metric()],
            projection=["m"], grain=[],
        ))

    def test_raw_rows_plan_is_exempt(self) -> None:
        PlannedQuery(source_relation="orders", slots=[_dim(), _hidden("h", _CITY)],
                     projection=["d"], grain=None)

    def test_hidden_value_without_a_column_is_accepted(self) -> None:
        _grouped(_hidden("h", _CITY, needs_field=False))

    def test_literal_is_accepted(self) -> None:
        _grouped(_hidden("h", LiteralKey(value=Decimal(1))))

    def test_composite_of_grain_members_is_accepted(self) -> None:
        _grouped(_hidden("h", ArithmeticKey(op="||", operands=(_REGION, LiteralKey(value="x")))))

    def test_row_attach_placeholder_on_grain_key_is_accepted(self) -> None:
        _grouped(_hidden("ph", _PLACEHOLDER), attaches=(_row_attach(),))

    def test_composite_of_placeholder_and_literal_is_accepted(self) -> None:
        composite = ArithmeticKey(op="+", operands=(_PLACEHOLDER, LiteralKey(value=Decimal(1))))
        _grouped(_hidden("ph", composite), attaches=(_row_attach(),))

    def test_row_attach_placeholder_on_non_grain_key_is_rejected(self) -> None:
        _stage_error(lambda: _grouped(_hidden("ph", _PLACEHOLDER),
                                      attaches=(_row_attach(host_key=_CITY),)))

    def test_violation_in_a_producer_plan_is_rejected(self) -> None:
        producer = PlannedQuery.model_construct(
            source_relation="orders", slots=[_dim("p_d"), _hidden("p_h", _CITY), _metric("p_m")],
            projection=["p_d", "p_m"], grain=["p_d"],
            render_source_dataset=SlayerDataset(name="orders", source="orders", data_source="test"),
        )
        attach = RegroupAttachPlan.model_construct(producer_plan=producer, alias_hint="p",
                                                   attach_phase="combined")
        assert "'p_h'" in _stage_error(lambda: _grouped(attaches=(attach,)))


class TestRenderTimeInvariant:
    def test_model_copy_bypass_is_refused_at_render(self) -> None:
        pq = _plan(dimensions=["orders.region"], metrics=[REVENUE])
        bad = pq.model_copy(update={"slots": _with_hidden_row(pq, _hidden("h", _CITY))})
        bundle = _bundle()
        with pytest.raises(MaterialisationStageError):
            generate_from_planned(planned_query=bad, bundle=bundle, dialect="duckdb")

    def test_model_copy_bypass_in_a_producer_is_refused_at_render(self) -> None:
        pq = _plan(dimensions=[_band("orders.customer_id", 50)], metrics=[REVENUE])
        [attach] = pq.regroup_attach_plans
        producer = attach.producer_plan
        bad_producer = producer.model_copy(
            update={"slots": _with_hidden_row(producer, _hidden("h", _CITY))})
        bad = pq.model_copy(update={
            "regroup_attach_plans": [attach.model_copy(update={"producer_plan": bad_producer})],
        })
        bundle = _bundle()
        with pytest.raises(MaterialisationStageError):
            generate_from_planned(planned_query=bad, bundle=bundle, dialect="duckdb")
