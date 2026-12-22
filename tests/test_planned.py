"""Stage 7a.1 — typed plan shapes.

`PlannedQuery` is the final output of the planning pipeline that the
SQL generator (stage 7b) consumes. The shapes here are the typed
containers; the planning logic that fills them lives in
`planning.py` and `stage_planner.py`
(other 7a substages).

This file pins the field surface so downstream substages have a
stable target.
"""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from pydantic import ValidationError

from slayer.core.keys import (
    AggregateKey,
    ArithmeticKey,
    AttachedKey,
    FieldKey,
    Phase,
    StarKey,
)
from slayer.core.scope import StageField, StageSchema
from slayer.ir.bound import BoundExpr
from slayer.ir.planned import (
    MaskEntry,
    MaskTyping,
    OrderEntry,
    PlannedQuery,
    Stage,
    StageKind,
    TransformLayer,
    ValueSlot,
    slots_in_phase,
)

_BASE = Stage(kind=StageKind.BASE)


# ---------------------------------------------------------------------------
# ValueSlot
# ---------------------------------------------------------------------------


class TestValueSlot:
    def test_minimal(self):
        key = FieldKey(path=(), leaf="status")
        s = ValueSlot(type=DataType.INTEGER, id="s1", key=key, declared_name="status", phase=Phase.ROW)
        assert s.id == "s1"
        assert s.key == key
        assert s.declared_name == "status"
        assert s.public_name is None
        assert s.public_aliases == []
        assert s.hidden is False
        assert s.type is DataType.INTEGER

    def test_with_metadata(self):
        key = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        s = ValueSlot(
            id="a1",
            key=key,
            declared_name="revenue_sum",
            public_name="revenue_sum",
            public_aliases=["revenue_sum"],
            phase=Phase.AGGREGATE,
            type=DataType.FLOAT,
        )
        assert s.public_name == "revenue_sum"
        assert s.public_aliases == ["revenue_sum"]
        assert s.type is DataType.FLOAT

    def test_hidden_no_public_alias(self):
        # Order-only / filter-only refs intern as hidden slots with no
        # public alias (P11).
        key = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        s = ValueSlot(type=DataType.INTEGER,
            id="h1",
            key=key,
            declared_name="_h_revenue_sum",
            phase=Phase.AGGREGATE,
            hidden=True,
        )
        assert s.hidden is True
        assert s.public_name is None
        assert s.public_aliases == []

    def test_multi_alias(self):
        # P4: two metrics with the same structural key but different
        # declared `name`s share one slot internally; both aliases appear
        # in the public projection.
        key = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        s = ValueSlot(type=DataType.INTEGER,
            id="m1",
            key=key,
            declared_name="revenue_sum",
            public_name="rev",
            public_aliases=["rev", "revenue_sum"],
            phase=Phase.AGGREGATE,
        )
        assert s.public_aliases == ["rev", "revenue_sum"]

    def test_hidden_with_public_name_rejected(self):
        key = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        with pytest.raises(ValueError, match="hidden but carries"):
            ValueSlot(type=DataType.INTEGER,
                id="h",
                key=key,
                declared_name="_h",
                phase=Phase.AGGREGATE,
                hidden=True,
                public_name="rev",
            )

    def test_hidden_with_public_aliases_rejected(self):
        key = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        with pytest.raises(ValueError, match="hidden but carries"):
            ValueSlot(type=DataType.INTEGER,
                id="h",
                key=key,
                declared_name="_h",
                phase=Phase.AGGREGATE,
                hidden=True,
                public_aliases=["rev"],
            )

    def test_with_expression_payload(self):
        # ValueSlot carries a BoundExpr so the SQL generator can
        # render without a side map. After 7b.6 the planned-side
        # BoundExpr is a re-export of the binder's class; the
        # ``sql_text`` cache field is gone (rendering walks the
        # ``value_key`` against the slot registry instead of a
        # cached string).
        key = FieldKey(path=(), leaf="status")
        expr = BoundExpr(value_key=key)
        s = ValueSlot(type=DataType.INTEGER,
            id="s1",
            key=key,
            declared_name="status",
            phase=Phase.ROW,
            expression=expr,
        )
        assert s.expression is expr
        assert s.expression.value_key == key


# ---------------------------------------------------------------------------
# TransformLayer
# ---------------------------------------------------------------------------


class TestTransformLayer:
    def test_basic(self):
        layer = TransformLayer(op="cumsum", slot_ids=["t1", "t2"])
        assert layer.op == "cumsum"
        assert layer.slot_ids == ["t1", "t2"]

    def test_time_shift_layer(self):
        # time_shift transforms are emitted as self-join CTEs; the
        # layer struct only carries the slot ids — generator picks the
        # render strategy per op.
        layer = TransformLayer(op="time_shift", slot_ids=["t1"])
        assert layer.op == "time_shift"


# ---------------------------------------------------------------------------
# MaskEntry
# ---------------------------------------------------------------------------


class TestMaskEntry:
    def test_field_mask(self):
        m = MaskEntry(slot_id="s1", typing=MaskTyping.FIELD, stratum=0)
        assert m.typing is MaskTyping.FIELD
        assert m.stratum == 0

    def test_measure_mask(self):
        m = MaskEntry(slot_id="s2", typing=MaskTyping.METRIC, stratum=1)
        assert m.typing is MaskTyping.METRIC


# ---------------------------------------------------------------------------
# OrderEntry
# ---------------------------------------------------------------------------


class TestOrderEntry:
    # ``phase`` is required with no default; the
    # producing scope is classified at emission-side lowering, not on the plan.

    def test_asc(self):
        o = OrderEntry(slot_id="s1", direction="asc", phase=Phase.ROW)
        assert o.direction == "asc"

    def test_desc(self):
        o = OrderEntry(slot_id="s1", direction="desc", phase=Phase.ROW)
        assert o.direction == "desc"

    def test_phase_is_required(self):
        with pytest.raises(ValueError):
            OrderEntry(slot_id="s1", direction="asc")  # type: ignore[call-arg]

    def test_scope_is_not_a_plan_field(self):
        assert "scope" not in OrderEntry.model_fields

    def test_nulls_defaults_to_the_dialect_default(self):
        o = OrderEntry(slot_id="s1", direction="asc", phase=Phase.ROW)
        assert o.nulls == "default"

    def test_invalid_direction_rejected(self):
        with pytest.raises(ValueError):
            OrderEntry(
                slot_id="s1", direction="random",  # type: ignore[arg-type]
                phase=Phase.ROW,
            )

    def test_uppercase_direction_rejected(self):
        # OrderEntry is planner-produced — strict lowercase is intentional.
        # If user input ever feeds it directly, the caller must lowercase.
        with pytest.raises(ValueError):
            OrderEntry(
                slot_id="s1", direction="ASC",  # type: ignore[arg-type]
                phase=Phase.ROW,
            )
        with pytest.raises(ValueError):
            OrderEntry(
                slot_id="s1", direction="DESC",  # type: ignore[arg-type]
                phase=Phase.ROW,
            )


# ---------------------------------------------------------------------------
# PlannedQuery
# ---------------------------------------------------------------------------


class TestPlannedQuery:
    def test_minimal_zero_dimension_count(self):
        # The simplest possible PlannedQuery: just *:count on a dataset.
        agg_key = AggregateKey(source=StarKey(), agg="count")
        slot = ValueSlot(type=DataType.INTEGER,
            id="a1",
            key=agg_key,
            declared_name="_count",
            public_name="_count",
            public_aliases=["_count"],
            phase=Phase.AGGREGATE,
            stage=_BASE,
        )
        pq = PlannedQuery(
            source_relation="orders",
            slots=[slot],
            projection=["a1"],
        )
        assert pq.source_relation == "orders"
        assert pq.slots == [slot]
        assert pq.projection == ["a1"]
        assert pq.transform_layers == []
        assert pq.masks == []
        assert pq.order == []
        assert pq.limit is None
        assert pq.offset is None
        assert pq.stage_schema is None

    def test_with_dimension_and_filter(self):
        dim_key = FieldKey(path=(), leaf="status")
        dim_slot = ValueSlot(type=DataType.INTEGER,
            id="d1",
            key=dim_key,
            declared_name="status",
            public_name="status",
            public_aliases=["status"],
            phase=Phase.ROW,
            stage=_BASE,
        )
        agg_key = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        agg_slot = ValueSlot(type=DataType.INTEGER,
            id="a1",
            key=agg_key,
            declared_name="revenue_sum",
            public_name="revenue_sum",
            public_aliases=["revenue_sum"],
            phase=Phase.AGGREGATE,
            stage=_BASE,
        )
        mask_key = ArithmeticKey(op="!=", operands=(dim_key, dim_key))
        mask_slot = ValueSlot(type=DataType.INTEGER,
            id="m1",
            key=mask_key,
            declared_name="__slayer_mask_0",
            hidden=True,
            phase=Phase.ROW,
            stage=_BASE,
        )
        mask = MaskEntry(slot_id="m1", typing=MaskTyping.FIELD, stratum=0)
        pq = PlannedQuery(
            source_relation="orders",
            slots=[dim_slot, mask_slot, agg_slot],
            masks=[mask],
            projection=["d1", "a1"],
        )
        assert pq.slots == [dim_slot, mask_slot, agg_slot]
        assert pq.masks == [mask]

    def test_with_combined_expression(self):
        # An ArithmeticKey-keyed slot at aggregate phase (max of operands).
        a = AggregateKey(source=FieldKey(path=(), leaf="rev"), agg="sum")
        b = AggregateKey(source=StarKey(), agg="count")
        arith = ArithmeticKey(op="/", operands=(a, b))
        slot = ValueSlot(type=DataType.INTEGER,
            id="e1",
            key=arith,
            declared_name="aov",
            phase=Phase.AGGREGATE,
            stage=_BASE,
        )
        pq = PlannedQuery(
            source_relation="orders",
            slots=[slot],
        )
        assert pq.slots == [slot]

    def test_with_stage_schema(self):
        # The planner emits a StageSchema so downstream stages can bind
        # against it (P6).
        ss = StageSchema(
            relation_name="stage_a",
            fields=[StageField(name="rev", sql_alias="rev", datatype=DataType.FLOAT)],
        )
        pq = PlannedQuery(source_relation="orders", stage_schema=ss)
        assert pq.stage_schema is ss

    def test_limit_offset(self):
        pq = PlannedQuery(source_relation="orders", limit=10, offset=20)
        assert pq.limit == 10
        assert pq.offset == 20


_PHASE_LISTS = ("row_slots", "aggregate_slots", "combined_expression_slots")


def _slot(sid: str, *, phase: Phase, key=None) -> ValueSlot:
    return ValueSlot(
        type=DataType.INTEGER, id=sid, key=key if key is not None else FieldKey(path=(), leaf=sid),
        declared_name=sid, hidden=True, phase=phase, stage=_BASE,
    )


class TestOneSlotList:
    def test_slots_is_the_one_slot_field(self):
        assert "slots" in PlannedQuery.model_fields
        assert not set(_PHASE_LISTS) & set(PlannedQuery.model_fields)

    @pytest.mark.parametrize("name", _PHASE_LISTS)
    def test_an_old_phase_list_argument_is_refused(self, name):
        with pytest.raises(ValidationError):
            PlannedQuery(source_relation="orders", **{name: []})  # pyright: ignore[reportArgumentType] — deliberately invalid field


class TestSlotsInPhase:
    _INTERLEAVED = [
        _slot("r1", phase=Phase.ROW), _slot("a1", phase=Phase.AGGREGATE), _slot("p1", phase=Phase.POST),
        _slot("r2", phase=Phase.ROW), _slot("p2", phase=Phase.POST), _slot("a2", phase=Phase.AGGREGATE),
    ]

    @pytest.mark.parametrize("phase,ids", [
        (Phase.ROW, ["r1", "r2"]),
        (Phase.AGGREGATE, ["a1", "a2"]),
        (Phase.POST, ["p1", "p2"]),
    ])
    def test_selects_one_phase_in_stored_order(self, phase, ids):
        assert [s.id for s in slots_in_phase(self._INTERLEAVED, phase=phase)] == ids

    def test_selects_by_the_slot_phase_not_the_key_phase(self):
        attached = ArithmeticKey(op="+", operands=(AttachedKey(attach="x"), AttachedKey(attach="y")))
        assert attached.phase is Phase.ROW
        slot = _slot("c", phase=Phase.AGGREGATE, key=attached)
        assert slots_in_phase([slot], phase=Phase.AGGREGATE) == [slot]
        assert slots_in_phase([slot], phase=Phase.ROW) == []


# ---------------------------------------------------------------------------
# Smoke: types compose
# ---------------------------------------------------------------------------


class TestCompose:
    def test_transform_layer_in_planned(self):
        layer = TransformLayer(op="cumsum", slot_ids=["t1"])
        pq = PlannedQuery(source_relation="orders", transform_layers=[layer])
        assert pq.transform_layers == [layer]

    def test_order_in_planned(self):
        oe = OrderEntry(slot_id="s1", direction="desc", phase=Phase.AGGREGATE)
        pq = PlannedQuery(source_relation="orders", order=[oe])
        assert pq.order == [oe]
