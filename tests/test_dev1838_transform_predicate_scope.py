"""A transform-wrapped cross-dataset aggregate predicate lowers POST,
never to the combined outer WHERE (mask lowering)."""

from __future__ import annotations

from decimal import Decimal

from slayer.core.enums import DataType
from slayer.core.keys import (
    AggregateKey,
    ArithmeticKey,
    AttachedKey,
    FieldKey,
    LiteralKey,
    Phase,
    TransformKey,
)
from slayer.core.models import SlayerDataset
from slayer.ir.planned import (
    MaskEntry,
    MaskTyping,
    PlannedQuery,
    RegroupAttachPlan,
    RegroupSubstitution,
    Stage,
    StageKind,
    ValueSlot,
)

from slayer.sql.generator import _lower_positions

_PRODUCER = Stage(kind=StageKind.PRODUCER)

_SPEND = AggregateKey(source=FieldKey(path=("customers",), leaf="spend"), agg="sum")
_GT0 = LiteralKey(value=Decimal(0))
_PLACEHOLDER = AttachedKey(attach="a0", on=())


def _plan_with_mask(
    mask_key, *, phase: Phase, mask_stage: Stage, extra_row_slots=(),
    extra_combined_slots=(),
) -> PlannedQuery:
    slot = ValueSlot(type=DataType.INTEGER,
        id="s1", key=mask_key, declared_name="__slayer_mask_0",
        hidden=True, phase=phase, stage=mask_stage,
    )
    producer = PlannedQuery(source_relation="customers", render_source_dataset=SlayerDataset(
        name="customers", sql_table="customers", data_source="test"))
    attach = RegroupAttachPlan(
        producer_plan=producer, alias_hint="spend_sum", attach_phase="combined",
        substitutions=[RegroupSubstitution(
            placeholder=_PLACEHOLDER, producer_slot_id="p1", original_key=_SPEND,
            empty_value=None,
        )],
    )
    return PlannedQuery(
        source_relation="orders",
        row_slots=list(extra_row_slots),
        combined_expression_slots=[*extra_combined_slots, slot],
        regroup_attach_plans=[attach],
        masks=[MaskEntry(slot_id="s1", typing=MaskTyping.METRIC, stratum=1)],
    )


def test_transform_wrapped_cross_model_predicate_is_not_combined() -> None:
    cumsum = TransformKey(op="cumsum", input=_SPEND)
    cj = ArithmeticKey(op=">", operands=(cumsum, _GT0))
    cumsum_slot = ValueSlot(type=DataType.INTEGER,
        id="t1", key=cumsum, declared_name="_cumsum_inner", hidden=True,
        phase=Phase.POST, stage=Stage(kind=StageKind.DERIVED, level=1),
        needs_field=True,
    )
    # DERIVED-staged: the transform owns the predicate, so it lowers to the post
    # wrapper instead of the combined outer WHERE (regressed before the fix).
    lowered = _lower_positions(_plan_with_mask(
        cj, phase=Phase.POST, mask_stage=Stage(kind=StageKind.DERIVED, level=2),
        extra_combined_slots=[cumsum_slot],
    ))
    (entry,) = [e for e in lowered.filters if e.id == "s1"]
    assert entry.phase == Phase.POST
    assert lowered.outer_where_ids == []


def test_bare_cross_model_predicate_still_routes_combined() -> None:
    cj = ArithmeticKey(op=">", operands=(_PLACEHOLDER, _GT0))
    ph_slot = ValueSlot(type=DataType.INTEGER,
        id="s2", key=_PLACEHOLDER, declared_name="__regroup__0__spend_sum",
        hidden=True, phase=Phase.ROW, stage=_PRODUCER,
    )
    lowered = _lower_positions(_plan_with_mask(
        cj, phase=Phase.AGGREGATE, mask_stage=Stage(kind=StageKind.COMBINED),
        extra_row_slots=[ph_slot],
    ))
    (entry,) = [e for e in lowered.filters if e.id == "s1"]
    assert entry.phase == Phase.AGGREGATE
    assert lowered.outer_where_ids == ["s1"]
