"""``sole_aggregate_slot``: a kernel producer's one aggregate-phase slot."""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.keys import AggregateKey, FieldKey, Phase, StarKey
from slayer.ir.planned import PlannedQuery, Stage, StageKind, ValueSlot
from slayer.sql.staged_plan import sole_aggregate_slot

_BASE = Stage(kind=StageKind.BASE)


def _slot(sid: str, *, phase: Phase, key) -> ValueSlot:
    return ValueSlot(type=DataType.INTEGER, id=sid, key=key, declared_name=sid, hidden=True, phase=phase, stage=_BASE)


_DIM = _slot("d", phase=Phase.ROW, key=FieldKey(path=(), leaf="status"))
_COUNT = _slot("a", phase=Phase.AGGREGATE, key=AggregateKey(source=StarKey(), agg="count"))
_SUM = _slot("b", phase=Phase.AGGREGATE, key=AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum"))


def _plan(*slots: ValueSlot) -> PlannedQuery:
    return PlannedQuery(source_relation="orders", slots=list(slots))


def test_returns_the_one_aggregate_phase_slot():
    assert sole_aggregate_slot(_plan(_DIM, _COUNT)) is _COUNT


@pytest.mark.parametrize("slots", [(_DIM,), (_DIM, _COUNT, _SUM)], ids=["none", "two"])
def test_refuses_a_plan_without_exactly_one(slots):
    plan = _plan(*slots)
    with pytest.raises(RuntimeError, match="aggregate-phase slot"):
        sole_aggregate_slot(plan)
