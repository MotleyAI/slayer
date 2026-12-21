"""Time-transform traversal reaches an InKey nested in scalar-call args."""

from __future__ import annotations

from decimal import Decimal

import pytest

from slayer.core.enums import TimeGranularity
from slayer.core.keys import (
    FieldKey,
    InKey,
    LiteralKey,
    ScalarCallKey,
    Grain,
    TimeTruncKey,
    TransformKey,
)
from slayer.engine.relative_grains import attach_time_axes
from slayer.engine.elaborate_env import check_time_transforms_resolved

_TD = TimeTruncKey(source=FieldKey(leaf="ordered_at"), granularity=TimeGranularity.MONTH)


def _in_scalar_call() -> ScalarCallKey:
    axisless = TransformKey(op="cumsum", input=FieldKey(leaf="amount"))
    membership = InKey(field=axisless, values=(LiteralKey(value=Decimal("1")),))
    return ScalarCallKey(
        name="iif",
        args=(
            membership,
            LiteralKey(value=Decimal("1")),
            LiteralKey(value=Decimal("0")),
        ),
    )


class TestInKeyTimeTraversal:
    def test_attach_reaches_the_in_lhs(self) -> None:
        out = attach_time_axes(_in_scalar_call(), context=Grain.EMPTY, query_grain=Grain.EMPTY, active=_TD)
        assert isinstance(out, ScalarCallKey)
        membership = out.args[0]
        assert isinstance(membership, InKey)
        assert isinstance(membership.field, TransformKey)
        assert membership.field.time_key == _TD

    def test_checker_detects_the_unresolved_op(self) -> None:
        roots = [_in_scalar_call()]
        with pytest.raises(ValueError, match="cumsum"):
            check_time_transforms_resolved(roots=roots)

    def test_checker_passes_once_attached(self) -> None:
        attached = attach_time_axes(_in_scalar_call(), context=Grain.EMPTY, query_grain=Grain.EMPTY, active=_TD)
        check_time_transforms_resolved(roots=[attached])
