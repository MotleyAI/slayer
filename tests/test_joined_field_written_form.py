"""Spec: queries/type-errors › An error names fields as the query wrote them — a joined relation's field key carries
its written ``(alias, field)`` as data outside its identity."""

from __future__ import annotations

import pickle
from decimal import Decimal

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.keys import (
    ArithmeticKey,
    CastKey,
    FieldKey,
    ListSetKey,
    LiteralKey,
    TimeTruncKey,
    prepend_value_key,
    reroot_value_key,
    substitute_value_keys,
)
from slayer.core.refs import dotted_key_display, key_display, legacy_key_repr

COLUMN = "e__job"
PLAIN = FieldKey(leaf=COLUMN)
WRITTEN = FieldKey(leaf=COLUMN, written=("e", "job"))
IDENTITY = FieldKey(leaf="e___id", written=("e", "_id"))
HIRED = FieldKey(leaf="e__hiredate", written=("e", "hiredate"))
ONE = LiteralKey(value=Decimal(1))
TWO = LiteralKey(value=Decimal(2))


def _form(key: object) -> tuple[str, str] | None:
    return getattr(key, "written")


# --------------------------------------------------------------------------- #
# Outside the key's identity
# --------------------------------------------------------------------------- #
def test_the_written_form_is_carried() -> None:
    assert _form(WRITTEN) == ("e", "job")
    assert _form(PLAIN) is None


def test_keys_differing_only_in_the_written_form_are_equal_and_hash_alike() -> None:
    assert _form(WRITTEN) != _form(PLAIN)
    assert PLAIN == WRITTEN
    assert hash(PLAIN) == hash(WRITTEN)
    assert ArithmeticKey(op="+", operands=(PLAIN, ONE)) == \
        ArithmeticKey(op="+", operands=(WRITTEN, ONE))


def test_keys_differing_only_in_the_written_form_intern_to_one() -> None:
    assert _form(WRITTEN) != _form(PLAIN)
    interned = {PLAIN: "slot"}
    assert interned[WRITTEN] == "slot"
    assert len({PLAIN, WRITTEN}) == 1


def test_the_written_form_survives_pickling() -> None:
    assert _form(pickle.loads(pickle.dumps(WRITTEN))) == ("e", "job")


def test_the_pinned_legacy_spelling_ignores_the_written_form() -> None:
    assert _form(WRITTEN) != _form(PLAIN)
    assert legacy_key_repr(WRITTEN) == legacy_key_repr(PLAIN)
    assert "written" not in legacy_key_repr(WRITTEN)
    assert legacy_key_repr(TimeTruncKey(source=WRITTEN, granularity=TimeGranularity.YEAR)) == \
        legacy_key_repr(TimeTruncKey(source=PLAIN, granularity=TimeGranularity.YEAR))


# --------------------------------------------------------------------------- #
# Display
# --------------------------------------------------------------------------- #
def test_a_key_with_its_written_form_displays_as_written() -> None:
    assert key_display(WRITTEN) == "e.job"
    assert key_display(IDENTITY) == "e._id"
    assert dotted_key_display(WRITTEN) == "e.job"
    assert key_display(PLAIN) == COLUMN


def test_the_written_form_displays_inside_an_expression() -> None:
    bucket = TimeTruncKey(source=HIRED, granularity=TimeGranularity.YEAR)
    assert key_display(bucket) == "date_trunc('year', e.hiredate)"
    assert dotted_key_display(bucket) == "e.hiredate"
    cast = CastKey(source=WRITTEN, type_text="TEXT", data_type=DataType.STRING)
    assert key_display(cast) == "CAST(e.job AS TEXT)"
    assert key_display(ListSetKey(source=WRITTEN)) == "e.job"
    assert key_display(ArithmeticKey(op="+", operands=(WRITTEN, ONE))) == "e.job + 1"


# --------------------------------------------------------------------------- #
# Kept through every rebuild
# --------------------------------------------------------------------------- #
def test_a_copy_keeps_the_written_form() -> None:
    assert _form(WRITTEN.model_copy()) == ("e", "job")
    assert _form(WRITTEN.model_copy(update={"path": ("x",)})) == ("e", "job")


def test_map_children_keeps_the_written_form() -> None:
    parent = ArithmeticKey(op="+", operands=(WRITTEN, ONE))
    rebuilt = parent.map_children(lambda c: c.model_copy() if isinstance(c, LiteralKey) else c)
    assert _form(rebuilt.operands[0]) == ("e", "job")


def test_substitution_keeps_the_written_form() -> None:
    parent = ArithmeticKey(op="+", operands=(WRITTEN, ONE))
    out = substitute_value_keys(parent, {ONE: TWO})
    assert isinstance(out, ArithmeticKey)
    assert _form(out.operands[0]) == ("e", "job")
    assert key_display(out) == "e.job + 2"


def test_reroot_keeps_the_written_form() -> None:
    bucket = TimeTruncKey(source=HIRED, granularity=TimeGranularity.YEAR)
    prepended = prepend_value_key(bucket, host_path=("h",))
    assert _form(prepended.source) == ("e", "hiredate")
    back = reroot_value_key(prepended, target_path=("h",))
    assert _form(back.source) == ("e", "hiredate")
    assert key_display(back) == "date_trunc('year', e.hiredate)"
