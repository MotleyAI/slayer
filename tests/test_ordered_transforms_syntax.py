"""``order_by=`` / ``partition_by=`` on the ordered transforms: Mode B reader and writer, and key identity.

Spec: queries/transforms › Ordered transforms take an explicit order and series.
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.keys import FieldKey, TransformKey, ValueKey
from slayer.core.refs import legacy_key_repr
from slayer.core.scope import DatasetScope
from slayer.core.syntax import NamedArg, OrderItem, Ref, TransformCall, canonical_metric_text, parse_expr
from slayer.engine.binding import bind_expr
from slayer.ir.source_bundle import ResolvedSourceBundle
from tests._ordered_transforms_fixtures import sales_dataset

ORDERED = ("cumsum", "lag", "lead", "time_shift", "change", "change_pct", "consecutive_periods")
SIZE, STORE = FieldKey(path=(), leaf="size"), FieldKey(path=(), leaf="store")


def _call(op: str, *named: str) -> str:
    operand = "sum(amount) > 8" if op == "consecutive_periods" else "sum(amount)"
    extra = ["-1"] if op == "time_shift" else []
    return f"{op}({', '.join([operand, *extra, *named])})"


def _keyword(parsed: Any, name: str) -> Any:
    assert isinstance(parsed, TransformCall), parsed
    named = {a.name.lower(): a.value for a in parsed.args if isinstance(a, NamedArg)}
    named.update({k.lower(): v for k, v in parsed.kwargs})
    return named[name]


def _order_items(text: str) -> tuple[OrderItem, ...]:
    value = _keyword(parse_expr(text), "order_by")
    items = value if isinstance(value, tuple) else (value,)
    assert all(isinstance(i, OrderItem) for i in items), items
    return items


def _bind(text: str) -> ValueKey:
    dataset = sales_dataset()
    return bind_expr(
        parsed=parse_expr(text), scope=DatasetScope(population=dataset),
        bundle=ResolvedSourceBundle(dialect="postgres", population=dataset, referenced_datasets=[])).value_key


def _key(text: str) -> TransformKey:
    key = _bind(text)
    assert isinstance(key, TransformKey), key
    return key


class TestReader:
    @pytest.mark.parametrize("op", ORDERED)
    def test_every_ordered_transform_reads_one_item(self, op: str) -> None:
        (item,) = _order_items(_call(op, "order_by=size"))
        assert (item.value, item.descending, item.nulls) == (Ref(name="size"), False, "last")

    @pytest.mark.parametrize(("written", "descending", "nulls"), [
        ("size", False, "last"),
        ("size ASC", False, "last"),
        ("size DESC", True, "first"),
        ("size NULLS FIRST", False, "first"),
        ("size ASC NULLS FIRST", False, "first"),
        ("size DESC NULLS LAST", True, "last"),
        ("size desc nulls first", True, "first"),
    ])
    def test_direction_and_null_placement(self, written: str, descending: bool, nulls: str) -> None:
        (item,) = _order_items(f"cumsum(sum(amount), order_by={written})")
        assert (item.descending, item.nulls) == (descending, nulls)

    def test_a_list_keeps_its_item_order(self) -> None:
        first, second = _order_items("cumsum(sum(amount), order_by=[sum(amount) DESC, size NULLS FIRST])")
        assert (first.descending, first.nulls) == (True, "first")
        assert (second.value, second.descending, second.nulls) == (Ref(name="size"), False, "first")

    def test_a_one_item_list_reads_as_the_bare_item(self) -> None:
        assert _order_items("lag(sum(amount), order_by=[size DESC])") == _order_items(
            "lag(sum(amount), order_by=size DESC)")

    @pytest.mark.parametrize(("written", "keys"), [("[]", ()), ("store", ("store",)), ("[store, size]", ("store", "size"))])
    def test_partition_by_reads_a_key_or_a_list(self, written: str, keys: tuple[str, ...]) -> None:
        value = _keyword(parse_expr(f"cumsum(sum(amount), order_by=size, partition_by={written})"), "partition_by")
        got = value if isinstance(value, tuple) else (value,)
        assert got == tuple(Ref(name=k) for k in keys)


class TestRefusals:
    @pytest.mark.parametrize("text", [
        "rank(sum(amount), direction='desc', order_by=size)",
        "dense_rank(sum(amount), order_by=size DESC, direction='desc')",
        "ntile(sum(amount), n=4, order_by=size)",
        "sum(amount, order_by=size)",
    ])
    def test_the_rank_family_and_aggregations_refuse_order_by(self, text: str) -> None:
        with pytest.raises(ValueError, match="order_by"):
            _bind(text)


class TestWriter:
    @pytest.mark.parametrize("text", [
        "cumsum(sum(amount), order_by=size DESC NULLS LAST)",
        "cumsum(sum(amount), order_by=size NULLS FIRST)",
        "cumsum(sum(amount), order_by=[sum(amount) DESC NULLS FIRST, size NULLS LAST], partition_by=[])",
        "lag(sum(amount), 2, order_by=size NULLS LAST, partition_by=store)",
        "time_shift(sum(amount), -1, order_by=size NULLS LAST, partition_by=[store, size])",
        "consecutive_periods(sum(amount) > 8, order_by=size DESC NULLS FIRST)",
    ])
    def test_canonical_text_is_a_fixed_point(self, text: str) -> None:
        assert canonical_metric_text(parse_expr(text)) == text

    @pytest.mark.parametrize(("text", "kept"), [
        ("cumsum(sum(amount), order_by=size DESC)", "order_by=size DESC NULLS FIRST"),
        ("cumsum(sum(amount), order_by=size ASC)", "order_by=size NULLS LAST"),
        ("cumsum(sum(amount), order_by=size)", "order_by=size NULLS LAST"),
        ("cumsum(sum(amount), order_by=[size desc nulls last])", "order_by=size DESC NULLS LAST"),
    ])
    def test_canonical_text_states_direction_and_null_placement(self, text: str, kept: str) -> None:
        written = canonical_metric_text(parse_expr(text))
        assert kept in written
        assert _order_items(written) == _order_items(text)

    def test_omitted_and_empty_partitions_write_apart(self) -> None:
        assert "partition_by" not in canonical_metric_text(parse_expr("lag(sum(amount), order_by=size)"))
        assert "partition_by=[]" in canonical_metric_text(parse_expr("lag(sum(amount), order_by=size, partition_by=[])"))


class TestKeyIdentity:
    @pytest.mark.parametrize("op", ORDERED)
    def test_omitted_and_empty_partitions_are_distinct_keys(self, op: str) -> None:
        omitted, empty = _key(_call(op, "order_by=size")), _key(_call(op, "order_by=size", "partition_by=[]"))
        assert omitted != empty
        assert len({omitted, empty}) == 2

    @pytest.mark.parametrize("other", ["size DESC", "size NULLS FIRST", "size DESC NULLS LAST", "store", "[size, store]"])
    def test_items_differing_in_direction_or_null_placement_are_distinct(self, other: str) -> None:
        assert _key("lag(sum(amount), order_by=size)") != _key(f"lag(sum(amount), order_by={other})")

    def test_item_order_is_part_of_the_key(self) -> None:
        assert _key("lag(sum(amount), order_by=[size, store])") != _key("lag(sum(amount), order_by=[store, size])")

    @pytest.mark.parametrize(("one", "other"), [
        ("order_by=size", "order_by=size ASC NULLS LAST"),
        ("order_by=size DESC", "order_by=size DESC NULLS FIRST"),
        ("order_by=size", "order_by=[size]"),
        ("order_by=size, partition_by=store", "order_by=size, partition_by=[store]"),
        ("order_by=size, partition_by=[store, size]", "partition_by=[size, store], order_by=size"),
    ])
    def test_equal_spellings_are_one_key(self, one: str, other: str) -> None:
        assert _key(f"lag(sum(amount), {one})") == _key(f"lag(sum(amount), {other})")
        assert hash(_key(f"lag(sum(amount), {one})")) == hash(_key(f"lag(sum(amount), {other})"))

    @pytest.mark.parametrize(("text", "legacy"), [
        ("cumsum(sum(amount))", "args=(), kwargs=(), partition_keys=frozenset(), time_key=None)"),
        ("lag(sum(amount), 2)", "args=(), kwargs=(('periods', Decimal('2')),), partition_keys=frozenset(), time_key=None)"),
    ])
    def test_a_transform_writing_neither_keeps_its_key(self, text: str, legacy: str) -> None:
        key = _key(text)
        assert legacy_key_repr(key).endswith(legacy)
        assert key.children() == (key.input,)

    def test_order_and_partition_keys_are_children(self) -> None:
        key = _key("lag(sum(amount), order_by=size DESC, partition_by=store)")
        assert {SIZE, STORE} <= set(key.children())

    def test_map_children_reaches_order_and_partition_keys(self) -> None:
        key = _key("lag(sum(amount), order_by=size DESC, partition_by=store)")

        def swap(child: ValueKey) -> ValueKey:
            if child == SIZE:
                return STORE
            return SIZE if child == STORE else child

        assert key.map_children(lambda child: child) == key
        assert key.map_children(swap) == _key("lag(sum(amount), order_by=store DESC, partition_by=size)")
