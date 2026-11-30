"""The one determination predicate every key check calls (semantics Axiom 5), and nested grains settled before a
key is judged."""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

import pytest

from slayer.core.enums import TimeGranularity
from slayer.core.keys import (
    AggregateKey,
    ArithmeticKey,
    FieldKey,
    Grain,
    LiteralKey,
    ScalarCallKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    _NestedGrains,
    default_nested_grains,
)
from slayer.engine.cardinality.relationship_safety import grain_member, grain_witness
from slayer.ir.source_bundle import ResolvedSourceBundle

REGION = FieldKey(leaf="region")
CITY = FieldKey(leaf="city")
AMOUNT = FieldKey(leaf="amount")
CREATED = FieldKey(leaf="created_at")
GRAIN = Grain.of([REGION, CITY])


def bucket(g: TimeGranularity) -> TimeTruncKey:
    return TimeTruncKey(source=CREATED, granularity=g)


def by_city(*, keys: Optional[Grain] = Grain.of([CITY])) -> AggregateKey:
    return AggregateKey(source=AMOUNT, agg="sum", partition_keys=keys)


def witness(key: ValueKey, grain: Grain = GRAIN) -> Optional[ValueKey]:
    return grain_witness(key=key, grain=grain, host_dataset=None, datasets_by_name={},
                         bundle=ResolvedSourceBundle(dialect="sqlite"))


class TestGrainMember:
    def test_an_anchor_is_a_spelling_of_its_path(self) -> None:
        member = grain_member(Grain.of([FieldKey(path=("customers",), leaf="region")]))
        assert member(FieldKey(path=("customers",), leaf="region", anchor=("customers",)))

    @pytest.mark.parametrize(("coarse", "member"), [
        (TimeGranularity.YEAR, True), (TimeGranularity.QUARTER, True), (TimeGranularity.WEEK, False),
    ])
    def test_a_calendar_coarser_bucket_of_a_member_bucket(self, coarse: TimeGranularity, member: bool) -> None:
        assert grain_member(Grain.of([bucket(TimeGranularity.MONTH)]))(bucket(coarse)) is member


class TestGrainWitness:
    @pytest.mark.parametrize("key", [
        pytest.param(ScalarCallKey(name="lower", args=(CITY,)), id="row-level-expression"),
        pytest.param(LiteralKey(value=Decimal(1)), id="literal"),
        pytest.param(ArithmeticKey(op=">", operands=(by_city(), LiteralKey(value=Decimal(35)))), id="attached-aggregate"),
        pytest.param(TransformKey(op="rank", input=by_city(keys=GRAIN), partition_keys=Grain.of([REGION])),
                     id="transform"),
    ])
    def test_determined(self, key: ValueKey) -> None:
        assert witness(key) is None

    def test_the_witness_is_the_first_undetermined_sub_key(self) -> None:
        product = FieldKey(leaf="product")
        assert witness(ScalarCallKey(name="concat", args=(CITY, product))) == product

    def test_an_aggregate_finer_than_the_grain(self) -> None:
        assert witness(by_city(keys=Grain.of([CITY, FieldKey(leaf="product")])), Grain.of([CITY])) is not None

    def test_an_ungrained_aggregate_is_opaque(self) -> None:
        assert witness(by_city(keys=None)) is not None


class TestNestedGrainsSettled:
    def test_an_ungrained_key_takes_the_query_grain(self) -> None:
        settled = default_nested_grains(by_city(keys=None), query_grain=GRAIN, active_bucket=None, pinned=True)
        assert isinstance(settled, AggregateKey)
        assert settled.partition_keys == GRAIN

    def test_an_aggregate_inside_a_partition_key(self) -> None:
        outer = AggregateKey(source=AMOUNT, agg="sum", partition_keys=Grain.of([by_city(keys=None)]))
        settled = default_nested_grains(outer, query_grain=GRAIN, active_bucket=None)
        assert isinstance(settled, AggregateKey)
        assert settled.partition_keys is not None
        (key,) = settled.partition_keys
        assert isinstance(key, AggregateKey)
        assert key.partition_keys == GRAIN

    def test_nested_transform_keys_are_visited_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        depth = 12
        key: ValueKey = REGION
        for _ in range(depth):
            key = TransformKey(op="rank", input=by_city(keys=GRAIN), partition_keys=Grain.of([key]))
        visits = 0
        visit = _NestedGrains.visit

        def counting(self: _NestedGrains, node: ValueKey, **kw: bool) -> ValueKey:
            nonlocal visits
            visits += 1
            return visit(self, node, **kw)

        monkeypatch.setattr(_NestedGrains, "visit", counting)
        default_nested_grains(key, query_grain=GRAIN, active_bucket=None)
        assert visits < 10 * depth
