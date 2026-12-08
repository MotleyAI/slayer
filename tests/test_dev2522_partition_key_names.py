"""Derived names spell every partition key, parameter and transform input from the expression.

Spec: queries/measure-naming › Derived names spell every key from the expression.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator, Callable
from decimal import Decimal
from typing import Any, get_args

import pytest
import pytest_asyncio
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import NameCollisionError
from slayer.core.granularity import CustomGranularity
from slayer.core.keys import (
    VALUE_KEY_TYPES,
    AggregateKey,
    ArithmeticKey,
    ArrayLiteralKey,
    AttachedKey,
    CastKey,
    FieldKey,
    FieldSqlKey,
    Grain,
    InKey,
    ListSetKey,
    LiteralKey,
    ScalarCallKey,
    SqlFragmentKey,
    StarKey,
    TimePointCmpKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
)
from slayer.core.query import SlayerQuery
from slayer.core.refs import agg_kwarg_canonical_str
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.naming import AggAliasProfile, canonical_aggregate_alias, partition_by_suffix
from tests._dev2015_fixtures import cg_engine
from tests._dev2420_fixtures import BACKENDS, Outcome, by_key, orders_engine, outcome
from tests._module_engines import MODULE_LOOP, checked

#: Class, field and value spellings of the engine's keys; none may reach a derived name.
_INTERNAL = re.compile(
    r"[A-Z][A-Za-z]*Key|Grain|frozenset|Decimal|None|True|False|[=('\s]"
    r"|(?<![a-z0-9])(?:path|leaf|anchor|locus|kwargs|operands?|refs|template|type_text|granularity|column|negated"
    r"|literal_on_left|whole_day|nulls_first|descending|function|source|value|values|attach)(?![a-z0-9])"
)


def assert_clean(name: str) -> None:
    assert not _INTERNAL.search(name), name


SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(orders_engine(request.param)) as engine:
        yield engine


AGG_PK = {"population": "orders",
          "dimensions": ["orders.region", "orders.status", "sum(orders.amount, partition_by=orders.status)"],
          "metrics": ["sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))"]}
CONCAT_PK = {"population": "orders", "dimensions": ["orders.status", "orders.city"],
             "metrics": ["sum(orders.amount, partition_by=orders.status || orders.city)"]}
ALIAS_PK = {"population": "orders", "dimensions": [{"field": "orders.status || orders.city", "alias": "k"}],
            "metrics": ["sum(orders.amount, partition_by=k)"]}
AGG_PARAM = {"population": "orders", "dimensions": ["orders.region"],
             "metrics": ["weighted_avg(orders.amount, weight=sum(orders.amount, "
                         "partition_by=orders.status || orders.city))"]}
NESTED_AGG_PK = {"population": "orders", "dimensions": ["orders.city"],
                 "metrics": ["sum(orders.amount, "
                             "partition_by=iif(sum(orders.amount, partition_by=orders.city) >= 35, 1, 0))"]}
FIELD_PKS = {"population": "orders", "dimensions": ["orders.region", "orders.city", "orders.status"],
             "metrics": ["sum(orders.amount, partition_by=orders.status)",
                         "sum(orders.amount, partition_by=[orders.region, orders.city])"]}
_GT = "sum(orders.amount, partition_by=iif(orders.amount > 20, 1, 0))"
_LT = "sum(orders.amount, partition_by=iif(orders.amount < 20, 1, 0))"
COLLIDING = {"population": "orders", "dimensions": ["orders.id"], "metrics": [_GT, _LT]}
COLLIDING_ALIASED = {"population": "orders", "dimensions": ["orders.id"],
                     "metrics": [{"metric": _GT, "alias": "gt"}, {"metric": _LT, "alias": "lt"}]}


# --------------------------------------------------------------------------- #
# Result keys and rows
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestResultKeys:
    async def test_aggregate_partition_key(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, AGG_PK)
        assert o.columns == ["orders.region", "orders.status", "orders.amount_sum_partition_by_status",
                             "orders.amount_sum_partition_by_amount_sum_partition_by_status"]
        assert by_key(o, "orders.region", "orders.status") == {
            ("North", "new"): (45.0, 45.0), ("North", "ok"): (170.0, 170.0),
            ("South", "new"): (45.0, 45.0), ("South", "ok"): (170.0, 170.0),
        }

    async def test_computed_scalar_partition_key(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, CONCAT_PK)
        assert o.columns == ["orders.status", "orders.city", "orders.amount_sum_partition_by_concat_status_city"]
        assert by_key(o, "orders.status", "orders.city") == {
            ("new", "B"): (20.0,), ("new", "C"): (25.0,), ("ok", "A"): (45.0,),
            ("ok", "B"): (40.0,), ("ok", "C"): (25.0,), ("ok", "D"): (60.0,),
        }

    async def test_partition_key_written_as_query_alias(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, ALIAS_PK)
        assert o.columns == ["k", "orders.amount_sum_partition_by_concat_status_city"]
        assert by_key(o, "k") == {("newB",): (20.0,), ("newC",): (25.0,), ("okA",): (45.0,),
                                  ("okB",): (40.0,), ("okC",): (25.0,), ("okD",): (60.0,)}

    async def test_aggregate_parameter_with_computed_partition_key(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, AGG_PARAM)
        assert o.columns == ["orders.region", "orders.amount_weighted_avg_weight_sum_amount_by_concat_status_city"]
        assert by_key(o, "orders.region") == {("North",): (27.758621,), ("South",): (44.090909,)}

    async def test_aggregate_nested_in_a_row_level_key_keeps_its_expression_text(
            self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, NESTED_AGG_PK)
        assert o.columns == ["orders.city", "orders.amount_sum_partition_by_iif_sum_amount_partition_by_city_35_1_0"]
        assert by_key(o, "orders.city") == {(c,): (215.0,) for c in "ABCD"}

    async def test_field_partition_keys_keep_their_names(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, FIELD_PKS)
        assert o.columns == ["orders.region", "orders.city", "orders.status",
                             "orders.amount_sum_partition_by_status", "orders.amount_sum_partition_by_city_region"]
        assert by_key(o, "orders.region", "orders.city", "orders.status") == {
            ("North", "A", "ok"): (170.0, 45.0), ("North", "B", "new"): (45.0, 60.0),
            ("North", "B", "ok"): (170.0, 60.0), ("South", "C", "new"): (45.0, 50.0),
            ("South", "C", "ok"): (170.0, 50.0), ("South", "D", "ok"): (170.0, 60.0),
        }

    async def test_partition_keys_spelled_alike_collide_loudly(self, local: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate(COLLIDING)
        with pytest.raises(NameCollisionError) as err:
            await local.execute(query)
        message = str(err.value)
        assert _GT in message
        assert _LT in message
        assert "alias" in message
        assert "orders.amount_sum_partition_by_iif_amount_20_1_0" in message
        assert not re.search(r"[A-Z][A-Za-z]*Key|path_leaf|frozenset|Decimal", message), message

    async def test_aliased_alike_partition_keys_return_their_own_values(self, local: SlayerQueryEngine) -> None:
        o = await outcome(local, COLLIDING_ALIASED)
        assert o.columns == ["orders.id", "gt", "lt"]
        assert by_key(o, "orders.id") == {
            (1,): (155.0, 215.0), (2,): (60.0, 215.0), (3,): (60.0, 215.0), (4,): (60.0, 215.0),
            (5,): (155.0, 215.0), (6,): (155.0, 215.0), (7,): (155.0, 215.0),
        }


# --------------------------------------------------------------------------- #
# Emitted SQL identifiers
# --------------------------------------------------------------------------- #
_SQL_LEAK = re.compile(r"[A-Z][A-Za-z]*Key|frozenset|Decimal|(?<![a-z0-9])(?:path|leaf|anchor)(?![a-z0-9])")


def _identifiers(o: Outcome, *, dialect: str) -> set[str]:
    assert o.error is None, o
    assert o.sql is not None, o
    return {i.name for i in sqlglot.parse_one(o.sql, read=dialect).find_all(exp.Identifier)}


@MODULE_LOOP
@pytest.mark.parametrize("query", [AGG_PK, CONCAT_PK, ALIAS_PK, AGG_PARAM, NESTED_AGG_PK, FIELD_PKS,
                                   COLLIDING_ALIASED],
                         ids=["aggregate", "concat", "alias", "agg_param", "nested_aggregate", "fields",
                              "aliased_alike"])
async def test_no_sql_identifier_carries_an_internal_spelling(local: SlayerQueryEngine, query: dict[str, Any],
                                                              request: pytest.FixtureRequest) -> None:
    dialect = request.node.callspec.params["local"]
    leaked = {i for i in _identifiers(await outcome(local, query), dialect=dialect) if _SQL_LEAK.search(i)}
    assert not leaked


# --------------------------------------------------------------------------- #
# Fragment renderers over every key kind
# --------------------------------------------------------------------------- #
_AMOUNT = FieldKey(path=(), leaf="amount")
_STATUS = FieldKey(path=("customers",), leaf="status")
_CITY = FieldKey(path=(), leaf="city")
_CONCAT = ScalarCallKey(name="concat", args=(_STATUS, _CITY))
_SUM = AggregateKey(source=_AMOUNT, agg="sum")

#: One key of every kind.
SAMPLES: dict[type, ValueKey] = {
    FieldKey: _STATUS,
    FieldSqlKey: FieldSqlKey(path=("customers",), dataset="customers", field_name="cr"),
    TimeTruncKey: TimeTruncKey(source=FieldKey(path=(), leaf="created_at"), granularity=TimeGranularity.MONTH),
    StarKey: StarKey(path=("customers",)),
    LiteralKey: LiteralKey(value=Decimal("1")),
    AggregateKey: AggregateKey(source=_AMOUNT, agg="sum", partition_keys=Grain.of([_STATUS])),
    TransformKey: TransformKey(op="cumsum", input=_SUM),
    ArithmeticKey: ArithmeticKey(op="+", operands=(_AMOUNT, LiteralKey(value=Decimal("1")))),
    ScalarCallKey: _CONCAT,
    TimePointCmpKey: TimePointCmpKey(op=">=", operand=FieldKey(path=(), leaf="created_at"), point="2025-Q1"),
    InKey: InKey(field=_STATUS, values=(LiteralKey(value="ok"),)),
    SqlFragmentKey: SqlFragmentKey(template="{r0} * 2", refs=(_AMOUNT,)),
    CastKey: CastKey(source=_AMOUNT, type_text="INT", data_type=DataType.INTEGER),
    ArrayLiteralKey: ArrayLiteralKey(values=(LiteralKey(value="ok"),)),
    ListSetKey: ListSetKey(source=FieldKey(path=(), leaf="tags")),
    WindowKey: WindowKey(function="row_number", order=(_AMOUNT,), descending=(False,), nulls_first=(False,)),
    AttachedKey: AttachedKey(attach="a0", on=(("s0", _STATUS),)),
}

#: Each position a key takes in a derived name: ``key -> name``.
POSITIONS: dict[str, Callable[[ValueKey], str]] = {
    "partition_key": lambda k: partition_by_suffix(frozenset({k})),
    "aggregate_parameter_grain": lambda k: agg_kwarg_canonical_str(
        AggregateKey(source=_AMOUNT, agg="sum", partition_keys=Grain.of([k]))),
    "transform_input": lambda k: agg_kwarg_canonical_str(TransformKey(op="cumsum", input=k)),
    "transform_partition_key": lambda k: agg_kwarg_canonical_str(
        TransformKey(op="rank", input=_SUM, partition_keys=Grain.of([k]))),
    "transform_time_key": lambda k: agg_kwarg_canonical_str(TransformKey(op="cumsum", input=_SUM, time_key=k)),
}


def test_samples_cover_every_key_kind() -> None:
    assert set(SAMPLES) == set(VALUE_KEY_TYPES)


@pytest.mark.parametrize("position", list(POSITIONS))
@pytest.mark.parametrize("kind", list(SAMPLES), ids=lambda t: t.__name__)
def test_no_key_kind_leaks_an_internal_spelling(kind: type, position: str) -> None:
    assert_clean(POSITIONS[position](SAMPLES[kind]))


@pytest.mark.parametrize(("position", "kind", "name"), [
    ("partition_key", AggregateKey, "_partition_by_amount_sum_partition_by_customers_status"),
    ("partition_key", ScalarCallKey, "_partition_by_concat_customers_status_city"),
    ("aggregate_parameter_grain", ScalarCallKey, "sum_amount_by_concat_customers_status_city"),
    ("transform_input", ArithmeticKey, "cumsum_amount_1"),
])
def test_non_field_key_is_spelled_from_the_expression(position: str, kind: type, name: str) -> None:
    assert POSITIONS[position](SAMPLES[kind]) == name


@pytest.mark.parametrize(("position", "kind", "name"), [
    ("partition_key", FieldKey, "_partition_by_customers_status"),
    ("partition_key", FieldSqlKey, "_partition_by_customers_cr"),
    ("partition_key", TimeTruncKey, "_partition_by_created_at"),
    ("partition_key", ListSetKey, "_partition_by_tags"),
    ("partition_key", AttachedKey, "_partition_by_regroup__a0"),
    ("aggregate_parameter_grain", FieldKey, "sum_amount_by_customers.status"),
    ("aggregate_parameter_grain", FieldSqlKey, "sum_amount_by_customers.cr"),
    ("transform_input", FieldKey, "cumsum_customers.status"),
    ("transform_input", AggregateKey, "cumsum_sum_amount_by_customers.status"),
    ("transform_input", TransformKey, "cumsum_cumsum_sum_amount"),
    ("transform_input", AttachedKey, "cumsum___regroup__a0"),
    ("transform_partition_key", FieldKey, "rank_sum_amount_by_customers_status"),
    ("transform_partition_key", TimeTruncKey, "rank_sum_amount_by_created_at_month"),
    ("transform_partition_key", ListSetKey, "rank_sum_amount_by_tags"),
    ("transform_time_key", TimeTruncKey, "cumsum_sum_amount_created_at_month"),
    ("transform_time_key", FieldSqlKey, "cumsum_sum_amount_customers_cr"),
])
def test_names_without_an_internal_spelling_are_unchanged(position: str, kind: type, name: str) -> None:
    assert POSITIONS[position](SAMPLES[kind]) == name


_FISCAL_YEAR = CustomGranularity(name="fiscal_year", base="year")


def _shift(unit: TimeGranularity | CustomGranularity) -> TransformKey:
    return TransformKey(op="time_shift", input=_SUM, kwargs=(("granularity", unit), ("periods", Decimal(-1))))


@pytest.mark.parametrize("position", list(POSITIONS))
def test_custom_time_unit_is_spelled_by_its_name(position: str) -> None:
    built_in = POSITIONS[position](_shift(TimeGranularity.YEAR))
    assert POSITIONS[position](_shift(_FISCAL_YEAR)) == built_in.replace("_year_", "_fiscal_year_")


@SHARED
async def custom_units(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cg_engine(request.param)) as engine:
        yield engine


@MODULE_LOOP
async def test_partition_key_shifted_by_a_custom_unit(custom_units: SlayerQueryEngine) -> None:
    o = await outcome(custom_units, {
        "population": "orders", "time_dimensions": [{"field": "orders.order_date", "granularity": "month"}],
        "metrics": ["sum(orders.amount, partition_by=time_shift(sum(orders.amount), -1, 'fiscal_year'))"]})
    assert o.columns == ["orders.order_date",
                         "orders.amount_sum_partition_by_time_shift_granularity_fiscal_year_periods__1_sum_amount"]


@pytest.mark.parametrize(("partition_key", "suffix"), [
    (_CONCAT, "_partition_by_concat_customers_status_city"),
    (SAMPLES[AggregateKey], "_partition_by_amount_sum_partition_by_customers_status"),
])
@pytest.mark.parametrize("profile", list(get_args(AggAliasProfile)))
def test_every_alias_profile_carries_the_clean_suffix(partition_key: ValueKey, suffix: str,
                                                      profile: AggAliasProfile) -> None:
    key = AggregateKey(source=_AMOUNT, agg="sum", partition_keys=Grain.of([partition_key]))
    relation = "orders" if profile == "cross_dataset_cte" else None
    alias = canonical_aggregate_alias(key, profile=profile, source_relation=relation)
    assert alias == ("orders." if relation else "") + "amount_sum" + suffix
