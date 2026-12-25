"""One namer composes every derived name from either front end, folding only at the end.

Spec: queries/measure-naming › One namer derives every name, at every depth; › Derived names fold once, at the end.
``name_of_parsed`` / ``name_of_key`` return the full composed name; ``fold_name`` is the one emission fold.
"""

from __future__ import annotations

import hashlib
import re
from decimal import Decimal

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.keys import (
    VALUE_KEY_TYPES,
    AsOfKey,
    FillMemberKey,
    RelativeGrainKey,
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
    _FrozenKey,
)
from slayer.core.models import Aggregation, AggregationParam
from slayer.core.scope import DatasetScope
from slayer.core.syntax import _BaseNode, parse_expr, parse_template
from slayer.engine.binding import bind_expr
from slayer.engine.population.anchors import derived_entry_key
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.naming import fold_name, name_of_key, name_of_parsed
from tests._dev2598_fixtures import datasets, folded

#: Class, field and value spellings of the engine's keys; none may reach a derived name.
_INTERNAL = re.compile(
    r"[A-Z][A-Za-z]*Key|Grain|frozenset|Decimal|None|True|False|[=('\s]|__"
    r"|(?<![a-z0-9])(?:path|leaf|anchor|locus|kwargs|operands?|refs|template|type_text|granularity|column|negated"
    r"|literal_on_left|whole_day|nulls_first|descending|source|values|attach)(?![a-z0-9])"
)


def assert_clean(name: str) -> None:
    assert not _INTERNAL.search(name), name

#: (formula written relative to ``orders``, its composed name).
RULES: list[tuple[str, str]] = [
    ("amount", "amount"),
    ("customers.name", "customers_name"),
    ("sum(amount)", "amount_sum"),
    ("count(*)", "_count"),
    ("count(customers.*)", "customers_count"),
    ("sum(amount - 1)", "amount_1_sum"),
    ("sum(amount) * 2", "amount_sum_2"),
    ("count(iif(amount > 30, 1, 0))", "iif_amount_30_1_0_count"),
    ("sum(amount) FILTER (WHERE status = 'ok')", "amount_sum_filter_status_ok"),
    ("count(*) FILTER (WHERE status = 'ok')", "_count_filter_status_ok"),
    ("percentile(amount, p=0.9)", "amount_percentile_p_0_9"),
    ("percentile(amount, 0.9)", "amount_percentile_p_0_9"),
    ("weighted_avg(amount, id)", "amount_weighted_avg_weight_id"),
    ("weighted_avg(amount, weight=sum(amount * id))", "amount_weighted_avg_weight_amount_id_sum"),
    ("weighted_avg(amount, weight=sum(amount * 2))", "amount_weighted_avg_weight_amount_2_sum"),
    ("sum(amount, partition_by=status)", "amount_sum_partition_by_status"),
    ("sum(amount, partition_by=[region, city])", "amount_sum_partition_by_city_region"),
    ("sum(amount, partition_by=date_trunc('month', created_at))", "amount_sum_partition_by_created_at_month"),
    ("sum(amount, partition_by=date_trunc('year', created_at))", "amount_sum_partition_by_created_at_year"),
    ("sum(amount, partition_by=sum(amount, partition_by=status))",
     "amount_sum_partition_by_amount_sum_partition_by_status"),
    ("sum(amount, partition_by=status || city)", "amount_sum_partition_by_concat_status_city"),
    ("sum(amount - sum(amount, partition_by=region))", "amount_amount_sum_partition_by_region_sum"),
    ("sum(amount * avg(amount, partition_by=status))", "amount_amount_avg_partition_by_status_sum"),
    ("cumsum(sum(amount))", "cumsum_amount_sum"),
    ("time_shift(sum(amount), -1, 'year')", "time_shift_amount_sum_1_year"),
    ("rank(sum(amount), partition_by=region, direction='desc')", "rank_amount_sum_partition_by_region_desc"),
    ("ntile(sum(amount), n=4)", "ntile_amount_sum_n_4"),
    ("status || city", "concat_status_city"),
    ("iif(amount > 30, 1, 0)", "iif_amount_30_1_0"),
    ("case when amount > 30 then 'big' else 'small' end", "iif_amount_30_big_small"),
    ("amount > 5 and created_at >= '2024-02-01'", "amount_5_and_created_at_2024_02_01"),
    ("iif(date_trunc('month', created_at) >= '2024-02', 1, 0)", "iif_created_at_month_2024_02_1_0"),
    ("id in (1, 3)", "id_in_1_3"),
    ("coalesce(amount, null)", "coalesce_amount_null"),
    ("amount * 0.0000001", "amount_0_0000001"),
    ("amount::INT", "cast_amount_as_int"),
    ("status = 'ok'", "status_ok"),
    ("-amount", "amount"),
    ("1 + amount", "e_1_amount"),
    ("sum(amount) / count(customers.*)", "amount_sum_customers_count"),
    ("sum(customers.hr.population)", "customers_hr_population_sum"),
    ("row_number() over (order by shipped_at)", "row_number_over_order_by_shipped_at"),
    ("row_number() over (order by shipped_at nulls first)", "row_number_over_order_by_shipped_at_nulls_first"),
    ("row_number() over (order by shipped_at desc nulls last)", "row_number_over_order_by_shipped_at_desc_nulls_last"),
    ("sum(amount) over (order by id rows between 1 preceding and current row)",
     "amount_sum_over_order_by_id_rows_1_preceding_current_row"),
    ("count(*) filter (where status = 'ok') over (partition by region)",
     "count_filter_status_ok_over_partition_by_region"),
    ("percentile(amount, 0.9) over (partition by region)", "amount_percentile_p_0_9_over_partition_by_region"),
    ("rank(sum(amount), DIRECTION='Ascending')", "rank_amount_sum_asc"),
    ("amount * 1e2000000", "amount_1e_2000000"),
]


def _bound(formula: str) -> ValueKey:
    orders, *rest = datasets()
    bundle = ResolvedSourceBundle(dialect="postgres", population=orders, referenced_datasets=rest)
    return bind_expr(parse_expr(formula), scope=DatasetScope(population=orders), bundle=bundle).value_key


@pytest.mark.parametrize(("formula", "name"), RULES)
def test_parse_front_end(formula: str, name: str) -> None:
    assert name_of_parsed(parse_expr(formula)) == name


@pytest.mark.parametrize(("formula", "name"), RULES)
def test_key_front_end(formula: str, name: str) -> None:
    assert name_of_key(_bound(formula)) == name


def test_spelling_insensitive() -> None:
    assert name_of_parsed(parse_expr("sum( amount-1 )*2")) == name_of_parsed(parse_expr("sum(amount - 1) * 2"))


def test_declared_spelling_kept() -> None:
    assert name_of_parsed(parse_expr("sum(Amount - 1)")) == "Amount_1_sum"


@pytest.mark.parametrize(("template", "name"), [
    ("sum(amount) * {k} / 100", "amount_sum_k_100"),
    ("sum(amount)*{k}/100", "amount_sum_k_100"),
    ("sum(amount) FILTER (WHERE amount > {n})", "amount_sum_filter_amount_n"),
])
def test_placeholder_named_by_its_variable(template: str, name: str) -> None:
    assert name_of_parsed(parse_template(template)) == name


# --------------------------------------------------------------------------- #
# Key kinds the parser never writes
# --------------------------------------------------------------------------- #
_AMOUNT = FieldKey(path=(), leaf="amount")
_STATUS = FieldKey(path=("customers",), leaf="status")

#: One key of every kind.
SAMPLES: dict[type, ValueKey] = {
    FieldKey: _STATUS,
    FieldSqlKey: FieldSqlKey(path=("customers",), dataset="customers", field_name="cr"),
    TimeTruncKey: TimeTruncKey(source=FieldKey(path=(), leaf="created_at"), granularity=TimeGranularity.MONTH),
    StarKey: StarKey(path=("customers",)),
    LiteralKey: LiteralKey(value=Decimal("1")),
    AggregateKey: AggregateKey(source=_AMOUNT, agg="sum", partition_keys=Grain.of([_STATUS])),
    TransformKey: TransformKey(op="cumsum", input=AggregateKey(source=_AMOUNT, agg="sum")),
    ArithmeticKey: ArithmeticKey(op="+", operands=(_AMOUNT, LiteralKey(value=Decimal("1")))),
    ScalarCallKey: ScalarCallKey(name="concat", args=(_STATUS, FieldKey(path=(), leaf="city"))),
    TimePointCmpKey: TimePointCmpKey(op=">=", operand=FieldKey(path=(), leaf="created_at"), point="2025-01-01"),
    InKey: InKey(field=_STATUS, values=(LiteralKey(value="ok"),)),
    SqlFragmentKey: SqlFragmentKey(template="{r0} * 2", refs=(_AMOUNT,)),
    CastKey: CastKey(source=_AMOUNT, type_text="INT", data_type=DataType.INTEGER),
    ArrayLiteralKey: ArrayLiteralKey(values=(LiteralKey(value="ok"),)),
    ListSetKey: ListSetKey(source=FieldKey(path=(), leaf="tags")),
    WindowKey: WindowKey(function="row_number", order=(_AMOUNT,), descending=(False,), nulls_first=(False,)),
    AttachedKey: AttachedKey(attach="a0", on=(("s0", _STATUS),)),
    FillMemberKey: FillMemberKey(member=_STATUS, values=FieldKey(path=("statuses",), leaf="name")),
    RelativeGrainKey: RelativeGrainKey(op="plus", keys=(_STATUS,)),
    AsOfKey: AsOfKey(),
}

#: The kinds whose name the spec fixes.
NAMES: dict[type, str] = {
    FieldKey: "customers_status",
    FieldSqlKey: "customers_cr",
    TimeTruncKey: "created_at_month",
    AggregateKey: "amount_sum_partition_by_customers_status",
    TransformKey: "cumsum_amount_sum",
    ArithmeticKey: "amount_1",
    ScalarCallKey: "concat_customers_status_city",
    TimePointCmpKey: "created_at_2025_01_01",
    InKey: "customers_status_in_ok",
    LiteralKey: "e_1",
    ArrayLiteralKey: "ok",
    SqlFragmentKey: "amount_2",
    CastKey: "cast_amount_as_int",
    ListSetKey: "tags",
}


def test_samples_cover_every_key_kind() -> None:
    assert set(SAMPLES) == set(VALUE_KEY_TYPES)


@pytest.mark.parametrize("kind", list(SAMPLES), ids=lambda t: t.__name__)
def test_every_key_kind_is_named_cleanly(kind: type) -> None:
    name = name_of_key(SAMPLES[kind])
    assert name
    assert_clean(name)
    assert name == name_of_key(SAMPLES[kind])


@pytest.mark.parametrize("kind", list(NAMES), ids=lambda t: t.__name__)
def test_key_kind_name(kind: type) -> None:
    assert name_of_key(SAMPLES[kind]) == NAMES[kind]


@pytest.mark.parametrize("kind", list(SAMPLES), ids=lambda t: t.__name__)
def test_a_key_inside_a_partition_key_is_named_as_its_own_column(kind: type) -> None:
    if kind is StarKey:
        pytest.skip("a star is never a partition key")
    key = AggregateKey(source=_AMOUNT, agg="sum", partition_keys=Grain.of([SAMPLES[kind]]))
    assert name_of_key(key) == f"amount_sum_partition_by_{name_of_key(SAMPLES[kind])}"


@pytest.mark.parametrize("kind", [AggregateKey, ScalarCallKey, TimeTruncKey], ids=lambda t: t.__name__)
def test_a_key_inside_a_parameter_is_named_as_its_own_column(kind: type) -> None:
    key = AggregateKey(source=_AMOUNT, agg="weighted_avg",
                       kwargs=(("weight", SAMPLES[kind]),))  # pyright: ignore[reportArgumentType]  # deliberately every kind

    assert name_of_key(key) == f"amount_weighted_avg_weight_{name_of_key(SAMPLES[kind])}"


class _AlienKey(_FrozenKey, frozen=True):
    def children(self):
        return ()

    def map_children(self, fn):
        return self


def test_unknown_key_kind_fails_closed() -> None:
    alien = _AlienKey()
    with pytest.raises(TypeError):
        name_of_key(alien)  # pyright: ignore[reportArgumentType]  # deliberately invalid kind


class _AlienNode(_BaseNode):
    pass


def test_unknown_parsed_kind_fails_closed() -> None:
    alien = _AlienNode()
    with pytest.raises(TypeError):
        name_of_parsed(alien)  # pyright: ignore[reportArgumentType]  # deliberately invalid kind


# --------------------------------------------------------------------------- #
# Folding
# --------------------------------------------------------------------------- #
_LONG = "amount_sum_partition_by_amount_sum_partition_by_status"


def test_short_names_never_fold() -> None:
    for name in ("amount_sum", "a" * 48):
        assert fold_name(name) == name


def test_long_name_folds_once_over_the_full_name() -> None:
    digest = hashlib.sha256(_LONG.encode("utf-8")).hexdigest()[:8]
    assert fold_name(_LONG) == f"amount_sum_partition_by_amou_{digest}_y_status"
    assert fold_name("a" * 49) == folded("a" * 49)


def test_a_fold_never_joins_underscores() -> None:
    name = "amount_sum_partition_by_iif_amount_sum_partition_by_city_35_1_0"
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:8]
    assert fold_name(name) == f"amount_sum_partition_by_iif_{digest}_y_35_1_0"


def test_composition_never_folds_a_part() -> None:
    outer = name_of_parsed(parse_expr("sum(amount, partition_by=sum(amount, partition_by=status)) * 2"))
    assert outer == f"{_LONG}_2"
    assert fold_name(outer) == folded(outer)


def test_a_custom_aggregation_is_named_by_its_owner_s_parameters() -> None:
    # Two datasets declare ``wsum`` with different parameters; the call over ``customers`` takes customers' names.
    orders, customers, *rest = datasets()
    w = Aggregation(name="wsum", expression="SUM({value} * {w})", params=[AggregationParam(name="w", sql="id")])
    by_name = {d.name: d for d in (orders, customers.model_copy(update={"aggregations": [w]}), *rest)}
    key = derived_entry_key(parse_expr("wsum(customers.id, customers.region_id)"), reader=orders,
                            datasets_by_name=by_name)
    assert key == "customers.id_wsum_w_region_id"
