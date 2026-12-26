"""Mode-B parser tests.

The parser at ``slayer.core.syntax.parse_expr`` consumes a Mode-B
expression string (the SLayer DSL) and emits a typed ``ParsedExpr`` AST
the binder (stage 7a.5) compiles to ``BoundExpr``. Coverage:

- Bare refs, dotted refs, star, literals.
- Functional aggregations (``sum(revenue)``, ``count(*)``, parametric).
- Transforms (``cumsum`` / ``rank`` / etc.).
- Scalar functions (closed allowlist from ``SCALAR_FUNCTIONS``).
- Arithmetic, comparison, boolean, unary ops.
- Rejection: unknown function calls, raw ``OVER(...)``, plain syntax errors.

The parser is dormant in stage 7a — no engine code calls it yet. The
binder (7a.5) is the first consumer.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import UnknownFunctionError
from slayer.core.keys import (
    AggregateKey,
    ArithmeticKey,
    FieldKey,
    Grain,
    LiteralKey,
    ScalarCallKey,
    TransformKey,
    ValueKey,
)
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core import syntax
from slayer.core.scope import DatasetScope
from slayer.core.syntax import (
    AggCall,
    Arith,
    BoolOp,
    Cmp,
    DottedRef,
    Literal,
    Ref,
    ScalarCall,
    StarSource,
    TransformCall,
    UnaryOp,
    WindowCall,
    parse_expr,
)
from slayer.engine.binding import bind_expr, bind_filter
from slayer.ir.source_bundle import ResolvedSourceBundle


# ---------------------------------------------------------------------------
# Binding fixtures: keyword-versus-comparison is decided at binding
# ---------------------------------------------------------------------------


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        data_source="prod",
        source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="revenue", datatype=DataType.FLOAT),
            DatasetField(name="price", datatype=DataType.FLOAT),
            DatasetField(name="quantity", datatype=DataType.FLOAT),
            DatasetField(name="col1", datatype=DataType.FLOAT),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="channel", datatype=DataType.STRING),
            DatasetField(name="cohort", datatype=DataType.STRING),
            DatasetField(name="status", datatype=DataType.STRING),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        data_source="prod",
        source="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region", datatype=DataType.STRING),
        ], primary_key=['id'],
    )


def _bundle() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(dialect="postgres", population=_orders(), referenced_datasets=[_customers()])


def _bound(text: str) -> ValueKey:
    return bind_expr(parse_expr(text), scope=DatasetScope(population=_orders()), bundle=_bundle()).value_key


def _bound_filter(text: str) -> ValueKey:
    return bind_filter(parse_expr(text), scope=DatasetScope(population=_orders()), bundle=_bundle()).value_key


def _assert_arguments(call: AggCall | TransformCall, *needles: str, count: int) -> None:
    """``call`` has ``count`` non-input arguments showing ``needles`` in order, whether parsed as keywords or not."""
    written = repr((call.args, call.kwargs))
    assert len(call.args) + len(call.kwargs) == count, written
    at = [written.find(needle) for needle in needles]
    assert -1 not in at, written
    assert at == sorted(at), written


# ---------------------------------------------------------------------------
# Refs and literals
# ---------------------------------------------------------------------------


class TestRefsAndLiterals:
    def test_bare_ref(self):
        assert parse_expr("revenue") == Ref(name="revenue")

    def test_dotted_ref_two_parts(self):
        assert parse_expr("customers.revenue") == DottedRef(
            parts=("customers", "revenue"),
        )

    def test_dotted_ref_three_parts(self):
        assert parse_expr("customers.regions.name") == DottedRef(
            parts=("customers", "regions", "name"),
        )

    def test_integer_literal(self):
        assert parse_expr("42") == Literal(value=Decimal(42))

    def test_decimal_literal(self):
        assert parse_expr("0.5") == Literal(value=Decimal("0.5"))

    def test_decimal_literal_keeps_every_digit(self):
        assert parse_expr("0.12345678901234567890") == Literal(value=Decimal("0.12345678901234567890"))

    def test_string_literal_single_quote(self):
        assert parse_expr("'hello'") == Literal(value="hello")

    def test_double_quotes_are_an_identifier(self):
        assert parse_expr('"hello"') == Ref(name="hello")

    def test_bool_true(self):
        assert parse_expr("True") == Literal(value=True)

    def test_bool_false(self):
        assert parse_expr("False") == Literal(value=False)

    def test_none(self):
        assert parse_expr("None") == Literal(value=None)

    @pytest.mark.parametrize("spelling", ["NULL", "null", "Null"])
    def test_sql_null(self, spelling):
        assert parse_expr(spelling) == Literal(value=None)

    def test_sql_null_in_case_measure(self):
        result = parse_expr("max(CASE WHEN amount > 10 THEN amount ELSE NULL END)")
        assert isinstance(result, AggCall)
        assert isinstance(result.source, ScalarCall)
        assert result.source.args[2] == Literal(value=None)


# ---------------------------------------------------------------------------
# Aggregations
# ---------------------------------------------------------------------------


class TestAggregations:
    def test_local_aggregation(self):
        assert parse_expr("sum(revenue)") == AggCall(
            source=Ref(name="revenue"), agg="sum",
        )

    def test_cross_model_aggregation(self):
        assert parse_expr("sum(customers.revenue)") == AggCall(
            source=DottedRef(parts=("customers", "revenue")), agg="sum",
        )

    def test_star_count(self):
        assert parse_expr("count(*)") == AggCall(
            source=StarSource(), agg="count",
        )

    def test_count_distinct(self):
        assert parse_expr("count_distinct(customer_id)") == AggCall(
            source=Ref(name="customer_id"), agg="count_distinct",
        )

    def test_aggregation_with_positional_arg(self):
        result = parse_expr("last(revenue, ordered_at)")
        assert isinstance(result, AggCall)
        assert result.source == Ref(name="revenue")
        assert result.agg == "last"
        assert result.args == (Ref(name="ordered_at"),)
        assert result.kwargs == ()

    def test_aggregation_with_kwarg(self):
        # price:weighted_avg(weight=quantity) — `weight` is a declared parameter, so binding makes it a keyword.
        result = parse_expr("weighted_avg(price, weight=quantity)")
        assert isinstance(result, AggCall)
        assert result.source == Ref(name="price")
        assert result.agg == "weighted_avg"
        _assert_arguments(result, "'weight'", "'quantity'", count=1)
        bound = _bound("weighted_avg(price, weight=quantity)")
        assert isinstance(bound, AggregateKey)
        assert bound.kwargs == (("weight", FieldKey(path=(), leaf="quantity")),)

    def test_aggregation_with_numeric_kwarg(self):
        result = parse_expr("percentile(revenue, p=0.5)")
        assert isinstance(result, AggCall)
        _assert_arguments(result, "'p'", "Decimal('0.5')", count=1)
        bound = _bound("percentile(revenue, p=0.5)")
        assert isinstance(bound, AggregateKey)
        assert bound.kwargs == (("p", Decimal("0.5")),)


# ---------------------------------------------------------------------------
# Transforms
# ---------------------------------------------------------------------------


class TestTransforms:
    def test_cumsum(self):
        result = parse_expr("cumsum(sum(revenue))")
        assert isinstance(result, TransformCall)
        assert result.op == "cumsum"
        assert result.input == AggCall(source=Ref(name="revenue"), agg="sum")
        assert result.args == ()
        assert result.kwargs == ()

    def test_rank(self):
        result = parse_expr("rank(sum(revenue), direction='desc')")
        assert isinstance(result, TransformCall)
        assert result.op == "rank"

    def test_change_with_partition_by(self):
        # The argument survives parsing; whether it is a keyword is decided at binding.
        result = parse_expr("change(sum(revenue), partition_by=region)")
        assert isinstance(result, TransformCall)
        assert result.op == "change"
        assert result.input == AggCall(source=Ref(name="revenue"), agg="sum")
        _assert_arguments(result, "'partition_by'", "'region'", count=1)

    def test_nested_transform(self):
        # change(cumsum(revenue:sum))
        result = parse_expr("change(cumsum(sum(revenue)))")
        assert isinstance(result, TransformCall)
        assert result.op == "change"
        assert isinstance(result.input, TransformCall)
        assert result.input.op == "cumsum"

    def test_ntile_with_n(self):
        # ntile(revenue:sum, n=4)
        result = parse_expr("ntile(sum(revenue), n=4)")
        assert isinstance(result, TransformCall)
        assert result.op == "ntile"
        _assert_arguments(result, "'n'", "Decimal('4')", count=1)
        bound = _bound("ntile(sum(revenue), n=4)")
        assert isinstance(bound, TransformKey)
        assert bound.kwargs == (("n", Decimal(4)),)

    def test_first_transform(self):
        # One AggCall; dispatches to the transform at bind.
        result = parse_expr("first(sum(revenue))")
        assert result == AggCall(
            source=AggCall(source=Ref(name="revenue"), agg="sum"), agg="first",
        )

    def test_last_transform(self):
        # One AggCall; dispatches to the transform at bind.
        result = parse_expr("last(sum(revenue))")
        assert result == AggCall(
            source=AggCall(source=Ref(name="revenue"), agg="sum"), agg="last",
        )

    # -- Backfills from the deleted TestFormulaParser -----------------------
    # The legacy free-function parser asserted these shapes on its own AST
    # node types (TransformField.args / .kwargs). The typed parser is the
    # only parser now, so the same guarantees are pinned here.

    @pytest.mark.parametrize(
        "op", ["percent_rank", "dense_rank", "change_pct", "consecutive_periods"],
    )
    def test_transform_op_recognised(self, op):
        # Every documented transform name parses as a TransformCall rather
        # than falling through to the unknown-function rejection.
        result = parse_expr(f"{op}(sum(revenue))")
        assert isinstance(result, TransformCall)
        assert result.op == op

    def test_time_shift_positional_periods(self):
        # time_shift(x, -1) — the row-based form; `periods` is positional in
        # the documented DSL surface and stays a positional arg at parse time
        # (the binder maps it onto the `periods` kwarg).
        result = parse_expr("time_shift(sum(revenue), -1)")
        assert isinstance(result, TransformCall)
        assert result.op == "time_shift"
        assert result.input == AggCall(source=Ref(name="revenue"), agg="sum")
        assert result.args == (
            UnaryOp(op="-", operand=Literal(value=Decimal(1))),
        )

    def test_time_shift_positional_periods_and_granularity(self):
        # time_shift(x, -1, 'year') — the calendar-based form; both
        # positionals survive parsing in order.
        result = parse_expr("time_shift(sum(revenue), -1, 'year')")
        assert isinstance(result, TransformCall)
        assert result.op == "time_shift"
        assert result.args == (
            UnaryOp(op="-", operand=Literal(value=Decimal(1))),
            Literal(value="year"),
        )

    def test_transform_over_arithmetic_input(self):
        # cumsum(revenue:sum / *:count) — a transform whose INPUT is
        # arithmetic (the mirror of test_transform_inside_arithmetic).
        result = parse_expr("cumsum(sum(revenue) / count(*))")
        assert isinstance(result, TransformCall)
        assert result.op == "cumsum"
        assert isinstance(result.input, Arith)
        assert result.input.op == "/"

    def test_rank_partition_by_dotted_path(self):
        # partition_by may name a joined field via a dotted path.
        text = "rank(sum(revenue), partition_by=customers.region, direction='desc')"
        result = parse_expr(text)
        assert isinstance(result, TransformCall)
        _assert_arguments(result, "'partition_by'", "'customers'", "'region'", "'direction'", "'desc'", count=2)
        bound = _bound(text)
        assert isinstance(bound, TransformKey)
        assert bound.partition_keys == Grain.of([FieldKey(path=("customers",), leaf="region")])
        assert bound.kwargs == ()
        assert bound.descending == (True,)

    def test_triple_nested_transforms(self):
        # last(change(cumsum(revenue:sum))) — three levels deep.
        result = parse_expr("last(change(cumsum(sum(revenue))))")
        assert isinstance(result, AggCall)
        assert result.agg == "last"
        assert isinstance(result.source, TransformCall)
        assert result.source.op == "change"
        assert isinstance(result.source.input, TransformCall)
        assert result.source.input.op == "cumsum"
        assert result.source.input.input == AggCall(
            source=Ref(name="revenue"), agg="sum",
        )


# ---------------------------------------------------------------------------
# Scalar functions (closed allowlist)
# ---------------------------------------------------------------------------


class TestScalarFunctions:
    def test_lower(self):
        result = parse_expr("lower(name)")
        assert isinstance(result, ScalarCall)
        assert result.name == "lower"
        assert result.args == (Ref(name="name"),)

    def test_scalar_names_are_case_insensitive(self):
        """SQL function names are case-insensitive, and users write
        ``COALESCE(x, 0)`` as readily as the lower-case form. The legacy
        parser lowercased before its allowlist lookup; matching exactly
        rejected every SQL-cased expression (regression fix).
        """
        for spelling in ("COALESCE", "Coalesce", "coalesce"):
            result = parse_expr(f"{spelling}(revenue, 0)")
            assert isinstance(result, ScalarCall)
            # Normalised, so the spellings intern to ONE key rather than
            # several slots computing the same value.
            assert result.name == "coalesce"

    def test_uppercase_scalar_in_filter(self):
        result = parse_expr("ROUND(revenue, 2) > 5")
        assert isinstance(result, Cmp)
        assert isinstance(result.left, ScalarCall)
        assert result.left.name == "round"

    def test_coalesce(self):
        result = parse_expr("coalesce(revenue, 0)")
        assert isinstance(result, ScalarCall)
        assert result.name == "coalesce"
        assert result.args == (Ref(name="revenue"), Literal(value=Decimal(0)))

    def test_nested_scalar_call(self):
        result = parse_expr("lower(coalesce(name, 'unknown'))")
        assert isinstance(result, ScalarCall)
        assert result.name == "lower"
        inner = result.args[0]
        assert isinstance(inner, ScalarCall)
        assert inner.name == "coalesce"
        assert inner.args == (Ref(name="name"), Literal(value="unknown"))

    def test_scalar_call_wrapping_aggregate(self):
        # nullif(revenue:max, 0) — scalar function over an aggregate.
        result = parse_expr("nullif(max(revenue), 0)")
        assert isinstance(result, ScalarCall)
        assert result.name == "nullif"
        assert result.args[0] == AggCall(source=Ref(name="revenue"), agg="max")

    def test_like(self):
        # ``like(value, pattern)`` is the Mode-B form for the SQL LIKE
        # operator; it parses as a 2-arg scalar call.
        result = parse_expr("like(name, '%x%')")
        assert isinstance(result, ScalarCall)
        assert result.name == "like"
        assert result.args == (Ref(name="name"), Literal(value="%x%"))

    def test_scalar_over_arithmetic_of_aggregates(self):
        # Backfill from the deleted
        # TestUnifiedScalarPassthrough::test_cto_repro_coalesce_nullif_arithmetic
        # — the motivating Cube-translation shape
        # ``COALESCE(((SUM(a)/NULLIF(SUM(b),0)) - 1), -999999)``. Scalars must
        # nest over arithmetic over aggregates without losing either aggregate.
        result = parse_expr("coalesce((sum(a) / nullif(sum(b), 0)) - 1, -999999)")
        assert isinstance(result, ScalarCall)
        assert result.name == "coalesce"
        outer_arith = result.args[0]
        assert isinstance(outer_arith, Arith)
        assert outer_arith.op == "-"
        ratio = outer_arith.left
        assert isinstance(ratio, Arith)
        assert ratio.op == "/"
        assert ratio.left == AggCall(source=Ref(name="a"), agg="sum")
        inner_nullif = ratio.right
        assert isinstance(inner_nullif, ScalarCall)
        assert inner_nullif.name == "nullif"
        assert inner_nullif.args[0] == AggCall(source=Ref(name="b"), agg="sum")


# ---------------------------------------------------------------------------
# Arithmetic / comparison / boolean / unary
# ---------------------------------------------------------------------------


class TestOperators:
    def test_add(self):
        result = parse_expr("sum(revenue) + 1")
        assert isinstance(result, Arith)
        assert result.op == "+"
        assert result.left == AggCall(source=Ref(name="revenue"), agg="sum")
        assert result.right == Literal(value=Decimal(1))

    def test_divide_two_aggregates(self):
        # revenue:sum / *:count → the AOV expression.
        result = parse_expr("sum(revenue) / count(*)")
        assert isinstance(result, Arith)
        assert result.op == "/"
        assert isinstance(result.left, AggCall)
        assert isinstance(result.right, AggCall)
        assert result.right.source == StarSource()

    def test_subtract(self):
        result = parse_expr("sum(revenue) - sum(cost)")
        assert isinstance(result, Arith)
        assert result.op == "-"

    def test_multiply(self):
        result = parse_expr("amount * 2")
        assert isinstance(result, Arith)
        assert result.op == "*"

    def test_parens_dont_change_tree(self):
        # (revenue:sum) is still an AggCall — parens just group.
        result = parse_expr("(sum(revenue))")
        assert result == AggCall(source=Ref(name="revenue"), agg="sum")

    def test_comparison_lt(self):
        result = parse_expr("sum(revenue) < 100")
        assert isinstance(result, Cmp)
        assert result.op == "<"

    def test_comparison_le(self):
        result = parse_expr("sum(revenue) <= 100")
        assert isinstance(result, Cmp)
        assert result.op == "<="

    def test_comparison_gt(self):
        result = parse_expr("sum(revenue) > 100")
        assert isinstance(result, Cmp)
        assert result.op == ">"

    def test_comparison_ge(self):
        result = parse_expr("sum(revenue) >= 100")
        assert isinstance(result, Cmp)
        assert result.op == ">="

    def test_comparison_ne(self):
        result = parse_expr("status != 'cancelled'")
        assert isinstance(result, Cmp)
        assert result.op == "!="

    def test_comparison_eq(self):
        # Python AST uses `==`; SLayer DSL allows that and we normalise.
        result = parse_expr("status == 'paid'")
        assert isinstance(result, Cmp)
        assert result.op == "=="

    def test_bool_and(self):
        result = parse_expr("x > 1 and y < 10")
        assert isinstance(result, BoolOp)
        assert result.op == "and"
        assert len(result.operands) == 2
        # Verify inner Cmps have the right operators.
        ops = {op.op for op in result.operands if isinstance(op, Cmp)}
        assert ops == {">", "<"}

    def test_bool_or(self):
        result = parse_expr("x > 1 or y < 10")
        assert isinstance(result, BoolOp)
        assert result.op == "or"

    def test_bool_and_multi_operand(self):
        # Python AST flattens `a and b and c` into one BoolOp(and, [a,b,c]).
        result = parse_expr("a > 1 and b > 2 and c > 3")
        assert isinstance(result, BoolOp)
        assert result.op == "and"
        assert len(result.operands) == 3

    def test_bool_or_multi_operand(self):
        result = parse_expr("a > 1 or b > 2 or c > 3")
        assert isinstance(result, BoolOp)
        assert result.op == "or"
        assert len(result.operands) == 3

    def test_unary_minus(self):
        result = parse_expr("-revenue")
        assert isinstance(result, UnaryOp)
        assert result.op == "-"
        assert result.operand == Ref(name="revenue")

    def test_unary_plus(self):
        # Python AST has UAdd for `+x`. Either accept as UnaryOp("+") or
        # collapse to the operand. We require: same as operand (collapsed).
        result = parse_expr("+revenue")
        # `+x` is semantically a no-op; either UnaryOp("+") or Ref is fine.
        assert isinstance(result, (UnaryOp, Ref))
        if isinstance(result, UnaryOp):
            assert result.op == "+"

    def test_unary_not(self):
        result = parse_expr("not x")
        assert isinstance(result, UnaryOp)
        assert result.op == "not"


# ---------------------------------------------------------------------------
# Rejection cases
# ---------------------------------------------------------------------------


class TestRejection:
    def test_unknown_function_defers_to_binding(self):
        # An unknown name over an aggregatable first argument is an AggCall candidate; with none it raises.
        assert parse_expr("random_func(revenue)") == AggCall(source=Ref(name="revenue"), agg="random_func")
        with pytest.raises(UnknownFunctionError):
            _bound("random_func(p=1)")

    def test_raw_over_clause_parses_as_a_window(self):
        assert parse_expr("sum(x) OVER (PARTITION BY region)") == WindowCall(
            function=AggCall(source=Ref(name="x"), agg="sum"), partition=(Ref(name="region"),))

    def test_raw_over_case_insensitive_parses_as_a_window(self):
        assert parse_expr("count(*) over ()") == WindowCall(function=AggCall(source=StarSource(), agg="count"))

    def test_empty_input_raises(self):
        with pytest.raises(ValueError):
            parse_expr("")

    def test_syntax_error_raises(self):
        with pytest.raises(ValueError):
            parse_expr("sum(revenue) +")

    def test_transform_with_no_arguments_raises(self):
        # Backfill from the deleted
        # TestFormulaParser::test_no_args_raises — a transform needs the value
        # to transform.
        with pytest.raises(ValueError, match="at least one positional"):
            parse_expr("cumsum()")

    def test_unknown_function_inside_arithmetic_raises(self):
        # The allowlist holds at every depth; a transform operand cannot be a custom-aggregation candidate.
        with pytest.raises(UnknownFunctionError):
            parse_expr("sum(revenue) + magic_fn(cumsum(other))")

    def test_double_underscore_in_ref_now_parses(self):
        # The parser no longer rejects `__` in identifiers —
        # binding legality is the binder's concern, not the parser's.
        assert parse_expr("customers__regions.name") is not None

    def test_double_underscore_in_bare_ref_now_parses(self):
        assert parse_expr("foo__bar") is not None

    def test_double_underscore_inside_dotted_part_now_parses(self):
        assert parse_expr("customers.foo__bar") is not None

    def test_slayer_prefix_parses_as_an_identifier(self):
        assert parse_expr("__slayer_agg_0__") is not None

    def test_chained_comparison_rejected(self):
        # `1 < x < 10` in Python is a chained comparison — DSL rejects
        # to keep `Cmp.op` single-valued. Users split as
        # `1 < x and x < 10`.
        with pytest.raises(ValueError, match="chain|chained|single"):
            parse_expr("1 < x < 10")

    def test_equals_inside_scalar_call_is_comparison(self):
        assert parse_expr("lower(name='x')") == ScalarCall(
            name="lower", args=(Cmp(op="==", left=Ref(name="name"), right=Literal(value="x")),),
        )

    def test_colon_inside_string_literal_preserved(self):
        # The string literal is data, not syntax.
        result = parse_expr("status == 'revenue:sum'")
        assert isinstance(result, Cmp)
        assert result.op == "=="
        assert result.right == Literal(value="revenue:sum")

    def test_dunder_inside_string_literal_allowed(self):
        # `__` inside a string literal is data, not an identifier.
        result = parse_expr("status == 'foo__bar'")
        assert isinstance(result, Cmp)
        assert result.right == Literal(value="foo__bar")


# ---------------------------------------------------------------------------
# Combination smoke tests
# ---------------------------------------------------------------------------


class TestCombinations:
    def test_transform_inside_arithmetic(self):
        # cumsum(revenue:sum) / *:count
        result = parse_expr("cumsum(sum(revenue)) / count(*)")
        assert isinstance(result, Arith)
        assert result.op == "/"
        assert isinstance(result.left, TransformCall)
        assert isinstance(result.right, AggCall)

    def test_complex_filter_predicate(self):
        # (revenue:sum > 100) and (status == 'paid')
        result = parse_expr("(sum(revenue) > 100) and (status == 'paid')")
        assert isinstance(result, BoolOp)
        assert result.op == "and"
        assert len(result.operands) == 2

    def test_change_filter(self):
        # change(revenue:sum) > 0 — desugar handled later by lowering, not parser.
        result = parse_expr("change(sum(revenue)) > 0")
        assert isinstance(result, Cmp)
        assert result.op == ">"
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "change"

    def test_consecutive_periods_predicate_then_compared(self):
        # Backfill from the deleted TestFormulaParser tests
        # test_consecutive_periods_predicate / _comparison:
        # ``consecutive_periods(sum(revenue) > 0) >= 3`` — a predicate INSIDE
        # the transform and a comparison OUTSIDE it in one expression.
        result = parse_expr("consecutive_periods(sum(revenue) > 0) >= 3")
        assert isinstance(result, Cmp)
        assert result.op == ">="
        assert result.right == Literal(value=Decimal(3))
        transform = result.left
        assert isinstance(transform, TransformCall)
        assert transform.op == "consecutive_periods"
        inner = transform.input
        assert isinstance(inner, Cmp)
        assert inner.op == ">"
        assert inner.left == AggCall(source=Ref(name="revenue"), agg="sum")
        assert inner.right == Literal(value=Decimal(0))


# ---------------------------------------------------------------------------
# Filter-operator normalization (parse_expr)
# ---------------------------------------------------------------------------


class TestFilterOperatorNormalization:
    """``parse_expr`` accepts SQL operator spellings (``=`` for
    equality, ``AND`` / ``IS`` / ``NULL`` ...) on top of the Python DSL."""

    def test_sql_equality_normalised(self):
        result = parse_expr("status = 'paid'")
        assert isinstance(result, Cmp)
        assert result.op == "=="
        assert result.right == Literal(value="paid")

    def test_transform_no_kwargs_in_filter(self):
        # The no-kwargs top-N form is unaffected by the operator rewrite.
        result = parse_expr("dense_rank(sum(revenue), direction='desc') <= 5")
        assert isinstance(result, Cmp)
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "dense_rank"

    def test_sql_concat_pipe_pipe_normalised(self):
        # SQL ``||`` concat operator → a ``concat(...)`` ScalarCall (the
        # normalizer rewrites ``||`` → ``|``, then ``_convert`` desugars the
        # BitOr to concat). ``|`` binds tighter than ``==`` just as ``||``
        # binds tighter than ``=`` in SQL.
        result = parse_expr("status || status = 'foo'")
        assert isinstance(result, Cmp)
        assert result.op == "=="
        assert isinstance(result.left, ScalarCall)
        assert result.left.name == "concat"
        assert result.left.args == (Ref(name="status"), Ref(name="status"))
        assert result.right == Literal(value="foo")

    def test_sql_like_operator_normalised(self):
        # A SQL ``LIKE`` operator (e.g. from the pg-facade WHERE
        # translation) normalises to the ``like(col, pattern)`` scalar the DSL
        # already emits as SQL LIKE.
        result = parse_expr("name LIKE 'do%'")
        assert isinstance(result, ScalarCall)
        assert result.name == "like"
        assert result.args == (Ref(name="name"), Literal(value="do%"))

    def test_sql_not_like_operator_normalised(self):
        result = parse_expr("name NOT LIKE 'x%'")
        assert isinstance(result, UnaryOp)
        assert result.op == "not"
        assert isinstance(result.operand, ScalarCall)
        assert result.operand.name == "like"
        assert result.operand.args == (Ref(name="name"), Literal(value="x%"))

    def test_sql_like_dotted_and_comma_pattern(self):
        # Dotted LHS (joined field) + a pattern that contains a comma (the
        # categorical-comma metabase repro) must both round-trip.
        result = parse_expr("customers.name LIKE '%,%'")
        assert isinstance(result, ScalarCall)
        assert result.name == "like"
        assert result.args == (
            DottedRef(parts=("customers", "name")), Literal(value="%,%"),
        )

    def test_like_word_inside_string_literal_not_rewritten(self):
        # The ``like`` inside a string literal is NOT a LIKE operator: the value
        # stays a literal, the LHS a field reference.
        result = parse_expr("name == 'a like b'")
        assert isinstance(result, Cmp)
        assert result.op == "=="
        assert result.left == Ref(name="name")
        assert result.right == Literal(value="a like b")

    def test_transform_kwarg_preserved_in_filter(self):
        # `n=4` survives the filter's operator normalisation and binds as the keyword `n`.
        result = parse_expr("ntile(sum(revenue), n=4) <= 1")
        assert isinstance(result, Cmp)
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "ntile"
        _assert_arguments(result.left, "'n'", "Decimal('4')", count=1)
        bound = _bound_filter("ntile(sum(revenue), n=4) <= 1")
        assert isinstance(bound, ArithmeticKey)
        ntile = bound.operands[0]
        assert isinstance(ntile, TransformKey)
        assert ntile.kwargs == (("n", Decimal(4)),)

    def test_rank_partition_by_kwarg_preserved_in_filter(self):
        # Both arguments survive the operator rewrite; binding makes them keywords.
        text = "rank(sum(revenue), partition_by=region, direction='desc') <= 1"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        assert result.op == "<="
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "rank"
        _assert_arguments(result.left, "'partition_by'", "'region'", "'direction'", "'desc'", count=2)
        assert result.right == Literal(value=Decimal(1))
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        rank = bound.operands[0]
        assert isinstance(rank, TransformKey)
        assert rank.partition_keys == Grain.of([FieldKey(path=(), leaf="region")])
        assert rank.kwargs == ()
        assert rank.descending == (True,)

    def test_rank_partition_by_list_kwarg_preserved_in_filter(self):
        # List-form partition_by survives and binds to both fields.
        text = "rank(sum(revenue), partition_by=[region, channel], direction='desc') <= 1"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "rank"
        _assert_arguments(
            result.left, "'partition_by'", "'region'", "'channel'", "'direction'", "'desc'", count=2,
        )
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        rank = bound.operands[0]
        assert isinstance(rank, TransformKey)
        assert rank.partition_keys == Grain.of(
            [FieldKey(path=(), leaf="region"), FieldKey(path=(), leaf="channel")],
        )
        assert rank.kwargs == ()
        assert rank.descending == (True,)

    # -- Aggregation args/kwargs INSIDE a filter transform ------------------
    # Backfilled from the legacy ``TestExtractFilterTransforms`` (which tested
    # ``enrichment.extract_filter_transforms``, deleted with the legacy stack).
    # Legacy extracted the inline transform to a hidden field by rebuilding its
    # expression TEXT, so the risk was losing an argument in that round-trip. The
    # typed parser keeps structure all the way through, so the equivalent
    # guarantee is that every arg/kwarg survives parsing as a typed node.

    def test_filter_transform_preserves_aggregation_positional_arg(self):
        # The first/last ranking-time positional arg survives on the inner AggCall.
        result = parse_expr("change(last(revenue, ordered_at)) > 0")
        assert isinstance(result, Cmp)
        inner = result.left
        assert isinstance(inner, TransformCall)
        assert inner.op == "change"
        agg = inner.input
        assert isinstance(agg, AggCall)
        assert agg.agg == "last"
        assert agg.args == (Ref(name="ordered_at"),)

    def test_filter_transform_preserves_aggregation_kwarg(self):
        # change(price:weighted_avg(weight=quantity)) > 0 — the aggregation's
        # own keyword must survive, distinct from the transform's arguments.
        text = "change(weighted_avg(price, weight=quantity)) > 0"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        inner = result.left
        assert isinstance(inner, TransformCall)
        _assert_arguments(inner, count=0)
        agg = inner.input
        assert isinstance(agg, AggCall)
        assert agg.agg == "weighted_avg"
        _assert_arguments(agg, "'weight'", "'quantity'", count=1)
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        change = bound.operands[0]
        assert isinstance(change, TransformKey)
        assert change.kwargs == ()
        assert isinstance(change.input, AggregateKey)
        assert change.input.kwargs == (("weight", FieldKey(path=(), leaf="quantity")),)

    def test_filter_transform_preserves_mixed_agg_args_and_kwargs(self):
        # change(price:weighted_avg(col1, weight=quantity)) > 0 — positional
        # and `name = value` arguments on the same aggregation, both preserved in order.
        result = parse_expr(
            "change(weighted_avg(price, col1, weight=quantity)) > 0"
        )
        assert isinstance(result, Cmp)
        inner = result.left
        assert isinstance(inner, TransformCall)
        agg = inner.input
        assert isinstance(agg, AggCall)
        assert agg.args[0] == Ref(name="col1")
        _assert_arguments(agg, "'col1'", "'weight'", "'quantity'", count=2)

    def test_filter_ntile_preserves_both_n_and_partition_by(self):
        # Dropping partition_by would rank globally; dropping n would fail to bind.
        text = "ntile(sum(revenue), n=4, partition_by=cohort) <= 1"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        inner = result.left
        assert isinstance(inner, TransformCall)
        assert inner.op == "ntile"
        _assert_arguments(inner, "'n'", "Decimal('4')", "'partition_by'", "'cohort'", count=2)
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        ntile = bound.operands[0]
        assert isinstance(ntile, TransformKey)
        assert ntile.kwargs == (("n", Decimal(4)),)
        assert ntile.partition_keys == Grain.of([FieldKey(path=(), leaf="cohort")])

    def test_grouping_paren_equality_still_rewritten(self):
        # Regression guard: a `=` inside a *grouping* paren (not a
        # call) must still be rewritten to `==`. The kwarg-preservation rule
        # keys off CALL-paren classification, not bare paren depth.
        result = parse_expr("(status = 'x' or amount = 5)")
        assert isinstance(result, BoolOp)
        assert result.op == "or"
        assert len(result.operands) == 2
        left, right = result.operands
        assert isinstance(left, Cmp)
        assert left.op == "=="
        assert left.left == Ref(name="status")
        assert left.right == Literal(value="x")
        assert isinstance(right, Cmp)
        assert right.op == "=="
        assert right.left == Ref(name="amount")
        assert right.right == Literal(value=Decimal(5))

    def test_mixed_transform_kwarg_and_top_level_equality(self):
        # A keyword `=` inside a call and a top-level SQL equality are classified independently.
        text = "ntile(sum(revenue), n=4) <= 1 and status = 'paid'"
        result = parse_expr(text)
        assert isinstance(result, BoolOp)
        assert result.op == "and"
        assert len(result.operands) == 2
        left, right = result.operands
        assert isinstance(left, Cmp)
        assert left.op == "<="
        assert isinstance(left.left, TransformCall)
        assert left.left.op == "ntile"
        _assert_arguments(left.left, "'n'", "Decimal('4')", count=1)
        assert isinstance(right, Cmp)
        assert right.op == "=="
        assert right.left == Ref(name="status")
        assert right.right == Literal(value="paid")
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        bound_left, bound_right = bound.operands
        assert isinstance(bound_left, ArithmeticKey)
        ntile = bound_left.operands[0]
        assert isinstance(ntile, TransformKey)
        assert ntile.kwargs == (("n", Decimal(4)),)
        assert bound_right == ArithmeticKey(
            op="==", operands=(FieldKey(path=(), leaf="status"), LiteralKey(value="paid")),
        )

    def test_equality_inside_string_literal_untouched(self):
        # Literal-awareness: the `=` inside the string literal
        # `'a=b'` must not be touched by the scanner; only the outer SQL
        # equality is rewritten.
        result = parse_expr("status = 'a=b'")
        assert isinstance(result, Cmp)
        assert result.op == "=="
        assert result.left == Ref(name="status")
        assert result.right == Literal(value="a=b")

    def test_comparison_inside_scalar_call_preserved(self):
        # The SCALAR_FUNCTIONS narrowing keeps the historical
        # behavior of `coalesce(status = 'paid', False)` — the `=` inside
        # a scalar call is a SQL comparison, not a kwarg (scalars reject
        # kwargs per architecture). Without the narrowing, the kwarg-
        # preservation rule would re-read `status='paid'` as a kwarg and
        # the binder would reject it.
        result = parse_expr("coalesce(status = 'paid', False)")
        assert isinstance(result, ScalarCall)
        assert result.name == "coalesce"
        assert len(result.args) == 2
        first, second = result.args
        assert isinstance(first, Cmp)
        assert first.op == "=="
        assert first.left == Ref(name="status")
        assert first.right == Literal(value="paid")
        assert second == Literal(value=False)

    def test_colon_agg_kwarg_preserved_in_filter(self):
        # `p=0.5` survives the filter's operator rewrite and binds as percentile's keyword `p`.
        text = "percentile(revenue, p=0.5) > 100"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        assert result.op == ">"
        assert isinstance(result.left, AggCall)
        assert result.left.source == Ref(name="revenue")
        assert result.left.agg == "percentile"
        _assert_arguments(result.left, "'p'", "Decimal('0.5')", count=1)
        assert result.right == Literal(value=Decimal(100))
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        percentile = bound.operands[0]
        assert isinstance(percentile, AggregateKey)
        assert percentile.args == ()
        assert percentile.kwargs == (("p", Decimal("0.5")),)

    def test_transform_kwarg_with_whitespace_around_equals_preserved(self):
        # Whitespace around `=` does not change classification.
        text = "ntile(sum(revenue), n = 4) <= 1"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "ntile"
        _assert_arguments(result.left, "'n'", "Decimal('4')", count=1)
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        ntile = bound.operands[0]
        assert isinstance(ntile, TransformKey)
        assert ntile.args == ()
        assert ntile.kwargs == (("n", Decimal(4)),)

    def test_not_paren_is_grouping_not_call(self):
        # Codex review: the lowercased keyword `not` is not an
        # identifier, so the `(` after it must classify as GROUPING (not
        # CALL). The `=` inside is therefore a SQL comparison and gets
        # rewritten to `==`. Python's `not(x)` is UnaryOp(Not, x), not a
        # function call.
        result = parse_expr("not(status = 'paid')")
        assert isinstance(result, UnaryOp)
        assert result.op == "not"
        assert isinstance(result.operand, Cmp)
        assert result.operand.op == "=="
        assert result.operand.left == Ref(name="status")
        assert result.operand.right == Literal(value="paid")

    def test_nested_scalar_in_transform_with_kwarg(self):
        # rank's `partition_by=region` binds as a keyword; the `=` inside the scalar coalesce is a comparison.
        text = "rank(coalesce(status = 'paid', 0), partition_by=region, direction='desc') <= 1"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        assert result.op == "<="
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "rank"
        _assert_arguments(result.left, "'partition_by'", "'region'", "'direction'", "'desc'", count=2)
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        rank = bound.operands[0]
        assert isinstance(rank, TransformKey)
        assert rank.partition_keys == Grain.of([FieldKey(path=(), leaf="region")])
        assert rank.kwargs == ()
        assert rank.descending == (True,)
        assert rank.input == ScalarCallKey(name="coalesce", args=(
            ArithmeticKey(op="==", operands=(FieldKey(path=(), leaf="status"), LiteralKey(value="paid"))),
            LiteralKey(value=Decimal(0)),
        ))
        inner = result.left.input
        assert isinstance(inner, ScalarCall)
        assert inner.name == "coalesce"
        assert len(inner.args) == 2
        cmp_arg, zero = inner.args
        assert isinstance(cmp_arg, Cmp)
        assert cmp_arg.op == "=="
        assert cmp_arg.left == Ref(name="status")
        assert cmp_arg.right == Literal(value="paid")
        assert zero == Literal(value=Decimal(0))

    def test_string_literal_with_parens_commas_equals_does_not_corrupt_stack(self):
        # A string literal holding `)`, `,` and `=` does not perturb classification of `n=4` or the equality.
        text = "ntile(sum(revenue), n=4) <= 1 and status = '),='"
        result = parse_expr(text)
        assert isinstance(result, BoolOp)
        assert result.op == "and"
        left, right = result.operands
        assert isinstance(left, Cmp)
        assert left.op == "<="
        assert isinstance(left.left, TransformCall)
        assert left.left.op == "ntile"
        _assert_arguments(left.left, "'n'", "Decimal('4')", count=1)
        assert isinstance(right, Cmp)
        assert right.op == "=="
        assert right.left == Ref(name="status")
        assert right.right == Literal(value="),=")
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        bound_left = bound.operands[0]
        assert isinstance(bound_left, ArithmeticKey)
        ntile = bound_left.operands[0]
        assert isinstance(ntile, TransformKey)
        assert ntile.kwargs == (("n", Decimal(4)),)

    def test_colon_agg_with_ambiguous_name_preserves_its_argument_in_filter(self):
        # The colon makes `first` an aggregation; `order = created_at` stays its one argument (keyword or comparison
        # is decided at binding).
        result = parse_expr("first(revenue, order=created_at) > 0")
        assert isinstance(result, Cmp)
        assert result.op == ">"
        assert isinstance(result.left, AggCall)
        assert result.left.source == Ref(name="revenue")
        assert result.left.agg == "first"
        assert len(result.left.args) + len(result.left.kwargs) == 1
        written = repr((result.left.args, result.left.kwargs))
        assert "'order'" in written
        assert "'created_at'" in written
        assert result.right == Literal(value=Decimal(0))

    def test_transform_bare_ref_equality_predicate_preserved(self):
        # `status` is no parameter of consecutive_periods, so `status = 'paid'` binds as its predicate.
        text = "consecutive_periods(status = 'paid') >= 2"
        result = parse_expr(text)
        assert isinstance(result, Cmp)
        assert result.op == ">="
        assert isinstance(result.left, TransformCall)
        assert result.left.op == "consecutive_periods"
        written = repr((result.left.input, result.left.args, result.left.kwargs))
        assert -1 < written.find("'status'") < written.find("'paid'"), written
        assert result.right == Literal(value=Decimal(2))
        bound = _bound_filter(text)
        assert isinstance(bound, ArithmeticKey)
        streak = bound.operands[0]
        assert isinstance(streak, TransformKey)
        assert streak.kwargs == ()
        assert streak.input == ArithmeticKey(
            op="==", operands=(FieldKey(path=(), leaf="status"), LiteralKey(value="paid")),
        )
        assert bound.operands[1] == LiteralKey(value=Decimal(2))

    def test_comparison_inside_ifnull_scalar_call_preserved(self):
        # Codex review: the SCALAR_FUNCTIONS narrowing must
        # apply to every scalar in the allowlist, not just `coalesce`.
        # `ifnull` (also a null-handling scalar) gets the same treatment.
        result = parse_expr("ifnull(status = 'paid', False)")
        assert isinstance(result, ScalarCall)
        assert result.name == "ifnull"
        assert len(result.args) == 2
        first, second = result.args
        assert isinstance(first, Cmp)
        assert first.op == "=="
        assert first.left == Ref(name="status")
        assert first.right == Literal(value="paid")
        assert second == Literal(value=False)


# ---------------------------------------------------------------------------
# Relative partitions and fills (spec: queries/partitioned-aggregates › A relative partition_by is the context grain
# with keys added or removed, › A filled inner level crosses its fill set with the other keys' tuples)
# ---------------------------------------------------------------------------
def _nodes(text: str, kind: str) -> list:
    return [n for n in syntax.walk_parsed(parse_expr(text)) if type(n).__name__ == kind]


def _no_call_named(text: str, *names: str) -> bool:
    return not any(isinstance(n, AggCall) and n.agg in names for n in syntax.walk_parsed(parse_expr(text)))


class TestRelativePartitionParse:
    @pytest.mark.parametrize(("text", "op"), [
        ("sum(x, partition_by=plus(a, b.c))", "plus"),
        ("sum(x, partition_by=except(a, b.c))", "except"),
        ("rank(sum(x), partition_by=except(a, b.c), direction='desc')", "except"),
    ])
    def test_a_relative_partition_value_is_its_own_node(self, text: str, op: str) -> None:
        (rel,) = _nodes(text, "RelativeGrain")
        assert isinstance(rel, syntax.RelativeGrain)
        assert rel.op == op
        assert rel.keys == (Ref(name="a"), parse_expr("b.c"))
        assert _no_call_named(text, "plus", "except")

    def test_a_fill_inside_a_relative_value(self) -> None:
        text = "avg(sum(x, partition_by=plus(fill(a, c.d))))"
        (rel,) = _nodes(text, "RelativeGrain")
        (fill,) = rel.keys
        assert isinstance(fill, syntax.FillKey)
        assert (fill.key, fill.values) == (Ref(name="a"), parse_expr("c.d"))
        assert _no_call_named(text, "plus", "fill")

    def test_a_fill_inside_a_key_list(self) -> None:
        text = "avg(sum(x, partition_by=[m, fill(date_trunc('day', t), c.d)]))"
        (fill,) = _nodes(text, "FillKey")
        assert fill.values == parse_expr("c.d")
        assert _no_call_named(text, "fill")

    def test_partition_by_first_in_a_rank_call(self) -> None:
        text = "rank(partition_by=except(a), order_by=[desc(sum(x))])"
        (rel,) = _nodes(text, "RelativeGrain")
        assert rel.keys == (Ref(name="a"),)
        assert _no_call_named(text, "except")

    @pytest.mark.parametrize("text", [
        "sum(x, partition_by=plus((status = 'paid')))",
        "avg(sum(x, partition_by=plus(fill((status = 'paid'), c.d))))",
        "avg(sum(x, partition_by=plus(fill(a, (status = 'paid')))))",
    ])
    def test_a_comparison_key_survives_rendering(self, text: str) -> None:
        parsed = parse_expr(text)
        assert parse_expr(syntax.canonical_metric_text(parsed)) == parsed

    @pytest.mark.parametrize("text", ["plus(a)", "coalesce(plus(a), 0)", "sum(x, weight=plus(a))"])
    def test_other_positions_keep_todays_reading(self, text: str) -> None:
        assert not _nodes(text, "RelativeGrain")
        assert not _no_call_named(text, "plus")
