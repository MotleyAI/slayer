"""SqlDialect strategy base class: neutral AST defaults, or a typed refusal where only a database's own SQL will do."""

from __future__ import annotations

import contextlib
import functools
import hashlib
import math
import re
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from functools import lru_cache
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NoReturn, Optional, Self, TypeGuard, get_args
from collections.abc import Callable, Iterable, Mapping, Sequence

import sqlalchemy as sa
import sqlglot
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy.engine.url import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression
from sqlglot.dialects.dialect import Dialect as _SqlglotDialect
from sqlglot.errors import SqlglotError
from sqlglot.generator import _DISPATCH_CACHE, Generator as _SqlglotGenerator

from slayer.core.deprecation import outside_stacklevel, warn_deprecated
from slayer.core.enums import DataType, DatePart, StrEnum, SUB_DAY_GRANULARITIES, TimeGranularity, TypeKind, kind_of
from slayer.core.errors import (
    CastTypeError,
    ExplainUnsupportedError,
    IdentifierCollisionError,
    IdentifierLengthError,
    ServerVersionError,
    TimeZoneError,
    UnsupportedServerFunctionError,
    ArrayAggUnsupportedError,
    WindowFunctionError,
)
from slayer.core.granularity import CustomGranularity, Granularity, bucket_type, granularity_parts, nests_into
from slayer.core.json_path import JsonPath
from slayer.core.keys import CastTypeParts, ValueKey, WindowFrameSpec, WindowKey, cast_type_parts
from slayer.core.like_pattern import LikePattern
from slayer.core.regex_pattern import RegexPattern, RegexReplacement, parse_regex
from slayer.core.source_measures import MeasureRelation, MeasureRelationColumn, UnsupportedMeasureRelation
from slayer.core.minting import mint
from slayer.sql.column_sources import ColumnSource
from slayer.sql.dialects.clock_calls import ClockCall, generic_clock_call
from slayer.sql.minted_columns import identifiers_in
from slayer.sql.dialects.connection import (
    CHECKED_WITH_URL,
    CONNECTION_FIELDS,
    DEFAULT_CONNECT_TIMEOUT,
    OFFLINE_UNREAD_FIELDS,
    TIER2_CONNECTION_FIELDS,
    TLS_FIELDS,
    is_set,
    refusal,
    unread_field_warning,
)
from slayer.sql.dialects.patterns import RegexFlavour, emit_regex, emit_replacement, like_expression, like_text
from slayer.sql._identifier_fit import (
    MaskedSql,
    SqlLexis,
    fit_identifier,
    overlimit_in,
    quoted_in,
    substitute_in,
)
from slayer.sql.dialects.schema_names import listed_match, listing_has
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    ObjectListing,
    ReflectedColumn,
    ResultCellKind,
    ResultColumnType,
    SchemaLocation,
    TableKeys,
    TableLocation,
    all_of,
    best_effort,
    clean_comment,
    col,
    catalog_nullable,
    column_from_sa_type,
    column_from_type_string,
    eq_literal,
    unwrap_clickhouse_wrapper_str,
    fetch,
    inspector_column_names,
    is_untyped_sa_type,
    inspector_foreign_keys,
    inspector_object_names,
    inspector_unique_constraints,
    inspector_unique_indexes,
    keys_of_reads,
    recover,
    relation,
    result_cell_kind,
    result_column_type_of_name,
)
from slayer.sql.introduced_names import rename_introduced
from slayer.sql.naming_bijection import decode_alias, encode_alias
from slayer.sql.reserved_keywords import prequote_reserved_identifiers
from slayer.sql.root_scope import FragmentReference, fragment_references

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig


#: A raw database type of an array, map, tuple, struct or variant.
_COMPOUND_DB_TYPE = re.compile(r"\s*(Array|Map|Tuple|Nested|Struct|Variant|Dynamic)\b", re.IGNORECASE)

_GRANULARITY_TO_DATE_TRUNC = {
    TimeGranularity.SECOND: "second",
    TimeGranularity.MINUTE: "minute",
    TimeGranularity.HOUR: "hour",
    TimeGranularity.DAY: "day",
    TimeGranularity.WEEK: "week",
    TimeGranularity.MONTH: "month",
    TimeGranularity.QUARTER: "quarter",
    TimeGranularity.YEAR: "year",
}

_INTERVAL_UNITS: dict[TimeGranularity, tuple[str, int]] = {
    TimeGranularity.SECOND: ("SECOND", 1), TimeGranularity.MINUTE: ("MINUTE", 1),
    TimeGranularity.HOUR: ("HOUR", 1), TimeGranularity.DAY: ("DAY", 1),
    TimeGranularity.WEEK: ("WEEK", 1), TimeGranularity.WEEK_SUNDAY: ("WEEK", 1),
    TimeGranularity.MONTH: ("MONTH", 1), TimeGranularity.QUARTER: ("MONTH", 3),
    TimeGranularity.YEAR: ("YEAR", 1),
}
_UNIT_SECONDS = {TimeGranularity.MINUTE: 60, TimeGranularity.HOUR: 3600}
SUB_DAY_PARTS = frozenset({DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND, DatePart.MILLISECOND})


def literal_int(node: Expression) -> Optional[int]:
    """The value of an integer literal node (``-2`` included), else ``None``."""
    negative = isinstance(node, exp.Neg)
    inner = node.this if negative else node
    if not (isinstance(inner, exp.Literal) and not inner.is_string):
        return None
    try:
        value = int(inner.name)
    except ValueError:
        return None
    return -value if negative else value


DecimalArithmeticOp = Literal["+", "-", "*", "%"]
DecimalComparisonOp = Literal["=", "==", "!=", "<>", "<", "<=", ">", ">=", "is distinct from", "is not distinct from"]
#: Each comparison node, by the operator ``build_decimal_comparison`` takes.
_COMPARISON_OPS: dict[type, DecimalComparisonOp] = {exp.EQ: "=", exp.NEQ: "<>", exp.LT: "<", exp.LTE: "<=",
                                                   exp.GT: ">", exp.GTE: ">="}
DecimalScalarName = Literal["abs", "ceil", "ceiling", "floor", "round", "trunc", "mod"]
DecimalAggregateName = Literal["sum", "min", "max"]


def is_decimal_arithmetic_op(op: str) -> TypeGuard[DecimalArithmeticOp]:
    return op in get_args(DecimalArithmeticOp)


def is_decimal_comparison_op(op: str) -> TypeGuard[DecimalComparisonOp]:
    return op in get_args(DecimalComparisonOp)


def is_decimal_scalar(name: str) -> TypeGuard[DecimalScalarName]:
    return name in get_args(DecimalScalarName)


def is_decimal_aggregate(name: str) -> TypeGuard[DecimalAggregateName]:
    return name in get_args(DecimalAggregateName)


StatAgg1Name = Literal["stddev_samp", "stddev_pop", "var_samp", "var_pop"]
StatAgg2Name = Literal["corr", "covar_samp", "covar_pop"]

def is_stat_agg1(name: str) -> TypeGuard[StatAgg1Name]:
    return name in get_args(StatAgg1Name)


def is_stat_agg2(name: str) -> TypeGuard[StatAgg2Name]:
    return name in get_args(StatAgg2Name)


TextFn = Literal[
    "left", "right", "starts_with", "ends_with", "contains", "lpad", "rpad", "reverse", "repeat", "concat_ws",
    "chr", "ascii", "trim", "ltrim", "rtrim", "strpos", "instr", "replace",
]
TrimFn = Literal["trim", "ltrim", "rtrim"]
MathFn = Literal["div", "pi", "sin", "cos", "tan", "asin", "acos", "atan", "atan2", "cbrt", "radians", "degrees"]
ExtremumFn = Literal["greatest", "least"]
AngleFn = Literal["radians", "degrees"]

#: ``(generator, node, sqlglot's own rendering) → SQL``.
GeneratorPin = Callable[[_SqlglotGenerator, Expr, Callable[[_SqlglotGenerator, Expr], str]], str]
#: A call sqlglot's parser built → the node every release builds (in place, or a replacement).
BuilderPin = Callable[[Expr], Expr]
#: ``(text, sqlglot's own parse) → statements``: what every release's parser reads ``text`` as.
ParsePin = Callable[[str, Callable[[str], list[Expr | None]]], list[Expr | None]]


def _filter_folded(gen: _SqlglotGenerator, *, agg: Expr, arg: Expr | None, cond: Expr) -> str | None:
    """``COUNT_IF`` for a count, else ``None`` once each value under ``arg`` reads ``IF(cond, value, NULL)``."""
    if isinstance(agg, exp.CountIf) and not isinstance(arg, exp.Distinct):
        return gen.sql(exp.CountIf(this=exp.and_(cond, arg)))
    if isinstance(agg, exp.Count) and (arg is None or arg.is_star):
        return gen.sql(exp.CountIf(this=cond))
    if isinstance(arg, exp.Order):
        arg = arg.this
    for target in arg.expressions if isinstance(arg, exp.Distinct) else [arg]:
        if target is not None:
            target.replace(exp.If(this=cond.copy(), true=target.copy(), false=exp.null()))
    return None


def _aggregate_argument(agg: Expr) -> Expr | None:
    if isinstance(agg, exp.Anonymous):
        return agg.expressions[0] if agg.expressions else None
    return agg.this


def _filtered_within_group(gen: _SqlglotGenerator, *, filtered: Expr, agg: Expr, cond: Expr) -> str | None:
    """An ordered-set aggregate's ``FILTER``, conditioning its order key; ``None`` for one taking its values as
    arguments, whose argument the caller conditions."""
    arg = _aggregate_argument(agg)
    if isinstance(arg, (exp.Mode, *getattr(exp, "PERCENTILES", ()))):
        for ordered in agg.expression.expressions:
            ordered.this.replace(exp.If(this=cond.copy(), true=ordered.this.copy(), false=exp.null()))
        return gen.sql(filtered.this)
    if not isinstance(arg, (exp.ArrayAgg, exp.GroupConcat)):
        gen.unsupported("Unable to rewrite FILTER into the aggregate's arguments")
        return gen.sql(filtered.this)
    return None


def conditional_aggregates() -> GeneratorPin:
    """A pin writing ``AGG(x) FILTER (WHERE p)`` as ``AGG(IF(p, x, NULL))`` (a count as ``COUNT_IF``)."""
    def pin(gen: _SqlglotGenerator, expression: Expr, _original: Callable[[_SqlglotGenerator, Expr], str]) -> str:
        filtered = expression.copy()
        agg = filtered.this.this if isinstance(filtered.this, exp.IgnoreNulls) else filtered.this
        cond = filtered.expression.this
        arg = _aggregate_argument(agg)
        if isinstance(agg, exp.WithinGroup):
            ordered_set = _filtered_within_group(gen, filtered=filtered, agg=agg, cond=cond)
            if ordered_set is not None:
                return ordered_set
            arg = arg.this if arg is not None else None
        folded = _filter_folded(gen, agg=agg, arg=arg, cond=cond)
        return folded if folded is not None else _conditioned_sql(gen, filtered=filtered, agg=agg)
    return pin


def _conditioned_sql(gen: _SqlglotGenerator, *, filtered: Expr, agg: Expr) -> str:
    """The conditioned aggregate; a database whose ARRAY_AGG keeps NULLs drops the rows the condition rejects."""
    if isinstance(agg, exp.ArrayAgg) and getattr(gen.dialect, "ARRAY_AGG_INCLUDES_NULLS", True):
        agg.set("nulls_excluded", None)
        if agg is filtered.this:
            return gen.sql(exp.IgnoreNulls(this=agg))
    return gen.sql(filtered.this)


def _wrapped(node: Expr, *, kind: type[Expr]) -> Expr:
    return exp.Paren(this=node) if isinstance(node, kind) else node


def binop(klass: type[exp.Binary], *, left: Expr, right: Expr) -> exp.Binary:
    """``left <klass> right`` over copies, an operand parenthesised as it must be (sqlglot's operators differ by
    release)."""
    left, right = _wrapped(left.copy(), kind=exp.Not), _wrapped(right.copy(), kind=exp.Not)
    if not isinstance(left, klass) or isinstance(left, exp.Predicate):
        left = _wrapped(left, kind=exp.Binary)
    return klass(this=left, expression=_wrapped(right, kind=exp.Binary))


def integer_division(*, operator: str | None = None, cast_rounds: bool = False) -> GeneratorPin:
    """A pin writing ``x // n`` with the database's integer-division ``operator``, else as ``CAST(x / n AS BIGINT)``,
    through ``TRUNC`` where that cast rounds."""
    def pin(gen: _SqlglotGenerator, expression: Expr, _original: Callable[[_SqlglotGenerator, Expr], str]) -> str:
        if operator is None:
            quotient: Expr = binop(exp.Div, left=expression.this, right=expression.expression)
            quotient = exp.Trunc(this=quotient) if cast_rounds else quotient
            return gen.sql(exp.Cast(this=quotient, to=exp.DataType(this=exp.DType.BIGINT)))
        # Integer division binds like %, so those operators chain on its left without parentheses.
        this = expression.this
        left = this if isinstance(this, _PRODUCT_NODES) else _wrapped(this.copy(), kind=exp.Binary)
        sql = f"{gen.sql(left)} {operator} {gen.sql(_wrapped(expression.expression.copy(), kind=exp.Binary))}"
        parent = expression.parent
        if isinstance(parent, (exp.Neg, exp.BitwiseNot)) or (
                isinstance(parent, _PRODUCT_NODES) and parent.expression is expression):
            return f"({sql})"
        return sql
    return pin


_PRODUCT_NODES = (exp.Mul, exp.Div, exp.IntDiv, exp.Mod)


def _name_keys(dialect: _SqlglotDialect) -> tuple[str, ...]:
    """Where sqlglot keeps a call's written name: ``name`` on some releases, a per-dialect key on others."""
    key = getattr(dialect, "ORIGINAL_NAME_META_KEY", None)
    return ("name", *([key] if key else []))


def renamed(name: str) -> GeneratorPin:
    """A pin writing a one-argument aggregate as its kept spelling, else as ``name(x)``."""
    def pin(gen: _SqlglotGenerator, expression: Expr, _original: Callable[[_SqlglotGenerator, Expr], str]) -> str:
        kept = next((expression.meta[k] for k in _name_keys(gen.dialect) if expression.meta.get(k)), None)
        return gen.func(kept or name, expression.this)
    return pin


def binary_date_delta(gen: _SqlglotGenerator, *, expression: Expr, binary: Expr) -> str:
    """``binary`` standing in for date arithmetic ``expression``, parenthesised where it is an operand."""
    parent = expression.parent
    if isinstance(parent, (exp.Binary, exp.Unary, exp.AtTimeZone)) and not (
        isinstance(parent, exp.Paren) or (isinstance(parent, (exp.Add, exp.Sub)) and parent.this is expression)
    ):
        return gen.sql(exp.paren(binary, copy=False))
    return gen.sql(binary)


def type_preserving_trunc() -> BuilderPin:
    """A builder pin marking a ``DATE_TRUNC`` / ``TRUNC`` of a date or time as keeping its input's type."""
    def pin(node: Expr) -> Expr:
        if isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
            node.set("input_type_preserved", True)
        return node
    return pin

#: The control characters: 0x00–0x1F and DEL.
_CONTROL_CHARACTERS = (*map(chr, range(0x20)), "\x7f")


def hex_escape(code: int) -> str:
    return f"\\x{code:02x}"


def octal_escape(code: int) -> str:
    return f"\\{code:03o}"


#: The control characters a backslash and a letter (or ``0``) can spell.
_LETTERED = {"0": "\x00", "a": "\x07", "b": "\b", "t": "\t", "n": "\n", "v": "\x0b", "f": "\x0c", "r": "\r",
             "Z": "\x1a", "e": "\x1b"}


def string_escapes(*, letters: str, numeric: Callable[[int], str] | None = None) -> dict[str, str]:
    """A string literal's escapes: a backslash doubled, each control character as ``\\<letter>`` for ``letters``,
    else ``numeric`` (else raw)."""
    spelled = {c: numeric(ord(c)) for c in _CONTROL_CHARACTERS} if numeric is not None else {}
    return {"\\": "\\\\", **spelled, **{_LETTERED[letter]: f"\\{letter}" for letter in letters}}


def escaped_identifiers(escapes: Mapping[str, str], *, end: str) -> GeneratorPin:
    """A pin spelling each character of a quoted name by ``escapes``, its closing quote as ``end``."""
    def pin(gen: _SqlglotGenerator, expression: Expr, _original: Callable[[_SqlglotGenerator, Expr], str]) -> str:
        assert isinstance(expression, exp.Identifier)
        text, quoted = expression.name, expression.quoted
        lower = text.lower()
        text = lower if gen.normalize and not quoted else text
        text = "".join(escapes.get(ch, ch) for ch in text)
        closing = gen.dialect.IDENTIFIER_END
        text = text.replace(closing, end)
        if (quoted or gen.dialect.can_quote(expression, gen.identify) or lower in gen.RESERVED_KEYWORDS
                or (not gen.dialect.IDENTIFIERS_CAN_START_WITH_DIGIT and text[:1].isdigit())):
            text = f"{gen.dialect.IDENTIFIER_START}{gen._replace_line_breaks(text)}{closing}"  # noqa: SLF001 — sqlglot's own
        return text
    return pin


def escaped_strings(escapes: Mapping[str, str]) -> GeneratorPin:
    """A pin spelling each character of a string literal by ``escapes``."""
    def pin(gen: _SqlglotGenerator, expression: Expr, original: Callable[[_SqlglotGenerator, Expr], str]) -> str:
        if not (isinstance(expression, exp.Literal) and expression.is_string):
            return original(gen, expression)
        text = "".join(escapes.get(ch, ch) for ch in expression.this or "")
        quote = gen.dialect.QUOTE_END
        body = gen._replace_line_breaks(text).replace(quote, gen._escaped_quote_end)  # noqa: SLF001 — sqlglot's own escaping
        return f"{gen.dialect.QUOTE_START}{body}{quote}"
    return pin


#: Functions a database may declare native (``native_functions``), spelled as named.
NativeFn = Literal[
    "REPEAT", "LPAD", "RPAD", "REVERSE", "CONCAT_WS", "CHR", "ASCII", "SPLIT_PART", "PI", "CBRT", "GREATEST", "LEAST",
]
_EXTREMUM_NAMES: dict[str, NativeFn] = {"greatest": "GREATEST", "least": "LEAST"}


def is_text_fn(name: str) -> TypeGuard[TextFn]:
    return name in get_args(TextFn)


def is_math_fn(name: str) -> TypeGuard[MathFn]:
    return name in get_args(MathFn)


def is_extremum_fn(name: str) -> TypeGuard[ExtremumFn]:
    return name in get_args(ExtremumFn)


#: Scalars rendered through a dialect hook.
LIBRARY_FUNCTIONS = frozenset({
    *get_args(TextFn), *get_args(MathFn), *get_args(ExtremumFn), "split_part", "like", "ilike", "json_value",
    "regexp_like", "regexp_extract", "regexp_replace", "regexp_count", "current_time",
})
REGEX_LIBRARY = frozenset({"regexp_like", "regexp_extract", "regexp_replace", "regexp_count"})
#: Every library function plus ``TRY_CAST``: what a dialect translating the whole library declares.
PORTABLE_LIBRARY = LIBRARY_FUNCTIONS | {"try_cast"}
#: What Oracle translates: LIKE / ILIKE, trimming, replacing, finding, extrema.
TIER2_LIBRARY = frozenset({
    "like", "ilike", "trim", "ltrim", "rtrim", "replace", "instr", "strpos", "greatest", "least",
})
TIER2_NATIVE_FUNCTIONS: frozenset[NativeFn] = frozenset({"GREATEST", "LEAST"})


def library_refusal(name: str, *, database: str) -> UnsupportedServerFunctionError:
    """The typed refusal of a library construct ``database`` has no translation of."""
    what = ("TRY_CAST (and comparing or computing text with numbers, which reads through it)" if name == "try_cast"
            else f"`{name}()`")
    return UnsupportedServerFunctionError(
        summary=f"{what} is not supported on {database} yet.",
        suggestion="Express it in the field's own SQL (DatasetField.sql), or run the query on a database that translates it.",
    )


class ArrayAggOrder(BaseModel):
    """One rendered ``ORDER BY`` key of an ``ARRAY_AGG``."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    value: Expression
    descending: bool = False
    nulls_first: bool = False


def require_library(dialect: "SqlDialect", name: str) -> None:
    """Refuse ``name`` unless ``dialect`` declares a translation of it."""
    if name not in dialect.library_functions:
        raise library_refusal(name, database=dialect.database_name)


def text_try_cast(value: Expression, to: exp.DataType) -> Expression:
    """``TRY_CAST(CAST(value AS TEXT) AS to)``, for an engine whose own ``TRY_CAST`` has the portable meaning."""
    return exp.TryCast(this=as_text(value), to=to)


def setting(*, name: str, value: int) -> exp.SetItem:
    """``name = value`` as a session-setting item."""
    return exp.SetItem(this=exp.EQ(this=exp.column(name), expression=exp.Literal.number(value)))


def set_statement(*, name: str, value: int, kind: str | None = None) -> exp.Set:
    """``SET [kind] name = value``."""
    item = setting(name=name, value=value)
    if kind is not None:
        item.set("kind", kind)
    return exp.Set(expressions=[item])


def anon(name: str, *args: Expr) -> exp.Anonymous:
    """``NAME(args)`` emitted as written on every dialect (no transpilation)."""
    return exp.Anonymous(this=name, expressions=[a.copy() for a in args])


def case(*branches: tuple[Expression, Expression], default: Optional[Expression] = None) -> exp.Case:
    return exp.Case(ifs=[exp.If(this=c, true=v) for c, v in branches], default=default)


#: Zeros padding each side of a shift's digits: past them the value overflows, or rounds to zero, at any precision.
_SHIFT_PAD_LIMIT = 40
_SHIFT_PAD = "0" * _SHIFT_PAD_LIMIT
#: An exponent's magnitude at most: any larger one shifts past the pad all the same.
_EXPONENT_LIMIT = 999_999_999
#: Rounding a finite double past this many digits keeps it; this far left of the point it is 0.
_DOUBLE_DECIMAL_EXPONENT = 308


def bind_name(*within: Expr) -> exp.Column:
    """A minted column name for ``SqlDialect.bind``, spelled by no identifier of ``within``."""
    return exp.column(fresh_name("v", *within))


class ShiftedDigits(BaseModel):
    """Exponent text's digits between two runs of ``_SHIFT_PAD_LIMIT`` zeros, and where its point falls in them."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    #: The upper-case text itself.
    text: Expression
    negative: Expression
    #: The digits, padded both sides.
    padded: Expression
    #: How many characters of ``padded`` precede the point: at least 1, at most all but 1.
    point: Expression
    #: The length of ``padded``.
    width: Expression
    #: Not exponent text: no digits, a second point, or no integer exponent.
    malformed: Expression


def _at(of: Expression, *, char: str) -> Expression:
    return exp.StrPosition(this=of.copy(), substr=lit(char))


def _sub(of: Expression, *, start: Expression, length: Expression) -> Expression:
    return exp.Substring(this=of.copy(), start=start, length=length)


def _plus(value: Expression, *, n: int) -> Expression:
    return exp.Add(this=value.copy(), expression=lit(n)) if n >= 0 else exp.Sub(this=value.copy(), expression=lit(-n))


class BoundStep(BaseModel):
    """One step of ``SqlDialect.bind_steps``: ``value``, read as the column ``name`` by later steps and the body."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: exp.Column
    value: Expression


def with_shifted_digits(dialect: SqlDialect, *, text: Expression,
                        body: Callable[[ShiftedDigits], Expression]) -> Expression:
    """``body`` over upper-case exponent text's ``ShiftedDigits`` (``-1.2345E1``: ``-``, 12345 at point 2), its steps
    bound through ``dialect.bind_steps``; each step is total, so a branch not taken may be folded."""
    steps: list[BoundStep] = []

    def let(value: Expression) -> exp.Column:
        name = bind_name(text, value, *(s.name for s in steps))
        steps.append(BoundStep(name=name, value=value))
        return name

    def first(of: Expression) -> Expression:
        return _sub(of, start=lit(1), length=lit(1))

    upper = let(text.copy())
    mark = let(_at(exp.Concat(expressions=[upper.copy(), lit("E")]), char="E"))
    mantissa = let(_sub(upper, start=lit(1), length=_plus(mark, n=-1)))
    power_text = let(_sub(upper, start=_plus(mark, n=1), length=exp.Length(this=upper.copy())))
    signed = exp.In(this=first(mantissa), expressions=[lit("+"), lit("-")])
    unsigned = let(_sub(mantissa, start=case((signed, lit(2)), default=lit(1)),
                        length=exp.Length(this=mantissa.copy())))
    dot = let(_at(exp.Concat(expressions=[unsigned.copy(), lit(".")]), char="."))
    digits = let(anon("REPLACE", unsigned, lit("."), lit("")))
    count = let(exp.Length(this=digits.copy()))
    # The exponent as INT, its magnitude clamped to ``_EXPONENT_LIMIT``: read as text, never through a float.
    places = len(str(_EXPONENT_LIMIT))
    power_digits = let(anon("REPLACE", anon("REPLACE", power_text, lit("+"), lit("")), lit("-"), lit("")))
    size = exp.Length(this=power_digits.copy())
    padded_power = exp.Concat(expressions=[lit("0" * places), power_digits.copy()])
    beyond = exp.NEQ(this=anon("REPLACE", _sub(padded_power, start=lit(1), length=size), lit("0"), lit("")),
                     expression=lit(""))
    low = dialect.build_try_cast(_sub(padded_power, start=_plus(size, n=1), length=lit(places)),
                                 exp.DataType.build("INT"))
    magnitude = let(case((beyond, lit(_EXPONENT_LIMIT)), default=low))
    power = exp.Mul(this=magnitude.copy(), expression=case(
        (exp.EQ(this=first(power_text), expression=lit("-")), lit(-1)), default=lit(1)))
    padded = let(exp.Concat(expressions=[lit(_SHIFT_PAD), digits.copy(), lit(_SHIFT_PAD)]))
    unclamped = let(exp.Add(this=_plus(dot, n=_SHIFT_PAD_LIMIT - 1), expression=power))
    point = let(dialect.clamp(unclamped, low=lit(1), high=_plus(count, n=2 * _SHIFT_PAD_LIMIT - 1)))
    malformed = either(exp.EQ(this=count.copy(), expression=lit(0)),
                       exp.GT(this=exp.Sub(this=exp.Length(this=unsigned.copy()), expression=count.copy()),
                              expression=lit(1)),
                       exp.Not(this=exp.Paren(this=dialect.integer_text(power_text))),
                       exp.GT(this=_at(power_text, char=" "), expression=lit(0)))
    shifted = ShiftedDigits(text=upper, negative=exp.EQ(this=first(mantissa), expression=lit("-")), padded=padded,
                            point=point, width=_plus(count, n=2 * _SHIFT_PAD_LIMIT), malformed=malformed)
    return dialect.bind_steps(steps, body(shifted))


def _plain_decimal_text(digits: ShiftedDigits) -> Expression:
    """``digits`` as plain decimal text; malformed text as is."""
    sign = case((digits.negative, lit("-")), default=lit(""))
    whole = _sub(digits.padded, start=lit(1), length=digits.point)
    fraction = _sub(digits.padded, start=_plus(digits.point, n=1), length=digits.width)
    return case((digits.malformed, digits.text.copy()),
                default=exp.Concat(expressions=[sign, whole, lit("."), fraction]))


@lru_cache(maxsize=None)
def _parsed_literal(text: str, *, read: str) -> Expr:
    """``text``, a literal in ``read``'s SQL, as a tree (copy before use)."""
    return sqlglot.parse_one(text, read=read)


def lit(value: int | str) -> Expression:
    return exp.Literal.number(value) if isinstance(value, int) else exp.Literal.string(value)


def is_null(value: Expression) -> Expression:
    return exp.Is(this=operand_copy(value), expression=exp.Null())


def is_not_null(value: Expression) -> Expression:
    return exp.Is(this=operand_copy(value), expression=exp.Null(), negate=True)


ListFn = Literal["contains", "contains_any", "contains_all", "length"]


def fresh_name(base: str, *nodes: Expr) -> str:
    """A name minted from ``base`` against every identifier ``nodes`` spell: a dialect-local alias or variable no
    name in scope of the statement part it is declared in has."""
    return mint(base, taken=identifiers_in(*nodes))


def is_list_fn(name: str) -> TypeGuard[ListFn]:
    return name in get_args(ListFn)


def is_empty_array(node: Expression) -> bool:
    return isinstance(node, exp.Array) and not node.expressions


def non_null_elements(values: Expression, *, filter_name: str = "FILTER") -> Expression:
    """``filter_name(values, e -> e IS NOT NULL)`` (a list lambda filter)."""
    element = exp.to_identifier(fresh_name("e", values))
    return exp.Anonymous(this=filter_name, expressions=[
        values.copy(), exp.Lambda(this=is_not_null(exp.Column(this=element.copy())), expressions=[element]),
    ])


def either(*conditions: Expression) -> Expression:
    """``c1 OR c2 OR …``."""
    out = conditions[0]
    for condition in conditions[1:]:
        out = exp.Or(this=out, expression=condition)
    return out


def any_null(*values: Expression) -> Expression:
    return either(*(is_null(v) for v in values))


def func(name: str, *args: Expression) -> Expression:
    """``exp.func``: the named sqlglot function, transpiled per dialect."""
    node = exp.func(name, *(a.copy() for a in args))
    assert isinstance(node, Expression)  # concrete Func classes and Anonymous all are
    return node


def pad_fill(args: Sequence[Expression]) -> Expression:
    """``lpad`` / ``rpad``'s fill: the third argument, else one space."""
    return args[2] if len(args) > 2 else lit(" ")


def literal_value(node: Expression) -> Optional[int]:
    """An integer literal's value (``-2`` included), else ``None``."""
    return literal_int(node)


#: Code points ``chr`` takes: 1 to 0x10FFFF without the surrogates.
CHR_RANGES = ((1, 0xD7FF), (0xE000, 0x10FFFF))


_OPERATOR_SHAPED = (exp.Binary, exp.Unary, exp.Between, exp.In)


def is_operator(node: object) -> bool:
    """Whether ``node`` is an operator expression (needs parens as an operand)."""
    return isinstance(node, _OPERATOR_SHAPED) and not isinstance(node, exp.Paren)


def operand_copy(value: Expression) -> Expression:
    """A copy of ``value`` safe to place as an operator's operand."""
    return exp.Paren(this=value.copy()) if is_operator(value) else value.copy()


def iso_text(value: date) -> str:
    """``YYYY-MM-DD``, or ``YYYY-MM-DD HH:MM:SS[.ffffff]`` for a datetime."""
    return str(value)


def zone_name(zone: ZoneInfo) -> exp.Literal:
    return exp.Literal.string(zone.key)


def at_time_zone(value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
    """``(v AT TIME ZONE S) AT TIME ZONE Q`` (naive ``S`` wall clock → instant → ``Q`` wall clock); an instant:
    ``v AT TIME ZONE Q``."""
    instant = value if source is None else exp.AtTimeZone(this=value, zone=zone_name(source))
    return exp.AtTimeZone(this=instant, zone=zone_name(target))


TemporalComparisonOp = Literal["=", "!=", "<", "<=", ">", ">="]
COMPARISON_NODES: dict[str, Any] = {
    "=": exp.EQ, "!=": exp.NEQ, "<": exp.LT, "<=": exp.LTE, ">": exp.GT, ">=": exp.GTE,
}


#: The validity grammar where a database cannot check a cast itself: a signed decimal with an optional
#: fraction and exponent, surrounding spaces ignored (POSIX classes, so no backslash meets a string literal).
NUMBER_TEXT_PATTERN = r"^[[:space:]]*[+-]?([0-9]+[.]?[0-9]*|[.][0-9]+)([eE][+-]?[0-9]+)?[[:space:]]*$"
INTEGER_TEXT_PATTERN = r"^ *[+-]?[0-9]+ *$"
INT64_BOUNDS = (-(2 ** 63), 2 ** 63 - 1)
#: The ranges of the integer types up to BIGINT, checked where a database only has them as aliases of a wider one.
NARROW_INTEGER_BOUNDS: dict[DType, tuple[int, int]] = {
    exp.DataType.Type.BIGINT: INT64_BOUNDS,
    exp.DataType.Type.TINYINT: (-(2 ** 7), 2 ** 7 - 1), exp.DataType.Type.SMALLINT: (-(2 ** 15), 2 ** 15 - 1),
    exp.DataType.Type.MEDIUMINT: (-(2 ** 23), 2 ** 23 - 1), exp.DataType.Type.UTINYINT: (0, 2 ** 8 - 1),
    exp.DataType.Type.USMALLINT: (0, 2 ** 16 - 1), exp.DataType.Type.UMEDIUMINT: (0, 2 ** 24 - 1),
    exp.DataType.Type.INT: (-(2 ** 31), 2 ** 31 - 1), exp.DataType.Type.UINT: (0, 2 ** 32 - 1),
}
#: The half-open ranges of the integer types wider than BIGINT.
WIDE_INTEGER_BOUNDS: dict[DType, tuple[int, int]] = {
    exp.DataType.Type.UBIGINT: (0, 2 ** 64), exp.DataType.Type.INT128: (-(2 ** 127), 2 ** 127),
    exp.DataType.Type.UINT128: (0, 2 ** 128), exp.DataType.Type.INT256: (-(2 ** 255), 2 ** 255),
    exp.DataType.Type.UINT256: (0, 2 ** 256),
}
TRUE_WORDS = ("true", "t", "yes", "1")
FALSE_WORDS = ("false", "f", "no", "0")


#: ``meta`` tag on the cast ``read_column`` wraps around a zoned column.
ZONED_READ = "slayer_zoned_read"
#: ``meta`` tag on every ``TRY_CAST`` input: whether it reads no rows (a constant).
CONSTANT_INPUT = "slayer_constant_input"


def bare_comparands(left: Expression, right: Expression) -> tuple[Expression, Expression]:
    """A zoned column read stays bare where the other side is already in the zoned type (a ``TIMESTAMP``
    cast, ISO text, another zoned column), so the comparison keeps partition pruning."""
    def zoned(node: Expression) -> bool:
        return isinstance(node, exp.Cast) and bool(node.meta.get(ZONED_READ))

    def in_zoned_type(node: Expression) -> bool:
        return zoned(node) or (isinstance(node, exp.Literal) and node.is_string) or (
            isinstance(node, exp.Cast) and node.to.this is exp.DataType.Type.TIMESTAMPTZ)

    new_left = left.this if zoned(left) and in_zoned_type(right) else left
    new_right = right.this if zoned(right) and in_zoned_type(left) else right
    return new_left, new_right


def number_literal_text(node: Expression) -> Optional[str]:
    """A number literal's exact text (``-2.5`` included), else ``None``."""
    negative = isinstance(node, exp.Neg)
    inner = node.this if negative else node
    if not (isinstance(inner, exp.Literal) and inner.is_number):
        return None
    return f"-{inner.this}" if negative else inner.this


def as_text(value: Expression) -> Expression:
    """``CAST(value AS TEXT)`` — the input a validity check reads."""
    return exp.Cast(this=value.copy(), to=exp.DataType.build("TEXT"))


def cast_target(type_text: str, *, dialect: "SqlDialect") -> exp.DataType:
    """The author's cast type as ``dialect``'s ``DataType``; ``ValueError`` when it cannot express it, or would
    render it losing a part (family, parameters, time zone, signedness, array)."""
    sqlglot_name = dialect.sqlglot_name
    parts = cast_type_parts(type_text)
    if parts.array_rank > 1:
        raise ValueError(f"CAST to {type_text} cannot be expressed on {dialect.database_name}: there is no array of "
                         "arrays.")
    readings = [r for r in (_read_type(type_text, readers=(reader,)) for reader in (sqlglot_name, "postgres")) if r]
    built = next((r for r in readings if _keeps_author_parts(parts, r) and dialect.cast_type_supported(r)),
                 readings[0] if readings else None)
    if built is not None:
        built = dialect.author_cast_type(built, parts=parts)
    if (built is None or built.this == exp.DataType.Type.USERDEFINED or not dialect.cast_type_supported(built)
            or not _keeps_author_parts(parts, built) or not dialect.cast_type_renders(built)):
        raise ValueError(f"CAST to {type_text} cannot be expressed on {dialect.database_name}.")
    if not parts.sizes and built.this in DECIMAL_CAST_TYPES:
        built.set("expressions", [])  # a reader's default precision is not the author's
    return built


def cast_type_of(type_text: str, *, dialect: "SqlDialect") -> tuple[DataType, Optional[DataType]]:
    """SLayer's type of a cast to ``type_text``, read as Postgres (the reference) spells it, else as ``dialect`` does."""
    for reader in ("postgres", dialect.sqlglot_name):
        built = _read_type(type_text, readers=(reader,))
        if built is not None and not built.is_type(exp.DataType.Type.USERDEFINED):
            return slayer_type_of(built)
    return DataType.OPAQUE, None


def _read_type(text: str, *, readers: Sequence[str]) -> Optional[exp.DataType]:
    for reader in readers:
        try:
            return exp.DataType.build(text, dialect=reader)
        except (SqlglotError, ValueError):
            continue
    return None


_ZONED_TYPES: frozenset[DType] = frozenset({
    exp.DataType.Type.TIMESTAMPTZ, exp.DataType.Type.TIMESTAMPLTZ, exp.DataType.Type.TIMETZ,
})
UNSIGNED_CAST_TYPES: frozenset[DType] = frozenset({
    exp.DataType.Type.UTINYINT, exp.DataType.Type.USMALLINT, exp.DataType.Type.UMEDIUMINT, exp.DataType.Type.UINT,
    exp.DataType.Type.UBIGINT, exp.DataType.Type.UINT128, exp.DataType.Type.UINT256, exp.DataType.Type.UDECIMAL,
    exp.DataType.Type.UDOUBLE,
})
_DATE_TYPES: frozenset[DType] = frozenset({exp.DataType.Type.DATE, exp.DataType.Type.DATE32})
_TIMESTAMP_TYPES: frozenset[DType] = frozenset(
    exp.DataType.TEMPORAL_TYPES - _DATE_TYPES - {exp.DataType.Type.TIME, exp.DataType.Type.TIMETZ})
#: Type groups a dialect's spelling may move within (DOUBLE → FLOAT, TEXT → VARCHAR(MAX), BOOLEAN → INTEGER).
_CAST_FAMILIES: tuple[frozenset[DType], ...] = (
    frozenset(exp.DataType.INTEGER_TYPES | exp.DataType.REAL_TYPES | {exp.DataType.Type.BOOLEAN}),
    frozenset(exp.DataType.TEXT_TYPES),
    _DATE_TYPES,
    _TIMESTAMP_TYPES,
    frozenset({exp.DataType.Type.JSON, exp.DataType.Type.JSONB, exp.DataType.Type.VARIANT}),
)
#: The exact base-10 types, typed ``Decimal``.
EXACT_DECIMAL_TYPES: frozenset[DType] = frozenset({
    exp.DataType.Type.DECIMAL, exp.DataType.Type.DECIMAL32, exp.DataType.Type.DECIMAL64,
    exp.DataType.Type.DECIMAL128, exp.DataType.Type.DECIMAL256, exp.DataType.Type.BIGDECIMAL,
    exp.DataType.Type.UDECIMAL, exp.DataType.Type.MONEY, exp.DataType.Type.SMALLMONEY,
})
_SLAYER_TYPES: tuple[tuple[frozenset[DType], DataType], ...] = (
    (frozenset(exp.DataType.INTEGER_TYPES), DataType.INTEGER),
    (EXACT_DECIMAL_TYPES, DataType.DECIMAL),
    (frozenset(exp.DataType.REAL_TYPES), DataType.FLOAT),
    (frozenset(exp.DataType.TEXT_TYPES | {exp.DataType.Type.BPCHAR}), DataType.STRING),
    (frozenset({exp.DataType.Type.BOOLEAN}), DataType.BOOLEAN),
    (_DATE_TYPES, DataType.DATE),
    (_TIMESTAMP_TYPES, DataType.DATETIME),
    (frozenset({exp.DataType.Type.TIME}), DataType.TIME),
)


def _scalar_slayer_type(data_type: exp.DataType) -> DataType:
    return next((slayer for family, slayer in _SLAYER_TYPES if data_type.this in family), DataType.OPAQUE)


def slayer_type_of(data_type: exp.DataType) -> tuple[DataType, Optional[DataType]]:
    """SLayer's type of a SQL type, with its elements' for an array; UNKNOWN where unmapped."""
    if not data_type.is_type(exp.DataType.Type.ARRAY):
        return _scalar_slayer_type(data_type), None
    element = _element(data_type)
    return DataType.ARRAY, DataType.OPAQUE if element is None else _scalar_slayer_type(element)


class _CastSignature(BaseModel):
    """What a rendering must keep of a cast type; ``sizes`` (its parameters) only where the source has them."""

    model_config = ConfigDict(frozen=True)

    family: int | DType
    sizes: tuple[str, ...]
    zoned: bool
    unsigned: bool
    element: Optional["_CastSignature"] = None

    def kept_by(self, other: "_CastSignature") -> bool:
        return (
            (self.family, self.zoned, self.unsigned) == (other.family, other.zoned, other.unsigned)
            and (not self.sizes or self.sizes == other.sizes)
            and (self.element is None) == (other.element is None)
            and (self.element is None or other.element is None or self.element.kept_by(other.element))
        )


def _type_params(data_type: exp.DataType) -> tuple[str, ...]:
    return tuple(p.sql() for p in data_type.expressions if isinstance(p, exp.DataTypeParam))


def _element(data_type: exp.DataType) -> Optional[exp.DataType]:
    if not data_type.is_type(exp.DataType.Type.ARRAY):
        return None
    return next((e for e in data_type.expressions if isinstance(e, exp.DataType)), None)


def _cast_signature(data_type: exp.DataType) -> _CastSignature:
    t = data_type.this
    element = _element(data_type)
    return _CastSignature(
        family=next((i for i, family in enumerate(_CAST_FAMILIES) if t in family), t),
        sizes=_type_params(data_type), zoned=t in _ZONED_TYPES, unsigned=t in UNSIGNED_CAST_TYPES,
        element=_cast_signature(element) if element is not None else None,
    )


def _renders_losslessly(built: exp.DataType, *, dialect: "SqlDialect") -> bool:
    """Whether ``built`` as ``dialect`` spells it reads back with its signature kept; a VARCHAR length the author
    cast applies itself may go."""
    rendered = _read_type(built.sql(dialect=dialect.sqlglot_name), readers=(dialect.sqlglot_name,))
    signature = _cast_signature(built)
    if text_length(built) is not None or (built.this is exp.DataType.Type.TIME and dialect.rounds_time_precision):
        signature = signature.model_copy(update={"sizes": ()})
    return rendered is not None and signature.kept_by(_cast_signature(rendered))


_LENGTH_TEXT_TYPES: frozenset[DType] = frozenset({
    exp.DataType.Type.VARCHAR, exp.DataType.Type.NVARCHAR, exp.DataType.Type.TEXT,
})
DECIMAL_CAST_TYPES: frozenset[DType] = frozenset({
    exp.DataType.Type.DECIMAL, exp.DataType.Type.BIGDECIMAL, exp.DataType.Type.UDECIMAL,
})
#: An omitted DECIMAL precision; ANSI's omitted scale is 0.
DEFAULT_DECIMAL_PRECISION = 38
#: The decimal a declared ``Decimal`` over a non-decimal value is cast to (BigQuery ``NUMERIC``).
FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE = 38, 9
#: Fractional digits a rounded quotient carries past its rounding digit.
QUOTIENT_GUARD_DIGITS = 10


def text_length(data_type: exp.DataType) -> Optional[int]:
    """The ``n`` of a ``VARCHAR(n)`` / ``STRING(n)`` cast type, else ``None``."""
    params = _type_params(data_type)
    if data_type.this not in _LENGTH_TEXT_TYPES or len(params) != 1 or not params[0].isdigit():
        return None
    return int(params[0])


def decimal_parts(data_type: exp.DataType) -> Optional[tuple[Optional[int], Optional[int]]]:
    """A DECIMAL cast type's written ``(precision, scale)``, either ``None`` when omitted; ``None`` for other types."""
    if data_type.this not in DECIMAL_CAST_TYPES:
        return None
    params = [int(p) for p in _type_params(data_type) if p.isdigit()]
    return (params[0] if params else None), (params[1] if len(params) > 1 else None)


def _keeps_author_parts(parts: CastTypeParts, built: exp.DataType) -> bool:
    """Whether reading the author's type kept what they wrote: parameters, time zone, signedness, array."""
    base = _element(built) if parts.array_rank else built
    if base is None:
        return False
    if parts.sizes and _type_params(base) != parts.sizes:
        return False
    if parts.zone is not None and parts.zone != (base.this in _ZONED_TYPES):
        return False
    return not parts.unsigned or base.this in UNSIGNED_CAST_TYPES


#: Types only some databases have; a dialect without one rejects a CAST to it at plan time.
VENDOR_ONLY_CAST_TYPES: frozenset[DType] = frozenset({
    exp.DataType.Type.MONEY, exp.DataType.Type.SMALLMONEY, exp.DataType.Type.INT128, exp.DataType.Type.INT256,
})


#: Text naming a time of day: ``HH:MM[:SS[.f]]`` inside the day.
TIME_OF_DAY_TEXT = r"^([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]{1,6})?)?$"


def trimmed_fraction(text: Expression) -> Expression:
    """Fixed six-digit fraction text without its trailing zeros (and the point, when none is left)."""
    zeros = exp.Trim(this=text, expression=lit("0"), position="TRAILING")
    return exp.Trim(this=zeros, expression=lit("."), position="TRAILING")


def time_precision(to: exp.DataType) -> Optional[int]:
    """The fractional digits a ``TIME(p)`` cast type names, else ``None``."""
    params = _type_params(to)
    return int(params[0]) if len(params) == 1 and params[0].isdigit() else None


def temporal_type_of(value: date) -> DataType:
    return DataType.DATETIME if isinstance(value, datetime) else DataType.DATE


def _build_covar_decomposition(
    *,
    col_expr: Expression,
    other_expr: Expression,
    agg: StatAgg2Name,
    var_fn_samp: str,
    var_fn_pop: str,
    stddev_fn: str,
    input_type: Optional[exp.DataType] = None,
) -> Expression:
    """corr / covar via ``cov(x, y) = (Var(x+y) - Var(x) - Var(y)) / 2`` for dialects without them; each statistic's
    input cast to ``input_type`` when given.

    Each leg is NULL-guarded by the other; ``exp.Anonymous`` calls dodge sqlglot's
    MySQL VAR_SAMP → VARIANCE (= VAR_POP) rewrite.
    """
    var_fn = var_fn_samp if agg in ("covar_samp", "corr") else var_fn_pop

    def _guarded(value: Expression, guard: Expression) -> Expression:
        return exp.Case(ifs=[exp.If(
            this=exp.Not(this=exp.Is(this=operand_copy(guard), expression=exp.Null())),
            true=value.copy(),
        )])

    x_guarded = _guarded(col_expr, other_expr)
    y_guarded = _guarded(other_expr, col_expr)

    def _call(fn: str, arg: Expression) -> exp.Anonymous:
        value = arg.copy() if input_type is None else exp.Cast(this=arg.copy(), to=input_type.copy())
        return exp.Anonymous(this=fn, expressions=[value])

    xy_sum = exp.Add(this=x_guarded.copy(), expression=y_guarded.copy())
    covar = exp.Div(
        this=exp.Paren(this=exp.Sub(
            this=exp.Sub(this=_call(var_fn, xy_sum), expression=_call(var_fn, x_guarded)),
            expression=_call(var_fn, y_guarded),
        )),
        expression=exp.Literal.number(2),
    )

    if agg != "corr":
        return covar

    raw_denom = exp.Paren(this=exp.Mul(
        this=_call(stddev_fn, x_guarded), expression=_call(stddev_fn, y_guarded),
    ))
    denom = exp.Anonymous(
        this="NULLIF", expressions=[raw_denom, exp.Literal.number(0)]
    )
    return exp.Div(this=covar, expression=denom)


@lru_cache(maxsize=None)
def _sqlglot_backslash_escapes(sqlglot_name: str) -> bool:
    """Whether sqlglot's tokenizer treats backslash as a string escape."""
    tokenizer = _SqlglotDialect.get_or_raise(sqlglot_name).tokenizer_class
    escapes = getattr(tokenizer, "STRING_ESCAPES", None)
    if not isinstance(escapes, (list, tuple, set, frozenset)):
        raise RuntimeError(
            f"Cannot derive the backslash-escaping regime for sqlglot dialect "
            f"{sqlglot_name!r}: its tokenizer's STRING_ESCAPES is "
            f"{type(escapes).__name__}, expected a collection of strings. A "
            f"sqlglot upgrade may have changed this internal API."
        )
    return "\\" in escapes


@lru_cache(maxsize=None)
def _sqlglot_masking_lexis(sqlglot_name: str) -> SqlLexis:
    """Lexical rules the identifier masker needs, read from sqlglot's tokenizer."""
    tokenizer = _SqlglotDialect.get_or_raise(sqlglot_name).tokenizer_class
    nested = getattr(tokenizer, "NESTED_COMMENTS", None)
    heredoc = getattr(tokenizer, "HEREDOC_STRINGS", None)
    raw = getattr(tokenizer, "RAW_STRINGS", None)
    if not isinstance(nested, bool) or not isinstance(
        heredoc, (list, tuple, set, frozenset)
    ) or not isinstance(raw, (list, tuple, set, frozenset)):
        raise RuntimeError(
            f"Cannot derive the masking lexis for sqlglot dialect {sqlglot_name!r}: "
            f"tokenizer NESTED_COMMENTS/HEREDOC_STRINGS/RAW_STRINGS shape changed. A "
            f"sqlglot upgrade may have changed these internal APIs."
        )
    return SqlLexis(
        backslash_escapes=_sqlglot_backslash_escapes(sqlglot_name),
        nested_comments=nested,
        dollar_quotes="$" in heredoc or any("$" in str(r) for r in raw),
    )


@lru_cache(maxsize=256)
def _identifier_masking_lexis(sqlglot_name: str, identifier_quote: tuple[str, str]) -> SqlLexis:
    return _sqlglot_masking_lexis(sqlglot_name).model_copy(update={"identifier_quote": identifier_quote})


def describe_type_name_code(
    description_row: Sequence[Any], *, overrides: Mapping[str, DataType] | None = None,
) -> ResultColumnType | None:
    """A description row whose type code is a type name (DuckDB, BigQuery, Trino, ClickHouse); ``None`` otherwise."""
    code = description_row[1]
    if code is None or isinstance(code, (int, type)):
        return None
    return result_column_type_of_name(str(code), overrides=overrides)


def _scheme_driver(url_scheme: str | None) -> str | None:
    return (url_scheme or "").partition("+")[2] or None


def _digest(secret: str | None) -> str:
    """Non-reversible 16-hex id for secret material in cache keys."""
    if not secret:
        return ""
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()[:16]


# How the database reads an unquoted identifier: as written, ASCII letters lowercased, or uppercased.
IdentifierFolding = Literal["none", "lower", "upper"]

# How connections avoid a transaction around every statement (see ``connection_policy``): the driver's
# own mode, DBAPI autocommit, or autocommit whose transaction ends the dialect makes local.
TransactionMode = Literal["driver", "driver_autocommit", "dialect_autocommit"]


def ascii_lower(name: str) -> str:
    """``name`` with its ASCII letters lowercased (Postgres's unquoted-identifier rule)."""
    return "".join(c.lower() if "A" <= c <= "Z" else c for c in name)


#: A list child's element column, as every list relation exposes it.
LIST_VALUE = "value"
#: A positioned list relation's element position: its other column is its element.
LIST_POSITION = mint("position", taken=(LIST_VALUE,))


class ListRelation(BaseModel):
    """A list child as a relation: ``relation`` exposes ``<alias>.value``; ``join_kind`` attaches it to its parent."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    relation: Expression
    join_kind: Literal["CROSS", "ARRAY"] = "CROSS"


#: The docs page recording which engines expose a measure relation.
ENGINE_COMPLIANCE_PAGE = "engine-compliance"


def unnest_elements(values: Expression, *, alias: exp.Identifier) -> exp.Unnest:
    """``UNNEST(values) AS alias(value)``."""
    return exp.Unnest(expressions=[values.copy()], alias=exp.TableAlias(
        this=alias.copy(), columns=[exp.to_identifier(LIST_VALUE)],
    ))


def element_lambda(predicate: Expr, *, alias: exp.Identifier) -> exp.Lambda:
    """``e -> predicate`` with each ``alias.value`` read as the lambda's element ``e``."""
    element_name = exp.to_identifier(fresh_name("e", predicate))

    def bind(node: Expression) -> Expression:
        if isinstance(node, exp.Column) and node.name == LIST_VALUE and node.table == alias.name:
            return exp.Column(this=element_name.copy())
        return node

    return exp.Lambda(this=predicate.copy().transform(bind), expressions=[element_name])


def kept_elements(values: Expression) -> exp.Select:
    """``SELECT u.value FROM UNNEST(values) AS u(value) WHERE u.value IS NOT NULL``."""
    name = fresh_name("u", values)
    unnested = exp.to_identifier(name)
    value = exp.column(LIST_VALUE, table=name)
    return exp.select(value).from_(unnest_elements(values, alias=unnested)).where(is_not_null(value))


def ordinal_elements(values: Expression) -> exp.Select:
    """``SELECT u.value, u.pos FROM UNNEST(values) WITH ORDINALITY AS u(value, pos)``."""
    name = fresh_name("u", values)
    unnested = unnest_elements(values, alias=exp.to_identifier(name))
    unnested.set("offset", exp.to_identifier(LIST_POSITION))
    return exp.select(exp.column(LIST_VALUE, table=name), exp.column(LIST_POSITION, table=name)).from_(unnested)


class ServerProfile(BaseModel):
    """What the server reports about itself and the connected user; ``None`` = unknown."""

    model_config = ConfigDict(frozen=True)

    version: tuple[int, ...] | None = None
    readonly: int | None = None
    #: Deprecated and ignored.
    correlated_subqueries: bool | None = None
    #: The time-type setting is on for this user (unknown reads as off).
    time_types: bool = False

    @field_validator("correlated_subqueries", mode="after")
    @classmethod
    def _ignored(cls, value: bool | None) -> bool | None:
        if value is not None:
            warn_deprecated("ServerProfile.correlated_subqueries is ignored and will be removed in SLayer 3.0.",
                            removal="3.0", stacklevel=outside_stacklevel())
        return value

    @field_validator("version", mode="before")
    @classmethod
    def _three_parts(cls, value: Any) -> Any:
        """``(major, minor, patch)``: missing parts are 0, parts past the patch are dropped."""
        if isinstance(value, (tuple, list)) and value:
            return (*tuple(value)[:3], *(0,) * (3 - len(value)))
        return value


class ExplainStatements(BaseModel):
    """An EXPLAIN as its dialect runs it: the plan statement, between plan-mode session switches when it has them."""

    model_config = ConfigDict(frozen=True)

    statement: str
    session_on: str | None = None
    session_off: str | None = None

    @model_validator(mode="after")
    def _paired(self) -> Self:
        if (self.session_on is None) != (self.session_off is None):
            raise ValueError("session_on and session_off are given together or not at all")
        return self


# Makes the current transaction read-only (a fixed driver-level statement).
SET_TRANSACTION_READ_ONLY = "SET TRANSACTION READ ONLY"


class LocalDatabase(BaseModel):
    """Where a connection URL keeps its database: in memory, in the local file at ``path``, or elsewhere."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["memory", "file", "remote"] = "remote"
    path: str | None = None


class ReadOnlyEngineArgs(BaseModel):
    """Engine arguments making a dialect's connections read-only: connect arguments to set (each already merged
    with the caller's), and engine execution options."""

    model_config = ConfigDict(frozen=True)

    connect_args: dict[str, Any] = Field(default_factory=dict)
    execution_options: dict[str, Any] = Field(default_factory=dict)


class DriverFacts(BaseModel):
    """The URL scheme, drivers and pip extra one datasource type connects with."""

    model_config = ConfigDict(frozen=True)

    url_scheme: str | None = None
    url_backend_aliases: frozenset[str] = frozenset()
    install_extra: str | None = None
    extra_drivers: dict[str, str] = Field(default_factory=dict)
    refused_loops: dict[str, frozenset[str]] = Field(default_factory=dict)

    @property
    def url_backend(self) -> str:
        """The SQLAlchemy backend name of ``url_scheme``."""
        return (self.url_scheme or "").partition("+")[0]

    @property
    def url_backends(self) -> frozenset[str]:
        """Every SQLAlchemy backend this type serves; none without a scheme."""
        if self.url_scheme is None:
            return frozenset()
        return frozenset({self.url_backend}) | self.url_backend_aliases

    @property
    def default_driver(self) -> str | None:
        """The default driver: ``url_scheme``'s ``+driver`` part."""
        return _scheme_driver(self.url_scheme)

    def refuses_loop(self, driver: str | None, loop: object) -> bool:
        """Whether ``driver``'s async mode refuses ``loop``'s kind."""
        refused = self.refused_loops.get(driver or "", frozenset())
        return any(kind.__name__ in refused for kind in type(loop).__mro__)

    def pin_default_driver(self, url: str) -> str:
        """``url`` with the default driver named when it names none on a served backend; else unchanged."""
        if self.default_driver is None:
            return url
        try:
            parsed = make_url(url)
        except (ArgumentError, ValueError):
            return url
        backend = parsed.get_backend_name()
        if "+" in parsed.drivername or backend not in self.url_backends:
            return url
        return parsed.set(drivername=f"{backend}+{self.default_driver}").render_as_string(hide_password=False)


#: Meta flag on an ``exp.Ordered`` whose ``NULLS FIRST`` / ``NULLS LAST`` is always written, whatever the dialect's
#: assumed default: a session can change that default.
EXPLICIT_NULLS = "slayer_explicit_nulls"
_STATES_NULLS = "_slayer_states_nulls"


def _explicit_ordered(ordered_sql: Callable[[_SqlglotGenerator, Expr], str]) -> Callable[[_SqlglotGenerator, Expr], str]:
    @functools.wraps(ordered_sql)
    def wrapper(self: _SqlglotGenerator, expression: Expr) -> str:
        if not expression.meta.get(EXPLICIT_NULLS) or self.NULL_ORDERING_SUPPORTED is None:
            return ordered_sql(self, expression)
        desc = " DESC" if expression.args.get("desc") else " ASC"
        return f"{self.sql(expression, 'this')}{desc} NULLS {'FIRST' if expression.args.get('nulls_first') else 'LAST'}"

    setattr(wrapper, _STATES_NULLS, True)
    return wrapper


def install_explicit_nulls(generators: Iterable[type[_SqlglotGenerator]]) -> None:
    """Make each generator write a flagged order item's NULL placement, whatever it assumes; idempotent."""
    # sqlglot writes a placement only where it differs from its assumed default.
    for gen in generators:
        ordered_sql = gen.TRANSFORMS.get(exp.Ordered) or gen.ordered_sql
        if not getattr(ordered_sql, _STATES_NULLS, False):
            gen.TRANSFORMS = {**gen.TRANSFORMS, exp.Ordered: _explicit_ordered(ordered_sql)}
            _DISPATCH_CACHE.pop(gen, None)


def stating_nulls(tree: Expression, *, dialect: "SqlDialect") -> Expression:
    """``tree`` with each window order item flagged to write its NULL placement: every item where a session can change
    the default, else each placing NULL other than lowest."""
    for window in tree.find_all(exp.Window):
        order = window.args.get("order")
        for item in order.expressions if order is not None else ():
            if isinstance(item, exp.Ordered) and (
                    dialect.session_null_order or bool(item.args.get("nulls_first")) is bool(item.args.get("desc"))):
                item.meta[EXPLICIT_NULLS] = True
    return tree


#: The call a window applies, by its function (statistics through ``build_stat_agg_1arg``).
#: Windows computing a fraction: a ``Decimal`` argument reads as a ``Float``.
_FLOAT_WINDOWS = frozenset({"avg", "median", "percentile_cont"})
_WINDOW_CALLS: dict[str, Callable[[list[Expression]], Expression]] = {
    "row_number": lambda a: exp.RowNumber(),
    "rank": lambda a: exp.Rank(),
    "dense_rank": lambda a: exp.DenseRank(),
    "percent_rank": lambda a: exp.PercentRank(),
    "cume_dist": lambda a: exp.CumeDist(),
    "ntile": lambda a: exp.Ntile(this=a[0]),
    "lag": lambda a: exp.Lag(this=a[0], offset=a[1] if len(a) > 1 else None, default=a[2] if len(a) > 2 else None),
    "lead": lambda a: exp.Lead(this=a[0], offset=a[1] if len(a) > 1 else None, default=a[2] if len(a) > 2 else None),
    "first_value": lambda a: exp.FirstValue(this=a[0]),
    "last_value": lambda a: exp.LastValue(this=a[0]),
    "nth_value": lambda a: exp.NthValue(this=a[0], offset=a[1]),
    "sum": lambda a: exp.Sum(this=a[0]),
    "count": lambda a: exp.Count(this=a[0]),
    "count_distinct": lambda a: exp.Count(this=exp.Distinct(expressions=[a[0]])),
    "avg": lambda a: exp.Avg(this=a[0]),
    "min": lambda a: exp.Min(this=a[0]),
    "max": lambda a: exp.Max(this=a[0]),
    "median": lambda a: exp.Median(this=a[0]),
    "percentile_cont": lambda a: exp.WithinGroup(
        this=exp.PercentileCont(this=a[1]), expression=exp.Order(expressions=[exp.Ordered(this=a[0])])),
}
#: Statistical aggregates, by the name the dialect's stat builder spells.
_WINDOW_STATS: dict[str, StatAgg1Name] = {"stddev": "stddev_samp", "stddev_samp": "stddev_samp", "stddev_pop": "stddev_pop", "variance": "var_samp",
          "var_samp": "var_samp", "var_pop": "var_pop"}
#: Holistic aggregates a database may not window, by how a refusal names them.
_HOLISTIC_WINDOWS = {"count_distinct": "COUNT(DISTINCT …)", "median": "MEDIAN", "percentile_cont": "PERCENTILE_CONT"}


class CorrelatedReads(StrEnum):
    """Where a correlated subquery may read the outer row."""

    NOWHERE = "nowhere"
    WHERE = "where"  # a subquery's WHERE only
    JOIN_ON = "join_on"  # also a join's ON inside the subquery
    DERIVED_TABLE = "derived_table"  # also a derived table inside the subquery


#: A name most databases read unquoted: a letter or ``_``, then letters, digits or ``_``.
GENERIC_UNQUOTED_NAME = re.compile(r"[^\W\d]\w*")


class SqlDialect(BaseModel):
    """One database's quirks: neutral AST defaults, a typed refusal where a database's own SQL is needed."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    sqlglot_name: str = "postgres"
    ds_type_aliases: frozenset[str] = frozenset()
    #: This datasource type is Tier-1: declared by each type's own class, never inherited.
    tier1: ClassVar[bool] = False
    explain_prefix: str | None = "EXPLAIN"
    log10_native: bool = False
    log2_native: bool = False

    #: An ORDER BY item can state ``NULLS FIRST`` / ``NULLS LAST`` (else NULL sorts lowest).
    nulls_clause: bool = True
    #: A session setting can change the default NULL placement (else NULL sorts lowest).
    session_null_order: ClassVar[bool] = True
    #: The holistic aggregates the database evaluates under ``OVER`` (``count_distinct``, ``median``,
    #: ``percentile_cont``).
    windowed_holistic: ClassVar[frozenset[str]] = frozenset()

    # Whether NUMERIC/DECIMAL is stored exactly (False: SQLite's numeric affinity).
    exact_decimal_native: bool = True
    #: The database enforces primary-key and unique constraints (every dialect states it).
    enforces_unique_keys: ClassVar[bool]

    # ``AVG`` over integers is not a full-precision fraction, so a non-DOUBLE input is read as ``avg_input_type``.
    integer_avg: bool = False
    avg_input_type: str = "FLOAT"

    # Identifier budget in bytes (``None`` = unbounded); defaults to Postgres, the tightest.
    max_identifier_bytes: int | None = 63

    # Oracle/T-SQL name the call: sqlglot mis-spells theirs.
    approx_count_distinct_native: bool = False
    # A native approximate percentile taking any fraction (``APPROX_PERCENTILE`` / ``APPROX_QUANTILE``).
    approx_percentile_native: bool = False
    approx_count_distinct_anonymous_name: str | None = None

    # A rejected ``statement_timeout_sql`` is rolled back and reported instead of raised.
    statement_timeout_best_effort: bool = False

    #: Where a correlated subquery may read the outer row; it selects a to-many restriction's form.
    correlated_reads: CorrelatedReads = CorrelatedReads.WHERE

    # Whether setting the statement timeout depends on the server profile (probed only then).
    timeout_reads_profile: bool = False

    # The server's profile, when SQL generation reads it (``profile_needed``); unknown otherwise.
    server_profile: ServerProfile = ServerProfile()

    # An ``IN`` subquery and its joins run once on the initiator (``GLOBAL``): exact over shards.
    global_in_subqueries: bool = False

    # ``ROW_NUMBER()`` rejects an empty window, so ``row_number`` orders by a constant.
    row_number_needs_order: bool = False

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        cls.tier1 = bool(cls.__dict__.get("tier1", False))

    def joined_operand_column(self, value: Expression, *, compound: bool = False) -> Expression:  # NOSONAR(S1172) — hook signature
        """A joined relation's operand column (``compound``: of an array, map or tuple type), read NULL where an outer
        join pads its side (default unchanged)."""
        return value

    @staticmethod
    def compound_type(datatype: Optional[DataType], db_type: Optional[str]) -> bool:
        """Whether a field of ``datatype`` (raw type ``db_type``) holds an array, map, tuple or variant."""
        return datatype is DataType.ARRAY or (db_type is not None and _COMPOUND_DB_TYPE.match(db_type) is not None)

    def emulates_full_join(self, *, equality: bool) -> bool:
        """Whether a ``FULL JOIN`` runs as its two outer halves here (``equality``: its condition holds an equality of
        both sides' columns)."""
        del equality
        return False

    # URL scheme (``None`` = datasource type; its ``+driver`` is the default driver), extra URL
    # backends served, the pip extra, the drivers it installs (driver → distribution) and the
    # event-loop classes each driver's async mode refuses; read through ``driver_facts``.
    url_scheme: str | None = None
    url_backend_aliases: frozenset[str] = frozenset()
    install_extra: str | None = None
    extra_drivers: dict[str, str] = Field(default_factory=dict)
    refused_loops: dict[str, frozenset[str]] = Field(default_factory=dict)

    # SQLAlchemy backend names (``engine.dialect.name``) whose structure this dialect reflects.
    sa_backend_names: frozenset[str] = frozenset()

    # Declared-INT columns may store non-integers (SQLite affinity): ingestion probes them.
    probes_integer_affinity: bool = False

    # Dates live in TEXT columns: a stored DATE/TIMESTAMP over live TEXT is no drift.
    temporal_text_compatible: bool = False

    # Cursor metadata carries column types; when not, types are read off a row, so an empty result has none.
    cursor_reports_types: bool = True

    # Rows a ``result_census_select`` samples.
    result_census_rows: int | None = None

    # The Inspector's PK is final: an empty one means "no PK", never an INFORMATION_SCHEMA retry.
    primary_key_inspector_only: bool = False

    # The deprecated string schema methods' tokens are ``catalog.schema``; elsewhere a dot is part of the name.
    catalog_qualified_schema_tokens: bool = False

    # The database's own catalogs, never ingested (lower-case).
    system_catalogs: ClassVar[frozenset[str]] = frozenset()

    # The database's own schemas, never ingested: by exact denoted name, …
    system_schemas: ClassVar[frozenset[str]] = frozenset()
    # … in any case (lower-case here), where the database reserves the name in every case, …
    system_schemas_any_case: ClassVar[frozenset[str]] = frozenset()
    # … or by prefix (per-session temp schemas).
    system_schema_prefixes: ClassVar[tuple[str, ...]] = ()

    # Whether quoting an identifier changes which object it names, and how an unquoted one is folded.
    identifier_folding: ClassVar[IdentifierFolding] = "none"
    # The names the database reads unquoted; any other is emitted quoted (``None``: ``GENERIC_UNQUOTED_NAME``, and
    # sqlglot's quoting alone).
    unquoted_name: ClassVar[re.Pattern[str] | None] = None
    # Whether reflection reports a STRUCT's subfields as ``parent.child`` columns after the parent.
    reflects_struct_subfields: ClassVar[bool] = False

    # Whether a ``SELECT`` needs a ``FROM``; one without reads the one-row ``dual``.
    select_needs_from: ClassVar[bool] = False

    # Node → how this dialect's sqlglot generator renders it on every sqlglot release, given sqlglot's own rendering.
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {}
    # Function name → how this dialect's sqlglot parser builds that call on every release.
    builder_pins: ClassVar[dict[str, BuilderPin]] = {}
    # Marks, after this dialect's sqlglot parse, what only some releases' parser records.
    parse_pin: ClassVar[ParsePin | None] = None
    # Escapes inside a quoted name this dialect's sqlglot tokenizer reads on every release.
    identifier_escapes: ClassVar[tuple[str, ...]] = ()

    # How the database compares names, where no server or session setting decides it.
    name_equality: ClassVar[NameEquality] = NameEquality()

    transaction_mode: ClassVar[TransactionMode] = "driver"

    # The only drivers SLayer serves this type through (``None``: any), by URL ``+driver`` part.
    supported_drivers: ClassVar[frozenset[str] | None] = None

    # ``make_connection_read_only`` reads the server profile, filled on the connection's engine first.
    read_only_reads_profile: ClassVar[bool] = False

    # The statement making the current transaction read-only, guarding type probes; ``None`` without one.
    read_only_transaction_sql: ClassVar[str | None] = None

    def reads_unquoted(self, name: str) -> bool:
        """Whether the database reads ``name`` unquoted (reserved words aside)."""
        return (self.unquoted_name or GENERIC_UNQUOTED_NAME).fullmatch(str(name)) is not None

    def unquoted_identifier(self, name: str) -> str:
        """The exact name the database resolves ``name``, written unquoted, to."""
        if self.identifier_folding == "upper":
            return str(name).upper()  # SQLAlchemy's ``quoted_name.upper()`` returns a quoted name unchanged
        return ascii_lower(name) if self.identifier_folding == "lower" else name

    @property
    def ossie_token(self) -> str:
        """The Ossie dialect token of this dialect's SQL: its sqlglot name, upper-cased."""
        return self.sqlglot_name.upper()

    @property
    def default_driver(self) -> str | None:
        """The default driver: ``url_scheme``'s ``+driver`` part."""
        return _scheme_driver(self.url_scheme)

    def driver_facts(self, ds_type: str | None) -> DriverFacts:
        """``ds_type``'s driver facts: this dialect's when it serves ``ds_type``, else only ``ds_type`` as scheme."""
        if ds_type is None or ds_type not in self.ds_type_aliases:
            return DriverFacts(url_scheme=ds_type)
        return DriverFacts(
            url_scheme=self.url_scheme or ds_type,
            url_backend_aliases=self.url_backend_aliases,
            install_extra=self.install_extra,
            extra_drivers=self.extra_drivers,
            refused_loops=self.refused_loops,
        )

    @property
    def backslash_escapes_strings(self) -> bool:
        """Whether string literals treat backslash as an escape; feeds Mode-A ``{var}`` escaping."""
        return _sqlglot_backslash_escapes(self.sqlglot_name)

    @property
    def identifier_masking_lexis(self) -> SqlLexis:
        """Lexical rules for the identifier masker, including this dialect's identifier quotes."""
        return _identifier_masking_lexis(self.sqlglot_name, self._identifier_quote_anchors())

    def masked(self, sql: str) -> MaskedSql:
        """``sql`` to be masked (once, on first read) by this dialect's identifier masking lexis."""
        return MaskedSql(sql=sql, lexis=self.identifier_masking_lexis)

    def declared_cast_type(self, dt: Optional[DataType]) -> Optional[DataType]:
        """The CAST target for a value of type ``dt`` (``None`` skips the cast)."""
        return dt

    # Vendor-only types sqlglot parses for every dialect; a dialect lists the ones it has.
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset()
    #: The unsigned types this database has.
    unsigned_cast_types: ClassVar[frozenset[DType]] = frozenset()
    #: Whether this database has typed arrays (``CAST(x AS INT[])``).
    array_cast_types: ClassVar[bool] = False

    def cast_type_supported(self, data_type: exp.DataType) -> bool:
        """Whether this dialect can express a CAST to ``data_type``."""
        t = data_type.this
        if t is exp.DataType.Type.ARRAY:
            return self.array_cast_types and all(
                self.cast_type_supported(e) for e in data_type.expressions if isinstance(e, exp.DataType))
        if t in UNSIGNED_CAST_TYPES:
            return t in self.unsigned_cast_types
        return t not in VENDOR_ONLY_CAST_TYPES or t in self.vendor_cast_types

    def author_cast_type(self, built: exp.DataType, *, parts: CastTypeParts) -> exp.DataType:  # NOSONAR(S1172) — hook parameter read by dialect overrides
        """The type an author's cast to ``parts`` means, ``built`` as this dialect reads it; default: ``built``."""
        return built

    def cast_type_renders(self, data_type: exp.DataType) -> bool:
        """Whether a CAST to ``data_type`` renders here keeping what the author wrote."""
        return _renders_losslessly(data_type, dialect=self)

    #: Type names holding an instant, kept as ``db_type`` and ingested as ``DateTimeTz`` (BigQuery ``TIMESTAMP``).
    zoned_timestamp_db_types: ClassVar[frozenset[str]] = frozenset()
    def is_zoned_db_type(self, db_type: Optional[str]) -> bool:
        """Whether a column of ``db_type`` holds a zoned instant on this dialect."""
        return bool(db_type) and db_type.split("(")[0].strip().upper() in self.zoned_timestamp_db_types

    #: The instant type reads as its UTC wall clock where SLayer's timestamp is naive (BigQuery).
    naive_instant_reads: ClassVar[bool] = False

    #: Default text equality ignores case (MySQL, MariaDB, SQL Server): an absent-value check then also folds
    #: accents and trailing spaces, over-folding only where the database does not (it may miss, never invent, one).
    folds_text_equality: ClassVar[bool] = False

    def holds_instant(self, *, datatype: Optional[DataType], db_type: Optional[str]) -> bool:
        """Whether a field of ``datatype`` over a column of ``db_type`` holds instants."""
        return datatype is DataType.DATETIME_TZ or self.is_zoned_db_type(db_type)

    def is_instant_db_type(self, type_name: str) -> bool:
        """Whether a column of database type ``type_name`` holds an instant (ingested ``DateTimeTz``)."""
        return self.is_zoned_db_type(unwrap_clickhouse_wrapper_str(type_name))

    def read_column(self, column: Expression, *, zoned: bool) -> Expression:  # NOSONAR(S1172) — hook parameter read by dialect overrides
        """A column as SLayer reads it; default: as stored."""
        return column

    #: Type names holding a currency amount that reads as a number only through ``read_field`` (lower case).
    money_db_types: ClassVar[frozenset[str]] = frozenset()

    def is_money_db_type(self, db_type: Optional[str]) -> bool:
        """Whether a column of ``db_type`` holds a currency amount read through ``read_field``."""
        return bool(db_type) and db_type.strip().lower() in self.money_db_types

    def read_field(self, value: Expression, *, money: bool) -> Expression:  # NOSONAR(S1172) — hook parameter read by dialect overrides
        """A field's whole read, ``money`` per ``is_money_db_type``; default: as read."""
        return value

    def read_list_position(self, column: Expression) -> Expression:
        """A list element's position column as SLayer reads it; default: as its relation names it."""
        return column

    # Time zones (queries/time-zones): a stage renders through a copy carrying its zone and its "now".
    time_zone: Optional[str] = None
    zone_now: Optional[datetime] = None

    def database_clock(self, node: Expr) -> Optional[ClockCall]:
        """The clock call ``node`` is in this database's SQL; ``None``: it reads no clock."""
        return generic_clock_call(node)

    def clock_reading(self, call: ClockCall) -> Expression:
        """``call`` as this stage's one clock reading in its zone (``zone_now`` set)."""
        now = self.zone_now
        assert now is not None
        day = now.date() + timedelta(days=call.days)
        if call.reading == "time":
            return self.build_time_literal(now.time())
        if call.reading == "date":
            return self.build_temporal_literal(value=day, dt=DataType.DATE)
        value = now if call.name == "now" else datetime.combine(day, time())
        return self.build_temporal_literal(value=value, dt=DataType.DATETIME)

    def zoned(self, *, zone: Optional[str], now: Optional[datetime]) -> Self:
        """This dialect rendering a stage in ``zone`` (``None``: no conversion) whose wall-clock "now" is ``now``."""
        if zone == self.time_zone and now == self.zone_now:
            return self
        return self.model_copy(update={"time_zone": zone, "zone_now": now if zone is not None else None})

    def zoned_timestamp_cast(self, value: Expression) -> Optional[Expression]:  # NOSONAR(S1172) — hook signature
        """A declared timestamp cast under this stage's zone when a plain ``CAST`` would lose it; ``None``: plain."""
        return None

    def civil_read(self, value: Expression) -> Expression:
        """A ``DateTime`` read as stored under this stage's zone (``civil`` or undeclared), its wall clock kept in the
        type converted values have; default: as stored."""
        return value

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:  # NOSONAR(S1172) — hook signature
        """``value`` as naive ``target`` wall clock: from naive ``source`` wall clock, or from an instant (``source``
        ``None``). Default: refused, a Tier-2 database cannot convert."""
        raise TimeZoneError(
            f"{self.database_name} cannot convert timestamps to time zone {target.key!r}; run the query without "
            f"time_zone, or read only Date, civil or undeclared fields.", zone=target.key,
        )

    def zoned_cast(self, value: Expression) -> Expression:
        """A cast to a zoned timestamp, under this stage's zone: that instant's wall clock there."""
        return value if self.time_zone is None else self.convert_zone(value, source=None, target=ZoneInfo(self.time_zone))

    def instant_literal(self, value: datetime) -> Optional[Expression]:  # NOSONAR(S1172) — hook signature
        """The UTC instant ``value`` (naive) in the database's instant type; ``None`` when it cannot be written."""
        return None

    def converted_zones(self, statement: Expr, *, zones: Iterable[str]) -> list[str]:  # NOSONAR(S1172) — hook signature
        """Of ``zones``, those ``statement`` converts between; default: all of them."""
        return sorted(zones)

    def zone_probe(self, zone: ZoneInfo) -> Optional[exp.Select]:  # NOSONAR(S1172) — hook signature
        """A statement whose one value is NULL when the server cannot resolve ``zone``; ``None``: no check needed."""
        return None

    def unresolved_zone_error(self, zone: ZoneInfo) -> TimeZoneError:
        return TimeZoneError(f"{self.database_name} cannot resolve time zone {zone.key!r}.", zone=zone.key)

    def try_cast_type(self, to: exp.DataType, *, data_type: DataType) -> exp.DataType:  # NOSONAR(S1172) — hook parameter read by dialect overrides
        """The portable ``TRY_CAST`` target of a cast to ``data_type``; default: the database's own type."""
        return to

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:  # NOSONAR(S1172) — hook signature
        """``TRY_CAST``: NULL for an input the cast cannot convert; the input is read as text first."""
        self.refuse("try_cast")

    #: Integer types narrower than INT this database only has as aliases of a wider one.
    aliased_integer_types: ClassVar[frozenset[DType]] = frozenset()

    def build_integer_try_cast(self, value: Expression, to: exp.DataType, *, source: Optional[DataType]) -> Expression:
        """``TRY_CAST`` to an integer type: integer text, or a number rounded half away from zero, in the target's
        range; else NULL. ``source``: ``CastKey.numeric_source``."""
        if kind_of(source) is not TypeKind.DOUBLE:
            return self.build_integer_text_try_cast(as_text(value), to)
        wide = to.this in WIDE_INTEGER_BOUNDS
        low, high = WIDE_INTEGER_BOUNDS.get(to.this, (INT64_BOUNDS[0], INT64_BOUNDS[1] + 1))
        rounded = self.round_half_away(value, 0)
        # Power-of-two bounds compare exactly with a double and an exact number alike.
        in_range = exp.And(
            this=exp.GTE(this=operand_copy(rounded), expression=self.integer_bound(low)),
            expression=exp.LT(this=operand_copy(rounded), expression=self.integer_bound(high)),
        )
        # The guard sits inside the cast: a database folding a constant cast never sees an out-of-range one.
        whole = exp.Cast(this=case((in_range, rounded)), to=to.copy() if wide else exp.DataType.build("BIGINT"))
        return self.build_integer_text_try_cast(as_text(whole), to)

    def integer_bound(self, bound: int) -> Expression:
        """An integer range bound, exact: outside BIGINT a DECIMAL (not every parser takes it bare), past any DECIMAL
        a double (a power of two is exact there)."""
        if INT64_BOUNDS[0] <= bound <= INT64_BOUNDS[1]:
            return lit(bound)
        if abs(bound) < 10 ** DEFAULT_DECIMAL_PRECISION:
            return exp.Cast(this=lit(str(bound)), to=self.decimal_type(DEFAULT_DECIMAL_PRECISION, 0))
        magnitude = exp.Literal.number(f"{abs(bound)}e0")
        return exp.Neg(this=magnitude) if bound < 0 else magnitude

    #: Whether the database's own cast of a number to an integer or DECIMAL type rounds half away from zero.
    number_cast_rounds: ClassVar[bool] = False
    #: Whether the database's own cast to ``VARCHAR(n)`` keeps the first ``n`` characters.
    varchar_cast_truncates: ClassVar[bool] = False

    def decimal_type(self, precision: int, scale: int) -> exp.DataType:
        """``DECIMAL(precision, scale)`` in this database's spelling."""
        return exp.DataType.build(f"DECIMAL({precision}, {scale})")

    #: Whether ``ROUND`` / ``TRUNC`` of a decimal keep the input's scale rather than taking the digit count's.
    round_keeps_scale: ClassVar[bool] = False

    def quotient_dividend_type(self, scale: int, *, dividend: Expression) -> exp.DataType:  # NOSONAR(S1172) — hook signature
        """The decimal a rounded quotient's ``dividend`` is carried in."""
        return self.decimal_type(FIXED_DECIMAL_PRECISION, scale)

    def build_decimal_quotient(
        self, dividend: Expression, divisor: Expression, *, digits: int, truncate: bool,
    ) -> Expression:
        """``round|trunc(dividend / divisor, digits)`` in decimal: the dividend carried to ``digits + 10`` fractional
        digits, a native division, the rounding, and a cast to scale ``digits`` where ``ROUND`` keeps its input's."""
        wide = self.build_cast(dividend, self.quotient_dividend_type(max(digits, 0) + QUOTIENT_GUARD_DIGITS,
                                                                     dividend=dividend))
        quotient = exp.Div(this=wide, expression=exp.Nullif(this=divisor, expression=lit(0)))
        if truncate:
            rounded = self.build_trunc(quotient, lit(digits), integer=False)
        else:
            rounded = self.build_round(quotient, lit(digits), floating=False) or exp.Round(
                this=quotient, decimals=lit(digits))
        if not self.round_keeps_scale:
            return rounded
        return self.build_cast(rounded, self.decimal_type(FIXED_DECIMAL_PRECISION, max(digits, 0)))

    def exact_decimal_literal(self, literal: Expression, value: Decimal) -> Expression:  # NOSONAR(S1172) — hook signature
        """A fractional literal ``value`` taking part in a ``Decimal`` operation; default: the bare literal is exact."""
        return literal

    # ``Decimal`` hooks: a database with a native decimal type computes them as written (``None``: its own operator).
    def read_decimal(self, column: Expression) -> Expression:
        """A ``Decimal`` field's column as SLayer reads it."""
        return column

    def carry_decimal(self, value: Expression) -> Expression:
        """A ``Decimal`` value as a column of its relation carries it."""
        return value

    def decimal_as_float(self, value: Expression) -> Expression:
        """A ``Decimal`` operand of an operation typed ``Float``."""
        return value

    def build_decimal_arithmetic(self, op: DecimalArithmeticOp, operands: Sequence[Expression]) -> Optional[Expression]:  # NOSONAR(S1172) — hook signature
        """``+ - * %`` (and unary ``-``) typed ``Decimal``."""
        return None

    def build_decimal_comparison(
        self, op: DecimalComparisonOp, left: Expression, right: Expression,  # NOSONAR(S1172) — hook signature
    ) -> Optional[Expression]:
        """A comparison with a ``Decimal`` operand."""
        return None

    def carries_decimal(self, value: Expression) -> bool:  # NOSONAR(S1172) — hook signature
        """Whether ``value`` is a ``Decimal`` as ``carry_decimal`` marks it."""
        return False

    def typed_comparisons(self, predicate: Expression) -> Expression:
        """``predicate``, rendered as written, with each comparison of a ``Decimal`` it carries compared as one."""
        def compare(node: Expression) -> Expression:
            op = _COMPARISON_OPS.get(type(node))
            if op is None:
                return node
            left, right = node.this.unnest(), node.expression.unnest()
            if not (self.carries_decimal(left) or self.carries_decimal(right)):
                return node
            built = self.build_decimal_comparison(op, left, right)
            return built if built is not None else node
        return predicate.transform(compare)

    def build_decimal_scalar(self, name: DecimalScalarName, args: Sequence[Expression]) -> Optional[Expression]:
        """``abs`` / ``ceil`` / ``floor`` / ``round`` / ``trunc`` / ``mod`` typed ``Decimal``."""
        return self.build_decimal_arithmetic("%", args) if name == "mod" else None

    def build_decimal_aggregate(self, name: DecimalAggregateName, value: Expression) -> Optional[Expression]:  # NOSONAR(S1172) — hook signature
        """``sum`` / ``min`` / ``max`` over a ``Decimal``, as an aggregate and under ``OVER``."""
        return None

    def build_sum(self, value: Expression, *, data_type: Optional[DataType]) -> Expression:
        """``SUM(value)`` over a value of ``data_type``."""
        exact = self.build_decimal_aggregate("sum", value) if data_type is DataType.DECIMAL else None
        return exact if exact is not None else exp.Sum(this=value)

    def decimal_cells(self, rows: list[dict[str, Any]], *, columns: Sequence[str]) -> list[dict[str, Any]]:  # NOSONAR(S1172) — hook signature
        """``rows`` with each cell of the ``Decimal`` ``columns`` as a decimal value; default: the driver's own."""
        return rows

    def planned_cells(
        self, rows: list[dict[str, Any]], *, column_types: Mapping[str, DataType],  # NOSONAR(S1172) — hook signature
    ) -> list[dict[str, Any]]:
        """``rows`` with each cell read as its column's planned type where the driver returns another; default: the
        driver's own."""
        return rows

    def result_statement(self, statement: Expr, *, lists: Mapping[str, Optional[DataType]]) -> Expr:  # NOSONAR(S1172) — hook signature
        """The statement executed for ``statement``, whose outer columns ``lists`` names are lists (with their element
        types); default: itself, the driver returning lists as they are."""
        return statement

    def list_cells(
        self, rows: list[dict[str, Any]], *, columns: Mapping[str, Optional[DataType]],  # NOSONAR(S1172) — hook signature
    ) -> list[dict[str, Any]]:
        """``rows`` with each cell of the list ``columns`` (by element type) as a list; default: the driver's own."""
        return rows

    def build_fixed_decimal_cast(self, value: Expression) -> Expression:
        """A declared ``Decimal`` over a non-decimal number: ``DECIMAL(38, 9)``, rounded half away from zero."""
        precision, scale = FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE
        return self.build_decimal_cast(value, self.decimal_type(precision, scale), precision=precision, scale=scale,
                                       source=DataType.FLOAT, try_=False)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,  # NOSONAR(S1172) — hook signature
    ) -> Optional[Expression]:
        """``round(value, digits)``; ``floating``: ``value`` is a DOUBLE; ``integer``: certainly an integer. ``None``:
        the database's own ``ROUND`` has the reference meaning."""
        return None

    def exact_tie_round(self, value: Expression, digits: Expression) -> Expression:
        """Ossie's floating-point ``round``: ``SIGN(x) * (FLOOR(y) + (y - FLOOR(y) >= 0.5)) / f``, ``y = ABS(x) * f``,
        so a tie exact as stored rounds away from zero (negative digits divide by an exact power of ten instead). A
        value already whole at the scale (``y`` ≥ 2^52, infinity included) stays itself, so ``y`` never overflows; past
        a double's ±308 decimal exponents a finite value is itself, or 0 to the left."""
        known = literal_int(digits)
        limit = _DOUBLE_DECIMAL_EXPONENT
        finite = exp.LTE(this=exp.Abs(this=value.copy()), expression=exp.Literal.number("1.7976931348623157E308"))
        left_of_every_digit = case((finite, exp.Mul(this=operand_copy(value), expression=lit(0))), default=value.copy())
        if known is not None and known > limit:
            return value.copy()
        if known is not None and known < -limit:
            return left_of_every_digit
        rounded = self._exact_tie_rounded(value, digits, known)
        if known is not None:
            return rounded
        return case((exp.GT(this=digits.copy(), expression=lit(limit)), value.copy()),
                    (exp.LT(this=digits.copy(), expression=lit(-limit)), left_of_every_digit), default=rounded)

    def _exact_tie_rounded(self, value: Expression, digits: Expression, known: Optional[int]) -> Expression:
        if known is None:
            up = self._tie_at(value, exp.Pow(this=lit(10), expression=digits.copy()), scaled_up=True)
            down = self._tie_at(value, exp.Pow(this=lit(10), expression=exp.Neg(this=operand_copy(digits))),
                                scaled_up=False)
            return case((exp.GTE(this=digits.copy(), expression=lit(0)), up), default=down)
        # Exact as an integer up to 10^22; past it a double literal, not a long one.
        factor = lit(10 ** abs(known)) if abs(known) <= 22 else exp.Literal.number(f"1E{abs(known)}")
        return self._tie_at(value, factor, scaled_up=known >= 0)

    def _tie_at(self, value: Expression, factor: Expression, *, scaled_up: bool) -> Expression:
        magnitude = exp.Abs(this=value.copy())
        y = (exp.Mul(this=magnitude, expression=factor.copy()) if scaled_up
             else exp.Div(this=magnitude, expression=factor.copy()))
        whole = exp.Floor(this=y.copy())
        fraction = exp.Sub(this=y, expression=whole.copy())
        step = case((exp.GTE(this=fraction, expression=exp.Literal.number("0.5")), lit(1)), default=lit(0))
        units = exp.Paren(this=exp.Add(this=whole, expression=step))
        back = exp.Div(this=units, expression=factor.copy()) if scaled_up else exp.Mul(this=units, expression=factor.copy())
        rounded = exp.Mul(this=exp.Sign(this=value.copy()), expression=exp.Paren(this=back))
        if not scaled_up:
            return rounded
        whole_already = exp.GTE(this=exp.Abs(this=value.copy()),
                                expression=exp.Div(this=exp.Literal.number("4503599627370496E0"), expression=factor))
        return case((whole_already, value.copy()), default=rounded)

    def build_trunc(self, value: Expression, digits: Expression, *, integer: bool) -> Expression:  # NOSONAR(S1172) — hook signature
        """``value`` truncated toward zero to ``digits`` fractional digits (negative: left of the point);
        ``integer``: ``value`` is certainly an integer."""
        return self.rewrite_target_ast(exp.Trunc(this=value.copy(), decimals=digits.copy()))

    def build_sign(self, value: Expression) -> Expression:
        """``value``'s sign, -1, 0 or 1, in a type that keeps a decimal product exact."""
        return exp.Sign(this=value.copy())

    def rounded_trunc(self, value: Expression, digits: Expression, *, integer: bool, exact: bool = False) -> Expression:
        """``trunc(value, digits)`` from ``ROUND`` (``exact``: from :meth:`exact_tie_round`): a rounding away from
        zero steps one unit back toward it. An integer takes exact remainder arithmetic instead: ``ROUND`` and ``ABS``
        overflow at its type's limits."""
        if integer:
            return self.integer_trunc(value, digits)

        def round_to(v: Expression, d: Expression) -> Expression:
            return self.exact_tie_round(v, d) if exact else exp.Round(this=v.copy(), decimals=d.copy())

        rounded = round_to(value, digits)
        known = literal_int(digits)
        # An exact literal within DECIMAL's 38 digits; past them the unit is 0 or infinite and ROUND alone answers.
        unit = (exp.Literal.number(format(Decimal(1).scaleb(-known), "f")) if known is not None and -37 <= known <= 38
                else exp.Pow(this=lit(10), expression=exp.Neg(this=operand_copy(digits))))
        back = exp.Sub(this=rounded.copy(), expression=exp.Mul(this=self.build_sign(value), expression=unit))
        away = exp.GT(this=exp.Abs(this=rounded.copy()), expression=exp.Abs(this=value.copy()))
        return case((away, round_to(back, digits)), default=rounded)

    #: The widest integer type, and the most places ``10^places`` it holds: a wider power exceeds every integer.
    _WIDEST_INTEGER: ClassVar[tuple[str, int]] = ("BIGINT", 18)

    def integer_trunc(self, value: Expression, digits: Expression) -> Expression:
        """An integer truncated toward zero: itself for ``digits`` ≥ 0, else less its remainder by ``10^-digits``
        (``%`` keeps the dividend's sign); 0 past the widest integer's places."""
        widest, places = self._WIDEST_INTEGER

        def less_remainder(unit: Expression) -> Expression:
            return exp.Sub(this=operand_copy(value), expression=self.build_modulo(operand_copy(value), unit, True))

        zero = exp.Mul(this=operand_copy(value), expression=lit(0))
        known = literal_int(digits)
        if known is not None:
            if known >= 0:
                return value.copy()
            return zero if -known > places else less_remainder(lit(10 ** -known))
        # Exact as text ('1' and -digits zeros): a floating POWER is not, past 10^22.
        text = self.char_substring(lit("1" + "0" * places), lit(1), exp.Sub(this=lit(1), expression=digits.copy()))
        unit = exp.Cast(this=text, to=exp.DataType.build(widest))
        return case((exp.GTE(this=digits.copy(), expression=lit(0)), value.copy()),
                    (exp.LT(this=digits.copy(), expression=lit(-places)), zero), default=less_remainder(unit))

    def round_half_away(self, value: Expression, digits: int) -> Expression:
        """``value`` rounded to ``digits`` fractional digits, an exact tie away from zero."""
        return exp.Round(this=value.copy(), decimals=lit(digits))

    def number_to_boolean(self, value: Expression) -> Expression:
        """A number as a boolean: true exactly when it is not zero."""
        return exp.NEQ(this=operand_copy(value), expression=lit(0))

    def build_author_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
        temporal: Optional[DataType] = None,  # NOSONAR(S1172) — hook parameter read by dialect overrides
        decimal: bool = False,
    ) -> Expression:
        """An author's ``CAST`` / ``TRY_CAST``, one meaning on every dialect; ``source``: ``CastKey.numeric_source``,
        ``temporal``: ``CastKey.temporal_source``, ``decimal``: ``CastKey.decimal_source``."""
        if to.is_type(exp.DataType.Type.BOOLEAN) and source is not None:
            return self.number_to_boolean(value)
        length = text_length(to)
        if length is not None:
            return self.build_varchar_cast(value, length)
        parts = decimal_parts(to)
        if parts == (None, None):
            return self._bare_decimal_cast(value, to, source=source, try_=try_, decimal=decimal)
        if parts is not None:
            precision, scale = parts[0] or DEFAULT_DECIMAL_PRECISION, parts[1] or 0
            if to.is_type(exp.DataType.Type.DECIMAL) and None in parts:
                to = self.decimal_type(precision, scale)
            return self.build_decimal_cast(value, to, precision=precision, scale=scale, source=source, try_=try_)
        integer = to.this in exp.DataType.INTEGER_TYPES
        if try_ and integer:
            return self.build_integer_try_cast(value, to, source=source)
        if source is DataType.FLOAT and integer and not self.number_cast_rounds:
            value = self.round_half_away(value, 0)
        return self.build_try_cast(value, to) if try_ else self.build_cast(value, to)

    def _bare_decimal_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool, decimal: bool,
    ) -> Expression:
        """A bare ``DECIMAL`` / ``NUMERIC``: a ``Decimal`` unchanged, else ``DECIMAL(38, 9)``; a vendor decimal type
        (``BIGNUMERIC``) keeps the database's own conversion."""
        if to.this is exp.DataType.Type.BIGDECIMAL:
            return self.build_try_cast(value, to) if try_ else self.build_cast(value, to)
        if decimal:
            text = number_literal_text(value)
            return value if text is None else self.exact_decimal_literal(value, Decimal(text))
        precision, scale = FIXED_DECIMAL_PRECISION, FIXED_DECIMAL_SCALE
        fixed = (self.decimal_type(precision, scale) if to.this is exp.DataType.Type.DECIMAL
                 else exp.DataType(this=to.this, expressions=[exp.DataTypeParam(this=lit(precision)),
                                                              exp.DataTypeParam(this=lit(scale))]))
        return self.build_decimal_cast(value, fixed, precision=precision, scale=scale, source=source, try_=try_)

    def build_varchar_cast(self, value: Expression, length: int) -> Expression:
        """A cast to ``VARCHAR(length)``: the first ``length`` characters."""
        if not self.varchar_cast_truncates:
            value = self.char_substring(as_text(value), lit(1), lit(length))
        return self.build_cast(value, exp.DataType.build(f"VARCHAR({length})"))

    def build_decimal_cast(
        self, value: Expression, to: exp.DataType, *, precision: int, scale: int, source: Optional[DataType],  # NOSONAR(S1172) — hook parameter read by dialect overrides
        try_: bool,
    ) -> Expression:
        """A cast to ``DECIMAL(precision, scale)``: a number or numeric text rounded to ``scale`` half away from zero;
        ``TRY_CAST``: NULL past ``precision``."""
        convert = self.build_try_cast if try_ else self.build_cast
        if source is None and not self.decimal_text_exponent:
            text = exp.Trim(this=self.decimal_cast_text(value))
            name = bind_name(text)
            shifted = with_shifted_digits(self, text=exp.Upper(this=name.copy()), body=_plain_decimal_text)
            body = case((self.build_ilike(name, lit("%e%")), convert(shifted, to.copy())),
                        default=convert(name.copy(), to.copy()))
            return self.bind(text, body, name=name)
        if source is DataType.FLOAT and not self.number_cast_rounds:
            value = self.round_half_away(value, scale)
        return convert(value, to)

    #: Whether the database's own cast of text to a DECIMAL type reads an exponent (``1.2345e1``).
    decimal_text_exponent: ClassVar[bool] = True

    def decimal_cast_text(self, value: Expression) -> Expression:
        """The text a cast to DECIMAL reads, where the database reads no exponent."""
        return value.copy()

    def bind(self, value: Expression, body: Expression, *, name: exp.Column) -> Expression:
        """``body`` reading ``value`` as the column ``name`` (from ``bind_name``): here a copy of ``value`` at each
        read."""
        atom = isinstance(value, (exp.Column, exp.Literal, exp.Func, exp.Paren, exp.Null, exp.Boolean))

        def read(node: Expression) -> Expression:
            if isinstance(node, exp.Column) and not node.table and node.name == name.name:
                return value.copy() if atom else exp.Paren(this=value.copy())
            return node

        return body.transform(read)

    def bind_steps(self, steps: Sequence[BoundStep], body: Expression) -> Expression:
        """``body`` reading each step's value as its name, each step reading earlier ones: ``bind`` nested in
        order."""
        for step in reversed(steps):
            body = self.bind(step.value, body, name=step.name)
        return body

    def integer_text(self, text: Expression) -> Expression:
        """Whether ``text`` is integer text: an optional sign and digits, surrounding spaces ignored."""
        return self.build_regexp_like(text, parse_regex(INTEGER_TEXT_PATTERN), False)

    def build_integer_text_try_cast(self, text: Expression, to: exp.DataType) -> Expression:
        """Integer text (surrounding spaces ignored) through the database's ``TRY_CAST``, else NULL."""
        integer = self.integer_text(text)
        return case((integer, self.within_integer_range(self.build_try_cast(exp.Trim(this=text.copy()), to), to)))

    def within_integer_range(self, value: Expression, to: exp.DataType) -> Expression:
        """``value`` where it fits ``to``; checked only for a type this database has as an alias."""
        if to.this not in self.aliased_integer_types:
            return value
        low, high = NARROW_INTEGER_BOUNDS[to.this]
        return case((exp.Between(this=operand_copy(value), low=lit(low), high=lit(high)), value))

    def build_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """The author's ``CAST``; NULL stays NULL."""
        return exp.Cast(this=value, to=to)

    # A native case-insensitive ``ILIKE``; elsewhere it is ``LOWER(x) LIKE LOWER(p)``.
    ilike_native: ClassVar[bool] = False

    def build_ilike(self, value: Expression, pattern: Expression) -> Expression:
        if self.ilike_native:
            return exp.ILike(this=value, expression=pattern)
        return exp.Like(this=exp.Lower(this=value), expression=exp.Lower(this=pattern))

    # -- The portable library (spec: queries/scalar-functions, regex, json, string-matching) -------

    #: The library functions (and ``try_cast``) this dialect translates; any other is refused at plan time.
    library_functions: ClassVar[frozenset[str]] = frozenset()
    #: Functions this database has natively with the reference meaning, spelled as named (``REPEAT``, ``PI``, …).
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset()
    #: Whether ``GREATEST`` / ``LEAST`` return NULL when any argument is NULL.
    extremum_propagates_null: ClassVar[bool] = False
    #: How this engine spells the portable regex (``None``: it has no translation).
    regex_flavour: ClassVar[Optional[RegexFlavour]] = None
    #: This engine's JSON column types (a column of one is read natively by ``json_value``).
    json_db_types: ClassVar[frozenset[str]] = frozenset({"JSON"})
    #: Whether LIKE takes ``ESCAPE '\'`` (else backslash already escapes).
    like_escape_clause: ClassVar[bool] = True
    #: Whether ``[`` is a LIKE metacharacter (SQL Server).
    like_brackets: ClassVar[bool] = False

    def profile_needed(self, keys: Iterable[object]) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Whether rendering ``keys`` reads ``server_profile``."""
        return False

    def require_version(self, *, minimum: tuple[int, int, int], what: str, release: str) -> None:
        """Fail closed when the known server version is below ``minimum``; an unknown version emits."""
        version = self.server_profile.version
        if version is not None and version < minimum:
            raise ServerVersionError(
                summary=f"{what} needs {release} or later; the server reports version {'.'.join(map(str, version))}.",
                suggestion=f"Upgrade to {release}, or express the computation without {what}.",
            )

    def refuse(self, name: str) -> NoReturn:
        """The typed refusal of library construct ``name`` on this database."""
        raise library_refusal(name, database=self.database_name)

    def native(self, name: NativeFn, *args: Expression) -> exp.Anonymous:
        """``NAME(args)`` for a function in ``native_functions``; any other is refused."""
        if name not in self.native_functions:
            self.refuse(name.lower())
        return anon(name, *args)

    def char_length(self, value: Expression) -> Expression:
        """The length of ``value`` in characters."""
        return self.rewrite_target_ast(exp.Length(this=value.copy()))

    def char_substring(self, value: Expression, start: Expression, length: Expression) -> Expression:
        """``length`` characters of ``value`` from the 1-based ``start``."""
        return self.rewrite_target_ast(exp.Substring(this=value.copy(), start=start.copy(), length=length.copy()))

    def text_repeat(self, value: Expression, count: Expression) -> Expression:
        """``value`` repeated ``count`` (≥ 1) times."""
        return self.native("REPEAT", value, count)

    def truncate(self, value: Expression) -> Expression:
        """``value`` truncated toward zero."""
        return self.rewrite_target_ast(func("TRUNC", value))

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        """A library string function with its Postgres meaning (characters, never bytes)."""
        s = args[0]
        if fn in ("trim", "ltrim", "rtrim"):
            return self.trim_spaces(fn, s)
        if fn in ("left", "right"):
            return self._left_right(fn=fn, s=s, n=args[1])
        if fn == "starts_with":
            head = self.char_substring(s, lit(1), self.char_length(args[1]))
            return exp.EQ(this=self.binary_text(head), expression=self.binary_text(args[1]))
        if fn == "ends_with":
            p = args[1]
            start = case((exp.GTE(this=self.char_length(s), expression=self.char_length(p)),
                          exp.Add(this=exp.Sub(this=self.char_length(s), expression=self.char_length(p)),
                                  expression=lit(1))), default=lit(1))
            tail = self.char_substring(s, start, self.char_length(p))
            return exp.EQ(this=self.binary_text(tail), expression=self.binary_text(p))
        if fn == "contains":
            return exp.GT(this=self.text_position(s, args[1]), expression=lit(0))
        if fn in ("strpos", "instr"):
            return self.text_position(s, args[1])
        if fn == "replace":
            return self.rewrite_target_ast(func("REPLACE", *args))
        if fn in ("lpad", "rpad"):
            return self._pad(fn=fn, s=s, n=args[1], fill=pad_fill(args))
        if fn == "reverse":
            return self.native("REVERSE", s)
        if fn == "repeat":
            return self._non_positive_empty(args[1], self.text_repeat(s, args[1]), source=s)
        if fn == "concat_ws":
            return self.native("CONCAT_WS", *args)
        if fn == "chr":
            return self._code_point_guard(s, self.code_point_char(s))
        return self.first_code_point(s)

    def binary_text(self, value: Expression) -> Expression:
        """``value`` compared case- and accent-sensitively whatever its collation; default: as is."""
        return value.copy()

    def text_position(self, s: Expression, p: Expression) -> Expression:
        """The 1-based character position of the first ``p`` in ``s``, 0 when absent, compared binary."""
        return self.rewrite_target_ast(exp.StrPosition(this=self.binary_text(s), substr=self.binary_text(p)))

    def trim_spaces(self, fn: TrimFn, s: Expression) -> Expression:
        """Postgres ``trim`` / ``ltrim`` / ``rtrim``: spaces only, never other whitespace."""
        return self.rewrite_target_ast(func(fn.upper(), s))

    def _left_right(self, *, fn: TextFn, s: Expression, n: Expression) -> Expression:
        """Postgres ``left`` / ``right``: a negative count drops that many characters from the other end."""
        length = self.char_length(s)
        kept = exp.Add(this=length, expression=n.copy())
        if fn == "left":
            positive = self.char_substring(s, lit(1), n)
            negative = self.char_substring(s, lit(1), kept)
        else:
            positive = self.char_substring(s, exp.Add(this=exp.Sub(this=length.copy(), expression=n.copy()),
                                                      expression=lit(1)), n)
            negative = self.char_substring(s, exp.Sub(this=lit(1), expression=n.copy()), kept.copy())
        branches: list[tuple[Expression, Expression]] = [(any_null(s, n), exp.Null())]
        if fn == "right":
            branches.append((exp.GTE(this=n.copy(), expression=length.copy()), s.copy()))
        branches += [(exp.GTE(this=n.copy(), expression=lit(0)), positive),
                     (exp.GT(this=kept.copy(), expression=lit(0)), negative)]
        return case(*branches, default=lit(""))

    def _non_positive_empty(self, n: Expression, value: Expression, *, source: Expression) -> Expression:
        """``value``, or ``''`` for a count ≤ 0 (a NULL ``source`` stays NULL)."""
        count = literal_value(n)
        if count is not None:
            return value if count > 0 else case((exp.Not(this=any_null(source)), lit("")))
        return case((exp.LTE(this=n.copy(), expression=lit(0)), case((exp.Not(this=any_null(source)), lit("")))),
                    default=value)

    def _pad(self, *, fn: TextFn, s: Expression, n: Expression, fill: Expression) -> Expression:
        node = self.native("LPAD" if fn == "lpad" else "RPAD", s, n, fill)
        return self._non_positive_empty(n, node, source=s)

    def portable_pad(self, *, fn: TextFn, s: Expression, n: Expression, fill: Expression) -> Expression:
        """``lpad`` / ``rpad`` built from substring and repeat, for an engine without them."""
        length = self.char_length(s)
        padding = self.char_substring(self.text_repeat(fill, n), lit(1), exp.Sub(this=n.copy(), expression=length))
        padded = self.concat_text(padding, s) if fn == "lpad" else self.concat_text(s, padding)
        return case(
            (any_null(s, n, fill), exp.Null()),
            (exp.LTE(this=n.copy(), expression=lit(0)), lit("")),
            (exp.GTE(this=length.copy(), expression=n.copy()), self.char_substring(s, lit(1), n)),
            (exp.EQ(this=self.char_length(fill), expression=lit(0)), s.copy()),
            default=padded,
        )

    def concat_text(self, left: Expression, right: Expression) -> Expression:
        return exp.DPipe(this=left.copy(), expression=right.copy())

    def field_count(self, value: Expression, delimiter: Expression) -> Expression:
        """How many ``delimiter``-separated fields ``value`` has."""
        removed = self.char_length(anon("REPLACE", self.binary_text(value), self.binary_text(delimiter), lit("")))
        gap = exp.Paren(this=exp.Sub(this=self.char_length(value), expression=removed))
        per_field = exp.Nullif(this=self.char_length(delimiter), expression=lit(0))
        return exp.Add(this=exp.IntDiv(this=gap, expression=per_field), expression=lit(1))

    def code_point_char(self, n: Expression) -> Expression:
        """The character of Unicode code point ``n`` (in range)."""
        return self.native("CHR", n)

    def _code_point_guard(self, n: Expression, value: Expression) -> Expression:
        """``value`` where ``n`` is a Unicode scalar value, else NULL."""
        inside = either(*(exp.Between(this=n.copy(), low=lit(lo), high=lit(hi)) for lo, hi in CHR_RANGES))
        return case((inside, value))

    def first_code_point(self, s: Expression) -> Expression:
        """The code point of ``s``'s first character; 0 for ``''``."""
        return self.native("ASCII", s)

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """The ``index``-th field (negative: from the end); ``''`` beyond the last."""
        return self.native("SPLIT_PART", value, delimiter, lit(index))

    def build_math_call(self, fn: MathFn, args: tuple[Expression, ...]) -> Expression:
        """A library math function; an out-of-domain argument yields NULL."""
        if fn == "div":
            divisor = exp.Nullif(this=operand_copy(args[1]), expression=lit(0))
            return self.truncate(exp.Div(this=operand_copy(args[0]), expression=divisor))
        if fn == "pi":
            return self.native("PI")
        if fn in ("asin", "acos"):
            inside = exp.Between(this=args[0].copy(), low=lit(-1), high=lit(1))
            return case((inside, self.rewrite_target_ast(func(fn.upper(), args[0]))))
        if fn == "cbrt":
            return self.cube_root(args[0])
        if fn in ("radians", "degrees"):
            return self.angle(fn, args[0])
        return self.rewrite_target_ast(func(fn.upper(), *args))

    def angle(self, fn: AngleFn, value: Expression) -> Expression:
        """Degrees to radians, or radians to degrees, as a DOUBLE."""
        return self.rewrite_target_ast(func(fn.upper(), value))

    def cube_root(self, value: Expression) -> Expression:
        return self.native("CBRT", value)

    def natural_log(self, value: Expression) -> Expression:
        return self.rewrite_target_ast(exp.Ln(this=value.copy()))

    def build_extremum(self, fn: ExtremumFn, args: tuple[Expression, ...]) -> Expression:
        """``greatest`` / ``least``: NULL when any argument is NULL."""
        call = self.extremum_call(fn, args)
        if self.extremum_propagates_null:
            return call
        return case((any_null(*args), exp.Null()), default=call)

    def extremum_call(self, fn: ExtremumFn, args: tuple[Expression, ...]) -> Expression:
        """The engine's own ``GREATEST`` / ``LEAST`` call."""
        return self.native(_EXTREMUM_NAMES[fn], *args)

    def clamp(self, value: Expression, *, low: Expression, high: Expression) -> Expression:
        """Non-NULL ``value`` held within ``low`` ≤ ``high``; default: ``GREATEST(LEAST(value, high), low)``."""
        return self.native("GREATEST", self.native("LEAST", value.copy(), high.copy()), low.copy())

    def build_modulo(self, left: Expression, right: Expression, integer: bool) -> Expression:  # NOSONAR(S1172) — hook parameter read by dialect overrides
        """``left % right`` truncated (the result takes the dividend's sign); ``integer``: both are integers."""
        return exp.Mod(this=operand_copy(left), expression=operand_copy(right))

    # Regex

    def _flavour(self) -> RegexFlavour:
        if self.regex_flavour is None:
            self.refuse("regexp_like")
        return self.regex_flavour

    def regex_text(
        self, pattern: RegexPattern, *, case_insensitive: bool = False, capture: Optional[int] = None,
        wrap: bool = False, spanning: bool = False,
    ) -> Expression:
        return lit(emit_regex(pattern, self._flavour(), case_insensitive=case_insensitive, capture=capture,
                              wrap=wrap, spanning=spanning))

    def replacement_text(self, replacement: RegexReplacement) -> Expression:
        return lit(emit_replacement(replacement, self._flavour()))

    def build_regexp_like(
        self, value: Expression, pattern: RegexPattern, case_insensitive: bool,  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """Whether ``pattern`` matches anywhere in ``value``."""
        self.refuse("regexp_like")

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """The first match (``group`` 0) or its ``group``; NULL on no match, ``''`` for a group that did not
        take part."""
        self.refuse("regexp_extract")

    def skipped_group_empty(
        self, value: Expression, pattern: RegexPattern, group: int, extracted: Expression,
    ) -> Expression:
        """``extracted`` with a skipped group's NULL read as ``''`` (NULL stays for no match)."""
        if group == 0:
            return extracted
        matched = self.build_regexp_like(value, pattern, False)
        return case((matched, exp.Coalesce(this=extracted, expressions=[lit("")])))

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """``value`` with every match replaced."""
        self.refuse("regexp_replace")

    #: Whether ``regexp_count`` counts a pattern that can match the empty string as PostgreSQL does.
    regexp_count_empty_match: ClassVar[bool] = False

    def build_regexp_count(
        self, value: Expression, pattern: RegexPattern, case_insensitive: bool,  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """The number of non-overlapping matches of ``pattern`` in ``value``, scanning left to right."""
        self.refuse("regexp_count")

    # LIKE

    def like_pattern(self, pattern: LikePattern | Expression) -> Expression:
        """The pattern as this engine's backslash-escaped LIKE text."""
        if isinstance(pattern, LikePattern):
            return lit(like_text(pattern, brackets=self.like_brackets))
        return like_expression(pattern.copy(), brackets=self.like_brackets)

    def build_like(
        self, value: Expression, pattern: LikePattern | Expression, case_insensitive: bool,
    ) -> Expression:
        """``LIKE`` / ``ILIKE`` in the one LIKE pattern language."""
        text = self.like_pattern(pattern)
        if not case_insensitive:
            node: Expression = exp.Like(this=value.copy(), expression=text)
        elif self.ilike_native:
            node = exp.ILike(this=value.copy(), expression=text)
        else:
            node = exp.Like(this=exp.Lower(this=value.copy()), expression=exp.Lower(this=text))
        return exp.Escape(this=node, expression=lit("\\")) if self.like_escape_clause else node

    # JSON

    def build_json_value(
        self, value: Expression, path: JsonPath, native: bool,  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """The scalar at ``path`` as TEXT; NULL when missing, JSON null, an object or an array."""
        self.refuse("json_value")

    def build_json_value_as(
        self, value: Expression, path: JsonPath, native: bool, to: exp.DataType, target: DataType,  # NOSONAR(S1172) — hook parameter read by dialect overrides
    ) -> Expression:
        """``json_value(… RETURNING target)``: the scalar converted, NULL where it cannot convert."""
        text = self.build_json_value(value, path, native)
        if target is not DataType.INTEGER:
            return self.build_try_cast(text, to)
        from_text = self.build_integer_try_cast(text, to, source=None)
        number = self.json_fraction(value, path, native)
        if number is None:
            return from_text
        # An integral number is read exactly by the text path (out of range → NULL), never through a double.
        fraction = case((exp.Not(this=exp.Paren(this=self.integer_text(text))),
                         self.build_integer_try_cast(number, to, source=DataType.FLOAT)))
        return exp.Coalesce(this=from_text, expressions=[fraction])

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:  # NOSONAR(S1172) — hook signature
        """The JSON number at ``path`` as a DOUBLE where it has a fraction, else NULL; ``None``: not told apart."""
        return None

    # Lists (spec: queries/list-functions, aggregations/collect): a list's elements are its non-NULL elements.

    #: Whether the database has native lists; elsewhere every list construct is refused at plan time.
    native_lists: ClassVar[bool] = False
    # Rows a type probe reads; a driver that reports no cursor types needs one.
    type_probe_rows: ClassVar[int] = 0
    #: The database's name in a refusal.
    database_name: ClassVar[str] = "this database"
    #: Whether the native ``ARRAY_AGG`` drops NULL inputs and returns ``[]`` over no rows, unlike SQL's.
    array_agg_drops_nulls: ClassVar[bool] = False

    def build_list_call(
        self, fn: ListFn, args: tuple[Expression, ...], *, each: Optional[DataType] = None,
        element: Optional[DataType] = None,  # NOSONAR(S1172) — read by dialect overrides
    ) -> Expression:
        """A list function, NULL only when an operand is NULL; ``[]`` as the second list is decided here. ``each``:
        the second list's element type, unlike the first's, so compared one element at a time; ``element``: the
        lists' shared element type, when known."""
        values = args[0]
        if fn == "length":
            return case((is_null(values), exp.Null()), default=self.list_length(self.build_list_set(values, element)))
        other = args[1]
        if is_empty_array(other):
            return case((is_null(values), exp.Null()), default=exp.false() if fn == "contains_any" else exp.true())
        if each is not None:
            core = self.list_each(fn, values, other, element=each)
        elif fn == "contains":
            core = self.list_contains(values, other)
        elif fn == "contains_any":
            core = self.list_overlaps(values, other)
        else:
            core = self.list_contains_all(values, other)
        return case((any_null(values, other), exp.Null()), default=core)

    def list_each(self, fn: ListFn, values: Expression, other: Expression, *, element: DataType) -> Expression:
        """``contains_any`` / ``contains_all`` as ``contains(values, e)`` over each element ``e`` of ``other``, a TEXT
        ``e`` read as a number (unconvertible: not an element)."""
        each = fresh_name("each", values, other)
        alias = exp.to_identifier(each)
        wanted: Expression = exp.column(LIST_VALUE, table=each)
        if element is DataType.STRING:
            wanted = self.build_try_cast(wanted, self.try_cast_type(exp.DataType.build("DOUBLE"), data_type=DataType.FLOAT))
        found = self.list_contains(values, wanted)
        if fn == "contains_any":
            return self.list_exists(other, alias=alias, element=element, predicate=found)
        missing = exp.and_(is_not_null(wanted), exp.Not(this=found))
        return exp.Not(this=self.list_exists(other, alias=alias, element=element, predicate=missing))

    def list_length(self, values: Expression) -> Expression:  # NOSONAR(S1172) — hook signature
        """The size of element set ``values``."""
        self.refuse("length")

    def build_list_set(
        self, values: Expression, element: Optional[DataType],  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """The element set of ``values``: its distinct non-NULL elements sorted as ``collect`` sorts them; NULL stays
        NULL."""
        self.refuse("list_set")

    def build_list_key(self, values: Expression) -> Expression:  # NOSONAR(S1172) — hook signature
        """What grouping, comparison, distinct counting, partitioning and join-backs read of element set ``values``."""
        self.refuse("list_key")

    def list_contains(self, values: Expression, value: Expression) -> Expression:  # NOSONAR(S1172) — hook signature
        self.refuse("contains")

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:  # NOSONAR(S1172) — hook signature
        self.refuse("contains_any")

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:  # NOSONAR(S1172) — hook signature
        self.refuse("contains_all")

    def window_order_item(
        self, value: Expression, *, descending: bool, nulls_first: bool,
        range_frame: bool,  # NOSONAR(S1172) — hook parameter read by dialect overrides
        range_offset: bool, label: str,
    ) -> list[Expression]:
        """One window order item with its NULL placement stated: the ``NULLS`` clause, or ``null_keyed_order_item``;
        ``range_frame``: the item orders a ``RANGE`` frame, ``range_offset``: one with an offset."""
        if self.nulls_clause:
            stated = exp.Ordered(this=value, desc=descending, nulls_first=nulls_first)
            if self.session_null_order or nulls_first is descending:
                stated.meta[EXPLICIT_NULLS] = True
            return [stated]
        return self.null_keyed_order_item(value, descending=descending, nulls_first=nulls_first,
                                          range_offset=range_offset, label=label)

    def null_keyed_order_item(
        self, value: Expression, *, descending: bool, nulls_first: bool, range_offset: bool, label: str,
    ) -> list[Expression]:
        """A window order item with no ``NULLS`` clause (NULL sorting lowest), a ``CASE`` key on its NULL-ness before
        it where the placement differs; a ``RANGE`` offset frame cannot take that key."""
        item = exp.Ordered(this=value, desc=descending, nulls_first=not descending)
        if nulls_first is not descending:
            return [item]
        if range_offset:
            raise WindowFunctionError(
                summary=f"The window order item `{label}` needs NULL sorted "
                f"{'first' if nulls_first else 'last'}, which {self.database_name} gives only through a second order "
                f"key, and a RANGE frame with an offset orders by exactly one.",
                suggestion=f"State NULLS {'LAST' if nulls_first else 'FIRST'} on the item, or use a ROWS frame.",
            )
        null_key = exp.Case(ifs=[exp.If(this=exp.Is(this=value.copy(), expression=exp.Null()),
                                        true=exp.Literal.number(1))], default=exp.Literal.number(0))
        return [exp.Ordered(this=null_key, desc=nulls_first, nulls_first=not nulls_first), item]

    def rewrite_window_key(self, key: WindowKey) -> ValueKey:
        """A row-level window the database lacks, as an exact composite of windows it has (nested windows each become
        a column of their own); ``key`` itself where it has the window."""
        return key

    def finish_window(
        self, key: WindowKey, window: exp.Window,  # NOSONAR(S1172) — hook; overrides read key
        *, frame: Optional[WindowFrameSpec],  # NOSONAR(S1172) — hook parameter read by dialect overrides
    ) -> Expression:
        """``window`` as the database computes ``key`` exactly (a rewrite where it lacks the native form); ``frame``
        governs its value (``None``: the whole partition)."""
        return window

    def true_division(self, quotient: Expression) -> Expression:
        """A Mode B ``/`` (true division), as the database divides exactly."""
        return quotient

    def window_call(self, key: WindowKey, args: list[Expression], *, input_type: Optional[DataType] = None) -> Expression:
        """The call under ``OVER`` over ``args`` (the first typed ``input_type``); a holistic aggregate the database does
        not window is refused."""
        function = key.function
        if function in _HOLISTIC_WINDOWS and function not in self.windowed_holistic:
            raise WindowFunctionError(
                summary=f"{_HOLISTIC_WINDOWS[function]} cannot run under OVER on {self.database_name}, which does not "
                f"evaluate it as a window function.",
                suggestion="Compute it in an earlier stage and read the result, or run the query on a database that "
                "windows it.",
            )
        if input_type is DataType.DECIMAL and args:
            exact = self.build_decimal_aggregate(function, args[0]) if is_decimal_aggregate(function) else None
            if exact is not None:
                return exact
            if function in _FLOAT_WINDOWS or function in _WINDOW_STATS:
                args = [self.decimal_as_float(args[0]), *args[1:]]
        if function in _WINDOW_STATS:
            return self.build_stat_agg_1arg(_WINDOW_STATS[function], args[0])
        if function == "avg":
            args = [self.avg_input(args[0], input_type=input_type), *args[1:]]
        return _WINDOW_CALLS[function](args)

    def fractional_avg(self, input_type: Optional[DataType]) -> bool:
        """Whether ``AVG`` over ``input_type`` needs its input cast to be a full-precision fraction; a DOUBLE input
        already is one (an exact decimal keeps its precision)."""
        return self.integer_avg and kind_of(input_type) not in (TypeKind.DOUBLE, TypeKind.DECIMAL)

    def avg_input(self, value: Expression, *, input_type: Optional[DataType]) -> Expression:
        """``value`` as ``AVG``'s input."""
        if not self.fractional_avg(input_type):
            return value
        return exp.Cast(this=value, to=exp.DataType.build(self.avg_input_type))

    def row_number(self) -> Expression:
        """An arbitrary distinct number per row of the enclosing relation."""
        if self.row_number_needs_order:
            return exp.Window(this=exp.RowNumber(), order=exp.Order(expressions=[exp.Ordered(this=exp.Null())]))
        return exp.Window(this=exp.RowNumber())

    def keep_json_text(self, engine: sa.Engine) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook: make ``engine``'s driver return JSON-typed cells its SQLAlchemy dialect leaves decoded as their
        text (installed on every engine SLayer builds)."""
        return None

    def reading_results(self) -> contextlib.AbstractContextManager[None]:
        """Hook: the context SLayer's client executes a statement and fetches its rows in (default: none)."""
        return contextlib.nullcontext()

    def result_readers(
        self, description: Sequence[Any],  # NOSONAR(S1172) — hook default
        *, column_types: Sequence[str] = (),  # NOSONAR(S1172) — hook default
    ) -> dict[int, Callable[[Any], Any]]:
        """Per result-column position, how to read a non-NULL cell the driver returns as text; ``column_types``
        are what ``result_types_statement`` read (default: none)."""
        return {}

    #: The keywords before a rendered statement naming its result's column types; ``None``: never needed.
    result_types_prefix: ClassVar[str | None] = None

    def result_types_needed(self, description: Sequence[Any]) -> bool:  # NOSONAR(S1172) — hook default
        """Hook: whether a result's cells read only by its column types, which the wire leaves out (default: no)."""
        return False

    def result_types_statement(self, sql: str, description: Sequence[Any]) -> str | None:
        """The statement reading rendered ``sql``'s column types, when its result needs them."""
        if self.result_types_prefix is None or not self.result_types_needed(description):
            return None
        return f"{self.result_types_prefix} {sql}"

    def result_types(
        self, rows: Sequence[Sequence[Any]], *, columns: Sequence[str],  # NOSONAR(S1172) — hook default
    ) -> tuple[str, ...]:
        """Hook: the types of ``columns``, in the rows ``result_types_statement`` returned; none when they describe
        other columns."""
        return ()

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier,
        element: Optional[DataType],  # NOSONAR(S1172) — hook parameter read by dialect overrides
        leading: bool, positioned: bool = False,
    ) -> ListRelation:
        """The non-NULL elements of ``values`` as ``alias``; ``leading``: the first FROM item (no LATERAL);
        ``positioned``: each element's position in its list as ``alias.<LIST_POSITION>``."""
        rows = self.positioned_elements(values) if positioned else kept_elements(values)
        table_alias = exp.TableAlias(this=alias.copy())
        subquery = exp.Subquery(this=rows, alias=table_alias) if leading else None
        return ListRelation(relation=subquery or exp.Lateral(this=exp.Subquery(this=rows), alias=table_alias))

    def positioned_elements(self, values: Expression) -> exp.Select:
        """``kept_elements(values)`` numbered once per list after NULL removal."""
        return kept_elements(values).select(self.row_number().as_(exp.to_identifier(LIST_POSITION)))

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """Whether some non-NULL element of ``values`` (read as ``alias.value``) satisfies ``predicate``."""
        relation = self.list_relation(values, alias=alias, element=element, leading=True)  # NOSONAR(S1172)
        return exp.Exists(this=exp.select(exp.Literal.number(1)).from_(relation.relation).where(predicate.copy()))

    #: Native types whose columns carry no element type, read from the stored values at ingestion.
    untyped_list_types: ClassVar[frozenset[str]] = frozenset()

    def list_element_types_query(self, *, table: exp.Table, column: exp.Identifier) -> Optional[exp.Select]:  # NOSONAR(S1172) — hook default
        """The query naming an untyped list column's element types (``None``: every list is typed here)."""
        return None

    def list_element_type(self, names: Sequence[Any]) -> Optional[DataType]:  # NOSONAR(S1172) — hook default
        """The element type the ``list_element_types_query`` rows name; ``None``: the column holds no list."""
        return DataType.OPAQUE

    def build_array_literal(self, values: Sequence[Expression]) -> Expression:
        return exp.Array(expressions=[v.copy() for v in values])

    def empty_list(self) -> Expression:
        """An untyped ``[]``, which takes the type of the list it meets (``collect``'s empty value)."""
        return exp.Array(expressions=[])

    def distinct_sorted(self, value: Expression) -> exp.Order:
        """``DISTINCT value ORDER BY value`` (NULLs where the engine puts them, so no NULLS clause is emitted)."""
        nulls = "first" if self.native_nulls_first(descending=False) else "last"
        return exp.Order(this=exp.Distinct(expressions=[value.copy()]),
                         expressions=[self.build_ordered(value.copy(), descending=False, nulls=nulls)])

    def build_collect(
        self, value: Expression, element: Optional[DataType],  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """The distinct non-NULL values, sorted ascending; ``[]`` when there are none."""
        self.refuse("collect")

    def build_array_agg(  # NOSONAR(S1172) — hook signature
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        """SQL's ``ARRAY_AGG``: NULL inputs kept as elements, NULL over no rows, ``order`` as written and ``mask``
        excluding rows; refused where a list cannot hold that value."""
        raise ArrayAggUnsupportedError(database=self.database_name, native_lists=self.native_lists)

    def native_array_agg(
        self, value: Expression, *, distinct: bool, order: Sequence[ArrayAggOrder], mask: Optional[Expression],
    ) -> Expression:
        """``ARRAY_AGG([DISTINCT] value [ORDER BY …]) [FILTER (WHERE mask)]``, each key's NULL placement explicit; a
        DISTINCT orders by ``value`` itself, as SQL requires."""
        this: Expression = exp.Distinct(expressions=[value.copy()]) if distinct else value.copy()
        if distinct:
            order = [o.model_copy(update={"value": value}) for o in order]
        if order:
            this = exp.Order(this=this, expressions=[self.array_agg_ordered(o) for o in order])
        aggregate: Expression = exp.ArrayAgg(this=this)
        return aggregate if mask is None else exp.Filter(this=aggregate, expression=exp.Where(this=mask))

    def array_agg_ordered(self, key: ArrayAggOrder) -> exp.Ordered:
        ordered = self.build_ordered(key.value.copy(), descending=key.descending,
                                     nulls="first" if key.nulls_first else "last")
        ordered.meta[EXPLICIT_NULLS] = True
        return ordered

    def filtered_collect(self, value: Expression) -> Expression:
        """``COALESCE(ARRAY_AGG(DISTINCT value ORDER BY value) FILTER (WHERE value IS NOT NULL), [])``."""
        aggregate = exp.Filter(this=exp.ArrayAgg(this=self.distinct_sorted(value)),
                               expression=exp.Where(this=is_not_null(value)))
        return exp.Coalesce(this=aggregate, expressions=[self.empty_list()])

    def build_null_safe_eq(
        self, left: Expression, right: Expression,
    ) -> Expression:
        """Null-safe equality (``IS NOT DISTINCT FROM``) for grain join-backs."""
        return exp.NullSafeEQ(this=left, expression=right)

    def build_is_not_distinct_from(self, left: Expression, right: Expression) -> Expression:
        """``IS NOT DISTINCT FROM`` in an expression (``build_null_safe_eq`` serves join conditions)."""
        return self.build_null_safe_eq(left, right)

    #: Whether ``INTERSECT ALL`` / ``EXCEPT ALL`` run here with SQL's multiset counts.
    set_all_native: ClassVar[bool] = False
    #: Whether the server version decides which set operators run natively.
    set_operations_profiled: ClassVar[bool] = False

    def set_operation_native(self, operation: str, *, all_rows: bool) -> bool:
        """Whether ``operation`` (``union``, ``intersect``, ``except``) runs natively, with or without ``ALL``."""
        return operation == "union" or not all_rows or self.set_all_native

    def build_set_operation(
        self, operation: str, *, all_rows: bool, left: exp.Query, right: exp.Query, columns: Sequence[str],
    ) -> exp.Query:
        """``left <operation> [ALL] right`` over ``columns``. Where not native, each row is numbered among its
        whole-row duplicates and a left row kept when a right row with its values and number exists (``INTERSECT``)
        or does not (``EXCEPT``): ``min(m, n)`` / ``max(m - n, 0)`` copies, or one without ``ALL``."""
        if self.set_operation_native(operation, all_rows=all_rows):
            kind = {"union": exp.Union, "intersect": exp.Intersect, "except": exp.Except}[operation]
            return kind(this=left, expression=right, distinct=not all_rows)
        number = "_slayer_n"

        def column(name: str, table: str) -> exp.Column:
            return exp.Column(this=exp.to_identifier(name, quoted=True), table=exp.to_identifier(table))

        def side(query: exp.Query, alias: str) -> exp.Subquery:
            source = "_slayer_in"
            keys = [column(c, source) for c in columns]
            row_number = exp.Window(this=exp.RowNumber(), partition_by=keys,
                                    order=exp.Order(expressions=[exp.Ordered(this=k.copy()) for k in keys]))
            numbered = exp.select(*[k.copy() for k in keys], exp.alias_(row_number, number)).from_(
                exp.Subquery(this=query, alias=exp.TableAlias(this=exp.to_identifier(source))))
            return exp.Subquery(this=numbered, alias=exp.TableAlias(this=exp.to_identifier(alias)))

        matches: list[Expression] = [self.build_null_safe_eq(column(c, "_slayer_l"), column(c, "_slayer_r"))
                                     for c in columns]
        if all_rows:
            matches.append(exp.EQ(this=exp.column(number, table="_slayer_l"), expression=exp.column(number, table="_slayer_r")))
        found = exp.Exists(this=exp.select(lit(1)).from_(side(right, "_slayer_r")).where(exp.and_(*matches)))
        kept = exp.select(*[column(c, "_slayer_l") for c in columns]).from_(
            side(left, "_slayer_l")).where(found if operation == "intersect" else exp.Not(this=found))
        return kept if all_rows else kept.distinct()

    def build_ordered(
        self,
        order_col: Expression,
        *,
        descending: bool,
        nulls: Literal["default", "first", "last"] = "default",
    ) -> exp.Ordered:
        """The one builder of ``ORDER BY`` terms; ``"default"`` renders nulls last."""
        kwargs: dict = {"this": order_col, "desc": descending}
        if nulls == "first":
            kwargs["nulls_first"] = True
        elif nulls == "last":
            kwargs["nulls_first"] = False
        return exp.Ordered(**kwargs)

    def build_order_terms(
        self,
        order_col: Expression,
        *,
        descending: bool,
        nulls: Literal["default", "first", "last"] = "default",
        resolved: Optional[Expression] = None,  # NOSONAR(S1172) — read by the T-SQL emulation
    ) -> list[exp.Ordered]:
        """The ``ORDER BY`` terms of one entry; ``resolved`` is the expression ``order_col`` names, when it is
        an alias of the SELECT being ordered."""
        return [self.build_ordered(order_col, descending=descending, nulls=nulls)]

    def native_nulls_first(self, *, descending: bool) -> bool:
        """Where NULLs natively sort for ``descending``, read from sqlglot's emitter."""
        ordering = getattr(
            _SqlglotDialect.get_or_raise(self.sqlglot_name),
            "NULL_ORDERING", None,
        )
        if ordering == "nulls_are_last":
            return False
        if ordering == "nulls_are_small":
            return not descending
        if ordering == "nulls_are_large":
            return descending
        raise RuntimeError(
            f"Cannot derive the native null ordering for sqlglot dialect "
            f"{self.sqlglot_name!r}: NULL_ORDERING is {ordering!r}. A sqlglot "
            f"upgrade may have changed this API.",
        )

    @staticmethod
    def _expanded_null_safe_eq(
        left: Expression, right: Expression,
    ) -> Expression:
        """Two-valued ``(l = r AND l IS NOT NULL AND r IS NOT NULL) OR (l IS NULL AND r IS NULL)``, safe to negate."""
        def is_null(side: Expression) -> Expression:
            return exp.Is(this=side.copy(), expression=exp.Null())

        both_known = exp.and_(
            exp.EQ(this=left.copy(), expression=right.copy()),
            exp.Not(this=is_null(left)),
            exp.Not(this=is_null(right)),
        )
        both_null = exp.And(this=is_null(left), expression=is_null(right))
        return exp.paren(exp.Or(this=exp.paren(both_known), expression=exp.paren(both_null)))

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """The ``granularity`` bucket of ``col_expr`` (an ``operand``), typed ``bucket_type(operand, granularity)``:
        ``DATE_TRUNC`` of a TIMESTAMP, a DATE result demoted."""
        if granularity == TimeGranularity.WEEK_SUNDAY:
            return self._sunday_week(col_expr=col_expr, operand=operand)
        gran_str = _GRANULARITY_TO_DATE_TRUNC.get(granularity, granularity.value)
        trunc = exp.DateTrunc(this=self._timestamp_operand(col_expr), unit=exp.Literal.string(gran_str))
        return self.demote_to_date(trunc) if bucket_type(operand, granularity) is DataType.DATE else trunc

    def _sunday_week(self, *, col_expr: Expression, operand: DataType) -> Expression:
        """The Monday week of ``col_expr + 1 day``, a day back."""
        shifted = self.build_date_add(
            expr=col_expr, count=exp.Literal.number(1), unit=TimeGranularity.DAY, operand=operand,
        )
        monday = self.build_date_trunc(col_expr=shifted, granularity=TimeGranularity.WEEK, operand=operand)
        return self.build_date_add(
            expr=monday, count=exp.Literal.number(-1), unit=TimeGranularity.DAY,
            operand=bucket_type(operand, TimeGranularity.WEEK),
        )

    def _timestamp_operand(self, expr: Expression) -> Expression:
        """``expr`` as a TIMESTAMP, an existing TIMESTAMP cast kept."""
        if isinstance(expr, exp.Cast) and expr.to.this is self.naive_timestamp_type().this:
            return expr
        return self.promote_to_timestamp(expr)

    def demote_to_date(self, expr: Expression) -> Expression:
        """A midnight TIMESTAMP as a DATE."""
        return exp.Cast(this=expr, to=exp.DataType.build("DATE"))

    def build_bucket(self, *, col_expr: Expression, granularity: Granularity, operand: DataType) -> Expression:
        """Bucket start of ``col_expr`` (an ``operand``), typed ``bucket_type(operand, granularity)``; custom: the
        last ``origin + k·multiple·base`` at or before it."""
        if not isinstance(granularity, CustomGranularity):
            return self.build_date_trunc(col_expr=col_expr, granularity=granularity, operand=operand)
        start = self._custom_bucket(col_expr=col_expr, granularity=granularity)
        return self.demote_to_date(start) if bucket_type(operand, granularity) is DataType.DATE else start

    def _custom_bucket(self, *, col_expr: Expression, granularity: CustomGranularity) -> Expression:
        """The custom bucket start of ``col_expr`` as a TIMESTAMP."""
        base, multiple, origin = granularity_parts(granularity)
        ts = self.promote_to_timestamp(col_expr)
        anchor = self.build_temporal_literal(value=origin, dt=DataType.DATETIME)

        def at(count: Expression) -> Expression:
            return self.build_date_add(expr=anchor, count=count, unit=base, operand=DataType.DATETIME)

        crossed = self.build_date_diff(unit=base, start=anchor, end=ts, operand=DataType.DATETIME)
        # Boundaries crossed equal whole periods unless the origin is off the base's own boundaries.
        whole = crossed if nests_into(base, granularity) else exp.Case(ifs=[exp.If(
            this=exp.GT(this=at(crossed), expression=ts.copy()),
            true=exp.Sub(this=exp.Paren(this=crossed.copy()), expression=exp.Literal.number(1)),
        )], default=crossed.copy())
        if multiple == 1:
            return at(whole)
        m = exp.Literal.number(multiple)

        def natural_div(value: Expression) -> Expression:
            return self.natural_div(exp.Paren(this=value), divisor=m.copy())

        floored = exp.Case(ifs=[exp.If(
            this=exp.GTE(this=exp.Paren(this=whole.copy()), expression=exp.Literal.number(0)),
            true=natural_div(whole.copy()),
        )], default=exp.Neg(this=exp.Paren(this=natural_div(exp.Add(
            this=exp.Neg(this=exp.Paren(this=whole.copy())), expression=exp.Literal.number(multiple - 1),
        )))))
        return at(exp.Mul(this=exp.Paren(this=floored), expression=m))

    def natural_div(self, value: Expression, *, divisor: Expression) -> Expression:
        """``value // divisor`` for non-negative integers."""
        return exp.IntDiv(this=value, expression=divisor)

    def is_one_row_source(self, table: exp.Table) -> bool:  # NOSONAR(S1172) — hook signature
        """Whether ``table`` is a built-in one-row source holding no stored data; default: none is."""
        return False

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        """``SELECT i`` over the integers ``0 .. size - 1``; default: a recursive CTE."""
        seq = exp.to_identifier("_seq")
        step = exp.select(exp.Add(this=exp.column("i"), expression=exp.Literal.number(1))).from_(
            exp.Table(this=seq.copy()),
        ).where(exp.LT(this=exp.column("i"), expression=exp.Literal.number(size - 1)))
        cte = exp.CTE(
            this=exp.union(exp.select(exp.Literal.number(0).as_("i")), step, distinct=False),
            alias=exp.TableAlias(this=seq.copy(), columns=[exp.to_identifier("i")]),
        )
        out = exp.select(exp.column("i")).from_(exp.Table(this=seq.copy()))
        out.set("with_", exp.With(expressions=[cte], recursive=True))
        return out

    def attach_sequence_setting(self, statement: Expression, *, size: int) -> None:  # NOSONAR(S1172) — no-op hook default
        """Statement-level setting a generated integer sequence of ``size`` rows needs."""

    def bucket_step(self, *, bucket: Expression, count: int, unit: Granularity, operand: DataType) -> Expression:
        """A time bucket (an ``operand``) moved by ``count`` ``unit`` steps (a custom unit steps ``multiple`` of
        its base)."""
        base, multiple, _ = granularity_parts(unit)
        return self.bucket_offset(bucket=bucket, count=count * multiple, unit=base, operand=operand)

    def naive_timestamp_type(self) -> exp.DataType:
        """SLayer's naive TIMESTAMP as this dialect's type."""
        return exp.DataType.build("TIMESTAMP")

    def promote_to_timestamp(self, expr: Expression) -> Expression:
        """A DATE value as the dialect's naive timestamp (midnight)."""
        return exp.Cast(this=expr.copy(), to=self.naive_timestamp_type())

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        target = self.naive_timestamp_type() if dt.kind is TypeKind.TIMESTAMP else exp.DataType.build(dt.kind.value)
        return exp.Cast(this=exp.Literal.string(iso_text(value)), to=target)

    def build_temporal_comparison(
        self, *, op: TemporalComparisonOp, operand: Expression, value: date,
    ) -> Expression:
        """``operand <op> value`` for a DATE / TIMESTAMP ``value`` (the operand's type)."""
        literal = self.build_temporal_literal(value=value, dt=temporal_type_of(value))
        return COMPARISON_NODES[op](this=operand, expression=literal)

    def build_current_date(self) -> Expression:
        return exp.CurrentDate()

    def build_current_timestamp(self) -> Expression:
        return exp.Cast(this=exp.CurrentTimestamp(), to=self.naive_timestamp_type())

    # -- Time of day (spec: queries/time-of-day) ---------------------------------------------------

    #: Whether this database reads the hour, minute and second of a time of day.
    time_of_day_parts: ClassVar[bool] = False
    #: The fractional digits to name for microseconds where a bare ``TIME`` holds fewer.
    time_of_day_precision: ClassVar[Optional[int]] = None
    #: Whether a text ``TRY_CAST`` to a time of day checks the clock range itself: the type also holds durations.
    time_of_day_range_check: ClassVar[bool] = False
    #: Whether a ``TIME(p)`` cast is rounded here because the type takes no precision.
    rounds_time_precision: ClassVar[bool] = False

    def time_of_day_type(self) -> exp.DataType:
        """This database's microsecond time-of-day type; refused where it has none."""
        try:
            to = cast_target("TIME", dialect=self)
        except ValueError as e:
            raise CastTypeError(summary=str(e), suggestion="cast to a type this database has.") from None
        if self.time_of_day_precision is not None:
            to.set("expressions", [exp.DataTypeParam(this=lit(self.time_of_day_precision))])
        return to

    def build_time_literal(self, value: time) -> Expression:
        return exp.Cast(this=lit(value.isoformat()), to=self.time_of_day_type())

    def build_current_time(self) -> Expression:
        """The time of day of ``now()``."""
        return exp.Cast(this=self.build_current_timestamp(), to=self.time_of_day_type())

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """A cast to a time of day; ``source``: the value's type when a timestamp or a time of day, else text."""
        if not to.expressions:
            to = self.time_of_day_type()
        if source is not None or not try_:
            return self.build_cast(value, to)
        if not self.time_of_day_range_check:
            return self.build_try_cast(value, to)
        text = as_text(value)
        return case((self.build_regexp_like(text, parse_regex(TIME_OF_DAY_TEXT), False), exp.Cast(this=text.copy(), to=to)))

    def declared_time_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """A value planned as a time of day, in this database's time-of-day type."""
        return self.build_time_cast(value, to, source=None, try_=False)

    def build_time_text(self, value: Expression) -> Expression:
        """A time of day as ``HH:MM:SS``, followed by its fraction only when not zero."""
        return as_text(value)

    def build_time_part(self, part: DatePart, expr: Expression) -> Expression:
        """The hour, minute or second of a time of day."""
        if not self.time_of_day_parts:
            raise UnsupportedServerFunctionError(
                summary=f"The {part.value} of a time of day is not supported on {self.database_name} yet.",
                suggestion="Run the query on a database that translates it.",
            )
        return self._date_part(part, expr.copy())

    def read_time_of_day(self, column: Expression) -> Expression:
        """A stored time-of-day column as SLayer reads it; default: as stored."""
        return column

    def build_date_part(self, *, part: DatePart, expr: Expression, operand: DataType) -> Expression:
        """``date_part``: an integer; sub-day parts of a DATE are 0."""
        if operand is DataType.TIME:
            return self.build_time_part(part, expr)
        if part is DatePart.DOW:
            iso = self.build_date_part(part=DatePart.DAY_OF_WEEK, expr=expr, operand=operand)
            return exp.Mod(this=exp.Paren(this=iso), expression=lit(7))
        if part is DatePart.EPOCH:
            return self.epoch_part(self.promote_to_timestamp(expr) if operand is DataType.DATE else expr.copy())
        if part in SUB_DAY_PARTS and operand is DataType.DATE:
            return self._date_part(part, self.promote_to_timestamp(expr))
        return self._date_part(part, expr.copy())

    _EXTRACT_FIELDS: ClassVar[dict[DatePart, str]] = {
        DatePart.YEAR: "YEAR", DatePart.ISO_YEAR: "ISOYEAR", DatePart.QUARTER: "QUARTER",
        DatePart.MONTH: "MONTH", DatePart.WEEK: "WEEK", DatePart.DAY: "DAY",
        DatePart.DAY_OF_WEEK: "ISODOW", DatePart.DAY_OF_YEAR: "DOY",
        DatePart.HOUR: "HOUR", DatePart.MINUTE: "MINUTE", DatePart.SECOND: "SECOND",
    }

    def epoch_part(self, expr: Expression) -> Expression:
        """Seconds from 1970-01-01 00:00:00 to the timestamp ``expr``'s wall clock, the fraction kept."""
        return exp.Cast(this=exp.Extract(this=exp.var("EPOCH"), expression=expr), to=exp.DataType.build("DOUBLE"))

    #: The ``EXTRACT`` field the ``millisecond`` part reads, and its units per millisecond.
    _SUBSECOND_FIELD: ClassVar[tuple[str, int]] = ("MICROSECOND", 1000)

    def millisecond_part(self, expr: Expression) -> Expression:
        """The millisecond component of a timestamp, truncated: 0 … 999 (the field may include the whole seconds)."""
        field, per_millisecond = self._SUBSECOND_FIELD
        units = exp.Extract(this=exp.var(field), expression=expr)
        whole = exp.Cast(this=exp.Floor(this=exp.Div(this=units, expression=lit(per_millisecond))),
                         to=exp.DataType.build("BIGINT"))
        return exp.Cast(this=exp.Mod(this=whole, expression=lit(1000)), to=exp.DataType.build("INT"))

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``part`` of ``expr`` (owned by the caller); timestamp parts only for a timestamp."""
        if part is DatePart.MILLISECOND:
            return self.millisecond_part(expr)
        node: Expression = exp.Extract(this=exp.var(self._EXTRACT_FIELDS[part]), expression=expr)
        if part is DatePart.SECOND:
            node = exp.Floor(this=node)
        return exp.Cast(this=node, to=exp.DataType.build("INT"))

    def build_date_diff(
        self, *, unit: TimeGranularity, start: Expression, end: Expression, operand: DataType,
    ) -> Expression:
        """``unit`` boundaries crossed from ``start`` to ``end`` (both of type ``operand``)."""
        if unit in (TimeGranularity.YEAR, TimeGranularity.QUARTER, TimeGranularity.MONTH):
            years = self._part_gap(DatePart.YEAR, start=start, end=end, operand=operand)
            if unit is TimeGranularity.YEAR:
                return years
            sub, per_year = (
                (DatePart.QUARTER, 4) if unit is TimeGranularity.QUARTER else (DatePart.MONTH, 12)
            )
            return exp.Add(
                this=exp.Mul(this=exp.Literal.number(per_year), expression=exp.Paren(this=years)),
                expression=exp.Paren(this=self._part_gap(sub, start=start, end=end, operand=operand)),
            )
        if unit in (TimeGranularity.WEEK, TimeGranularity.WEEK_SUNDAY):
            gap = self._day_gap(
                start=self.build_date_trunc(col_expr=start.copy(), granularity=unit, operand=operand),
                end=self.build_date_trunc(col_expr=end.copy(), granularity=unit, operand=operand),
            )
            return self._exact_div(gap, 7)
        if unit is TimeGranularity.DAY:
            return self._day_gap(start=start.copy(), end=end.copy())
        if operand is DataType.DATE:
            start, end = self.promote_to_timestamp(start), self.promote_to_timestamp(end)
        gap = self._second_gap(
            start=self.build_date_trunc(col_expr=start.copy(), granularity=unit, operand=DataType.DATETIME),
            end=self.build_date_trunc(col_expr=end.copy(), granularity=unit, operand=DataType.DATETIME),
        )
        return gap if unit is TimeGranularity.SECOND else self._exact_div(gap, _UNIT_SECONDS[unit])

    def _part_gap(self, part: DatePart, *, start: Expression, end: Expression, operand: DataType) -> Expression:
        return exp.Sub(
            this=self.build_date_part(part=part, expr=end, operand=operand),
            expression=self.build_date_part(part=part, expr=start, operand=operand),
        )

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        """Whole days from ``start``'s date to ``end``'s date; operands are owned by the caller."""
        return exp.Sub(
            this=exp.Cast(this=end, to=exp.DataType.build("DATE")),
            expression=exp.Cast(this=start, to=exp.DataType.build("DATE")),
        )

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        """Whole seconds between two second-aligned timestamps; operands are owned by the caller."""
        return exp.Cast(
            this=exp.Extract(this=exp.var("EPOCH"), expression=exp.Paren(this=exp.Sub(this=end, expression=start))),
            to=exp.DataType.build("BIGINT"),
        )

    def _exact_div(self, value: Expression, divisor: int) -> Expression:
        """``value / divisor`` for an exact multiple, as an integer."""
        return exp.IntDiv(this=exp.Paren(this=value), expression=exp.Literal.number(divisor))

    def bucket_offset(self, *, bucket: Expression, count: int, unit: TimeGranularity, operand: DataType) -> Expression:
        """A time bucket (an ``operand``) moved by ``count`` ``unit``s."""
        return self.build_date_add(expr=bucket, count=exp.Literal.number(count), unit=unit, operand=operand)

    def build_temporal_comparands(self, left: Expression, right: Expression) -> tuple[Expression, Expression]:
        """Two temporal values of one type as a comparison reads them."""
        return left, right

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``expr`` moved by ``count`` ``unit``s; months clamp at month-end.

        A DATE stays a DATE for day-or-coarser units."""
        interval_unit, per_count = _INTERVAL_UNITS[unit]
        literal = literal_int(count)
        if literal is not None:
            amount = literal * per_count
            op = exp.Add if amount >= 0 else exp.Sub
            moved: Expression = op(this=expr.copy(), expression=self._interval(abs(amount), exp.var(interval_unit)))
        else:
            moved = exp.Add(this=expr.copy(), expression=exp.Mul(
                this=exp.Paren(this=count.copy()), expression=self._interval(per_count, exp.var(interval_unit)),
            ))
        if operand is DataType.DATE and unit not in SUB_DAY_GRANULARITIES:
            return exp.Cast(this=moved, to=exp.DataType.build("DATE"))
        return moved

    def _interval(self, amount: int, unit: exp.Var) -> exp.Interval:
        """``INTERVAL amount unit`` for a non-negative ``amount``."""
        return exp.Interval(this=exp.Literal.number(amount), unit=unit)

    def frame_time_operand(self, expr: Expression) -> Expression:
        """The source time column as compared in a trailing-window frame."""
        return expr

    def build_median(self, inner: Expression, *, input_type: Optional[DataType] = None) -> Expression:
        """``PERCENTILE_CONT(0.5)``."""
        return self.build_percentile(p=exp.Literal.number("0.5"), col_expr=inner, input_type=input_type)

    def build_percentile(
        self, p: Expression, col_expr: Expression, *, input_type: Optional[DataType] = None,  # NOSONAR(S1172) — hook parameter dialect overrides read
    ) -> Expression:
        """``PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY col)``."""
        return exp.WithinGroup(
            this=exp.PercentileCont(this=p.copy()),
            expression=exp.Order(expressions=[exp.Ordered(
                this=col_expr.copy(),
                nulls_first=self.native_nulls_first(descending=False),
            )]),
        )

    def build_percentile_disc(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType],  # NOSONAR(S1172) — hook parameter dialect overrides read
    ) -> Expression:
        """``PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY col)``."""
        return exp.WithinGroup(
            this=exp.PercentileDisc(this=p.copy()),
            expression=exp.Order(expressions=[exp.Ordered(
                this=col_expr.copy(),
                nulls_first=self.native_nulls_first(descending=False),
            )]),
        )

    def build_percentile_approx(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType] = None,
    ) -> Expression:
        """The native approximate percentile, else the exact one."""
        if self.approx_percentile_native:
            return exp.ApproxQuantile(this=col_expr.copy(), quantile=p.copy())
        return self.build_percentile(p=p, col_expr=col_expr, input_type=input_type)

    def build_approx_count_distinct(self, col_expr: Expression) -> Expression:
        """Approximate distinct; the exact ``COUNT(DISTINCT col)`` unless the dialect has a native one."""
        if self.approx_count_distinct_anonymous_name is not None:
            return exp.Anonymous(
                this=self.approx_count_distinct_anonymous_name,
                expressions=[col_expr.copy()],
            )
        if self.approx_count_distinct_native:
            return exp.ApproxDistinct(this=col_expr.copy())
        return exp.Count(this=exp.Distinct(expressions=[col_expr.copy()]))

    def build_stat_agg_1arg(
        self, agg_name: StatAgg1Name, col_expr: Expression,
    ) -> Expression:
        """Canonical name; sqlglot transpiles per dialect."""
        return self._named_call(agg_name, col_expr)

    def build_covar_2arg(
        self,
        agg_name: StatAgg2Name,
        col_expr: Expression,
        other_expr: Expression,
    ) -> Expression:
        """Native ``CORR`` / ``COVAR_SAMP`` / ``COVAR_POP``."""
        return self._named_call(agg_name, col_expr, other_expr)

    def _named_call(
        self, agg_name: StatAgg1Name | StatAgg2Name, *args: Expression,
    ) -> Expression:
        """``AGG_NAME(args)`` as this dialect's parser would build it, spelling kept."""
        name = agg_name.upper()
        node = exp.func(name, *(a.copy() for a in args), dialect=self.sqlglot_name)
        assert isinstance(node, Expression)  # concrete Func classes and Anonymous all are
        for meta_key in _name_keys(_SqlglotDialect.get_or_raise(self.sqlglot_name)):
            node.meta[meta_key] = name
        return node

    def should_use_native_log(self, base: int) -> bool:
        """Whether ``log{N}(x)`` uses a native single-arg function rather than ``LOG(N, x)``."""
        if base == 10:
            return self.log10_native
        if base == 2:
            return self.log2_native
        return False

    def rewrite_parsed_ast(self, tree: Expression) -> Expression:
        """Hook: input-side AST rewrite keyed on the dialect the text was parsed with."""
        return tree

    def rewrite_target_ast(self, tree: Expression) -> Expression:
        """Hook: output-shaping AST rewrite keyed on the target dialect."""
        return tree

    def rewrite_library_ast(self, tree: Expression) -> Expression:
        """Hook: a Mode-B call's rewrite to its portable meaning; author (Mode-A) SQL never sees it."""
        return tree

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Rewrite the assembled statement once, just before its single render. Default: identity."""
        return statement

    def encode_names(
        self, statement: Expression, *, exempt: frozenset[str] = frozenset(),  # NOSONAR(S1172) — hook signature
    ) -> tuple[Expression, frozenset[str]]:
        """The statement with each name it introduces spelled as the database accepts it, and the names so spelled
        (they already fit). Default: unchanged."""
        return statement, frozenset()

    def apply_pagination(
        self,
        select: exp.Select,
        *,
        limit: Optional[int],
        offset: Optional[int],
    ) -> exp.Select:
        """The single place LIMIT/OFFSET is applied to a completed ``SELECT``.

        Set on the ``Select``: sqlglot transpiles bounds only there, never from a free ``Limit``.
        """
        out = select
        if limit is not None:
            out = out.limit(limit)
        if offset is not None:
            out = out.offset(offset)
        return out

    # Aliases stay canonical inside SLayer; fitted on emission, restored on result keys.

    def quote_identifier(self, name: str) -> str:
        """``name`` wrapped in this dialect's identifier quotes."""
        return exp.Identifier(this=name, quoted=True).sql(dialect=self.sqlglot_name)

    def fit_alias(self, name: str) -> str:
        """Length-only fitting; identity when ``name`` already fits."""
        return fit_identifier(name=name, limit=self.max_identifier_bytes)

    def emit_alias(self, alias: str) -> str:
        """The final identifier a canonical alias reaches the SQL as."""
        return self.fit_alias(alias)

    def alias_rewrite_map(self, aliases: Sequence[str]) -> dict[str, str]:
        """``{canonical: fitted}`` where they differ; collisions checked over identities too."""
        if self.max_identifier_bytes is None:
            return {}
        allocation: dict[str, str] = {}
        owner: dict[str, str] = {}
        for alias in aliases:
            if alias in allocation:
                continue
            fitted = self.fit_alias(alias)
            prior = owner.get(fitted)
            if prior is not None and prior != alias:
                raise IdentifierCollisionError(
                    first=prior, second=alias, emitted=fitted,
                    dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                    namespace="projection alias",
                )
            owner[fitted] = alias
            allocation[alias] = fitted
        return {k: v for k, v in allocation.items() if k != v}

    def decode_alias_map(self, aliases: Sequence[str]) -> dict[str, str]:
        """``{emitted: canonical}`` read-side inverse; raises if two aliases emit alike."""
        out: dict[str, str] = {}
        owner: dict[str, str] = {}
        for alias in aliases:
            emitted = self.emit_alias(alias)
            prior = owner.get(emitted)
            if prior is not None and prior != alias:
                raise IdentifierCollisionError(
                    first=prior, second=alias, emitted=emitted,
                    dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                    namespace="result key",
                )
            owner[emitted] = alias
            if emitted != alias:
                out[emitted] = alias
        return out

    def _rekey_row(
        self,
        row: dict[str, Any],
        mapping: dict[str, str],
        *,
        fallback: Callable[[str], str] | None = None,
    ) -> dict[str, Any]:
        """Rekey a row via ``mapping`` (else ``fallback``); raises if two keys collapse."""
        out: dict[str, Any] = {}
        for key, value in row.items():
            if key in mapping:
                decoded = mapping[key]
            elif fallback is not None:
                decoded = fallback(key)
            else:
                decoded = key
            if decoded in out:
                raise IdentifierCollisionError(
                    first=key, second=decoded, emitted=decoded,
                    dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                    namespace="result key",
                )
            out[decoded] = value
        return out

    def _identifier_quote_anchors(self) -> tuple[str, str]:
        """This dialect's identifier open/close quote chars, read off ``quote_identifier``."""
        probe = self.quote_identifier("x")
        return probe[0], probe[-1]

    def _emission_fit_map(
        self, *, text: MaskedSql, aliases: Sequence[str], exempt: frozenset[str],
    ) -> dict[str, str]:
        """``{canonical: fitted}`` for over-limit aliases and scanned CTE columns; exempt pass through."""
        limit = self.max_identifier_bytes
        if limit is None:
            return {}
        quote_open, quote_close = self._identifier_quote_anchors()
        present = quoted_in(text, quote_open=quote_open, quote_close=quote_close)
        # Post-mangle sizing also catches dotted aliases that mangling pushes over.
        scanned = sorted(n for n in present if self.fit_alias(n) != n)
        allocation: dict[str, str] = {}
        owner: dict[str, str] = {}
        for name in (*aliases, *scanned):
            if name in exempt or name in allocation:
                continue
            fitted = self.fit_alias(name)
            prior = owner.get(fitted)
            if prior is not None and prior != name:
                raise IdentifierCollisionError(
                    first=prior, second=name, emitted=fitted,
                    dialect=self.sqlglot_name, limit=limit,
                )
            owner[fitted] = name
            allocation[name] = fitted
        for name, fitted in allocation.items():
            if fitted != name and fitted in present and fitted not in allocation:
                raise IdentifierCollisionError(
                    first=name, second=fitted, emitted=fitted,
                    dialect=self.sqlglot_name, limit=limit,
                )
        return {k: v for k, v in allocation.items() if k != v}

    def rewrite_emitted_sql(
        self, sql: str, *, aliases: Sequence[str] = (), exempt: frozenset[str] = frozenset(),
    ) -> str:
        """Fit over-limit SLayer-minted identifiers in the final SQL (literals/comments excepted)."""
        return self.fit_emitted(self.masked(sql), aliases=aliases, exempt=exempt).sql

    def fit_emitted(
        self, text: MaskedSql, *, aliases: Sequence[str] = (), exempt: frozenset[str] = frozenset(),
    ) -> MaskedSql:
        """``rewrite_emitted_sql`` of an already-masked text, its mask carried along."""
        mapping = self._emission_fit_map(text=text, aliases=aliases, exempt=exempt)
        return substitute_in(text, mapping, quote=self.quote_identifier)

    def assert_no_overlimit_identifiers(
        self, sql: str, *, exempt: frozenset[str] = frozenset(),
    ) -> None:
        """Raise if the final SQL still carries a non-exempt over-limit identifier."""
        self.assert_fits(self.masked(sql), exempt=exempt)

    def assert_fits(self, text: MaskedSql, *, exempt: frozenset[str] = frozenset()) -> None:
        """``assert_no_overlimit_identifiers`` of an already-masked text."""
        limit = self.max_identifier_bytes
        if limit is None:
            return
        survivors = [
            t for t in overlimit_in(text, limit=limit, quote_styles=[self._identifier_quote_anchors()])
            if t not in exempt
        ]
        if survivors:
            raise IdentifierLengthError(
                tokens=survivors, dialect=self.sqlglot_name, limit=limit,
            )

    def decode_result_keys(
        self,
        rows: list[dict[str, Any]],
        *,
        aliases: Sequence[str] = (),
    ) -> list[dict[str, Any]]:
        """Reverse the write-side rewrite on result-row keys."""
        mapping = self.decode_alias_map(aliases)
        if not mapping:
            return rows
        return [self._rekey_row(row=row, mapping=mapping) for row in rows]

    #: The functions ``register_udfs`` registers: SLayer's own, not the database's.
    slayer_registered_functions: ClassVar[frozenset[str]] = frozenset()

    def register_udfs(self, dbapi_connection) -> None:  # NOSONAR(S1172) — no-op hook default; overrides use it
        """Hook: register UDFs on every fresh connection."""
        return None

    def explain_session(self, enabled: bool) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the statement switching session plan mode on (``enabled``) or off; ``None`` without one."""
        return None

    def explain_statements(self, sql: str) -> ExplainStatements:
        """The EXPLAIN of rendered ``sql``: in session plan mode, else behind the keyword prefix."""
        on, off = self.explain_session(True), self.explain_session(False)
        if on is not None and off is not None:
            return ExplainStatements(
                statement=sql, session_on=on.sql(dialect=self.sqlglot_name), session_off=off.sql(dialect=self.sqlglot_name),
            )
        if self.explain_prefix is None:
            raise ExplainUnsupportedError(
                f"EXPLAIN is not supported for dialect '{self.sqlglot_name}'. "
                "Use dry_run=True to inspect the generated SQL instead."
            )
        return ExplainStatements(statement=f"{self.explain_prefix} {sql}")

    # Runtime hooks: keep dialect conditionals out of engine_factory / client.

    #: The connection fields this type reads; ``None`` for a type that predates the field check (unread ones warn).
    connection_fields: ClassVar[frozenset[str] | None] = None

    #: Connection values a datasource of this type holds offline only to pass its save check; none reaches a driver.
    offline_placeholders: ClassVar[Mapping[str, str]] = {}

    def offline_datasource(
        self, *, name: str, ds_type: str, settings: Mapping[str, Any] | None = None,
    ) -> DatasourceConfig:
        """A datasource of ``ds_type`` for an offline compile: ``settings`` without their connection fields, plus
        this type's placeholders."""
        from slayer.core.models import DatasourceConfig  # noqa: PLC0415  # ALLOW(import-not-top): circular — core.models imports the dialects

        kept = {k: v for k, v in (settings or {}).items() if k not in OFFLINE_UNREAD_FIELDS}
        return DatasourceConfig.model_validate({**kept, **self.offline_placeholders, "name": name, "type": ds_type})

    def check_connection_fields(self, datasource: "DatasourceConfig") -> list[str]:
        """Hook: refuse what this type cannot connect with (``DatasourceFieldError``); returns the warnings a save
        reports. Fields this type does not read are refused when it builds its URL from fields."""
        if self.connection_fields is None:
            return [unread_field_warning(datasource, f) for f in TIER2_CONNECTION_FIELDS if is_set(datasource, f)]
        limit = datasource.connect_timeout
        if limit is not None and not (math.isfinite(limit) and limit > 0):
            raise refusal(datasource, "connect_timeout", reason="connect_timeout must be a positive number of seconds")
        unread = sorted(f for f in CONNECTION_FIELDS - self.connection_fields if is_set(datasource, f))
        if datasource.connection_string:
            unread = [f for f in unread if f in CHECKED_WITH_URL]
        if unread:
            raise refusal(datasource, *unread, reason=f"type {datasource.type!r} does not read {', '.join(unread)}")
        if datasource.connection_string:
            return []
        if "tls" in self.connection_fields and is_set(datasource, "ca_certificate") and not datasource.tls:
            raise refusal(datasource, *TLS_FIELDS, reason="ca_certificate applies only with tls: true")
        return []

    def build_connection_url(self, datasource: "DatasourceConfig") -> str:
        """Hook: the URL built from ``datasource``'s fields; here ``<scheme>://user:password@host:port/database``."""
        scheme = self.driver_facts(datasource.type).url_scheme
        if scheme is None:
            raise refusal(datasource, "type", reason="a datasource without a connection_string needs a type")
        host, port = datasource.split_host_port()
        return URL.create(
            drivername=scheme, username=datasource.username or None, password=datasource.password or None,
            host=host, port=port, database=datasource.database or "",
        ).render_as_string(hide_password=False)

    def engine_fingerprint(self, datasource: "DatasourceConfig") -> str:
        """Digest of the connection fields this type reads, which an engine is built from beyond its URL."""
        if not self.connection_fields:
            return ""
        return _digest("\x00".join(f"{f}={getattr(datasource, f)!r}" for f in sorted(self.connection_fields)))

    def connect_limit(self, datasource: "DatasourceConfig") -> float | None:
        """Seconds establishing a connection may take where this type bounds it; ``None`` where it does not."""
        if not self.connection_fields or "connect_timeout" not in self.connection_fields:
            return None
        return datasource.connect_timeout or DEFAULT_CONNECT_TIMEOUT

    def credentials_rejected(self, exc: BaseException) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``exc`` is the server refusing the datasource's credentials."""
        return False

    def statement_timed_out(self, exc: BaseException) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``exc`` is the server stopping a statement at its statement timeout."""
        return False

    @property
    def reports_statement_timeouts(self) -> bool:
        """Whether ``statement_timed_out`` recognises the server stopping a statement."""
        return type(self).statement_timed_out is not SqlDialect.statement_timed_out

    def build_engine(
        self,
        datasource: "DatasourceConfig",  # NOSONAR(S1172) — no-op hook default; overrides use it
        *,
        connection_string: str,  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> "sa.Engine | None":
        """Hook: a dialect-built engine, or ``None`` for ``engine_factory``'s default ``create_engine``."""
        return None

    def deferred_driver_modules(
        self,
        connection_string: str,  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> tuple[str, ...]:
        """Hook: driver modules the engine first imports at connect time, checked up front instead."""
        return ()

    def credential_fingerprint(self, datasource: "DatasourceConfig") -> str:
        """Digest of credentials not in the connection string; part of the engine cache key."""
        return _digest(datasource.credentials_json)

    #: Whether ``apply_session_overrides`` runs ahead of SQLAlchemy's first-connect statements, which then read the
    #: session it set (Oracle's default schema).
    session_overrides_first: ClassVar[bool] = False

    def apply_session_overrides(
        self,
        dbapi_connection: Any,  # NOSONAR(S1172) — no-op hook default; overrides use it
        datasource: "DatasourceConfig",  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> None:
        """Hook: session setup on every new pooled connection (e.g. ``USE WAREHOUSE``)."""
        return None

    def local_database(self, url: URL) -> LocalDatabase:  # NOSONAR(S1172) — no-op hook default
        """Hook: where ``url`` keeps its database; elsewhere by default."""
        return LocalDatabase()

    def missing_database_error(self, exc: BaseException) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``exc`` is the driver refusing to open a database file that does not exist."""
        return False

    def read_only_engine_args(
        self,
        *,
        url: URL,  # NOSONAR(S1172) — no-op hook default; overrides use it
        datasource: "DatasourceConfig",  # NOSONAR(S1172) — no-op hook default; overrides use it
        connect_args: Mapping[str, Any],  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> ReadOnlyEngineArgs:
        """Hook: engine arguments making ``url``'s connections read-only, merged with the caller's
        ``connect_args``; none by default."""
        return ReadOnlyEngineArgs()

    def make_connection_read_only(
        self, dbapi_connection: Any, *, profile: ServerProfile,  # NOSONAR(S1172) — no-op hook default
    ) -> None:
        """Hook: make a new connection to a non-memory database read-only, given its server's profile."""
        return None

    def begins_read_only(
        self,
        *,
        url: URL,  # NOSONAR(S1172) — no-op hook default; overrides use it
        datasource: "DatasourceConfig",  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> bool:
        """Hook: whether ``begin_read_only`` starts each transaction of ``url``'s connections."""
        return False

    def begin_read_only(self, dbapi_connection: Any) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook: start the connection's next transaction read-only, in place of the driver's own start."""
        return None

    @property
    def needs_sync_connections(self) -> bool:
        """Whether a per-connection hook (UDFs, session overrides, read-only setup) runs, which an async driver's
        connections cannot take."""
        cls = type(self)
        return (
            cls.register_udfs is not SqlDialect.register_udfs
            or cls.apply_session_overrides is not SqlDialect.apply_session_overrides
            or cls.make_connection_read_only is not SqlDialect.make_connection_read_only
        )

    @property
    def builds_sync_engines(self) -> bool:
        """Whether this type's engines are synchronous ones: a per-connection hook, its own build or the client's
        own timeout needs them."""
        return (
            self.needs_sync_connections or self.client_side_timeout
            or type(self).build_engine is not SqlDialect.build_engine
        )

    #: The server enforces no statement timeout: the client cancels an over-time statement itself.
    client_side_timeout: ClassVar[bool] = False

    def cancel_statement(self, dbapi_connection: Any, *, limit: float) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook (``client_side_timeout``): from another thread, cancel the statement running on
        ``dbapi_connection`` at the server, within ``limit`` seconds."""
        return None

    def abort_connection(self, dbapi_connection: Any) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook (``client_side_timeout``): from another thread, break ``dbapi_connection``'s transport so that a
        statement running on it fails; never close or free the connection, which that statement's thread still uses."""
        return None

    def statement_timeout(self, timeout_seconds: int) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: statement that sets the timeout before the query, or ``None``."""
        return None

    def transaction_local_statement_timeout(self, timeout_seconds: int) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the timeout statement scoped to the current transaction, or ``None``."""
        return None

    def transaction_open(self, dbapi_connection: Any) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``dbapi_connection`` holds an open transaction; a connection returned without one is not
        rolled back (where overridden)."""
        return True

    def autocommit_in_force(self, dbapi_connection: Any) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook (``dialect_autocommit``): whether ``dbapi_connection`` is in autocommit."""
        return False

    def set_connection_timeout(self, dbapi_connection: Any, timeout_seconds: int) -> object:  # NOSONAR(S1172) — hook
        """Hook: put the timeout on the DBAPI connection; returns the prior state for restore."""
        return None

    def restore_connection_timeout(self, dbapi_connection: Any, prior: object) -> None:  # NOSONAR(S1172) — hook
        """Hook: undo ``set_connection_timeout`` with the state it returned."""
        return None

    def server_profile_sql(self) -> str | None:
        """Hook: probe whose one row ``parse_server_profile`` reads as ``base_row``, or ``None``."""
        return None

    def time_setting_probe(self, profile: ServerProfile) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: follow-up probe for the time-type setting (its row is ``time_row``), or ``None``."""
        return None

    #: Whether a time of day needs a server version or setting here (``time_of_day_refusal``).
    time_of_day_gated: ClassVar[bool] = False
    #: This statement's time of day needs the server's time-type setting sent with it.
    sends_time_setting: bool = False

    def time_of_day_refusal(self, profile: ServerProfile, *, construct: str) -> Optional[ServerVersionError]:  # NOSONAR(S1172) — no-op hook default
        """Hook: why this server or user cannot run ``construct``, a time of day, or ``None``."""
        return None

    def time_setting_needed(self, profile: ServerProfile) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether a time-of-day statement must enable the time-type setting on this server."""
        return False

    def attach_time_setting(self, statement: Expression) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook: enable the time-type setting on ``statement`` in place, where ``sends_time_setting``."""
        return None

    def type_probe(self, query: Expr) -> exp.Select:
        """Hook: ``query`` bounded to ``type_probe_rows`` rows, for typing its columns."""
        source = exp.Subquery(this=query.copy(), alias=exp.TableAlias(this=exp.to_identifier("_types")))
        return exp.select("*").from_(source).limit(self.type_probe_rows)

    def parse_server_profile(
        self,
        *,
        base_row: Sequence[Any] | None,  # NOSONAR(S1172) — no-op hook default; overrides use it
        time_row: Sequence[Any] | None = None,  # NOSONAR(S1172) — no-op hook default
    ) -> ServerProfile:
        """Hook: probe rows → profile; tolerant, never raises."""
        return ServerProfile()

    def timeout_permitted(self, profile: ServerProfile) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether this user may set the statement timeout."""
        return True

    #: The greatest date and timestamp the database's types hold, as literals in its own SQL (sql/conditioned-joins).
    greatest_date_sql: ClassVar[str] = "DATE '9999-12-31'"
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP '9999-12-31 23:59:59.999999'"
    greatest_timestamp_tz_sql: ClassVar[Optional[str]] = None
    #: How the database spells a native as-of join: ``join_type`` (``ASOF LEFT JOIN … ON``), ``match_condition``
    #: (``ASOF JOIN … MATCH_CONDITION (…) ON …``), or ``None`` for none.
    native_asof: ClassVar[Optional[Literal["join_type", "match_condition"]]] = None
    #: A native as-of join needs at least one equality.
    native_asof_needs_pairs: ClassVar[bool] = False

    def asof_point_on(self, *, pairs: Sequence[Expr], instant: Sequence[Expr],  # NOSONAR(S1172) — no-op hook default
                      start: Sequence[Expr]) -> Optional[Expr]:  # NOSONAR(S1172) — no-op hook default
        """Hook: the ``ON`` of a native as-of join matching the last row whose ``start`` point is at or before the
        ``instant`` point, among rows equal on ``pairs``; ``None`` where the database has no such join."""
        return None

    def greatest_value(self, datatype: DataType) -> Expr:
        """The greatest value of the date or timestamp ``datatype`` the database holds."""
        if datatype is DataType.DATE:
            text = self.greatest_date_sql
        elif datatype is DataType.DATETIME_TZ and self.greatest_timestamp_tz_sql is not None:
            text = self.greatest_timestamp_tz_sql
        else:
            text = self.greatest_timestamp_sql
        return _parsed_literal(text, read=self.sqlglot_name).copy()

    def conditioned_join_refusal(
        self, profile: ServerProfile, *, conditioned: Sequence[str], keyless: Sequence[str],  # NOSONAR(S1172)
    ) -> str | None:
        """Hook: why the database cannot run the conditioned hops ``conditioned`` (``keyless`` of them with no
        equality pair), or ``None``."""
        return None

    #: The database needs its server version to run a conditioned hop.
    conditioned_joins_gated: ClassVar[bool] = False

    def in_subquery_key(self, key: Expression) -> Expression:
        """Hook: the key an uncorrelated ``IN`` subquery projects; default unchanged."""
        return key

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        """Hook: one DB-API ``cursor.description`` row → its type, or ``None`` when the code is not this dialect's."""
        return describe_type_name_code(description_row)

    def result_cell_kind(self, description_row: Sequence[Any]) -> ResultCellKind:
        """How one ``cursor.description`` row's cells are read: JSON text, a list of JSON texts, or otherwise."""
        return result_cell_kind(self.describe_cursor_column(description_row), json_types=self.json_db_types)

    def describe_result_statement(self, probe: exp.National) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: a statement whose rows describe ``probe``'s result columns, or ``None`` to read the cursor."""
        return None

    def read_result_description(self, rows: list[dict[str, Any]]) -> dict[str, ResultColumnType]:  # NOSONAR(S1172) — no-op hook default
        """Hook: ``describe_result_statement``'s rows → the result's column types."""
        return {}

    def result_undescribable(self, exc: BaseException) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``exc`` says the describe statement cannot type this result (the cursor is read instead)."""
        return False

    def result_census_select(self, columns: Sequence[str]) -> list[Expression] | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: a select-list counting ``columns``' stored value kinds over a sample, or ``None`` when the cursor types them."""
        return None

    def declared_types_select(self, sources: Sequence[ColumnSource]) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: a query of ``(result column, declared type)`` for ``sources``, where the census cannot type a
        declared type's values; ``None``: nothing to read."""
        return None

    def declared_result_types(self, rows: Sequence[Sequence[Any]]) -> dict[str, ResultColumnType]:  # NOSONAR(S1172) — no-op hook default
        """Hook: ``declared_types_select``'s rows → the result columns their declaration types."""
        return {}

    def result_census_types(  # NOSONAR(S1172) — no-op hook default
        self, *, columns: Sequence[str], row: Sequence[Any] | None,
    ) -> dict[str, ResultColumnType]:
        """Hook: ``result_census_select``'s row → the result's column types."""
        return dict.fromkeys(columns, ResultColumnType(type=DataType.STRING))

    def fragment_references(self, text: str) -> list[FragmentReference] | None:
        """The root-scope references of native SQL ``text`` read in this dialect; ``None`` when it does not parse."""
        try:
            parsed = sqlglot.parse_one(prequote_reserved_identifiers(text, dialect=self.sqlglot_name),
                                       dialect=self.sqlglot_name)
        except Exception:  # noqa: BLE001 — the surface reading ``text`` reports it
            return None
        return fragment_references(parsed) if isinstance(parsed, Expression) else None

    # Measure relations (spec: compatibility/measure-relation-sources).

    def measure_relation(self, source: Expr) -> MeasureRelation | UnsupportedMeasureRelation:  # NOSONAR(S1172) — hook default
        """The measure relation a dataset's parsed ``source`` is, else why it is not one."""
        return UnsupportedMeasureRelation(reason=(
            f"{self.database_name} exposes no measure relation SLayer can evaluate "
            f"(see the {ENGINE_COMPLIANCE_PAGE} documentation)"))

    def build_source_measure(self, value: Expression) -> Expression:
        """The engine's evaluation of source measure ``value`` in the query's context."""
        raise self._no_measure_relations()

    def measure_catalog_statement(self, relation: MeasureRelation) -> exp.Command:
        """The statement returning the engine's description of ``relation``'s columns as one text cell."""
        raise self._no_measure_relations()

    def measure_catalog_columns(self, description: str) -> list[MeasureRelationColumn]:
        """The columns ``measure_catalog_statement``'s cell describes."""
        raise self._no_measure_relations()

    def _no_measure_relations(self) -> UnsupportedServerFunctionError:
        return UnsupportedServerFunctionError(
            summary=f"Measure relations are not supported on {self.database_name}.",
            suggestion=f"See the {ENGINE_COMPLIANCE_PAGE} documentation for the engines that expose one.",
        )

    def statement_execution_options(self, statement: Expr) -> dict[str, Any]:  # NOSONAR(S1172) — hook signature
        """Driver execution options ``statement`` runs with, beyond verbatim execution."""
        return {}

    def forward_execution_options(self, sa_dialect: Any) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook: make ``sa_dialect`` apply ``statement_execution_options`` to a statement run without parameters."""
        return None

    # Structure reflection: the one reader of a live table's columns and keys.

    def reflect_columns(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> list[ReflectedColumn]:
        """Inspector columns; when it raises, ``columns_query`` plus ``column_comments_query``."""
        location = TableLocation(name=table, schema_name=schema, catalog=catalog)
        try:
            raw = inspector.get_columns(table, schema=self.inspector_schema(location.schema_location))
            return self.columns_from_inspector(raw, connection=connection, inspector=inspector, location=location)
        except Exception:  # noqa: BLE001 — catalog fallback below
            recover(connection)
        rows = fetch(connection, self.columns_query(location), dialect=self.sqlglot_name)
        comments = self._column_comments(connection=connection, location=location)
        return [
            self.column_of_type_name(name=name, data_type=dtype, comment=comments.get(name)).model_copy(
                update={"nullable": catalog_nullable(rest[0]) if rest else None},
            )
            for name, dtype, *rest in rows
        ]

    def column_of_type_name(self, *, name: str, data_type: str | None, comment: str | None) -> ReflectedColumn:
        """Hook: a live column the catalog types as ``data_type``."""
        return column_from_type_string(
            name=name, data_type=data_type, comment=comment, zoned_types=self.zoned_timestamp_db_types,
            json_types=self.json_db_types, instant=self.is_instant_db_type,
        )

    def column_of_sa_type(
        self, *, name: str, sa_type: sa.types.TypeEngine, comment: str | None, sa_dialect: Any,
    ) -> ReflectedColumn:
        """Hook: a live column the Inspector types as ``sa_type``."""
        return column_from_sa_type(
            name=name, sa_type=sa_type, comment=comment, zoned_types=self.zoned_timestamp_db_types,
            json_types=self.json_db_types, sa_dialect=sa_dialect, instant=self.is_instant_db_type,
        )

    def columns_from_inspector(
        self, raw: list[dict[str, Any]], *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,  # NOSONAR(S1172) — hook signature
    ) -> list[ReflectedColumn]:
        """Hook: the Inspector's column dicts as columns; where ``catalog_types_query`` is given, one the driver cannot
        type (``NullType``, e.g. ``JSON``) reads its catalog type."""
        sa_dialect = getattr(inspector, "dialect", None)
        columns = [
            self.column_of_sa_type(name=c["name"], sa_type=c["type"], comment=c.get("comment"), sa_dialect=sa_dialect)
            .model_copy(update={"nullable": self.inspector_nullable(c)})
            for c in raw
        ]
        untyped = {c["name"] for c in raw if self.needs_catalog_type(c["type"])}
        catalog = self.catalog_types_query(location) if untyped else None
        if catalog is None:
            return columns
        declared = {row[0]: row[1] for row in fetch(connection, catalog, dialect=self.sqlglot_name)}
        return [
            self.column_of_type_name(name=c.name, data_type=declared.get(c.name), comment=c.comment).model_copy(
                update={"quoted": c.quoted, "nullable": c.nullable},
            )
            if c.name in untyped else c
            for c in columns
        ]

    def needs_catalog_type(self, sa_type: sa.types.TypeEngine) -> bool:
        """Hook: whether a column the Inspector types as ``sa_type`` reads its catalog type instead."""
        return is_untyped_sa_type(sa_type)

    def inspector_nullable(self, reflected: Mapping[str, Any]) -> bool | None:
        """Hook: an Inspector column dict's nullability; ``None`` when it states none."""
        nullable = reflected.get("nullable")
        return nullable if isinstance(nullable, bool) else None

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:  # NOSONAR(S1172) — hook signature
        """``(column name, declared type)`` of one table, for the columns its driver cannot type; ``None``: such
        columns keep the driver's reading."""
        return None

    def columns_query(self, location: TableLocation) -> exp.Select:
        """``(column_name, data_type, is_nullable)`` of one table from INFORMATION_SCHEMA, in column order."""
        conditions = [eq_literal(col("table_name"), location.name)]
        if location.schema_name:
            conditions.append(eq_literal(col("table_schema"), location.schema_name))
        if location.catalog:
            conditions.append(eq_literal(col("table_catalog"), location.catalog))
        return (
            exp.select(col("column_name"), col("data_type"), col("is_nullable"))
            .from_(relation("columns", db="information_schema", catalog=self.information_schema_catalog(location)))
            .where(all_of(conditions))
            .order_by(col("ordinal_position"))
        )

    def information_schema_catalog(self, location: TableLocation) -> exp.Identifier | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the catalog whose INFORMATION_SCHEMA describes ``location``; ``None`` reads the connection's."""
        return None

    def column_comments_query(self, location: TableLocation) -> exp.Select | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: ``(column_name, comment)`` of one table, or ``None`` when comments have no catalog source."""
        return None

    def _column_comments(self, *, connection: CatalogConnection | None, location: TableLocation) -> dict[str, str]:
        query = self.column_comments_query(location)
        if query is None:
            return {}
        try:
            rows = fetch(connection, query, dialect=self.sqlglot_name)
        except Exception:  # noqa: BLE001 — comments are optional
            recover(connection)
            return {}
        return {name: comment for name, raw in rows if (comment := clean_comment(raw))}

    def reflect_table_keys(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> TableKeys:
        """PK, FKs and whole-table unique key sets; each read best-effort, a failure logged at WARNING and listed."""
        argument = self.inspector_schema(TableLocation(name=table, schema_name=schema, catalog=catalog).schema_location)
        return keys_of_reads(
            primary_key=best_effort(
                lambda: self._primary_key(
                    connection=connection, inspector=inspector, table=table, schema=schema, catalog=catalog,
                ),
                connection=connection, default=[], table=table, what="primary key",
            ),
            foreign_keys=best_effort(
                lambda: inspector_foreign_keys(inspector, table=table, schema=argument),
                connection=connection, default=[], table=table, what="foreign keys",
            ),
            unique_sets=[
                best_effort(
                    lambda: inspector_unique_constraints(inspector, table=table, schema=argument),
                    connection=connection, default=[], table=table, what="unique constraints",
                ),
                best_effort(
                    lambda: inspector_unique_indexes(inspector, table=table, schema=argument),
                    connection=connection, default=[], table=table, what="unique indexes",
                ),
            ],
        )

    def _primary_key(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> list[str]:
        """The Inspector's PK; when it yields none, ``primary_key_query`` (unless the Inspector is final)."""
        try:
            location = TableLocation(name=table, schema_name=schema, catalog=catalog).schema_location
            result = inspector.get_pk_constraint(table, schema=self.inspector_schema(location))
            found = inspector_column_names(result.get("constrained_columns")) if isinstance(result, dict) else None
        except Exception:
            if self.primary_key_inspector_only:
                raise
            recover(connection)
            found = None
        if found or self.primary_key_inspector_only:
            return found or []
        query = self.primary_key_query(TableLocation(name=table, schema_name=schema, catalog=catalog))
        return [row[0] for row in fetch(connection, query, dialect=self.sqlglot_name)]

    def primary_key_query(self, location: TableLocation) -> exp.Select:
        """PK column names from INFORMATION_SCHEMA; joined on the catalog too (DuckDB reuses constraint names)."""
        on = [
            exp.EQ(this=col("constraint_name", "tc"), expression=col("constraint_name", "kcu")),
            exp.EQ(this=col("table_schema", "tc"), expression=col("table_schema", "kcu")),
        ]
        where = [
            eq_literal(col("table_name", "tc"), location.name),
            eq_literal(col("constraint_type", "tc"), "PRIMARY KEY"),
        ]
        if location.catalog:
            on.append(exp.EQ(this=col("table_catalog", "tc"), expression=col("table_catalog", "kcu")))
            where.append(eq_literal(col("table_catalog", "tc"), location.catalog))
        if location.schema_name:
            where.append(eq_literal(col("table_schema", "tc"), location.schema_name))
        return (
            exp.select(col("column_name", "kcu"))
            .from_(relation("table_constraints", db="information_schema", alias="tc"))
            .join(relation("key_column_usage", db="information_schema", alias="kcu"), on=all_of(on))
            .where(all_of(where))
        )

    def url_default_schema(self, *, url: URL) -> str | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the default schema the connection URL fixes, known without a request; ``None`` when it fixes none."""
        return None

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:
        """The connection's default schema: the Inspector's, else ``current_schema()``; ``None`` when unknown."""
        try:
            name = inspector.default_schema_name
        except Exception:  # noqa: BLE001
            name = None
        if isinstance(name, str) and name:
            return name
        if connection is None:
            return None
        try:
            row = connection.exec_driver_sql("SELECT current_schema()").fetchone()
        except Exception:  # noqa: BLE001 — dialect may lack current_schema()
            recover(connection)
            return None
        value = row[0] if row else None
        return value if isinstance(value, str) and value else None

    def reflect_schema_description(
        self, *, connection: sa.Connection, schema: str | None, configured_schema: str | None,  # NOSONAR(S1172) — no-op hook default
    ) -> str | None:
        """Hook: the schema's own description (``schema``, else the connection's, else ``configured_schema``)."""
        return None

    def current_catalog_sql(self) -> str | None:
        """Hook: the statement reading the connection's current catalog; ``None`` where schemas sit in no catalog."""
        return None

    def url_current_catalog(self, *, url: URL) -> str | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the current catalog the connection URL fixes, known without a request; ``None``: read by
        ``current_catalog_sql``."""
        return None

    # Schemas and their relations: the one reader of a schema's existence and contents.

    def inspector_schema(self, location: SchemaLocation | None) -> str | None:
        """Hook: the Inspector's ``schema=`` argument for ``location`` (``None``: the connection default)."""
        if location is None:
            return None
        if location.catalog is None:
            return location.name
        return f"{location.catalog}.{location.name}"  # SQLAlchemy's multipart ``schema=`` convention

    def reflect_schema_locations(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> list[SchemaLocation]:
        """Every visible schema; the Inspector's names, each one schema."""
        return [SchemaLocation(name=name) for name in inspector.get_schema_names() or []]

    def reflect_name_equality(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> NameEquality:
        """Hook: how the database compares names; a dialect whose equality follows a setting reads it."""
        return self.name_equality

    def reflect_schema_exists(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation,
        equality: NameEquality,
    ) -> bool:
        """Whether ``location`` exists: by default, whether it is listed, compared by ``equality``."""
        return listing_has(self.reflect_schema_locations(connection=connection, inspector=inspector), location,
                           dialect=self, equality=equality)

    def reflect_listed_location(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation,
        equality: NameEquality,
    ) -> SchemaLocation | None:
        """``location`` as the database lists it, else as given where it exists unlisted; ``None`` when absent."""
        found = listed_match(self.reflect_schema_locations(connection=connection, inspector=inspector), location,
                             dialect=self, equality=equality)
        if found is not None:
            return found
        exists = self.reflect_schema_exists(connection=connection, inspector=inspector, location=location,
                                            equality=equality)
        return location if exists else None

    def reflect_schema_objects(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: SchemaLocation | None,
    ) -> ObjectListing:
        """The tables, views and materialized views of ``location`` (``None``: the connection default)."""
        schema = self.inspector_schema(location)
        return ObjectListing(
            tables=list(inspector.get_table_names(schema=schema) or []),
            views=inspector_object_names(inspector, accessor="get_view_names", schema=schema),
            materialized_views=inspector_object_names(inspector, accessor="get_materialized_view_names",
                                                      schema=schema),
        )

    def reflect_table_comment(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,
    ) -> str | None:
        """The table's own comment; raises ``NotImplementedError`` where the dialect records none."""
        comment = inspector.get_table_comment(
            location.name, schema=self.inspector_schema(location.schema_location),
        )
        return clean_comment(comment.get("text"))

    def reflect_table_exists(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,
    ) -> bool:
        """Whether ``location`` names an existing table or view."""
        return bool(inspector.has_table(location.name, schema=self.inspector_schema(location.schema_location)))


_MixinBase = SqlDialect if TYPE_CHECKING else object


#: The characters an introduced name holding one of is encoded for (``encode_alias``).
_ENCODED_CHARS = frozenset('.%"')


class DottedAliasManglingMixin(_MixinBase):
    """Shared ``.``-to-``___`` alias mangling for BigQuery / T-SQL.

    Mix in before ``SqlDialect`` so the base length pass runs first.
    """


    def fit_alias(self, name: str) -> str:
        """Fit against the post-mangle length; the result stays dotted."""
        return fit_identifier(
            name=name, limit=self.max_identifier_bytes, expand=encode_alias,
        )

    def emit_alias(self, alias: str) -> str:
        """The final identifier: length-fitted, then dot-mangled."""
        return encode_alias(self.fit_alias(alias))

    def encode_names(
        self, statement: Expression, *, exempt: frozenset[str] = frozenset(),
    ) -> tuple[Expression, frozenset[str]]:
        """Each name the statement introduces, and each reference to one, length-fitted then encoded; a physical
        table, and a column read from one, keep their names."""
        owner: dict[str, str] = {}

        def rename(name: str) -> Optional[str]:
            if not _ENCODED_CHARS.intersection(name):
                return None
            emitted = encode_alias(name) if name in exempt else self.emit_alias(name)
            prior = owner.setdefault(emitted, name)
            if prior != name:
                raise IdentifierCollisionError(first=prior, second=name, emitted=emitted, dialect=self.sqlglot_name,
                                               limit=self.max_identifier_bytes)
            return emitted

        return rename_introduced(statement, rename=rename), frozenset(owner)

    def decode_result_keys(
        self,
        rows: list[dict[str, Any]],
        *,
        aliases: Sequence[str] = (),
    ) -> list[dict[str, Any]]:
        """Reverse the mangling on result-row keys."""
        mapping = self.decode_alias_map(aliases)
        return [
            self._rekey_row(row=row, mapping=mapping, fallback=decode_alias)
            for row in rows
        ]
