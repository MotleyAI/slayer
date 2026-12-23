"""ClickhouseDialect.

ClickHouse uses native ``median(x)`` directly and the parametric
``quantile(p)(x)`` form for percentile. CORR / COVAR_SAMP / COVAR_POP
are native. log10 and log2 are native.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from zoneinfo import ZoneInfo
from typing import Any, ClassVar, Literal, Optional

from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression

from slayer.core.keys import WindowFrameSpec, WindowKey
from slayer.core.enums import SUB_DAY_GRANULARITIES, DataType, DatePart, TimeGranularity, TypeKind, kind_of
from slayer.core.granularity import Granularity, bucket_type
from slayer.core.json_path import JsonPath
from slayer.core.errors import ServerVersionError
from slayer.core.regex_pattern import RegexPattern, RegexReplacement, parse_regex
from slayer.sql.dialects.base import (
    AngleFn,
    DecimalArithmeticOp,
    NativeFn,
    fresh_name,
    LIST_POSITION,
    LIST_VALUE,
    PORTABLE_LIBRARY,
    TIME_OF_DAY_TEXT,
    ExtremumFn,
    ListRelation,
    ServerProfile,
    SqlDialect,
    TextFn,
    anon,
    as_text,
    case,
    decimal_parts,
    element_lambda,
    is_not_null,
    is_null,
    iso_text,
    lit,
    literal_int,
    number_literal_text,
    pad_fill,
    time_precision,
    trimmed_fraction,
    zone_name,
)
from slayer.sql.dialects._clickhouse_cells import array_reader, read_bool
from slayer.sql.dialects._ordered_set_split import ranked_percentiles, split_percentile_selects
from slayer.sql.dialects.patterns import RE2, RegexFlavour
from slayer.sql.dialects.reflection import (
    TableLocation,
    all_of,
    call,
    clickhouse_wraps_nullable,
    col,
    eq_literal,
    relation,
    unwrap_clickhouse_wrapper_str,
)

#: A ``DateTime`` / ``DateTime64`` type naming its zone: an instant.
_ZONED_DATETIME = re.compile(r"^DateTime(64)?\s*\(.*'[^']+'\s*\)$", re.I)
#: Byte-based string functions and their character (UTF-8) counterparts.
_UTF8_FUNCTIONS = {exp.Substring: "substringUTF8", exp.Lower: "lowerUTF8", exp.Upper: "upperUTF8"}
_JSON_SCALAR_TYPES = ("Int64", "UInt64", "Double", "Bool")
#: Types ClickHouse refuses inside ``Nullable``.
_NEVER_NULLABLE = (*exp.DataType.NESTED_TYPES, exp.DataType.Type.LOWCARDINALITY, exp.DataType.Type.JSON)


_DECIMAL128_DIGITS, _DECIMAL256_DIGITS = 38, 76
#: ``HH:MM`` text: ClickHouse would read it as minutes and seconds.
_HOUR_MINUTE_TEXT = r"^[0-9]{2}:[0-9]{2}$"


def _null_when_empty(quantile: Expression, *, value: Expression) -> Expression:
    """NULL over no non-NULL values: a quantile there is NaN or the type's default."""
    empty = exp.EQ(this=exp.Count(this=value.copy()), expression=exp.Literal.number(0))
    return exp.If(this=empty, true=exp.Null(), false=quantile)


def _to_decimal(width: int) -> str:
    """The ``to…OrNull`` reader of a Decimal ``width`` digits wide."""
    return "toDecimal128OrNull" if width <= _DECIMAL128_DIGITS else "toDecimal256OrNull"


def _spelled_type(to: exp.DataType) -> str:
    """``to`` as ClickHouse spells it, never ``Nullable``."""
    spelled = to.sql(dialect="clickhouse")
    return spelled[len("Nullable("):-1] if spelled.startswith("Nullable(") and spelled.endswith(")") else spelled


def _json_parts(value: Expression, path: JsonPath, *, native: bool) -> tuple[Expression, list[Expression]]:
    """The JSON text (a native input serialised from the cast's operand) and ``path`` as key arguments."""
    if native:
        document = anon("toString", value.this if isinstance(value, exp.Cast) else value)
    else:
        document = value.copy()
    return document, [lit(step + 1) if isinstance(step, int) else lit(step) for step in path.steps]


def _compact(values: Expression) -> Expression:
    """``arrayFilter(e -> e IS NOT NULL, values)`` (the lambda comes first here)."""
    element = exp.to_identifier(fresh_name("e", values))
    keep = exp.Lambda(this=is_not_null(exp.Column(this=element.copy())), expressions=[element])
    return exp.Anonymous(this="arrayFilter", expressions=[keep, values.copy()])


def _positioned_rows(values: Expression, *, kind: str) -> Expression:
    """``arrayMap(i -> CAST(tuple(values[i], i) AS Tuple(value T, pos)), arrayFilter(i -> values[i] IS NOT NULL,
    arrayEnumerate(values)))``: NULLs leave before the cast to the non-Nullable ``T``."""
    index = exp.to_identifier(fresh_name("i", values))
    row_type = exp.DataType.build(f"STRUCT<{LIST_VALUE} {kind}, {LIST_POSITION} BIGINT>")

    def element(i: Expression) -> Expression:
        return anon("arrayElement", values.copy(), i.copy())

    i = exp.Column(this=index.copy())
    kept = exp.Lambda(this=is_not_null(element(i)), expressions=[index.copy()])
    positions = exp.Anonymous(this="arrayFilter", expressions=[kept, anon("arrayEnumerate", values.copy())])
    as_row = exp.Lambda(this=exp.Cast(this=anon("tuple", element(i), i.copy()), to=row_type), expressions=[index])
    return anon("arrayMap", as_row, positions)


def _utf8(node: Expression) -> Expression:
    """Character semantics for the byte-based string functions."""
    for cls, name in _UTF8_FUNCTIONS.items():
        if type(node) is cls:
            args = [node.this, *(node.args[k] for k in ("start", "length") if node.args.get(k) is not None)]
            return exp.Anonymous(this=name, expressions=args)
    if isinstance(node, exp.StrPosition):
        return exp.Anonymous(this="positionUTF8", expressions=[node.this, node.args["substr"]])
    return node


def _byte(value: Expression, position: int) -> Expression:
    return exp.Anonymous(this="ascii", expressions=[exp.Anonymous(this="substring", expressions=[
        value.copy(), exp.Literal.number(position), exp.Literal.number(1)])])


def _bool_as_int(cast: Expression, to: exp.DataType) -> Expression:
    """A boolean as 0 / 1, like ClickHouse's own predicates: the HTTP driver returns ``Bool`` as text."""
    return anon("toUInt8", cast) if to.is_type(exp.DataType.Type.BOOLEAN) else cast


def _based_log(node: Expression) -> Expression:
    """``LOG(b, x)`` as ``log2(x) / log2(b)`` (``log`` takes one argument); base 2 or 10 stays for its native alias."""
    if not isinstance(node, exp.Log) or node.args.get("expression") is None:
        return node
    base = node.this
    if isinstance(base, exp.Literal) and base.is_number and float(base.this) in (2, 10):
        return node
    return exp.Div(this=anon("log2", node.expression), expression=anon("log2", base))


_CH_CORRELATED_SETTING = "allow_experimental_correlated_subqueries"
_CORRELATED_MIN_VERSION = (25, 4, 0)
_CORRELATED_DEFAULT_ON_VERSION = (25, 8, 0)
_CH_TIME_SETTING = "enable_time_time64_type"
_TIME_MIN_VERSION = (25, 6, 0)
# A range test in a ``LEFT JOIN``'s ``ON`` runs from 24.12 (tasks.md of the conditioned-relationships change).
_CONDITIONED_MIN_VERSION = (24, 12, 0)
_TIME_DEFAULT_ON_VERSION = (25, 12, 0)
_TIMEOUT_SETTING = "max_execution_time"
# Reads, plus the settings SLayer sends with them.
_READONLY_SETTING = "readonly"
_READS_AND_SETTINGS = 2
_ABSENT = object()
_BOOL_SETTING_VALUES = {"1": True, "true": True, "0": False, "false": False}
_BOOL_TYPES = frozenset({"Bool", "Nullable(Bool)"})


def _parse_clickhouse_version(raw: Any) -> tuple[int, ...] | None:
    """Parse a ClickHouse ``version()`` string to ``(major, minor[, patch])``; ``None`` if unparseable."""
    if not isinstance(raw, str):
        return None
    match = re.match(r"\s*v?(\d+)\.(\d+)(?:\.(\d+))?", raw)
    if not match:
        return None
    return tuple(int(part) for part in match.groups() if part is not None)


def _parse_readonly(raw: Any) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        return int(raw)
    return None


def _parse_bool_setting(raw: Any) -> bool | None:
    """``getSetting`` of a Bool setting: the driver may yield a bool, an int, or its text."""
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, int):
        return {0: False, 1: True}.get(raw)
    if isinstance(raw, str):
        return _BOOL_SETTING_VALUES.get(raw.strip().lower())
    return None


def _exists_beside_array_join(statement: Expr) -> bool:
    """Whether a SELECT of ``statement`` both ``ARRAY JOIN``s and filters by ``EXISTS`` (ClickHouse < 25.8 cannot plan it)."""
    return any(
        any(j.args.get("kind") == "ARRAY" for j in select.args.get("joins") or [])
        and select.args.get("where") is not None and select.args["where"].find(exp.Exists) is not None
        for select in statement.find_all(exp.Select)
    )


def _attach_ch_setting(ast: Expression, name: str) -> None:
    """Force ``name = 1``, preserving other settings.

    Any prior entry for this setting is dropped so a caller-supplied ``= 0`` can't leave
    the statement emitted with the setting disabled.
    """
    holder = _settings_holder(ast)
    kept = [s for s in (holder.args.get("settings") or []) if getattr(s.this, "name", None) != name]
    holder.set("settings", [*kept, exp.var(name).eq(1)])


def _attach_ch_correlated_setting(ast: Expression) -> None:
    _attach_ch_setting(ast, _CH_CORRELATED_SETTING)


def _settings_holder(ast: Expression) -> Expression:
    """The node carrying (or that should carry) this statement's ClickHouse ``SETTINGS``.

    sqlglot parks a trailing ``SETTINGS`` on the last branch of an unparenthesised
    ``UNION`` rather than the root, so honour that placement to avoid emitting two
    clauses. Only the set-operation's own right spine is followed — a nested ``FROM``
    subquery's ``SETTINGS`` is local to that rowset.
    """
    if ast.args.get("settings"):
        return ast
    if isinstance(ast, exp.SetOperation):
        node: Expression = ast
        while isinstance(node, exp.SetOperation):
            node = node.expression  # right branch owns the trailing SETTINGS
        if node.args.get("settings"):
            return node
    return ast


_CH_PART_FUNCTIONS = {
    DatePart.YEAR: "toYear", DatePart.ISO_YEAR: "toISOYear", DatePart.QUARTER: "toQuarter",
    DatePart.MONTH: "toMonth", DatePart.WEEK: "toISOWeek", DatePart.DAY: "toDayOfMonth",
    DatePart.DAY_OF_WEEK: "toDayOfWeek", DatePart.DAY_OF_YEAR: "toDayOfYear",
    DatePart.HOUR: "toHour", DatePart.MINUTE: "toMinute", DatePart.SECOND: "toSecond",
}
_CH_ADD_FUNCTIONS = {
    TimeGranularity.SECOND: "addSeconds", TimeGranularity.MINUTE: "addMinutes",
    TimeGranularity.HOUR: "addHours", TimeGranularity.DAY: "addDays",
    TimeGranularity.WEEK: "addWeeks", TimeGranularity.WEEK_SUNDAY: "addWeeks",
    TimeGranularity.MONTH: "addMonths", TimeGranularity.QUARTER: "addQuarters",
    TimeGranularity.YEAR: "addYears",
}


def _same_scale(value: Expression, other: Expression) -> Expression:
    """``value`` with the larger of its and ``other``'s decimal scales: ``value + other * 0``."""
    return exp.Paren(this=exp.Add(this=value.copy(), expression=exp.Mul(this=other.copy(), expression=lit(0))))


def _decimal_type_text(value: Decimal) -> str:
    """The narrowest ``DECIMAL(p, s)`` holding ``value`` exactly."""
    _sign, digits, exponent = value.as_tuple()
    scale = max(-int(exponent), 0)
    return f"DECIMAL({max(len(digits), scale, 1)}, {scale})"


def _nullable_offset(node: Expression) -> Expression:
    """``lead`` / ``lag`` over a non-``Nullable`` column read its type's default past a partition's edge: read NULL."""
    if isinstance(node, (exp.Lead, exp.Lag)):
        if not _nullable(node.this):
            node.set("this", anon("toNullable", node.this))
        return node
    if isinstance(node, exp.Anonymous) and str(node.this).lower() in ("leadinframe", "laginframe") and node.expressions:
        first = node.expressions[0]
        if not _nullable(first):
            first.replace(anon("toNullable", first.copy()))
    return node


def _nullable(value: Expression) -> bool:
    return isinstance(value, exp.Anonymous) and str(value.this).lower() == "tonullable"


class ClickhouseDialect(SqlDialect):
    greatest_date_sql: ClassVar[str] = "toDate32('2299-12-31')"
    greatest_timestamp_sql: ClassVar[str] = "toDateTime64('2299-12-31 23:59:59.999999', 6)"
    native_asof: ClassVar[Optional[Literal["join_type", "match_condition"]]] = "join_type"
    native_asof_needs_pairs: ClassVar[bool] = True
    conditioned_joins_gated: ClassVar[bool] = True
    enforces_unique_keys: ClassVar[bool] = False
    round_keeps_scale: ClassVar[bool] = True
    sqlglot_name: str = "clickhouse"
    array_cast_types: ClassVar[bool] = True
    unsigned_cast_types: ClassVar[frozenset[DType]] = frozenset({
        exp.DataType.Type.UTINYINT, exp.DataType.Type.USMALLINT, exp.DataType.Type.UINT, exp.DataType.Type.UBIGINT,
        exp.DataType.Type.UINT128, exp.DataType.Type.UINT256,
    })
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({exp.DataType.Type.INT128, exp.DataType.Type.INT256})
    ilike_native: ClassVar[bool] = True
    regex_flavour: ClassVar[Optional[RegexFlavour]] = RE2
    json_db_types: ClassVar[frozenset[str]] = frozenset({"JSON", "OBJECT"})
    like_escape_clause: ClassVar[bool] = False
    database_name: ClassVar[str] = "ClickHouse"
    system_schemas: ClassVar[frozenset[str]] = frozenset({"system", "information_schema", "INFORMATION_SCHEMA"})
    native_lists: ClassVar[bool] = True
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({"PI"})

    def joined_operand_column(self, value: Expression, *, compound: bool = False) -> Expression:
        """An outer join pads a non-Nullable column with its type's default here, so each column is made Nullable; a
        compound one cannot be (nor need be, for a variant), and its pad reads as its empty value."""
        return value if compound else exp.Anonymous(this="toNullable", expressions=[value])

    def finish_window(
        self, key: WindowKey, window: exp.Window,
        *, frame: Optional[WindowFrameSpec],  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """ClickHouse's in-frame offsets read the whole partition; ``CUME_DIST`` as two counts; a sample statistic over
        one row is NULL, not NaN; ``COUNT(x)`` as a sum of non-NULL flags (its own form misreads a Nullable column)."""
        function = key.function
        if function in ("lag", "lead"):
            window.set("spec", exp.WindowSpec(kind="ROWS", start="UNBOUNDED", start_side="PRECEDING",
                                              end="UNBOUNDED", end_side="FOLLOWING"))
            return window
        if function == "cume_dist":
            peers = window.copy()
            peers.set("this", exp.Count(this=exp.Star()))
            peers.set("spec", exp.WindowSpec(kind="RANGE", start="UNBOUNDED", start_side="PRECEDING",
                                             end="CURRENT ROW"))
            total = exp.Window(this=exp.Count(this=exp.Star()),
                               partition_by=[p.copy() for p in window.args.get("partition_by") or []] or None)
            return exp.Div(this=peers, expression=total)
        if function == "count" and not isinstance(window.this.this, exp.Star):
            value = window.this.this
            present = exp.If(this=exp.Not(this=exp.Is(this=value.copy(), expression=exp.Null())),
                             true=exp.Literal.number(1), false=exp.Literal.number(0))
            window.set("this", exp.Sum(this=present))
            return window
        if function in ("stddev", "stddev_samp", "variance", "var_samp"):
            return exp.Case(ifs=[exp.If(this=anon("isNaN", window.copy()), true=exp.Null())], default=window)
        return window

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``toTimeZone(v, Q)``; a naive value is first read as ``S`` wall clock."""
        if source is not None:
            value = exp.Anonymous(this="toDateTime64", expressions=[
                exp.Anonymous(this="toString", expressions=[value]), exp.Literal.number(6), zone_name(source)])
        return exp.Anonymous(this="toTimeZone", expressions=[value, zone_name(target)])

    def zoned_timestamp_cast(self, value: Expression) -> Optional[Expression]:
        """``toDateTime64(v, 6, Q)``: a plain cast drops the zone and with it the wall clock."""
        return self.promote_to_timestamp(value) if self.time_zone is not None else None

    def civil_read(self, value: Expression) -> Expression:
        """Under a zone, ``DateTime64(6, Q)`` of the same wall clock: ClickHouse compares timestamps as instants."""
        if self.time_zone is None:
            return value
        return exp.Anonymous(this="toDateTime64", expressions=[
            exp.Anonymous(this="toString", expressions=[value]), exp.Literal.number(6), exp.Literal.string(self.time_zone)])

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Anonymous(this="toDateTime64", expressions=[
            exp.Literal.string(iso_text(value)), exp.Literal.number(6), exp.Literal.string("UTC")])

    def is_instant_db_type(self, type_name: str) -> bool:
        """A ``DateTime`` / ``DateTime64`` naming a zone."""
        return _ZONED_DATETIME.match(unwrap_clickhouse_wrapper_str(type_name)) is not None

    def list_length(self, values: Expression) -> Expression:
        return anon("length", values)

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        """An absent list is ``[]`` here (no NULL lists)."""
        return anon("arraySort", anon("arrayDistinct", _compact(values)))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        return anon("has", _compact(values), value)

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return anon("hasAny", _compact(values), _compact(other))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        return anon("hasAll", values, _compact(other))

    def result_readers(
        self, description: Sequence[Any], *, column_types: Sequence[str] = (),  # NOSONAR(S1172) — unread here
    ) -> dict[int, Callable[[Any], Any]]:
        """The HTTP driver returns ``Bool`` and ``Array(T)`` cells as their text."""
        readers: dict[int, Callable[[Any], Any]] = {}
        for i, d in enumerate(description):
            type_code = d[1] if isinstance(d[1], str) else ""
            reader = read_bool if type_code in _BOOL_TYPES else array_reader(type_code)
            if reader is not None:
                readers[i] = reader
        return readers

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """``arrayExists(e -> predicate(e), values)``: no correlated subquery reads the outer row's list."""
        return anon("arrayExists", element_lambda(predicate, alias=alias), _compact(values))

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], leading: bool,
        positioned: bool = False,
    ) -> ListRelation:
        """``ARRAY JOIN`` of named tuples, so the element reads as ``alias.value``; ``positioned``: one array of
        ``(value, position)`` tuples, compacted once."""
        element_name = exp.to_identifier(fresh_name("e", values))
        kind = (element or DataType.OPAQUE).kind.value
        if positioned:
            return ListRelation(relation=exp.Alias(this=_positioned_rows(values, kind=kind), alias=alias.copy()),
                                join_kind="ARRAY")
        row_type = exp.DataType.build(f"STRUCT<{LIST_VALUE} {kind}>")
        as_row = exp.Lambda(this=exp.Cast(this=anon("tuple", exp.Column(this=element_name.copy())), to=row_type),
                            expressions=[element_name])
        rows = exp.Anonymous(this="arrayMap", expressions=[as_row, _compact(values)])
        return ListRelation(relation=exp.Alias(this=rows, alias=alias.copy()), join_kind="ARRAY")

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        """``groupUniqArray`` skips NULLs and returns ``[]`` over none."""
        return anon("arraySort", anon("groupUniqArray", value))

    def rewrite_target_ast(self, tree: Expression) -> Expression:
        """Character, not byte, semantics for substring / lower / upper / position."""
        return tree.transform(_utf8)

    def rewrite_library_ast(self, tree: Expression) -> Expression:
        return tree.transform(_based_log)

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        if fn == "left":
            return anon("leftUTF8", *args)
        if fn == "right":
            # rightUTF8 ignores a negative constant length over a column: drop the first |n| as a kept length.
            s, n = args
            kept = anon("greatest", exp.Add(this=anon("lengthUTF8", s), expression=n.copy()), lit(0))
            return anon("rightUTF8", s, case((exp.LT(this=n.copy(), expression=lit(0)), kept), default=n.copy()))
        if fn in ("lpad", "rpad"):
            node = anon("leftPadUTF8" if fn == "lpad" else "rightPadUTF8", args[0], args[1], pad_fill(args))
            return self._non_positive_empty(args[1], node, source=args[0])
        if fn == "reverse":
            # reverseUTF8 garbles four-byte characters; RE2 splits by code point.
            chars = anon("extractAll", anon("assumeNotNull", args[0]), lit("(?s)."))
            return case((is_null(args[0]), exp.Null()),
                        default=anon("arrayStringConcat", anon("arrayReverse", chars)))
        if fn == "concat_ws":
            item = exp.to_identifier("_v")
            present = exp.Lambda(this=anon("isNotNull", exp.column(item.copy())), expressions=[item])
            values = exp.Array(expressions=[a.copy() for a in args[1:]])
            return case((anon("isNull", args[0]), exp.Null()),
                        default=anon("arrayStringConcat", anon("arrayFilter", present, values), args[0]))
        return super().build_text_call(fn, args)

    def code_point_char(self, n: Expression) -> Expression:
        """The UTF-8 bytes of code point ``n``."""
        def part(shift: int, mask_base: int) -> Expression:
            shifted = n.copy() if shift == 0 else anon("intDiv", n, lit(1 << shift))
            return exp.Add(this=lit(mask_base), expression=anon("modulo", shifted, lit(64)) if mask_base == 128
                           else shifted)
        two = anon("char", part(6, 192), part(0, 128))
        three = anon("char", part(12, 224), part(6, 128), part(0, 128))
        four = anon("char", part(18, 240), part(12, 128), part(6, 128), part(0, 128))
        return case((exp.LT(this=n.copy(), expression=lit(128)), anon("char", n)),
                    (exp.LT(this=n.copy(), expression=lit(2048)), two),
                    (exp.LT(this=n.copy(), expression=lit(65536)), three), default=four)

    def first_code_point(self, s: Expression) -> Expression:
        """Decoded from the first character's UTF-8 bytes; ``''`` is 0."""
        b1 = _byte(s, 1)

        def tail(position: int) -> Expression:
            return exp.Paren(this=exp.Sub(this=_byte(s, position), expression=lit(128)))

        def scaled(value: Expression, factor: int) -> Expression:
            return exp.Mul(this=value, expression=lit(factor))
        two = exp.Add(this=scaled(exp.Paren(this=exp.Sub(this=b1.copy(), expression=lit(192))), 64), expression=tail(2))
        three = exp.Add(this=exp.Add(this=scaled(exp.Paren(this=exp.Sub(this=b1.copy(), expression=lit(224))), 4096),
                                     expression=scaled(tail(2), 64)), expression=tail(3))
        four = exp.Add(this=exp.Add(this=exp.Add(
            this=scaled(exp.Paren(this=exp.Sub(this=b1.copy(), expression=lit(240))), 262144),
            expression=scaled(tail(2), 4096)), expression=scaled(tail(3), 64)), expression=tail(4))
        return case((exp.LT(this=b1.copy(), expression=lit(128)), b1.copy()),
                    (exp.LT(this=b1.copy(), expression=lit(224)), two),
                    (exp.LT(this=b1.copy(), expression=lit(240)), three), default=four)

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """``splitByString`` indexes from either end; past the end is the empty default. An array cannot be
        ``Nullable``, so NULL operands are tested first."""
        fields = anon("splitByString", anon("assumeNotNull", delimiter), anon("assumeNotNull", value))
        return case((exp.Or(this=is_null(value), expression=is_null(delimiter)), exp.Null()),
                    default=anon("arrayElement", fields, lit(index)))

    def cube_root(self, value: Expression) -> Expression:
        return anon("cbrt", value)

    def angle(self, fn: AngleFn, value: Expression) -> Expression:
        return anon(fn, value)

    def natural_log(self, value: Expression) -> Expression:
        """``ln`` is approximate (~1e-9); ``log2`` is exact."""
        return exp.Mul(this=anon("log2", value), expression=exp.Literal.number(repr(math.log(2))))

    def build_is_not_distinct_from(self, left: Expression, right: Expression) -> Expression:
        """``isNotDistinctFrom`` is only allowed in ``JOIN ON``."""
        return self._expanded_null_safe_eq(left, right)

    def number_to_boolean(self, value: Expression) -> Expression:
        """A comparison yields UInt8; its own boolean results (``TRUE``, a predicate) are Bool."""
        return exp.Cast(this=super().number_to_boolean(value), to=exp.DataType(this=exp.DataType.Type.BOOLEAN))

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,
    ) -> Optional[Expression]:
        """``round`` breaks a Float64 tie to even: a DOUBLE takes the exact-tie form; a number literal is exact,
        though ClickHouse reads it as a Float64."""
        known = literal_int(digits)
        text = number_literal_text(value)
        if text is None or known is None or known < 0:
            return self.exact_tie_round(value, digits) if floating else None
        if max(Decimal(text).adjusted() + 1, 0) + known + 1 > _DECIMAL128_DIGITS:  # no room for the guard digit
            return None
        return self.round_half_away(value, known)

    def round_half_away(self, value: Expression, digits: int) -> Expression:
        """``round`` breaks a Float64 tie to even: the value is read as a Decimal truncated one digit past ``digits`` (a
        literal from its exact text: it would read as a Float64), then rounded as one."""
        return self._half_away(value, digits, width=_DECIMAL128_DIGITS)

    def _half_away(self, value: Expression, digits: int, *, width: int) -> Expression:
        text = number_literal_text(value)
        if text is None:
            exact = anon("accurateCastOrNull", value, lit(f"Decimal({width}, {digits + 1})"))
        else:
            exact = anon(_to_decimal(width), lit(text), lit(digits + 1))
        return exp.Round(this=exact, decimals=lit(digits))

    def exact_decimal_literal(self, literal: Expression, value: Decimal) -> Expression:
        """A bare fractional literal is a Float64: the decimal is read from its text."""
        return self.build_cast(lit(format(value, "f")), exp.DataType.build(_decimal_type_text(value)))

    def build_decimal_arithmetic(self, op: DecimalArithmeticOp, operands: Sequence[Expression]) -> Optional[Expression]:
        """A product is widened to Decimal256 (its scale kept), else it wraps silently; a remainder takes operands of
        one scale (``14.34 % 3`` is 0 otherwise)."""
        if op == "*" and len(operands) > 1:
            product: Expression = exp.Cast(this=lit("1"), to=exp.DataType.build(f"Decimal({_DECIMAL256_DIGITS}, 0)"))
            for operand in operands:
                product = exp.Mul(this=product, expression=exp.Paren(this=operand))
            return product
        if op == "%" and len(operands) == 2:
            left, right = (exp.Paren(this=o) for o in operands)
            return exp.Mod(this=_same_scale(left, right), expression=_same_scale(right, left))
        return None

    def quotient_dividend_type(self, scale: int, *, dividend: Expression) -> exp.DataType:  # NOSONAR(S1172) — hook signature
        """The widest decimal: a decimal divisor's scale multiplies the dividend first."""
        return self.decimal_type(_DECIMAL256_DIGITS, scale)

    def cast_type_supported(self, data_type: exp.DataType) -> bool:
        """No zoned time-of-day type; a ``DECIMAL`` rounds through a guard digit past its precision, which
        Decimal256's 76 digits leave no room for at precision 76."""
        if data_type.this is exp.DataType.Type.TIMETZ:
            return False
        parts = decimal_parts(data_type)
        if parts is not None and (parts[0] or 0) >= _DECIMAL256_DIGITS:
            return False
        return super().cast_type_supported(data_type)

    def build_decimal_cast(
        self, value: Expression, to: exp.DataType, *, precision: int, scale: int, source: Optional[DataType],
        try_: bool,
    ) -> Expression:
        """Numeric text too is rounded here (the own cast truncates and refuses spaces); a precision is not
        enforced by the type, so ``TRY_CAST`` checks it. The rounding guard digit needs ``precision + 1`` digits."""
        width = _DECIMAL128_DIGITS if precision < _DECIMAL128_DIGITS else _DECIMAL256_DIGITS
        if source is None:
            exact = anon(_to_decimal(width), anon("trimBoth", value), lit(scale + 1))
            rounded: Expression = exp.Round(this=exact, decimals=lit(scale))
        else:
            rounded = self._half_away(value, scale, width=width)
        if not try_:
            return self.build_cast(rounded, to)
        # The guard sits inside the cast: ``multiIf`` evaluates every branch, so an overflowing cast would raise.
        fits = exp.LT(this=exp.Abs(this=rounded.copy()), expression=lit(10 ** (precision - scale)))
        return self.build_cast(case((fits, rounded)), to)

    def build_integer_try_cast(self, value: Expression, to: exp.DataType, *, source: Optional[DataType]) -> Expression:
        """A number is rounded, then read as integer text: ``accurateCastOrNull`` of a Decimal raises on overflow."""
        if kind_of(source) is not TypeKind.DOUBLE:
            return super().build_integer_try_cast(value, to, source=source)
        return self.build_integer_text_try_cast(as_text(self.round_half_away(value, 0)), to)

    def build_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """A ``Nullable`` target (where ClickHouse allows one), so NULL stays NULL."""
        target = to.copy()
        if not target.is_type(*_NEVER_NULLABLE):
            target.set("nullable", True)
        return _bool_as_int(exp.Cast(this=value, to=target), to)

    def text_repeat(self, value: Expression, count: Expression) -> Expression:
        return anon("repeat", value, count)

    def extremum_call(self, fn: ExtremumFn, args: tuple[Expression, ...]) -> Expression:
        """Lower-case ``greatest`` / ``least``; their NULL handling changed at 24.12, so the CASE guard stays."""
        return anon(fn, *args)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("match", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        """``regexpExtract`` returns ``''`` without a match: a match is tested first."""
        text = self.regex_text(pattern)
        return case((anon("match", value, text), anon("regexpExtract", value, text.copy(), lit(group))))

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("replaceRegexpAll", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                    self.replacement_text(replacement))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("countMatches", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        """A native input is serialised from the cast's operand: a ``CAST(… AS JSON)`` needs an experimental
        setting before 25.3."""
        document, keys = _json_parts(value, path, native=native)
        kind = anon("JSONType", document, *keys)
        return case(
            (exp.EQ(this=kind, expression=lit("String")), anon("JSONExtractString", document, *keys)),
            (exp.In(this=kind.copy(), expressions=[lit(t) for t in _JSON_SCALAR_TYPES]),
             anon("JSONExtractRaw", document, *keys)),
        )

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        document, keys = _json_parts(value, path, native=native)
        fraction = exp.EQ(this=anon("JSONType", document, *keys), expression=lit("Double"))
        return case((fraction, anon("JSONExtractFloat", document, *keys)))

    ds_type_aliases: frozenset[str] = frozenset({"clickhouse"})
    tier1: ClassVar[bool] = True
    sa_backend_names: frozenset[str] = frozenset({"clickhouse"})
    explain_prefix: str | None = "EXPLAIN"
    log10_native: bool = True
    log2_native: bool = True
    max_identifier_bytes: int | None = None  # unbounded
    approx_count_distinct_native: bool = True
    correlated_subqueries_gated: bool = True
    # A correlated subquery cannot read a joined relation's numbered rows here.
    joined_membership: bool = True
    timeout_reads_profile: bool = True
    global_in_subqueries: bool = True
    url_scheme: str | None = "clickhouse+http"
    install_extra: str | None = "clickhouse"
    supported_drivers: ClassVar[frozenset[str] | None] = frozenset({"http"})
    read_only_reads_profile: ClassVar[bool] = True

    def column_comments_query(self, location: TableLocation) -> exp.Select:
        return self._system_columns(location, field=col("comment"))

    def _system_columns(self, location: TableLocation, *, field: exp.Column) -> exp.Select:
        """``(name, field)`` of one table's columns from ``system.columns``."""
        database = exp.Literal.string(location.schema_name) if location.schema_name else call("currentDatabase")
        return (
            exp.select(col("name"), field)
            .from_(relation("columns", db="system"))
            .where(all_of([eq_literal(col("table"), location.name), exp.EQ(this=col("database"), expression=database)]))
        )

    def inspector_nullable(self, reflected: Mapping[str, Any]) -> bool | None:
        """A column is nullable exactly when its type wraps ``Nullable``, under ``LowCardinality`` included."""
        return reflected.get("nullable") is True or clickhouse_wraps_nullable(reflected["type"])

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:
        """``system.columns`` types (the driver cannot type ``JSON``)."""
        return self._system_columns(location, field=col("type"))

    def set_connection_timeout(self, dbapi_connection: Any, timeout_seconds: int) -> object:
        """Per-request HTTP setting: the driver keeps no session, so a ``SET`` never reaches the query."""
        settings = dbapi_connection.transport.ch_settings
        prior = settings.get(_TIMEOUT_SETTING, _ABSENT)
        settings[_TIMEOUT_SETTING] = timeout_seconds
        return prior

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        """A per-request setting for an unrestricted user; a user at 1 or 2 may not change it."""
        if profile.readonly == 0:
            dbapi_connection.transport.ch_settings[_READONLY_SETTING] = _READS_AND_SETTINGS

    def restore_connection_timeout(self, dbapi_connection: Any, prior: object) -> None:
        settings = dbapi_connection.transport.ch_settings
        if prior is _ABSENT:
            settings.pop(_TIMEOUT_SETTING, None)
        else:
            settings[_TIMEOUT_SETTING] = prior

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        cast = exp.Anonymous(this="accurateCastOrNull", expressions=[as_text(value), lit(_spelled_type(to))])
        return _bool_as_int(cast, to)

    time_of_day_parts: ClassVar[bool] = True
    time_of_day_precision: ClassVar[Optional[int]] = 6
    time_of_day_gated: ClassVar[bool] = True

    def _time64(self, value: Expression, to: exp.DataType) -> Expression:
        """``value`` as ``Time64(p)``, NULL kept: the type holds the fraction ``Time`` cannot."""
        digits = time_precision(to)
        return anon("accurateCastOrNull", value, lit(f"Time64({6 if digits is None else digits})"))

    def build_time_literal(self, value: time) -> Expression:
        return self._time64(lit(value.isoformat()), self.time_of_day_type())

    def build_current_time(self) -> Expression:
        return self._time64(self.build_current_timestamp(), self.time_of_day_type())

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """Text is read as a clock time: ``HH:MM`` gains its seconds, and ``TRY_CAST`` refuses a duration."""
        if source is not None:
            return self._time64(value, to)
        text = as_text(value)
        short = anon("match", text, lit(_HOUR_MINUTE_TEXT))
        cast = self._time64(exp.If(this=short, true=anon("concat", text, lit(":00")), false=text.copy()), to)
        if not try_:
            return cast
        return case((self.build_regexp_like(text, parse_regex(TIME_OF_DAY_TEXT), False), cast))

    def build_time_text(self, value: Expression) -> Expression:
        return trimmed_fraction(anon("toString", self._time64(value, self.time_of_day_type())))

    def build_time_part(self, part: DatePart, expr: Expression) -> Expression:
        """The part from the value's whole seconds: the date functions refuse a ``Time``."""
        seconds = anon("toInt64", anon("floor", anon("toFloat64", expr)))
        if part is DatePart.HOUR:
            return anon("intDiv", seconds, lit(3600))
        if part is DatePart.MINUTE:
            return anon("intDiv", anon("modulo", seconds, lit(3600)), lit(60))
        return anon("modulo", seconds, lit(60))

    def time_setting_probe(self, profile: ServerProfile) -> Expression | None:
        """Asked only where the setting exists and is not yet on by default."""
        if not self.time_setting_needed(profile):
            return None
        return exp.select(anon("getSetting", exp.Literal.string(_CH_TIME_SETTING)))

    def time_setting_needed(self, profile: ServerProfile) -> bool:
        version = profile.version
        return version is not None and _TIME_MIN_VERSION <= version < _TIME_DEFAULT_ON_VERSION

    def time_of_day_refusal(self, profile: ServerProfile, *, construct: str) -> Optional[ServerVersionError]:
        version = profile.version
        if version is None or version < _TIME_MIN_VERSION:
            detected = ("the server version could not be determined" if version is None
                        else f"the server reports version {version[0]}.{version[1]}")
            return ServerVersionError(
                summary=f"{construct} is a time of day, which needs ClickHouse 25.6 or later; {detected}.",
                suggestion="Upgrade the server to 25.6 or later.",
            )
        if not self.time_setting_needed(profile) or profile.time_types or profile.readonly not in (None, 1):
            return None
        level = ("the user's read-only level could not be determined" if profile.readonly is None
                 else "the user is readonly = 1, which may not change it")
        return ServerVersionError(
            summary=f"{construct} is a time of day, which ClickHouse {version[0]}.{version[1]} runs only with the "
            f"{_CH_TIME_SETTING} setting; it is off for this user, and {level}.",
            suggestion=f"Enable {_CH_TIME_SETTING} in the user's settings profile, use readonly = 2, or upgrade the "
            "server to 25.12 or later, where it is on by default.",
        )

    def attach_time_setting(self, statement: Expression) -> None:
        if self.sends_time_setting:
            _attach_ch_setting(statement, _CH_TIME_SETTING)

    def server_profile_sql(self) -> str | None:
        return "SELECT version(), getSetting('readonly')"

    def correlated_setting_probe(self, profile: ServerProfile) -> Expression | None:
        """``getSetting`` of a setting the server lacks errors, so ask only where it exists."""
        if profile.version is None or profile.version < _CORRELATED_MIN_VERSION:
            return None
        return exp.select(anon("getSetting", exp.Literal.string(_CH_CORRELATED_SETTING)))

    def parse_server_profile(
        self, *, base_row: Sequence[Any] | None, correlated_row: Sequence[Any] | None = None,
        time_row: Sequence[Any] | None = None,
    ) -> ServerProfile:
        base = tuple(base_row or ())
        return ServerProfile(
            version=_parse_clickhouse_version(base[0]) if len(base) > 0 else None,
            readonly=_parse_readonly(base[1]) if len(base) > 1 else None,
            correlated_subqueries=_parse_bool_setting(correlated_row[0]) if correlated_row else None,
            time_types=bool(_parse_bool_setting(time_row[0])) if time_row else False,
        )

    def timeout_permitted(self, profile: ServerProfile) -> bool:
        """``readonly = 1`` forbids every setting change; ``0`` and ``2`` allow it."""
        return profile.readonly != 1

    def conditioned_join_refusal(
        self, profile: ServerProfile, *, conditioned: Sequence[str], keyless: Sequence[str],
    ) -> str | None:
        if keyless:
            return (f"ClickHouse cannot run a conditioned hop with no key pair ({', '.join(keyless)}): its joins need "
                    f"at least one equality.")
        version = profile.version
        if version is None or version < _CONDITIONED_MIN_VERSION:
            detected = ("the server version could not be determined" if version is None
                        else f"the server reports version {version[0]}.{version[1]}")
            return (f"A conditioned hop ({', '.join(conditioned)}) needs ClickHouse 24.12 or later; {detected}. "
                    f"Upgrade the server.")
        return None

    def correlated_subquery_refusal(self, profile: ServerProfile, *, statement: Expr) -> str | None:
        version = profile.version
        if version is None or version < _CORRELATED_MIN_VERSION:
            detected = (
                "the server version could not be determined." if version is None
                else f"detected {version[0]}.{version[1]}. Upgrade the server."
            )
            return f"ClickHouse supports correlated subqueries only from server 25.4, but {detected}"
        if version < _CORRELATED_DEFAULT_ON_VERSION and _exists_beside_array_join(statement):
            return (
                "ClickHouse runs a correlated subquery beside a list's ARRAY JOIN only from server 25.8, "
                f"but detected {version[0]}.{version[1]}. Upgrade the server."
            )
        if profile.correlated_subqueries or profile.readonly not in (None, 1):
            return None
        setting_state = (
            "could not be read" if profile.correlated_subqueries is None else "is 0"
        )
        level = (
            "the user's read-only level could not be determined" if profile.readonly is None
            else "the user is readonly = 1, which may not change it"
        )
        remedies = [
            f"enable {_CH_CORRELATED_SETTING} in the user's settings profile",
            "use readonly = 2",
        ]
        if version < _CORRELATED_DEFAULT_ON_VERSION:
            remedies.append("upgrade the server to 25.8 or later, where it is on by default")
        return (
            f"The user's {_CH_CORRELATED_SETTING} setting {setting_state}, and {level}. "
            f"Remedies: {'; or '.join(remedies)}."
        )

    def attach_correlated_setting(self, statement: Expression) -> None:
        _attach_ch_correlated_setting(statement)

    def rewrite_statement(self, statement: Expression) -> Expression:
        """ORDER BY a projection's expression, not its alias: a dotted alias such as
        ``orders.created_at`` resolves to the source column of that name.

        A windowed projection keeps its alias. ``PERCENTILE_DISC`` is ranked: no native quantile picks ``⌈p·n⌉``.
        """
        statement = split_percentile_selects(statement.copy(), columns=ranked_percentiles).transform(_nullable_offset)
        for select in statement.find_all(exp.Select):
            order = select.args.get("order")
            if order is None:
                continue
            projections = {p.alias: p.this for p in select.expressions if isinstance(p, exp.Alias)}
            for term in order.expressions:
                ref = term.this
                projected = projections.get(ref.name) if isinstance(ref, exp.Column) and not ref.table else None
                if projected is not None and projected.find(exp.Window) is None:
                    ref.replace(projected.copy())
        return statement

    def in_subquery_key(self, key: Expression) -> Expression:
        """``toNullable(key)``: pre-25 ``nullIn`` errors probing a non-Nullable set with a Nullable key."""
        return exp.Anonymous(this="toNullable", expressions=[key.copy()])

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        return exp.select(exp.column("number").as_("i")).from_(exp.Table(
            this=exp.Anonymous(this="numbers", expressions=[exp.Literal.number(size)]),
        ))

    def promote_to_timestamp(self, expr: Expression) -> Expression:
        """``toDateTime64(x, 6)``; under a zone ``DateTime64(6, zone)``, the type a converted value has."""
        zone = [exp.Literal.string(self.time_zone)] if self.time_zone is not None else []
        return exp.Anonymous(this="toDateTime64", expressions=[expr.copy(), exp.Literal.number(6), *zone])

    def demote_to_date(self, expr: Expression) -> Expression:
        return exp.Anonymous(this="toDate", expressions=[expr])

    def build_bucket(self, *, col_expr: Expression, granularity: Granularity, operand: DataType) -> Expression:
        """The bucket wrapped to its type: ``dateTrunc``'s ``Date`` / ``DateTime`` result varies by unit and version."""
        node = super().build_bucket(col_expr=col_expr, granularity=granularity, operand=operand)
        if bucket_type(operand, granularity) is DataType.DATETIME:
            return self.promote_to_timestamp(node)
        if isinstance(node, exp.Anonymous) and node.name == "toDate":
            return node
        return self.demote_to_date(node)

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        if dt is DataType.DATE:
            return exp.Anonymous(this="toDate", expressions=[exp.Literal.string(value.isoformat())])
        if self.time_zone is not None:
            # A converted value's type: the zone's wall clock.
            zoned = exp.DataType.build(f"DateTime64(6, '{self.time_zone}')", dialect="clickhouse")
            return exp.Cast(this=exp.Literal.string(iso_text(value)), to=zoned)
        return self.promote_to_timestamp(exp.Literal.string(iso_text(value)))

    def build_current_date(self) -> Expression:
        return exp.Anonymous(this="today")

    def build_current_timestamp(self) -> Expression:
        return exp.Anonymous(this="now")

    def epoch_part(self, expr: Expression) -> Expression:
        """``expr``'s wall clock read as UTC, in epoch seconds: an instant difference would shift by DST and zone."""
        wall = anon("toString", anon("toDateTime64", expr, lit(6)))
        micros = anon("toUnixTimestamp64Micro", anon("toDateTime64", wall, lit(6), exp.Literal.string("UTC")))
        return exp.Div(this=micros, expression=exp.Literal.number("1000000.0"))

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``to<Part>`` functions; ``toDayOfWeek`` is ISO (Monday=1) in its default mode."""
        if part is DatePart.MILLISECOND:
            micros = anon("toUnixTimestamp64Micro", anon("toDateTime64", expr, lit(6)))
            return anon("intDiv", anon("positiveModulo", micros, lit(1_000_000)), lit(1000))
        return exp.Anonymous(this=_CH_PART_FUNCTIONS[part], expressions=[expr])

    def build_date_diff(
        self, *, unit: TimeGranularity, start: Expression, end: Expression, operand: DataType,
    ) -> Expression:
        """``dateDiff`` counts unit boundaries crossed; weeks compose from truncation."""
        if unit in (TimeGranularity.WEEK, TimeGranularity.WEEK_SUNDAY):
            return super().build_date_diff(unit=unit, start=start, end=end, operand=operand)
        if unit in SUB_DAY_GRANULARITIES and operand is DataType.DATE:
            start, end = self.promote_to_timestamp(start), self.promote_to_timestamp(end)
        else:
            start, end = start.copy(), end.copy()
        return exp.Anonymous(this="dateDiff", expressions=[exp.Literal.string(unit.value), start, end])

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``add<Unit>s`` (month-based ones clamp at month-end)."""
        base = (
            self.promote_to_timestamp(expr)
            if unit in SUB_DAY_GRANULARITIES and operand is DataType.DATE else expr.copy()
        )
        return exp.Anonymous(this=_CH_ADD_FUNCTIONS[unit], expressions=[base, count.copy()])

    def build_median(self, inner: Expression, *, input_type: Optional[DataType] = None) -> Expression:
        """ClickHouse: ``quantileExactInclusive(0.5)(x)``."""
        return self.build_percentile(p=exp.Literal.number("0.5"), col_expr=inner, input_type=input_type)

    def build_percentile(
        self, p: Expression, col_expr: Expression, *, input_type: Optional[DataType] = None,
    ) -> Expression:
        """ClickHouse: the exact ``quantileExactInclusive(p)(x)`` (R-7, as ``PERCENTILE_CONT``); it refuses a
        ``Decimal`` and a wide integer (``Int128`` …), read as a float (it interpolates in ``Float64`` anyway)."""
        value = col_expr.copy()
        if input_type is DataType.DECIMAL or kind_of(input_type) is TypeKind.INT:
            value = exp.Anonymous(this="toFloat64", expressions=[value])
        return _null_when_empty(
            exp.ParameterizedAgg(this="quantileExactInclusive", expressions=[p.copy()], params=[value]),
            value=col_expr,
        )

    def build_percentile_approx(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType] = None,
    ) -> Expression:
        """ClickHouse: the sampled ``quantile(p)(x)``."""
        return _null_when_empty(exp.Quantile(this=col_expr.copy(), quantile=p.copy()), value=col_expr)
