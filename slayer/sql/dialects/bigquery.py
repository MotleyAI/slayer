"""BigQuery dialect.

BigQuery rejects ``.`` in column names, so dotted aliases are mangled to ``___``
(distinct from the ``__`` cross-dataset flattening) on write and decoded on read.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import threading
from collections.abc import Generator
from contextvars import ContextVar
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Optional

import sqlalchemy as sa
from sqlalchemy.engine.url import URL
from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import DataType, DatePart, SUB_DAY_GRANULARITIES, TimeGranularity, TypeKind, kind_of
from slayer.core.granularity import bucket_type
from slayer.core.errors import WindowFunctionError
from slayer.core.json_path import JsonPath
from slayer.core.keys import WindowFrameSpec, WindowKey
from slayer.core.regex_pattern import RegexPattern, RegexReplacement
from slayer.sql import connection_policy
from slayer.sql.dialects.base import (
    BuilderPin, conditional_aggregates, escaped_identifiers,
    GeneratorPin, escaped_strings, string_escapes, hex_escape,
    AngleFn,
    DEFAULT_DECIMAL_PRECISION,
    NativeFn,
    COMPARISON_NODES,
    fresh_name,
    LIST_POSITION,
    LIST_VALUE,
    ListRelation,
    MeasureRelation,
    MeasureRelationColumn,
    PORTABLE_LIBRARY,
    UnsupportedMeasureRelation,
    DottedAliasManglingMixin,
    MathFn,
    SqlDialect,
    TemporalComparisonOp,
    TextFn,
    ZONED_READ,
    TrimFn,
    _digest,
    anon,
    any_null,
    case,
    decimal_parts,
    is_not_null,
    iso_text,
    lit,
    number_literal_text,
    operand_copy,
    text_try_cast,
    zone_name,
)
from slayer.sql.dialects.patterns import RE2, RegexFlavour
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    TableLocation,
    all_of,
    clean_comment,
    col,
    column_from_type_string,
    eq_literal,
    fetch,
    relation,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig


_WEEK_ANCHORS = {TimeGranularity.WEEK: "MONDAY", TimeGranularity.WEEK_SUNDAY: "SUNDAY"}
_DATETIME = exp.DataType.build("DATETIME")
_NUMERIC_INTEGER_DIGITS, _NUMERIC_SCALE = 29, 9
_BIGNUMERIC = exp.DataType.build("BIGNUMERIC", dialect="bigquery")
_NUMERIC = exp.DataType.build("NUMERIC", dialect="bigquery")
_BIGNUMERIC_DIGITS = 38




def _over_elements(values: Expression, name: str) -> exp.Select:
    """``SELECT name FROM UNNEST(values) AS name``."""
    return exp.select(exp.column(name)).from_(exp.Unnest(
        expressions=[values.copy()], alias=exp.TableAlias(columns=[exp.to_identifier(name)]),
    ))


def _date_part_unit(unit: TimeGranularity) -> Expression:
    """A ``DATE_DIFF`` part; weeks carry their anchor weekday."""
    weekday = _WEEK_ANCHORS.get(unit)
    if weekday is not None:
        return exp.Anonymous(this="WEEK", expressions=[exp.var(weekday)])
    return exp.var(unit.value.upper())


def _json_document(value: Expression, *, native: bool) -> Expression:
    """``json_value``'s input: a native JSON column itself, not its cast to ``JSON``."""
    return value.this.copy() if native and isinstance(value, exp.Cast) else value.copy()


def _interval(count: Expression, unit: TimeGranularity) -> Expression:
    word = "WEEK" if unit in _WEEK_ANCHORS else unit.value.upper()
    return exp.Interval(this=count, unit=exp.var(word))


_AUTHORIZED_USER_TYPE = "authorized_user"

# Rotate on every token refresh without changing whose grant it is.
_ROTATING_OAUTH_FIELDS = frozenset({"token", "access_token", "expiry", "id_token"})


def _parse_credentials_object(
    *,
    raw: str | None,
    field: str,
    datasource_name: str,
) -> dict[str, Any]:
    """Decode a credentials JSON string, or raise naming the offending field."""
    try:
        parsed = json.loads(raw or "")
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Datasource '{datasource_name}': {field} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"Datasource '{datasource_name}': {field} must be a JSON object"
        )
    return parsed


def _durable_oauth_material(raw: str) -> str:
    """Canonical string identifying *whose* OAuth grant ``raw`` is (rotating fields stripped).

    Unparseable input or no refresh token → ``raw`` unchanged.
    """
    try:
        info = json.loads(raw)
    except json.JSONDecodeError:
        return raw
    if not isinstance(info, dict) or not info.get("refresh_token"):
        return raw
    durable = {k: v for k, v in info.items() if k not in _ROTATING_OAUTH_FIELDS}
    return json.dumps(durable, sort_keys=True, default=str)


_ORDERED_SET = (exp.PercentileCont, exp.PercentileDisc)
_INT64 = exp.DataType.build("BIGINT")


def _int64(value: Expression) -> Expression:
    return exp.Cast(this=value, to=_INT64.copy())


def _inline_ordered_set(node: exp.WithinGroup, where: Optional[Expression]) -> Expression:
    """The group's non-NULL values (those matching ``where``) sorted into an array, read at the percentile's
    position(s)."""
    p, ordered = node.this.this, node.expression.expressions[0]
    value, descending = ordered.this, bool(ordered.args.get("desc"))
    if where is not None:
        value = exp.If(this=where.copy(), true=value.copy(), false=exp.Null())
    count = exp.Count(this=value.copy())

    def at(position: Expression) -> Expression:
        values = exp.IgnoreNulls(this=exp.ArrayAgg(this=exp.Order(this=value.copy(), expressions=[
            exp.Ordered(this=value.copy(), desc=descending or None, nulls_first=not descending)])))
        return exp.Bracket(this=values, expressions=[position], offset=0, safe=True)

    if isinstance(node.this, exp.PercentileDisc):
        rank = exp.Greatest(this=_int64(exp.Ceil(this=exp.Mul(this=p.copy(), expression=count))),
                            expressions=[exp.Literal.number(1)])
        return at(exp.Sub(this=rank, expression=exp.Literal.number(1)))
    h = exp.Mul(this=p.copy(), expression=exp.Paren(this=exp.Sub(this=count, expression=exp.Literal.number(1))))
    f = exp.Paren(this=exp.Sub(this=h.copy(), expression=exp.Floor(this=h.copy())))
    lo, hi = at(_int64(exp.Floor(this=h.copy()))), at(_int64(exp.Ceil(this=h.copy())))
    lerp = exp.Add(
        this=exp.Mul(this=lo.copy(), expression=exp.Paren(this=exp.Sub(this=exp.Literal.number(1), expression=f.copy()))),
        expression=exp.Mul(this=hi, expression=f.copy()),
    )
    return exp.If(this=exp.EQ(this=f, expression=exp.Literal.number(0)), true=lo, false=lerp)


def _lowered_ordered_set(node: Expr) -> Expr:
    """An ordered-set node (with its ``FILTER``) as its inline aggregate; one under ``OVER`` is refused."""
    within, where = node, None
    if isinstance(node, exp.Filter) and isinstance(node.this, exp.WithinGroup):
        within, where = node.this, node.expression.this
    if not (isinstance(within, exp.WithinGroup) and isinstance(within.this, _ORDERED_SET)):
        return node
    if isinstance(node.parent, exp.Window) and node.arg_key == "this":
        name = "PERCENTILE_CONT" if isinstance(within.this, exp.PercentileCont) else "PERCENTILE_DISC"
        raise WindowFunctionError(
            summary=f"{name} … WITHIN GROUP cannot run as a window function on BigQuery.",
            suggestion="Use it as an aggregation, without OVER.",
        )
    return _inline_ordered_set(within, where=where)


#: Set while SLayer's client executes and fetches: the library's JSON cells stay the server's text.
_JSON_AS_TEXT: ContextVar[bool] = ContextVar("slayer_bigquery_json_as_text", default=False)
_KEEPS_JSON_TEXT = "_slayer_keeps_json_text"
_PARSER_LOCK = threading.Lock()


def _keep_json_text_in_slayer_reads() -> None:
    """Wrap the library's cell parser, once: a top-level JSON cell is the server's text under ``_JSON_AS_TEXT``; a
    JSON field inside a record stays decoded."""
    parser = importlib.import_module("google.cloud.bigquery._helpers").CellDataParser
    with _PARSER_LOCK:
        parse, parse_record = parser.json_to_py, parser.record_to_py
        if getattr(parse, _KEEPS_JSON_TEXT, False):
            return

        def json_to_py(self: Any, value: Any, field: Any) -> Any:
            return value if _JSON_AS_TEXT.get() else parse(self, value, field)

        def record_to_py(self: Any, value: Any, field: Any) -> Any:
            token = _JSON_AS_TEXT.set(False)
            try:
                return parse_record(self, value, field)
            finally:
                _JSON_AS_TEXT.reset(token)

        setattr(json_to_py, _KEEPS_JSON_TEXT, True)
        parser.json_to_py, parser.record_to_py = json_to_py, record_to_py


@contextlib.contextmanager
def _json_as_text() -> Generator[None, None, None]:
    token = _JSON_AS_TEXT.set(True)
    try:
        yield
    finally:
        _JSON_AS_TEXT.reset(token)


_GRAPH_EXPAND = "GRAPH_EXPAND"
#: The one source form whose measures SLayer evaluates.
_ACCEPTED_SOURCE = "SELECT * FROM GRAPH_EXPAND('<graph>'[, start_node => '<label>'][, flatten_results => TRUE])"
_START_NODE, _FLATTEN = "start_node", "flatten_results"
_SCHEMA_VAR = "slayer_graph_schema"
_FORWARDS_JOB_CONFIG = "_slayer_forwards_job_config"
#: A ``Select``'s parts the accepted form has.
_ACCEPTED_PARTS = frozenset({"expressions", "from_"})
_PART_NAMES = {"with_": "WITH", "joins": "JOIN", "group": "GROUP BY", "order": "ORDER BY", "distinct": "DISTINCT"}


def _is_graph_expand(node: Expression) -> bool:
    return isinstance(node, exp.Anonymous) and node.name.upper() == _GRAPH_EXPAND


def _string(node: Expression) -> str | None:
    return node.this if isinstance(node, exp.Literal) and node.is_string else None


def _named_arguments(args: list[Expression]) -> dict[str, Expression] | str:
    """``GRAPH_EXPAND``'s arguments after the graph by name, else how they deviate from the accepted form."""
    named: dict[str, Expression] = {}
    for arg in args:
        if not isinstance(arg, exp.Kwarg):
            return f"passes {arg.sql(dialect='bigquery')} positionally; {_START_NODE} is passed by name"
        name = arg.this.name.casefold()
        if name not in (_START_NODE, _FLATTEN):
            return f"passes the argument {arg.this.name}"
        if name in named:
            return f"passes {name} twice"
        named[name] = arg.expression
    return named


def _graph_expand_arguments(call: exp.Anonymous) -> MeasureRelation | str:
    """The relation ``call``'s arguments name, else how they deviate from the accepted form."""
    graph, *rest = call.expressions or [exp.Null()]
    if _string(graph) is None:
        return "passes the graph as other than a string literal"
    named = _named_arguments(rest)
    if isinstance(named, str):
        return named
    start = named.get(_START_NODE)
    if start is not None and _string(start) is None:
        return f"passes {_START_NODE} as other than a string literal"
    flatten = named.get(_FLATTEN)
    if flatten is not None and not (isinstance(flatten, exp.Boolean) and flatten.this is True):
        return f"passes {_FLATTEN} => {flatten.sql(dialect='bigquery')}"
    return MeasureRelation(graph=_string(graph) or "", start_node=_string(start) if start is not None else None)


def _graph_expand_source(source: Expr) -> MeasureRelation | str:
    """The relation ``source`` is when it is the accepted form, else how it deviates."""
    if isinstance(source, exp.Table):
        return f"is the table {source.sql(dialect='bigquery')}, not a {_GRAPH_EXPAND} relation"
    if isinstance(source, exp.SetOperation):
        return f"has a {type(source).__name__.upper()}"
    if not isinstance(source, exp.Select):
        return f"is not a query over a {_GRAPH_EXPAND} relation"
    extra = next((k for k, v in source.args.items() if k not in _ACCEPTED_PARTS and v not in (None, [], False)), None)
    if extra is not None:
        return f"has a {_PART_NAMES.get(extra, extra.upper())} clause"
    if len(source.expressions) != 1 or not isinstance(source.expressions[0], exp.Star) or any(
            v not in (None, []) for v in source.expressions[0].args.values()):
        return "has a projection other than *"
    from_ = source.args.get("from_")
    if from_ is None:
        return "has no FROM clause"
    read = from_.this
    if isinstance(read, exp.Subquery):
        return "reads a subquery"
    if not isinstance(read, exp.Table) or not _is_graph_expand(read.this):
        return f"reads {read.sql(dialect='bigquery')}, not a {_GRAPH_EXPAND} relation"
    if read.args.get("alias") is not None:
        return f"gives {_GRAPH_EXPAND} an alias"
    if read.args.get("db") is not None or read.args.get("catalog") is not None:
        return f"qualifies {_GRAPH_EXPAND} with a dataset or project"
    return _graph_expand_arguments(read.this)


def _reads_graph_expand(statement: Expr) -> bool:
    return any(_is_graph_expand(node) for node in statement.find_all(exp.Anonymous))


#: Ranking (but ``ROW_NUMBER``), offset and value functions: BigQuery refuses them with no ``ORDER BY``.
_NEEDS_ORDER = frozenset({
    "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead", "first_value", "last_value", "nth_value",
})


def _boundary_flagged(node: Expr) -> Expr:
    """A ``TIMESTAMP_DIFF`` marked as BigQuery's, which counts unit boundaries between two dates."""
    if isinstance(node, exp.TimestampDiff):
        if "boundary_for_date" in node.arg_types:
            node.set("boundary_for_date", True)
        else:  # a release without the arg validates every builder's node: the mark rides in meta
            node.meta["boundary_for_date"] = True
    return node


class BigqueryDialect(DottedAliasManglingMixin, SqlDialect):
    """BigQuery dialect."""
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.Literal: escaped_strings(string_escapes(letters="abtnvfr", numeric=hex_escape)),
        exp.Identifier: escaped_identifiers(string_escapes(letters="abtnvfr", numeric=hex_escape), end="\\`"),
        exp.Filter: conditional_aggregates()}
    builder_pins: ClassVar[dict[str, BuilderPin]] = {"TIMESTAMP_DIFF": _boundary_flagged}
    identifier_escapes: ClassVar[tuple[str, ...]] = ("\\",)
    greatest_timestamp_sql: ClassVar[str] = "DATETIME '9999-12-31 23:59:59.999999'"
    greatest_timestamp_tz_sql: ClassVar[Optional[str]] = "TIMESTAMP '9999-12-31 23:59:59.999999+00'"
    enforces_unique_keys: ClassVar[bool] = False

    sqlglot_name: str = "bigquery"
    aliased_integer_types: ClassVar[frozenset[DType]] = frozenset({
        exp.DataType.Type.TINYINT, exp.DataType.Type.SMALLINT, exp.DataType.Type.INT,
    })
    array_cast_types: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"bigquery"})
    tier1: ClassVar[bool] = True
    sa_backend_names: frozenset[str] = frozenset({"bigquery"})
    primary_key_inspector_only: bool = True
    # BigQuery has no SQL-level EXPLAIN.
    explain_prefix: str | None = None
    log10_native: bool = True
    log2_native: bool = False
    max_identifier_bytes: int | None = 300  # column-name limit
    approx_count_distinct_native: bool = True
    url_scheme: str | None = "bigquery"
    install_extra: str | None = "bigquery"
    regex_flavour: ClassVar[Optional[RegexFlavour]] = RE2
    like_escape_clause: ClassVar[bool] = False
    zoned_timestamp_db_types: ClassVar[frozenset[str]] = frozenset({"TIMESTAMP"})
    naive_instant_reads: ClassVar[bool] = True
    reflects_struct_subfields: ClassVar[bool] = True

    def emulates_full_join(self, *, equality: bool) -> bool:
        """BigQuery refuses a ``FULL JOIN`` whose condition holds no equality of both sides."""
        return not equality

    def keep_json_text(self, engine: sa.Engine) -> None:
        """The client library parses JSON in one process-wide parser: it keeps the text only in SLayer's reads."""
        _keep_json_text_in_slayer_reads()

    def reading_results(self) -> contextlib.AbstractContextManager[None]:
        return _json_as_text()

    json_db_types: ClassVar[frozenset[str]] = frozenset({"JSON"})
    session_null_order: ClassVar[bool] = False

    database_name: ClassVar[str] = "BigQuery"
    system_schemas_any_case: ClassVar[frozenset[str]] = frozenset({"information_schema"})
    native_lists: ClassVar[bool] = True
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    time_of_day_parts: ClassVar[bool] = True

    def build_time_text(self, value: Expression) -> Expression:
        """``%E*S``: the seconds with only the fraction digits they need."""
        return anon("FORMAT_TIME", lit("%H:%M:%E*S"), value)
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "REPEAT", "LPAD", "RPAD", "REVERSE", "CHR", "CBRT", "GREATEST", "LEAST",
    })
    extremum_propagates_null: ClassVar[bool] = True

    def window_order_item(
        self, value: Expression, *, descending: bool, nulls_first: bool, range_frame: bool, range_offset: bool,
        label: str,
    ) -> list[Expression]:
        """Under a ``RANGE`` frame, which takes no ``NULLS`` clause here, the placement through a sort key."""
        if not range_frame:
            return super().window_order_item(value, descending=descending, nulls_first=nulls_first,
                                             range_frame=range_frame, range_offset=range_offset, label=label)
        return self.null_keyed_order_item(value, descending=descending, nulls_first=nulls_first,
                                          range_offset=range_offset, label=label)

    def finish_window(self, key: WindowKey, window: exp.Window, *, frame: Optional[WindowFrameSpec]) -> Expression:
        """With no ``ORDER BY``, a ``RANGE`` frame (the whole partition) is dropped; a function or ``ROWS`` frame BigQuery
        needs an order for is refused."""
        if key.order:
            return window
        if key.function in _NEEDS_ORDER:
            raise WindowFunctionError(
                summary=f"{key.function.upper()} cannot run on BigQuery without an ORDER BY in its window.",
                suggestion="Add an ORDER BY to the window.",
            )
        if frame is None or frame.unit == "range":
            window.set("spec", None)
            return window
        if (frame.start[0], frame.end[0] if frame.end is not None else None) != (
                "unbounded preceding", "unbounded following"):
            raise WindowFunctionError(
                summary="A ROWS frame other than the whole partition cannot run on BigQuery without an ORDER BY in "
                "its window.",
                suggestion="Add an ORDER BY to the window, or use the whole partition.",
            )
        return window

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``DATETIME(TIMESTAMP(v, S), Q)``; an instant (a ``TIMESTAMP``): ``DATETIME(v, Q)``."""
        instant = value if source is None else exp.Timestamp(this=value, zone=zone_name(source))
        return exp.Datetime(this=instant, expression=zone_name(target))

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Timestamp(this=exp.Literal.string(f"{iso_text(value)}+00"))

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        return text_try_cast(value, to)

    def rewrite_statement(self, statement: Expression) -> Expression:
        """``PERCENTILE_CONT`` / ``PERCENTILE_DISC … WITHIN GROUP`` lowered in place: BigQuery has neither aggregate."""
        lowered = statement.transform(_lowered_ordered_set)
        assert isinstance(lowered, Expression)
        return lowered

    def cast_type_supported(self, data_type: exp.DataType) -> bool:
        """``BIGNUMERIC`` holds 38 integer and 38 fractional digits; a wider ``DECIMAL`` cannot be expressed."""
        parts = decimal_parts(data_type)
        if parts is not None:
            precision, scale = parts[0] or DEFAULT_DECIMAL_PRECISION, parts[1] or 0
            if scale > _BIGNUMERIC_DIGITS or precision - scale > _BIGNUMERIC_DIGITS:
                return False
        return super().cast_type_supported(data_type)

    def build_decimal_cast(
        self, value: Expression, to: exp.DataType, *, precision: int, scale: int, source: Optional[DataType],  # NOSONAR(S1172) — hook signature
        try_: bool,
    ) -> Expression:
        """``CAST`` takes no type parameters: the value is rounded to ``scale`` (``ROUND`` ties away from zero) and
        cast to ``NUMERIC`` / ``BIGNUMERIC``; ``TRY_CAST`` checks ``precision``. A number literal is read from its
        exact text (it would read as a FLOAT64)."""
        convert = self.build_try_cast if try_ else self.build_cast
        text = number_literal_text(value)
        if text is not None:
            exact: Expression = convert(lit(text), _BIGNUMERIC.copy())
        elif source is DataType.FLOAT:
            exact = value.copy()
        else:
            exact = convert(value, _BIGNUMERIC.copy())
        rounded = exp.Round(this=exact, decimals=lit(scale))
        cast = convert(rounded, exp.DataType(this=self.decimal_type(precision, scale).this))
        if not try_:
            return cast
        fits = exp.LT(this=exp.Abs(this=rounded.copy()), expression=self.integer_bound(10 ** (precision - scale)))
        return case((fits, cast))

    def exact_decimal_literal(self, literal: Expression, value: Decimal) -> Expression:
        """A bare fractional literal is a FLOAT64: the decimal is read from its text, ``BIGNUMERIC`` past
        ``NUMERIC``'s digits."""
        _, digits, exponent = value.as_tuple()
        scale = max(-int(exponent), 0)
        wide = scale > _NUMERIC_SCALE or len(digits) - scale > _NUMERIC_INTEGER_DIGITS
        return self.build_cast(lit(format(value, "f")), _BIGNUMERIC.copy() if wide else _NUMERIC.copy())

    def quotient_dividend_type(self, scale: int, *, dividend: Expression) -> exp.DataType:  # NOSONAR(S1172) — hook signature
        """``BIGNUMERIC``: ``CAST`` takes no type parameters, and ``NUMERIC`` has nine fractional digits."""
        return _BIGNUMERIC.copy()

    def decimal_type(self, precision: int, scale: int) -> exp.DataType:
        """``NUMERIC`` holds 29 integer and 9 fractional digits; ``BIGNUMERIC`` the rest."""
        name = "NUMERIC" if precision - scale <= _NUMERIC_INTEGER_DIGITS and scale <= _NUMERIC_SCALE else "BIGNUMERIC"
        return exp.DataType.build(f"{name}({precision}, {scale})", dialect=self.sqlglot_name)

    def list_length(self, values: Expression) -> Expression:
        return anon("ARRAY_LENGTH", values)

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        """A NULL list is stored as ``[]`` and reads as it."""
        name = fresh_name("e", values)
        e = exp.column(name)
        rows = _over_elements(values, name).distinct().where(is_not_null(e)).order_by(e.copy())
        return exp.Array(expressions=[rows])

    def build_list_key(self, values: Expression) -> Expression:
        """Arrays neither group nor compare here: their JSON text does."""
        return anon("TO_JSON_STRING", values)

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        name = fresh_name("e", values, value)
        return exp.Exists(this=_over_elements(values, name).where(
            exp.EQ(this=exp.column(name), expression=operand_copy(value))))

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        name = fresh_name("e", values, other)
        return exp.Exists(this=_over_elements(values, name).where(
            exp.In(this=exp.column(name), unnest=exp.Unnest(expressions=[other.copy()]))))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        wanted = fresh_name("w", values, other)
        missing = _over_elements(other, wanted).where(exp.and_(
            is_not_null(exp.column(wanted)), exp.Not(this=self.list_contains(values, exp.column(wanted)))))
        return exp.Not(this=exp.Exists(this=missing))

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], leading: bool,
        positioned: bool = False,
    ) -> ListRelation:
        """``UNNEST`` of a ``STRUCT<value[, position]>`` array, so the element reads as ``alias.value``."""
        element_name, offset = fresh_name("e", values), fresh_name("o", values)
        element_ref = exp.column(element_name)
        elements = exp.Unnest(
            expressions=[values.copy()], alias=exp.TableAlias(columns=[exp.to_identifier(element_name)]),
            offset=exp.to_identifier(offset) if positioned else None,
        )
        rows = exp.Select(kind="STRUCT").select(exp.alias_(element_ref, LIST_VALUE)).from_(elements).where(
            is_not_null(element_ref))
        if positioned:
            rows = rows.select(exp.alias_(exp.column(offset), LIST_POSITION))
        return ListRelation(relation=exp.Unnest(
            expressions=[exp.Array(expressions=[rows])], alias=exp.TableAlias(columns=[alias.copy()]),
        ))

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        ordered = self.distinct_sorted(value)
        return exp.Coalesce(this=exp.IgnoreNulls(this=exp.ArrayAgg(this=ordered)), expressions=[self.empty_list()])

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        if fn == "concat_ws":
            return anon("ARRAY_TO_STRING", exp.Array(expressions=[a.copy() for a in args[1:]]), args[0])
        if fn == "ascii":
            return anon("UNICODE", args[0])
        return super().build_text_call(fn, args)

    def trim_spaces(self, fn: TrimFn, s: Expression) -> Expression:
        """The bare form strips every whitespace character."""
        return anon(fn.upper(), s, lit(" "))

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """``SPLIT`` indexed by ``SAFE_ORDINAL`` (reversed for a negative index); ``''`` past the end."""
        fields = anon("SPLIT", value, delimiter)
        if index < 0:
            fields = anon("ARRAY_REVERSE", fields)
        picked = exp.Bracket(this=fields, expressions=[lit(abs(index))], safe=True, offset=1)
        return case((any_null(value, delimiter), exp.Null()), default=exp.Coalesce(this=picked, expressions=[lit("")]))

    def build_math_call(self, fn: MathFn, args: tuple[Expression, ...]) -> Expression:
        if fn == "pi":
            return anon("ACOS", lit(-1))
        return super().build_math_call(fn, args)

    def build_modulo(self, left: Expression, right: Expression, integer: bool) -> Expression:
        """``MOD`` takes no FLOAT64: ``a - b * TRUNC(a / b)``."""
        if integer:
            return super().build_modulo(left, right, integer)
        quotient = self.truncate(exp.Div(this=operand_copy(left), expression=exp.Nullif(this=operand_copy(right),
                                                                                    expression=lit(0))))
        return exp.Paren(this=exp.Sub(this=operand_copy(left), expression=exp.Mul(this=operand_copy(right),
                                                                                 expression=quotient)))

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_CONTAINS", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        """``REGEXP_EXTRACT`` takes at most one capturing group: every other one becomes non-capturing."""
        extracted = anon("REGEXP_EXTRACT", value, self.regex_text(pattern, capture=group))
        return self.skipped_group_empty(value, pattern, group, extracted)

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                    self.replacement_text(replacement))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        """``REGEXP_EXTRACT_ALL`` takes at most one capturing group: every group becomes non-capturing."""
        matches = anon("REGEXP_EXTRACT_ALL", value, self.regex_text(pattern, case_insensitive=case_insensitive,
                                                                     capture=0))
        return case((exp.Not(this=any_null(value)), anon("ARRAY_LENGTH", matches)))

    def angle(self, fn: AngleFn, value: Expression) -> Expression:
        """No ``RADIANS`` / ``DEGREES``: scaled by π (``ACOS(-1)``)."""
        pi = anon("ACOS", lit(-1))
        if fn == "radians":
            return exp.Div(this=exp.Paren(this=exp.Mul(this=operand_copy(value), expression=pi)), expression=lit(180))
        # A FLOAT64 factor: INT64 * 180 can overflow.
        factor = exp.Literal.number("180.0")
        return exp.Div(this=exp.Paren(this=exp.Mul(this=operand_copy(value), expression=factor)), expression=pi)

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        return anon("JSON_VALUE", _json_document(value, native=native), lit(path.text))

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        """``JSON_QUERY`` keeps a string's quotes, so only a number reads as one."""
        found = anon("JSON_QUERY", _json_document(value, native=native), lit(path.text))
        return exp.TryCast(this=anon("TO_JSON_STRING", found) if native else found,
                           to=exp.DataType.build("DOUBLE"), safe=True)

    def measure_relation(self, source: Expr) -> MeasureRelation | UnsupportedMeasureRelation:
        """Only ``SELECT * FROM GRAPH_EXPAND(...)`` exactly: graph measures stay exact under any join."""
        found = _graph_expand_source(source)
        if isinstance(found, MeasureRelation):
            return found
        return UnsupportedMeasureRelation(reason=(
            f"its source {found}; BigQuery measures are evaluated only from a source written exactly as "
            f"{_ACCEPTED_SOURCE}"))

    def build_source_measure(self, value: Expression) -> Expression:
        return anon("AGG", value)

    def measure_catalog_statement(self, relation: MeasureRelation) -> exp.Command:
        """``BQ.SHOW_GRAPH_EXPAND_SCHEMA`` into a variable, then that variable."""
        args: list[Expression] = [exp.Literal.string(relation.graph)]
        if relation.start_node is not None:
            args.append(exp.Literal.string(relation.start_node))
            args.append(exp.true() if relation.flatten else exp.false())
        call = ", ".join(a.sql(dialect=self.sqlglot_name) for a in args)
        return exp.Command(this="DECLARE", expression=(
            f"{_SCHEMA_VAR} STRING; CALL BQ.SHOW_GRAPH_EXPAND_SCHEMA({call}, {_SCHEMA_VAR}); SELECT {_SCHEMA_VAR}"))

    def measure_catalog_columns(self, description: str) -> list[MeasureRelationColumn]:
        """The schema JSON's top-level fields; a measure carries ``is_measure``."""
        fields = json.loads(description).get("fields", [])
        return [MeasureRelationColumn(
            name=f["name"], is_measure=bool(f.get("is_measure")),
            datatype=column_from_type_string(
                name=f["name"], data_type=f.get("type"), zoned_types=self.zoned_timestamp_db_types,
                json_types=self.json_db_types, instant=self.is_instant_db_type).narrowed_type,
        ) for f in fields]

    def statement_execution_options(self, statement: Expr) -> dict[str, Any]:
        """A statement reading ``GRAPH_EXPAND`` bypasses the query cache: graph changes do not invalidate it."""
        if not _reads_graph_expand(statement):
            return {}
        job_config = importlib.import_module("google.cloud.bigquery").QueryJobConfig(use_query_cache=False)
        return {"job_config": job_config}

    def forward_execution_options(self, sa_dialect: Any) -> None:
        """sqlalchemy-bigquery passes ``job_config`` only to a statement with parameters; SLayer's verbatim statements
        get it too."""
        if getattr(sa_dialect, _FORWARDS_JOB_CONFIG, False) is True:
            return
        original = sa_dialect.do_execute_no_params

        def do_execute_no_params(cursor: Any, statement: str, context: Any = None) -> None:
            job_config = context.execution_options.get("job_config") if context is not None else None
            if job_config is None:
                original(cursor, statement, context)
            else:
                cursor.execute(statement, job_config=job_config)

        sa_dialect.do_execute_no_params = do_execute_no_params
        setattr(sa_dialect, _FORWARDS_JOB_CONFIG, True)

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:
        """INFORMATION_SCHEMA types (sqlalchemy-bigquery cannot type ``JSON``)."""
        return self.columns_query(location)

    def columns_query(self, location: TableLocation) -> exp.Select:
        """Dataset-scoped INFORMATION_SCHEMA (a dataset-scoped account cannot read the project-level view), in the
        table's own project."""
        dataset, table = location.schema_name, location.name
        if "." in table:
            dataset, table = table.rsplit(".", 1)
        if not dataset:
            return super().columns_query(location)
        if location.catalog and "." not in dataset:
            dataset = f"{location.catalog}.{dataset}"
        return (
            exp.select(col("column_name"), col("data_type"), col("is_nullable"))
            .from_(relation("COLUMNS", db="INFORMATION_SCHEMA", catalog=exp.to_identifier(dataset, quoted=True)))
            .where(eq_literal(col("table_name"), table))
            .order_by(col("ordinal_position"))
        )

    def url_default_schema(self, *, url: URL) -> str | None:
        """The URL's dataset (``bigquery://project/dataset``), read as ``sqlalchemy-bigquery`` reads it."""
        return url.database or None

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:  # NOSONAR(S1172) — hook signature
        """The connection URL's dataset (the driver reports no ``default_schema_name``); no SQL runs."""
        dataset = getattr(getattr(connection, "dialect", None), "dataset_id", None)
        return dataset if isinstance(dataset, str) and dataset else None

    def reflect_name_equality(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> NameEquality:
        """Exact, except datasets created ``is_case_insensitive``, read in one statement from the default
        dataset's region (unknown: BigQuery's default region)."""
        region = self._default_region(connection)
        options = exp.Table(
            this=exp.to_identifier("INFORMATION_SCHEMA.SCHEMATA_OPTIONS", quoted=True),
            db=exp.to_identifier(f"region-{region}", quoted=True) if region else None,
            alias=exp.TableAlias(this=exp.to_identifier("SCHEMATA_OPTIONS")),
        )
        flagged = exp.select(col("schema_name")).from_(options).where(all_of([
            eq_literal(col("option_name"), "is_case_insensitive"), eq_literal(col("option_value"), "true"),
        ]))
        rows = fetch(connection, flagged, dialect=self.sqlglot_name)
        return NameEquality(case_insensitive_schemas=frozenset(str(name) for (name,) in rows if name))

    def _default_region(self, connection: Any) -> str | None:
        """The driver client's location, else the default dataset's; ``None`` when unknown."""
        try:
            # Private handle sqlalchemy-bigquery itself uses; no public accessor.
            client = connection.connection._client
            dataset = self.reflect_default_schema(connection=connection, inspector=None)
            location = client.location or (client.get_dataset(dataset).location if dataset else None)
        except Exception:  # noqa: BLE001 — unknown region: BigQuery's default
            return None
        return str(location).lower() if location else None

    def reflect_schema_description(
        self, *, connection: sa.Connection, schema: str | None, configured_schema: str | None,
    ) -> str | None:
        """The dataset's description via the driver's client; ``None`` when unresolvable or failing."""
        dataset = schema or self.reflect_default_schema(connection=connection, inspector=None) or configured_schema
        if not dataset:
            return None
        try:
            # Private handle sqlalchemy-bigquery itself uses; no public accessor.
            client = connection.connection._client
            return clean_comment(client.get_dataset(dataset).description)
        except Exception:  # noqa: BLE001 — a description is optional
            return None

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``DATE_TRUNC`` keeps its input's type: a DATE is promoted to DATETIME for a sub-day bucket. Both weeks
        anchor explicitly (bare ``WEEK`` is Sunday-based); ``exp.Anonymous`` because sqlglot drops the weekday
        modifier from ``exp.DateTrunc``."""
        if bucket_type(operand, granularity) is not operand or (
                operand is DataType.DATETIME and not isinstance(col_expr, (exp.Column, exp.Cast))):
            source = self.promote_to_timestamp(col_expr)
        elif not isinstance(col_expr, (exp.Column, exp.Cast)):
            source = exp.Cast(this=col_expr, to=exp.DataType.build("DATE"))
        else:
            source = col_expr
        weekday = _WEEK_ANCHORS.get(granularity)
        if weekday is None:
            return exp.DateTrunc(this=source, unit=exp.Literal.string(granularity.value))
        week = exp.Anonymous(this="WEEK", expressions=[exp.var(weekday)])
        return exp.Anonymous(this="DATE_TRUNC", expressions=[source, week])

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        return exp.select(exp.column("i")).from_(exp.Unnest(
            expressions=[exp.Anonymous(this="GENERATE_ARRAY", expressions=[
                exp.Literal.number(0), exp.Literal.number(size - 1),
            ])],
            alias=exp.TableAlias(columns=[exp.to_identifier("i")]),
        ))

    def promote_to_timestamp(self, expr: Expression) -> Expression:
        """SLayer's TIMESTAMP is naive: ``DATETIME`` (a zoned ``TIMESTAMP`` reads as its UTC wall clock)."""
        already = (isinstance(expr, exp.Cast) and expr.to.this is exp.DataType.Type.DATETIME) or (
            isinstance(expr, exp.Anonymous) and expr.name.upper() == "CURRENT_DATETIME")
        return expr.copy() if already else exp.Cast(this=expr.copy(), to=_DATETIME.copy())

    def read_column(self, column: Expression, *, zoned: bool) -> Expression:
        """A zoned ``TIMESTAMP`` reads as its UTC wall clock; a comparison unwraps it (``bare_comparands``)."""
        if not zoned:
            return column
        read = exp.Cast(this=column, to=_DATETIME.copy())
        read.meta[ZONED_READ] = True
        return read

    def try_cast_type(self, to: exp.DataType, *, data_type: DataType) -> exp.DataType:
        zoned = to.this is exp.DataType.Type.TIMESTAMPTZ
        return _DATETIME.copy() if data_type.kind is TypeKind.TIMESTAMP and zoned else to

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        if dt is DataType.DATE:
            return super().build_temporal_literal(value=value, dt=dt)
        return self.promote_to_timestamp(exp.Literal.string(iso_text(value)))

    def build_current_timestamp(self) -> Expression:
        return anon("CURRENT_DATETIME")

    def build_temporal_comparison(
        self, *, op: TemporalComparisonOp, operand: Expression, value: date,
    ) -> Expression:
        """ISO text coerces to the operand's own type (DATE, DATETIME or TIMESTAMP)."""
        return COMPARISON_NODES[op](this=operand, expression=exp.Literal.string(iso_text(value)))

    _EXTRACT_FIELDS: ClassVar[dict[DatePart, str]] = {
        **SqlDialect._EXTRACT_FIELDS,
        DatePart.WEEK: "ISOWEEK", DatePart.DAY_OF_YEAR: "DAYOFYEAR",
    }

    def epoch_part(self, expr: Expression) -> Expression:
        """``UNIX_MICROS`` of the wall clock read as UTC, in seconds."""
        micro = exp.Anonymous(this="UNIX_MICROS", expressions=[exp.Anonymous(this="TIMESTAMP", expressions=[expr])])
        return exp.Div(this=micro, expression=exp.Literal.number("1000000.0"))

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``EXTRACT``; BigQuery's ``DAYOFWEEK`` is Sunday=1, shifted to ISO Monday=1."""
        if part is not DatePart.DAY_OF_WEEK:
            return super()._date_part(part, expr)
        sunday_based = exp.Extract(this=exp.var("DAYOFWEEK"), expression=expr)
        return exp.Add(
            this=exp.Mod(
                this=exp.Paren(this=exp.Add(this=sunday_based, expression=exp.Literal.number(5))),
                expression=exp.Literal.number(7),
            ),
            expression=exp.Literal.number(1),
        )

    def build_date_diff(
        self, *, unit: TimeGranularity, start: Expression, end: Expression, operand: DataType,
    ) -> Expression:
        """``DATE_DIFF`` counts date-part boundaries; ``DATETIME_DIFF`` counts elapsed units, so its
        operands are truncated first (and it has no week/month/quarter/year)."""
        if unit in SUB_DAY_GRANULARITIES:
            start, end = self.promote_to_timestamp(start), self.promote_to_timestamp(end)

            def trunc(e: Expression) -> Expression:
                return exp.Anonymous(this="DATETIME_TRUNC", expressions=[e.copy(), exp.var(unit.value.upper())])
            return exp.Anonymous(this="DATETIME_DIFF", expressions=[
                trunc(end), trunc(start), exp.var(unit.value.upper()),
            ])
        if kind_of(operand) is TypeKind.TIMESTAMP:
            start = exp.Cast(this=start.copy(), to=exp.DataType.build("DATE"))
            end = exp.Cast(this=end.copy(), to=exp.DataType.build("DATE"))
        return exp.Anonymous(this="DATE_DIFF", expressions=[end.copy(), start.copy(), _date_part_unit(unit)])

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``DATE_ADD`` keeps a DATE a DATE; timestamps use ``DATETIME_ADD`` (which clamps at month-end)."""
        if operand is DataType.DATE and unit not in SUB_DAY_GRANULARITIES:
            return exp.Anonymous(this="DATE_ADD", expressions=[expr.copy(), _interval(count.copy(), unit)])
        base = self.promote_to_timestamp(expr)
        if unit in (TimeGranularity.WEEK, TimeGranularity.WEEK_SUNDAY):
            count = exp.Mul(this=exp.Paren(this=count.copy()), expression=exp.Literal.number(7))
            unit = TimeGranularity.DAY
        return exp.Anonymous(this="DATETIME_ADD", expressions=[base, _interval(count.copy(), unit)])

    def build_engine(
        self,
        datasource: "DatasourceConfig",
        *,
        connection_string: str,
    ) -> "sa.Engine | None":
        """Engine for the OAuth grant, else the service-account key, else None (ADC).

        Both set is an error: they are different identities.
        """
        if datasource.oauth_credentials_json and datasource.credentials_json:
            raise ValueError(
                f"Datasource '{datasource.name}': credentials_json and "
                f"oauth_credentials_json are mutually exclusive — they select "
                f"different identities (shared service account vs. end user). "
                f"Set exactly one."
            )
        if datasource.oauth_credentials_json:
            return self._build_oauth_engine(
                datasource=datasource, connection_string=connection_string,
            )
        if not datasource.credentials_json:
            return None
        credentials_info = _parse_credentials_object(
            raw=datasource.credentials_json,
            field="credentials_json",
            datasource_name=datasource.name,
        )
        if credentials_info.get("type") == _AUTHORIZED_USER_TYPE:
            raise ValueError(
                f"Datasource '{datasource.name}': credentials_json holds an "
                f"'{_AUTHORIZED_USER_TYPE}' OAuth grant, but it only accepts a "
                f"service-account key. Put OAuth grants in "
                f"oauth_credentials_json instead."
            )
        return sa.create_engine(url=connection_string, **connection_policy.engine_kwargs(
            url=connection_string, dialect=self, datasource=datasource, credentials_info=credentials_info,
        ))

    def _build_oauth_engine(
        self,
        *,
        datasource: "DatasourceConfig",
        connection_string: str,
    ) -> "sa.Engine":
        """Engine bound to a caller-supplied OAuth user grant.

        ``user_supplied_client`` is load-bearing: without it the driver builds an ADC client first.
        """
        info = _parse_credentials_object(
            raw=datasource.oauth_credentials_json,
            field="oauth_credentials_json",
            datasource_name=datasource.name,
        )
        url = sa.engine.make_url(connection_string)
        project = url.host or info.get("quota_project_id")
        if not project:
            raise ValueError(
                f"Datasource '{datasource.name}': no BigQuery project resolved. "
                f"An OAuth grant carries none of its own, so it must be given in "
                f"the connection string as 'bigquery://<project>/<dataset>', or "
                f"as 'quota_project_id' inside oauth_credentials_json."
            )
        bigquery = import_driver("google.cloud.bigquery", datasource=datasource, dialect=self)
        oauth2 = import_driver("google.oauth2.credentials", datasource=datasource, dialect=self)

        try:
            credentials = oauth2.Credentials.from_authorized_user_info(info)
        except ValueError as exc:
            raise ValueError(
                f"Datasource '{datasource.name}': oauth_credentials_json is not "
                f"a usable authorized-user grant: {exc}"
            ) from exc
        url = url.update_query_dict({"user_supplied_client": "true"})
        return sa.create_engine(url=url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource,
            connect_args={"client": bigquery.Client(project=project, credentials=credentials)},
        ))

    def credential_fingerprint(self, datasource: "DatasourceConfig") -> str:
        """Identity across both auth paths; the OAuth half digests the durable grant."""
        material = [datasource.credentials_json or ""]
        raw_oauth = datasource.oauth_credentials_json
        if raw_oauth:
            material.append(_durable_oauth_material(raw_oauth))
        if not any(material):
            return ""
        return _digest("\x00".join(material))
