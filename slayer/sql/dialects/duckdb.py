"""DuckdbDialect.

DuckDB shape matches Postgres: native DATE_TRUNC, native PERCENTILE_CONT
(emitted via sqlglot's QUANTILE_CONT translation), native CORR / COVAR /
log10 / log2. Structure is read from DuckDB's own catalog functions, never
the Postgres catalog queries duckdb-engine inherits.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, time
from decimal import Decimal
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Optional

import sqlglot
from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.errors import SqlglotError
from sqlglot.expressions.core import Expr, Expression
from sqlglot.dialects.dialect import unit_to_var
from sqlglot.generator import Generator
from sqlglot.tokenizer_core import TokenType
from sqlalchemy.engine.url import URL

from slayer.core.keys import WindowKey
from slayer.core.json_path import JsonPath
from slayer.core.regex_pattern import RegexPattern, RegexReplacement
from slayer.core.enums import DataType
from slayer.sql.dialects.base import (
    GeneratorPin, ParsePin, binary_date_delta, binop,
    CorrelatedReads,
    QUOTIENT_GUARD_DIGITS,
    ArrayAggOrder,
    fresh_name,
    PORTABLE_LIBRARY,
    LocalDatabase,
    NativeFn,
    ReadOnlyEngineArgs,
    SqlDialect,
    TextFn,
    anon,
    case,
    describe_type_name_code,
    is_not_null,
    lit,
    pad_fill,
    text_try_cast,
    at_time_zone,
    iso_text,
    time_precision,
)
from slayer.sql.dialects.connection import file_database_url
from slayer.sql.dialects.patterns import RE2, RegexFlavour
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    ObjectListing,
    ReflectedColumn,
    ReflectedForeignKey,
    ResultColumnType,
    SchemaLocation,
    TableKeys,
    TableLocation,
    all_of,
    best_effort,
    call,
    clean_comment,
    catalog_nullable,
    col,
    column_from_type_string,
    eq_literal,
    fetch,
    keys_of_reads,
    table_function,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_MEMORY = ":memory:"

# Database names served by MotherDuck, not a local file.
_REMOTE_PREFIXES = ("md:", "motherduck:")

#: ``json_type`` values that are not a scalar.
_NON_SCALAR_JSON = ("OBJECT", "ARRAY", "NULL")


def _compact(values: Expression) -> Expression:
    """``[e FOR e IN values IF e IS NOT NULL]``: DuckDB 2 rejects the ``->`` lambda, 1.1–1.2 lack ``lambda e:``."""
    element = exp.column(fresh_name("e", values))
    return exp.Array(expressions=[exp.Comprehension(
        this=element, expression=element.copy(), iterator=values.copy(), condition=is_not_null(element.copy()),
    )])


def _exact_operand(value: Expression) -> Expression:
    """``value`` as DOUBLE: DuckDB interpolates a DECIMAL percentile in floating point, then truncates to its scale."""
    return exp.Cast(this=value.copy(), to=exp.DataType.build("DOUBLE"))


# DuckDB's JSON is VARCHAR-backed and comparable, unlike Postgres ``json``.
_TYPE_NAME_OVERRIDES = {"JSON": DataType.STRING}


def _schema_scope(*, schema: str | None, catalog: str | None) -> list[Expression]:
    """One schema of one catalog; unset parts are the connection's current ones."""
    return [
        eq_literal(col("schema_name"), schema) if schema
        else exp.EQ(this=col("schema_name"), expression=call("current_schema")),
        eq_literal(col("database_name"), catalog) if catalog
        else exp.EQ(this=col("database_name"), expression=call("current_database")),
    ]


def _scope(*, table: str, schema: str | None, catalog: str | None) -> list[Expression]:
    """One table of one schema of one catalog; unset parts are the connection's current ones."""
    return [eq_literal(col("table_name"), table), *_schema_scope(schema=schema, catalog=catalog)]


def _relation_names(
    connection: CatalogConnection | None, *, function: str, name_field: str, scope: list[Expression],
) -> list[str]:
    """The non-internal relation names ``function()`` lists in ``scope``, ordered."""
    query = (
        exp.select(col(name_field)).from_(table_function(function))
        .where(all_of([*scope, exp.Not(this=col("internal"))])).order_by(col(name_field))
    )
    return [name for (name,) in fetch(connection, query, dialect="duckdb")]


def _relation_comments(connection: CatalogConnection | None, *, location: TableLocation) -> list[tuple[Any, ...]]:
    """The comment of each table or view at ``location``."""
    rows: list[tuple[Any, ...]] = []
    for function, name_field in (("duckdb_tables", "table_name"), ("duckdb_views", "view_name")):
        scope = [eq_literal(col(name_field), location.name),
                 *_schema_scope(schema=location.schema_name, catalog=location.catalog)]
        query = exp.select(col("comment")).from_(table_function(function)).where(all_of(scope))
        rows.extend(fetch(connection, query, dialect="duckdb"))
    return rows


def _plain_index_columns(sql: str | None) -> list[str] | None:
    """The columns of a ``CREATE UNIQUE INDEX`` over plain column references, else ``None``."""
    if not sql:
        return None
    try:
        statement = sqlglot.parse_one(sql, read="duckdb")
    except SqlglotError:
        return None
    index = statement.this if isinstance(statement, exp.Create) else None
    params = index.args.get("params") if isinstance(index, exp.Index) else None
    if params is None or params.args.get("where") is not None:
        return None
    members = [m.this if isinstance(m, exp.Ordered) else m for m in params.args.get("columns") or []]
    if not members or not all(isinstance(m, exp.Column) and not m.table for m in members):
        return None
    return [m.name for m in members]


_Render = Callable[[Generator, Expr], str]
_QUOTED_TOKENS = frozenset({TokenType.STRING, TokenType.IDENTIFIER})


def _mark_keyword_lambdas(sql: str, parse: Callable[[str], list[Expr | None]]) -> list[Expr | None]:
    """``sql`` parsed, each lambda it writes ``LAMBDA x : …`` marked: the keyword is the token before its first
    parameter (comments are no tokens)."""
    statements = parse(sql)
    lambdas = [node for statement in statements if statement is not None for node in statement.find_all(exp.Lambda)]
    if lambdas:
        _mark_written_keywords(sql, lambdas=lambdas)
    return statements


def _mark_written_keywords(sql: str, *, lambdas: list[exp.Lambda]) -> None:
    tokens = sqlglot.tokenize(sql, read="duckdb")
    after_keyword = {token.start for keyword, token in zip(tokens, tokens[1:])
                     if keyword.text.upper() == "LAMBDA" and keyword.token_type not in _QUOTED_TOKENS}
    for node in lambdas:
        first = node.expressions[0] if node.expressions else None
        if first is not None and first.meta.get("start") in after_keyword:
            node.args["colon"] = True  # an arg releases from 30.22 do not declare



def _written_lambda(gen: Generator, expression: Expr, _original: _Render) -> str:
    """``LAMBDA x : …`` where so written (DuckDB 1.3 on), else ``x -> …`` (DuckDB before 2)."""
    assert isinstance(expression, exp.Lambda)
    params = ", ".join(gen.sql(e) for e in expression.expressions)
    if expression.args.get("colon"):
        return f"LAMBDA {params} : {gen.sql(expression, 'this')}"
    params = params if len(expression.expressions) == 1 else f"({params})"
    return f"{params} -> {gen.sql(expression, 'this')}"


def _kept_type_trunc(gen: Generator, expression: Expr, original: _Render) -> str:
    """A truncation its reader keeps the input's type of (Snowflake, Presto), cast back to that type."""
    operand = expression.this
    zoned = isinstance(expression, exp.TimestampTrunc) and expression.args.get("zone") is not None
    if not expression.args.get("input_type_preserved") or zoned or operand.is_type(DType.TIME, DType.TIMETZ):
        return original(gen, expression)
    bare = expression.copy()
    bare.set("input_type_preserved", None)
    if not operand.is_type(*exp.DataType.TEMPORAL_TYPES):
        return original(gen, bare)
    return gen.sql(exp.Cast(this=bare, to=operand.type.copy()))


def _interval_added(gen: Generator, expression: Expr, original: _Render) -> str:
    """``x + INTERVAL (n) <unit>``, a fractional ``n`` rounded, parenthesised as an operand."""
    unit = expression.args.get("unit")
    if unit is not None and unit.name.upper().startswith("NANO"):
        return original(gen, expression)
    this = exp.cast(expression.this, DType.DATE) if expression.this.is_string else expression.this.copy()
    amount = expression.expression.copy()
    if not isinstance(amount, exp.Interval) and amount.is_type(*exp.DataType.REAL_TYPES):
        amount = exp.cast(exp.func("ROUND", amount), "INT")
    interval = amount if isinstance(amount, exp.Interval) else exp.Interval(this=amount, unit=unit_to_var(expression))
    return binary_date_delta(gen, expression=expression, binary=binop(exp.Add, left=this, right=interval))


_BOUNDED_TYPES = (DType.DATE, DType.DATETIME, DType.TIMESTAMP)


def _whole_intervals(gen: Generator, expression: Expr, original: _Render) -> str:
    """``DATE_SUB``, which counts whole intervals (a day as 24 hours); BigQuery's diff of dates counts boundaries."""
    unit = expression.args.get("unit")
    unit_name = unit.name.upper() if isinstance(unit, (exp.Var, exp.Literal)) else ""
    if unit_name.startswith("NANO"):
        return original(gen, expression)
    this, other = expression.this, expression.expression
    boundary = expression.args.get("boundary_for_date") or expression.meta.get("boundary_for_date")
    if boundary and this.is_type(*_BOUNDED_TYPES) and other.is_type(*_BOUNDED_TYPES):
        return gen.sql(exp.DateDiff(this=this, expression=other, unit=unit, date_part_boundary=True))
    # Untyped operands (a NULL, a string) as TIMESTAMPTZ, so DuckDB resolves the overload.
    this, other = (exp.cast(e, DType.TIMESTAMPTZ) if isinstance(e, (exp.Null, exp.Literal)) else e for e in (this, other))
    if unit_name == "DAY":
        hours = exp.Anonymous(this="DATE_SUB", expressions=[exp.Literal.string("HOUR"), other, this])
        return binary_date_delta(gen, expression=expression, binary=exp.IntDiv(this=hours, expression=exp.Literal.number(24)))
    return gen.func("DATE_SUB", exp.Literal.string(unit_name), other, this)


class DuckdbDialect(SqlDialect):
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.Lambda: _written_lambda, exp.TimestampTrunc: _kept_type_trunc, exp.DateTrunc: _kept_type_trunc,
        exp.TimestampDiff: _whole_intervals, exp.DateAdd: _interval_added}
    parse_pin: ClassVar[ParsePin | None] = _mark_keyword_lambdas
    correlated_reads: CorrelatedReads = CorrelatedReads.DERIVED_TABLE
    greatest_date_sql: ClassVar[str] = "DATE 'infinity'"
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP 'infinity'"
    greatest_timestamp_tz_sql: ClassVar[Optional[str]] = "TIMESTAMPTZ 'infinity'"
    native_asof: ClassVar[Optional[Literal["join_type", "match_condition"]]] = "join_type"

    def asof_point_on(self, *, pairs: Sequence[Expr], instant: Sequence[Expr],
                      start: Sequence[Expr]) -> Optional[Expr]:
        """A row-value inequality; DuckDB orders a NULL as the greatest value, so an instant holding one has its
        first equality read NULL, which matches no row."""
        if not pairs:
            return None
        missing = exp.or_(*(exp.Is(this=value.copy(), expression=exp.Null()) for value in instant))
        first = pairs[0].copy()
        first.set("this", exp.Case(ifs=[exp.If(this=missing, true=exp.Null())], default=first.this.copy()))
        match = exp.GTE(this=exp.Tuple(expressions=[v.copy() for v in instant]),
                        expression=exp.Tuple(expressions=[s.copy() for s in start]))
        return exp.and_(first, *(p.copy() for p in pairs[1:]), match)
    enforces_unique_keys: ClassVar[bool] = True
    windowed_holistic: ClassVar[frozenset[str]] = frozenset({"count_distinct", "median", "percentile_cont"})
    sqlglot_name: str = "duckdb"
    number_cast_rounds: ClassVar[bool] = True
    #: An unsigned HUGEINT stays below 10^39.
    _WIDEST_INTEGER: ClassVar[tuple[str, int]] = ("HUGEINT", 38)
    array_cast_types: ClassVar[bool] = True
    unsigned_cast_types: ClassVar[frozenset[DType]] = frozenset({
        exp.DataType.Type.UTINYINT, exp.DataType.Type.USMALLINT, exp.DataType.Type.UINT, exp.DataType.Type.UBIGINT,
    })
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({exp.DataType.Type.INT128})
    ilike_native: ClassVar[bool] = True
    set_all_native: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"duckdb"})
    tier1: ClassVar[bool] = True
    sa_backend_names: frozenset[str] = frozenset({"duckdb"})
    explain_prefix: str | None = "EXPLAIN ANALYZE"
    log10_native: bool = True
    log2_native: bool = True
    max_identifier_bytes: int | None = 256  # safe documented ceiling
    approx_count_distinct_native: bool = True
    approx_percentile_native: bool = True
    url_scheme: str | None = "duckdb"
    catalog_qualified_schema_tokens: bool = True
    system_catalogs: ClassVar[frozenset[str]] = frozenset({"system", "temp"})
    system_schemas_any_case: ClassVar[frozenset[str]] = frozenset({"information_schema", "pg_catalog"})
    name_equality: ClassVar[NameEquality] = NameEquality.uniform("ascii")
    regex_flavour: ClassVar[Optional[RegexFlavour]] = RE2
    database_name: ClassVar[str] = "DuckDB"
    native_lists: ClassVar[bool] = True
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "REVERSE", "CONCAT_WS", "CHR", "ASCII", "SPLIT_PART", "PI", "CBRT", "GREATEST", "LEAST",
    })

    def window_call(self, key: WindowKey, args: list[Expression], *, input_type: Optional[DataType] = None) -> Expression:
        """``PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)`` windows only as ``quantile_cont(x, p)``; continuous
        percentiles read a DOUBLE operand."""
        if key.function == "percentile_cont":
            return exp.Anonymous(this="quantile_cont", expressions=[_exact_operand(args[0]), *args[1:]])
        if key.function == "median":
            args = [_exact_operand(args[0]), *args[1:]]
        return super().window_call(key, args, input_type=input_type)

    def build_percentile(
        self, p: Expression, col_expr: Expression, *, input_type: Optional[DataType] = None,
    ) -> Expression:
        """The base percentile over a DOUBLE operand."""
        return super().build_percentile(p=p, col_expr=_exact_operand(col_expr), input_type=input_type)

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``(v AT TIME ZONE S) AT TIME ZONE Q``; an instant: ``v AT TIME ZONE Q``."""
        return at_time_zone(value, source=source, target=target)

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=exp.Literal.string(f"{iso_text(value)}+00:00"), to=exp.DataType.build("TIMESTAMPTZ"))

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        return text_try_cast(value, to)

    time_of_day_parts: ClassVar[bool] = True
    # ``TRY_CAST('24:00:00' AS TIME)`` is ``24:00:00`` here.
    time_of_day_range_check: ClassVar[bool] = True
    rounds_time_precision: ClassVar[bool] = True

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """``TIME`` takes no precision here: a ``TIME(p)`` cast is rounded to ``p`` digits."""
        digits = time_precision(to)
        cast = super().build_time_cast(value, self.time_of_day_type(), source=source, try_=try_)
        if digits is None or digits >= 6:
            return cast
        unit = lit(10 ** (6 - digits))
        rounded = exp.Mul(this=exp.Round(this=exp.Div(this=anon("EPOCH_US", cast), expression=unit)), expression=unit.copy())
        micros = exp.Cast(this=rounded, to=exp.DataType.build("BIGINT"))
        return exp.Add(this=self.build_time_literal(time(0, 0)), expression=anon("TO_MICROSECONDS", micros))

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        """``left`` / ``right`` / ``lpad`` / ``rpad`` / ``repeat`` are native with the reference meaning."""
        if fn in ("left", "right", "lpad", "rpad", "repeat"):
            fill = [pad_fill(args)] if fn in ("lpad", "rpad") and len(args) == 2 else []
            return anon(fn.upper(), *args, *fill)
        return super().build_text_call(fn, args)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_MATCHES", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        """The first of ``regexp_extract_all`` (NULL on no match, unlike ``regexp_extract``'s ``''``)."""
        matches = anon("REGEXP_EXTRACT_ALL", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                       lit(group))
        return self.skipped_group_empty(value, pattern, group, anon("LIST_EXTRACT", matches, lit(1)))

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                    self.replacement_text(replacement), lit("g"))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("LEN", anon("REGEXP_EXTRACT_ALL", value, self.regex_text(pattern, case_insensitive=case_insensitive)))

    def build_trunc(self, value: Expression, digits: Expression, *, integer: bool) -> Expression:
        """``TRUNC(x, d)`` arrived in DuckDB 1.5."""
        return self.rounded_trunc(value, digits, integer=integer)

    def build_decimal_quotient(
        self, dividend: Expression, divisor: Expression, *, digits: int, truncate: bool,
    ) -> Expression:
        """Exact: both operands scaled to 128-bit integers (``DECIMAL / n`` is a DOUBLE here) at
        ``QUOTIENT_GUARD_DIGITS`` fractional digits, divided once, the remainder deciding the rounding; a nonzero
        divisor that rounds to 0 there is an error, not NULL."""
        def scaled(value: Expression, power: int) -> Expression:
            wide = exp.Cast(this=value, to=exp.DataType.build(f"DECIMAL(38, {QUOTIENT_GUARD_DIGITS})"))
            whole = exp.Cast(this=exp.Mul(this=wide, expression=lit(10 ** QUOTIENT_GUARD_DIGITS)),
                             to=exp.DataType.build("HUGEINT", dialect="duckdb"))
            return exp.Mul(this=whole, expression=lit(10 ** power)) if power else whole

        top = scaled(dividend, max(digits, 0))
        bottom = case(
            (exp.EQ(this=divisor.copy(), expression=lit(0)), exp.Null()),
            (exp.EQ(this=scaled(divisor.copy(), 0), expression=lit(0)), anon("ERROR", exp.Literal.string(
                f"a rounded quotient's divisor rounds to 0 at {QUOTIENT_GUARD_DIGITS} fractional digits"))),
            default=scaled(divisor, max(-digits, 0)))
        quotient: Expression = exp.IntDiv(this=top, expression=bottom)
        if not truncate:
            half = exp.GTE(this=exp.Mul(this=lit(2), expression=exp.Abs(this=exp.Mod(
                this=exp.Paren(this=top.copy()), expression=bottom.copy()))), expression=exp.Abs(this=bottom.copy()))
            step = exp.Mul(this=exp.Sign(this=top.copy()), expression=exp.Sign(this=bottom.copy()))
            quotient = exp.Add(this=exp.Paren(this=quotient), expression=case((half, step), default=lit(0)))
        units = exp.Cast(this=exp.Paren(this=quotient), to=exp.DataType.build("DECIMAL(38, 0)"))
        if digits > 0:
            return exp.Mul(this=units, expression=exp.Literal.number(format(Decimal(1).scaleb(-digits), "f")))
        return exp.Mul(this=units, expression=lit(10 ** -digits)) if digits < 0 else units

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        text = lit(path.text)
        scalar = exp.Not(this=exp.In(this=anon("JSON_TYPE", value, text),
                                     expressions=[lit(t) for t in _NON_SCALAR_JSON]))
        read = case((scalar, anon("JSON_EXTRACT_STRING", value, text)))
        return case((anon("JSON_VALID", value), read))

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        text = lit(path.text)
        fraction = exp.EQ(this=anon("JSON_TYPE", value, text), expression=lit("DOUBLE"))
        number = exp.Cast(this=anon("JSON_EXTRACT_STRING", value, text), to=exp.DataType.build("DOUBLE"))
        return case((anon("JSON_VALID", value), case((fraction, number))))

    def list_length(self, values: Expression) -> Expression:
        return anon("LEN", values)

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        """``list_distinct`` drops NULL elements."""
        return anon("LIST_SORT", anon("LIST_DISTINCT", values))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        return anon("LIST_CONTAINS", _compact(values), value)

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return anon("LIST_HAS_ANY", _compact(values), _compact(other))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        return anon("LIST_HAS_ALL", _compact(values), _compact(other))

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        return self.filtered_collect(value)

    def build_array_agg(
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        return self.native_array_agg(value, distinct=distinct, order=order, mask=mask)

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        return exp.select(exp.column("i")).from_(exp.Table(
            this=exp.Anonymous(this="RANGE", expressions=[exp.Literal.number(0), exp.Literal.number(size)]),
            alias=exp.TableAlias(this=exp.to_identifier("_seq"), columns=[exp.to_identifier("i")]),
        ))

    def current_catalog_sql(self) -> str | None:
        return "SELECT current_database()"

    # Schemas and relations come from DuckDB's catalog functions: duckdb_engine's Inspector splits a dotted name.

    def reflect_schema_locations(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> list[SchemaLocation]:
        query = (
            exp.select(col("database_name"), col("schema_name")).from_(table_function("duckdb_schemas"))
            .where(exp.Not(this=call("starts_with", col("schema_name"), exp.Literal.string("pg_"))))
            .order_by(col("database_name"), col("schema_name"))
        )
        return [SchemaLocation(name=name, catalog=catalog)
                for catalog, name in fetch(connection, query, dialect=self.sqlglot_name)]

    def reflect_schema_objects(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: SchemaLocation | None,
    ) -> ObjectListing:
        def scope() -> list[Expression]:
            return _schema_scope(schema=location.name if location else None,
                                 catalog=location.catalog if location else None)

        return ObjectListing(
            tables=_relation_names(connection, function="duckdb_tables", name_field="table_name", scope=scope()),
            views=_relation_names(connection, function="duckdb_views", name_field="view_name", scope=scope()),
        )

    def reflect_table_comment(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,
    ) -> str | None:
        rows = _relation_comments(connection, location=location)
        return clean_comment(rows[0][0]) if rows else None

    def reflect_table_exists(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,
    ) -> bool:
        return bool(_relation_comments(connection, location=location))

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        return file_database_url(datasource)

    def local_database(self, url: URL) -> LocalDatabase:
        database = url.database or ""
        if not database or database.startswith(_MEMORY):
            return LocalDatabase(kind="memory")
        if database.startswith(_REMOTE_PREFIXES):
            return LocalDatabase()
        return LocalDatabase(kind="file", path=database)

    def missing_database_error(self, exc: BaseException) -> bool:
        return "database does not exist" in str(exc)

    def read_only_engine_args(
        self, *, url: URL, datasource: DatasourceConfig, connect_args: Mapping[str, Any],
    ) -> ReadOnlyEngineArgs:
        """A database file opens read-only; an in-memory one cannot."""
        if self.local_database(url).kind != "file":
            return ReadOnlyEngineArgs()
        return ReadOnlyEngineArgs(connect_args={"read_only": True})

    def reflect_columns(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        table: str, schema: str | None, catalog: str | None,
    ) -> list[ReflectedColumn]:
        query = (
            exp.select(col("column_name"), col("data_type"), col("comment"), col("is_nullable"))
            .from_(table_function("duckdb_columns"))
            .where(all_of(_scope(table=table, schema=schema, catalog=catalog)))
            .order_by(col("column_index"))
        )
        return [
            column_from_type_string(
                name=name, data_type=dtype, comment=comment, overrides=_TYPE_NAME_OVERRIDES,
                zoned_types=self.zoned_timestamp_db_types, json_types=self.json_db_types,
                nullable=catalog_nullable(nullable),
            )
            for name, dtype, comment, nullable in fetch(connection, query, dialect=self.sqlglot_name)
        ]

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        return describe_type_name_code(description_row, overrides=_TYPE_NAME_OVERRIDES)

    def reflect_table_keys(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        table: str, schema: str | None, catalog: str | None,
    ) -> TableKeys:
        scope = _scope(table=table, schema=schema, catalog=catalog)

        def constraints(kind: str, *columns: str) -> list[tuple[Any, ...]]:
            query = (
                exp.select(*(col(c) for c in columns))
                .from_(table_function("duckdb_constraints"))
                .where(all_of([*(c.copy() for c in scope), eq_literal(col("constraint_type"), kind)]))
                .order_by(col("constraint_index"))
            )
            return fetch(connection, query, dialect=self.sqlglot_name)

        def unique_indexes() -> list[list[str]]:
            query = (
                exp.select(col("sql"))
                .from_(table_function("duckdb_indexes"))
                .where(all_of([*(c.copy() for c in scope), col("is_unique")]))
            )
            sets = (_plain_index_columns(sql) for (sql,) in fetch(connection, query, dialect=self.sqlglot_name))
            return [s for s in sets if s]

        pk_rows, pk_failure = best_effort(
            lambda: constraints("PRIMARY KEY", "constraint_column_names"),
            connection=connection, default=[], table=table, what="primary key",
        )
        return keys_of_reads(
            primary_key=(list(pk_rows[0][0]) if pk_rows else [], pk_failure),
            foreign_keys=best_effort(
                lambda: [
                    ReflectedForeignKey(
                        columns=list(cols), referred_schema=schema,
                        referred_table=referred, referred_columns=list(referred_cols),
                    )
                    for cols, referred, referred_cols in constraints(
                        "FOREIGN KEY", "constraint_column_names", "referenced_table", "referenced_column_names",
                    )
                ],
                connection=connection, default=[], table=table, what="foreign keys",
            ),
            unique_sets=[
                best_effort(
                    lambda: [list(cols) for (cols,) in constraints("UNIQUE", "constraint_column_names")],
                    connection=connection, default=[], table=table, what="unique constraints",
                ),
                best_effort(unique_indexes, connection=connection, default=[], table=table, what="unique indexes"),
            ],
        )
