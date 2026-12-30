"""RedshiftDialect: a Postgres 8 fork reached through ``redshift_connector`` or ``psycopg2``, read-only per session."""

from __future__ import annotations

import contextlib
import decimal
import json
import math
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Optional
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from pydantic import Field
from sqlalchemy import event as sa_event
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression
from sqlglot.expressions.datatypes import DType

from slayer.core.errors import (
    IdentifierCollisionError,
    ListTypeError,
    UnsupportedDriverError,
    UnsupportedServerFunctionError,
)
from slayer.sql import connection_policy
from slayer.sql.dialects._ordered_set_split import Columns, NodeColumns, ranked_percentiles, split_selects
from slayer.sql.dialects._peer_windows import peer_windows
from slayer.sql.dialects.base import (
    integer_division,
    GeneratorPin, escaped_strings, string_escapes, octal_escape,
    FIXED_DECIMAL_PRECISION,
    FIXED_DECIMAL_SCALE,
    LIST_POSITION,
    LIST_VALUE,
    SET_TRANSACTION_READ_ONLY,
    PORTABLE_LIBRARY,
    ArrayAggOrder,
    ListFn,
    ListRelation,
    StatAgg2Name,
    TextFn,
    TrimFn,
    anon,
    as_text,
    ascii_lower,
    at_time_zone,
    case,
    fresh_name,
    is_not_null,
    is_null,
    iso_text,
    lit,
    text_try_cast,
    zone_name,
    IdentifierFolding,
    NativeFn,
    ReadOnlyEngineArgs,
    ServerProfile,
    SqlDialect,
    TransactionMode,
    set_statement,
)
from slayer.sql.dialects.connection import referenced, refusal, require, unverified_tls, url_flag, url_option
from slayer.sql.dialects.drivers import refuse_unsupported_driver
from slayer.core.enums import DataType, DatePart, TimeGranularity
from slayer.core.json_path import JsonPath
from slayer.core.regex_pattern import RegexPattern, RegexReplacement, parse_regex
from slayer.sql.dialects.patterns import PYTHON, REDSHIFT_PCRE, RegexFlavour, emit_regex, emit_replacement
from slayer.sql.dialects.postgres import PG_SYSTEM_SCHEMA_PREFIXES, PG_SYSTEM_SCHEMAS, describe_pg_cursor_column
from slayer.sql.dialects.schema_names import persisted_schema_location
from slayer.sql.dialects.sqlite import (
    python_regexp_count,
    python_regexp_extract,
    python_regexp_like,
    python_regexp_replace,
)
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    ObjectListing,
    ReflectedColumn,
    ResultColumnType,
    SchemaLocation,
    TableKeys,
    TableLocation,
    all_of,
    call,
    col,
    eq_literal,
    fetch,
    inspector_object_names,
    relation,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_SCHEME = "redshift+redshift_connector"
_BACKEND = "redshift"
_REDSHIFT_CONNECTOR = "redshift_connector"
_PSYCOPG2 = "psycopg2"
_DEFAULT_PORT = 5439
_VERIFY_FULL = "verify-full"
#: Each driver's connect-limit argument: ``redshift_connector`` takes seconds, libpq whole seconds.
_CONNECT_LIMIT_ARGUMENT = {_REDSHIFT_CONNECTOR: "timeout", _PSYCOPG2: "connect_timeout"}
_READ_ONLY_SETTING = "default_transaction_read_only"
_READ_ONLY_OPTION = f"-c {_READ_ONLY_SETTING}=on"
_READ_ONLY_STATEMENT = exp.Set(expressions=[exp.SetItem(this=exp.EQ(
    this=exp.var(_READ_ONLY_SETTING), expression=exp.var("on")))]).sql(dialect=_BACKEND)
_CASE_SENSITIVE = "enable_case_sensitive_identifier"
_SUPER_OID = 4000
_PLAIN_DECIMAL = r"^[+-]?([0-9]+[.]?[0-9]*|[.][0-9]+)$"
_EXPONENT_DECIMAL = r"^[+-]?([0-9]+[.]?[0-9]*|[.][0-9]+)[eE][+-]?[0-9]+$"
#: Zeros an exponent shift pads with at most: past it the value overflows, or rounds to zero, at any precision.
_SHIFT_PAD_LIMIT = 40
#: ``DECIMAL`` with no precision is ``DECIMAL(18, 0)``; at most ``DECIMAL(38, s)``.
_DEFAULT_PRECISION, _MAX_PRECISION = 18, 38
_VARCHAR_MAX_BYTES = 65535
_NUMBERS = frozenset({DataType.INTEGER, DataType.FLOAT, DataType.DECIMAL})
#: Marks a covariance node computed from centred deviations, holding its aggregate's name.
_CENTRED = "slayer_centred_covariance"
#: Months per unit: an interval with a month part is unsupported, and ``DATEADD(year)`` lands Feb 29 on Mar 1.
_MONTHS = {TimeGranularity.MONTH: 1, TimeGranularity.QUARTER: 3, TimeGranularity.YEAR: 12}


def _weakened_tls(url: URL) -> str | None:
    """Why ``url`` would connect without verifying the server; ``None`` when it verifies fully."""
    sslmode = url_option(url, "sslmode")
    if sslmode is not None and sslmode.lower() != _VERIFY_FULL:
        return f"sets sslmode={sslmode}"
    if url_flag(url, "ssl") is False:
        return "turns ssl off"
    if url_flag(url, "ssl_insecure") is True:
        return "sets ssl_insecure"
    return None


_ISO_ELEMENTS = {DataType.DATE: date.fromisoformat, DataType.DATETIME: datetime.fromisoformat}


def _super_list(value: Any, element: Optional[DataType]) -> Any:
    if not isinstance(value, str):
        return value
    items = json.loads(value, parse_float=Decimal if element is DataType.DECIMAL else float)
    parse = _ISO_ELEMENTS.get(element) if element is not None else None
    return [parse(v) if parse is not None and isinstance(v, str) else v for v in items]


#: How an element of each type reads out of ``SUPER`` (a DATE / TIMESTAMP / TIME element is its ISO text).
_ELEMENT_READS: dict[DataType, tuple[str, ...]] = {
    DataType.STRING: (f"VARCHAR({_VARCHAR_MAX_BYTES})",), DataType.INTEGER: ("BIGINT",),
    DataType.FLOAT: ("DOUBLE PRECISION",), DataType.BOOLEAN: ("BOOLEAN",),
    DataType.DECIMAL: (f"DECIMAL({FIXED_DECIMAL_PRECISION}, {FIXED_DECIMAL_SCALE})",),
    DataType.DATE: (f"VARCHAR({_VARCHAR_MAX_BYTES})", "DATE"),
    DataType.DATETIME: (f"VARCHAR({_VARCHAR_MAX_BYTES})", "TIMESTAMP"),
    DataType.TIME: (f"VARCHAR({_VARCHAR_MAX_BYTES})", "TIME"),
}
_TEMPORAL_ELEMENTS = frozenset({DataType.DATE, DataType.DATETIME, DataType.TIME})
#: The labels ``list_element_types_query`` names a whole value's shape and an element's kind with.
_ARRAY_SHAPE, _OTHER_SHAPE, _ELEMENT_LABEL = "array", "other", "e:"
_JSON_KINDS = {"boolean": DataType.BOOLEAN, "string": DataType.STRING}


def _without_null(distinct: Expression) -> Expression:
    """``distinct`` (no repeated element) without its NULL: ``ARRAY_EXCEPT`` removes one match per element."""
    return anon("ARRAY_EXCEPT", distinct, anon("ARRAY", exp.Null()))


def _kept(values: Expression) -> Expression:
    """The distinct non-NULL elements."""
    return _without_null(anon("ARRAY_DISTINCT", values))


def _element_read(element: Expression, element_type: Optional[DataType]) -> Expression:
    out = element
    for type_name in _ELEMENT_READS.get(element_type, ()) if element_type is not None else ():
        out = exp.Cast(this=out, to=exp.DataType.build(type_name, dialect="redshift"))
    return out


def _element_json(value: Expression, element: Optional[DataType]) -> Expression:
    """``value`` as JSON text: a DATE / TIMESTAMP / TIME (no ``SUPER`` form) as the string of its ISO text."""
    held: Expression = value.copy()
    if element in _TEMPORAL_ELEMENTS:
        held = exp.Cast(this=held, to=exp.DataType.build(f"VARCHAR({_VARCHAR_MAX_BYTES})"))
    return anon("JSON_SERIALIZE", exp.Cast(this=held, to=exp.DataType.build("SUPER", dialect="redshift")))


def _null_placed(key: ArrayAggOrder) -> list[exp.Ordered]:
    """``key`` as ``LISTAGG`` order items: NULL sorts last ascending and first descending, so another placement leads
    with a NULL key."""
    item = exp.Ordered(this=key.value.copy(), desc=key.descending)
    if key.nulls_first is key.descending:
        return [item]
    null_key = case((is_null(key.value), lit(0)), default=lit(1))
    return [exp.Ordered(this=null_key, desc=not key.nulls_first), item]


def _json_list(argument: Expression, order: Sequence[exp.Ordered], *, empty: bool) -> Expression:
    """``JSON_PARSE('[' || LISTAGG(argument, ',') WITHIN GROUP (ORDER BY …) || ']')``; ``empty``: ``[]`` over no
    element, else NULL."""
    joined: Expression = anon("LISTAGG", argument, lit(","))
    if order:
        joined = exp.WithinGroup(this=joined, expression=exp.Order(expressions=list(order)))
    if empty:
        joined = exp.Coalesce(this=joined, expressions=[lit("")])
    return anon("JSON_PARSE", exp.DPipe(this=exp.DPipe(this=lit("["), expression=joined), expression=lit("]")))


def _navigated(values: Expression) -> tuple[Expression, Optional[exp.Subquery]]:
    """What PartiQL unnests for ``values``: a column as itself, a row-free list through a one-row derived table; a
    list computed from row columns has no navigable form."""
    found = values
    while isinstance(found, exp.Cast):
        found = found.this
    if isinstance(found, exp.Column) and found.table:
        return found.copy(), None
    if found.find(exp.Column) is None:
        holder, column = fresh_name("l", values), fresh_name("v", values)
        rows = exp.select(exp.alias_(values.copy(), column, quoted=True))
        return (exp.column(column, table=holder, quoted=True),
                exp.Subquery(this=rows, alias=exp.TableAlias(this=exp.to_identifier(holder))))
    raise ListTypeError(
        summary="A list computed from a row's columns has no element relation on Redshift: PartiQL unnests only a "
        "column.",
        suggestion="Read the elements of a stored list column, or compute the list in an earlier stage.",
    )


def _unbounded_reads(dbapi_connection: Any, _record: Any) -> None:
    """``redshift_connector`` keeps its connect limit as the socket's timeout: once connected, reads wait."""
    dbapi_connection._usock.settimeout(None)


def _run(dbapi_connection: Any, sql: str) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute(sql)
    finally:
        cursor.close()


def _integer_quotients(tree: Expression) -> Expression:
    """Each integer quotient as ``/``, which truncates integers: Redshift has no ``DIV``."""
    for node in list(tree.find_all(exp.IntDiv)):  # NOSONAR(S7504) — the walk must not see its own replacements
        node.replace(exp.Div(this=node.this, expression=node.expression, typed=True))
    return tree


def _compute_node_log(node: Expression) -> Expression:
    """``LOG(b, x)`` as compute nodes run it: ``LOG(x)`` for base 10, else ``LN(x) / LN(b)``."""
    if not isinstance(node, exp.Log) or node.args.get("expression") is None:
        return node
    base, value = node.this, node.expression
    if isinstance(base, exp.Literal) and not base.is_string and float(base.this) == 10:
        return anon("LOG", value)
    return exp.Div(this=anon("LN", value), expression=anon("LN", base))


def _double(value: Expr) -> Expression:
    return exp.Cast(this=value.copy(), to=exp.DataType.build("DOUBLE PRECISION"))


def _centred_covariance(node: Expr) -> NodeColumns | None:
    """A covariance or correlation from deviations off each group's means: Redshift's ``VAR_SAMP`` sums squares, so
    the variance decomposition loses every digit at large magnitudes."""
    agg = node.meta.get(_CENTRED)
    if agg is None:
        return None
    x, y = node.expressions

    def paired(value: Expr, other: Expr) -> Expression:
        return case((exp.Not(this=exp.Is(this=other.copy(), expression=exp.Null())), _double(value)))

    def columns(partition: Sequence[Expr]) -> Columns:
        def deviation(value: Expression) -> Expression:
            mean = exp.Window(this=exp.Avg(this=value.copy()), partition_by=[p.copy() for p in partition] or None)
            return exp.Sub(this=value, expression=mean)

        def pick(reads: list[exp.Column]) -> Expr:
            dx, dy = reads
            products = exp.Sum(this=exp.Mul(this=dx.copy(), expression=dy.copy()))
            if agg == "corr":
                spread = exp.Mul(this=exp.Sum(this=exp.Mul(this=dx.copy(), expression=dx.copy())),
                                 expression=exp.Sum(this=exp.Mul(this=dy.copy(), expression=dy.copy())))
                return exp.Div(this=products, expression=exp.Nullif(this=exp.Sqrt(this=spread), expression=lit(0)))
            count: Expression = exp.Count(this=exp.Mul(this=dx.copy(), expression=dy.copy()))
            if agg == "covar_samp":
                count = exp.Sub(this=count, expression=lit(1))
            return exp.Div(this=products, expression=exp.Nullif(this=count, expression=lit(0)))

        return [deviation(paired(x, y)), deviation(paired(y, x))], pick

    return columns


def _split_aggregate(node: Expr) -> NodeColumns | None:
    """The aggregates Redshift computes through a window subquery: both percentiles (it has no exact
    ``PERCENTILE_DISC``, and ``PERCENTILE_CONT`` runs beside no ``DISTINCT`` aggregate), a covariance."""
    builder = ranked_percentiles(node) if isinstance(node, exp.WithinGroup) else None
    if builder is not None:
        p, ordered = node.this.this, node.expression.expressions[0]
        return lambda partition: builder(p, ordered.this, partition, descending=bool(ordered.args.get("desc")))
    return _centred_covariance(node)


class RedshiftDialect(SqlDialect):
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.IntDiv: integer_division(cast_rounds=True),
        exp.Literal: escaped_strings(string_escapes(letters="btnfr", numeric=octal_escape))}

    greatest_date_sql: ClassVar[str] = "DATE '5874897-12-31'"
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP 'infinity'"
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "redshift"
    database_name: ClassVar[str] = "Redshift"
    system_schemas: ClassVar[frozenset[str]] = PG_SYSTEM_SCHEMAS
    system_schema_prefixes: ClassVar[tuple[str, ...]] = PG_SYSTEM_SCHEMA_PREFIXES
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "REPEAT", "LPAD", "RPAD", "REVERSE", "CHR", "ASCII", "SPLIT_PART", "PI", "CBRT", "GREATEST", "LEAST",
    })
    time_of_day_parts: ClassVar[bool] = True
    json_db_types: ClassVar[frozenset[str]] = frozenset({"SUPER"})
    native_lists: ClassVar[bool] = True
    untyped_list_types: ClassVar[frozenset[str]] = frozenset({"SUPER"})
    # The ``p`` match parameter reads patterns as PCRE.
    regex_flavour: ClassVar[RegexFlavour | None] = REDSHIFT_PCRE
    # A backslash already escapes in LIKE; an ESCAPE clause needs the leader-node ``like_escape`` for a column pattern.
    like_escape_clause: ClassVar[bool] = False
    ilike_native: ClassVar[bool] = True
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({exp.DataType.Type.MONEY})
    ds_type_aliases: frozenset[str] = frozenset({"redshift"})
    tier1: ClassVar[bool] = True
    offline_placeholders: ClassVar[Mapping[str, str]] = {
        "host": "offline", "database": "offline", "username": "offline",
        "password": "offline",  # NOSONAR(S2068) — offline placeholder, never sent
    }
    identifier_folding: ClassVar[IdentifierFolding] = "lower"
    sa_backend_names: frozenset[str] = frozenset({"redshift"})
    explain_prefix: str | None = "EXPLAIN"
    # LOG(x) is base 10; neither LOG10 nor the two-argument LOG runs on compute nodes.
    log10_native: bool = False
    log2_native: bool = False
    max_identifier_bytes: int | None = 127
    approx_count_distinct_native: bool = True
    # ``AVG`` over integers truncates; ``FLOAT`` would render as the single-precision ``REAL``.
    integer_avg: bool = True
    avg_input_type: str = "DOUBLE"
    read_only_transaction_sql: ClassVar[str | None] = SET_TRANSACTION_READ_ONLY
    url_scheme: str | None = _SCHEME
    install_extra: str | None = "redshift"
    supported_drivers: ClassVar[frozenset[str] | None] = frozenset({_REDSHIFT_CONNECTOR, _PSYCOPG2})
    extra_drivers: dict[str, str] = Field(default_factory=lambda: {_REDSHIFT_CONNECTOR: "redshift-connector"})
    transaction_mode: ClassVar[TransactionMode] = "dialect_autocommit"
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "database", "username", "password", "schema_name", "connect_timeout",
    })

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        """By OID; ``SUPER`` (4000) is JSON text, a list's JSON text where the query reads a list."""
        if description_row[1] == _SUPER_OID:
            return ResultColumnType(type=DataType.STRING, db_type="SUPER")
        return describe_pg_cursor_column(description_row)

    def reading_results(self) -> contextlib.AbstractContextManager[Any]:
        """Every digit of a ``DECIMAL(38, s)`` kept: ``redshift_connector`` scales its binary numerics in the current
        decimal context, 28 digits by default."""
        return decimal.localcontext(prec=_MAX_PRECISION)

    def reflect_name_equality(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> NameEquality:
        """ASCII case-insensitive with ``enable_case_sensitive_identifier`` off (quoted names fold); else exact."""
        rows = fetch(connection, exp.select(call("CURRENT_SETTING", lit(_CASE_SENSITIVE))), dialect=self.sqlglot_name)
        if not rows or str(rows[0][0]).strip().lower() != "off":
            return NameEquality()
        return NameEquality.uniform("ascii")

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """Redshift (Postgres 8.0.2 fork) has no ``IS NOT DISTINCT FROM`` — emit the expanded two-valued form."""
        return self._expanded_null_safe_eq(left, right)

    def decode_result_keys(
        self, rows: list[dict[str, Any]], *, aliases: Sequence[str] = (),
    ) -> list[dict[str, Any]]:
        """A key Redshift lower-cased read back as its alias: quoted aliases fold with
        ``enable_case_sensitive_identifier`` off."""
        emitted = {self.emit_alias(a): a for a in aliases}
        folded: dict[str, list[str]] = {}
        for name, alias in emitted.items():
            folded.setdefault(ascii_lower(name), []).append(alias)

        def decoded(key: str) -> str:
            if key in emitted:
                return emitted[key]
            owners = folded.get(ascii_lower(key), [])
            if len(owners) > 1:
                raise IdentifierCollisionError(first=owners[0], second=owners[1], emitted=key,
                                               dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                                               namespace="result key")
            return owners[0] if owners else key

        return [self._rekey_row(row=row, mapping={}, fallback=decoded) for row in rows]

    def list_cells(
        self, rows: list[dict[str, Any]], *, columns: Mapping[str, Optional[DataType]],
    ) -> list[dict[str, Any]]:
        """Each ``SUPER`` list cell's JSON text as its list: DATE / TIMESTAMP elements from ISO text, DECIMAL exact."""
        if not columns:
            return rows
        return [{**row, **{c: _super_list(row[c], e) for c, e in columns.items() if c in row}} for row in rows]

    def reflect_schema_objects(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation | None,
    ) -> ObjectListing:
        """Materialized views from ``svv_mv_info``: Redshift lists them as views, and has no ``relpersistence``.
        The current names are read first: leader-node functions cannot share a query with that view, whose names are
        blank-padded ``CHAR``."""
        [(current_schema, database)] = fetch(
            connection, exp.select(call("CURRENT_SCHEMA"), call("CURRENT_DATABASE")), dialect=self.sqlglot_name)
        schema = self.inspector_schema(location) if location is not None else current_schema
        query = (exp.select(call("RTRIM", col("name"))).from_(relation("svv_mv_info"))
                 .where(all_of([eq_literal(col("schema_name"), location.name if location else current_schema),
                                eq_literal(col("database_name"), database)]))
                 .order_by(col("name")))
        materialized = [name for (name,) in fetch(connection, query, dialect=self.sqlglot_name)]
        views = inspector_object_names(inspector, accessor="get_view_names", schema=schema)
        return ObjectListing(
            tables=list(inspector.get_table_names(schema=schema) or []),
            views=[v for v in views if v not in materialized],
            materialized_views=materialized,
        )

    # The Inspector's ``schema=None`` reads every schema's namesakes: an unset schema is the one the bare name resolves
    # to, the schema of the table visible on the search path, else the current one.

    def _current(self, schema: str | None, *, table: str, connection: CatalogConnection | None) -> str | None:
        if schema is not None:
            return schema
        visible = (exp.select(col("nspname", "n"))
                   .from_(relation("pg_class", db="pg_catalog", alias="c"))
                   .join(relation("pg_namespace", db="pg_catalog", alias="n"),
                         on=exp.EQ(this=col("oid", "n"), expression=col("relnamespace", "c")))
                   .where(all_of([eq_literal(col("relname", "c"), table), call("pg_table_is_visible", col("oid", "c"))])))
        found = fetch(connection, visible, dialect=self.sqlglot_name)
        if found:
            return found[0][0]
        [(current,)] = fetch(connection, exp.select(call("CURRENT_SCHEMA")), dialect=self.sqlglot_name)
        return current

    def _located(self, location: TableLocation, *, connection: CatalogConnection | None) -> TableLocation:
        schema = self._current(location.schema_name, table=location.name, connection=connection)
        return location.model_copy(update={"schema_name": schema})

    def reflect_columns(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> list[ReflectedColumn]:
        return super().reflect_columns(connection=connection, inspector=inspector, table=table, catalog=catalog,
                                       schema=self._current(schema, table=table, connection=connection))

    def reflect_table_keys(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> TableKeys:
        return super().reflect_table_keys(connection=connection, inspector=inspector, table=table, catalog=catalog,
                                          schema=self._current(schema, table=table, connection=connection))

    def reflect_table_comment(
        self, *, connection: CatalogConnection | None, inspector: Any, location: TableLocation,
    ) -> str | None:
        return super().reflect_table_comment(connection=connection, inspector=inspector,
                                             location=self._located(location, connection=connection))

    def reflect_table_exists(
        self, *, connection: CatalogConnection | None, inspector: Any, location: TableLocation,
    ) -> bool:
        return super().reflect_table_exists(connection=connection, inspector=inspector,
                                            location=self._located(location, connection=connection))

    # --- library ------------------------------------------------------------------------------------------------

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        """``concat_ws`` by prefixing each non-NULL argument with the separator and dropping the first one."""
        if fn != "concat_ws":
            return super().build_text_call(fn, args)
        separator, values = args[0], args[1:]
        joined: Expression = lit("")
        for value in values:
            piece = exp.Coalesce(this=exp.DPipe(this=separator.copy(), expression=as_text(value)), expressions=[lit("")])
            joined = exp.DPipe(this=joined, expression=piece)
        start = exp.Add(this=anon("LEN", separator), expression=lit(1))
        return case((exp.Is(this=separator.copy(), expression=exp.Null()), exp.Null()),
                    default=exp.Substring(this=joined, start=start))

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        if to.this is exp.DataType.Type.DECIMAL:
            return self._decimal_text_try_cast(as_text(value), to)
        return text_try_cast(value, to)

    @staticmethod
    def _exponent_plain(text: Expression) -> Expression:
        """Exponent-form numeric text (``-1.2345E1``) as plain decimal text (``-12.345``); NULL for other text. Each
        part reads the text once: nested copies would grow the SQL exponentially."""
        upper = exp.Upper(this=text.copy())
        mantissa = anon("SPLIT_PART", upper, lit("E"), lit(1))
        power = exp.TryCast(this=anon("SPLIT_PART", upper, lit("E"), lit(2)), to=exp.DataType.build("INT"))
        unsigned = anon("LTRIM", mantissa, lit("+-"))
        whole = anon("SPLIT_PART", unsigned, lit("."), lit(1))
        digits = exp.DPipe(this=whole, expression=anon("SPLIT_PART", unsigned, lit("."), lit(2)))
        point = exp.Add(this=anon("LEN", whole), expression=power)

        def zeros(count: Expression) -> Expression:
            return anon("REPEAT", lit("0"), anon("LEAST", anon("GREATEST", count, lit(0)), lit(_SHIFT_PAD_LIMIT)))

        def length(value: Expression) -> Expression:
            return anon("LEN", value)

        shifted = case(
            (exp.LTE(this=point.copy(), expression=lit(0)),
             exp.DPipe(this=exp.DPipe(this=lit("0."), expression=zeros(exp.Neg(this=exp.Paren(this=point.copy())))),
                       expression=digits.copy())),
            (exp.GTE(this=point.copy(), expression=length(digits)),
             exp.DPipe(this=digits.copy(), expression=zeros(exp.Sub(this=point.copy(), expression=length(digits))))),
            default=exp.DPipe(this=exp.DPipe(this=anon("LEFT", digits, point), expression=lit(".")),
                              expression=exp.Substring(this=digits.copy(), start=exp.Add(this=point.copy(),
                                                                                       expression=lit(1)),
                                                       length=length(digits))))
        sign = case((exp.EQ(this=anon("LEFT", mantissa, lit(1)), expression=lit("-")), lit("-")), default=lit(""))
        return exp.DPipe(this=sign, expression=shifted)

    def _decimal_text_try_cast(self, text: Expression, to: exp.DataType) -> Expression:
        """Decimal text (an exponent allowed) as ``DECIMAL(p, s)``, rounded half away from zero; NULL for other text
        or past ``p``. Redshift's own ``TRY_CAST`` raises on non-numeric text and past 38 digits, so only the integer
        digits and ``s`` fraction digits reach it, and the rounding digit is applied here."""
        params = [int(e.this.this) for e in to.expressions if isinstance(e.this, exp.Literal)]
        precision, scale = (params + [_DEFAULT_PRECISION, 0][len(params):])[:2]
        stripped = exp.Trim(this=text.copy())
        exponent = self.build_regexp_like(stripped, parse_regex(_EXPONENT_DECIMAL), False)
        trimmed = case((exponent, self._exponent_plain(stripped)), default=stripped.copy())
        negative = exp.EQ(this=anon("LEFT", trimmed, lit(1)), expression=lit("-"))
        # Each part reads the text once: nested copies would grow the SQL exponentially.
        whole = anon("LTRIM", self.native("SPLIT_PART", anon("LTRIM", trimmed, lit("+-")), lit("."), lit(1)), lit("0"))
        fraction = self.native("SPLIT_PART", trimmed, lit("."), lit(2))
        kept = anon("RPAD", fraction, lit(scale), lit("0"))
        digits = exp.DPipe(this=exp.Coalesce(this=exp.Nullif(this=whole.copy(), expression=lit("")),
                                             expressions=[lit("0")]),
                           expression=exp.DPipe(this=lit("."), expression=kept.copy()) if scale else lit(""))
        sign = case((negative.copy(), lit("-")), default=lit(""))
        truncated = exp.TryCast(this=exp.DPipe(this=sign, expression=digits), to=to.copy())
        whole_digits = anon("LEN", whole)
        rounds_up = exp.GTE(this=exp.Substring(this=fraction.copy(), start=lit(scale + 1), length=lit(1)),
                            expression=lit("5"))
        largest = exp.And(
            this=exp.EQ(this=whole_digits.copy(), expression=lit(precision - scale)),
            expression=exp.EQ(this=anon("REPLACE", exp.DPipe(this=whole.copy(), expression=kept.copy()), lit("9"),
                                        lit("")), expression=lit("")))
        unit = exp.Literal.number(f"{Decimal(1).scaleb(-scale):f}")
        step = case((negative.copy(), exp.Neg(this=unit.copy())), default=unit)
        rounded = exp.Cast(this=exp.Add(this=truncated.copy(), expression=step), to=to.copy())
        plain = self.build_regexp_like(trimmed.copy(), parse_regex(_PLAIN_DECIMAL), False)
        return case((exp.Not(this=plain), exp.Null()),
                    (exp.GT(this=whole_digits.copy(), expression=lit(precision - scale)), exp.Null()),
                    (exp.Not(this=rounds_up), truncated),
                    (largest, exp.Null()),
                    default=rounded)

    def build_decimal_cast(
        self, value: Expression, to: exp.DataType, *, precision: int, scale: int, source: Optional[DataType],
        try_: bool,
    ) -> Expression:
        """A number's ``TRY_CAST`` reads the number: through text, an overflow fails instead of yielding NULL."""
        if not try_ or source not in _NUMBERS:
            return super().build_decimal_cast(value, to, precision=precision, scale=scale, source=source, try_=try_)
        rounded = self.round_half_away(value, scale) if source is DataType.FLOAT else value
        return exp.TryCast(this=rounded, to=to)

    def build_varchar_cast(self, value: Expression, length: int) -> Expression:
        """The first ``length`` characters, in a ``VARCHAR`` sized for them: its length counts bytes."""
        first = self.char_substring(as_text(value), lit(1), lit(length))
        return self.build_cast(first, exp.DataType.build(f"VARCHAR({min(4 * length, _VARCHAR_MAX_BYTES)})"))

    def trim_spaces(self, fn: TrimFn, s: Expression) -> Expression:
        """The bare form strips every whitespace character."""
        return anon("BTRIM" if fn == "trim" else fn.upper(), s, lit(" "))

    #: ``MILLISECOND`` is the millisecond within the second, truncated; ``MICROSECOND`` only the digits past it.
    _SUBSECOND_FIELD: ClassVar[tuple[str, int]] = ("MILLISECOND", 1)

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """The ISO weekday from ``DOW`` (Sunday 0): Redshift has no ``ISODOW``."""
        if part is not DatePart.DAY_OF_WEEK:
            return super()._date_part(part, expr)
        dow = exp.Extract(this=exp.var("DOW"), expression=expr)
        iso = exp.Add(this=exp.Mod(this=exp.Paren(this=exp.Add(this=dow, expression=lit(6))), expression=lit(7)),
                      expression=lit(1))
        return exp.Cast(this=iso, to=exp.DataType.build("INT"))

    def epoch_part(self, expr: Expression) -> Expression:
        """Microseconds since the epoch: ``EXTRACT(EPOCH)`` truncates the fraction toward zero."""
        since = anon("DATEDIFF", exp.var("microsecond"), exp.Cast(this=lit("1970-01-01 00:00:00"),
                                                                 to=exp.DataType.build("TIMESTAMP")), expr)
        seconds = exp.Div(this=exp.Cast(this=since, to=exp.DataType.build("DOUBLE")),
                          expression=exp.Literal.number(1000000))
        return seconds

    def rewrite_target_ast(self, tree: Expression) -> Expression:
        return tree.transform(_compute_node_log)

    def rewrite_statement(self, statement: Expression) -> Expression:
        split = split_selects(statement.copy(), columns=_split_aggregate)
        return _integer_quotients(peer_windows(split, database=self.database_name))

    def build_covar_2arg(self, agg_name: StatAgg2Name, col_expr: Expression, other_expr: Expression) -> Expression:
        node = anon(agg_name.upper(), col_expr.copy(), other_expr.copy())
        node.meta[_CENTRED] = agg_name
        return node

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        if unit not in _MONTHS:
            return super().build_date_add(expr=expr, count=count, unit=unit, operand=operand)
        months = exp.Mul(this=exp.Paren(this=count.copy()), expression=lit(_MONTHS[unit]))
        moved = anon("DATEADD", exp.var("month"), months, expr.copy())
        return exp.Cast(this=moved, to=exp.DataType.build("DATE")) if operand is DataType.DATE else moved

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``CONVERT_TIMEZONE(S, Q, v)``; an instant: ``v AT TIME ZONE Q`` (no ``CONVERT_TIMEZONE`` takes one)."""
        if source is None:
            return at_time_zone(value, source=None, target=target)
        return exp.ConvertTimezone(source_tz=zone_name(source), target_tz=zone_name(target), timestamp=value)

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=lit(f"{iso_text(value)}+00:00"), to=exp.DataType.build("TIMESTAMPTZ"))

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """A negative ``index`` counts fields of the reversed value, which ``SPLIT_PART`` does not."""
        if index >= 0:
            return super().build_split_part(value, delimiter, index)
        field = self.native("SPLIT_PART", anon("REVERSE", value), anon("REVERSE", delimiter), lit(-index))
        return anon("REVERSE", field)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,
    ) -> Expression | None:
        """A DOUBLE takes the exact-tie form: Redshift's own overflows past 1E306 and at large digits."""
        return self.exact_tie_round(value, digits) if floating else None

    def _pcre(self, pattern: RegexPattern, case_insensitive: bool, *, capture: Optional[int] = None) -> Expression:
        return self.regex_text(pattern, case_insensitive=case_insensitive, capture=capture)

    @staticmethod
    def _regex_parameters(*, extract: bool = False) -> Expression:
        """``p``: PCRE (flags travel inline); ``e``: the first capturing group."""
        return lit(("e" if extract else "") + "p")

    @staticmethod
    def _on_empty(value: Expression, *, empty: Any, other: Expression) -> Expression:
        """``other``, except over ``''``, where no Redshift regex function matches: ``empty``, the plan-time result."""
        when_empty: Expression = exp.Null()
        if isinstance(empty, bool):
            when_empty = exp.Boolean(this=empty)
        elif empty is not None:
            when_empty = lit(empty)
        return case((exp.EQ(this=anon("OCTET_LENGTH", value), expression=lit(0)), when_empty), default=other)

    @staticmethod
    def _python(pattern: RegexPattern) -> str:
        return emit_regex(pattern, PYTHON)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        found = anon("REGEXP_INSTR", value, self._pcre(pattern, case_insensitive), lit(1), lit(1), lit(0),
                     self._regex_parameters())
        empty = bool(python_regexp_like("", self._python(pattern), ""))
        return self._on_empty(value, empty=empty, other=exp.GT(this=found, expression=lit(0)))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        """``e`` extracts the first capturing group: only ``group`` captures."""
        found = anon("REGEXP_SUBSTR", value, self._pcre(pattern, case_insensitive, capture=group or None), lit(1),
                     lit(1), self._regex_parameters(extract=group > 0))
        matched = self.build_regexp_like(value, pattern, case_insensitive)
        return self._on_empty(value, empty=python_regexp_extract("", self._python(pattern), group),
                              other=case((matched, exp.Coalesce(this=found, expressions=[lit("")]))))

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        replaced = anon("REGEXP_REPLACE", value, self._pcre(pattern, case_insensitive),
                        self.replacement_text(replacement), lit(1), self._regex_parameters())
        empty = python_regexp_replace("", self._python(pattern), emit_replacement(replacement, PYTHON), "")
        return self._on_empty(value, empty=empty, other=replaced)

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        count = anon("REGEXP_COUNT", value, self._pcre(pattern, case_insensitive), lit(1), self._regex_parameters())
        return self._on_empty(value, empty=python_regexp_count("", self._python(pattern), ""), other=count)

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        """A ``SUPER`` column by PartiQL navigation; JSON text has no navigable form here. A key navigates folded to
        lower case, so a key holding an upper-case letter is refused rather than read as NULL."""
        if not native:
            self.refuse("json_value")
        cased = next((s for s in path.steps if isinstance(s, str) and s != s.lower()), None)
        if cased is not None:
            raise UnsupportedServerFunctionError(
                summary=f"`json_value()` cannot read the key `{cased}` on {self.database_name}, which folds a SUPER key "
                        "to lower case.",
                suggestion="Read a lower-case key, or the value in the field's own SQL (DatasetField.sql).",
            )
        found: Expression = value.copy()
        while isinstance(found, exp.Cast):  # navigation reads the column itself, never a cast of it
            found = found.this
        for step in path.steps:
            found = (exp.Bracket(this=found, expressions=[lit(step)]) if isinstance(step, int)
                     else exp.Dot(this=found, expression=exp.to_identifier(str(step), quoted=True)))
        kind = anon("JSON_TYPEOF", found)
        return case(
            (exp.EQ(this=kind, expression=lit("string")), exp.Cast(this=found.copy(), to=exp.DataType.build("VARCHAR"))),
            (exp.In(this=kind.copy(), expressions=[lit("number"), lit("boolean")]), anon("JSON_SERIALIZE", found)),
        )

    # --- lists: SUPER arrays ------------------------------------------------------------------------------------

    def build_list_call(
        self, fn: ListFn, args: tuple[Expression, ...], *, each: Optional[DataType] = None,
        element: Optional[DataType] = None,
    ) -> Expression:
        """A DATE / TIMESTAMP / TIME value is sought as its ISO text, as its list holds it."""
        if fn == "contains" and element in _TEMPORAL_ELEMENTS:
            args = (args[0], exp.Cast(this=args[1].copy(), to=exp.DataType.build(f"VARCHAR({_VARCHAR_MAX_BYTES})")))
        return super().build_list_call(fn, args, each=each, element=element)

    def list_length(self, values: Expression) -> Expression:
        return anon("GET_ARRAY_LENGTH", values)

    def build_list_set(
        self, values: Expression, element: Optional[DataType],  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        return _without_null(anon("ARRAY_SORT", anon("ARRAY_DISTINCT", values)))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        return anon("ARRAY_CONTAINS", values, value)

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return anon("ARRAYS_OVERLAP", _kept(values), other)

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        return exp.EQ(this=anon("GET_ARRAY_LENGTH", anon("ARRAY_EXCEPT", _kept(other), values)), expression=lit(0))

    def empty_list(self) -> Expression:
        return anon("ARRAY")

    def build_array_literal(self, values: Sequence[Expression]) -> Expression:
        return anon("ARRAY", *values) if values else self.empty_list()

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        """The distinct non-NULL values' JSON, ``LISTAGG``-joined in typed order; ``[]`` over none."""
        kept = case((is_not_null(value), _element_json(value, element)))
        ordered = [self.build_ordered(value.copy(), descending=False)]
        return _json_list(exp.Distinct(expressions=[kept]), ordered, empty=True)

    def build_array_agg(
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        """A NULL input as JSON ``null``, a masked-out row skipped; NULL when no row passes. A DISTINCT orders by
        ``value`` itself; ``LISTAGG`` ignores a ``NULLS`` clause, so a placement off the default is a NULL key."""
        each: Expression = exp.Coalesce(this=_element_json(value, element), expressions=[lit("null")])
        if mask is not None:
            each = case((mask.copy(), each))
        keys = [o.model_copy(update={"value": value}) for o in order[:1]] if distinct else list(order)
        argument: Expression = exp.Distinct(expressions=[each]) if distinct else each
        return _json_list(argument, [item for k in keys for item in _null_placed(k)], empty=False)

    def list_element_types_query(self, *, table: exp.Table, column: exp.Identifier) -> Optional[exp.Select]:
        """Every whole value's shape (array or not) and every element's ``JSON_TYPEOF`` (integral numbers apart),
        over the whole column: one non-array value makes it no list."""
        row = fresh_name("r", table, column)
        held = exp.column(column.copy(), table=row)
        source = table.copy()
        source.set("alias", exp.TableAlias(this=exp.to_identifier(row)))
        shapes = exp.select(case((anon("IS_ARRAY", held), lit(_ARRAY_SHAPE)), default=lit(_OTHER_SHAPE)).as_("k")) \
            .from_(source.copy()).where(is_not_null(held.copy()))
        e = exp.column(fresh_name("e", table, column))
        kind = case((exp.EQ(this=anon("JSON_TYPEOF", e), expression=lit("number")),
                     case((anon("IS_BIGINT", e.copy()), lit("int")), default=lit("double"))),
                    default=anon("JSON_TYPEOF", e.copy()))
        elements = exp.select(exp.DPipe(this=lit(_ELEMENT_LABEL), expression=kind).as_("k")).from_(source.copy()) \
            .where(anon("IS_ARRAY", held.copy()))
        elements.append("joins", exp.Join(this=exp.Alias(this=held.copy(), alias=exp.to_identifier(e.name))))
        return exp.select("k").distinct().from_(exp.union(shapes, elements, distinct=True).subquery("kinds"))

    def list_element_type(self, names: Sequence[Any]) -> Optional[DataType]:
        """``None`` unless some value is an array and every one is; then one scalar family maps to its type (integral
        numbers to INT, others DOUBLE), mixed scalars to TEXT, objects, nested arrays or no elements UNKNOWN."""
        found = {str(n) for n in names if n is not None}
        if _OTHER_SHAPE in found or _ARRAY_SHAPE not in found:
            return None
        kinds = {n.removeprefix(_ELEMENT_LABEL) for n in found if n.startswith(_ELEMENT_LABEL)} - {"null"}
        if not kinds or kinds & {"object", "array"}:
            return DataType.OPAQUE
        if kinds <= {"int", "double"}:
            return DataType.FLOAT if "double" in kinds else DataType.INTEGER
        return _JSON_KINDS[kinds.pop()] if len(kinds) == 1 else DataType.STRING

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """``EXISTS`` over the list's own navigation, each ``alias.value`` read as the element: Redshift cannot
        decorrelate a derived table under a ``CASE``."""
        source, holder = _navigated(values)
        e, i = (exp.to_identifier(fresh_name(n, values, predicate)) for n in ("e", "i"))
        read = _element_read(exp.Column(this=e.copy()), element)

        def bind(node: Expression) -> Expression:
            if isinstance(node, exp.Column) and node.name == LIST_VALUE and node.table == alias.name:
                return read.copy()
            return node

        nav = exp.AtIndex(this=exp.Alias(this=source, alias=e.copy()), expression=i.copy())
        rows = exp.select(lit(1)).from_(holder or nav).where(
            exp.and_(is_not_null(exp.Column(this=e.copy())), predicate.copy().transform(bind)))
        if holder is not None:
            rows.append("joins", exp.Join(this=nav))
        return exp.Exists(this=rows)

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType],
        leading: bool,  # NOSONAR(S1172) — no LATERAL either way
        positioned: bool = False,
    ) -> ListRelation:
        """PartiQL ``FROM <list> AS e AT i`` in a derived table, correlated without LATERAL; ``positioned``: each
        element's rank among the non-NULL ones, counted by a second navigation (no window runs there)."""
        source, holder = _navigated(values)
        e, i = (exp.to_identifier(fresh_name(n, values)) for n in ("e", "i"))
        element_value = exp.Column(this=e.copy())
        items: list[Expr] = [] if holder is None else [holder]
        items.append(exp.AtIndex(this=exp.Alias(this=source.copy(), alias=e.copy()), expression=i.copy()))
        read = _element_read(element_value.copy(), element)
        kept = is_not_null(element_value)
        if not positioned:
            selects: list[Expr] = [exp.alias_(read, LIST_VALUE, quoted=True)]
        else:
            n, j = (exp.to_identifier(fresh_name(m, values)) for m in ("n", "j"))
            items.append(exp.AtIndex(this=exp.Alias(this=source.copy(), alias=n.copy()), expression=j.copy()))
            selects = [exp.alias_(anon("ANY_VALUE", read), LIST_VALUE, quoted=True),
                       exp.alias_(exp.Count(this=exp.Star()), LIST_POSITION, quoted=True)]
            kept = exp.and_(kept, is_not_null(exp.Column(this=n.copy())),
                            exp.LTE(this=exp.Column(this=j.copy()), expression=exp.Column(this=i.copy())))
        rows = exp.select(*selects).from_(items[0]).where(kept)
        for item in items[1:]:
            rows.append("joins", exp.Join(this=item))
        if positioned:
            rows = rows.group_by(exp.Column(this=i.copy()))
        return ListRelation(relation=exp.Subquery(this=rows, alias=exp.TableAlias(this=alias.copy())))

    # --- connection ---------------------------------------------------------------------------------------------

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host, database, user and password; a URL on a supported driver that verifies the server."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            if referenced(datasource=datasource, field="connection_string"):
                return warnings
            url = make_url(self.driver_facts(datasource.type).pin_default_driver(datasource.connection_string))
            refuse_unsupported_driver(datasource, url, dialect=self)
            weakened = _weakened_tls(url)
            if weakened is not None:
                raise unverified_tls(datasource, reason=weakened)
            return warnings
        require(datasource, "host", "database", "username", "password")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        host, port = datasource.split_host_port()
        return URL.create(
            _SCHEME, username=datasource.username, password=datasource.password, host=host,
            port=port or _DEFAULT_PORT, database=datasource.database,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """The connect limit in the driver's own argument; TLS stays at the driver's ``verify-full`` default.
        ``redshift_connector`` prepares unnamed statements: its named ones collide after a failed statement."""
        url = make_url(connection_string)
        if url.get_backend_name() != _BACKEND:
            raise UnsupportedDriverError(
                datasource_name=datasource.name, ds_type=datasource.type, driver=url.drivername,
                reason="only the redshift backend of sqlalchemy-redshift connects to Redshift",
                hint=f"use a {_SCHEME}:// URL",
            )
        limit = self.connect_limit(datasource)
        assert limit is not None
        driver = url.get_driver_name()
        connect_args: dict[str, Any] = {
            _CONNECT_LIMIT_ARGUMENT[driver]: limit if driver == _REDSHIFT_CONNECTOR else math.ceil(limit),
        }
        if driver == _REDSHIFT_CONNECTOR:
            connect_args["max_prepared_statements"] = 0
        engine = sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args=connect_args,
        ))
        if driver == _REDSHIFT_CONNECTOR:
            sa_event.listen(engine, "connect", _unbounded_reads)
        return engine

    # --- session ------------------------------------------------------------------------------------------------

    def read_only_engine_args(
        self, *, url: URL, datasource: DatasourceConfig, connect_args: Mapping[str, Any],
    ) -> ReadOnlyEngineArgs:
        """psycopg2: every transaction read-only from connection start, keeping the URL's own ``options``."""
        if url.get_driver_name() != _PSYCOPG2:
            return ReadOnlyEngineArgs()
        own = connect_args.get("options") or url.query.get("options")
        if isinstance(own, tuple):
            own = " ".join(own)
        return ReadOnlyEngineArgs(connect_args={"options": " ".join(o for o in (own, _READ_ONLY_OPTION) if o)})

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        """``redshift_connector`` takes no startup options: the session is made read-only before anything else, in
        autocommit, since outside it the driver opens a transaction that the later switch to autocommit leaves open."""
        if type(dbapi_connection).__module__.partition(".")[0] != _PSYCOPG2:
            dbapi_connection.autocommit = True
            _run(dbapi_connection, _READ_ONLY_STATEMENT)

    def apply_session_overrides(self, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        """``schema_name`` as the session's ``search_path``, set in autocommit so no transaction stays open."""
        location = persisted_schema_location(datasource.schema_name, dialect=self, catalog=None)
        if location is None:
            return
        statement = exp.Set(expressions=[exp.SetItem(this=exp.EQ(
            this=exp.var("search_path"), expression=exp.to_identifier(str(location.name), quoted=True)))])
        prior = dbapi_connection.autocommit
        dbapi_connection.autocommit = True
        try:
            _run(dbapi_connection, statement.sql(dialect=self.sqlglot_name))
        except Exception as exc:
            raise refusal(
                datasource, "schema_name", reason=f"schema_name could not be made the search_path: {exc}",
            ) from exc
        finally:
            dbapi_connection.autocommit = prior

    def autocommit_in_force(self, dbapi_connection: Any) -> bool:
        return bool(getattr(dbapi_connection, "autocommit", False))

    def statement_timeout(self, timeout_seconds: int) -> Expression | None:
        return set_statement(name="statement_timeout", value=timeout_seconds * 1000)
