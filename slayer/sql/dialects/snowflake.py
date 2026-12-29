"""SnowflakeDialect: connection-name auth, session overrides, statement timeout, cursor types."""

from __future__ import annotations

import json
import re as _re
from collections.abc import Callable, Sequence
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Optional
from urllib.parse import quote

import sqlalchemy as sa
import sqlalchemy.engine.url as _sa_url

from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import DataType, DatePart, TimeGranularity
from slayer.core.errors import WindowFunctionError
from slayer.core.keys import WindowFrameSpec, WindowKey
from slayer.core.json_path import JsonPath
from slayer.core.regex_pattern import RegexPattern, RegexReplacement
from slayer.sql import connection_policy
from slayer.sql.schema_spelling import read_schema_spelling
from slayer.sql.dialects.schema_names import needs_quotes, persisted_schema_location
from slayer.sql.dialects.base import (
    integer_division,
    BuilderPin, type_preserving_trunc,
    GeneratorPin, escaped_strings, string_escapes, hex_escape,
    ArrayAggOrder, LIST_VALUE, fresh_name, PORTABLE_LIBRARY, IdentifierFolding, NativeFn, TransactionMode, ListRelation, SqlDialect, TextFn, anon, as_text,
    case, either,
    element_lambda, lit, operand_copy, setting, text_try_cast,
    iso_text,
    trimmed_fraction,
    zone_name,
)
from slayer.sql.dialects._ordered_set_split import marked_ranked, ranked_unless_numeric, split_percentile_selects
from slayer.sql.dialects.patterns import POSIX, RegexFlavour
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    ResultColumnType,
    SchemaLocation,
    TableLocation,
    call,
    fetch,
    info_schema_comments_query,
    recover,
    result_column_type_of_name,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig


_ARRAY_TYPE_CODE = 10


def _semi_structured(values: Expression) -> Expression:
    """A structured ``ARRAY(T)`` read as a semi-structured ARRAY (a no-op on one), which the ARRAY functions take."""
    return exp.Cast(this=values.copy(), to=exp.DataType.build("ARRAY"))


def _typed_elements(values: Expression, element: Optional[DataType]) -> Expression:
    """The non-NULL elements as a structured ``ARRAY(T)``, whose elements read as ``T``."""
    kept = anon("ARRAY_COMPACT", _semi_structured(values))
    if element is None or element.is_opaque:
        return kept
    return exp.Cast(this=kept, to=exp.DataType.build(f"ARRAY<{element.kind.value}>"))


def _json_list(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


_TYPEOF_SAMPLE = 20
#: ``TYPEOF`` of a VARIANT element → its SLayer type (absent: opaque).
_TYPEOF_TYPES: dict[str, DataType] = {
    "INTEGER": DataType.INTEGER, "DECIMAL": DataType.FLOAT, "DOUBLE": DataType.FLOAT, "VARCHAR": DataType.STRING,
    "BOOLEAN": DataType.BOOLEAN, "DATE": DataType.DATE, "TIMESTAMP_NTZ": DataType.DATETIME,
    "TIMESTAMP_LTZ": DataType.DATETIME, "TIMESTAMP_TZ": DataType.DATETIME,
}
# ``snowflake.connector.constants.FieldType`` codes → type names; ``FIXED`` (0) is read by precision / scale.
_FIXED = 0
_FIELD_TYPE_NAMES: dict[int, str] = {
    1: "FLOAT", 2: "TEXT", 3: "DATE", 4: "TIMESTAMP", 5: "VARIANT", 6: "TIMESTAMP_LTZ",
    7: "TIMESTAMP_TZ", 8: "TIMESTAMP_NTZ", 9: "OBJECT", 10: "ARRAY", 11: "BINARY", 12: "TIME",
    13: "BOOLEAN", 14: "GEOGRAPHY", 15: "GEOMETRY",
}


#: Ranking, offset and value functions: Snowflake refuses them with no ``ORDER BY``.
_NEEDS_ORDER = frozenset({
    "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead",
    "first_value", "last_value", "nth_value",
})
_VALUE_FUNCTIONS = frozenset({"first_value", "last_value", "nth_value"})
_CURRENT = "current row"
_RUNNING = ("unbounded preceding", _CURRENT)
_WHOLE = ("unbounded preceding", "unbounded following")
#: (function, governing ``RANGE`` bounds) Snowflake refuses whose value is its peer group's.
_PEER_GROUP_FRAMES = frozenset({
    ("last_value", _RUNNING),
    ("first_value", (_CURRENT, "unbounded following")),
    ("nth_value", (_CURRENT, _CURRENT)),
})


def _whole_rows() -> exp.WindowSpec:
    return exp.WindowSpec(kind="ROWS", start="UNBOUNDED", start_side="PRECEDING", end="UNBOUNDED", end_side="FOLLOWING")


def _running_range() -> exp.WindowSpec:
    return exp.WindowSpec(kind="RANGE", start="UNBOUNDED", start_side="PRECEDING", end="CURRENT ROW")


def _peer_group_form(window: exp.Window) -> exp.Window:
    """``f(x) OVER (PARTITION BY P, K ORDER BY K ROWS <whole partition>)``: the value over each row's peers."""
    keys = [o.this.copy() for o in window.args["order"].expressions]
    window.set("partition_by", [*(window.args.get("partition_by") or []), *keys])
    window.set("spec", _whole_rows())
    return window


def _counted_nth_value(window: exp.Window) -> Expression:
    """A running ``NTH_VALUE(x, n)``: the partition's ``n``-th value once the running frame holds ``n`` rows."""
    count = window.copy()
    count.set("this", exp.Count(this=exp.Star()))
    count.set("spec", _running_range())
    window.set("spec", _whole_rows())
    guard = exp.GTE(this=count, expression=window.this.args["offset"].copy())
    return exp.Case(ifs=[exp.If(this=guard, true=window)])


# snowflake-sqlalchemy has no ``connection_name=`` knob, so this sentinel routes via ``creator=``.
_SCHEME = "snowflake://"
_CONNECTION_NAME_PREFIX = f"{_SCHEME}?connection_name="

_CONNECTOR_MODULE = "snowflake.connector"


_SAFE_SNOWFLAKE_IDENT = _re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _validate_unquoted_identifier(*, field: str, value: str) -> str:
    """Reject values unsafe to emit unquoted in ``USE ...`` statements.

    Unquoted so Snowflake case-folding applies (``compute_wh`` matches ``COMPUTE_WH``).
    """
    if not _SAFE_SNOWFLAKE_IDENT.match(value):
        raise ValueError(
            f"Invalid Snowflake identifier for DatasourceConfig.{field}: "
            f"{value!r}. Only letters, digits, underscores, and '$' are allowed; "
            f"the first character must be a letter or underscore. (If you have "
            f"a quoted/mixed-case Snowflake object, create the datasource with "
            f"the uppercase or canonical form.)"
        )
    return value


def _use_identifier(name: str, *, dialect: SqlDialect) -> exp.Identifier:
    """A live name for ``USE``, quoted only where it needs quotes to read back as itself."""
    return exp.Identifier(this=str(name), quoted=needs_quotes(name, dialect=dialect))


def _schema_target(location: SchemaLocation, *, dialect: SqlDialect) -> exp.Table:
    """``USE SCHEMA``'s target for the persisted ``schema_name``'s location."""
    return exp.Table(this=_use_identifier(location.name, dialect=dialect),
                     db=_use_identifier(location.catalog, dialect=dialect) if location.catalog else None)


def _plain_schema(spelling: str | None) -> str | None:
    """A persisted ``schema_name`` safe in the connection URL (one plain unquoted name), else ``None``."""
    parts = read_schema_spelling(spelling) if spelling else None
    if parts is None or len(parts) != 1 or parts[0].quoted or not _SAFE_SNOWFLAKE_IDENT.match(parts[0].text):
        return None
    return parts[0].text


def _is_connection_name_sentinel(connection_string: str) -> bool:
    """True iff the URL is the sentinel with ``connection_name`` as its only non-empty param."""
    if not connection_string.startswith(_SCHEME):
        return False
    try:
        url = _sa_url.make_url(connection_string)
    except sa.exc.ArgumentError:
        return False
    name = url.query.get("connection_name")
    if not name:
        return False
    extra = {k for k, v in url.query.items() if k != "connection_name" and v != ""}
    return not extra


def _extract_connection_name(connection_string: str) -> str:
    """Parse ``connection_name=`` from the sentinel URL (``make_url`` already URL-decodes it)."""
    try:
        url = _sa_url.make_url(connection_string)
    except sa.exc.ArgumentError as exc:
        raise ValueError(
            f"Could not parse Snowflake sentinel URL: {connection_string!r}"
        ) from exc
    name = url.query.get("connection_name")
    if not name:
        raise ValueError(
            f"Snowflake URL is missing the 'connection_name' query parameter: "
            f"{connection_string!r}"
        )
    return name


def _parameters(case_insensitive: bool) -> Expression:
    """Match parameters: case as asked, ``.`` across newlines."""
    return lit("is" if case_insensitive else "cs")


def _snowflake_path(path: JsonPath) -> str:
    """``GET_PATH`` syntax: no ``$``; a key that is not a plain identifier in double quotes."""
    out = []
    for i, step in enumerate(path.steps):
        if isinstance(step, int):
            out.append(f"[{step}]")
        else:
            plain = _SAFE_SNOWFLAKE_IDENT.match(step) is not None and "$" not in step
            key = step if plain else f'"{step}"'
            out.append(key if i == 0 else f".{key}")
    return "".join(out)


class SnowflakeDialect(SqlDialect):
    """Snowflake dialect."""
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.IntDiv: integer_division(cast_rounds=True),
        exp.Literal: escaped_strings(string_escapes(letters="btnfr", numeric=hex_escape))}
    builder_pins: ClassVar[dict[str, BuilderPin]] = dict.fromkeys(("DATE_TRUNC", "TRUNC", "TRUNCATE"),
                                                                  type_preserving_trunc())
    greatest_date_sql: ClassVar[str] = "DATE '5881580-07-11'"
    greatest_timestamp_sql: ClassVar[str] = "CAST('5881580-07-11 23:59:59.999999999' AS TIMESTAMP_NTZ)"
    greatest_timestamp_tz_sql: ClassVar[Optional[str]] = "CAST('5881580-07-11 23:59:59.999999999' AS TIMESTAMP_TZ)"
    native_asof: ClassVar[Optional[Literal["join_type", "match_condition"]]] = "match_condition"
    enforces_unique_keys: ClassVar[bool] = False
    windowed_holistic: ClassVar[frozenset[str]] = frozenset({"count_distinct", "median", "percentile_cont"})

    sqlglot_name: str = "snowflake"
    aliased_integer_types: ClassVar[frozenset[DType]] = frozenset({
        exp.DataType.Type.TINYINT, exp.DataType.Type.SMALLINT, exp.DataType.Type.INT, exp.DataType.Type.BIGINT,
    })
    array_cast_types: ClassVar[bool] = True
    ilike_native: ClassVar[bool] = True
    identifier_folding: ClassVar[IdentifierFolding] = "upper"
    unquoted_name: ClassVar[_re.Pattern[str] | None] = _SAFE_SNOWFLAKE_IDENT
    # INFORMATION_SCHEMA has no KEY_COLUMN_USAGE.
    primary_key_inspector_only: bool = True
    ds_type_aliases: frozenset[str] = frozenset({"snowflake"})
    tier1: ClassVar[bool] = True
    # Its SQLAlchemy dialect sends ROLLBACK / COMMIT even in autocommit.
    transaction_mode: ClassVar[TransactionMode] = "dialect_autocommit"
    sa_backend_names: frozenset[str] = frozenset({"snowflake"})
    explain_prefix: str | None = "EXPLAIN USING JSON"
    log10_native: bool = False
    log2_native: bool = False
    max_identifier_bytes: int | None = 255
    approx_count_distinct_native: bool = True
    approx_percentile_native: bool = True
    row_number_needs_order: bool = True
    url_scheme: str | None = "snowflake"
    install_extra: str | None = "snowflake"

    def finish_window(self, key: WindowKey, window: exp.Window, *, frame: Optional[WindowFrameSpec]) -> Expression:
        """``MEDIAN`` / ``PERCENTILE_CONT`` take only ``PARTITION BY``; a window Snowflake demands an order for orders
        by ``NULL``; a value function under a ``RANGE`` frame Snowflake refuses is rewritten exactly, or refused."""
        if key.function in ("median", "percentile_cont") and (key.order or key.frame is not None):
            raise WindowFunctionError(
                summary=f"{key.function.upper()} under OVER on Snowflake takes only PARTITION BY, not ORDER BY or a "
                f"frame.",
                suggestion="Drop the ORDER BY and frame, or run the query on a database that windows it.",
            )
        if window.args.get("order") is None and (key.function in _NEEDS_ORDER or window.args.get("spec") is not None):
            window.set("order", exp.Order(expressions=[exp.Ordered(this=exp.Null())]))
        if frame is None or frame.unit != "range" or key.function not in _VALUE_FUNCTIONS:
            return window
        bounds = (frame.start[0], frame.end[0] if frame.end is not None else _CURRENT)
        if (key.function, bounds) in _PEER_GROUP_FRAMES:
            return _peer_group_form(window)
        if key.function != "nth_value" or bounds == _WHOLE:
            return window
        if bounds == _RUNNING:
            return _counted_nth_value(window)
        raise WindowFunctionError(
            summary=f"NTH_VALUE over the frame {window.args['spec'].sql(dialect='snowflake')} cannot run on Snowflake, "
            f"which refuses NTH_VALUE under a RANGE frame other than the whole partition.",
            suggestion="Use a ROWS frame, or a RANGE frame over the whole partition.",
        )

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``CONVERT_TIMEZONE(S, Q, v)``; an instant: ``CONVERT_TIMEZONE(Q, v)::TIMESTAMP_NTZ``."""
        if source is not None:
            return exp.ConvertTimezone(source_tz=zone_name(source), target_tz=zone_name(target), timestamp=value)
        converted = exp.ConvertTimezone(target_tz=zone_name(target), timestamp=value)
        return exp.Cast(this=converted, to=exp.DataType.build("TIMESTAMP_NTZ", dialect="snowflake"))

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=exp.Literal.string(f"{iso_text(value)}+00:00"),
                        to=exp.DataType.build("TIMESTAMP_TZ", dialect="snowflake"))

    def reflect_name_equality(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> NameEquality:
        """Full case folding where the session's ``QUOTED_IDENTIFIERS_IGNORE_CASE`` is on, read by its effect: a
        quoted ``"q"`` then names column ``Q``."""
        probe = exp.select(exp.JSONKeys(this=exp.StarMap(this=exp.Star()))).from_(exp.Subquery(
            this=exp.select(exp.alias_(exp.Literal.number(1), exp.to_identifier("q", quoted=True)))))
        rows = fetch(connection, probe, dialect=self.sqlglot_name)
        keys = rows[0][0] if rows else None
        if isinstance(keys, str):
            keys = json.loads(keys)
        return NameEquality.uniform("fold") if keys == ["Q"] else NameEquality()

    def current_catalog_sql(self) -> str | None:
        return "SELECT CURRENT_DATABASE()"

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:
        """The session's current schema, read live: the Inspector's is cached before ``USE SCHEMA`` applies."""
        if connection is not None:
            try:
                row = connection.exec_driver_sql("SELECT CURRENT_SCHEMA()").fetchone()
            except Exception:  # noqa: BLE001 — the Inspector's reading below
                recover(connection)
            else:
                if row and isinstance(row[0], str) and row[0]:
                    return connection.dialect.normalize_name(row[0])
        return super().reflect_default_schema(connection=connection, inspector=inspector)

    def inspector_schema(self, location: SchemaLocation | None) -> str | None:
        """A dotted name double-quoted, exact case (SQLAlchemy folds only a plain name): the Inspector splits it
        otherwise, a ``quoted_name`` too."""
        if location is None or "." not in location.name:
            return super().inspector_schema(location)
        quoted = '"' + str(location.name).replace('"', '""') + '"'
        return quoted if location.catalog is None else f"{location.catalog}.{quoted}"

    def naive_timestamp_type(self) -> exp.DataType:
        """``TIMESTAMP_NTZ``: a bare ``TIMESTAMP`` follows the session's ``TIMESTAMP_TYPE_MAPPING``."""
        return exp.DataType.build("TIMESTAMPNTZ")

    def build_percentile_disc(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType],
    ) -> Expression:
        """Native over a number; ranked otherwise (Snowflake's ``PERCENTILE_DISC`` orders numbers only)."""
        node = super().build_percentile_disc(p=p, col_expr=col_expr, input_type=input_type)
        return ranked_unless_numeric(node, input_type=input_type) if isinstance(node, exp.WithinGroup) else node

    def rewrite_statement(self, statement: Expression) -> Expression:
        """A ``PERCENTILE_DISC`` over a non-number is ranked in a subquery."""
        return split_percentile_selects(statement.copy(), columns=marked_ranked)

    def column_comments_query(self, location: TableLocation) -> exp.Select:
        return info_schema_comments_query(
            comment_column="comment", default_schema=call("CURRENT_SCHEMA"), location=location,
        )

    _EXTRACT_FIELDS: ClassVar[dict[DatePart, str]] = {
        **SqlDialect._EXTRACT_FIELDS,
        DatePart.ISO_YEAR: "YEAROFWEEKISO", DatePart.WEEK: "WEEKISO",
        DatePart.DAY_OF_WEEK: "DAYOFWEEKISO", DatePart.DAY_OF_YEAR: "DAYOFYEAR",
    }
    _SUBSECOND_FIELD: ClassVar[tuple[str, int]] = ("NANOSECOND", 1_000_000)
    regex_flavour: ClassVar[Optional[RegexFlavour]] = POSIX
    json_db_types: ClassVar[frozenset[str]] = frozenset({"VARIANT", "OBJECT", "ARRAY"})
    database_name: ClassVar[str] = "Snowflake"
    array_agg_drops_nulls: ClassVar[bool] = True
    system_schemas: ClassVar[frozenset[str]] = frozenset({"INFORMATION_SCHEMA"})
    native_lists: ClassVar[bool] = True
    untyped_list_types: ClassVar[frozenset[str]] = frozenset({"ARRAY"})
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    time_of_day_parts: ClassVar[bool] = True
    # A bare ``TIME`` is ``TIME(9)`` here.
    time_of_day_precision: ClassVar[Optional[int]] = 6

    def build_time_text(self, value: Expression) -> Expression:
        """A fixed format: a plain cast follows the session's ``TIME_OUTPUT_FORMAT``."""
        return trimmed_fraction(anon("TO_CHAR", value, lit("HH24:MI:SS.FF6")))
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "REPEAT", "LPAD", "RPAD", "REVERSE", "CHR", "SPLIT_PART", "PI", "CBRT", "GREATEST", "LEAST",
    })
    extremum_propagates_null: ClassVar[bool] = True

    def result_readers(
        self, description: Sequence[Any], *, column_types: Sequence[str] = (),  # NOSONAR(S1172) — unread here
    ) -> dict[int, Callable[[Any], Any]]:
        """The connector returns an ARRAY (type code 10) as JSON text."""
        return {i: _json_list for i, d in enumerate(description) if d[1] == _ARRAY_TYPE_CODE}

    def list_element_types_query(self, *, table: exp.Table, column: exp.Identifier) -> Optional[exp.Select]:
        """The distinct ``TYPEOF`` of an untyped ARRAY's elements, a few rows."""
        alias = fresh_name("f", table, column)
        flattened = exp.TableFromRows(
            this=exp.Explode(this=exp.Kwarg(this=exp.var("INPUT"), expression=exp.column(column.copy()))),
            alias=exp.TableAlias(this=exp.to_identifier(alias)),
        )
        kind = anon("TYPEOF", exp.column(LIST_VALUE, table=alias))
        return exp.select(kind).distinct().from_(table.copy()).join(
            exp.Lateral(this=flattened.this, alias=flattened.args["alias"]), join_type="CROSS",
        ).limit(_TYPEOF_SAMPLE)

    def list_element_type(self, names: Sequence[Any]) -> DataType:
        """One scalar family maps to its type, mixed scalars to TEXT; objects, nested arrays or no elements are
        UNKNOWN."""
        kinds = {_TYPEOF_TYPES.get(str(n).upper(), DataType.OPAQUE) for n in names if str(n).upper() != "NULL_VALUE"}
        if not kinds or DataType.OPAQUE in kinds:
            return DataType.OPAQUE
        if kinds <= {DataType.INTEGER, DataType.FLOAT}:
            return DataType.FLOAT if DataType.FLOAT in kinds else DataType.INTEGER
        return kinds.pop() if len(kinds) == 1 else DataType.STRING

    def list_length(self, values: Expression) -> Expression:
        return anon("ARRAY_SIZE", values)

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        return anon("ARRAY_SORT", anon("ARRAY_DISTINCT", anon("ARRAY_COMPACT", _semi_structured(values))))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        found = exp.Cast(this=operand_copy(value), to=exp.DataType.build("VARIANT"))
        return anon("ARRAY_CONTAINS", found, _semi_structured(values))

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return anon("ARRAYS_OVERLAP", anon("ARRAY_COMPACT", _semi_structured(values)),
                    anon("ARRAY_COMPACT", _semi_structured(other)))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        wanted = anon("ARRAY_DISTINCT", anon("ARRAY_COMPACT", _semi_structured(other)))
        missing = anon("ARRAY_EXCEPT", wanted, _semi_structured(values))
        return exp.EQ(this=anon("ARRAY_SIZE", missing), expression=lit(0))

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], leading: bool,
        positioned: bool = False,  # NOSONAR(S1172) — FLATTEN always exposes INDEX
    ) -> ListRelation:
        """``FLATTEN`` of the list cast to ``ARRAY(T)``, so ``value`` is typed; no correlated subquery reads it."""
        rows = exp.Explode(this=exp.Kwarg(this=exp.var("INPUT"), expression=_typed_elements(values, element)))
        return ListRelation(relation=exp.TableFromRows(this=rows, alias=exp.TableAlias(this=alias.copy())))

    def read_list_position(self, column: Expression) -> Expression:
        """FLATTEN's own ``INDEX``."""
        if isinstance(column, exp.Column):
            return exp.Column(this=exp.to_identifier("INDEX"), table=column.args.get("table"))
        return column

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """``FILTER(values, e -> predicate(e))`` is non-empty: Snowflake rejects a correlated subquery over FLATTEN."""
        matched = anon("FILTER", _typed_elements(values, element), element_lambda(predicate, alias=alias))
        found = exp.GT(this=anon("ARRAY_SIZE", matched), expression=lit(0))
        return exp.Coalesce(this=found, expressions=[exp.false()])

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        """Skips NULLs and returns ``[]`` over none."""
        order = self.distinct_sorted(value)
        return exp.WithinGroup(this=exp.ArrayAgg(this=order.this), expression=exp.Order(expressions=order.expressions))

    def build_array_agg(
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        """A NULL input as a JSON null (``ARRAY_AGG`` drops a SQL NULL), a masked-out row as a SQL NULL (dropped), and
        NULL when no row passes. A DISTINCT orders by its whole argument, as Snowflake requires, where a JSON null
        sorts last ascending and first descending; another placement moves it."""
        json_null = anon("PARSE_JSON", lit("null"))
        kept = exp.Coalesce(this=anon("TO_VARIANT", value.copy()), expressions=[json_null.copy()])
        element_value = kept if mask is None else case((mask.copy(), kept))
        this: Expression = exp.Distinct(expressions=[element_value]) if distinct else element_value
        aggregate: Expression = exp.ArrayAgg(this=this)
        if order:
            keys = [order[0].model_copy(update={"value": element_value})] if distinct else list(order)
            aggregate = exp.WithinGroup(this=aggregate,
                                        expression=exp.Order(expressions=[self.array_agg_ordered(k) for k in keys]))
            if distinct and order[0].nulls_first != order[0].descending:
                compact = anon("ARRAY_COMPACT", aggregate.copy())
                moved = anon("ARRAY_PREPEND" if order[0].nulls_first else "ARRAY_APPEND", compact, json_null.copy())
                holds_null = exp.GT(this=anon("ARRAY_SIZE", aggregate.copy()), expression=anon("ARRAY_SIZE", compact.copy()))
                aggregate = anon("IFF", holds_null, moved, aggregate)
        rows = exp.Count(this=exp.Star()) if mask is None else anon("COUNT_IF", mask.copy())
        # COUNT_IF over no rows is NULL, never 0: only a positive count keeps the aggregate.
        return anon("IFF", exp.GT(this=rows, expression=lit(0)), aggregate, exp.Null())

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        if fn == "concat_ws":
            return anon("ARRAY_TO_STRING", anon("ARRAY_CONSTRUCT_COMPACT", *args[1:]), args[0])
        return super().build_text_call(fn, args)

    def first_code_point(self, s: Expression) -> Expression:
        return case((exp.EQ(this=s.copy(), expression=lit("")), lit(0)), default=anon("UNICODE", s))

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """A digits-only string is no time point (Snowflake would read it as epoch seconds)."""
        converted = text_try_cast(value, to)
        if to.this not in exp.DataType.TEMPORAL_TYPES:
            return converted
        digits = anon("REGEXP_LIKE", anon("TRIM", as_text(value)), lit("[+-]?[0-9]+"))
        return case((digits, exp.Null()), default=converted)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,
    ) -> Optional[Expression]:
        """A FLOAT takes the exact-tie form: ``ROUND`` overflows near the maximum and is NaN past ±308 digits."""
        return self.exact_tie_round(value, digits) if floating else None

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        """``REGEXP_LIKE`` matches the whole string here; ``REGEXP_INSTR`` finds a partial match."""
        position = anon("REGEXP_INSTR", value, self.regex_text(pattern), lit(1), lit(1), lit(0),
                        _parameters(case_insensitive))
        return exp.GT(this=position, expression=lit(0))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        if group == 0:
            return anon("REGEXP_SUBSTR", value, self.regex_text(pattern), lit(1), lit(1), _parameters(False))
        extracted = anon("REGEXP_SUBSTR", value, self.regex_text(pattern), lit(1), lit(1), lit("cse"), lit(group))
        return self.skipped_group_empty(value, pattern, group, extracted)

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern), self.replacement_text(replacement), lit(1),
                    lit(0), _parameters(case_insensitive))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_COUNT", value, self.regex_text(pattern), lit(1), _parameters(case_insensitive))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        """``GET_PATH`` on the VARIANT (text parsed with ``TRY_PARSE_JSON``); objects, arrays and null are NULL."""
        document = value.copy() if native else anon("TRY_PARSE_JSON", anon("TO_VARCHAR", value))
        found = anon("GET_PATH", document, lit(_snowflake_path(path)))
        not_scalar = either(anon("IS_OBJECT", found), anon("IS_ARRAY", found.copy()), anon("IS_NULL_VALUE", found.copy()))
        return case((not_scalar, exp.Null()), default=anon("TO_VARCHAR", found.copy()))

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        document = value.copy() if native else anon("TRY_PARSE_JSON", anon("TO_VARCHAR", value))
        found = anon("GET_PATH", document, lit(_snowflake_path(path)))
        return case((either(anon("IS_DOUBLE", found), anon("IS_DECIMAL", found.copy())), anon("TO_DOUBLE", found.copy())))

    def epoch_part(self, expr: Expression) -> Expression:
        """``EPOCH_MICROSECOND`` of the wall clock, in seconds."""
        micro = exp.Anonymous(this="DATE_PART", expressions=[exp.var("EPOCH_MICROSECOND"), expr])
        return exp.Div(this=micro, expression=exp.Literal.number("1000000.0"))

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        """No interval type: ``DATEDIFF`` of second-aligned timestamps is exact."""
        return exp.Anonymous(this="DATEDIFF", expressions=[exp.var("SECOND"), start, end])

    def natural_div(self, value: Expression, *, divisor: Expression) -> Expression:
        """``FLOOR``: an integer ``CAST`` rounds here."""
        return exp.Floor(this=exp.Div(this=value, expression=divisor))

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        generator = exp.Anonymous(this="GENERATOR", expressions=[
            exp.Kwarg(this=exp.var("ROWCOUNT"), expression=exp.Literal.number(size)),
        ])
        row = exp.Window(
            this=exp.RowNumber(),
            order=exp.Order(expressions=[exp.Ordered(this=exp.Anonymous(this="SEQ4", expressions=[]))]),
        )
        return exp.select(exp.Sub(this=row, expression=exp.Literal.number(1)).as_("i")).from_(
            exp.Table(this=exp.Anonymous(this="TABLE", expressions=[generator])),
        )

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``DATEADD`` clamps at month-end, keeps a DATE a DATE for day-or-coarser units."""
        word = "WEEK" if unit is TimeGranularity.WEEK_SUNDAY else unit.value.upper()
        return exp.Anonymous(this="DATEADD", expressions=[exp.var(word), count.copy(), expr.copy()])

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        """Sentinel URL when ``connection_name`` is set, else a snowflake-sqlalchemy URL."""
        if datasource.connection_name:
            return f"{_CONNECTION_NAME_PREFIX}{quote(datasource.connection_name, safe='')}"
        if not datasource.host:
            raise ValueError(
                "Snowflake DatasourceConfig requires either 'connection_name' "
                "(profile from ~/.snowflake/connections.toml) or inline credentials. "
                "Set 'host' to the Snowflake account identifier (e.g. 'jp13593' or "
                "'xy12345.us-east-1'), plus username/password — and optionally "
                "database/schema_name/warehouse/role."
            )
        URL = import_driver("snowflake.sqlalchemy", datasource=datasource, dialect=self).URL
        kwargs: dict[str, str] = {"account": datasource.host}
        if datasource.username:
            kwargs["user"] = datasource.username
        if datasource.password:
            kwargs["password"] = datasource.password
        if datasource.database:
            kwargs["database"] = datasource.database
        if schema := _plain_schema(datasource.schema_name):
            kwargs["schema"] = schema
        if datasource.warehouse:
            kwargs["warehouse"] = datasource.warehouse
        if datasource.role:
            kwargs["role"] = datasource.role
        return str(URL(**kwargs))

    def build_engine(
        self,
        datasource: DatasourceConfig,
        *,
        connection_string: str,
    ) -> sa.Engine | None:
        """Route the sentinel URL through ``creator=``; None for the default engine path."""
        if connection_string.startswith(_SCHEME):
            try:
                parsed = _sa_url.make_url(connection_string)
            except sa.exc.ArgumentError:
                parsed = None
            if parsed is not None and parsed.query.get("connection_name"):
                extras = {
                    k for k, v in parsed.query.items()
                    if k != "connection_name" and v
                }
                if extras:
                    raise ValueError(
                        f"Snowflake sentinel URL must contain only the "
                        f"``connection_name`` query parameter — extra params "
                        f"{sorted(extras)!r} would be silently dropped by the "
                        f"snowflake-connector bridge. Set ``warehouse`` / "
                        f"``role`` / ``database`` / ``schema_name`` on the "
                        f"typed ``DatasourceConfig`` fields instead — those "
                        f"fire via ``apply_session_overrides`` once per "
                        f"new connection."
                    )
        if not _is_connection_name_sentinel(connection_string):
            return None
        name = _extract_connection_name(connection_string)

        def _create_snowflake_connection():
            sf = import_driver(_CONNECTOR_MODULE, datasource=datasource, dialect=self)
            return sf.connect(connection_name=name)

        return sa.create_engine(_SCHEME, **connection_policy.engine_kwargs(
            url=_SCHEME, dialect=self, datasource=datasource, creator=_create_snowflake_connection,
        ))

    def deferred_driver_modules(self, connection_string: str) -> tuple[str, ...]:
        """The sentinel's connector is imported only by the connect-time ``creator``."""
        return (_CONNECTOR_MODULE,) if _is_connection_name_sentinel(connection_string) else ()

    def apply_session_overrides(
        self,
        dbapi_connection: Any,
        datasource: DatasourceConfig,
    ) -> None:
        """Issue ``USE ROLE / WAREHOUSE / DATABASE / SCHEMA`` on a fresh DBAPI connection."""
        if not any((
            datasource.warehouse,
            datasource.role,
            datasource.database,
            datasource.schema_name,
        )):
            return
        warehouse = (
            _validate_unquoted_identifier(field="warehouse", value=datasource.warehouse)
            if datasource.warehouse else None
        )
        role = (
            _validate_unquoted_identifier(field="role", value=datasource.role)
            if datasource.role else None
        )
        database = (
            _validate_unquoted_identifier(field="database", value=datasource.database)
            if datasource.database else None
        )
        cur = dbapi_connection.cursor()
        try:
            # Role first: it gates warehouse access; database before schema for bare names.
            uses = [
                (kind, exp.Table(this=exp.Identifier(this=name, quoted=False)))
                for kind, name in (("ROLE", role), ("WAREHOUSE", warehouse), ("DATABASE", database)) if name
            ]
            location = persisted_schema_location(datasource.schema_name, dialect=self, catalog=datasource.database)
            if location is not None:
                uses.append(("SCHEMA", _schema_target(location, dialect=self)))
            for kind, target in uses:
                cur.execute(exp.Use(kind=exp.Var(this=kind), this=target).sql(dialect="snowflake"))
        finally:
            cur.close()

    def autocommit_in_force(self, dbapi_connection: Any) -> bool:
        """The connector tracks the session's AUTOCOMMIT parameter as the server reports it."""
        return bool(getattr(dbapi_connection, "_session_parameters", {}).get("AUTOCOMMIT"))

    def statement_timeout(self, timeout_seconds: int) -> Expression | None:
        """Session-wide ``STATEMENT_TIMEOUT_IN_SECONDS``."""
        return exp.Alter(kind="SESSION", actions=[exp.AlterSession(
            expressions=[setting(name="STATEMENT_TIMEOUT_IN_SECONDS", value=timeout_seconds)])])

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        """A connector ``FieldType`` code; ``FIXED`` is INT at scale 0, DOUBLE otherwise; ``None`` if unknown."""
        code, precision, scale = description_row[1], description_row[4], description_row[5]
        if code == _FIXED:
            known = precision is not None and scale is not None
            return ResultColumnType(
                type=DataType.INTEGER if scale == 0 else DataType.FLOAT,
                db_type=f"NUMBER({precision},{scale})" if known else "NUMBER",
            )
        name = _FIELD_TYPE_NAMES.get(code) if isinstance(code, int) else None
        return None if name is None else result_column_type_of_name(name)
