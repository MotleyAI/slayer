"""TsqlDialect (SQL Server 2022+).

Dotted aliases are mangled to ``[a___b]``: T-SQL's ``ORDER BY`` resolves ``[a.b]``
against the FROM scope, not the SELECT list.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Iterable, Sequence
from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Optional

from sqlalchemy.engine.url import URL
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import DataType, DatePart, SUB_DAY_GRANULARITIES, TimeGranularity, TypeKind
from slayer.core.granularity import bucket_type
from slayer.core.json_path import JsonPath, json_path_text
from slayer.core.keys import (
    ArithmeticKey, LiteralKey, ScalarCallKey, StarKey, ValueKey, WindowFrameSpec, WindowKey,
)
from slayer.core.refs import key_display
from slayer.core.regex_pattern import RegexPattern, RegexReplacement
from slayer.core.errors import TimeZoneError, WindowFunctionError
from slayer.sql.dialects._windows_zones import WINDOWS_ZONES
from slayer.sql.dialects.base import (
    AngleFn,
    PORTABLE_LIBRARY,
    NativeFn,
    TransactionMode,
    REGEX_LIBRARY,
    DottedAliasManglingMixin,
    ExtremumFn,
    ServerProfile,
    SqlDialect,
    TextFn,
    anon,
    any_null,
    case,
    either,
    is_not_null,
    is_null,
    lit,
    operand_copy,
    pad_fill,
    text_try_cast,
    StatAgg1Name,
    StatAgg2Name,
    _build_covar_decomposition,
    iso_text,
)
from slayer.sql.dialects._ordered_set_split import (
    Columns,
    PercentileColumns,
    complement_fraction,
    marked_ranked,
    ranked_unless_numeric,
    split_percentile_selects,
)
from slayer.sql.dialects.patterns import RE2, RegexFlavour
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    LevelEquality,
    NameEquality,
    ResultColumnType,
    SchemaLocation,
    call,
    col,
    fetch,
    info_schema_type,
    relation,
    result_column_type_of_name,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

#: SQL Server major versions: 16 = 2022 (``GREATEST`` / ``LEAST``, ``JSON_PATH_EXISTS``), 17 = 2025 (regex).
_SQL_SERVER_2022 = (16, 0, 0)
_SQL_SERVER_2025 = (17, 0, 0)
_GATED_FUNCTIONS = REGEX_LIBRARY | {"greatest", "least", "json_value"}
_HIGH_SURROGATES = (55296, 56319)
#: ``COLLATIONPROPERTY(…, 'ComparisonStyle')`` bits; kana type and width are compared exactly.
_IGNORE_CASE, _IGNORE_ACCENTS = 1, 2


def _comparison_style(collation: Expression) -> Expression:
    """``CAST(COLLATIONPROPERTY(CAST(<collation> AS NVARCHAR(128)), 'ComparisonStyle') AS INT)`` (drivers cannot
    fetch its ``sql_variant``)."""
    style = call("COLLATIONPROPERTY", exp.cast(collation, exp.DataType.build("NVARCHAR(128)", dialect="tsql")),
                 exp.Literal.string("ComparisonStyle"))
    return exp.cast(style, exp.DataType.build("INT", dialect="tsql"))


def _catalog_collation() -> Expression:
    """The current database's metadata collation: a contained database's own catalog collation, else its collation."""
    own = exp.Subquery(this=exp.select(col("catalog_collation_type_desc"))
                       .from_(relation("databases", db="sys"))
                       .where(exp.EQ(this=col("database_id"), expression=call("DB_ID"))))
    return exp.Coalesce(this=exp.Nullif(this=own, expression=exp.Literal.string("DATABASE_DEFAULT")),
                        expressions=[call("DATABASEPROPERTYEX", call("DB_NAME"), exp.Literal.string("Collation"))])


def _level_of_style(style: Any) -> LevelEquality:
    if style is None:
        return LevelEquality()
    bits = int(style)
    return LevelEquality(rule="fold" if bits & _IGNORE_CASE else "exact", ignore_accents=bool(bits & _IGNORE_ACCENTS))
_NVARCHAR_MAX = exp.DataType.build("NVARCHAR(MAX)", dialect="tsql")
#: Matching compares binary; counting needs a supplementary-character (``_SC``) collation, which no binary one is.
_BINARY = "Latin1_General_100_BIN2"
_CODE_POINTS = "Latin1_General_100_CS_AS_SC"


# sqlglot's tsql transpiler emits names (VAR_SAMP, VARIANCE_POP) T-SQL lacks.
_TSQL_STAT_NAMES: dict[str, str] = {
    "stddev_samp": "STDEV",
    "stddev_pop": "STDEVP",
    "var_samp": "VAR",
    "var_pop": "VARP",
}


# ``timestamp`` is rowversion here, not a temporal type.
_TYPE_NAME_OVERRIDES = {"TIMESTAMP": DataType.STRING}

# ``sp_describe_first_result_set``'s "metadata could not be determined" errors.
_UNDESCRIBABLE_ERRORS = range(11500, 11542)
_NATIVE_ERROR_RE = re.compile(r"\((\d+)\)\s*\(SQL\w*\)")

# pyodbc ``type_code`` Python types → SLayer types; ``Decimal`` is read by scale.
_PYTHON_TYPES: tuple[tuple[type, DataType], ...] = (
    (bool, DataType.BOOLEAN),
    (int, DataType.INTEGER),
    (float, DataType.FLOAT),
    (dt.datetime, DataType.DATETIME),
    (dt.date, DataType.DATE),
    (dt.time, info_schema_type("TIME")[0]),
)


# ODBC SQL type codes → (name, SLayer type).
_ODBC_SQL_TYPES: dict[int, tuple[str, DataType]] = {
    4: ("SQL_INTEGER", DataType.INTEGER), 5: ("SQL_SMALLINT", DataType.INTEGER), -6: ("SQL_TINYINT", DataType.INTEGER),
    -5: ("SQL_BIGINT", DataType.INTEGER), 2: ("SQL_NUMERIC", DataType.FLOAT), 3: ("SQL_DECIMAL", DataType.FLOAT),
    6: ("SQL_FLOAT", DataType.FLOAT), 7: ("SQL_REAL", DataType.FLOAT), 8: ("SQL_DOUBLE", DataType.FLOAT),
    1: ("SQL_CHAR", DataType.STRING), 12: ("SQL_VARCHAR", DataType.STRING), -1: ("SQL_LONGVARCHAR", DataType.STRING),
    -8: ("SQL_WCHAR", DataType.STRING), -9: ("SQL_WVARCHAR", DataType.STRING), -10: ("SQL_WLONGVARCHAR", DataType.STRING),
    -152: ("SQL_SS_XML", DataType.OPAQUE), -11: ("SQL_GUID", DataType.STRING), -7: ("SQL_BIT", DataType.BOOLEAN),
    -2: ("SQL_BINARY", DataType.STRING), -3: ("SQL_VARBINARY", DataType.STRING), -4: ("SQL_LONGVARBINARY", DataType.STRING),
    91: ("SQL_TYPE_DATE", DataType.DATE), 92: ("SQL_TYPE_TIME", DataType.DATETIME),
    93: ("SQL_TYPE_TIMESTAMP", DataType.DATETIME), -154: ("SQL_SS_TIME2", DataType.DATETIME),
    -155: ("SQL_SS_TIMESTAMPOFFSET", DataType.DATETIME),
}


# Caveat: a single-bracketed word-only path like ``[schema.tbl]`` as the last part (not a qualifier) false-positive mangles.
_TSQL_DOTTED_ALIAS_RE = re.compile(r"\[(\w+(?:\.\w+)+)\]", re.ASCII)


_DATEPART_UNITS = {
    DatePart.YEAR: "YEAR", DatePart.QUARTER: "QUARTER", DatePart.MONTH: "MONTH",
    DatePart.WEEK: "ISO_WEEK", DatePart.DAY: "DAY", DatePart.DAY_OF_YEAR: "DAYOFYEAR",
    DatePart.HOUR: "HOUR", DatePart.MINUTE: "MINUTE", DatePart.SECOND: "SECOND",
}
_DATEADD_UNITS = {
    TimeGranularity.SECOND: "SECOND", TimeGranularity.MINUTE: "MINUTE", TimeGranularity.HOUR: "HOUR",
    TimeGranularity.DAY: "DAY", TimeGranularity.WEEK: "WEEK", TimeGranularity.WEEK_SUNDAY: "WEEK",
    TimeGranularity.MONTH: "MONTH", TimeGranularity.QUARTER: "QUARTER", TimeGranularity.YEAR: "YEAR",
}


def _datepart(unit: str, expr: Expression) -> Expression:
    return exp.Anonymous(this="DATEPART", expressions=[exp.var(unit), expr])


def _dateadd(unit: str, count: Expression, expr: Expression) -> Expression:
    return exp.Anonymous(this="DATEADD", expressions=[exp.var(unit), count, expr])


def _collated(value: Expression, collation: str) -> Expression:
    """``value COLLATE collation``, replacing a collation it already carries; COLLATE binds tighter than any operator."""
    inner = value.this if isinstance(value, exp.Collate) else value
    operand = inner.copy() if isinstance(inner, (exp.Column, exp.Literal, exp.Paren)) else exp.Paren(this=inner.copy())
    return exp.Collate(this=operand, expression=exp.var(collation))


def _units(text: Expression) -> Expression:
    """The UTF-16 units of an ``NVARCHAR`` value, trailing spaces counted."""
    return exp.Div(this=anon("DATALENGTH", text), expression=lit(2), typed=True)


def _nth_field(text: Expression, sep: Expression, n: int) -> Expression:
    """Field ``n`` (≥ 1) of ``text``, which has at least ``n`` fields; ``SUBSTRING`` stays unit-counted."""
    start: Expression = lit(1)
    for _ in range(n - 1):
        start = exp.Add(this=anon("CHARINDEX", sep, text, start), expression=_units(sep))
    rest = anon("SUBSTRING", text, start, anon("DATALENGTH", text))
    end = anon("CHARINDEX", sep, anon("CONCAT", rest, sep))
    return anon("SUBSTRING", rest, lit(1), exp.Sub(this=end, expression=lit(1)))


def _negative_literal(node: Optional[Expression]) -> bool:
    if isinstance(node, exp.Neg):
        return isinstance(node.this, exp.Literal) and node.this.is_number
    return isinstance(node, exp.Literal) and node.is_number and node.this.startswith("-")


def _days_since_monday(expr: Expression) -> Expression:
    """0 for Monday … 6 for Sunday, counted from 1900-01-01 (a Monday)."""
    days = exp.Anonymous(this="DATEDIFF", expressions=[
        exp.var("DAY"), exp.Cast(this=exp.Literal.string("1900-01-01"), to=exp.DataType.build("DATE")),
        expr.copy(),
    ])
    inner = exp.Mod(this=days, expression=exp.Literal.number(7))
    return exp.Mod(
        this=exp.Paren(this=exp.Add(this=exp.Paren(this=inner), expression=exp.Literal.number(7))),
        expression=exp.Literal.number(7),
    )


def _is_predicate(node: Expr) -> bool:
    """A predicate node; ``LIKE`` under its ``ESCAPE`` clause is part of that predicate."""
    if isinstance(node.parent, exp.Escape) and node.arg_key == "this":
        return False
    return isinstance(node, (exp.Predicate, exp.Connector, exp.Not, exp.Escape))


def _in_condition_position(node: Expr) -> bool:
    """WHERE / HAVING / JOIN ON / CASE WHEN condition, or an operand of a connective."""
    child, parent = node, node.parent
    while isinstance(parent, exp.Paren):
        child, parent = parent, parent.parent
    if isinstance(parent, (exp.Where, exp.Having, exp.Connector, exp.Not)):
        return True
    if isinstance(parent, exp.Join):
        return child.arg_key == "on"
    return isinstance(parent, exp.If) and child.arg_key == "this"


def _bit_value(predicate: Expr) -> Expression:
    """``CAST(CASE WHEN p THEN 1 WHEN NOT p THEN 0 END AS BIT)`` — NULL when ``p`` is unknown."""
    case = exp.Case(ifs=[
        exp.If(this=predicate, true=exp.Literal.number(1)),
        exp.If(this=exp.Not(this=exp.Paren(this=predicate.copy())), true=exp.Literal.number(0)),
    ])
    return exp.Cast(this=case, to=exp.DataType.build("BIT", dialect="tsql"))


def _windowed(function: type[exp.PercentileCont] | type[exp.PercentileDisc]) -> PercentileColumns:
    """``F(p) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY <keys>)`` per row, its MAX per group; NULLs are skipped,
    so they sort natively (one ORDER BY key is all it takes). A descending ``PERCENTILE_CONT`` reads ``1 − p``
    ascending; a descending ``PERCENTILE_DISC`` keeps its direction (no ascending fraction picks its value)."""

    def columns(p: Expr, value: Expr, partition: Sequence[Expr], *, descending: bool) -> Columns:
        flip = descending and function is exp.PercentileCont
        reversed_key = descending and not flip
        key = exp.Ordered(this=value.copy(), nulls_first=not reversed_key)  # T-SQL's own NULL placement either way
        if reversed_key:
            key.set("desc", True)
        fraction = complement_fraction(p) if flip else p.copy()
        window = exp.Window(this=exp.WithinGroup(this=function(this=fraction), expression=exp.Order(expressions=[key])),
                            partition_by=[k.copy() for k in partition])
        return [window], lambda reads: exp.Max(this=reads[0])

    return columns


def _percentile_columns(node: exp.WithinGroup) -> Optional[PercentileColumns]:
    """The native windowed percentiles; a ``PERCENTILE_DISC`` over a non-numeric value from ranks."""
    if isinstance(node.this, exp.PercentileCont):
        return _windowed(exp.PercentileCont)
    if isinstance(node.this, exp.PercentileDisc):
        return marked_ranked(node) or _windowed(exp.PercentileDisc)
    return None


#: Column-free yet per-row: such a GROUP BY key still splits groups.
_VOLATILE = frozenset({"NEWID", "NEWSEQUENTIALID", "RAND", "CRYPT_GEN_RANDOM"})


def _reads_no_column(node: Expr) -> bool:
    """Constant per statement: reads no column, aggregate, window, subquery or volatile function."""
    if any(node.find_all(exp.Column, exp.Subquery, exp.Select, exp.AggFunc, exp.Window, exp.Rand, exp.Uuid)):
        return False
    return not any(f.name.upper() in _VOLATILE for f in node.find_all(exp.Anonymous))


def _group_by_columns_only(select: exp.Select) -> None:
    """SQL Server rejects a GROUP BY key reading no column (error 164): such a key is constant, so it is dropped; with
    none left, ``HAVING COUNT(*) > 0`` keeps the one group a non-empty input has and none on an empty one."""
    group = select.args.get("group")
    if group is None or group.args.get("rollup") or group.args.get("cube") or group.args.get("grouping_sets"):
        return
    keys = [k for k in group.expressions if not _reads_no_column(k)]
    if len(keys) == len(group.expressions):
        return
    if keys:
        group.set("expressions", keys)
        return
    select.set("group", None)
    nonempty = exp.GT(this=exp.Count(this=exp.Star()), expression=exp.Literal.number(0))
    having = select.args.get("having")
    select.set("having", exp.Having(this=exp.and_(having.this, nonempty) if having is not None else nonempty))


_DATETIME2 = exp.DataType.build("datetime2", dialect="tsql")


def _windows_zone(zone: ZoneInfo) -> exp.Literal:
    """``zone``'s Windows zone id, the one ``AT TIME ZONE`` reads; an IANA zone without one is refused."""
    windows = WINDOWS_ZONES.get(zone.key)
    if windows is None:
        raise TimeZoneError(f"Time zone {zone.key!r} has no SQL Server (Windows) equivalent; choose another IANA "
                            f"zone.", zone=zone.key)
    return exp.Literal.string(windows)


_RUNNING = ("unbounded preceding", None), ("current row", None)


class _NthValueParts:
    """The window calls ``_nth_value`` composes over ``key``'s partition: those reading row positions all order by one
    ``ROW_NUMBER()`` of ``key``'s order, so tied rows sit in the same order in each (SQL Server orders ties freely)."""

    def __init__(self, key: WindowKey) -> None:
        self.x = key.args[0]
        self.bare = key.model_copy(update={"frame": None, "args": ()})
        self.rn = self.bare.model_copy(update={"function": "row_number"})
        # ASC with NULLS FIRST is SQL Server's own placement, so no NULL key is added; ``rn`` is never NULL.
        self.by_rn = self.bare.model_copy(update={"order": (self.rn,), "descending": (False,), "nulls_first": (True,)})

    def window(self, function: str, *args: ValueKey, frame: WindowFrameSpec | None = None,
               by_position: bool = True) -> WindowKey:
        base = self.by_rn if by_position else self.bare
        return base.model_copy(update={"function": function, "args": args, "frame": frame})

    def lead(self, offset: int) -> ValueKey:
        return self.x if offset == 0 else self.window("lead", self.x, LiteralKey(value=Decimal(offset)))

    def later(self, position: int) -> ValueKey:
        """The ``position``-th row of a one-row-each-side frame, past the partition's first row."""
        if position == 1:
            return self.window("lag", self.x, LiteralKey(value=Decimal(1)))
        return self.lead(position - 2) if position <= 3 else LiteralKey(value=None)


def _nth_value(key: WindowKey) -> ValueKey:
    """``NTH_VALUE(x, n)``: the partition's ``n``-th row, read once the frame holds ``n`` rows (running frames); within a
    one-row-each-side frame, the ``n``-th row of the rows around the current one."""
    n = key.args[1]
    position = int(n.value) if isinstance(n, LiteralKey) and isinstance(n.value, Decimal) else 0
    parts = _NthValueParts(key)
    frame = key.frame
    if frame is None or (frame.start, frame.end) == _RUNNING:
        unit = "range" if frame is None else frame.unit
        # A RANGE count holds whole peer groups, whatever their inner order.
        held = parts.window("count", StarKey(), frame=WindowFrameSpec(unit=unit, start=_RUNNING[0], end=_RUNNING[1]),
                            by_position=unit == "rows")
        nth = parts.window("first_value", parts.lead(position - 1),
                           frame=WindowFrameSpec(unit="rows", start=_RUNNING[0], end=_RUNNING[1]))
        return ScalarCallKey(name="iif", args=(
            ArithmeticKey(op=">=", operands=(held, LiteralKey(value=Decimal(position)))), nth, LiteralKey(value=None)))
    if frame.unit == "rows" and frame.start == ("preceding", Decimal(1)) and frame.end == ("following", Decimal(1)):
        at_start = parts.lead(position - 1) if position <= 2 else LiteralKey(value=None)
        return ScalarCallKey(name="iif", args=(
            ArithmeticKey(op="=", operands=(parts.rn, LiteralKey(value=Decimal(1)))),
            at_start, parts.later(position)))
    raise WindowFunctionError(
        summary=f"`{key_display(key)}` cannot run on SQL Server: it lacks NTH_VALUE, which SLayer rewrites only over "
        f"the default frame, ROWS or RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, and ROWS BETWEEN 1 PRECEDING "
        f"AND 1 FOLLOWING.",
        suggestion="Use one of those frames, or run the query on another database.",
    )


class TsqlDialect(DottedAliasManglingMixin, SqlDialect):
    enforces_unique_keys: ClassVar[bool] = True
    round_keeps_scale: ClassVar[bool] = True
    sqlglot_name: str = "tsql"
    decimal_text_exponent: ClassVar[bool] = False
    native_lists: ClassVar[bool] = False
    database_name: ClassVar[str] = "SQL Server"
    system_schemas_any_case: ClassVar[frozenset[str]] = frozenset({"information_schema", "sys"})
    nulls_clause: bool = False
    ds_type_aliases: frozenset[str] = frozenset({"mssql", "sqlserver", "tsql"})

    def reflect_name_equality(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
    ) -> NameEquality:
        """Database names by the server's collation, schema and table names by the current database's catalog
        collation."""
        styles = exp.select(
            _comparison_style(call("SERVERPROPERTY", exp.Literal.string("Collation"))),
            _comparison_style(_catalog_collation()),
        )
        rows = fetch(connection, styles, dialect=self.sqlglot_name)
        if not rows:
            return NameEquality()
        server, database = rows[0][0], rows[0][1]
        return NameEquality(catalogs=_level_of_style(server), schemas=_level_of_style(database),
                            tables=_level_of_style(database))
    transaction_mode: ClassVar[TransactionMode] = "driver_autocommit"
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({
        exp.DataType.Type.MONEY, exp.DataType.Type.SMALLMONEY,
    })
    sa_backend_names: frozenset[str] = frozenset({"mssql"})
    explain_prefix: str | None = None
    log10_native: bool = True
    log2_native: bool = False
    integer_avg: bool = True
    max_identifier_bytes: int | None = 128  # sysname is nvarchar(128)
    # sqlglot would re-emit APPROX_DISTINCT, which T-SQL lacks.
    approx_count_distinct_anonymous_name: str | None = "APPROX_COUNT_DISTINCT"
    url_scheme: str | None = "mssql+pyodbc"
    install_extra: str | None = "sqlserver"
    dotted_alias_re: ClassVar[re.Pattern[str]] = _TSQL_DOTTED_ALIAS_RE
    alias_quote_open: ClassVar[str] = "["
    alias_quote_close: ClassVar[str] = "]"

    regex_flavour: ClassVar[Optional[RegexFlavour]] = RE2  # a replacement's ``&`` is literal; ``\&`` would insert the match
    json_db_types: ClassVar[frozenset[str]] = frozenset()
    like_brackets: ClassVar[bool] = True
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    time_of_day_parts: ClassVar[bool] = True
    # A bare ``TIME`` is ``TIME(7)`` here.
    time_of_day_precision: ClassVar[Optional[int]] = 6

    def current_catalog_sql(self) -> str | None:
        return "SELECT DB_NAME()"

    def inspector_schema(self, location: SchemaLocation | None) -> str | None:
        """One quoted name: the Inspector reads ``a.b`` as database ``a``, schema ``b``, and never decodes ``]]``."""
        if location is None:
            return None
        if location.catalog is None:
            return quoted_name(location.name, True)
        return ".".join("[" + str(part).replace("]", "]]") + "]" for part in (location.catalog, location.name))

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        """An ODBC Driver 18 URL to ``localhost`` unless ``host`` says otherwise."""
        return URL.create(
            "mssql+pyodbc", username=datasource.username or None, password=datasource.password or None,
            host=datasource.host or "localhost", port=datasource.port, database=datasource.database or "",
            query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
        ).render_as_string(hide_password=False)

    def build_time_text(self, value: Expression) -> Expression:
        """Trailing zeros leave through spaces: ``TRIM(TRAILING …)`` needs SQL Server 2022."""
        text = exp.Cast(this=exp.Cast(this=value, to=self.time_of_day_type()), to=exp.DataType.build("VARCHAR(15)"))
        spaced = anon("RTRIM", anon("REPLACE", text, lit("0"), lit(" ")))
        kept = anon("REPLACE", spaced, lit(" "), lit("0"))
        whole = anon("LEFT", kept, exp.Sub(this=anon("LEN", kept), expression=lit(1)))
        return case((exp.EQ(this=anon("RIGHT", kept, lit(1)), expression=lit(".")), whole), default=kept.copy())
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({"CONCAT_WS", "PI", "GREATEST", "LEAST"})

    def rewrite_window_key(self, key: WindowKey) -> ValueKey:
        """``NTH_VALUE``, which SQL Server lacks, over Ossie's frame forms."""
        if key.function != "nth_value":
            return key
        return _nth_value(key)

    def finish_window(
        self, key: WindowKey, window: exp.Window,
        *, frame: Optional[WindowFrameSpec],  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """NTH_VALUE over aggregates, which SQL Server lacks, is refused."""
        if key.function == "nth_value":
            raise WindowFunctionError(summary="NTH_VALUE over aggregates cannot run on SQL Server, which lacks it.",
                                      suggestion="Read it from a row-level window, or run on another database.")
        return window

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``CAST((v AT TIME ZONE S) AT TIME ZONE Q AS datetime2)`` in Windows zone ids; an instant (a
        ``datetimeoffset``): ``CAST(v AT TIME ZONE Q AS datetime2)``."""
        instant = value if source is None else exp.AtTimeZone(this=value, zone=_windows_zone(source))
        return exp.Cast(this=exp.AtTimeZone(this=instant, zone=_windows_zone(target)), to=_DATETIME2.copy())

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=exp.Literal.string(f"{iso_text(value)}+00:00"),
                        to=exp.DataType.build("DATETIMEOFFSET", dialect="tsql"))

    def profile_needed(self, keys: Iterable[object]) -> bool:
        """Regex needs SQL Server 2025, ``greatest`` / ``least`` and the strict ``json_value`` read 2022: the
        version decides."""
        return any(isinstance(k, ScalarCallKey) and k.name in _GATED_FUNCTIONS for k in keys)

    def server_profile_sql(self) -> str | None:
        return "SELECT SERVERPROPERTY('ProductMajorVersion')"

    def parse_server_profile(
        self, *, base_row: Sequence[Any] | None, correlated_row: Sequence[Any] | None = None,
        time_row: Sequence[Any] | None = None,
    ) -> ServerProfile:
        major = base_row[0] if base_row else None
        try:
            version = None if major is None else (int(str(major).strip()),)
        except ValueError:
            version = None
        return ServerProfile(version=version)

    def explain_session(self, enabled: bool) -> Expression | None:
        """``SET SHOWPLAN_ALL ON`` / ``OFF``: each must be the only statement in its batch."""
        mode = exp.EQ(this=exp.column("SHOWPLAN_ALL"), expression=exp.var("ON" if enabled else "OFF"))
        return exp.Set(expressions=[exp.SetItem(this=mode)])

    def _require_regex(self, fn: str) -> None:
        self.require_version(minimum=_SQL_SERVER_2025, what=f"{fn}()", release="SQL Server 2025")

    def build_varchar_cast(self, value: Expression, length: int) -> Expression:
        """``NVARCHAR`` throughout: ``VARCHAR`` holds only the collation's code page and is sized in bytes under a
        UTF-8 one; the first ``length`` code points are counted under ``_CODE_POINTS``."""
        text = _collated(exp.Cast(this=value.copy(), to=_NVARCHAR_MAX.copy()), _CODE_POINTS)
        first = anon("SUBSTRING", text, lit(1), lit(length))
        return self.build_cast(first, _NVARCHAR_MAX.copy())

    def text_repeat(self, value: Expression, count: Expression) -> Expression:
        return anon("REPLICATE", value, count)

    def concat_text(self, left: Expression, right: Expression) -> Expression:
        return anon("CONCAT", left, right)

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        if fn in ("lpad", "rpad"):
            return self.portable_pad(fn=fn, s=args[0], n=args[1], fill=pad_fill(args))
        if fn == "replace":
            return anon("REPLACE", self.binary_text(args[0]), self.binary_text(args[1]), args[2])
        if fn == "reverse":
            return anon("REVERSE", _collated(args[0], _CODE_POINTS))
        if fn == "contains":
            found = exp.GT(this=self.text_position(args[0], args[1]), expression=lit(0))
            empty = exp.And(this=exp.EQ(this=anon("DATALENGTH", args[1]), expression=lit(0)),
                            expression=exp.Not(this=any_null(args[0])))
            return either(found, empty)
        return super().build_text_call(fn, args)

    def binary_text(self, value: Expression) -> Expression:
        return _collated(value, _BINARY)

    def text_position(self, s: Expression, p: Expression) -> Expression:
        """``CHARINDEX`` counts UTF-16 units: the units before the match are recounted as characters."""
        units = super().text_position(s, p)
        before = anon("LEFT", self.binary_text(s), exp.Sub(this=units.copy(), expression=lit(1)))
        return case(
            (exp.EQ(this=anon("DATALENGTH", p.copy()), expression=lit(0)), case((exp.Not(this=any_null(s)), lit(1)))),
            (exp.GT(this=units.copy(), expression=lit(0)), exp.Add(this=self.char_length(before), expression=lit(1))),
            default=units,
        )

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        return text_try_cast(value, to)

    def integer_text(self, text: Expression) -> Expression:
        """``LIKE`` (regex needs SQL Server 2025): neither blank nor a lone sign."""
        trimmed = exp.Trim(this=text.copy())
        signed = exp.In(this=anon("LEFT", trimmed, lit(1)), expressions=[lit("+"), lit("-")])
        digits = case((signed, anon("SUBSTRING", trimmed.copy(), lit(2), lit(8000))), default=trimmed.copy())
        return exp.And(
            this=exp.NEQ(this=digits, expression=lit("")),
            expression=exp.Not(this=exp.Like(this=digits.copy(), expression=lit("%[^0-9]%"))),
        )

    def build_integer_text_try_cast(self, text: Expression, to: exp.DataType) -> Expression:
        """``TRY_CAST`` reads integer text in range, except a blank or a lone sign (as 0)."""
        return case((self.integer_text(text), self.build_try_cast(exp.Trim(this=text.copy()), to)))

    def cast_type_supported(self, data_type: exp.DataType) -> bool:
        """T-SQL's own ``TIMESTAMP`` is a row version, never a cast's time type."""
        return data_type.this != exp.DataType.Type.ROWVERSION and super().cast_type_supported(data_type)

    def try_cast_type(self, to: exp.DataType, *, data_type: DataType) -> exp.DataType:
        """T-SQL's own ``TIMESTAMP`` is ``ROWVERSION``; the portable one is ``DATETIME2``."""
        return exp.DataType.build("DATETIME2", dialect="tsql") if data_type.kind is TypeKind.TIMESTAMP else to

    def code_point_char(self, n: Expression) -> Expression:
        """``NCHAR``, astral code points as their UTF-16 surrogate pair (no supplementary collation needed)."""
        offset = exp.Paren(this=exp.Sub(this=n.copy(), expression=lit(65536)))
        high = anon("NCHAR", exp.Add(this=lit(55296), expression=exp.IntDiv(this=offset, expression=lit(1024))))
        low = anon("NCHAR", exp.Add(this=lit(56320), expression=exp.Mod(this=offset.copy(), expression=lit(1024))))
        return case((exp.LT(this=n.copy(), expression=lit(65536)), anon("NCHAR", n)), default=anon("CONCAT", high, low))

    def first_code_point(self, s: Expression) -> Expression:
        """``UNICODE`` reads one UTF-16 unit: a surrogate pair is combined; ``''`` is 0."""
        first = anon("UNICODE", s)
        second = anon("UNICODE", self.char_substring(s, lit(2), lit(1)))
        astral = exp.Add(this=exp.Add(this=exp.Mul(this=exp.Paren(this=exp.Sub(this=first.copy(), expression=lit(55296))),
                                                   expression=lit(1024)),
                                      expression=exp.Sub(this=second, expression=lit(56320))), expression=lit(65536))
        return case(
            (exp.EQ(this=anon("DATALENGTH", s), expression=lit(0)), lit(0)),
            (exp.Between(this=first.copy(), low=lit(_HIGH_SURROGATES[0]), high=lit(_HIGH_SURROGATES[1])), astral),
            default=first,
        )

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """Nested ``CHARINDEX`` over ``NVARCHAR(MAX)`` UTF-16 units; a negative index splits the reversed value.
        ``''`` past the last field."""
        text = self.binary_text(exp.Cast(this=value.copy(), to=_NVARCHAR_MAX.copy()))
        sep = self.binary_text(exp.Cast(this=delimiter.copy(), to=_NVARCHAR_MAX.copy()))
        if index > 0:
            field = _nth_field(text, sep, index)
        else:
            field = anon("REVERSE", _nth_field(anon("REVERSE", text), anon("REVERSE", sep), -index))
        removed = anon("DATALENGTH", anon("REPLACE", text, sep, lit("")))
        gap = exp.Paren(this=exp.Sub(this=anon("DATALENGTH", text), expression=removed))
        per_field = exp.Nullif(this=anon("DATALENGTH", sep), expression=lit(0))
        fields = exp.Add(this=exp.Div(this=gap, expression=per_field, typed=True), expression=lit(1))
        beyond = exp.GT(this=lit(abs(index)), expression=fields)
        return case((any_null(value, delimiter), exp.Null()), (beyond, lit("")), default=field)

    def cube_root(self, value: Expression) -> Expression:
        magnitude = exp.Cast(this=exp.Abs(this=value.copy()), to=exp.DataType.build("FLOAT"))
        # A FLOAT exponent: 1 / 3.0 is NUMERIC with 6 places.
        root = anon("POWER", magnitude, exp.Div(this=lit(1), expression=exp.Literal.number("3E0")))
        return exp.Mul(this=exp.Sign(this=value.copy()), expression=root)

    def build_modulo(self, left: Expression, right: Expression, integer: bool) -> Expression:
        """``%`` rejects FLOAT operands: ``a - b * trunc(a / b)``."""
        if integer:
            return super().build_modulo(left, right, integer)
        quotient = self.truncate(exp.Div(this=operand_copy(left), expression=exp.Nullif(this=operand_copy(right),
                                                                                    expression=lit(0))))
        return exp.Paren(this=exp.Sub(this=operand_copy(left), expression=exp.Mul(this=operand_copy(right),
                                                                                 expression=quotient)))

    def build_extremum(self, fn: ExtremumFn, args: tuple[Expression, ...]) -> Expression:
        self.require_version(minimum=_SQL_SERVER_2022, what=f"{fn}()", release="SQL Server 2022")
        return super().build_extremum(fn, args)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        """``REGEXP_INSTR(…) > 0``: ``REGEXP_LIKE`` needs compatibility level 170, this does not."""
        self._require_regex("regexp_like")
        position = anon("REGEXP_INSTR", value, self.regex_text(pattern, case_insensitive=case_insensitive))
        return exp.GT(this=position, expression=lit(0))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        self._require_regex("regexp_extract")
        extracted = anon("REGEXP_SUBSTR", value, self.regex_text(pattern), lit(1), lit(1), lit("c"), lit(group))
        return self.skipped_group_empty(value, pattern, group, extracted)

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        self._require_regex("regexp_replace")
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                    self.replacement_text(replacement), lit(1), lit(0), lit("c"))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        self._require_regex("regexp_count")
        return anon("REGEXP_COUNT", value, self.regex_text(pattern, case_insensitive=case_insensitive), lit(1),
                    lit("c"))

    def angle(self, fn: AngleFn, value: Expression) -> Expression:
        """``RADIANS`` / ``DEGREES`` keep an integer argument's type: read it as a FLOAT."""
        return super().angle(fn, exp.Cast(this=value.copy(), to=exp.DataType.build("FLOAT")))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        """On 2022+ (and an unknown version) a scalar the lax read leaves NULL is re-read strictly, so one over
        4,000 characters raises instead of reading NULL; ``ISJSON(…, VALUE)`` takes a scalar document, which
        ``JSON_VALUE`` reads only wrapped as ``[document]``."""
        version = self.server_profile.version
        if version is not None and version < _SQL_SERVER_2022:
            return case((exp.EQ(this=anon("ISJSON", value), expression=lit(1)), anon("JSON_VALUE", value, lit(path.text))))
        document = anon("CONCAT", lit("["), exp.Cast(this=value.copy(), to=_NVARCHAR_MAX.copy()), lit("]"))
        text = json_path_text((0, *path.steps))
        lax = anon("JSON_VALUE", document, lit(text))
        scalar = exp.And(this=exp.EQ(this=anon("JSON_PATH_EXISTS", document, lit(text)), expression=lit(1)),
                         expression=is_null(anon("JSON_QUERY", document, lit(text))))
        read = case((is_not_null(lax), lax.copy()), (scalar, anon("JSON_VALUE", document, lit(f"strict {text}"))))
        return case((exp.EQ(this=anon("ISJSON", value, exp.var("VALUE")), expression=lit(1)), read))

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        """``JSON_MODIFY`` writes the scalar back as a string and keeps the rest of the text: a number gains exactly
        its two quotes, a number-like string (escaped or not) never grows (a subquery, ``OPENJSON``, is refused
        inside an aggregate). Read as ``[document]``."""
        document = anon("CONCAT", lit("["), exp.Cast(this=value.copy(), to=_NVARCHAR_MAX.copy()), lit("]"))
        text = lit(json_path_text((0, *path.steps)))
        read = anon("JSON_VALUE", document, text)
        grown = exp.Sub(this=anon("DATALENGTH", anon("JSON_MODIFY", document, text, read)),
                        expression=anon("DATALENGTH", document.copy()))
        not_string = exp.EQ(this=grown, expression=lit(4))  # two NVARCHAR quotes
        valid = exp.EQ(this=anon("ISJSON", document), expression=lit(1))
        return case((exp.And(this=valid, expression=not_string),
                     exp.TryCast(this=read.copy(), to=exp.DataType.build("FLOAT"))))

    def describe_result_statement(self, probe: exp.National) -> Expression:
        """``EXEC sp_describe_first_result_set @tsql = N'…'`` (sqlglot's ``exp.Execute`` spells it ``EXECUTE``)."""
        argument = exp.EQ(this=exp.Parameter(this=exp.var("tsql")), expression=probe)
        return exp.Command(this="EXEC", expression=f"sp_describe_first_result_set {argument.sql(dialect=self.sqlglot_name)}")

    def read_result_description(self, rows: list[dict[str, Any]]) -> dict[str, ResultColumnType]:
        """A CLR user-defined type has no ``system_type_name``: unnamed TEXT, like an unknown Postgres OID."""
        return {
            row["name"]: (
                result_column_type_of_name(row["system_type_name"], overrides=_TYPE_NAME_OVERRIDES)
                if row["system_type_name"] else ResultColumnType(type=DataType.STRING)
            )
            for row in rows if not row.get("is_hidden")
        }

    def result_undescribable(self, exc: BaseException) -> bool:
        codes = _NATIVE_ERROR_RE.findall(str(getattr(exc, "orig", None) or exc))
        return any(int(code) in _UNDESCRIBABLE_ERRORS for code in codes)

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        """pyodbc reports Python types (the fallback when the result cannot be described), named only for
        ``Decimal``; an ODBC SQL type code is named by ODBC."""
        code, precision, scale = description_row[1], description_row[4], description_row[5]
        if isinstance(code, int) and code in _ODBC_SQL_TYPES:
            name, data_type = _ODBC_SQL_TYPES[code]
            return ResultColumnType(type=data_type, db_type=name)
        if not isinstance(code, type):
            return None
        if issubclass(code, Decimal):
            sized = isinstance(precision, int) and isinstance(scale, int)
            return ResultColumnType(type=DataType.INTEGER if scale == 0 else DataType.FLOAT,
                                    db_type=f"decimal({precision},{scale})" if sized else "decimal")
        for python_type, data_type in _PYTHON_TYPES:
            if issubclass(code, python_type):
                return ResultColumnType(type=data_type)
        return ResultColumnType(type=DataType.STRING)

    def build_null_safe_eq(
        self, left: Expression, right: Expression,
    ) -> Expression:
        """T-SQL has no ``IS NOT DISTINCT FROM`` / ``<=>``."""
        return self._expanded_null_safe_eq(left, right)

    def build_ordered(
        self,
        order_col: Expression,
        *,
        descending: bool,
        nulls: Literal["default", "first", "last"] = "default",
    ) -> exp.Ordered:
        """Pin the default to T-SQL's native null order; an explicit policy is honoured.

        sqlglot's nulls-last ``CASE WHEN <alias> IS NULL`` emulation mis-resolves the bracketed alias.
        """
        if nulls == "default":
            return exp.Ordered(
                this=order_col, desc=descending, nulls_first=not descending,
            )
        return super().build_ordered(
            order_col, descending=descending, nulls=nulls,
        )

    def build_order_terms(
        self,
        order_col: Expression,
        *,
        descending: bool,
        nulls: Literal["default", "first", "last"] = "default",
        resolved: Optional[Expression] = None,
    ) -> list[exp.Ordered]:
        """An explicit NULL placement is a leading ``CASE WHEN <expr> IS NULL`` key over the resolved
        expression (an alias is not visible inside an ORDER BY expression), then the native term."""
        if nulls == "default":
            return [self.build_ordered(order_col, descending=descending)]
        null_rank = exp.Case(
            ifs=[exp.If(
                this=exp.Is(this=operand_copy(resolved if resolved is not None else order_col), expression=exp.Null()),
                true=exp.Literal.number(0 if nulls == "first" else 1),
            )],
            default=exp.Literal.number(1 if nulls == "first" else 0),
        )
        return [
            self.build_ordered(null_rank, descending=False),
            self.build_ordered(order_col, descending=descending),
        ]

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``DATETRUNC`` (2022+), which keeps its input's type: the input is cast to the bucket's type;
        ``iso_week`` keeps weeks ``@@DATEFIRST``-independent."""
        if granularity == TimeGranularity.WEEK_SUNDAY:
            return super().build_date_trunc(col_expr=col_expr, granularity=granularity, operand=operand)
        gran_str = granularity.value
        result = bucket_type(operand, granularity)
        if result is DataType.DATETIME and (result is not operand or not isinstance(col_expr, (exp.Column, exp.Cast))):
            # ``DATETIME2``: a legacy ``DATETIME`` rounds to 1/300 s, which can carry a value into the next bucket.
            col_expr = self.promote_to_timestamp(col_expr)
        elif not isinstance(col_expr, (exp.Column, exp.Cast)):
            col_expr = exp.Cast(this=col_expr, to=exp.DataType.build("DATE"))
        tsql_gran = "iso_week" if gran_str == "week" else gran_str
        return exp.Anonymous(
            this="DATETRUNC",
            expressions=[exp.Var(this=tsql_gran), col_expr],
        )

    def rewrite_target_ast(self, tree: Expression) -> Expression:
        """``LEN`` drops trailing spaces: ``length`` counts an ``NVARCHAR(MAX)`` copy through a
        sentinel, and a 2-arg ``SUBSTRING`` (which requires a length) reads to the end via ``DATALENGTH``."""
        def _fix(node: Expression) -> Expression:
            if isinstance(node, exp.Substring) and node.args.get("length") is None:
                node.set("length", exp.Anonymous(this="DATALENGTH", expressions=[node.this.copy()]))
            if isinstance(node, exp.Length):
                # ``transform`` skips a replaced node's children, so they are rewritten here.
                text = exp.Cast(this=node.this.transform(_fix), to=exp.DataType.build("NVARCHAR(MAX)", dialect="tsql"))
                padded = exp.Add(this=text, expression=exp.Literal.string("x"))
                return exp.Paren(this=exp.Sub(
                    this=exp.Anonymous(this="LEN", expressions=[padded]), expression=exp.Literal.number(1),
                ))
            return node
        return tree.transform(_fix)

    def rewrite_library_ast(self, tree: Expression) -> Expression:
        """``LEN`` / ``SUBSTRING`` count characters under ``_CODE_POINTS``; a negative literal ``SUBSTRING``
        length is 0 (rejected at compile time, even in an untaken branch); ``ROUND`` gets its digits and
        ``POWER`` a FLOAT base (an INT one returns an INT)."""
        def _fix(node: Expression) -> Expression:
            if isinstance(node, exp.Substring):
                if _negative_literal(node.args.get("length")):
                    node.set("length", exp.Literal.number(0))
                node.set("this", _collated(node.this, _CODE_POINTS))
            if isinstance(node, exp.Anonymous) and node.name.upper() == "LEN":
                node.set("expressions", [_collated(node.expressions[0], _CODE_POINTS)])
            if isinstance(node, exp.Round) and node.args.get("decimals") is None:
                node.set("decimals", exp.Literal.number(0))
            if isinstance(node, exp.Pow):
                return anon("POWER", exp.Cast(this=node.this.transform(_fix), to=exp.DataType.build("FLOAT")),
                            node.expression.transform(_fix))
            return node
        return tree.transform(_fix)

    def build_percentile_disc(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType],
    ) -> Expression:
        """Native over a number; ranked otherwise (SQL Server's ``PERCENTILE_DISC`` orders numbers only)."""
        node = super().build_percentile_disc(p=p, col_expr=col_expr, input_type=input_type)
        return ranked_unless_numeric(node, input_type=input_type) if isinstance(node, exp.WithinGroup) else node

    def build_percentile_approx(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType] = None,
    ) -> Expression:
        """``APPROX_PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)`` (SQL Server 2022)."""
        key = exp.Ordered(this=col_expr.copy(), nulls_first=True)
        return exp.WithinGroup(this=exp.Anonymous(this="APPROX_PERCENTILE_CONT", expressions=[p.copy()]),
                               expression=exp.Order(expressions=[key]))

    def rewrite_statement(self, statement: Expression) -> Expression:
        """T-SQL predicates are conditions only (one in a value position becomes its BIT value); ``PERCENTILE_CONT``
        is a window function only; GROUP BY keys read a column."""
        statement = split_percentile_selects(statement.copy(), columns=_percentile_columns)
        for node in reversed(list(statement.dfs())):
            if _in_condition_position(node):
                continue
            if _is_predicate(node):
                node.replace(_bit_value(node.copy()))
            elif isinstance(node, exp.Boolean):  # sqlglot spells it ``(1 = 1)`` under a CAST
                node.replace(exp.Literal.number(1 if node.this else 0))
        for select in list(statement.find_all(exp.Select)):  # NOSONAR(S7504) — each call edits the tree being walked
            _group_by_columns_only(select)
        return statement

    def row_number(self) -> Expression:
        """``ROW_NUMBER`` requires an ``ORDER BY``; a constant subquery orders nothing."""
        return exp.Window(this=exp.RowNumber(), order=exp.Order(expressions=[
            exp.Ordered(this=exp.Subquery(this=exp.select(exp.Null())), nulls_first=True),
        ]))

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        return exp.select(exp.column("value").as_("i")).from_(exp.Table(
            this=exp.Anonymous(this="GENERATE_SERIES", expressions=[
                exp.Literal.number(0), exp.Literal.number(size - 1),
            ]),
            alias=exp.TableAlias(this=exp.to_identifier("_seq")),
        ))

    def build_current_date(self) -> Expression:
        return exp.Cast(this=exp.Anonymous(this="GETDATE"), to=exp.DataType.build("DATE"))

    def build_current_timestamp(self) -> Expression:
        return exp.Anonymous(this="SYSDATETIME")

    def epoch_part(self, expr: Expression) -> Expression:
        """Microseconds from the epoch's wall clock to ``expr``'s, in seconds."""
        epoch = exp.Cast(this=exp.Literal.string("1970-01-01 00:00:00"), to=_DATETIME2.copy())
        gap = exp.Anonymous(this="DATEDIFF_BIG", expressions=[exp.var("MICROSECOND"), epoch, expr])
        return exp.Div(this=gap, expression=exp.Literal.number("1000000.0"))

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``DATEPART``; weekday from a fixed Monday epoch so ``DATEFIRST`` never matters."""
        if part is DatePart.DAY_OF_WEEK:
            return exp.Add(this=exp.Paren(this=_days_since_monday(expr)), expression=exp.Literal.number(1))
        if part is DatePart.ISO_YEAR:
            thursday = _dateadd("DAY", exp.Sub(
                this=exp.Literal.number(3), expression=exp.Paren(this=_days_since_monday(expr)),
            ), expr.copy())
            return _datepart("YEAR", thursday)
        if part is DatePart.MILLISECOND:
            return exp.Floor(this=exp.Div(this=_datepart("MICROSECOND", expr), expression=lit(1000)))
        return _datepart(_DATEPART_UNITS[part], expr)

    def build_date_diff(
        self, *, unit: TimeGranularity, start: Expression, end: Expression, operand: DataType,
    ) -> Expression:
        """``DATEDIFF_BIG`` counts boundaries; its ``WEEK`` is Sunday-based regardless of ``DATEFIRST``."""
        if unit in SUB_DAY_GRANULARITIES and operand is DataType.DATE:
            start, end = self.promote_to_timestamp(start), self.promote_to_timestamp(end)
        else:
            start, end = start.copy(), end.copy()
        if unit is TimeGranularity.WEEK:
            # Monday boundaries = Sunday boundaries of the day before.
            start = _dateadd("DAY", exp.Literal.number(-1), start)
            end = _dateadd("DAY", exp.Literal.number(-1), end)
        return exp.Anonymous(this="DATEDIFF_BIG", expressions=[exp.var(_DATEADD_UNITS[unit]), start, end])

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``DATEADD`` (clamps at month-end); a DATE is promoted to DATETIME2 for sub-day units."""
        base = (
            self.promote_to_timestamp(expr)
            if unit in SUB_DAY_GRANULARITIES and operand is DataType.DATE else expr.copy()
        )
        return _dateadd(_DATEADD_UNITS[unit], count.copy(), base)

    def build_stat_agg_1arg(
        self, agg_name: StatAgg1Name, col_expr: Expression,
    ) -> Expression:
        """Emit the T-SQL names (``STDEV`` / ``STDEVP`` / ``VAR`` / ``VARP``)."""
        if agg_name in _TSQL_STAT_NAMES:
            return exp.Anonymous(
                this=_TSQL_STAT_NAMES[agg_name],
                expressions=[col_expr.copy()],
            )
        return super().build_stat_agg_1arg(agg_name=agg_name, col_expr=col_expr)

    def build_covar_2arg(
        self,
        agg_name: StatAgg2Name,
        col_expr: Expression,
        other_expr: Expression,
    ) -> Expression:
        """T-SQL has no CORR / COVAR_*: variance decomposition with T-SQL names."""
        return _build_covar_decomposition(
            col_expr=col_expr,
            other_expr=other_expr,
            agg=agg_name,
            var_fn_samp="VAR",
            var_fn_pop="VARP",
            stddev_fn="STDEV",
        )

    def apply_pagination(
        self,
        select: exp.Select,
        *,
        limit: "int | None",
        offset: "int | None",
    ) -> exp.Select:
        """SQL Server rejects ``OFFSET`` without ``ORDER BY``: add ``ORDER BY (SELECT NULL)``."""
        if offset is not None and select.args.get("order") is None:
            select = select.order_by(
                exp.Subquery(this=exp.Select().select(exp.Null())),
            )
        return super().apply_pagination(select, limit=limit, offset=offset)
