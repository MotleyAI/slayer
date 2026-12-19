"""OracleDialect: thin-mode ``oracledb``, read-only per session from 23ai and per transaction before."""

from __future__ import annotations

import gc
import re
import socket
import ssl
from collections.abc import Iterable, Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Optional

import sqlalchemy as sa
from sqlalchemy.dialects import oracle as sa_oracle
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import SUB_DAY_GRANULARITIES, DataType, DatePart, TimeGranularity, TypeKind
from slayer.core.granularity import bucket_type
from slayer.sql.dialects._conditions import in_condition_position, is_predicate, number_condition, predicate_number
from slayer.sql.dialects.schema_names import listing_has, persisted_schema_location
from slayer.sql import connection_policy
from slayer.sql.dialects.base import (
    _INTERVAL_UNITS,
    SET_TRANSACTION_READ_ONLY,
    TIER2_LIBRARY,
    TIER2_NATIVE_FUNCTIONS,
    IdentifierFolding,
    NativeFn,
    ServerProfile,
    SqlDialect,
    anon,
    iso_text,
    lit,
)
from slayer.sql.dialects.connection import refusal, require, require_one, unverified_tls, url_option
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    ReflectedColumn,
    ResultColumnType,
    SchemaLocation,
    TableLocation,
    call,
    clean_comment,
    col,
    eq_literal,
    fetch,
    is_untyped_sa_type,
    recover,
    relation,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_TCPS = "tcps"
_DEFAULT_PORT = 1521
#: The first release with a session read-only mode.
_SESSION_READ_ONLY_MAJOR = 23
_SESSION_READ_ONLY = "ALTER SESSION SET READ_ONLY = TRUE"
_REJECTED_CREDENTIALS = "ORA-01017"
#: A connect descriptor's host-name matching switch; oracledb reads any value but these as off.
_DN_MATCH = re.compile(r"SSL_SERVER_DN_MATCH\s*=\s*([^)\s]*)", re.IGNORECASE)
_DN_MATCH_ON = frozenset({"on", "yes", "true"})
_PROTOCOL = re.compile(r"PROTOCOL\s*=\s*([^)\s]*)", re.IGNORECASE)
_VERSION = re.compile(r"\s*(\d+)\.(\d+)\.(\d+)")
#: Releases whose forms differ: 21c (``ANY_VALUE``, ``INTERSECT ALL``), 23ai (``BOOLEAN``, ``FROM``-less SELECT).
_ORACLE_21 = (21, 0, 0)
_ORACLE_23 = (23, 0, 0)
#: How many object levels below a thin connection its socket may sit (2 in oracledb 2 and 3).
_SOCKET_DEPTH = 4
#: A name Oracle reads unquoted, upper-casing it: a letter of any script, then letters, digits, ``_``, ``$``, ``#``.
_PLAIN_IDENTIFIER = re.compile(r"[^\W\d_][\w$#]*")
_SA_ORACLE = sa_oracle.dialect()
_CURRENT_SCHEMA_SQL = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual"


_NUMBER = re.compile(r"(?:NUMBER|NUMERIC|DECIMAL|DEC)(?:\(\s*(\d+|\*)\s*(?:,\s*(-?\d+)\s*)?\))?")
_DAY_FREE_INTERVAL = re.compile(r"INTERVAL DAY\(0\) TO SECOND(?:\(\d\))?")
_ZONED = re.compile(r"TIMESTAMP(?:\(\d\))? WITH (?:LOCAL )?TIME ZONE")
_TEXT_TYPES = frozenset({"VARCHAR2", "NVARCHAR2", "VARCHAR", "CHAR", "NCHAR", "CLOB", "NCLOB", "LONG", "CHARACTER"})
_FLOAT_TYPES = frozenset({"BINARY_FLOAT", "BINARY_DOUBLE", "FLOAT", "DOUBLE PRECISION", "REAL"})
_INTEGER_TYPES = frozenset({"INTEGER", "INT", "SMALLINT"})
#: A thin-mode description's type code (its name less ``DB_TYPE_``) → the Oracle type name it reports.
_DESCRIBED_NAMES = {
    "VARCHAR": "VARCHAR2", "NVARCHAR": "NVARCHAR2", "TIMESTAMP_TZ": "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP_LTZ": "TIMESTAMP WITH LOCAL TIME ZONE", "LONG_VARCHAR": "LONG", "BINARY_INTEGER": "INTEGER",
}


#: A timestamp literal's format: every fraction length, none included, reads through ``FF6``.
_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
_TRUNC_MASKS = {
    TimeGranularity.MINUTE: "MI", TimeGranularity.HOUR: "HH", TimeGranularity.DAY: "DD", TimeGranularity.WEEK: "IW",
    TimeGranularity.MONTH: "MM", TimeGranularity.QUARTER: "Q", TimeGranularity.YEAR: "YYYY",
}
#: Date parts ``EXTRACT`` lacks, read through their numeric ``TO_CHAR`` masks (independent of NLS settings).
_TO_CHAR_PARTS = {DatePart.QUARTER: "Q", DatePart.WEEK: "IW", DatePart.DAY_OF_YEAR: "DDD", DatePart.ISO_YEAR: "IYYY"}


def _trunc(value: Expression, mask: str) -> Expression:
    return exp.DateTrunc(this=value, unit=exp.Literal.string(mask))


def _seconds(amount: Expression) -> Expression:
    return anon("NUMTODSINTERVAL", amount, exp.Literal.string("SECOND"))


def _interval_seconds(interval: Expression) -> Expression:
    """A day-time interval's length in seconds, its fraction kept."""
    parts = [(field, per) for field, per in (("DAY", 86400), ("HOUR", 3600), ("MINUTE", 60))]
    total: Expression = exp.Extract(this=exp.var("SECOND"), expression=interval.copy())
    for field, per in parts:
        total = exp.Add(this=exp.Mul(this=exp.Extract(this=exp.var(field), expression=interval.copy()),
                                     expression=lit(per)), expression=total)
    return exp.Paren(this=total)


def _boolean_operand(value: Expression) -> Expression:
    """A value cast to ``BOOLEAN`` as the predicate it stands for: a number is true when not zero."""
    inner = value.unnest() if isinstance(value, exp.Paren) else value
    if is_predicate(inner) or isinstance(inner, exp.Boolean):
        return value
    return exp.Paren(this=exp.NEQ(this=value, expression=lit(0)))


def _number_boolean(node: Expression) -> None:
    """Before 23ai, in place: a predicate read as a value is 1 / 0, and a 1 / 0 value read as a condition ``= 1``."""
    if isinstance(node, exp.Paren):
        return
    if in_condition_position(node):
        if isinstance(node, exp.Boolean):
            node.replace(exp.EQ(this=lit(1), expression=lit(1 if node.this else 0)))
        elif not is_predicate(node):
            node.replace(number_condition(node.copy()))
    elif isinstance(node, exp.Boolean):
        node.replace(lit(1 if node.this else 0))
    elif is_predicate(node) and not isinstance(node.parent, (exp.Escape, exp.Case)):
        node.replace(predicate_number(node.copy()))


def _unfiltered(node: exp.Filter) -> Expression:
    """``AGG(x) FILTER (WHERE c)`` as ``AGG(CASE WHEN c THEN x END)``; ``COUNT(*)`` counts ``1``."""
    aggregate = node.this.copy()
    condition = node.expression.this

    def kept(value: Expression) -> Expression:
        return exp.Case(ifs=[exp.If(this=condition.copy(), true=lit(1) if isinstance(value, exp.Star) else value)])

    argument = aggregate.this
    if isinstance(argument, exp.Distinct):
        argument.set("expressions", [kept(e.copy()) for e in argument.expressions])
    elif isinstance(argument, Expression):
        aggregate.set("this", kept(argument.copy()))
    return aggregate


def _values_select(node: exp.Values) -> Expression:
    """``(VALUES (…), (…)) AS v(a, b)`` as a ``UNION ALL`` of one-row SELECTs from ``dual``."""
    alias = node.args.get("alias")
    names = [c.name for c in alias.columns] if alias is not None else []
    rows = []
    for row in node.expressions:
        values = row.expressions if isinstance(row, exp.Tuple) else [row]
        columns = [v.copy().as_(names[i]) if i < len(names) else v.copy() for i, v in enumerate(values)]
        rows.append(exp.select(*columns).from_("dual"))
    union = rows[0]
    for row in rows[1:]:
        union = exp.union(union, row, distinct=False)
    table_alias = exp.TableAlias(this=alias.this.copy()) if alias is not None and alias.this else None
    return exp.Subquery(this=union, alias=table_alias)


def _type_name(text: str) -> str:
    return " ".join(text.upper().replace(" CHAR)", ")").replace(" BYTE)", ")").split())


def oracle_type(text: str | None) -> DataType:
    """The one Oracle type map: a type name (as the catalog, SQLAlchemy or the driver spells it) → its SLayer type."""
    name = _type_name(text or "")
    number = _NUMBER.fullmatch(name)
    if number is not None:
        precision, scale = number.groups()
        return DataType.INTEGER if scale == "0" or (precision is not None and scale is None) else DataType.DECIMAL
    base = name.split("(")[0].strip()
    if base in _INTEGER_TYPES:
        return DataType.INTEGER
    if base in _FLOAT_TYPES:
        return DataType.FLOAT
    if base in _TEXT_TYPES:
        return DataType.STRING
    if _ZONED.fullmatch(name):
        return DataType.DATETIME_TZ
    if base in ("DATE", "TIMESTAMP"):
        return DataType.DATETIME
    if _DAY_FREE_INTERVAL.fullmatch(name):
        return DataType.TIME
    return DataType.BOOLEAN if name == "BOOLEAN" else DataType.OPAQUE


def _described_name(code: Any, precision: Any, scale: Any) -> str | None:
    """A thin-mode ``cursor.description`` type as the Oracle type name it reports; ``None`` for a foreign code."""
    code_name = str(getattr(code, "name", "")).removeprefix("DB_TYPE_")
    if not code_name:
        return None
    if code_name == "NUMBER":
        if scale == -127:
            return f"FLOAT({precision})" if precision else "NUMBER"
        return f"NUMBER({precision},{scale})"
    if code_name == "INTERVAL_DS":
        return f"INTERVAL DAY({precision}) TO SECOND({scale})"
    if code_name == "INTERVAL_YM":
        return f"INTERVAL YEAR({precision}) TO MONTH"
    return _DESCRIBED_NAMES.get(code_name, code_name)


def _oracle_column(*, name: str, type_name: str | None, comment: str | None, quoted: bool) -> ReflectedColumn:
    """A live column of Oracle type ``type_name``, shaped as every reader shapes one (``Decimal``: an exact-numeric
    ``Float``)."""
    data_type = oracle_type(type_name)
    stored = {DataType.DECIMAL: DataType.FLOAT, DataType.DATETIME_TZ: DataType.DATETIME}.get(data_type, data_type)
    lossy = data_type in (DataType.OPAQUE, DataType.DATETIME_TZ) or _NUMBER.fullmatch(_type_name(type_name or ""))
    return ReflectedColumn(
        name=name, type=stored, is_float=data_type in (DataType.DECIMAL, DataType.FLOAT),
        db_type=type_name if lossy else None, comment=clean_comment(comment), type_name=type_name, quoted=quoted,
        instant=data_type is DataType.DATETIME_TZ,
    )


def _over_tcps(url: URL) -> bool:
    """TCPS by the ``protocol`` option, or by a descriptor in ``dsn`` or the host."""
    descriptors = (url_option(url, "dsn") or "", url.host or "")
    protocols = [url_option(url, "protocol") or ""] + [p for d in descriptors for p in _PROTOCOL.findall(d)]
    return any(protocol.lower() == _TCPS for protocol in protocols)


def _descriptor_skips_dn_match(descriptor: str | None) -> bool:
    return any(value.lower() not in _DN_MATCH_ON for value in _DN_MATCH.findall(descriptor or ""))


def _skips_dn_match(url: URL) -> bool:
    """Host-name matching off as oracledb reads it: the option, or a descriptor in ``dsn`` or the host."""
    option = url_option(url, "ssl_server_dn_match")
    if option is not None and option.lower() not in _DN_MATCH_ON:
        return True
    return _descriptor_skips_dn_match(url_option(url, "dsn")) or _descriptor_skips_dn_match(url.host)


def _session_read_only(dbapi_connection: Any) -> bool:
    """Whether the connected server has a session read-only mode."""
    major = str(getattr(dbapi_connection, "version", "") or "").partition(".")[0]
    return major.isdigit() and int(major) >= _SESSION_READ_ONLY_MAJOR


def _thin_socket(dbapi_connection: Any) -> socket.socket:
    """The socket under a thin-mode connection: the driver exposes none, its objects hold it a few levels down."""
    frontier, seen = [dbapi_connection._impl], set()
    for _ in range(_SOCKET_DEPTH):
        below = []
        for node in frontier:
            for ref in gc.get_referents(node):
                if isinstance(ref, socket.socket):
                    return ref
                if id(ref) not in seen and type(ref).__module__.startswith("oracledb"):
                    seen.add(id(ref))
                    below.append(ref)
        frontier = below
    raise RuntimeError("no socket found under the oracledb connection")


def _run(dbapi_connection: Any, sql: str) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute(sql)
    finally:
        cursor.close()


class OracleDialect(SqlDialect):
    enforces_unique_keys: ClassVar[bool] = True
    sqlglot_name: str = "oracle"
    database_name: ClassVar[str] = "Oracle"
    library_functions: ClassVar[frozenset[str]] = TIER2_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = TIER2_NATIVE_FUNCTIONS
    extremum_propagates_null: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"oracle"})
    identifier_folding: ClassVar[IdentifierFolding] = "upper"
    system_schemas: ClassVar[frozenset[str]] = frozenset({"SYS", "SYSTEM"})
    sa_backend_names: frozenset[str] = frozenset({"oracle"})
    url_scheme: str | None = "oracle+oracledb"
    install_extra: str | None = "oracle"
    explain_prefix: str | None = "EXPLAIN PLAN FOR"
    # Oracle has neither LOG10 nor LOG2 as single-arg functions — keep
    # the canonical 2-arg LOG(base, x) form.
    log10_native: bool = False
    log2_native: bool = False
    row_number_needs_order: bool = True
    max_identifier_bytes: int | None = 128  # 12.2+; pre-12.2 (30) not modelled
    # Anonymous: sqlglot re-emits a parsed APPROX_COUNT_DISTINCT as its
    # Presto-family APPROX_DISTINCT canonical, which is not an Oracle function.
    approx_count_distinct_anonymous_name: str | None = "APPROX_COUNT_DISTINCT"
    read_only_transaction_sql: ClassVar[str | None] = SET_TRANSACTION_READ_ONLY
    # SQLAlchemy's first connect then stores Oracle's own reading of ``schema_name`` as the default schema.
    session_overrides_first: ClassVar[bool] = True
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "username", "password", "service_name", "sid", "schema_name", "tls", "ca_certificate",
        "connect_timeout",
    })

    # No INFORMATION_SCHEMA: keys come from the Inspector alone.
    primary_key_inspector_only: bool = True
    client_side_timeout: ClassVar[bool] = True
    set_operations_profiled: ClassVar[bool] = True

    def server_profile_sql(self) -> str | None:
        return "SELECT MAX(version) FROM product_component_version WHERE product LIKE 'Oracle%'"

    def parse_server_profile(
        self, *, base_row: Sequence[Any] | None, correlated_row: Sequence[Any] | None = None,
        time_row: Sequence[Any] | None = None,
    ) -> ServerProfile:
        text = base_row[0] if base_row else None
        match = _VERSION.match(text) if isinstance(text, str) else None
        return ServerProfile(version=None if match is None else tuple(int(part) for part in match.groups()))

    def profile_needed(self, keys: Iterable[object]) -> bool:
        """Booleans, ``FROM``-less selects and set operators differ by release: every statement reads it."""
        return True

    def _from(self, minimum: tuple[int, int, int]) -> bool:
        """Whether the server is known to be ``minimum`` or later."""
        version = self.server_profile.version
        return version is not None and version >= minimum

    @property
    def native_booleans(self) -> bool:
        return self._from(_ORACLE_23)

    def set_operation_native(self, operation: str, *, all_rows: bool) -> bool:
        return operation == "union" or self._from(_ORACLE_21)

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Each release's forms: before 23ai a boolean value is 1 / 0, every SELECT reads a relation, no ``VALUES``
        and no ``FILTER``; before 21c no ``ANY_VALUE``. ``CAST(<predicate> AS BOOLEAN)`` is invalid on every release."""
        statement = statement.copy()
        native = self.native_booleans
        for node in reversed(list(statement.find_all(exp.Cast))):  # NOSONAR(S7504) — each step edits the tree being walked
            if node.to.this is exp.DataType.Type.BOOLEAN:
                node.replace(_boolean_operand(node.this.copy()))
        for node in reversed(list(statement.dfs())):  # NOSONAR(S7504) — each step edits the tree being walked
            if not native:
                _number_boolean(node)
            if isinstance(node, exp.AnyValue) and not self._from(_ORACLE_21):
                node.replace(exp.Min(this=node.this.copy()))
        if not native:
            for node in list(statement.find_all(exp.Filter)):  # NOSONAR(S7504) — each step edits the tree being walked
                node.replace(_unfiltered(node))
            for node in list(statement.find_all(exp.Values)):  # NOSONAR(S7504) — each step edits the tree being walked
                node.replace(_values_select(node))
            for select in statement.find_all(exp.Select):
                if select.args.get("from_") is None:
                    select.set("from_", exp.From(this=exp.to_table("dual")))
        return statement

    def cancel_statement(self, dbapi_connection: Any, *, limit: float) -> None:
        dbapi_connection.cancel()

    def abort_connection(self, dbapi_connection: Any) -> None:
        """Shut the thin driver's socket down: the statement's thread then fails on its next read."""
        _thin_socket(dbapi_connection).shutdown(socket.SHUT_RDWR)

    # The one type map (``oracle_type``) types ingestion, drift, the column-type probe and results.

    def column_of_sa_type(
        self, *, name: str, sa_type: sa.types.TypeEngine, comment: str | None, sa_dialect: Any,
    ) -> ReflectedColumn:
        type_name = None if is_untyped_sa_type(sa_type) else str(sa_type.compile(dialect=_SA_ORACLE))
        return _oracle_column(name=name, type_name=type_name, comment=comment, quoted=getattr(name, "quote", None) is True)

    def column_of_type_name(self, *, name: str, data_type: str | None, comment: str | None) -> ReflectedColumn:
        return _oracle_column(name=name, type_name=data_type, comment=comment, quoted=False)

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:
        """``ALL_TAB_COLUMNS``, each name spelled as SQLAlchemy reports it (an upper-case one lower-cased)."""
        name = col("column_name")
        normalized = exp.Case(ifs=[exp.If(this=exp.EQ(this=name, expression=exp.Upper(this=name.copy())),
                                          true=exp.Lower(this=name.copy()))], default=name.copy())
        schema = location.schema_name
        owner = (exp.Literal.string(_SA_ORACLE.denormalize_name(schema)) if schema else
                 call("SYS_CONTEXT", exp.Literal.string("USERENV"), exp.Literal.string("CURRENT_SCHEMA")))
        return exp.select(normalized, col("data_type")).from_(relation("all_tab_columns")).where(exp.and_(
            eq_literal(col("table_name"), _SA_ORACLE.denormalize_name(location.name)),
            exp.EQ(this=col("owner"), expression=owner),
        ))

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        type_name = _described_name(description_row[1], description_row[4], description_row[5])
        return None if type_name is None else ResultColumnType(type=oracle_type(type_name), db_type=type_name)

    def is_zoned_db_type(self, db_type: Optional[str]) -> bool:
        return bool(db_type) and oracle_type(db_type) is DataType.DATETIME_TZ

    def decimal_cells(self, rows: list[dict[str, Any]], *, columns: Sequence[str]) -> list[dict[str, Any]]:
        """A whole-valued ``Decimal`` cell arrives as ``int`` (SQLAlchemy's handler reads scale 0 so)."""
        if not columns:
            return rows
        return [{**row, **{c: Decimal(row[c]) for c in columns if type(row.get(c)) is int}} for row in rows]

    # Dates (queries/date-functions): ``TRUNC`` masks, ``ADD_MONTHS``, day-time intervals; a ``DATE`` holds a time.

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        """``TO_DATE`` / ``TO_TIMESTAMP`` with an explicit format: a ``CAST`` of text reads the session's format."""
        text = exp.Literal.string(iso_text(value))
        if dt.kind is TypeKind.TIMESTAMP:
            return exp.StrToTime(this=text, format=exp.Literal.string(_TIMESTAMP_FORMAT))
        return exp.DateStrToDate(this=text)

    def build_current_date(self) -> Expression:
        return exp.DateTrunc(this=exp.CurrentDate(), unit=exp.Literal.string("DD"))

    def build_current_timestamp(self) -> Expression:
        return exp.Localtimestamp()

    def demote_to_date(self, expr: Expression) -> Expression:
        """The day of a midnight value: ``TRUNC`` keeps a ``DATE`` (a ``CAST`` would keep its time)."""
        return exp.DateTrunc(this=expr, unit=exp.Literal.string("DD"))

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``TRUNC(v, mask)``, a timestamp bucket cast back from the ``DATE`` it returns; seconds add the whole
        seconds to the minute (``TRUNC(v, 'SS')`` is invalid and a ``TIMESTAMP(0)`` cast rounds)."""
        if granularity == TimeGranularity.WEEK_SUNDAY:
            return self._sunday_week(col_expr=col_expr, operand=operand)
        if granularity is TimeGranularity.SECOND:
            ts = self._timestamp_operand(col_expr)
            whole = exp.Floor(this=exp.Extract(this=exp.var("SECOND"), expression=ts.copy()))
            start = exp.Add(this=_trunc(ts, "MI"), expression=_seconds(whole))
            return exp.Cast(this=start, to=self.naive_timestamp_type())
        trunc = _trunc(col_expr.copy(), _TRUNC_MASKS[granularity])
        if bucket_type(operand, granularity) is DataType.DATE:
            return trunc
        return exp.Cast(this=trunc, to=self.naive_timestamp_type())

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """Days and finer as ``NUMTODSINTERVAL``; months through ``ADD_MONTHS``, which keeps a month end a month end
        and drops the fraction, both put back so the value is Postgres's."""
        interval_unit, per_count = _INTERVAL_UNITS[unit]
        amount = count.copy() if per_count == 1 else exp.Mul(this=exp.Paren(this=count.copy()), expression=lit(per_count))
        if interval_unit not in ("MONTH", "YEAR"):
            base = self.promote_to_timestamp(expr) if unit in SUB_DAY_GRANULARITIES and operand is DataType.DATE else expr
            days, step = (("DAY", 7) if interval_unit == "WEEK" else (interval_unit, 1))
            moved = amount if step == 1 else exp.Mul(this=exp.Paren(this=amount), expression=lit(step))
            return exp.Add(this=base.copy(), expression=anon("NUMTODSINTERVAL", moved, exp.Literal.string(days)))
        months = amount if interval_unit == "MONTH" else exp.Mul(this=exp.Paren(this=amount), expression=lit(12))
        added = exp.AddMonths(this=expr.copy(), expression=months)
        overshoot = exp.Sub(this=exp.Extract(this=exp.var("DAY"), expression=added.copy()),
                            expression=exp.Extract(this=exp.var("DAY"), expression=expr.copy()))
        back = anon("NUMTODSINTERVAL", exp.Greatest(this=overshoot, expressions=[lit(0)]), exp.Literal.string("DAY"))
        if operand is DataType.DATE:
            return exp.Sub(this=added, expression=back)
        fraction = exp.Mod(this=exp.Extract(this=exp.var("SECOND"), expression=self._timestamp_operand(expr)),
                           expression=lit(1))
        moved_ts = exp.Sub(this=exp.Cast(this=added, to=self.naive_timestamp_type()), expression=back)
        return exp.Add(this=moved_ts, expression=_seconds(fraction))

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.Sub(this=_trunc(end, "DD"), expression=_trunc(start, "DD"))

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.Cast(this=_interval_seconds(exp.Paren(this=exp.Sub(this=end, expression=start))),
                        to=exp.DataType.build("BIGINT"))

    def epoch_part(self, expr: Expression) -> Expression:
        epoch = self.build_temporal_literal(value=datetime(1970, 1, 1), dt=DataType.DATETIME)
        gap = exp.Paren(this=exp.Sub(this=self._timestamp_operand(expr), expression=epoch))
        return exp.Cast(this=_interval_seconds(gap), to=exp.DataType.build("DOUBLE"))

    def millisecond_part(self, expr: Expression) -> Expression:
        seconds = exp.Extract(this=exp.var("SECOND"), expression=self._timestamp_operand(expr))
        millis = exp.Floor(this=exp.Mul(this=seconds, expression=lit(1000)))
        return exp.Cast(this=exp.Mod(this=millis, expression=lit(1000)), to=exp.DataType.build("INT"))

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``EXTRACT`` for the calendar fields it has (a time field reads a ``TIMESTAMP``), ``TO_CHAR`` masks for the
        rest; the ISO weekday counts from ``TRUNC(d, 'IW')``, whatever ``NLS_TERRITORY`` says."""
        node: Expression
        if part is DatePart.MILLISECOND:
            return self.millisecond_part(expr)
        if part is DatePart.DAY_OF_WEEK:
            node = exp.Add(this=exp.Sub(this=_trunc(expr, "DD"), expression=_trunc(expr.copy(), "IW")), expression=lit(1))
        elif part in _TO_CHAR_PARTS:
            node = exp.ToNumber(this=exp.ToChar(this=expr, format=exp.Literal.string(_TO_CHAR_PARTS[part])))
        elif part in (DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND):
            node = exp.Extract(this=exp.var(part.value.upper()), expression=self._timestamp_operand(expr))
            if part is DatePart.SECOND:
                node = exp.Floor(this=node)
        else:
            node = exp.Extract(this=exp.var(self._EXTRACT_FIELDS[part]), expression=expr)
        return exp.Cast(this=node, to=exp.DataType.build("INT"))

    def date_cells(self, rows: list[dict[str, Any]], *, columns: Sequence[str]) -> list[dict[str, Any]]:
        """A ``DATE`` arrives as a ``datetime``: a ``Date`` cell is its day."""
        if not columns:
            return rows
        return [{**row, **{c: row[c].date() for c in columns if isinstance(row.get(c), datetime)}} for row in rows]

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """Oracle has no ``IS NOT DISTINCT FROM`` — emit the expanded two-valued form."""
        return self._expanded_null_safe_eq(left, right)

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host, a user and password, and exactly one of service name and SID; a URL whose TLS matches the host."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            url = make_url(datasource.connection_string)
            if _skips_dn_match(url):
                raise unverified_tls(datasource, reason="turns ssl_server_dn_match off")
            return warnings
        require(datasource, "host", "username", "password")
        require_one(datasource, "service_name", "sid", exactly=True)
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        query = {"service_name": datasource.service_name} if datasource.service_name else {}
        if datasource.tls:
            query["protocol"] = _TCPS
        return URL.create(
            "oracle+oracledb", username=datasource.username, password=datasource.password, host=datasource.host,
            port=datasource.port, database=datasource.sid or "", query=query,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """The connect limit per address; over TCPS, a descriptor that says so, verified against ``ca_certificate``."""
        url = make_url(connection_string)
        connect_args: dict[str, Any] = {"tcp_connect_timeout": self.connect_limit(datasource)}
        if _over_tcps(url):
            connect_args.update(self._tcps_args(datasource, url=url))
        return sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args=connect_args,
        ))

    def _tcps_args(self, datasource: DatasourceConfig, *, url: URL) -> dict[str, Any]:
        """A host's descriptor names its protocol over any ``protocol`` argument, so TCPS gets its own descriptor."""
        args: dict[str, Any] = {}
        if url.host and (url.database or url_option(url, "service_name")):
            oracledb = import_driver("oracledb", datasource=datasource, dialect=self)
            target = {"sid": url.database} if url.database else {"service_name": url_option(url, "service_name")}
            args["dsn"] = oracledb.ConnectParams(
                host=url.host, port=url.port or _DEFAULT_PORT, protocol=_TCPS, ssl_server_dn_match=True, **target,
            ).get_connect_string()
        if datasource.ca_certificate:
            args["ssl_context"] = ssl.create_default_context(cadata=datasource.ca_certificate)
        return args

    def credentials_rejected(self, exc: BaseException) -> bool:
        return _REJECTED_CREDENTIALS in str(exc)

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        """23ai and later: the whole session; earlier servers start each transaction read-only instead."""
        if _session_read_only(dbapi_connection):
            _run(dbapi_connection, _SESSION_READ_ONLY)

    def begins_read_only(self, *, url: URL, datasource: DatasourceConfig) -> bool:
        return True

    def begin_read_only(self, dbapi_connection: Any) -> None:
        if not _session_read_only(dbapi_connection):
            _run(dbapi_connection, SET_TRANSACTION_READ_ONLY)

    def apply_session_overrides(self, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        """``schema_name`` as the session's current schema: a plain name unquoted, any other as one quoted identifier."""
        location = persisted_schema_location(datasource.schema_name, dialect=self, catalog=None)
        if location is None:
            return
        name = location.name
        exact = getattr(name, "quote", None) is True or not _PLAIN_IDENTIFIER.fullmatch(name)
        schema = exp.to_identifier(str(name), quoted=exact).sql(dialect=self.sqlglot_name)
        # sqlglot has no ALTER SESSION node: a Command around the rendered identifier.
        statement = exp.Command(this="ALTER", expression=f"SESSION SET CURRENT_SCHEMA = {schema}")
        try:
            with dbapi_connection.cursor() as cursor:
                cursor.execute(statement.sql(dialect=self.sqlglot_name))
        except Exception as exc:
            raise refusal(
                datasource, "schema_name", reason=f"schema_name could not be made the current schema: {exc}",
            ) from exc

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:
        """The session's current schema, read live: the Inspector's is cached before ``schema_name`` applies."""
        if connection is not None:
            try:
                row = connection.exec_driver_sql(_CURRENT_SCHEMA_SQL).fetchone()
            except Exception:  # noqa: BLE001 — the Inspector's reading below
                recover(connection)
            else:
                if row and isinstance(row[0], str) and row[0]:
                    return row[0]
        return super().reflect_default_schema(connection=connection, inspector=inspector)

    def reflect_schema_locations(
        self, *, connection: CatalogConnection | None, inspector: Any,
    ) -> list[SchemaLocation]:
        """Every user Oracle does not maintain, in SQLAlchemy's spelling."""
        own = exp.or_(exp.Is(this=col("oracle_maintained"), expression=exp.Null()),
                      exp.NEQ(this=col("oracle_maintained"), expression=exp.Literal.string("Y")))
        return self._users(connection=connection, inspector=inspector, where=own)

    def reflect_schema_exists(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation,
        equality: NameEquality,
    ) -> bool:
        """Any user, maintained ones included: the listing leaves those out, yet they exist."""
        return listing_has(self._users(connection=connection, inspector=inspector), location, dialect=self,
                           equality=equality)

    def _users(
        self, *, connection: CatalogConnection | None, inspector: Any, where: exp.Condition | None = None,
    ) -> list[SchemaLocation]:
        query = exp.select(col("username")).from_(relation("all_users")).order_by(col("username"))
        if where is not None:
            query = query.where(where)
        normalize = inspector.dialect.normalize_name
        return [SchemaLocation(name=normalize(name)) for (name,) in fetch(connection, query, dialect=self.sqlglot_name)]
