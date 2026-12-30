"""SparkDialect over the Spark-family grammar it shares with Databricks; a Spark Thrift server, connected through
impyla only."""

from __future__ import annotations

import contextlib
import functools
import getpass
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Optional
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from sqlalchemy import event as sa_event
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import SUB_DAY_GRANULARITIES, DataType, DatePart, TimeGranularity
from slayer.core.errors import ScalarArgumentError
from slayer.core.json_path import JsonPath
from slayer.core.keys import CastTypeParts
from slayer.core.minting import mint
from slayer.core.regex_pattern import RegexPattern, RegexReplacement, parse_regex
from slayer.sql.dialects.schema_names import persisted_schema_part
from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files
from slayer.sql.dialects._ordered_set_split import complement_fraction, discrete_percentile, split_percentile_selects
from slayer.sql.dialects.base import (
    GeneratorPin, escaped_strings, string_escapes, octal_escape,
    FIXED_DECIMAL_PRECISION,
    LIST_POSITION,
    LIST_VALUE,
    PORTABLE_LIBRARY,
    TIME_OF_DAY_TEXT,
    ArrayAggOrder,
    ListRelation,
    NativeFn,
    SqlDialect,
    anon,
    as_text,
    case,
    decimal_parts,
    element_lambda,
    fresh_name,
    is_not_null,
    is_null,
    iso_text,
    lit,
    literal_int,
    non_null_elements,
    time_precision,
    trimmed_fraction,
    zone_name,
)
from slayer.sql.dialects.connection import referenced, refusal, require, require_choice, unverified_tls, url_flag
from slayer.sql.dialects.patterns import JAVA, RegexFlavour
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    LevelEquality,
    NameEquality,
    ReflectedColumn,
    ResultColumnType,
    TableLocation,
    clean_comment,
    column_from_type_string,
    fetch,
    result_column_type_of_name,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_TRANSPORTS = ("binary", "http")
#: ``auth_mechanism`` → impyla's name for it.
_MECHANISMS = {"nosasl": "NOSASL", "plain": "PLAIN", "ldap": "LDAP"}
_IMPALA = "impala"
#: URL switches impyla takes as given, so any non-empty string is on.
_TLS_SWITCHES = ("use_ssl", "verify_cert")
_SWITCHES = (*_TLS_SWITCHES, "use_http_transport")
#: The Thrift server's default port per transport.
_DEFAULT_PORTS = {"binary": 10000, "http": 10001}
#: The Thrift server refusing a SASL sign-in.
_REJECTED_LOGIN = "Error validating the login"
#: The Thrift server's statement timeout, a session setting in seconds.
_TIMEOUT_SETTING = "spark.sql.thriftServer.queryTimeout"
#: A time of day's canonical text, as ``date_format`` writes it.
_CLOCK_FORMAT = "HH:mm:ss.SSSSSS"
#: The UTF-8 lead byte and continuation count per code-point limit.
_UTF8_RANGES = ((0x80, 0, 0), (0x800, 0xC0, 1), (0x10000, 0xE0, 2), (0x110000, 0xF0, 3))
_DATE_TRUNC_UNITS = {
    TimeGranularity.SECOND: "SECOND", TimeGranularity.MINUTE: "MINUTE", TimeGranularity.HOUR: "HOUR",
    TimeGranularity.DAY: "DAY", TimeGranularity.WEEK: "WEEK", TimeGranularity.MONTH: "MONTH",
    TimeGranularity.QUARTER: "QUARTER", TimeGranularity.YEAR: "YEAR",
}
#: A timestamp's clock fields, coarsest first.
_CLOCK_UNITS = ("HOUR", "MINUTE", "SECOND")
_NAIVE_WORDS = (("TIMESTAMP",), ("TIMESTAMP", "WITHOUT", "TIME", "ZONE"))
_MICROS_PER_DAY = 86_400_000_000


def _bounded_http_exchanges(limit: float) -> Callable[..., Any]:
    """A ``do_connect`` hook: impyla's HTTP transport ignores ``timeout`` but reopens per request with its own, and
    one attempt per exchange keeps a silent server's failure within the limit. The connection keeps one session."""

    def do_connect(dialect: Any, _record: Any, cargs: Any, cparams: Any) -> Any:
        if cparams.get("use_http_transport"):
            cparams["retries"] = 1
        connection = dialect.connect(*cargs, **cparams)
        transport = connection.service.client._iprot.trans
        inner = getattr(transport, "_TBufferedTransport__trans", transport)
        if type(inner).__name__ == "ImpalaHttpClient":
            inner.setTimeout(limit * 1000)
        _share_one_session(connection)
        return connection

    return do_connect


def _share_one_session(connection: Any) -> None:
    """Every cursor of ``connection`` on one server session: impyla opens a session per cursor, losing the session's
    settings and costing three more requests per statement."""
    _OneSession(connection)


class _OneSession:
    """One impyla connection's server session, its database used and its settings kept. A statement past the
    server's timeout fails as the driver's ``OperationalError`` (impyla knows no such state) and renews the session,
    which Spark 4 closes then, with the same database and settings."""

    def __init__(self, connection: Any) -> None:
        driver = sys.modules[type(connection).__module__]
        driver.TOperationState._VALUES_TO_NAMES.setdefault(_TIMED_OUT_STATE, _TIMED_OUT)
        self._cursor_class = _shared_session_cursor(driver)
        self._service = connection.service
        database, connection.default_db = connection.default_db, None
        #: The server uses the database when the session opens, costing no statement.
        self._configuration = None if database is None else {"use:database": database}
        #: The session's settings by name, each as the statement that set it.
        self._settings: dict[str, str] = {}
        self._close_service = connection.close
        connection.cursor, connection.close = self.cursor, self.close
        #: Opened by the first cursor, inside a statement, so a server that does not answer fails as the statement's
        #: typed error; ``None`` again after a failed renewal.
        self._session: Any = None

    def _opened(self) -> Any:
        """A new session with every kept setting made again; closed if one fails."""
        session = self._service.open_session(getpass.getuser(), self._configuration)
        try:
            for statement in self._settings.values():
                cursor = self._cursor_class(session, owner=None)
                try:
                    cursor.execute(statement)
                finally:
                    cursor.close()
        except BaseException:
            with contextlib.suppress(Exception):  # the setting's own error is the one raised
                session.close()
            raise
        return session

    def cursor(self, **_options: Any) -> Any:
        if self._session is None:
            self._session = self._opened()
        return self._cursor_class(self._session, owner=self)

    def ran(self, operation: str) -> None:
        """Keep a setting ``operation`` made, to make it again on a renewed session."""
        if operation.lstrip().upper().startswith("SET "):
            self._settings[operation.lstrip()[4:].partition("=")[0].strip()] = operation

    def renew(self) -> None:
        session, self._session = self._session, None
        if session is not None:
            with contextlib.suppress(Exception):  # Spark 4 has closed it already
                session.close()
        self._session = self._opened()

    def close(self) -> None:
        try:
            if self._session is not None:
                self._session.close()
        finally:
            self._close_service()


_TIMED_OUT_STATE = 8
_TIMED_OUT = "TIMEDOUT_STATE"
_TIMED_OUT_MESSAGE = "The statement ran past the server's statement timeout (spark.sql.thriftServer.queryTimeout)."


@functools.cache
def _shared_session_cursor(driver: Any) -> type:
    """impyla's cursor on a session it does not own: closing or collecting it closes only its operation."""

    class SharedSessionCursor(driver.HiveServer2Cursor):
        def __init__(self, session: Any, *, owner: Optional[_OneSession]) -> None:
            super().__init__(session)
            self._owner = owner

        def execute(self, operation: str, *args: Any, **kwargs: Any) -> Any:
            try:
                result = super().execute(operation, *args, **kwargs)
            except driver.OperationalError as exc:
                if str(exc) == _TIMED_OUT_MESSAGE and self._owner is not None:
                    self._last_operation_active = False  # gone with its session
                    try:
                        self._owner.renew()
                    except Exception as renewal:  # noqa: BLE001 — the statement's error stays the timeout
                        exc.add_note(f"Renewing the server session failed: {renewal!r}")
                raise
            if self._owner is not None:
                self._owner.ran(operation)
            return result

        def _op_state_is_error(self, operation_state: str) -> bool:
            if operation_state == _TIMED_OUT:
                raise driver.OperationalError(_TIMED_OUT_MESSAGE)
            return super()._op_state_is_error(operation_state)

        def close(self) -> None:
            if self._closed:
                return
            try:
                self.close_operation()
            finally:
                self._closed = True

        def __del__(self) -> None:
            if not self._closed:
                try:
                    self.close_operation()
                except Exception:  # noqa: BLE001 — a finaliser never raises
                    pass

    return SharedSessionCursor


def _check_url(datasource: DatasourceConfig, url: URL) -> None:
    if url.drivername != _IMPALA:
        raise refusal(datasource, "connection_string", reason="a spark connection_string must name impala://")
    if any(name in url.query and url_flag(url, name) is None for name in _TLS_SWITCHES):
        raise unverified_tls(datasource, reason="sets use_ssl or verify_cert to neither true nor false")
    if "use_http_transport" in url.query and url_flag(url, "use_http_transport") is None:
        raise refusal(datasource, "connection_string", reason="use_http_transport must be true or false")
    if url_flag(url, "use_ssl") and url_flag(url, "verify_cert") is not True:
        raise unverified_tls(datasource, reason="does not set verify_cert=true")


def _try_cast(value: Expression, to: exp.DataType) -> exp.TryCast:
    """``TRY_CAST(value AS to)`` (Spark's generator otherwise writes a plain ``CAST``)."""
    return exp.TryCast(this=value, to=to, safe=True)


def _json_list(value: Any) -> Any:
    return json.loads(value) if isinstance(value, (str, bytes)) else value


#: ``TO_JSON`` options: an instant with its offset, a naive timestamp without one, both to the microsecond.
_JSON_OPTIONS = anon("MAP", lit("timestampFormat"), lit("yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
                     lit("timestampNTZFormat"), lit("yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))
_JSON_READERS: dict[DataType, Callable[[Any], Any]] = {
    DataType.DATE: date.fromisoformat, DataType.DATETIME: datetime.fromisoformat,
    DataType.DATETIME_TZ: datetime.fromisoformat, DataType.DECIMAL: Decimal, DataType.FLOAT: float,
}


def _json_cell(value: Any, element: Optional[DataType]) -> Any:
    """A ``TO_JSON`` list cell as a list of ``element`` values (a DECIMAL's digits as written; ``"NaN"`` a float)."""
    if not isinstance(value, (str, bytes)):
        return value
    values = json.loads(value, parse_float=Decimal if element is DataType.DECIMAL else float)
    read = _JSON_READERS.get(element) if element is not None else None
    if read is None or values is None:
        return values
    return [None if v is None else read(str(v) if element is DataType.DECIMAL else v) for v in values]


def _byte_hex(value: Expression) -> Expression:
    return anon("LPAD", anon("HEX", value), lit(2), lit("0"))


def _utf8_hex(n: Expression) -> Expression:
    """The UTF-8 bytes of code point ``n`` as hex text."""
    branches = []
    for limit, lead, continuations in _UTF8_RANGES:
        head = exp.IntDiv(this=n.copy(), expression=lit(64 ** continuations))
        parts = [_byte_hex(exp.Add(this=lit(lead), expression=head) if lead else head)]
        for k in range(continuations - 1, -1, -1):
            six = exp.Mod(this=exp.Paren(this=exp.IntDiv(this=n.copy(), expression=lit(64 ** k))), expression=lit(64))
            parts.append(_byte_hex(exp.Add(this=lit(0x80), expression=six)))
        joined = parts[0] if len(parts) == 1 else anon("CONCAT", *parts)
        branches.append((exp.LT(this=n.copy(), expression=lit(limit)), joined))
    return case(*branches)


def _spark_path(path: JsonPath) -> str:
    """``path`` in ``get_json_object``'s JSONPath: a key that is not a plain identifier in ``['…']``."""
    out = ["$"]
    for step in path.steps:
        if isinstance(step, int):
            out.append(f"[{step}]")
        elif step.isidentifier():
            out.append(f".{step}")
        elif "'" in step or "]" in step or "?" in step:  # Spark 3.5 reads a quoted key holding ``?`` as NULL
            raise ScalarArgumentError(
                summary=f"The JSON path key {step!r} cannot be read on Spark: it holds a quote, a bracket or a ?.",
                suggestion="Read the value in the field's own SQL (DatasetField.sql).",
            )
        else:
            out.append(f"['{step}']")
    return "".join(out)


def _leaf(value: Expression, path: JsonPath, *, leaf_type: str) -> Expression:
    """The node at ``path`` parsed with ``from_json`` as ``leaf_type``: NULL unless the node is of that kind. The root
    is read as a member of a wrapping object: ``from_json`` takes no scalar schema."""
    if not path.steps:
        wrapped = anon("CONCAT", lit('{"v":'), value, lit("}"))
        return exp.Dot(this=anon("FROM_JSON", wrapped, lit(f"struct<v:{leaf_type}>")),
                       expression=exp.to_identifier("v", quoted=True))
    schema = leaf_type
    for step in reversed(path.steps):
        schema = f"array<{schema}>" if isinstance(step, int) else "struct<`" + step.replace("`", "``") + f"`:{schema}>"
    node: Expression = anon("FROM_JSON", value, lit(schema))
    for step in path.steps:
        node = (anon("TRY_ELEMENT_AT", node, lit(step + 1)) if isinstance(step, int)
                else exp.Dot(this=node, expression=exp.to_identifier(step, quoted=True)))
    return node


def _canonical_clock(text: Expression) -> Expression:
    """``HH:MM[:SS[.f]]`` text as ``HH:MM:SS.ffffff``."""
    length = anon("LENGTH", text)
    seconds = case((exp.GTE(this=length, expression=lit(8)), anon("SUBSTR", text, lit(7), lit(2))), default=lit("00"))
    fraction = case((exp.GT(this=length.copy(), expression=lit(9)), anon("SUBSTR", text, lit(10))), default=lit(""))
    return anon("CONCAT", anon("SUBSTR", text, lit(1), lit(5)), lit(":"), seconds, lit("."),
                anon("RPAD", fraction, lit(6), lit("0")))


class SparkFamilyDialect(SqlDialect):
    """Grammar and portable library shared by Spark and Databricks, valid on Spark 3.5 and Spark 4 alike."""
    greatest_date_sql: ClassVar[str] = "DATE '+5881580-07-11'"
    # Typed explicitly: a bare ``TIMESTAMP`` literal reads in the session zone and overflows west of UTC.
    greatest_timestamp_sql: ClassVar[str] = "CAST('+294247-01-10 04:00:54.775807' AS TIMESTAMP_NTZ)"
    greatest_timestamp_tz_sql: ClassVar[Optional[str]] = "CAST('+294247-01-10 04:00:54.775807Z' AS TIMESTAMP)"
    enforces_unique_keys: ClassVar[bool] = False
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "REPEAT", "LPAD", "RPAD", "REVERSE", "CONCAT_WS", "ASCII", "SPLIT_PART", "PI", "CBRT", "GREATEST", "LEAST",
    })
    ilike_native: ClassVar[bool] = True
    regex_flavour: ClassVar[Optional[RegexFlavour]] = JAVA
    native_lists: ClassVar[bool] = True
    array_agg_drops_nulls: ClassVar[bool] = True
    array_cast_types: ClassVar[bool] = True
    windowed_holistic: ClassVar[frozenset[str]] = frozenset({"median", "percentile_cont"})
    explain_prefix: str | None = "EXPLAIN EXTENDED"
    log10_native: bool = True
    log2_native: bool = True
    max_identifier_bytes: int | None = None  # unbounded
    approx_count_distinct_native: bool = True
    approx_percentile_native: bool = True
    row_number_needs_order: bool = True

    def rewrite_statement(self, statement: Expression) -> Expression:
        """``PERCENTILE_DISC`` ranked (Spark's orders numbers only); a windowed ``PERCENTILE_CONT`` as the exact
        ``PERCENTILE`` (sqlglot would write the approximate one)."""
        statement = split_percentile_selects(statement.copy(), columns=lambda node: (
            discrete_percentile if isinstance(node.this, exp.PercentileDisc) else None))
        return _rewritten(statement, _exact_percentile)

    def build_percentile(
        self, p: Expression, col_expr: Expression, *, input_type: Optional[DataType] = None,
    ) -> Expression:
        """The exact ``PERCENTILE(col, p)``."""
        return exp.Quantile(this=col_expr.copy(), quantile=p.copy())

    # -- Casts ------------------------------------------------------------------------------------

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        return _try_cast(as_text(value), to)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,  # NOSONAR(S1172) — hook signature
    ) -> Optional[Expression]:
        """``ROUND`` takes a constant digit count only, and rounds a DOUBLE by its shortest decimal text."""
        return self.exact_tie_round(value, digits) if floating or literal_int(digits) is None else None

    def quotient_dividend_type(self, scale: int, *, dividend: Expression) -> exp.DataType:
        """A dividend of a declared DECIMAL type keeps only its integer digits: Spark cuts a quotient's scale where
        its precision would pass 38 digits."""
        declared = _declared_decimal(dividend)
        if declared is None or declared[0] - declared[1] + scale > FIXED_DECIMAL_PRECISION:
            return super().quotient_dividend_type(scale, dividend=dividend)
        return self.decimal_type(declared[0] - declared[1] + scale, scale)

    def build_sign(self, value: Expression) -> Expression:
        """An integer: ``SIGN`` is a DOUBLE."""
        return case((exp.GT(this=value.copy(), expression=lit(0)), lit(1)),
                    (exp.LT(this=value.copy(), expression=lit(0)), lit(-1)), default=lit(0))

    def build_trunc(self, value: Expression, digits: Expression, *, integer: bool) -> Expression:
        """There is no numeric ``TRUNC``."""
        return self.rounded_trunc(value, digits, integer=integer, exact=literal_int(digits) is None)

    def truncate(self, value: Expression) -> Expression:
        positive = exp.GTE(this=value.copy(), expression=lit(0))
        return case((positive, exp.Floor(this=value.copy())), default=exp.Ceil(this=value.copy()))

    # -- Text -------------------------------------------------------------------------------------

    def code_point_char(self, n: Expression) -> Expression:
        """``chr`` is a byte here: the character decoded from the code point's UTF-8 bytes."""
        return anon("DECODE", anon("UNHEX", _utf8_hex(n)), lit("UTF-8"))

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_LIKE", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        """``REGEXP_EXTRACT`` is ``''`` on no match and for a skipped group: NULL unless the pattern matches."""
        extracted = anon("REGEXP_EXTRACT", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                         lit(group))
        return case((self.build_regexp_like(value, pattern, case_insensitive), extracted))

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                    self.replacement_text(replacement))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_COUNT", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        """``GET_JSON_OBJECT``, which reads an object or an array as its text: NULL where ``FROM_JSON`` finds one."""
        container = exp.Or(this=is_not_null(_leaf(value, path, leaf_type="map<string,string>")),
                           expression=is_not_null(_leaf(value, path, leaf_type="array<string>")))
        return case((container, exp.Null()), default=anon("GET_JSON_OBJECT", value, lit(_spark_path(path))))

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        """``FROM_JSON`` reads only a JSON number as a ``double``."""
        return _leaf(value, path, leaf_type="double")

    # -- Lists ------------------------------------------------------------------------------------

    def list_length(self, values: Expression) -> Expression:
        """``ARRAY_SIZE``: ``SIZE`` of NULL is -1 on Spark 3.5."""
        return anon("ARRAY_SIZE", values)

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        return anon("ARRAY_SORT", anon("ARRAY_DISTINCT", non_null_elements(values)))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], leading: bool,
        positioned: bool = False,
    ) -> ListRelation:
        """``EXPLODE`` (``POSEXPLODE`` when positioned) of the non-NULL elements, in a SELECT list: the statement
        holds no table function."""
        kept = non_null_elements(values)
        if positioned:
            offset = mint("p", taken=(LIST_VALUE, LIST_POSITION))
            exploded = exp.Aliases(this=anon("POSEXPLODE", kept),
                                   expressions=[exp.to_identifier(offset), exp.to_identifier(LIST_VALUE)])
            position = exp.Add(this=exp.column(offset), expression=lit(1))
            rows = exp.select(exp.column(LIST_VALUE), position.as_(exp.to_identifier(LIST_POSITION))).from_(
                exp.Subquery(this=exp.select(exploded)))
        else:
            rows = exp.select(exp.alias_(anon("EXPLODE", kept), exp.to_identifier(LIST_VALUE)))
        table_alias = exp.TableAlias(this=alias.copy())
        if leading:
            return ListRelation(relation=exp.Subquery(this=rows, alias=table_alias))
        return ListRelation(relation=exp.Lateral(this=exp.Subquery(this=rows), alias=table_alias))

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        return anon("ARRAY_CONTAINS", non_null_elements(values), value)

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """``EXISTS(values, e -> predicate(e))``: Spark 3.5 fails a correlated ``EXPLODE`` inside a subquery."""
        matched = anon("EXISTS", non_null_elements(values), element_lambda(predicate, alias=alias))
        return exp.Coalesce(this=matched, expressions=[exp.false()])

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return anon("ARRAYS_OVERLAP", non_null_elements(values), non_null_elements(other))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        missing = anon("ARRAY_EXCEPT", non_null_elements(other), values)
        return exp.EQ(this=anon("ARRAY_SIZE", missing), expression=lit(0))

    def result_readers(
        self, description: Sequence[Any], *, column_types: Sequence[str] = (),  # NOSONAR(S1172) — unread here
    ) -> dict[int, Callable[[Any], Any]]:
        """The Thrift server returns an ``ARRAY`` cell as its JSON text."""
        return {i: _json_list for i, d in enumerate(description) if d[1] == "ARRAY"}

    def result_statement(self, statement: Expr, *, lists: Mapping[str, Optional[DataType]]) -> Expr:
        """Each outer list column as ``TO_JSON`` text, timestamps to the microsecond: the Thrift server's own text of a
        list quotes no date and escapes no quote. No query sorts by a list."""
        if not lists or not isinstance(statement, exp.Select):
            return statement
        statement = statement.copy()
        projections = []
        for projection in statement.expressions:
            name = projection.alias_or_name
            if name in lists:
                value = projection.this if isinstance(projection, exp.Alias) else projection
                projection = exp.alias_(anon("TO_JSON", value, _JSON_OPTIONS), exp.to_identifier(name, quoted=True))
            projections.append(projection)
        statement.set("expressions", projections)
        return statement

    def list_cells(
        self, rows: list[dict[str, Any]], *, columns: Mapping[str, Optional[DataType]],
    ) -> list[dict[str, Any]]:
        """Each list cell's JSON text as a list of its element type's values."""
        if not columns:
            return rows
        return [{**row, **{c: _json_cell(row[c], element) for c, element in columns.items() if c in row}}
                for row in rows]

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        kept = exp.Filter(this=exp.ArrayAgg(this=exp.Distinct(expressions=[value.copy()])),
                          expression=exp.Where(this=is_not_null(value)))
        return exp.Coalesce(this=anon("ARRAY_SORT", kept), expressions=[self.empty_list()])

    def build_array_agg(
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        """Each input gathered in a struct (``ARRAY_AGG`` drops NULLs), sorted by a comparator over its keys, NULL when
        none is gathered; a DISTINCT orders by ``value`` itself."""
        keys = [] if distinct else [o.value for o in order]
        fields = [value, *keys]
        row = anon("NAMED_STRUCT", *(e for i, f in enumerate(fields) for e in (lit(_field(i)), f)))
        gathered: Expression = anon("COLLECT_SET" if distinct else "COLLECT_LIST", row)
        if mask is not None:
            gathered = exp.Filter(this=gathered, expression=exp.Where(this=mask.copy()))
        scope = (*fields, *(() if mask is None else (mask,)))
        if order:
            sorted_by = [(0 if distinct else i + 1, o) for i, o in enumerate(order)]
            gathered = anon("ARRAY_SORT", gathered, _comparator(sorted_by, scope=scope))
        each = exp.to_identifier(fresh_name("s", *scope))
        values = anon("TRANSFORM", gathered, exp.Lambda(this=_struct_field(each, 0), expressions=[each]))
        return case((exp.GT(this=anon("ARRAY_SIZE", gathered), expression=lit(0)), values))

    # -- Dates ------------------------------------------------------------------------------------

    _EXTRACT_FIELDS: ClassVar[dict[DatePart, str]] = {
        **SqlDialect._EXTRACT_FIELDS,
        DatePart.ISO_YEAR: "YEAROFWEEK", DatePart.DAY_OF_WEEK: "DAYOFWEEK_ISO", DatePart.DAY_OF_YEAR: "DOY",
    }

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """The bucket in civil time, from the date's ``TRUNC`` and the clock fields: ``DATE_TRUNC`` reads a naive
        value as an instant in the session's zone, moving a time its daylight-saving gap skips."""
        if granularity is TimeGranularity.WEEK_SUNDAY:
            return super().build_date_trunc(col_expr=col_expr, granularity=granularity, operand=operand)
        value = self._timestamp_operand(col_expr)
        day: Expression = exp.Cast(this=value.copy(), to=exp.DataType.build("DATE"))
        if granularity in SUB_DAY_GRANULARITIES:
            units = _CLOCK_UNITS[: _CLOCK_UNITS.index(_DATE_TRUNC_UNITS[granularity]) + 1]
            count: Expression = anon(units[0], value.copy())
            for unit in units[1:]:  # Horner: ((h * 60) + m) * 60 + s
                count = exp.Add(this=exp.Mul(this=exp.Paren(this=count), expression=lit(60)),
                                expression=anon(unit, value.copy()))
            return anon("TIMESTAMPADD", exp.var(units[-1]), count, self.promote_to_timestamp(day))
        if granularity is not TimeGranularity.DAY:
            day = anon("TRUNC", day, lit(_DATE_TRUNC_UNITS[granularity]))
        return day if operand is DataType.DATE else self.promote_to_timestamp(day)

    def epoch_part(self, expr: Expression) -> Expression:
        """Microseconds from the epoch's wall clock to ``expr``'s, in seconds."""
        epoch = exp.Cast(this=lit("1970-01-01 00:00:00"), to=self.naive_timestamp_type())
        micros = anon("TIMESTAMPDIFF", exp.var("MICROSECOND"), epoch, expr)
        return exp.Div(this=exp.Cast(this=micros, to=exp.DataType.build("DOUBLE")), expression=exp.Literal.number("1e6"))

    def millisecond_part(self, expr: Expression) -> Expression:
        """``EXTRACT(SECOND)`` keeps the fraction: its milliseconds, truncated."""
        seconds = exp.Extract(this=exp.var("SECOND"), expression=expr)
        whole = exp.Cast(this=exp.Floor(this=exp.Mul(this=seconds, expression=lit(1000))),
                         to=exp.DataType.build("BIGINT"))
        return exp.Cast(this=exp.Mod(this=whole, expression=lit(1000)), to=exp.DataType.build("INT"))

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        """``DATEDIFF``: a DATE less a DATE is an interval here."""
        return anon("DATEDIFF", exp.Cast(this=end, to=exp.DataType.build("DATE")),
                    exp.Cast(this=start, to=exp.DataType.build("DATE")))

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        return anon("TIMESTAMPDIFF", exp.var("SECOND"), start, end)

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """A DATE moves as the naive timestamp (a DATE plus a day interval would be an instant)."""
        if operand is not DataType.DATE:
            return super().build_date_add(expr=expr, count=count, unit=unit, operand=operand)
        moved = super().build_date_add(expr=self.promote_to_timestamp(expr), count=count, unit=unit,
                                       operand=DataType.DATETIME)
        return moved if unit in SUB_DAY_GRANULARITIES else self.demote_to_date(moved)

    def _interval(self, amount: int, unit: exp.Var) -> exp.Interval:
        """A week as seven days: ``WEEK`` is no ANSI interval unit."""
        if unit.name.upper() == "WEEK":
            return exp.Interval(this=exp.Literal.number(amount * 7), unit=exp.var("DAY"))
        return super()._interval(amount, unit)

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        """``EXPLODE(SEQUENCE(0, size - 1))``: Spark 3.5 has no recursive CTE."""
        explode = anon("EXPLODE", anon("SEQUENCE", lit(0), lit(size - 1))).as_("i")
        return exp.select(exp.column("i")).from_(exp.Subquery(
            this=exp.select(explode), alias=exp.TableAlias(this=exp.to_identifier("_seq"))))


def _rewritten(tree: Expression, fn: Callable[[Expr], Expr]) -> Expression:
    """``tree.transform(fn)``, which keeps an expression an expression."""
    out = tree.transform(fn)
    assert isinstance(out, Expression)
    return out


def _declared_decimal(value: Expression) -> Optional[tuple[int, int]]:
    """``(precision, scale)`` of a value cast to a DECIMAL with both written, else ``None``."""
    while isinstance(value, exp.Paren):
        value = value.this
    parts = decimal_parts(value.to) if isinstance(value, exp.Cast) else None
    if parts is None or parts[0] is None or parts[1] is None:
        return None
    return parts[0], parts[1]


def _field(i: int) -> str:
    return f"f{i}"


def _struct_field(row: exp.Identifier, i: int) -> Expression:
    return exp.Dot(this=exp.column(row.copy()), expression=exp.to_identifier(_field(i)))


def _comparator(keys: Sequence[tuple[int, ArrayAggOrder]], *, scope: Sequence[Expression]) -> exp.Lambda:
    """``(l, r) -> -1 | 0 | 1`` ordering two gathered structs by ``keys`` (field index, order), NULLs placed as each
    key says."""
    left, right = (exp.to_identifier(fresh_name(n, *scope)) for n in ("l", "r"))
    branches = []
    for i, key in keys:
        lv, rv = _struct_field(left, i), _struct_field(right, i)
        first = -1 if key.nulls_first else 1
        before = 1 if key.descending else -1
        branches += [
            (exp.and_(is_null(lv), is_not_null(rv)), lit(first)), (exp.and_(is_not_null(lv), is_null(rv)), lit(-first)),
            (exp.LT(this=lv.copy(), expression=rv.copy()), lit(before)),
            (exp.GT(this=lv.copy(), expression=rv.copy()), lit(-before)),
        ]
    return exp.Lambda(this=case(*branches, default=lit(0)), expressions=[left, right])


def _exact_percentile(node: Expr) -> Expr:
    """A remaining ``PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY v)`` as ``PERCENTILE(v, p)``."""
    if not (isinstance(node, exp.WithinGroup) and isinstance(node.this, exp.PercentileCont)):
        return node
    ordered = node.expression.expressions[0]
    p = node.this.this
    return exp.Quantile(this=ordered.this, quantile=complement_fraction(p) if ordered.args.get("desc") else p)


class SparkDialect(SparkFamilyDialect):
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.Literal: escaped_strings(string_escapes(letters="0btnrZ", numeric=octal_escape))}
    sqlglot_name: str = "spark"
    database_name: ClassVar[str] = "Spark"
    #: The Hive metastore stores database and table names lower-cased; Spark reserves no system database name.
    name_equality: ClassVar[NameEquality] = NameEquality(
        schemas=LevelEquality(rule="lower"), tables=LevelEquality(rule="lower"),
    )
    zoned_timestamp_db_types: ClassVar[frozenset[str]] = frozenset({"TIMESTAMP", "TIMESTAMP_LTZ"})
    time_of_day_parts: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"spark"})
    tier1: ClassVar[bool] = True
    offline_placeholders: ClassVar[Mapping[str, str]] = {"host": "offline", "username": "offline"}
    sa_backend_names: frozenset[str] = frozenset({_IMPALA})
    url_scheme: str | None = _IMPALA
    install_extra: str | None = "spark"
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "schema_name", "username", "password", "tls", "ca_certificate", "transport", "http_path",
        "auth_mechanism", "connect_timeout",
    })

    def rewrite_statement(self, statement: Expression) -> Expression:
        """SLayer's naive timestamp is ``TIMESTAMP_NTZ``: a bare ``TIMESTAMP`` is an instant here."""
        return _rewritten(super().rewrite_statement(statement), _naive_timestamp)

    def naive_timestamp_type(self) -> exp.DataType:
        return exp.DataType.build("TIMESTAMPNTZ")

    def author_cast_type(self, built: exp.DataType, *, parts: CastTypeParts) -> exp.DataType:
        """An author's plain ``TIMESTAMP`` is naive, as everywhere; Spark reads it as its instant."""
        if parts.words not in _NAIVE_WORDS:
            return built
        return built.transform(lambda n: self.naive_timestamp_type() if (
            isinstance(n, exp.DataType) and n.this is exp.DataType.Type.TIMESTAMPTZ) else n)

    # -- Time zones -------------------------------------------------------------------------------

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``CONVERT_TIMEZONE(S, Q, v)``; an instant from its UTC wall clock, counted from the epoch so the session's
        zone never enters."""
        if source is None:
            value, source = self._utc_wall_clock(value), ZoneInfo("UTC")
        else:
            value = exp.Cast(this=value, to=self.naive_timestamp_type())
        return anon("CONVERT_TIMEZONE", zone_name(source), zone_name(target), value)

    def _utc_wall_clock(self, instant: Expression) -> Expression:
        """The instant's UTC wall clock: its microseconds from the epoch added to the epoch's wall clock as days,
        seconds and microseconds (``TIMESTAMPADD`` counts in an ``INT``)."""
        micros = anon("UNIX_MICROS", instant)
        rest = exp.Mod(this=micros, expression=lit(_MICROS_PER_DAY))
        moved: Expression = exp.Cast(this=lit("1970-01-01 00:00:00"), to=self.naive_timestamp_type())
        for unit, count in (("DAY", exp.IntDiv(this=micros.copy(), expression=lit(_MICROS_PER_DAY))),
                            ("SECOND", exp.IntDiv(this=exp.Paren(this=rest), expression=lit(1_000_000))),
                            ("MICROSECOND", exp.Mod(this=exp.Paren(this=rest.copy()), expression=lit(1_000_000)))):
            moved = anon("TIMESTAMPADD", exp.var(unit), count, moved)
        return moved

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=lit(f"{iso_text(value)}+00:00"), to=exp.DataType(this=exp.DataType.Type.TIMESTAMPTZ))

    # -- Time of day: canonical text ``HH:MM:SS.ffffff`` -------------------------------------------

    def time_of_day_type(self) -> exp.DataType:
        return exp.DataType.build("TEXT")

    def cast_type_renders(self, data_type: exp.DataType) -> bool:
        """A ``TIME`` cast is never rendered: it builds text."""
        if data_type.this is exp.DataType.Type.TIME:
            return time_precision(data_type) in (None, 6)
        return super().cast_type_renders(data_type)

    def build_time_literal(self, value: time) -> Expression:
        return lit(value.strftime("%H:%M:%S.%f"))

    def build_current_time(self) -> Expression:
        return anon("DATE_FORMAT", self.build_current_timestamp(), lit(_CLOCK_FORMAT))

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """A timestamp's clock as text; text checked and made canonical (a plain cast of text naming no time of day
        fails the statement)."""
        if source is DataType.TIME:
            return value
        if source is DataType.DATETIME:  # its civil clock: DATE_FORMAT reads it in the session's zone
            return _canonical_clock(anon("SUBSTRING_INDEX", exp.Cast(this=value, to=exp.DataType.build("STRING")),
                                         lit(" "), lit(-1)))
        if source is not None:
            return anon("DATE_FORMAT", value, lit(_CLOCK_FORMAT))
        text = as_text(value)
        valid = self.build_regexp_like(text, parse_regex(TIME_OF_DAY_TEXT), False)
        if try_:
            return case((valid, _canonical_clock(text)))
        failed = anon("RAISE_ERROR", anon("CONCAT", lit("Not a time of day: "), text.copy()))
        return case((is_null(text), exp.Null()), (valid, _canonical_clock(text)), default=failed)

    def build_time_text(self, value: Expression) -> Expression:
        return trimmed_fraction(value)

    def build_time_part(self, part: DatePart, expr: Expression) -> Expression:
        start = {DatePart.HOUR: 1, DatePart.MINUTE: 4, DatePart.SECOND: 7}[part]
        return exp.Cast(this=anon("SUBSTR", expr, lit(start), lit(2)), to=exp.DataType.build("INT"))

    def read_time_of_day(self, column: Expression) -> Expression:
        """Stored text naming a time of day, made canonical; any other text as stored."""
        valid = self.build_regexp_like(column, parse_regex(TIME_OF_DAY_TEXT), False)
        return case((valid, _canonical_clock(column)), default=column.copy())

    # -- Statement timeout ------------------------------------------------------------------------

    def statement_timeout(self, timeout_seconds: int) -> Expression | None:
        """The Thrift server's session setting, sent once per connection and value."""
        return exp.Set(expressions=[exp.SetItem(this=exp.EQ(
            this=exp.var(_TIMEOUT_SETTING), expression=exp.Literal.number(timeout_seconds)))])

    # -- Connection -------------------------------------------------------------------------------

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host; a known transport and mechanism; an HTTP path only over HTTP; a user for PLAIN, and a password too
        for LDAP (impyla otherwise sends the server's operating-system user). A URL
        names impyla (PyHive's Hive dialect takes no connect limit and no CA file) and verifies its TLS."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            if not referenced(datasource=datasource, field="connection_string"):
                _check_url(datasource, make_url(datasource.connection_string))
            return warnings
        require(datasource, "host")
        require_choice(datasource, "transport", choices=_TRANSPORTS)
        require_choice(datasource, "auth_mechanism", choices=_MECHANISMS)
        if datasource.http_path and datasource.transport != "http" and not referenced(datasource=datasource, field="transport"):
            raise refusal(datasource, "http_path", reason="http_path applies only with transport: http")
        if referenced(datasource=datasource, field="auth_mechanism"):
            return warnings
        if datasource.auth_mechanism == "ldap":
            require(datasource, "username", "password")
        elif datasource.auth_mechanism in (None, "plain"):
            require(datasource, "username")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        return URL.create(
            _IMPALA, username=datasource.username, password=datasource.password or None, host=datasource.host,
            port=datasource.port or _DEFAULT_PORTS[datasource.transport or "binary"],
            database=persisted_schema_part(datasource.schema_name, dialect=self, catalog=None),
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """impyla's options as connect arguments, TLS verified; a raw URL gets the connect limit, the CA and its
        switches as booleans."""
        url = make_url(connection_string)
        typed = not datasource.connection_string
        tls = datasource.tls if typed else url_flag(url, "use_ssl")
        pem = datasource.ca_certificate if tls else None
        switches = {} if typed else {name: bool(url_flag(url, name)) for name in _SWITCHES}
        url = url.difference_update_query(switches)

        def build(ca_path: str | None) -> sa.Engine:
            connect_args: dict[str, Any] = {"timeout": self.connect_limit(datasource), **switches}
            if typed:
                connect_args.update(self._typed_args(datasource))
            if tls:
                connect_args["ca_cert"] = ca_path
            engine = sa.create_engine(url, **connection_policy.engine_kwargs(
                url=url, dialect=self, datasource=datasource, connect_args=connect_args,
            ))
            sa_event.listen(engine, "do_connect", _bounded_http_exchanges(connect_args["timeout"]))
            return engine

        return ca_files.built_with_ca(pem, build)

    def reflect_table_exists(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,
    ) -> bool:
        """Whether ``location`` is listed, compared by Spark's name equality (impyla's ``has_table`` is exact)."""
        schema = self.inspector_schema(location.schema_location)
        key = self.name_equality.table_key(location.name, schema=schema)
        return any(self.name_equality.table_key(name, schema=schema) == key
                   for name in inspector.get_table_names(schema=schema) or [])

    def reflect_columns(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,  # NOSONAR(S1172) — hook signature
        catalog: str | None,
    ) -> list[ReflectedColumn]:
        """``DESCRIBE``'s own types and comments: impyla's Inspector types no array and reads ``TIMESTAMP_NTZ`` as an
        instant."""
        rows = fetch(connection, exp.Describe(this=exp.table_(table, db=schema)), dialect=self.sqlglot_name)
        return [
            column_from_type_string(
                name=name, data_type=data_type, comment=comment, zoned_types=self.zoned_timestamp_db_types,
                json_types=self.json_db_types, instant=self.is_instant_db_type,
            )
            for name, data_type, comment in _described_columns(rows)
        ]

    def reflect_table_comment(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        location: TableLocation,
    ) -> str | None:
        """The ``Comment`` row of ``DESCRIBE EXTENDED``'s table information."""
        statement = exp.Describe(this=exp.table_(location.name, db=location.schema_name), style="EXTENDED")
        rows = fetch(connection, statement, dialect=self.sqlglot_name)
        detail = next((i for i, row in enumerate(rows) if str(row[0]).startswith("# Detailed Table")), len(rows))
        return next((clean_comment(row[1]) for row in rows[detail:] if row[0] == "Comment"), None)

    def describe_result_statement(self, probe: exp.National) -> Expression | None:
        """``DESCRIBE QUERY``: the cursor names every timestamp ``TIMESTAMP``."""
        return exp.Command(this="DESCRIBE", expression=f"QUERY {probe.name}")

    def read_result_description(self, rows: list[dict[str, Any]]) -> dict[str, ResultColumnType]:
        return {
            row["col_name"]: (ResultColumnType(type=DataType.DATETIME_TZ, db_type=row["data_type"])
                              if self.is_instant_db_type(row["data_type"])
                              else result_column_type_of_name(row["data_type"]))
            for row in rows
        }

    def credentials_rejected(self, exc: BaseException) -> bool:
        return _REJECTED_LOGIN in str(exc)

    def statement_timed_out(self, exc: BaseException) -> bool:
        return str(exc) == _TIMED_OUT_MESSAGE

    def _typed_args(self, datasource: DatasourceConfig) -> dict[str, Any]:
        args: dict[str, Any] = {"auth_mechanism": _MECHANISMS[datasource.auth_mechanism or "plain"]}
        if datasource.transport == "http":
            args.update(use_http_transport=True, http_path=datasource.http_path or "")
        if datasource.tls:
            args.update(use_ssl=True, verify_cert=True)
        return args


def _described_columns(rows: list[tuple[Any, ...]]) -> list[tuple[str, str, Optional[str]]]:
    """``DESCRIBE``'s column rows: those before its first blank or ``#`` section row (one with no type; a column may be
    named ``#…``)."""
    columns = []
    for name, data_type, comment, *_ in rows:
        if not name or (str(name).startswith("#") and not data_type):
            break
        columns.append((str(name), str(data_type), comment))
    return columns


def _naive_timestamp(node: Expr) -> Expr:
    if isinstance(node, exp.DataType) and node.this is exp.DataType.Type.TIMESTAMP:
        return exp.DataType.build("TIMESTAMPNTZ")
    return node
