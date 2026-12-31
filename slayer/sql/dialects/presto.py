"""PrestoDialect: the Presto-family grammar, connected through PyHive."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time
from typing import TYPE_CHECKING, Any, ClassVar, Optional, Self
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.dialects.presto import Presto
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import DataType
from slayer.core.errors import TimeLiteralError
from slayer.core.regex_pattern import RegexPattern
from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files
from slayer.sql.dialects._presto_cells import cell_readers
from slayer.sql.dialects.base import (
    BuilderPin, GeneratorPin, integer_division, type_preserving_trunc,
    INT64_BOUNDS, PORTABLE_LIBRARY, NativeFn, TextFn, anon, as_text, case, is_null, lit, literal_int, trimmed_fraction,
    zone_name,
)
from slayer.sql.dialects.connection import referenced, refusal, require, unverified_tls, url_flag, url_option
from slayer.sql.dialects.reflection import (
    CatalogConnection, ObjectListing, ReflectedColumn, SchemaLocation, TableLocation, all_of, clean_comment, col,
    eq_literal, fetch, relation,
)
from slayer.sql.dialects.schema_names import persisted_schema_part
from slayer.sql.dialects.trino import PrestoFamilyDialect

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_HTTPS = "https"
_DEFAULT_CATALOG = "hive"  # PyHive's, when the URL names none
_DEFAULT_SCHEMA = "default"  # PyHive's, when the URL names none
#: Seconds between PyHive's requests for a running statement's next result (its default: 1).
_POLL_SECONDS = 0.05
_TIMEOUT_PROPERTY = "query_max_run_time"
_SESSION_PROPS = "session_props"
_ABSENT = object()
_PAGE_ROW = "_slayer_row"
_PAGE_KEY = "_slayer_page_key"
_FRACTION = re.compile(r"\d{2}:\d{2}:\d{2}\.(\d+)")
_TIMESTAMP_TYPES = frozenset({exp.DataType.Type.TIMESTAMP, exp.DataType.Type.DATETIME})
#: The "no such table" errors of a ``"<table>$properties"`` read: a connector without one, a table without one.
_NO_PROPERTIES = ("does not exist", "not found")


# Presto reads ``value AT TIME ZONE zone`` natively; sqlglot otherwise writes the function ``AT_TIMEZONE``.
Presto.Generator.TRANSFORMS.pop(exp.AtTimeZone, None)


def _over_https(url: URL) -> bool:
    return (url_option(url, "protocol") or "").lower() == _HTTPS


def _sub_millisecond(text: str) -> bool:
    """Whether a time text's fraction has a non-zero digit past the millisecond."""
    found = _FRACTION.search(text)
    return found is not None and bool(found.group(1)[3:].strip("0"))


def _refuse_sub_millisecond(text: str) -> None:
    if _sub_millisecond(text):
        raise TimeLiteralError(
            summary=f"'{text}' has digits past the millisecond, which Presto does not hold.",
            suggestion="Write the value to at most three fractional digits.",
        )


def _millisecond_text(value: datetime | time) -> str:
    """``value`` at millisecond precision; a sub-millisecond digit is refused."""
    _refuse_sub_millisecond(str(value))
    if isinstance(value, datetime):
        return value.isoformat(sep=" ", timespec="milliseconds" if value.microsecond else "seconds")
    return value.isoformat(timespec="milliseconds")


def _at_millisecond(now: datetime) -> datetime:
    return now.replace(microsecond=now.microsecond - now.microsecond % 1000)


def _text_literal(value: Expression) -> Optional[str]:
    return str(value.this) if isinstance(value, exp.Literal) and value.is_string else None


def _unused(name: str, *, taken: list[str]) -> str:
    """``name``, suffixed until no output column has it."""
    out = name
    while out in taken:
        out = f"_{out}"
    return out


def _paged(select: exp.Select, *, limit: Optional[int], offset: int) -> exp.Select:
    """``select``'s rows ``offset + 1 …`` (at most ``limit``) by ``ROW_NUMBER()`` over its order, in that order."""
    order = select.args.get("order")
    with_ = select.args.get("with_")
    inner = select.copy()
    inner.set("order", None)
    inner.set("with_", None)
    names = list(inner.named_selects)
    keys: list[exp.Ordered] = []
    for i, term in enumerate(order.expressions if order is not None else []):
        key = term.this
        if isinstance(key, exp.Literal) and key.is_int and 0 < int(key.this) <= len(names):
            name = names[int(key.this) - 1]
        elif isinstance(key, exp.Column) and not key.table and key.name in names:
            name = key.name
        else:
            name = _unused(f"{_PAGE_KEY}{i}", taken=names)
            inner = inner.select(exp.alias_(key.copy(), name, quoted=True))
        ordered = term.copy()
        ordered.set("this", exp.column(name, quoted=True))
        keys.append(ordered)
    row_number = exp.Window(this=exp.RowNumber(), order=exp.Order(expressions=keys) if keys else None)
    row_name = _unused(_PAGE_ROW, taken=names)
    numbered = exp.select(*(exp.column(n, quoted=True) for n in names), exp.alias_(row_number, row_name, quoted=True)) \
        .from_(exp.Subquery(this=inner, alias=exp.TableAlias(this=exp.to_identifier("_slayer_page"))))
    row = exp.column(row_name, quoted=True)
    bounds: list[Expression] = [exp.GT(this=row.copy(), expression=lit(offset))]
    if limit is not None:
        bounds.append(exp.LTE(this=row.copy(), expression=lit(offset + limit)))
    out = (exp.select(*(exp.column(n, quoted=True) for n in names))
           .from_(exp.Subquery(this=numbered, alias=exp.TableAlias(this=exp.to_identifier("_slayer_paged"))))
           .where(all_of(bounds)).order_by(row.copy()))
    if with_ is not None:
        out.set("with_", with_)
    return out


def _url_namespace(url: URL) -> tuple[str, str]:
    """The catalog and schema PyHive connects to for ``url``."""
    catalog, _, schema = (url.database or "").partition("/")
    return catalog or _DEFAULT_CATALOG, schema or _DEFAULT_SCHEMA


def _absent_properties(exc: BaseException, *, table: str) -> bool:
    text = str(exc)
    return f"{table}$properties" in text and any(phrase in text for phrase in _NO_PROPERTIES)


class PrestoDialect(PrestoFamilyDialect):
    builder_pins: ClassVar[dict[str, BuilderPin]] = {"DATE_TRUNC": type_preserving_trunc()}
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {exp.IntDiv: integer_division(cast_rounds=True)}
    greatest_date_sql: ClassVar[str] = "DATE '5881580-07-11'"
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP '292278994-08-17 07:12:55.807'"
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "presto"
    database_name: ClassVar[str] = "Presto"
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = PrestoFamilyDialect.native_functions - {"CONCAT_WS"}
    time_of_day_parts: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"presto"})
    tier1: ClassVar[bool] = True
    offline_placeholders: ClassVar[Mapping[str, str]] = {"host": "offline", "username": "offline"}
    url_scheme: str | None = "presto"
    install_extra: str | None = "presto"
    sa_backend_names: frozenset[str] = frozenset({"presto"})
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "username", "password", "catalog", "schema_name", "tls", "ca_certificate", "connect_timeout",
    })

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A user always; a password only over TLS; a URL that verifies the server."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            if not referenced(datasource=datasource, field="connection_string"):
                url = make_url(datasource.connection_string)
                if url.password and not _over_https(url):
                    raise refusal(datasource, "password", "tls",
                                  reason="its connection_string sends a password without https")
                if _over_https(url) and url_flag(url, "verify") is not True and "verify" in url.query:
                    raise unverified_tls(datasource, reason="turns certificate checks off")
            return warnings
        require(datasource, "host", "username")
        if datasource.password and not datasource.tls:
            raise refusal(datasource, "password", "tls", reason="a password travels only over TLS: set tls: true")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        schema = persisted_schema_part(datasource.schema_name, dialect=self, catalog=datasource.catalog)
        namespace = "/".join(p for p in (datasource.catalog or _DEFAULT_CATALOG, schema) if p)
        return URL.create(
            "presto", username=datasource.username, password=datasource.password or None, host=datasource.host,
            port=datasource.port, database=namespace, query={"protocol": _HTTPS} if datasource.tls else {},
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """Each HTTP request bounded by the connect limit; over https, verified against ``ca_certificate`` when set;
        polled every 50 ms. A URL's ``verify`` (only ever true here) is dropped: PyHive takes no such argument."""
        url = make_url(connection_string).difference_update_query(["verify"])
        pem = datasource.ca_certificate if _over_https(url) else None

        def build(ca_path: str | None) -> sa.Engine:
            requests_kwargs: dict[str, object] = {"timeout": self.connect_limit(datasource)}
            if ca_path is not None:
                requests_kwargs["verify"] = ca_path
            return sa.create_engine(url, **connection_policy.engine_kwargs(
                url=url, dialect=self, datasource=datasource,
                connect_args={"requests_kwargs": requests_kwargs, "poll_interval": _POLL_SECONDS},
            ))

        return ca_files.built_with_ca(pem, build)

    def url_current_catalog(self, *, url: URL) -> str | None:
        """No ``current_catalog`` here: the URL's catalog, else PyHive's default."""
        return _url_namespace(url)[0]

    def url_default_schema(self, *, url: URL) -> str | None:
        """No ``current_schema`` here: the URL's schema, else PyHive's default."""
        return _url_namespace(url)[1]

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:  # NOSONAR(S1172) — hook signature
        """The connection URL's schema (PyHive reports none); no SQL runs."""
        return self._url_schema(connection)

    def _url_schema(self, connection: CatalogConnection | None) -> str | None:
        url = getattr(getattr(connection, "engine", None), "url", None)
        return None if url is None else self.url_default_schema(url=url)

    def set_connection_timeout(self, dbapi_connection: Any, timeout_seconds: int) -> object:
        """``query_max_run_time`` in a copy of the connection's own session properties, which each cursor sends."""
        kwargs = dbapi_connection._kwargs
        prior = kwargs.get(_SESSION_PROPS, _ABSENT)
        kwargs[_SESSION_PROPS] = {**(prior if isinstance(prior, dict) else {}), _TIMEOUT_PROPERTY: f"{timeout_seconds}s"}
        return prior

    def restore_connection_timeout(self, dbapi_connection: Any, prior: object) -> None:
        kwargs = dbapi_connection._kwargs
        if prior is _ABSENT:
            kwargs.pop(_SESSION_PROPS, None)
        else:
            kwargs[_SESSION_PROPS] = prior

    def result_readers(
        self, description: Sequence[Any], *, column_types: Sequence[str] = (),  # NOSONAR(S1172) — unread here
    ) -> dict[int, Callable[[Any], Any]]:
        """PyHive returns temporal cells as text and arrays, maps and rows as JSON text."""
        return cell_readers(description)

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:
        """PyHive types no bounded string, decimal or array: the catalog's own type name does."""
        return self.columns_query(location)

    def columns_from_inspector(
        self, raw: list[dict[str, Any]], *, connection: CatalogConnection | None, inspector: Any,
        location: TableLocation,
    ) -> list[ReflectedColumn]:
        """PyHive's columns carry no comment: each comes from ``information_schema.columns``."""
        columns = super().columns_from_inspector(raw, connection=connection, inspector=inspector, location=location)
        if location.schema_name is None:
            location = location.model_copy(update={"schema_name": self._url_schema(connection)})
        comments = self._column_comments(connection=connection, location=location)
        return [c.model_copy(update={"comment": comments[c.name]}) if c.name in comments else c for c in columns]

    def column_comments_query(self, location: TableLocation) -> exp.Select | None:
        """``None`` for an unknown schema: a table name alone would match other schemas' tables."""
        if not location.schema_name:
            return None
        return (exp.select(col("column_name"), col("comment"))
                .from_(relation("columns", db="information_schema", catalog=self.information_schema_catalog(location)))
                .where(all_of([eq_literal(col("table_name"), location.name),
                               eq_literal(col("table_schema"), location.schema_name)])))

    def reflect_table_comment(
        self, *, connection: CatalogConnection | None, inspector: Any, location: TableLocation,
    ) -> str | None:
        """``"<table>$properties"``'s comment; a connector keeping no such table gives none."""
        properties = exp.Table(
            this=exp.to_identifier(f"{location.name}$properties", quoted=True),
            db=exp.to_identifier(location.schema_name, quoted=True) if location.schema_name else None,
            catalog=exp.to_identifier(location.catalog, quoted=True) if location.catalog else None,
        )
        try:
            rows = fetch(connection, exp.select(col("comment")).from_(properties), dialect=self.sqlglot_name)
        except Exception as exc:  # PyHive raises unwrapped on fetch
            if not _absent_properties(exc, table=location.name):
                raise
            return None
        return clean_comment(rows[0][0]) if rows else None

    def reflect_schema_objects(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation | None,
    ) -> ObjectListing:
        """By ``information_schema.tables``' type: PyHive lists every view as a table."""
        if location is None:
            default = self._url_schema(connection)
            if default is None:
                return super().reflect_schema_objects(connection=connection, inspector=inspector, location=location)
            location = SchemaLocation(name=default)
        catalog = exp.to_identifier(location.catalog, quoted=True) if location.catalog else None
        query = (exp.select(col("table_name"), col("table_type"))
                 .from_(relation("tables", db="information_schema", catalog=catalog))
                 .where(eq_literal(col("table_schema"), location.name)).order_by(col("table_name")))
        rows = fetch(connection, query, dialect=self.sqlglot_name)
        return ObjectListing(tables=[name for name, kind in rows if kind != "VIEW"],
                             views=[name for name, kind in rows if kind == "VIEW"])

    # Translations: Presto lacks functions Trino has, and holds milliseconds.

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("CARDINALITY", anon("REGEXP_EXTRACT_ALL", value, self.regex_text(
            pattern, case_insensitive=case_insensitive)))

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        """``concat_ws`` by ``array_join``, which skips NULL elements."""
        if fn != "concat_ws":
            return super().build_text_call(fn, args)
        separator = args[0]
        joined = anon("ARRAY_JOIN", exp.Array(expressions=[as_text(a) for a in args[1:]]), separator)
        return case((is_null(separator), exp.Null()), default=joined)

    def rewrite_library_ast(self, tree: Expression) -> Expression:
        return tree.transform(_based_log)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,
    ) -> Optional[Expression]:
        """A DOUBLE takes the exact-tie form (``ROUND`` is NaN past its exponents); an integer rounds to negative
        digits only as a DECIMAL."""
        if floating:
            return self.exact_tie_round(value, digits)
        known = literal_int(digits)
        if not integer or (known is not None and known >= 0):
            return None
        return exp.Round(this=exp.Cast(this=value.copy(), to=exp.DataType.build("DECIMAL(38, 0)")),
                         decimals=digits.copy())

    def build_trunc(self, value: Expression, digits: Expression, *, integer: bool) -> Expression:
        """``TRUNCATE(x, d)`` takes a DECIMAL and a DOUBLE; an integer keeps its type by remainder arithmetic."""
        if integer:
            return self.integer_trunc(value, digits)
        return anon("TRUNCATE", value, digits)

    def rewrite_statement(self, statement: Expression) -> Expression:
        """The BIGINT minimum does not parse as a literal: it is written ``(-9223372036854775807 - 1)``; a grouping key
        holding a lambda (refused there) groups by its select-list position."""
        rewritten = super().rewrite_statement(statement).transform(_bigint_minimum)
        for select in rewritten.find_all(exp.Select):
            _group_lambdas_by_position(select)
        return rewritten

    def zoned(self, *, zone: Optional[str], now: Optional[datetime]) -> Self:
        """The stage's "now" at millisecond precision."""
        return super().zoned(zone=zone, now=None if now is None else _at_millisecond(now))

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        if not isinstance(value, datetime) or not value.microsecond:
            return super().build_temporal_literal(value=value, dt=dt)
        return exp.Cast(this=lit(_millisecond_text(value)), to=self.naive_timestamp_type())

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=lit(f"{_millisecond_text(value)} UTC"),
                        to=exp.DataType.build("TIMESTAMP WITH TIME ZONE"))

    def build_author_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
        temporal: Optional[DataType] = None, decimal: bool = False,
    ) -> Expression:
        text = _text_literal(value)
        if text is not None and to.this in _TIMESTAMP_TYPES:
            _refuse_sub_millisecond(text)
        return super().build_author_cast(value, to, source=source, try_=try_, temporal=temporal, decimal=decimal)

    def build_time_literal(self, value: time) -> Expression:
        return exp.Cast(this=lit(_millisecond_text(value)), to=self.time_of_day_type())

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        text = _text_literal(value)
        if text is not None and source is None:
            _refuse_sub_millisecond(text)
        return super().build_time_cast(value, to, source=source, try_=try_)

    def build_time_text(self, value: Expression) -> Expression:
        """Presto writes three fractional digits: the zeros are trimmed."""
        return trimmed_fraction(as_text(value))

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``CAST(i AT TIME ZONE Q AS TIMESTAMP)``: ``i`` the instant, or a naive ``S`` wall clock's by offset
        arithmetic (Presto has no ``with_timezone`` and refuses the text cast of a skipped time)."""
        instant = value if source is None else _wall_clock_instant(value, zone=source)
        return exp.Cast(this=exp.AtTimeZone(this=instant, zone=zone_name(target)), to=self.naive_timestamp_type())

    def apply_pagination(self, select: exp.Select, *, limit: Optional[int], offset: Optional[int]) -> exp.Select:
        """A stock Presto server refuses ``OFFSET``: rows past it are numbered instead."""
        if not offset:
            return super().apply_pagination(select, limit=limit, offset=None)
        return _paged(select, limit=limit, offset=offset)


def _wall_clock_instant(value: Expression, *, zone: ZoneInfo) -> Expression:
    """The instant of ``zone`` wall clock ``value``: read as UTC (``u``), less ``zone``'s offset at ``u`` less its
    offset at ``u``; a skipped or repeated time takes one of its two offsets."""
    as_utc = exp.Cast(this=exp.DPipe(this=as_text(value), expression=lit(" UTC")),
                      to=exp.DataType.build("TIMESTAMP WITH TIME ZONE"))
    seconds = anon("TO_UNIXTIME", as_utc)

    def offset(at: Expression) -> Expression:
        def part(name: str, unit: int) -> Expression:
            return exp.Mul(this=anon(name, anon("FROM_UNIXTIME", at.copy(), zone_name(zone))), expression=lit(unit))
        return exp.Paren(this=exp.Add(this=part("TIMEZONE_HOUR", 3600), expression=part("TIMEZONE_MINUTE", 60)))

    estimate = exp.Sub(this=seconds.copy(), expression=offset(seconds))
    return anon("FROM_UNIXTIME", exp.Sub(this=seconds.copy(), expression=offset(estimate)), lit("UTC"))


def _group_lambdas_by_position(select: exp.Select) -> None:
    group = select.args.get("group")
    if group is None:
        return
    projected = [e.this if isinstance(e, exp.Alias) else e for e in select.expressions]
    keys = []
    for key in group.expressions:
        position = next((i for i, e in enumerate(projected) if e == key), None) if key.find(exp.Lambda) else None
        keys.append(key if position is None else exp.Literal.number(position + 1))
    group.set("expressions", keys)


_BIGINT_MINIMUM = str(-INT64_BOUNDS[0])


def _bigint_minimum(node: Expression) -> Expression:
    negated = node.this if isinstance(node, exp.Neg) else None
    if isinstance(negated, exp.Literal) and negated.is_number and negated.this == _BIGINT_MINIMUM:
        return exp.Paren(this=exp.Sub(this=exp.Neg(this=exp.Literal.number(INT64_BOUNDS[1])), expression=lit(1)))
    if isinstance(node, exp.Literal) and node.is_number and node.this == f"-{_BIGINT_MINIMUM}":
        return exp.Paren(this=exp.Sub(this=exp.Literal.number(-INT64_BOUNDS[1]), expression=lit(1)))
    return node


def _based_log(node: Expression) -> Expression:
    """``LOG(b, x)`` as ``LN(x) / LN(b)``: Presto's ``log`` is undefined; base 2 or 10 keeps its native alias."""
    if not isinstance(node, exp.Log) or node.args.get("expression") is None:
        return node
    base = node.this
    if isinstance(base, exp.Literal) and base.is_number and float(base.this) in (2, 10):
        return node
    return exp.Div(this=exp.Ln(this=node.expression.copy()), expression=exp.Ln(this=base.copy()))
