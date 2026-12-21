"""OracleDialect: thin-mode ``oracledb``, read-only per session from 23ai and per transaction before."""

from __future__ import annotations

import re
import ssl
from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.sql.dialects.schema_names import listing_has, persisted_schema_location
from slayer.sql import connection_policy
from slayer.sql.dialects.base import (
    SET_TRANSACTION_READ_ONLY,
    TIER2_LIBRARY,
    TIER2_NATIVE_FUNCTIONS,
    IdentifierFolding,
    NativeFn,
    ServerProfile,
    SqlDialect,
)
from slayer.sql.dialects.connection import refusal, require, require_one, unverified_tls, url_option
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.reflection import CatalogConnection, NameEquality, SchemaLocation, col, fetch, recover, relation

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
#: A name Oracle reads unquoted, upper-casing it: a letter of any script, then letters, digits, ``_``, ``$``, ``#``.
_PLAIN_IDENTIFIER = re.compile(r"[^\W\d_][\w$#]*")
_CURRENT_SCHEMA_SQL = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM SYS.DUAL"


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
    unquoted_name: ClassVar[re.Pattern[str] | None] = _PLAIN_IDENTIFIER
    # Before 23ai.
    select_needs_from: ClassVar[bool] = True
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
