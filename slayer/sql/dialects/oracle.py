"""OracleDialect: thin-mode ``oracledb``."""

from __future__ import annotations

import re
import ssl
from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
import sqlalchemy.event as sa_event
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.connection import require, require_one, unverified_tls, url_option
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.reflection import recover
from slayer.sql.errors import SqlClientError

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_TCPS = "tcps"
_DEFAULT_PORT = 1521
_REJECTED_CREDENTIALS = "ORA-01017"
#: A connect descriptor's host-name matching switch; oracledb reads any value but these as off.
_DN_MATCH = re.compile(r"SSL_SERVER_DN_MATCH\s*=\s*([^)\s]*)", re.IGNORECASE)
_DN_MATCH_ON = frozenset({"on", "yes", "true"})
_PROTOCOL = re.compile(r"PROTOCOL\s*=\s*([^)\s]*)", re.IGNORECASE)
#: A name Oracle reads unquoted, upper-casing it: a letter of any script, then letters, digits, ``_``, ``$``, ``#``.
_PLAIN_IDENTIFIER = re.compile(r"[^\W\d_][\w$#]*")
_CURRENT_SCHEMA_SQL = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual"


def _over_tcps(url: URL) -> bool:
    """TCPS by the ``protocol`` option, or by a descriptor in ``dsn`` or the host."""
    descriptors = (url_option(url, "dsn") or "", url.host or "")
    protocols = [url_option(url, "protocol") or ""] + [p for d in descriptors for p in _PROTOCOL.findall(d)]
    return any(protocol.lower() == _TCPS for protocol in protocols)


def _stored_schema(name: str) -> str:
    """``schema_name`` as Oracle stores it: a plain name upper-cased, any other as written."""
    return name.upper() if _PLAIN_IDENTIFIER.fullmatch(name) else name


def pin_default_schema(engine: sa.Engine, *, schema: str) -> None:
    """Make ``schema`` the engine's default for Inspector calls given none, replacing the login user's schema
    SQLAlchemy stores at first connect, before the session's current schema is set."""

    @sa_event.listens_for(engine, "connect")
    def _slayer_default_schema(_dbapi_connection: Any, _connection_record: Any) -> None:
        engine.dialect.default_schema_name = engine.dialect.normalize_name(schema)


def _descriptor_skips_dn_match(descriptor: str | None) -> bool:
    return any(value.lower() not in _DN_MATCH_ON for value in _DN_MATCH.findall(descriptor or ""))


def _skips_dn_match(url: URL) -> bool:
    """Host-name matching off as oracledb reads it: the option, or a descriptor in ``dsn`` or the host."""
    option = url_option(url, "ssl_server_dn_match")
    if option is not None and option.lower() not in _DN_MATCH_ON:
        return True
    return _descriptor_skips_dn_match(url_option(url, "dsn")) or _descriptor_skips_dn_match(url.host)


class OracleDialect(SqlDialect):
    sqlglot_name: str = "oracle"
    native_lists: ClassVar[bool] = False
    database_name: ClassVar[str] = "Oracle"
    ds_type_aliases: frozenset[str] = frozenset({"oracle"})
    sa_backend_names: frozenset[str] = frozenset({"oracle"})
    url_scheme: str | None = "oracle+oracledb"
    install_extra: str | None = "oracle"
    explain_prefix: str | None = "EXPLAIN PLAN FOR"
    explain_postfix: str = ""
    # Oracle has neither LOG10 nor LOG2 as single-arg functions — keep
    # the canonical 2-arg LOG(base, x) form.
    log10_native: bool = False
    log2_native: bool = False
    row_number_needs_order: bool = True
    max_identifier_bytes: int | None = 128  # 12.2+; pre-12.2 (30) not modelled
    # Anonymous: sqlglot re-emits a parsed APPROX_COUNT_DISTINCT as its
    # Presto-family APPROX_DISTINCT canonical, which is not an Oracle function.
    approx_count_distinct_anonymous_name: str | None = "APPROX_COUNT_DISTINCT"
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "username", "password", "service_name", "sid", "schema_name", "tls", "ca_certificate",
        "connect_timeout",
    })

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """Oracle has no ``IS NOT DISTINCT FROM`` — emit the expanded
        ``a = b OR (a IS NULL AND b IS NULL)``."""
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
        engine = sa.create_engine(url, pool_pre_ping=True, connect_args=connect_args)
        if datasource.schema_name:
            pin_default_schema(engine, schema=_stored_schema(datasource.schema_name))
        return engine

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

    def apply_session_overrides(self, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        """``schema_name`` as the session's current schema: a plain name unquoted, any other as one quoted identifier."""
        name = datasource.schema_name
        if not name:
            return
        schema = exp.to_identifier(name, quoted=not _PLAIN_IDENTIFIER.fullmatch(name)).sql(dialect=self.sqlglot_name)
        try:
            with dbapi_connection.cursor() as cursor:
                cursor.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {schema}")
        except Exception as exc:
            raise SqlClientError(
                f"Datasource {datasource.name!r}: its schema_name {name!r} could not be made the current schema: {exc}"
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
