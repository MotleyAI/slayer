"""SparkDialect: a Spark Thrift server, connected through impyla only."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
from sqlalchemy import event as sa_event
from sqlalchemy.engine.url import URL, make_url

from slayer.sql.dialects.schema_names import persisted_schema_part
from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files
from slayer.sql.dialects.base import TIER2_LIBRARY, TIER2_NATIVE_FUNCTIONS, NativeFn, SqlDialect
from slayer.sql.dialects.connection import refusal, require, require_choice, unverified_tls, url_flag
from slayer.sql.dialects.reflection import CatalogConnection, LevelEquality, NameEquality, TableLocation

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


def _bounded_http_exchanges(limit: float) -> Callable[..., Any]:
    """A ``do_connect`` hook: impyla's HTTP transport ignores ``timeout`` but reopens per request with its own, and
    one attempt per exchange keeps a silent server's failure within the limit."""

    def do_connect(dialect: Any, _record: Any, cargs: Any, cparams: Any) -> Any:
        if cparams.get("use_http_transport"):
            cparams["retries"] = 1
        connection = dialect.connect(*cargs, **cparams)
        transport = connection.service.client._iprot.trans
        inner = getattr(transport, "_TBufferedTransport__trans", transport)
        if type(inner).__name__ == "ImpalaHttpClient":
            inner.setTimeout(limit * 1000)
        return connection

    return do_connect


def _check_url(datasource: DatasourceConfig, url: URL) -> None:
    if url.drivername != _IMPALA:
        raise refusal(datasource, "connection_string", reason="a spark connection_string must name impala://")
    if any(name in url.query and url_flag(url, name) is None for name in _TLS_SWITCHES):
        raise unverified_tls(datasource, reason="sets use_ssl or verify_cert to neither true nor false")
    if "use_http_transport" in url.query and url_flag(url, "use_http_transport") is None:
        raise refusal(datasource, "connection_string", reason="use_http_transport must be true or false")
    if url_flag(url, "use_ssl") and url_flag(url, "verify_cert") is not True:
        raise unverified_tls(datasource, reason="does not set verify_cert=true")


class SparkDialect(SqlDialect):
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "spark"
    database_name: ClassVar[str] = "Spark"
    #: The Hive metastore stores database and table names lower-cased; Spark reserves no system database name.
    name_equality: ClassVar[NameEquality] = NameEquality(
        schemas=LevelEquality(rule="lower"), tables=LevelEquality(rule="lower"),
    )
    library_functions: ClassVar[frozenset[str]] = TIER2_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = TIER2_NATIVE_FUNCTIONS
    ilike_native: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"spark"})
    sa_backend_names: frozenset[str] = frozenset({_IMPALA})
    url_scheme: str | None = _IMPALA
    install_extra: str | None = "spark"
    explain_prefix: str | None = "EXPLAIN EXTENDED"
    log10_native: bool = True
    log2_native: bool = True
    max_identifier_bytes: int | None = None  # unbounded
    approx_count_distinct_native: bool = True
    row_number_needs_order: bool = True
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "schema_name", "username", "password", "tls", "ca_certificate", "transport", "http_path",
        "auth_mechanism", "connect_timeout",
    })

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host; a known transport and mechanism; an HTTP path only over HTTP; a user for PLAIN, and a password too
        for LDAP (impyla otherwise sends the server's operating-system user). A URL
        names impyla (PyHive's Hive dialect takes no connect limit and no CA file) and verifies its TLS."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            _check_url(datasource, make_url(datasource.connection_string))
            return warnings
        require(datasource, "host")
        require_choice(datasource, "transport", choices=_TRANSPORTS)
        require_choice(datasource, "auth_mechanism", choices=_MECHANISMS)
        if datasource.http_path and datasource.transport != "http":
            raise refusal(datasource, "http_path", reason="http_path applies only with transport: http")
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

    def credentials_rejected(self, exc: BaseException) -> bool:
        return _REJECTED_LOGIN in str(exc)

    def _typed_args(self, datasource: DatasourceConfig) -> dict[str, Any]:
        args: dict[str, Any] = {"auth_mechanism": _MECHANISMS[datasource.auth_mechanism or "plain"]}
        if datasource.transport == "http":
            args.update(use_http_transport=True, http_path=datasource.http_path or "")
        if datasource.tls:
            args.update(use_ssl=True, verify_cert=True)
        return args
