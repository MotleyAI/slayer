"""SparkDialect: a Spark Thrift server, connected through impyla (a raw ``hive://`` URL through PyHive)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url

from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files
from slayer.sql.dialects.base import TIER2_LIBRARY, TIER2_NATIVE_FUNCTIONS, NativeFn, SqlDialect
from slayer.sql.dialects.connection import refusal, require, require_choice, unverified_tls, url_flag, url_option

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_TRANSPORTS = ("binary", "http")
#: ``auth_mechanism`` → impyla's name for it.
_MECHANISMS = {"nosasl": "NOSASL", "plain": "PLAIN", "ldap": "LDAP"}
_IMPALA = "impala"
_HIVE_HTTPS = "hive+https"
#: The Thrift server refusing a SASL sign-in.
_REJECTED_LOGIN = "Error validating the login"


def _unverified(url: URL) -> str | None:
    """How a raw URL's TLS leaves the server unverified; ``None`` when it verifies or uses no TLS."""
    if url.drivername == _HIVE_HTTPS:
        if url_flag(url, "check_hostname") is not True:
            return "does not set check_hostname=true"
        if (url_option(url, "ssl_cert") or "").lower() != "required":
            return "does not set ssl_cert=required"
    if url.get_backend_name() == _IMPALA and url_flag(url, "use_ssl") and url_flag(url, "verify_cert") is not True:
        return "does not set verify_cert=true"
    return None


class SparkDialect(SqlDialect):
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "spark"
    database_name: ClassVar[str] = "Spark"
    library_functions: ClassVar[frozenset[str]] = TIER2_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = TIER2_NATIVE_FUNCTIONS
    ilike_native: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"spark"})
    sa_backend_names: frozenset[str] = frozenset({_IMPALA, "hive"})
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
        """A host; a known transport and mechanism; an HTTP path only over HTTP; LDAP with a user and password."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            reason = _unverified(make_url(datasource.connection_string))
            if reason is not None:
                raise unverified_tls(datasource, reason=reason)
            return warnings
        require(datasource, "host")
        require_choice(datasource, "transport", choices=_TRANSPORTS)
        require_choice(datasource, "auth_mechanism", choices=_MECHANISMS)
        if datasource.http_path and datasource.transport != "http":
            raise refusal(datasource, "http_path", reason="http_path applies only with transport: http")
        if datasource.auth_mechanism == "ldap":
            require(datasource, "username", "password")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        return URL.create(
            _IMPALA, username=datasource.username, password=datasource.password or None, host=datasource.host,
            port=datasource.port, database=datasource.schema_name,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """impyla's options as connect arguments, TLS verified; a raw URL gets only the connect limit."""
        url = make_url(connection_string)
        if url.get_backend_name() != _IMPALA:
            return None
        typed = not datasource.connection_string
        tls = datasource.tls if typed else url_flag(url, "use_ssl")
        pem = datasource.ca_certificate if tls else None

        def build(ca_path: str | None) -> sa.Engine:
            connect_args: dict[str, Any] = {"timeout": self.connect_limit(datasource)}
            if typed:
                connect_args.update(self._typed_args(datasource))
            if tls:
                connect_args["ca_cert"] = ca_path
            return sa.create_engine(url, **connection_policy.engine_kwargs(
                url=url, dialect=self, datasource=datasource, connect_args=connect_args,
            ))

        return ca_files.built_with_ca(pem, build)

    def credentials_rejected(self, exc: BaseException) -> bool:
        return _REJECTED_LOGIN in str(exc)

    def _typed_args(self, datasource: DatasourceConfig) -> dict[str, Any]:
        args: dict[str, Any] = {"auth_mechanism": _MECHANISMS[datasource.auth_mechanism or "plain"]}
        if datasource.transport == "http":
            args.update(use_http_transport=True, http_path=datasource.http_path or "")
        if datasource.tls:
            args.update(use_ssl=True, verify_cert=True)
        return args
