"""DatabricksDialect: a SQL warehouse reached with a token or as a service principal."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expr

from slayer.sql.dialects.schema_names import persisted_schema_part
from slayer.sql import connection_policy
from slayer.sql.dialects.base import PORTABLE_LIBRARY, GeneratorPin, escaped_strings, octal_escape, string_escapes
from slayer.sql.dialects.connection import is_set, refusal, require
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.spark import SparkFamilyDialect

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_SIGN_IN = ("password", "client_id", "client_secret")


class DatabricksDialect(SparkFamilyDialect):
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.Literal: escaped_strings(string_escapes(letters="0btnrZ", numeric=octal_escape))}
    sqlglot_name: str = "databricks"
    database_name: ClassVar[str] = "Databricks"
    system_schemas_any_case: ClassVar[frozenset[str]] = frozenset({"information_schema"})
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY - {"current_time"}
    ds_type_aliases: frozenset[str] = frozenset({"databricks"})
    sa_backend_names: frozenset[str] = frozenset({"databricks"})
    url_scheme: str | None = "databricks"
    install_extra: str | None = "databricks"
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "http_path", "catalog", "schema_name", "password", "client_id", "client_secret",
        "connect_timeout",
    })

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host, an HTTP path and exactly one sign-in: a token, or a service principal's ID and secret."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            return warnings
        require(datasource, "host", "http_path")
        token = is_set(datasource, "password")
        principal = [f for f in ("client_id", "client_secret") if is_set(datasource, f)]
        if token == bool(principal):
            raise refusal(datasource, *_SIGN_IN, reason="sign in with either password (a personal access token) or "
                          "client_id and client_secret (a service principal)")
        if len(principal) == 1:
            (missing,) = {"client_id", "client_secret"} - set(principal)
            raise refusal(datasource, missing, reason="a service principal needs client_id and client_secret")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        query = {
            name: value for name, value in (
                ("http_path", datasource.http_path), ("catalog", datasource.catalog),
                ("schema", persisted_schema_part(datasource.schema_name, dialect=self, catalog=datasource.catalog)),
            ) if value
        }
        return URL.create(
            "databricks", username="token" if datasource.password else None, password=datasource.password or None,
            host=datasource.host, port=datasource.port, query=query,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """Socket and connect-retry limits at the connect limit, the URL's port, and a service principal's OAuth."""
        url = make_url(connection_string)
        limit = self.connect_limit(datasource)
        connect_args: dict[str, Any] = {"_socket_timeout": limit, "_retry_stop_after_attempts_duration": limit}
        if url.port:
            connect_args["_port"] = url.port
        if datasource.client_id and datasource.client_secret and not datasource.connection_string:
            authority = f"{url.host}:{url.port}" if url.port else url.host or ""
            connect_args["credentials_provider"] = self._service_principal(datasource, host=authority)
        return sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args=connect_args,
        ))

    def _service_principal(self, datasource: DatasourceConfig, *, host: str) -> Any:
        """The connector's credentials provider: OAuth machine-to-machine for the principal, built by databricks-sdk."""
        sdk = import_driver("databricks.sdk.core", datasource=datasource, dialect=self)
        client_id, client_secret = datasource.client_id, datasource.client_secret

        def provider() -> Any:
            return sdk.oauth_service_principal(sdk.Config(
                host=f"https://{host}", client_id=client_id, client_secret=client_secret, auth_type="oauth-m2m",
            ))

        return provider
