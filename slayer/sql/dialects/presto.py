"""PrestoDialect: the Presto-family grammar, connected through PyHive."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Optional

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp

from slayer.sql.dialects.schema_names import persisted_schema_part
from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files
from slayer.sql.dialects.base import PORTABLE_LIBRARY
from slayer.sql.dialects.connection import refusal, require, unverified_tls, url_flag, url_option
from slayer.sql.dialects.reflection import TableLocation
from slayer.sql.dialects.trino import PrestoFamilyDialect

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_HTTPS = "https"


def _over_https(url: URL) -> bool:
    return (url_option(url, "protocol") or "").lower() == _HTTPS


class PrestoDialect(PrestoFamilyDialect):
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "presto"
    database_name: ClassVar[str] = "Presto"
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY - {"regexp_count"}
    ds_type_aliases: frozenset[str] = frozenset({"presto"})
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
            url = make_url(datasource.connection_string)
            if url.password and not _over_https(url):
                raise refusal(datasource, "password", "tls", reason="its connection_string sends a password without https")
            if _over_https(url) and url_flag(url, "verify") is not True and "verify" in url.query:
                raise unverified_tls(datasource, reason="turns certificate checks off")
            return warnings
        require(datasource, "host", "username")
        if datasource.password and not datasource.tls:
            raise refusal(datasource, "password", "tls", reason="a password travels only over TLS: set tls: true")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        schema = persisted_schema_part(datasource.schema_name, dialect=self, catalog=datasource.catalog)
        namespace = "/".join(p for p in (datasource.catalog or "hive", schema) if p)
        return URL.create(
            "presto", username=datasource.username, password=datasource.password or None, host=datasource.host,
            port=datasource.port, database=namespace, query={"protocol": _HTTPS} if datasource.tls else {},
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """Each HTTP request bounded by the connect limit; over https, verified against ``ca_certificate`` when set.
        A URL's ``verify`` (only ever true here) is dropped: PyHive takes no such argument."""
        url = make_url(connection_string).difference_update_query(["verify"])
        pem = datasource.ca_certificate if _over_https(url) else None

        def build(ca_path: str | None) -> sa.Engine:
            requests_kwargs: dict[str, object] = {"timeout": self.connect_limit(datasource)}
            if ca_path is not None:
                requests_kwargs["verify"] = ca_path
            return sa.create_engine(url, **connection_policy.engine_kwargs(
                url=url, dialect=self, datasource=datasource, connect_args={"requests_kwargs": requests_kwargs},
            ))

        return ca_files.built_with_ca(pem, build)

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:
        """PyHive types no bounded string, decimal or array: the catalog's own type name does."""
        return self.columns_query(location)
