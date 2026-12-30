"""AthenaDialect: Presto's SQL, connected through PyAthena with the datasource's own AWS keys only."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url

from slayer.sql.dialects.schema_names import persisted_schema_part
from slayer.sql import connection_policy
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.connection import referenced, refusal, require, require_one
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.reflection import NameEquality

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

#: URL options that would make PyAthena sign in as someone other than the datasource's keys.
_FOREIGN_IDENTITY = ("profile_name", "role_arn")
#: botocore error codes for keys AWS does not accept.
_REJECTED_KEYS = ("UnrecognizedClientException", "InvalidSignatureException", "InvalidClientTokenId")
_RETRIES = {"total_max_attempts": 3, "mode": "standard"}


class AthenaDialect(PrestoDialect):
    ds_type_aliases: frozenset[str] = frozenset({"athena"})
    url_scheme: str | None = "awsathena+rest"
    install_extra: str | None = "athena"
    sa_backend_names: frozenset[str] = frozenset({"awsathena"})
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "region", "username", "password", "s3_staging_dir", "workgroup", "catalog", "schema_name", "connect_timeout",
    })

    name_equality: ClassVar[NameEquality] = NameEquality()  # Glue's: not read, so exact
    # Presto's PyHive pieces stay Presto's: PyAthena types its cells, reflects its own catalog and sends no session
    # properties.
    result_readers = SqlDialect.result_readers
    set_connection_timeout = SqlDialect.set_connection_timeout
    restore_connection_timeout = SqlDialect.restore_connection_timeout
    url_current_catalog = SqlDialect.url_current_catalog
    url_default_schema = SqlDialect.url_default_schema
    reflect_default_schema = SqlDialect.reflect_default_schema
    columns_from_inspector = SqlDialect.columns_from_inspector
    column_comments_query = SqlDialect.column_comments_query
    reflect_table_comment = SqlDialect.reflect_table_comment
    reflect_schema_objects = SqlDialect.reflect_schema_objects

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """Both keys always, never a profile or a role; a results location or a workgroup."""
        warnings = super(PrestoDialect, self).check_connection_fields(datasource)
        if datasource.connection_string:
            if referenced(datasource=datasource, field="connection_string"):
                return warnings
            url = make_url(datasource.connection_string)
            for option in _FOREIGN_IDENTITY:
                if option in url.query:
                    raise refusal(datasource, option, reason=f"its connection_string names {option}; Athena signs in "
                                  "only with the datasource's own keys")
            if not (url.username and url.password):
                raise refusal(datasource, "username", "password", reason="its connection_string carries no access "
                              "key ID and secret access key")
            return warnings
        require(datasource, "region", "username", "password")
        require_one(datasource, "s3_staging_dir", "workgroup", exactly=False)
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        query = {
            name: value for name, value in (
                ("s3_staging_dir", datasource.s3_staging_dir), ("work_group", datasource.workgroup),
                ("catalog_name", datasource.catalog),
            ) if value
        }
        return URL.create(
            "awsathena+rest", username=datasource.username, password=datasource.password,
            host=f"athena.{datasource.region}.amazonaws.com", port=443,
            database=persisted_schema_part(datasource.schema_name, dialect=self, catalog=datasource.catalog) or "",
            query=query,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """The URL's keys and region only; each request and its retries bounded by the connect limit."""
        url = make_url(connection_string)
        limit = self.connect_limit(datasource)
        config = import_driver("botocore.config", datasource=datasource, dialect=self).Config(
            connect_timeout=limit, read_timeout=limit, retries=dict(_RETRIES),
        )
        return sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args={"config": config},
        ))

    def credentials_rejected(self, exc: BaseException) -> bool:
        return any(code in str(exc) for code in _REJECTED_KEYS)
