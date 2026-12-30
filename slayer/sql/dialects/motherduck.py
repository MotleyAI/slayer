"""MotherDuckDialect: DuckDB's SQL over MotherDuck's Postgres endpoint, connected through psycopg."""

from __future__ import annotations

import math
import os
import re
import socket
import ssl
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
from pydantic import Field
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files
from slayer.sql.dialects._motherduck_cells import NESTED_OIDS, cell_reader
from slayer.sql.dialects.base import LocalDatabase, ReadOnlyEngineArgs
from slayer.sql.dialects.connection import referenced, refusal, require, unverified_tls, url_option
from slayer.sql.dialects.drivers import refuse_unsupported_driver
from slayer.sql.dialects.duckdb import DuckdbDialect
from slayer.sql.dialects.postgres import describe_pg_cursor_column
from slayer.sql.dialects.reflection import ResultColumnType
from slayer.sql.dialects.schema_names import persisted_schema_location

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_USER = "postgres"
_PORT = 5432
_VERIFY_FULL = "verify-full"
_JSON_OID = 114
_REGION = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")
#: libpq's shortest connect timeout, in whole seconds.
_SHORTEST_CONNECT_LIMIT = 2
#: The endpoint's refusals of a token: one that is not a token, and a well-formed one it does not accept.
_REJECTED_TOKEN = ("invalid username/password", "is not authenticated")


class MotherDuckDialect(DuckdbDialect):
    ds_type_aliases: frozenset[str] = frozenset({"motherduck"})
    tier1: ClassVar[bool] = True
    offline_placeholders: ClassVar[Mapping[str, str]] = {
        "region": "us-east-1", "database": "offline",
        "password": "offline",  # NOSONAR(S2068) — offline placeholder, never sent
    }
    # The ``postgresql`` backend is PostgresDialect's.
    sa_backend_names: frozenset[str] = frozenset()
    url_scheme: str | None = "postgresql+psycopg"
    install_extra: str | None = "postgres"
    supported_drivers: ClassVar[frozenset[str] | None] = frozenset({"psycopg"})
    extra_drivers: dict[str, str] = Field(default_factory=lambda: {"psycopg": "psycopg"})
    refused_loops: dict[str, frozenset[str]] = Field(
        default_factory=lambda: {"psycopg": frozenset({"ProactorEventLoop"})},
    )
    # SQLAlchemy's first connect then reads ``schema_name`` as the default schema.
    session_overrides_first: ClassVar[bool] = True
    # ``SET TRANSACTION READ ONLY`` does not parse on the endpoint.
    read_only_transaction_sql: ClassVar[str | None] = "START TRANSACTION READ ONLY"
    # The endpoint accepts ``statement_timeout`` and does not enforce it.
    client_side_timeout: ClassVar[bool] = True
    # The endpoint sends a STRUCT, MAP or nested list as DuckDB's display text, which reads only by its type.
    result_types_prefix: ClassVar[str | None] = "DESCRIBE"
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "region", "password", "database", "schema_name", "ca_certificate", "connect_timeout",
    })

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A region, a token and a database; a URL that names psycopg (or no driver) and fully verifies the server."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            if referenced(datasource=datasource, field="connection_string"):
                return warnings
            url = make_url(datasource.connection_string)
            refuse_unsupported_driver(datasource, url, dialect=self)
            if (url_option(url, "sslmode") or "").lower() != _VERIFY_FULL:
                raise unverified_tls(datasource, reason=f"does not set sslmode={_VERIFY_FULL}")
            return warnings
        require(datasource, "region", "password", "database")
        if not referenced(datasource=datasource, field="region") and not _REGION.fullmatch(datasource.region or ""):
            raise refusal(datasource, "region", reason="region must be a MotherDuck region name such as us-east-1")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        return URL.create(
            "postgresql+psycopg", username=_USER, password=datasource.password,
            host=f"pg.{datasource.region}-aws.motherduck.com", port=_PORT, database=datasource.database,
        ).render_as_string(hide_password=False)

    def connect_limit(self, datasource: DatasourceConfig) -> float:
        """libpq counts whole seconds and no fewer than 2."""
        limit = super().connect_limit(datasource)
        assert limit is not None
        return float(max(_SHORTEST_CONNECT_LIMIT, math.ceil(limit)))

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """Full verification against ``ca_certificate``, else the host's default CA file; no hstore lookup, which
        the endpoint fails."""
        url = make_url(connection_string)
        pem = datasource.ca_certificate or None
        trust_store = None if pem else ssl.get_default_verify_paths().cafile
        if pem is None and not trust_store:
            raise refusal(
                datasource, "ca_certificate",
                reason="this host has no default CA file to verify the server against: set ca_certificate",
            )

        def build(ca_path: str | None) -> sa.Engine:
            connect_args = {
                "sslmode": _VERIFY_FULL, "sslrootcert": ca_path or trust_store,
                "connect_timeout": math.ceil(self.connect_limit(datasource)),
            }
            return sa.create_engine(url, use_native_hstore=False, **connection_policy.engine_kwargs(
                url=url, dialect=self, datasource=datasource, connect_args=connect_args,
            ))

        return ca_files.built_with_ca(pem, build)

    def credentials_rejected(self, exc: BaseException) -> bool:
        return any(text in str(exc) for text in _REJECTED_TOKEN)

    def apply_session_overrides(self, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        """``schema_name`` as the connection's current schema: the endpoint takes no ``search_path`` at startup."""
        database = make_url(datasource.get_connection_string()).database
        location = persisted_schema_location(datasource.schema_name, dialect=self, catalog=database)
        if location is None:
            return
        catalog = location.catalog or database
        target = exp.Table(
            this=exp.to_identifier(str(location.name), quoted=True),
            db=exp.to_identifier(str(catalog), quoted=True) if catalog else None,
        )
        try:
            dbapi_connection.autocommit = True
            try:
                with dbapi_connection.cursor() as cursor:
                    cursor.execute(exp.Use(this=target).sql(dialect=self.sqlglot_name))
            finally:
                dbapi_connection.autocommit = False
        except Exception as exc:
            raise refusal(
                datasource, "schema_name", reason=f"schema_name could not be made the current schema: {exc}",
            ) from exc

    def local_database(self, url: URL) -> LocalDatabase:
        return LocalDatabase()

    def missing_database_error(self, exc: BaseException) -> bool:
        return False

    def read_only_engine_args(
        self, *, url: URL, datasource: DatasourceConfig, connect_args: Mapping[str, Any],
    ) -> ReadOnlyEngineArgs:
        """Each transaction begins read-only: the endpoint has no session read-only mode."""
        return ReadOnlyEngineArgs(execution_options={"postgresql_readonly": True})

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        """By Postgres type OID; JSON is text here, as on DuckDB."""
        if description_row[1] == _JSON_OID:
            return ResultColumnType(type=DataType.STRING, db_type="JSON")
        return describe_pg_cursor_column(description_row)

    def result_types_needed(self, description: Sequence[Any]) -> bool:
        return any(d[1] in NESTED_OIDS for d in description)

    def result_types(self, rows: Sequence[Sequence[Any]], *, columns: Sequence[str]) -> tuple[str, ...]:
        """``DESCRIBE``'s ``column_type`` per result column, when its ``column_name``s are ``columns``."""
        if [str(row[0]) for row in rows] != list(columns):
            return ()
        return tuple(str(row[1]) for row in rows)

    def result_readers(
        self, description: Sequence[Any], *, column_types: Sequence[str] = (),
    ) -> dict[int, Callable[[Any], Any]]:
        """Each column the endpoint sends in another form than DuckDB returns it, read as DuckDB returns it."""
        readers = {i: cell_reader(d[1], column_types[i] if i < len(column_types) else None)
                   for i, d in enumerate(description)}
        return {i: read for i, read in readers.items() if read is not None}

    def cancel_statement(self, dbapi_connection: Any, *, limit: float) -> None:
        """psycopg 3.2's bounded, encrypted cancel; before it, the blocking one."""
        cancel_safe = getattr(dbapi_connection, "cancel_safe", None)
        if cancel_safe is None:
            dbapi_connection.cancel()
        else:
            cancel_safe(timeout=limit)

    def abort_connection(self, dbapi_connection: Any) -> None:
        """Shut the socket down through a duplicate descriptor: libpq keeps its own, and fails the running statement."""
        with socket.socket(fileno=os.dup(dbapi_connection.fileno())) as transport:
            transport.shutdown(socket.SHUT_RDWR)
