"""RedshiftDialect: a Postgres 8 fork reached through ``redshift_connector`` or ``psycopg2``, read-only per session."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

import sqlalchemy as sa
from pydantic import Field
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expression
from sqlglot.expressions.datatypes import DType

from slayer.core.errors import UnsupportedDriverError
from slayer.sql import connection_policy
from slayer.sql.dialects.base import (
    SET_TRANSACTION_READ_ONLY,
    TIER2_LIBRARY,
    TIER2_NATIVE_FUNCTIONS,
    IdentifierFolding,
    NativeFn,
    ReadOnlyEngineArgs,
    ServerProfile,
    SqlDialect,
    TransactionMode,
    set_statement,
)
from slayer.sql.dialects.connection import refusal, require, unverified_tls, url_flag, url_option
from slayer.sql.dialects.drivers import refuse_unsupported_driver
from slayer.sql.dialects.postgres import PG_SYSTEM_SCHEMA_PREFIXES, PG_SYSTEM_SCHEMAS, describe_pg_cursor_column
from slayer.sql.dialects.schema_names import persisted_schema_location
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    ObjectListing,
    ResultColumnType,
    SchemaLocation,
    all_of,
    call,
    col,
    eq_literal,
    fetch,
    inspector_object_names,
    relation,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_SCHEME = "redshift+redshift_connector"
_BACKEND = "redshift"
_REDSHIFT_CONNECTOR = "redshift_connector"
_PSYCOPG2 = "psycopg2"
_DEFAULT_PORT = 5439
_VERIFY_FULL = "verify-full"
#: Each driver's connect-limit argument: ``redshift_connector`` takes seconds, libpq whole seconds.
_CONNECT_LIMIT_ARGUMENT = {_REDSHIFT_CONNECTOR: "timeout", _PSYCOPG2: "connect_timeout"}
_READ_ONLY_SETTING = "default_transaction_read_only"
_READ_ONLY_OPTION = f"-c {_READ_ONLY_SETTING}=on"
_READ_ONLY_STATEMENT = f"SET {_READ_ONLY_SETTING} TO on"


def _weakened_tls(url: URL) -> str | None:
    """Why ``url`` would connect without verifying the server; ``None`` when it verifies fully."""
    sslmode = url_option(url, "sslmode")
    if sslmode is not None and sslmode.lower() != _VERIFY_FULL:
        return f"sets sslmode={sslmode}"
    if url_flag(url, "ssl") is False:
        return "turns ssl off"
    if url_flag(url, "ssl_insecure") is True:
        return "sets ssl_insecure"
    return None


def _run(dbapi_connection: Any, sql: str) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute(sql)
    finally:
        cursor.close()


class RedshiftDialect(SqlDialect):
    enforces_unique_keys: ClassVar[bool] = False
    sqlglot_name: str = "redshift"
    database_name: ClassVar[str] = "Redshift"
    system_schemas: ClassVar[frozenset[str]] = PG_SYSTEM_SCHEMAS
    system_schema_prefixes: ClassVar[tuple[str, ...]] = PG_SYSTEM_SCHEMA_PREFIXES
    library_functions: ClassVar[frozenset[str]] = TIER2_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = TIER2_NATIVE_FUNCTIONS
    ilike_native: ClassVar[bool] = True
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({exp.DataType.Type.MONEY})
    ds_type_aliases: frozenset[str] = frozenset({"redshift"})
    identifier_folding: ClassVar[IdentifierFolding] = "lower"
    sa_backend_names: frozenset[str] = frozenset({"redshift"})
    explain_prefix: str | None = "EXPLAIN"
    log10_native: bool = True
    log2_native: bool = False
    max_identifier_bytes: int | None = 127
    approx_count_distinct_native: bool = True
    read_only_transaction_sql: ClassVar[str | None] = SET_TRANSACTION_READ_ONLY
    url_scheme: str | None = _SCHEME
    install_extra: str | None = "redshift"
    supported_drivers: ClassVar[frozenset[str] | None] = frozenset({_REDSHIFT_CONNECTOR, _PSYCOPG2})
    extra_drivers: dict[str, str] = Field(default_factory=lambda: {_REDSHIFT_CONNECTOR: "redshift-connector"})
    transaction_mode: ClassVar[TransactionMode] = "dialect_autocommit"
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "database", "username", "password", "schema_name", "connect_timeout",
    })

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        return describe_pg_cursor_column(description_row)

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """Redshift (Postgres 8.0.2 fork) has no ``IS NOT DISTINCT FROM`` — emit the expanded two-valued form."""
        return self._expanded_null_safe_eq(left, right)

    def reflect_schema_objects(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation | None,
    ) -> ObjectListing:
        """Materialized views from ``svv_mv_info``: Redshift lists them as views, and has no ``relpersistence``.
        The current names are read first: leader-node functions cannot share a query with that view, whose names are
        blank-padded ``CHAR``."""
        schema = self.inspector_schema(location)
        [(current_schema, database)] = fetch(
            connection, exp.select(call("CURRENT_SCHEMA"), call("CURRENT_DATABASE")), dialect=self.sqlglot_name)
        query = (exp.select(call("RTRIM", col("name"))).from_(relation("svv_mv_info"))
                 .where(all_of([eq_literal(col("schema_name"), location.name if location else current_schema),
                                eq_literal(col("database_name"), database)]))
                 .order_by(col("name")))
        materialized = [name for (name,) in fetch(connection, query, dialect=self.sqlglot_name)]
        views = inspector_object_names(inspector, accessor="get_view_names", schema=schema)
        return ObjectListing(
            tables=list(inspector.get_table_names(schema=schema) or []),
            views=[v for v in views if v not in materialized],
            materialized_views=materialized,
        )

    # --- connection ---------------------------------------------------------------------------------------------

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host, database, user and password; a URL on a supported driver that verifies the server."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            url = make_url(self.driver_facts(datasource.type).pin_default_driver(datasource.connection_string))
            if url.get_backend_name() != _BACKEND:
                raise UnsupportedDriverError(
                    datasource_name=datasource.name, ds_type=datasource.type, driver=url.drivername,
                    reason="only the redshift backend of sqlalchemy-redshift connects to Redshift",
                    hint=f"use a {_SCHEME}:// URL",
                )
            refuse_unsupported_driver(datasource, url, dialect=self)
            weakened = _weakened_tls(url)
            if weakened is not None:
                raise unverified_tls(datasource, reason=weakened)
            return warnings
        require(datasource, "host", "database", "username", "password")
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        host, port = datasource.split_host_port()
        return URL.create(
            _SCHEME, username=datasource.username, password=datasource.password, host=host,
            port=port or _DEFAULT_PORT, database=datasource.database,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """The connect limit in the driver's own argument; TLS stays at the driver's ``verify-full`` default.
        ``redshift_connector`` prepares unnamed statements: its named ones collide after a failed statement."""
        url = make_url(connection_string)
        limit = self.connect_limit(datasource)
        assert limit is not None
        driver = url.get_driver_name()
        connect_args: dict[str, Any] = {
            _CONNECT_LIMIT_ARGUMENT[driver]: limit if driver == _REDSHIFT_CONNECTOR else math.ceil(limit),
        }
        if driver == _REDSHIFT_CONNECTOR:
            connect_args["max_prepared_statements"] = 0
        return sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args=connect_args,
        ))

    # --- session ------------------------------------------------------------------------------------------------

    def read_only_engine_args(
        self, *, url: URL, datasource: DatasourceConfig, connect_args: Mapping[str, Any],
    ) -> ReadOnlyEngineArgs:
        """psycopg2: every transaction read-only from connection start, keeping the URL's own ``options``."""
        if url.get_driver_name() != _PSYCOPG2:
            return ReadOnlyEngineArgs()
        own = connect_args.get("options") or url.query.get("options")
        if isinstance(own, tuple):
            own = " ".join(own)
        return ReadOnlyEngineArgs(connect_args={"options": " ".join(o for o in (own, _READ_ONLY_OPTION) if o)})

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        """``redshift_connector`` takes no startup options: the session is made read-only before anything else, in
        autocommit, since outside it the driver opens a transaction that the later switch to autocommit leaves open."""
        if type(dbapi_connection).__module__.partition(".")[0] != _PSYCOPG2:
            dbapi_connection.autocommit = True
            _run(dbapi_connection, _READ_ONLY_STATEMENT)

    def apply_session_overrides(self, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        """``schema_name`` as the session's ``search_path``, set in autocommit so no transaction stays open."""
        location = persisted_schema_location(datasource.schema_name, dialect=self, catalog=None)
        if location is None:
            return
        statement = exp.Set(expressions=[exp.SetItem(this=exp.EQ(
            this=exp.var("search_path"), expression=exp.to_identifier(str(location.name), quoted=True)))])
        prior = dbapi_connection.autocommit
        dbapi_connection.autocommit = True
        try:
            _run(dbapi_connection, statement.sql(dialect=self.sqlglot_name))
        except Exception as exc:
            raise refusal(
                datasource, "schema_name", reason=f"schema_name could not be made the search_path: {exc}",
            ) from exc
        finally:
            dbapi_connection.autocommit = prior

    def autocommit_in_force(self, dbapi_connection: Any) -> bool:
        return bool(getattr(dbapi_connection, "autocommit", False))

    def statement_timeout(self, timeout_seconds: int) -> Expression | None:
        return set_statement(name="statement_timeout", value=timeout_seconds * 1000)
