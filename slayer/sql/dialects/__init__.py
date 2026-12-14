"""SqlDialect registry: strict lookup by sqlglot name, lenient lookups by datasource type and SQLAlchemy backend."""

from __future__ import annotations

from collections.abc import Iterable

from slayer.sql.dialects.athena import AthenaDialect
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.bigquery import BigqueryDialect
from slayer.sql.dialects.clickhouse import ClickhouseDialect
from slayer.sql.dialects.databricks import DatabricksDialect
from slayer.sql.dialects.duckdb import DuckdbDialect
from slayer.sql.dialects.motherduck import MotherDuckDialect
from slayer.sql.dialects.mysql import MariadbDialect, MysqlDialect
from slayer.sql.dialects.oracle import OracleDialect
from slayer.sql.dialects.postgres import PostgresDialect
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.redshift import RedshiftDialect
from slayer.sql.dialects.reflection import ReflectedColumn, ReflectedForeignKey, TableKeys
from slayer.sql.dialects.snowflake import SnowflakeDialect
from slayer.sql.dialects.spark import SparkDialect
from slayer.sql.dialects.sqlite import SqliteDialect
from slayer.sql.dialects.trino import TrinoDialect
from slayer.sql.dialects.tsql import TsqlDialect
from slayer.sql.reserved_keywords import install_reserved_keywords


__all__ = [
    "SqlDialect",
    "SqliteDialect",
    "PostgresDialect",
    "DuckdbDialect",
    "MysqlDialect",
    "MariadbDialect",
    "ClickhouseDialect",
    "TsqlDialect",
    "SnowflakeDialect",
    "BigqueryDialect",
    "RedshiftDialect",
    "TrinoDialect",
    "PrestoDialect",
    "AthenaDialect",
    "MotherDuckDialect",
    "DatabricksDialect",
    "SparkDialect",
    "OracleDialect",
    "ReflectedColumn",
    "ReflectedForeignKey",
    "TableKeys",
    "SQLGLOT_NAMES",
    "get_dialect",
    "dialect_for_ds_type",
    "ossie_token",
    "build_sa_backend_registry",
    "dialect_for_sa_backend",
]


_ALL_DIALECTS: tuple[SqlDialect, ...] = (
    SqliteDialect(),
    PostgresDialect(),
    DuckdbDialect(),
    MysqlDialect(),
    ClickhouseDialect(),
    TsqlDialect(),
    SnowflakeDialect(),
    BigqueryDialect(),
    RedshiftDialect(),
    TrinoDialect(),
    PrestoDialect(),
    DatabricksDialect(),
    SparkDialect(),
    OracleDialect(),
)


_BY_SQLGLOT_NAME: dict[str, SqlDialect] = {
    d.sqlglot_name: d for d in _ALL_DIALECTS
}

SQLGLOT_NAMES: tuple[str, ...] = tuple(_BY_SQLGLOT_NAME)


# Reached by ds-type only: they share a sqlglot name with a dialect above.
_DS_TYPE_ONLY_DIALECTS: tuple[SqlDialect, ...] = (MariadbDialect(), AthenaDialect(), MotherDuckDialect())

_BY_DS_TYPE: dict[str, SqlDialect] = {
    alias: d for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS) for alias in d.ds_type_aliases
}


def build_sa_backend_registry(dialects: Iterable[SqlDialect]) -> dict[str, SqlDialect]:
    """``{backend: dialect}`` over each dialect's ``sa_backend_names``; a backend declared twice raises."""
    registry: dict[str, SqlDialect] = {}
    for dialect in dialects:
        for backend in dialect.sa_backend_names:
            prior = registry.get(backend)
            if prior is not None:
                raise ValueError(
                    f"SQLAlchemy backend {backend!r} is declared by both "
                    f"{type(prior).__name__} and {type(dialect).__name__}"
                )
            registry[backend] = dialect
    return registry


_BY_SA_BACKEND = build_sa_backend_registry((*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS))
_UNDECLARED_BACKEND_DIALECT = SqlDialect()


def get_dialect(sqlglot_name: str) -> SqlDialect:
    """Strict lookup by sqlglot name; raises ``KeyError`` on unknown."""
    return _BY_SQLGLOT_NAME[sqlglot_name]


def dialect_for_ds_type(ds_type: str | None) -> SqlDialect:
    """Lenient lookup by datasource type; ``None``, empty and unknown types get Postgres."""
    return _BY_DS_TYPE.get(ds_type or "", _BY_SQLGLOT_NAME["postgres"])


def ossie_token(ds_type: str | None) -> str:
    """The Ossie dialect token of a datasource type's own SQL: its sqlglot name, upper-cased."""
    return dialect_for_ds_type(ds_type).sqlglot_name.upper()


def dialect_for_sa_backend(backend: str | None) -> SqlDialect:
    """The dialect declaring SQLAlchemy ``backend``; an undeclared one gets the Postgres-shaped base."""
    return _BY_SA_BACKEND.get(backend or "", _UNDECLARED_BACKEND_DIALECT)


# Quote reserved-word identifiers in every dialect's emission; runs at import, idempotent.
install_reserved_keywords(SQLGLOT_NAMES)
