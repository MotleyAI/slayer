"""Column reflection reports nullability: not nullable, nullable, or unknown.

Spec: models/fk-ingestion › Ingestion records enforced non-null key members (column reflection, every dialect path
runnable in process; server dialects in their integration suites).
"""

from __future__ import annotations

import contextlib
from collections.abc import Generator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NoReturn

import duckdb
import pytest
import sqlalchemy as sa
import sqlglot
from pytest_postgresql import factories

from slayer.core.enums import DataType
from slayer.sql.dialects import DuckdbDialect, PostgresDialect, ReflectedColumn, SqlDialect, SqliteDialect
from slayer.storage.sqlite_conn import transaction
from tests._engine_helpers import disposable_engine
from tests._pg_helpers import pg_database

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

PEOPLE = "CREATE TABLE people (id INTEGER PRIMARY KEY, email VARCHAR NOT NULL UNIQUE, phone VARCHAR UNIQUE, city VARCHAR)"
EXPECTED = {"email": False, "phone": True, "city": True}


def nullability(columns: list[ReflectedColumn]) -> dict[str, bool | None]:
    """``{name: nullable}`` of the non-key columns."""
    return {c.name: c.nullable for c in columns if c.name != "id"}


class _ColumnsRaisingInspector:
    default_schema_name: str | None = None

    def get_columns(self, *_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError("inspector unavailable")


class _SilentInspector:
    """An Inspector whose column dicts state no nullability."""

    default_schema_name: str | None = None
    dialect = None

    def get_columns(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return [{"name": "email", "type": sa.String()}, {"name": "phone", "type": sa.String()}]


class _Rows:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple]:
        return list(self._rows)

    def all(self) -> list[tuple]:
        return list(self._rows)

    def __iter__(self):  # noqa: ANN204
        return iter(self._rows)


class _UnstatedCatalog:
    """A catalog connection answering every column query with a type and an unrecognised nullability."""

    def __init__(self) -> None:
        self.dialect = SimpleNamespace(name="firebird")

    def exec_driver_sql(self, statement: str, *_args: Any, **_kwargs: Any) -> _Rows:
        if "comment" in statement.lower():
            return _Rows([])
        width = len(sqlglot.parse_one(statement, read="postgres").expressions)
        return _Rows([("email", "VARCHAR", *([None] * (width - 2)))])

    def rollback(self) -> None:
        pass


# --------------------------------------------------------------------------- #
# In-process dialects
# --------------------------------------------------------------------------- #
def test_duckdb_reads_duckdb_columns(tmp_path: Path) -> None:
    path = tmp_path / "people.duckdb"
    with contextlib.closing(duckdb.connect(str(path))) as con:
        con.execute(PEOPLE)
    with disposable_engine(f"duckdb:///{path}") as engine, engine.connect() as conn:
        columns = DuckdbDialect().reflect_columns(connection=conn, inspector=_ColumnsRaisingInspector(),
                                                  table="people", schema="main", catalog="people")
    assert nullability(columns) == EXPECTED


def test_sqlite_reads_pragma_table_xinfo(tmp_path: Path) -> None:
    path = str(tmp_path / "people.db")
    with transaction(path) as con:
        con.execute(PEOPLE)
    with disposable_engine(f"sqlite:///{path}") as engine, engine.connect() as conn:
        columns = SqliteDialect().reflect_columns(connection=conn, inspector=sa.inspect(conn), table="people",
                                                  schema=None, catalog=None)
    assert nullability(columns) == EXPECTED


@contextlib.contextmanager
def _pg_connection(request: pytest.FixtureRequest) -> Generator[sa.Connection]:
    with pg_database(request.getfixturevalue("pg_proc"), statements=[PEOPLE], name="nullability") as ds, \
            disposable_engine(f"postgresql+psycopg://{ds.username}@{ds.host}:{ds.port}/{ds.database}") as engine, \
            engine.connect() as conn:
        yield conn


def test_postgres_reads_the_inspector(request: pytest.FixtureRequest) -> None:
    with _pg_connection(request) as conn:
        columns = PostgresDialect().reflect_columns(connection=conn, inspector=sa.inspect(conn), table="people",
                                                    schema="public", catalog=None)
    assert nullability(columns) == EXPECTED


def test_postgres_reads_information_schema_when_the_inspector_fails(request: pytest.FixtureRequest) -> None:
    with _pg_connection(request) as conn:
        columns = PostgresDialect().reflect_columns(connection=conn, inspector=_ColumnsRaisingInspector(),
                                                    table="people", schema="public", catalog=None)
    assert nullability(columns) == EXPECTED


# --------------------------------------------------------------------------- #
# Unknown
# --------------------------------------------------------------------------- #
def test_an_inspector_stating_no_nullability_gives_unknown() -> None:
    columns = SqlDialect().reflect_columns(connection=None, inspector=_SilentInspector(), table="people",
                                           schema=None, catalog=None)
    assert nullability(columns) == {"email": None, "phone": None}


def test_an_unrecognised_catalog_answer_gives_unknown() -> None:
    columns = SqlDialect().reflect_columns(connection=_UnstatedCatalog(), inspector=_ColumnsRaisingInspector(),
                                           table="people", schema=None, catalog=None)
    assert nullability(columns) == {"email": None}


def test_a_column_built_without_nullability_is_unknown() -> None:
    assert ReflectedColumn(name="email", type=DataType.STRING).nullable is None
