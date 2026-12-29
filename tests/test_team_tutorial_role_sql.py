"""The team tutorial's read-only role SQL, run on Postgres: the role reads the tables it grants and nothing else."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path
from typing import LiteralString, cast

import psycopg
import pytest
from psycopg import errors
from pytest_postgresql import factories
from pytest_postgresql.executor import PostgreSQLExecutor
from pytest_postgresql.janitor import DatabaseJanitor

TUTORIAL = Path(__file__).resolve().parents[1] / "docs" / "examples" / "connect-team-agents.md"
SQL_BLOCK = re.compile(r"^```sql\n(.*?)^```", re.MULTILINE | re.DOTALL)
UNGRANTED = "public.slayer_tutorial_ungranted"
#: Added by the owner after the SQL runs; the default privileges grant it.
LATER = "public.slayer_tutorial_added_later"

postgresql_proc = factories.postgresql_proc(port=None)


class RoleSql:
    """The tutorial's SQL blocks and what they name."""

    def __init__(self, text: str) -> None:
        blocks = SQL_BLOCK.findall(text)
        assert blocks, f"{TUTORIAL.name} has no sql block"
        self.statements = [s.strip() for s in re.sub(r"--[^\n]*", "", "\n".join(blocks)).split(";") if s.strip()]
        role = re.search(r"\bCREATE\s+(?:ROLE|USER)\s+(\w+)", text, flags=re.IGNORECASE)
        password = re.search(r"\bPASSWORD\s+'([^']*)'", text, flags=re.IGNORECASE)
        assert role is not None, "the SQL creates no role"
        assert password is not None, "the SQL gives the role no password"
        self.role, self.password = role.group(1), password.group(1)
        self.tables = [t.strip() for s in self.statements
                       if (m := re.match(r"GRANT\s+SELECT\s+ON\s+(?:TABLE\s+)?(.+?)\s+TO\b", s, flags=re.I | re.S))
                       for t in m.group(1).split(",")]
        assert self.tables, "the SQL grants no table by name"
        assert any(re.match(r"ALTER\s+DEFAULT\s+PRIVILEGES\s+FOR\s+ROLE\s+<owner>\s", s, flags=re.I)
                   for s in self.statements), "the SQL has no default privileges for the tables <owner> adds later"

    def filled(self, *, owner: str, dbname: str) -> list[str]:
        """The statements with ``<owner>`` and the database name filled in."""
        out = [re.sub(r"(ON\s+DATABASE\s+)\w+", rf"\g<1>{dbname}", s.replace("<owner>", owner), flags=re.I)
               for s in self.statements]
        unfilled = sorted({p for s in out for p in re.findall(r"<[^<>\s]+>", s)})
        assert not unfilled, f"placeholders the test does not fill: {unfilled}"
        return out


@pytest.fixture
def warehouse(postgresql_proc: PostgreSQLExecutor) -> Iterator[tuple[PostgreSQLExecutor, str]]:
    proc = postgresql_proc
    with DatabaseJanitor(user=proc.user, host=proc.host, port=proc.port, dbname=f"{proc.dbname}_tutorial",
                         template_dbname=proc.template_dbname, version=proc.version, password=proc.password) as db:
        yield proc, db.dbname


def _connect(proc: PostgreSQLExecutor, dbname: str, *, user: str, password: str | None) -> psycopg.Connection:
    return psycopg.connect(dbname=dbname, user=user, password=password, host=proc.host, port=proc.port,
                           options=proc.options, autocommit=True)


def _run(conn: psycopg.Connection, statement: str) -> None:
    conn.execute(cast(LiteralString, statement))


def test_the_read_only_role_reads_only_its_granted_tables(warehouse: tuple[PostgreSQLExecutor, str]) -> None:
    proc, dbname = warehouse
    text = TUTORIAL.read_text(encoding="utf-8")
    sql = RoleSql(text)
    connection_user = re.search(r"postgresql://(\w+):", text)
    assert connection_user is not None
    assert connection_user.group(1) == sql.role
    with _connect(proc, dbname, user=proc.user, password=proc.password) as owner:
        for table in [*sql.tables, UNGRANTED]:
            schema, _, _ = table.rpartition(".")
            if schema:
                _run(owner, f"CREATE SCHEMA IF NOT EXISTS {schema}")
            _run(owner, f"CREATE TABLE {table} (id integer)")
            _run(owner, f"INSERT INTO {table} VALUES (1)")
        try:
            for statement in sql.filled(owner=proc.user, dbname=dbname):
                _run(owner, statement)
            _run(owner, f"CREATE TABLE {LATER} (id integer)")
            with _connect(proc, dbname, user=sql.role, password=sql.password) as reader:
                assert reader.execute(cast(LiteralString, f"SELECT count(*) FROM {LATER}")).fetchone() == (0,)
                for table in sql.tables:
                    assert reader.execute(cast(LiteralString, f"SELECT count(*) FROM {table}")).fetchone() == (1,)
                with pytest.raises(errors.InsufficientPrivilege):
                    _run(reader, f"SELECT * FROM {UNGRANTED}")
                with pytest.raises(errors.InsufficientPrivilege):
                    _run(reader, f"INSERT INTO {sql.tables[0]} VALUES (2)")
        finally:
            if owner.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [sql.role]).fetchone():
                _run(owner, f"DROP OWNED BY {sql.role}")
                _run(owner, f"DROP ROLE {sql.role}")
