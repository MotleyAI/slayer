"""The DuckDB family's providers: in-process DuckDB files, and a MotherDuck database of the run's own.

A check seeds a *namespace* (a file on DuckDB, a schema of the run's database on MotherDuck) with plain DuckDB SQL,
whose unqualified names land in it, and reads it through a datasource that resolves them there. The suites
subclass the check mixins of ``tests/_duckdb_family_*.py`` and define a ``family`` fixture.
"""

from __future__ import annotations

import contextlib
import datetime
import os
import re
import secrets
import ssl
import uuid
from collections.abc import Generator, Iterable, Sequence
from pathlib import Path
from typing import Any, Literal, Optional

import duckdb
import psycopg
import pytest
from psycopg import sql as pg_sql
from pydantic import BaseModel, ConfigDict, Field
from sqlglot import exp

from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.storage.yaml_storage import YAMLStorage

Engine = Literal["duckdb", "motherduck"]
ENV_KEYS = ("token", "region", "database")
REQUIRED_ENV = "SLAYER_MOTHERDUCK_REQUIRED"
RUN_PREFIX = "slayer_ci_"
#: Far above every job timeout: an older run database belongs to a crashed run.
STALE_AFTER = datetime.timedelta(hours=6)
_STAMP = "%Y%m%d%H%M%S"
#: A run's database, or one of its namespaces' own (``<run>_<namespace>``).
_RUN_NAME = re.compile(rf"^{RUN_PREFIX}(\d{{14}})_[0-9a-f]+(_[a-z][a-z0-9_]*)?$")


# --------------------------------------------------------------------------- #
# Providers
# --------------------------------------------------------------------------- #
class FamilyProvider(BaseModel):
    """Where a check's namespace lives and how SLayer reads it."""

    model_config = ConfigDict(frozen=True)

    engine: Engine

    def run(self, namespace: str, statements: Sequence[str]) -> None:
        """Run ``statements`` in ``namespace``, creating it on first use."""
        raise NotImplementedError

    def datasource(self, namespace: str, *, name: str, **overrides: Any) -> DatasourceConfig:
        raise NotImplementedError

    def alone(self, namespace: str) -> FamilyProvider:
        """A provider whose database holds ``namespace`` only, for checks that read a whole database."""
        raise NotImplementedError


class FileFamily(FamilyProvider):
    """One in-process DuckDB file per namespace under ``base``."""

    engine: Engine = "duckdb"
    base: Path

    def path(self, namespace: str) -> Path:
        return self.base / f"{namespace}.duckdb"

    def run(self, namespace: str, statements: Sequence[str]) -> None:
        engine_factory.reset_cache()  # DuckDB refuses a second connection configured differently
        connection = duckdb.connect(str(self.path(namespace)))
        try:
            for statement in statements:
                connection.execute(statement)
        finally:
            connection.close()

    def datasource(self, namespace: str, *, name: str, **overrides: Any) -> DatasourceConfig:
        if not self.path(namespace).exists():
            self.run(namespace, [])
        return DatasourceConfig.model_validate(
            {"name": name, "type": "duckdb", "database": str(self.path(namespace)), **overrides})

    def alone(self, namespace: str) -> FamilyProvider:
        return self  # each namespace is its own file


class MotherDuckFamily(FamilyProvider):
    """One schema per namespace in ``database``, the run's own; every ``run`` opens and closes its connection."""

    engine: Engine = "motherduck"
    token: str = Field(repr=False)
    region: str
    admin_database: str
    database: str

    def run(self, namespace: str, statements: Sequence[str]) -> None:
        with connect(token=self.token, region=self.region, database=self.database) as connection:
            schema = pg_sql.Identifier(namespace)
            connection.execute(pg_sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema))
            connection.execute(pg_sql.SQL("USE {}.{}").format(pg_sql.Identifier(self.database), schema))
            for statement in statements:
                connection.execute(statement.encode())  # bytes: test-authored SQL is not a LiteralString

    def datasource(self, namespace: str, *, name: str, **overrides: Any) -> DatasourceConfig:
        return DatasourceConfig.model_validate({
            "name": name, "type": "motherduck", "region": self.region, "password": self.token,
            "database": self.database, "schema_name": namespace, **overrides,
        })

    def alone(self, namespace: str) -> MotherDuckFamily:
        """The run's database ``<run>_<namespace>``, created here and dropped with the run's."""
        database = f"{self.database}_{namespace}"
        with connect(token=self.token, region=self.region, database=self.admin_database) as connection:
            connection.execute(pg_sql.SQL("CREATE DATABASE IF NOT EXISTS {}").format(pg_sql.Identifier(database)))
        return self.model_copy(update={"database": database})


def host(region: str) -> str:
    return f"pg.{region}-aws.motherduck.com"


def connect(*, token: str, region: str, database: str) -> psycopg.Connection:
    """A raw autocommit connection to ``database``, fully verifying the server."""
    return psycopg.connect(
        host=host(region), port=5432, user="postgres", password=token, dbname=database, autocommit=True,
        sslmode="verify-full", sslrootcert=ssl.get_default_verify_paths().cafile, connect_timeout=30,
    )


# --------------------------------------------------------------------------- #
# The run's MotherDuck database
# --------------------------------------------------------------------------- #
def motherduck_env() -> dict[str, Optional[str]]:
    return {key: os.environ.get(f"SLAYER_MOTHERDUCK_{key.upper()}") for key in ENV_KEYS}


def run_database_name(now: datetime.datetime, *, suffix: Optional[str] = None) -> str:
    return f"{RUN_PREFIX}{now.strftime(_STAMP)}_{suffix or secrets.token_hex(4)}"


def stale_run_databases(names: Iterable[str], *, now: datetime.datetime) -> list[str]:
    """The run databases among ``names`` stamped more than ``STALE_AFTER`` before ``now``; nothing else."""
    stale = []
    for name in names:
        match = _RUN_NAME.match(name)
        if match is None:
            continue
        try:
            stamped = datetime.datetime.strptime(match.group(1), _STAMP).replace(tzinfo=datetime.UTC)
        except ValueError:  # not a stamp this suite writes
            continue
        if now - stamped > STALE_AFTER:
            stale.append(name)
    return sorted(stale)


def _drop(connection: psycopg.Connection, name: str) -> None:
    connection.execute(pg_sql.SQL("DROP DATABASE IF EXISTS {}").format(pg_sql.Identifier(name)))


def missing_motherduck_env() -> list[str]:
    return [f"SLAYER_MOTHERDUCK_{k.upper()}" for k, v in motherduck_env().items() if not v]


def _owned(connection: psycopg.Connection) -> list[str]:
    return [row[0] for row in connection.execute("SELECT name FROM md_databases()").fetchall()]


@contextlib.contextmanager
def run_database(*, token: str, region: str, admin: str) -> Generator[str]:
    """A fresh database for the run, created from ``admin`` after sweeping crashed runs' databases; at exit the
    engines are reset and exactly the run's databases (its own and ``<run>_*``) dropped."""
    now = datetime.datetime.now(datetime.UTC)
    name = run_database_name(now)
    with connect(token=token, region=region, database=admin) as connection:
        for stale in stale_run_databases(_owned(connection), now=now):
            _drop(connection, stale)
        connection.execute(pg_sql.SQL("CREATE DATABASE {}").format(pg_sql.Identifier(name)))
    try:
        yield name
    finally:
        engine_factory.reset_cache()
        with connect(token=token, region=region, database=admin) as connection:
            owned = _owned(connection)
            for database in [name, *sorted(d for d in owned if d.startswith(f"{name}_"))]:
                _drop(connection, database)


@contextlib.contextmanager
def motherduck_family() -> Generator[MotherDuckFamily]:
    """The family over the run's database.

    Skips without ``SLAYER_MOTHERDUCK_*``; ``SLAYER_MOTHERDUCK_REQUIRED=1`` turns the skip into a failure.
    """
    missing = missing_motherduck_env()
    if missing:
        if os.environ.get(REQUIRED_ENV) == "1":
            pytest.fail(f"MotherDuck is required ({REQUIRED_ENV}=1) but {missing} unset")
        pytest.skip(f"{missing} unset; skipping MotherDuck")
    env = motherduck_env()
    token, region, admin = (str(env[k]) for k in ENV_KEYS)
    with run_database(token=token, region=region, admin=admin) as name:
        yield MotherDuckFamily(token=token, region=region, admin_database=admin, database=name)


# --------------------------------------------------------------------------- #
# Helpers for checks
# --------------------------------------------------------------------------- #
def fresh_namespace(prefix: str) -> str:
    """A namespace no other check uses, for checks that change what they seeded."""
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def insert(table: str, rows: Iterable[Sequence[Any]]) -> str:
    """``INSERT INTO table VALUES …`` of ``rows`` as DuckDB literals."""
    values = ", ".join("(" + ", ".join(exp.convert(v).sql(dialect="duckdb") for v in row) + ")" for row in rows)
    return f"INSERT INTO {table} VALUES {values}"


def family_storage(provider: FamilyProvider, namespace: str, base: Path, *, name: str,
                   datasets: Iterable[SlayerDataset] = (), **overrides: Any) -> YAMLStorage:
    """A store under ``base`` holding ``namespace``'s datasource ``name`` and ``datasets``."""
    storage = YAMLStorage(base_dir=str(base))
    run_sync(storage.save_datasource(provider.datasource(namespace, name=name, **overrides)))
    for dataset in datasets:
        run_sync(storage.save_dataset(dataset))
    return storage
