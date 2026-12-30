"""A seeded database per server Tier-1 engine for the Ossie compliance gate.

Postgres runs on the ``pytest-postgresql`` server; MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Oracle
(the release ``$SLAYER_GATE_ORACLE_RELEASE`` selects) and Spark (once per image) in testcontainers; Snowflake through
``~/.snowflake/connections.toml``, BigQuery through Application Default Credentials and ``$GCP_PROJECT_ID``, MotherDuck
in a database of the run's own through ``$SLAYER_MOTHERDUCK_*``, and Redshift through ``$SLAYER_REDSHIFT_*``
or ``~/.redshift/slayer_ci.env``. An engine ``$SLAYER_GATE_ENGINES`` names fails the run
when it is unavailable; others skip.
"""

from __future__ import annotations

import contextlib
import os
import pathlib
import tempfile
import time
import tomllib
from collections.abc import Generator, Sequence
from typing import Any, Callable, Optional

import docker
import oracledb
import psycopg
import pyodbc
import pytest
import redshift_connector
import snowflake.connector
from google.cloud import bigquery
from psycopg import sql as pg_sql
from pydantic import BaseModel, ConfigDict
from testcontainers.clickhouse import ClickHouseContainer
from testcontainers.mssql import SqlServerContainer
from testcontainers.mysql import MySqlContainer
from testcontainers.oracle import OracleDbContainer
from testcontainers.trino import TrinoContainer

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from tests._duckdb_family import ENV_KEYS, missing_motherduck_env, motherduck_env, run_database
from tests._duckdb_family import connect as motherduck_connect
from tests._engine_helpers import disposable_engine
from tests.integration._container_memory import TRINO_MEMORY
from tests.integration._oracle_datafiles import oracle_container_kwargs
from tests.integration._redshift_env import credentials as redshift_credentials
from tests._ossie_gate import oracle_release, release_problem, selected_servers, unavailable
from tests._ossie_gate_fixtures import Placement, gate_schemas, run_token, seed_statements, select_statement
from tests._ossie_gate_suite import seeded_tables
from tests.integration import _presto_container as presto_container
from tests.integration import _spark_container as spark_container

#: The gate's SQL Server; 2025 adds the regular-expression functions.
SQLSERVER_2022 = "mcr.microsoft.com/mssql/server:2022-latest"
SQLSERVER_2025 = "mcr.microsoft.com/mssql/server:2025-latest"
_SA_PASSWORD = "YourStrong@Passw0rd1"  # NOSONAR(S2068) — testcontainer credentials, not real secrets
_ODBC = "ODBC Driver 18 for SQL Server"
#: How long a statement waits for the ``memory`` connector to see a worker.
_PRESTO_WORKER_WAIT = 120
_SNOWFLAKE_TOML = pathlib.Path("~/.snowflake/connections.toml").expanduser()
_SNOWFLAKE_CONNECTION = os.environ.get("SLAYER_SNOWFLAKE_CONNECTION", "slayer_test")
#: Oracle release → (image, service name of its default pluggable database).
ORACLE_IMAGES = {18: ("gvenzl/oracle-xe:18-slim-faststart", "XEPDB1"),
                 21: ("gvenzl/oracle-xe:21-slim", "XEPDB1"),
                 23: ("gvenzl/oracle-free:23-slim-faststart", "FREEPDB1")}
_ORACLE_USER, _ORACLE_PASSWORD = "gate", "Gate_pw1"  # NOSONAR(S2068) — testcontainer credentials
#: How long a read-only transaction may keep failing on a table created just before it (ORA-01466).
_ORACLE_SNAPSHOT_WAIT_SECONDS = 60


class ServerProvider(BaseModel):
    """A seeded server database: statements run through ``executor``, reads through SLayer's engine factory."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    placement: Placement
    fields: dict[str, Any]
    executor: Callable[[Sequence[str]], None]
    #: The server's major release, where the gate runs several (Oracle).
    release: int | None = None

    @property
    def engine(self) -> str:
        return self.placement.engine

    def run(self, statements: Sequence[str]) -> None:
        self.executor(statements)

    def fetch(self, sql: str) -> list[tuple[Any, ...]]:
        datasource = self.datasource("readback")
        try:
            with engine_factory.get_engine(datasource).connect() as connection:
                return [tuple(row) for row in connection.exec_driver_sql(sql).fetchall()]
        finally:
            engine_factory.invalidate_engine(datasource)

    def datasource(self, name: str) -> DatasourceConfig:
        return DatasourceConfig.model_validate({"name": name, **self.fields})


def _sqlalchemy_executor(url: str, **engine_kwargs: Any) -> Callable[[Sequence[str]], None]:
    def execute(statements: Sequence[str]) -> None:
        with disposable_engine(url, **engine_kwargs) as engine, engine.begin() as connection:
            for statement in statements:
                connection.exec_driver_sql(statement)
    return execute


def _seeded(provider: ServerProvider) -> ServerProvider:
    provider.run(seed_statements(provider.placement))
    return provider


def _require_docker(engine: str) -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # noqa: BLE001 — any failure means no Docker
        unavailable(engine, f"Docker not available: {exc}")


@contextlib.contextmanager
def postgres_provider(info: Any) -> Generator[ServerProvider]:
    """A fresh database on the ``pytest-postgresql`` server ``info``."""
    token = run_token()
    database = f"gate_{token}"
    with psycopg.connect(host=info.host, port=info.port, user=info.user, dbname="postgres", autocommit=True) as admin:
        admin.execute(pg_sql.SQL("CREATE DATABASE {}").format(pg_sql.Identifier(database)))
    url = f"postgresql+psycopg://{info.user}@{info.host}:{info.port}/{database}"
    fields = {"type": "postgres", "host": info.host, "port": info.port, "database": database,
              "username": info.user, "password": ""}
    try:
        yield _seeded(ServerProvider(placement=Placement(engine="postgres", token=token), fields=fields,
                                     executor=_sqlalchemy_executor(url)))
    finally:
        engine_factory.reset_cache()
        with psycopg.connect(host=info.host, port=info.port, user=info.user, dbname="postgres",
                             autocommit=True) as admin:
            admin.execute(pg_sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(pg_sql.Identifier(database)))


@contextlib.contextmanager
def _mysql_family_provider(*, engine: str, image: str) -> Generator[ServerProvider]:
    """MySQL or MariaDB: ``MySqlContainer`` sets the ``MYSQL_*`` environment both images read."""
    _require_docker(engine)
    token = run_token()
    database = f"gate_{token}"
    with MySqlContainer(image, username="slayer", password="slayer", root_password="root") as container:
        host, port = container.get_container_host_ip(), int(container.get_exposed_port(3306))
        _sqlalchemy_executor(f"mysql+pymysql://root:root@{host}:{port}/mysql")([f"CREATE DATABASE {database}"])
        fields = {"type": engine, "host": host, "port": port, "database": database, "username": "root",
                  "password": "root"}
        yield _seeded(ServerProvider(placement=Placement(engine=engine, token=token), fields=fields,
                                     executor=_sqlalchemy_executor(f"mysql+pymysql://root:root@{host}:{port}/{database}")))
        engine_factory.reset_cache()


@contextlib.contextmanager
def mysql_provider() -> Generator[ServerProvider]:
    with _mysql_family_provider(engine="mysql", image="mysql:8.0") as provider:
        yield provider


@contextlib.contextmanager
def mariadb_provider() -> Generator[ServerProvider]:
    with _mysql_family_provider(engine="mariadb", image="mariadb:11.8") as provider:
        yield provider


@contextlib.contextmanager
def clickhouse_provider() -> Generator[ServerProvider]:
    _require_docker("clickhouse")
    token = run_token()
    database = f"gate_{token}"
    container = ClickHouseContainer("clickhouse/clickhouse-server:25.12").with_env(
        "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
    with container as running:
        host, port = running.get_container_host_ip(), int(running.get_exposed_port(8123))
        user = getattr(running, "username", "default") or "default"
        password = getattr(running, "password", "") or ""
        auth = f"{user}:{password}@" if password else f"{user}@"
        _sqlalchemy_executor(f"clickhouse+http://{auth}{host}:{port}/default")([f"CREATE DATABASE {database}"])
        fields = {"type": "clickhouse", "host": host, "port": port, "database": database, "username": user,
                  "password": password}
        yield _seeded(ServerProvider(placement=Placement(engine="clickhouse", token=token), fields=fields,
                                     executor=_sqlalchemy_executor(f"clickhouse+http://{auth}{host}:{port}/{database}")))
        engine_factory.reset_cache()


@contextlib.contextmanager
def sqlserver_provider(image: str = SQLSERVER_2022) -> Generator[ServerProvider]:
    _require_docker("tsql")
    if _ODBC not in pyodbc.drivers():
        unavailable("tsql", f"no {_ODBC!r} visible to pyodbc (installed: {pyodbc.drivers()!r})")
    token = run_token()
    database = f"gate_{token}"
    with SqlServerContainer(image, password=_SA_PASSWORD) as container:
        host, port = container.get_container_host_ip(), int(container.get_exposed_port(1433))

        def url(db: str) -> str:
            return (f"mssql+pyodbc://sa:{_SA_PASSWORD.replace('@', '%40')}@{host}:{port}/{db}"
                    "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes")

        _sqlalchemy_executor(url("master"), isolation_level="AUTOCOMMIT")([f"CREATE DATABASE [{database}]"])
        fields = {"type": "mssql", "host": host, "port": port, "database": database, "username": "sa",
                  "password": _SA_PASSWORD}
        yield _seeded(ServerProvider(placement=Placement(engine="tsql", token=token), fields=fields,
                                     executor=_sqlalchemy_executor(url(database), isolation_level="AUTOCOMMIT")))
        engine_factory.reset_cache()


@contextlib.contextmanager
def trino_provider() -> Generator[ServerProvider]:
    _require_docker("trino")
    token = run_token()
    schema = f"gate_{token}"
    with TrinoContainer("trinodb/trino:483", container_start_timeout=180, mem_limit=TRINO_MEMORY) as container:
        host, port = container.get_container_host_ip(), int(container.get_exposed_port(8080))

        def execute(statements: Sequence[str]) -> None:
            with disposable_engine(f"trino://{container.user}@{host}:{port}/memory/{schema}") as engine:
                raw = engine.raw_connection()
                try:
                    cursor = raw.cursor()
                    for statement in statements:
                        cursor.execute(statement)
                        cursor.fetchall()
                finally:
                    raw.close()

        with disposable_engine(f"trino://{container.user}@{host}:{port}/memory") as engine:
            raw = engine.raw_connection()
            try:
                cursor = raw.cursor()
                cursor.execute(f"CREATE SCHEMA memory.{schema}")
                cursor.fetchall()
            finally:
                raw.close()
        fields = {"type": "trino", "host": host, "port": port, "database": f"memory/{schema}",
                  "username": container.user}
        yield _seeded(ServerProvider(placement=Placement(engine="trino", token=token), fields=fields,
                                     executor=execute))
        engine_factory.reset_cache()


def _oracle_major(connect: dict[str, Any]) -> int:
    connection = oracledb.connect(**connect)
    try:
        return int(str(connection.version).partition(".")[0])
    finally:
        connection.close()


def _await_read_only_reads(provider: ServerProvider) -> None:
    """Wait until a read-only transaction reads the last table seeded: one begun just after its DDL fails ORA-01466."""
    deadline = time.monotonic() + _ORACLE_SNAPSHOT_WAIT_SECONDS
    sql = select_statement(provider.placement, seeded_tables()[-1])
    while True:
        try:
            provider.fetch(sql)
            return
        except Exception as exc:  # noqa: BLE001 — only ORA-01466 is waited out
            if "ORA-01466" not in str(exc) or time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@contextlib.contextmanager
def oracle_provider() -> Generator[ServerProvider]:
    """The release ``$SLAYER_GATE_ORACLE_RELEASE`` selects; schemas are users, seeded as SYSTEM into the gate's."""
    _require_docker("oracle")
    release = oracle_release()
    image, service_name = ORACLE_IMAGES[release]
    token = run_token()
    with OracleDbContainer(image, username=_ORACLE_USER, password=_ORACLE_PASSWORD,
                           **oracle_container_kwargs()) as container:
        target = {"host": container.get_container_host_ip(), "port": int(container.get_exposed_port(1521)),
                  "service_name": service_name}
        system = {"user": "system", "password": container.oracle_password, **target}
        started = _oracle_major(system)
        problem = release_problem("oracle", started=started, selected=release)
        if problem:
            pytest.fail(problem)

        def execute(statements: Sequence[str]) -> None:
            connection = oracledb.connect(**system)
            try:
                with connection.cursor() as cursor:
                    cursor.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {_ORACLE_USER}")
                    for statement in statements:
                        cursor.execute(statement)
                connection.commit()
            finally:
                connection.close()

        execute([f"GRANT SELECT ANY TABLE TO {_ORACLE_USER}"])
        fields = {"type": "oracle", "username": _ORACLE_USER, "password": _ORACLE_PASSWORD, **target}
        provider = _seeded(ServerProvider(placement=Placement(engine="oracle", token=token, release=started),
                                          fields=fields, executor=execute, release=started))
        _await_read_only_reads(provider)
        yield provider
        engine_factory.reset_cache()


@contextlib.contextmanager
def presto_provider() -> Generator[ServerProvider]:
    _require_docker("presto")
    token = run_token()
    schema = f"gate_{token}"
    with tempfile.TemporaryDirectory() as config_dir, \
            presto_container.container(config_dir=pathlib.Path(config_dir)) as running:
        host, port = presto_container.wait_ready(running)

        def execute(statements: Sequence[str], *, schema_name: str = schema) -> None:
            connection = presto_container.connect(host, port, schema=schema_name)
            try:
                cursor = connection.cursor()
                for statement in statements:
                    presto_container.run_once_workers_join(cursor, statement,
                                                           deadline=time.monotonic() + _PRESTO_WORKER_WAIT)
            finally:
                connection.close()

        execute([f"CREATE SCHEMA memory.{schema}"], schema_name="default")
        fields = {"type": "presto", "host": host, "port": port, "username": presto_container.USER,
                  "catalog": "memory", "schema_name": schema}
        yield _seeded(ServerProvider(placement=Placement(engine="presto", token=token), fields=fields,
                                     executor=execute))
        engine_factory.reset_cache()


def _snowflake_profile() -> dict[str, Any]:
    if not _SNOWFLAKE_TOML.is_file():
        unavailable("snowflake", f"{_SNOWFLAKE_TOML} not present")
    with open(_SNOWFLAKE_TOML, "rb") as f:
        profile = tomllib.load(f).get(_SNOWFLAKE_CONNECTION)
    if not isinstance(profile, dict):
        unavailable("snowflake", f"no [{_SNOWFLAKE_CONNECTION}] profile in {_SNOWFLAKE_TOML}")
    return profile


@contextlib.contextmanager
def snowflake_provider() -> Generator[ServerProvider]:
    """Transient schemas on the profile's database: the gate's own, and one per wide-table schema."""
    profile = _snowflake_profile()
    token = run_token()
    schema = f"GATE_{token.upper()}"
    placement = Placement(engine="snowflake", token=token)
    try:
        connection = snowflake.connector.connect(connection_name=_SNOWFLAKE_CONNECTION)
    except Exception as exc:  # noqa: BLE001 — any failure means no Snowflake
        unavailable("snowflake", f"cannot connect via {_SNOWFLAKE_CONNECTION!r}: {exc}")
    schemas = [schema, *(placement.schema(s).upper() for s in gate_schemas())]

    def execute(statements: Sequence[str]) -> None:
        cursor = connection.cursor()
        try:
            if profile.get("warehouse"):
                cursor.execute(f"USE WAREHOUSE {profile['warehouse']}")
            if profile.get("database"):
                cursor.execute(f"USE DATABASE {profile['database']}")
            cursor.execute(f"USE SCHEMA {schema}")
            for statement in statements:
                cursor.execute(statement)
                if statement.startswith("CREATE SCHEMA"):  # it also makes the new schema current
                    cursor.execute(f"USE SCHEMA {schema}")
        finally:
            cursor.close()

    try:
        cursor = connection.cursor()
        if profile.get("database"):
            cursor.execute(f"USE DATABASE {profile['database']}")
        cursor.execute(f"CREATE TRANSIENT SCHEMA {schema}")
        cursor.close()
        fields = {"type": "snowflake", "connection_name": _SNOWFLAKE_CONNECTION, "schema_name": schema}
        yield _seeded(ServerProvider(placement=placement, fields=fields, executor=execute))
    finally:
        engine_factory.reset_cache()
        cursor = connection.cursor()
        try:
            if profile.get("database"):
                cursor.execute(f"USE DATABASE {profile['database']}")
            for name in schemas:
                cursor.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")
        finally:
            cursor.close()
            connection.close()


@contextlib.contextmanager
def bigquery_provider() -> Generator[ServerProvider]:
    """Datasets on ``$GCP_PROJECT_ID``: the gate's own, and one per wide-table schema."""
    project = os.environ.get("GCP_PROJECT_ID")
    if not project:
        unavailable("bigquery", "GCP_PROJECT_ID not set")
    try:
        client = bigquery.Client(project=project)
    except Exception as exc:  # noqa: BLE001 — any failure means no BigQuery
        unavailable("bigquery", f"no Google credentials: {exc}")
    token = run_token()
    dataset = f"gate_{token}"
    placement = Placement(engine="bigquery", token=token)
    datasets = [dataset, *(placement.schema(s) for s in gate_schemas())]

    def execute(statements: Sequence[str]) -> None:
        config = bigquery.QueryJobConfig(default_dataset=f"{project}.{dataset}")
        for statement in statements:
            client.query(statement, job_config=config).result()

    try:
        client.create_dataset(f"{project}.{dataset}")
        fields = {"type": "bigquery", "connection_string": f"bigquery://{project}/{dataset}"}
        yield _seeded(ServerProvider(placement=placement, fields=fields, executor=execute))
    finally:
        engine_factory.reset_cache()
        for name in datasets:
            client.delete_dataset(f"{project}.{name}", delete_contents=True, not_found_ok=True)
        client.close()


@contextlib.contextmanager
def redshift_provider() -> Generator[ServerProvider]:
    """Schemas on the CI workgroup's database: the gate's own, and one per wide-table schema."""
    creds = redshift_credentials()
    if creds is None:
        unavailable("redshift", "no SLAYER_REDSHIFT_* credentials")
    try:
        connection = redshift_connector.connect(host=creds.host, port=creds.port, database=creds.database,
                                                user=creds.user, password=creds.password)
    except Exception as exc:  # noqa: BLE001 — any failure means no Redshift
        unavailable("redshift", f"cannot connect: {exc}")
    connection.autocommit = True
    token = run_token()
    schema = f"gate_{token}"
    placement = Placement(engine="redshift", token=token)
    schemas = [schema, *(placement.schema(s) for s in gate_schemas())]

    def execute(statements: Sequence[str]) -> None:
        cursor = connection.cursor()
        try:
            cursor.execute(f"SET search_path TO {schema}")
            for statement in statements:
                cursor.execute(statement)
        finally:
            cursor.close()

    try:
        # Redshift refuses a search_path naming a schema that does not exist yet.
        creating = connection.cursor()
        try:
            creating.execute(f"CREATE SCHEMA {schema}")
        finally:
            creating.close()
        yield _seeded(ServerProvider(placement=placement, fields=creds.fields(schema_name=schema), executor=execute))
    finally:
        engine_factory.reset_cache()
        cursor = connection.cursor()
        try:
            for name in schemas:
                cursor.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")
        finally:
            cursor.close()
            connection.close()


@contextlib.contextmanager
def motherduck_provider() -> Generator[ServerProvider]:
    """The run's own MotherDuck database, every gate fixture seeded into it."""
    missing = missing_motherduck_env()
    if missing:
        unavailable("motherduck", f"{missing} unset")
    env = motherduck_env()
    token, region, admin = (str(env[k]) for k in ENV_KEYS)
    with run_database(token=token, region=region, admin=admin) as database:

        def execute(statements: Sequence[str]) -> None:
            with motherduck_connect(token=token, region=region, database=database) as connection:
                for statement in statements:
                    connection.execute(statement.encode())  # bytes: test-authored SQL is not a LiteralString

        fields = {"type": "motherduck", "region": region, "password": token, "database": database,
                  "schema_name": "main"}
        yield _seeded(ServerProvider(placement=Placement(engine="motherduck", token=run_token()), fields=fields,
                                     executor=execute))


@contextlib.contextmanager
def spark_provider(image: str) -> Generator[ServerProvider]:
    """A database of the run's own on ``image``'s Thrift server, and one per fixture schema."""
    if spark_container.IMPORT_ERROR is not None:
        unavailable("spark", f"testcontainers and impyla are needed: {spark_container.IMPORT_ERROR}")
    _require_docker("spark")
    token = run_token()
    database = f"gate_{token}"
    with spark_container.thrift_server(image) as container:
        server = spark_container.started(container)
        spark_container.run(server, [f"CREATE DATABASE {database}"])

        def execute(statements: Sequence[str]) -> None:
            spark_container.run(server, statements, database=database)

        # A Spark datasource reads its database from ``schema_name``.
        fields = {"type": "spark", "host": server[0], "port": server[1], "username": "slayer",
                  "schema_name": database}
        yield _seeded(ServerProvider(placement=Placement(engine="spark", token=token), fields=fields,
                                     executor=execute))
        engine_factory.reset_cache()


class ServerRun(BaseModel):
    """One run of the gate: a server engine, on ``image`` where the engine runs once per image."""

    model_config = ConfigDict(frozen=True)

    engine: str
    image: Optional[str] = None

    @property
    def id(self) -> str:
        return self.engine if self.image is None else f"{self.engine}-{spark_container.version(self.image)}"


def server_runs() -> tuple[ServerRun, ...]:
    """The selected server engines' runs: Spark once per selected image, every other engine once."""
    return tuple(run for engine in selected_servers() for run in (
        [ServerRun(engine=engine, image=image) for image in spark_container.images()] if engine == "spark"
        else [ServerRun(engine=engine)]))


@contextlib.contextmanager
def server_provider(run: ServerRun, request: pytest.FixtureRequest) -> Generator[ServerProvider]:
    """A seeded database for ``run``."""
    engine = run.engine
    if run.image is not None:
        with spark_provider(run.image) as provider:
            yield provider
        return
    if engine == "postgres":
        with postgres_provider(request.getfixturevalue("postgresql_proc")) as provider:
            yield provider
        return
    providers = {"mysql": mysql_provider, "mariadb": mariadb_provider, "clickhouse": clickhouse_provider,
                 "tsql": sqlserver_provider, "trino": trino_provider, "presto": presto_provider,
                 "snowflake": snowflake_provider, "bigquery": bigquery_provider, "motherduck": motherduck_provider,
                 "redshift": redshift_provider,
                 "oracle": oracle_provider}
    with providers[engine]() as provider:
        yield provider
