"""Live Oracle smoke suite on 23ai (session read-only) and 21c (per-transaction read-only), from typed fields.

Skipped when ``testcontainers[oracle]`` or ``oracledb`` is missing, or Docker is unreachable.
"""

from __future__ import annotations

import tempfile
import time
from collections.abc import Iterator
from typing import Any

import pytest
import sqlalchemy as sa
import sqlglot
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import QueuePool

from slayer.core.enums import DataType
from slayer.core.errors import DatasourceFieldError
from slayer.core.models import DatasourceConfig
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import SqlClientError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.ingestion import (
    IngestionScanReport,
    ingest_datasource_idempotent,
    ingest_datasource_report_async,
)
from slayer.live_schema.schema_scope import IngestScope, SchemaContext, resolve_ingest_scope, sql_table_location
from slayer.sql.dialects import get_dialect
from tests.integration._dollar_names import (
    DOLLAR_SCHEMA_ROWS,
    EXACT_ROWS,
    FOLDED_ROWS,
    UNDERSCORE_ROWS,
    DollarSeed,
    check_dollar_default_schema,
    check_dollar_schema,
    check_dollar_table,
    check_quoted_dollar_name,
    check_underscore_table,
)
from slayer.storage.yaml_storage import YAMLStorage
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("testcontainers.oracle")
oracledb = pytest.importorskip("oracledb")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.oracle import OracleDbContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_USER, _PASSWORD = "slayer", "slayer_pw"
# Owns no tables; reads ``_USER``'s.
_READER, _READER_PASSWORD = "reader", "reader_pw"
_QUOTED_SCHEMA = "Sales Data"
# A plain name Python's ``str.upper()`` folds to ``STRASSE_1``; Oracle to ``STRAßE_1``.
_FOLDED_SCHEMA = "straße_1"

_SECOND_USER = [
    f"CREATE USER {_READER} IDENTIFIED BY {_READER_PASSWORD}",
    f"GRANT CREATE SESSION TO {_READER}",
    f"GRANT SELECT ON {_USER}.orders TO {_READER}",
    f"GRANT SELECT ON {_USER}.customers TO {_READER}",
    f'CREATE USER "{_QUOTED_SCHEMA}" IDENTIFIED BY {_READER_PASSWORD}',
    f"CREATE USER {_FOLDED_SCHEMA} IDENTIFIED BY {_READER_PASSWORD}",
]
_CURRENT_SCHEMA = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AS s FROM dual"

# image → (service name of its default pluggable database, whether the server has a session read-only mode)
_IMAGES = {
    "gvenzl/oracle-free:23-slim-faststart": ("FREEPDB1", True),
    "gvenzl/oracle-xe:21-slim": ("XEPDB1", False),
}

_SNAPSHOT_WAIT_SECONDS = 30

_SEED = [
    "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY, region VARCHAR2(10))",
    "INSERT INTO customers VALUES (1, 'EU')",
    "INSERT INTO customers VALUES (2, 'US')",
    "INSERT INTO customers VALUES (3, 'EU')",
    "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, status VARCHAR2(20), amount NUMBER(12,2), "
    "customer_id NUMBER(10) REFERENCES customers (id), ordered_at DATE)",
    "INSERT INTO orders VALUES (1, 'paid', 100.25, 1, DATE '2024-01-02')",
    "INSERT INTO orders VALUES (2, 'paid', 200.50, 2, DATE '2024-01-01')",
    "INSERT INTO orders VALUES (3, 'open', 50.00, 3, DATE '2024-01-03')",
]


@pytest.fixture(scope="module", autouse=True)
def _docker_available_or_skip() -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        pytest.skip(f"Docker not available: {exc}")


class _Server:
    def __init__(self, container: Any, *, service_name: str, session_read_only: bool) -> None:
        self.host = container.get_container_host_ip()
        self.port = int(container.get_exposed_port(1521))
        self.service_name = service_name
        self.session_read_only = session_read_only
        self.system_password = container.oracle_password

    def datasource(self, name: str = "ora", **overrides: Any) -> DatasourceConfig:
        fields: dict[str, Any] = dict(
            type="oracle", host=self.host, port=self.port, username=_USER, password=_PASSWORD,
            service_name=self.service_name,
        )
        return DatasourceConfig(name=name, **{**fields, **overrides})

    def reader(self, name: str = "ora_reader", **overrides: Any) -> DatasourceConfig:
        return self.datasource(name=name, username=_READER, password=_READER_PASSWORD, **overrides)

    def url(self, user: str = _USER, password: str = _PASSWORD) -> str:
        return f"oracle+oracledb://{user}:{password}@{self.host}:{self.port}/?service_name={self.service_name}"

    def system_connection(self) -> Any:
        return oracledb.connect(
            user="system", password=self.system_password, host=self.host, port=self.port,
            service_name=self.service_name,
        )


def _run_all(statements: list[str], **connect: Any) -> None:
    conn = oracledb.connect(**connect)
    try:
        with conn.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
        conn.commit()
    finally:
        conn.close()


def _await_read_only_reads(tables: tuple[str, ...] = (f"{_USER}.orders",), **connect: Any) -> None:
    """Wait until a read-only transaction reads ``tables``: one begun seconds after their DDL fails with ORA-01466."""
    deadline = time.monotonic() + _SNAPSHOT_WAIT_SECONDS
    conn = oracledb.connect(**connect)
    try:
        while True:
            try:
                with conn.cursor() as cur:
                    cur.execute("SET TRANSACTION READ ONLY")
                    for table in tables:
                        cur.execute(f"SELECT COUNT(*) FROM {table}")
                        cur.fetchall()
                return
            except oracledb.DatabaseError as exc:
                if "ORA-01466" not in str(exc) or time.monotonic() > deadline:
                    raise
                time.sleep(0.5)
            finally:
                conn.rollback()
    finally:
        conn.close()


@pytest.fixture(scope="module", params=sorted(_IMAGES), ids=lambda image: image.split(":")[0].rsplit("-", 1)[-1])
def oracle(request: pytest.FixtureRequest) -> Iterator[_Server]:
    service_name, session_read_only = _IMAGES[request.param]
    with OracleDbContainer(request.param, username=_USER, password=_PASSWORD) as container:
        server = _Server(container, service_name=service_name, session_read_only=session_read_only)
        target = dict(host=server.host, port=server.port, service_name=service_name)
        _run_all(_SEED, user=_USER, password=_PASSWORD, **target)
        _run_all(_SECOND_USER, user="system", password=server.system_password, **target)
        _await_read_only_reads(user=_READER, password=_READER_PASSWORD, **target)
        yield server


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


# ---------------------------------------------------------------------------
# Connect, ingest one schema, run one aggregate
# ---------------------------------------------------------------------------


async def test_oracle_runs_end_to_end(oracle: _Server) -> None:
    result = await ingest_and_aggregate(oracle.datasource(), table="orders", metric="sum({t}.amount)")
    assert result.field("orders", "status").datatype is DataType.STRING
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    assert float(result.value()) == pytest.approx(350.75)


def test_a_wrong_oracle_password_fails_cleanly(oracle: _Server) -> None:
    assert_fails_cleanly(oracle.datasource(name="ora_wrong", password="not-the-password"), probe="SELECT 1 FROM dual")


# ---------------------------------------------------------------------------
# Every transaction SLayer opens is read-only
# ---------------------------------------------------------------------------


def _insert(engine: sa.Engine) -> None:
    """A write; rolled back if it gets through, so the next probe sees the seeded rows."""
    with engine.connect() as conn:
        try:
            conn.exec_driver_sql("INSERT INTO orders (id, status, amount) VALUES (99, 'x', 1)")
        finally:
            conn.rollback()


def _insert_after_invalidate(engine: sa.Engine) -> None:
    with engine.connect() as conn:
        conn.exec_driver_sql("SELECT 1 FROM dual")
        conn.invalidate()
    _insert(engine)


def _read_only_error(server: _Server) -> str:
    return "ORA-28193" if server.session_read_only else "ORA-01456"


@pytest.mark.parametrize("write", [_insert, _insert_after_invalidate], ids=["fresh", "replacement"])
@pytest.mark.parametrize("form", ["fields", "connection_string"])
def test_oracle_refuses_writes(oracle: _Server, form: str, write: Any) -> None:
    ds = oracle.datasource() if form == "fields" else DatasourceConfig(
        name="ora_url", type="oracle", connection_string=oracle.url(),
    )
    engine = engine_factory.get_engine(ds)
    with pytest.raises(DBAPIError, match=_read_only_error(oracle)):
        write(engine)


def test_queries_still_run_on_a_read_only_engine(oracle: _Server) -> None:
    client = SlayerSQLClient(oracle.datasource())
    try:
        rows = client.execute_sync("SELECT COUNT(*) AS n FROM orders").rows
    finally:
        client.close()
    assert [{k.lower(): v for k, v in r.items()} for r in rows] == [{"n": 3}]


def _execute_count(server: _Server, sid: int) -> int:
    conn = server.system_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT s.value FROM v$sesstat s JOIN v$statname n ON s.statistic# = n.statistic# "
                "WHERE n.name = 'execute count' AND s.sid = :sid", sid=sid,
            )
            (value,) = cur.fetchone()
    finally:
        conn.close()
    return int(value)


def test_session_read_only_costs_no_statement(oracle: _Server) -> None:
    if not oracle.session_read_only:
        pytest.skip("this server starts each transaction read-only, one statement each")
    client = SlayerSQLClient(oracle.datasource())
    try:
        (row,) = client.execute_sync("SELECT SYS_CONTEXT('USERENV', 'SID') AS sid FROM dual").rows
        sid = int(next(iter(row.values())))
        before = _execute_count(oracle, sid)
        for n in range(3):
            client.execute_sync(f"SELECT {n} AS n FROM dual")
        after = _execute_count(oracle, sid)
    finally:
        client.close()
    assert after - before == 3


# ---------------------------------------------------------------------------
# schema_name is each connection's current schema
# ---------------------------------------------------------------------------


def _values(ds: DatasourceConfig, *statements: str) -> list[Any]:
    """The single value each of ``statements`` returns, run in order through one client."""
    client = SlayerSQLClient(ds)
    try:
        found = []
        for statement in statements:
            (row,) = client.execute_sync(statement).rows
            (value,) = row.values()
            found.append(value)
        return found
    finally:
        client.close()


def test_unqualified_names_resolve_in_the_schema(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name=_USER), "SELECT COUNT(*) AS n FROM orders") == [3]


def test_a_plain_name_is_read_as_oracle_reads_it(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name="slayer"), _CURRENT_SCHEMA) == ["SLAYER"]


def test_any_other_name_is_taken_as_written(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name=_QUOTED_SCHEMA), _CURRENT_SCHEMA) == [_QUOTED_SCHEMA]


@pytest.mark.parametrize("outer", ["dummy", '"1"'])
def test_an_outer_column_keeps_its_binding(oracle: _Server, outer: str) -> None:
    """Spec: sql/statement-assembly › An outer column keeps its binding on Oracle."""
    statement = f"SELECT (SELECT {outer}) AS r FROM (SELECT 'outer' AS {outer}) t"
    assert _values(oracle.datasource(), sqlglot.parse_one(statement, dialect="oracle").sql(dialect="oracle")) == ["outer"]


def test_the_engine_default_schema_is_the_one_oracle_sets(oracle: _Server) -> None:
    engine = engine_factory.get_engine(oracle.reader(schema_name=_FOLDED_SCHEMA))
    with engine.connect() as connection:
        default = sa.inspect(connection).default_schema_name
    assert default is not None
    assert engine.dialect.denormalize_name(default) == "STRAßE_1"


def test_the_schema_applies_with_a_connection_string(oracle: _Server) -> None:
    url = oracle.url(user=_READER, password=_READER_PASSWORD)
    ds = DatasourceConfig(name="ora_raw", type="oracle", connection_string=url, schema_name="slayer")
    assert _values(ds, _CURRENT_SCHEMA, "SELECT COUNT(*) AS n FROM orders") == ["SLAYER", 3]


async def test_ingestion_with_no_schema_given_uses_it(oracle: _Server) -> None:
    ds = oracle.reader(schema_name=_USER)
    result = await ingest_and_aggregate(ds, table="orders", metric="sum({t}.amount)")
    assert float(result.value()) == pytest.approx(350.75)
    client = SlayerSQLClient(ds)
    try:
        default = await client.default_schema()
    finally:
        await client.aclose()
        client.close()
    assert default is not None
    assert default.upper() == "SLAYER"


def test_a_reused_connection_keeps_the_schema(oracle: _Server) -> None:
    stray = f"ALTER SESSION SET CURRENT_SCHEMA = {_READER}"
    ds = oracle.reader(schema_name=_USER)
    client = SlayerSQLClient(ds)
    try:
        client.execute_sync(_CURRENT_SCHEMA)
        with pytest.raises(SqlClientError):
            client.execute_sync(stray)
        (row,) = client.execute_sync(_CURRENT_SCHEMA).rows
    finally:
        client.close()
    assert list(row.values()) == ["SLAYER"]
    pool = engine_factory.get_engine(ds).pool
    assert isinstance(pool, QueuePool)
    assert pool.checkedin() == 1


def test_a_schema_that_does_not_exist_fails_cleanly(oracle: _Server) -> None:
    ds = oracle.reader(name="ora_missing", schema_name="no_such_schema")
    client = SlayerSQLClient(ds)
    try:
        with pytest.raises(DatasourceFieldError) as raised:
            client.execute_sync("SELECT 1 FROM dual")
    finally:
        client.close()
    assert raised.value.fields == ["schema_name"]
    assert ds.name in str(raised.value)
    pool = engine_factory.get_engine(ds).pool
    assert isinstance(pool, QueuePool)
    assert pool.checkedout() == 0


def test_no_schema_set_keeps_the_users_own(oracle: _Server) -> None:
    assert _values(oracle.reader(), _CURRENT_SCHEMA) == [_READER.upper()]


# ---------------------------------------------------------------------------
# Oracle-maintained users (spec: models/ingest-scope)
# ---------------------------------------------------------------------------


async def _oracle_scope(ds: DatasourceConfig, *, requested: list[str] | None = None,
                        all_schemas: bool = False) -> IngestScope:
    client = SlayerSQLClient(ds)
    try:
        return await resolve_ingest_scope(client=client, requested=requested, all_schemas=all_schemas,
                                          datasource_schema=None)
    finally:
        await client.aclose()
        client.close()


async def test_all_schemas_lists_no_oracle_maintained_user(oracle: _Server) -> None:
    """Spec: models/ingest-scope › All schemas on Oracle lists no maintained user."""
    conn = oracle.system_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT username FROM all_users WHERE oracle_maintained = 'Y'")
            maintained = {row[0] for row in cur.fetchall()}
    finally:
        conn.close()
    assert {"SYS", "SYSTEM"} <= maintained
    ctx = SchemaContext(ds_type="oracle")
    scope = await _oracle_scope(oracle.datasource(), all_schemas=True)
    in_scope = {ctx.identity(ref.location)[1] for ref in scope.schemas}
    assert {_USER.upper(), _READER.upper(), _QUOTED_SCHEMA} <= in_scope
    assert not in_scope & maintained
    report = await _oracle_report(oracle.datasource(), all_schemas=True)
    owners = set()
    for dataset in report.datasets:
        table = dataset.source_table()
        assert table is not None
        location = sql_table_location(table, dialect=get_dialect("oracle")).schema_location
        owners.add(_USER.upper() if location is None else ctx.identity(location)[1])  # bare: the connection default
    assert _USER.upper() in owners
    assert not owners & maintained


async def _oracle_report(ds: DatasourceConfig, **scope: Any) -> IngestionScanReport:
    client = SlayerSQLClient(ds)
    try:
        return await ingest_datasource_report_async(ds, client=client, **scope)
    finally:
        await client.aclose()
        client.close()


async def test_a_requested_system_schema_is_skipped(oracle: _Server) -> None:
    """Spec: models/ingest-scope › A requested SYSTEM schema is skipped on Oracle."""
    report = await _oracle_report(oracle.datasource(), schemas=["SYSTEM"])
    assert report.datasets == []
    assert [s.token for s in report.skipped_schemas] == ["SYSTEM"]
    assert "never ingested" in report.skipped_schemas[0].reason


# ---------------------------------------------------------------------------
# A live name holding ``$`` (spec: models/table-names)
# ---------------------------------------------------------------------------

_DOLLAR = DollarSeed(sales="SALES", archive="ARCHIVE", dollar_schema="APP$DATA")


def _rows(table: str, n: int) -> list[str]:
    return [f"INSERT INTO {table} VALUES ({i})" for i in range(1, n + 1)]


_DOLLAR_TABLES = {f"{_DOLLAR.sales}.ORDERS$HIST": FOLDED_ROWS, f'{_DOLLAR.archive}."orders$hist"': EXACT_ROWS,
                  f'{_DOLLAR.sales}."_X"': UNDERSCORE_ROWS,
                  f"{_DOLLAR.dollar_schema}.{_DOLLAR.orders}": DOLLAR_SCHEMA_ROWS}
_DOLLAR_DDL = [
    *[f"CREATE USER {user} IDENTIFIED BY {_READER_PASSWORD} QUOTA UNLIMITED ON users"
      for user in (_DOLLAR.sales, _DOLLAR.archive, _DOLLAR.dollar_schema)],
    *[statement for table, n in _DOLLAR_TABLES.items()
      for statement in (f"CREATE TABLE {table} (id NUMBER(10) PRIMARY KEY)", *_rows(table, n),
                        f"GRANT SELECT ON {table} TO {_READER}")],
]


@pytest.fixture(scope="module")
def dollar_names(oracle: _Server) -> _Server:
    """``oracle`` whose users ``SALES``, ``ARCHIVE`` and ``APP$DATA`` hold ``_DOLLAR``'s tables, all readable by
    ``_READER``."""
    target = dict(host=oracle.host, port=oracle.port, service_name=oracle.service_name)
    _run_all(_DOLLAR_DDL, user="system", password=oracle.system_password, **target)
    _await_read_only_reads(tuple(_DOLLAR_TABLES), user=_READER, password=_READER_PASSWORD, **target)
    return oracle


async def test_a_table_name_holding_a_dollar_sign(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A table name holding a dollar sign."""
    await check_dollar_table(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_quoted_lower_case_dollar_name_stays_exact(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A quoted lower-case name holding a dollar sign stays exact."""
    await check_quoted_dollar_name(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_schema_name_holding_a_dollar_sign(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A schema name holding a dollar sign."""
    await check_dollar_schema(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_name_oracle_reads_only_quoted(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A name Oracle reads only quoted."""
    await check_underscore_table(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_persisted_default_schema_holding_a_dollar_sign(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A persisted default schema holding a dollar sign."""
    ds = dollar_names.reader(schema_name=_DOLLAR.dollar_schema.lower())
    assert _values(ds, _CURRENT_SCHEMA) == [_DOLLAR.dollar_schema]
    await check_dollar_default_schema(ds, path=str(tmp_path), seed=_DOLLAR)
# Shapes whose SQL holds SLayer's minted `_`-leading names
# ---------------------------------------------------------------------------


async def _run_query(ds: DatasourceConfig, query: Any) -> list[dict[str, Any]]:
    """Ingest ``orders`` and ``customers`` of ``ds``, then run ``query``; its rows."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds),
                                               include_tables=["orders", "customers"])
            return list((await engine.execute(query=query)).data)
        finally:
            await engine.aclose()
            engine.close()


# shape → (query, result columns, expected rows in order)
_MINTED_SHAPES: dict[str, tuple[Any, tuple[str, ...], list[tuple[Any, ...]]]] = {
    "window": ({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "m"}],
        "order": [{"field": "max(ROW_NUMBER() OVER (ORDER BY orders.amount))", "direction": "desc"}],
    }, ("orders.status", "m"), [("paid", 300.75), ("open", 50.0)]),
    "semi_join": ({
        "population": "orders", "metrics": [{"metric": "count(customers.id)", "alias": "m"}],
        "filters": ["orders.status = 'paid'", "customers.region = 'EU'"],
    }, ("m",), [(1,)]),
    "stages": ([
        {"name": "s1", "population": "orders", "dimensions": ["orders.status"],
         "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]},
        {"population": "s1", "metrics": [{"metric": "max(s1.total)", "alias": "m"}]},
    ], ("m",), [(300.75,)]),
    "first": ({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "first(orders.amount, orders.ordered_at)", "alias": "m"}],
        "order": [{"field": "orders.status"}],
    }, ("orders.status", "m"), [("open", 50.0), ("paid", 200.5)]),
}


@pytest.mark.parametrize("shape", sorted(_MINTED_SHAPES))
async def test_minted_names_run_on_oracle(oracle: _Server, shape: str) -> None:
    """Spec: sql/statement-assembly › An emitted identifier is one the database reads."""
    query, columns, expected = _MINTED_SHAPES[shape]
    query = [SlayerQuery.model_validate(q) for q in query] if isinstance(query, list) else SlayerQuery.model_validate(query)
    rows = await _run_query(oracle.datasource(name=f"ora_{shape}"), query)
    got = [tuple(float(r[c]) if c == "m" else r[c] for c in columns) for r in rows]
    assert got == [tuple(pytest.approx(v) if isinstance(v, float) else v for v in row) for row in expected]
