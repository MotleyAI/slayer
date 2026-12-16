"""A JSON-typed result cell is the database's JSON text (spec: results/value-encoding)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator, Sequence
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest

from slayer.core.format import JsonText
from slayer.core.models import DatasourceConfig
from slayer.database import client as client_module
from slayer.database import engine_factory
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import ResultCellKind
from tests import _motherduck_fake as fake
from tests._engine_helpers import disposable_engine

JSON, JSON_LIST, LIST, OTHER = ResultCellKind.JSON, ResultCellKind.JSON_LIST, ResultCellKind.LIST, ResultCellKind.OTHER


def _row(name: str, code: Any) -> tuple[Any, ...]:
    """One DB-API ``cursor.description`` row."""
    return (name, code, None, None, None, None, True)


def _is_json_text(value: Any, text: str) -> bool:
    return isinstance(value, JsonText) and value == text


def _assert_json_texts(row: dict[str, Any], expected: dict[str, str | None]) -> None:
    for name, text in expected.items():
        if text is None:
            assert row[name] is None, name
        else:
            assert _is_json_text(row[name], text), (name, type(row[name]), row[name])


# --------------------------------------------------------------------------- #
# Which result columns are JSON-typed
# --------------------------------------------------------------------------- #
CLASSIFIED = [
    pytest.param("postgres", 114, JSON, id="postgres-json"),
    pytest.param("postgres", 3802, JSON, id="postgres-jsonb"),
    pytest.param("postgres", 199, JSON_LIST, id="postgres-json[]"),
    pytest.param("postgres", 3807, JSON_LIST, id="postgres-jsonb[]"),
    pytest.param("postgres", 1009, LIST, id="postgres-text[]"),
    pytest.param("postgres", 25, OTHER, id="postgres-text"),
    pytest.param("postgres", 99999, OTHER, id="postgres-unknown-oid"),
    pytest.param("motherduck", 114, JSON, id="motherduck-json"),
    pytest.param("motherduck", 199, JSON_LIST, id="motherduck-json[]"),
    pytest.param("motherduck", 20, OTHER, id="motherduck-bigint"),
    pytest.param("duckdb", "JSON", JSON, id="duckdb-JSON"),
    pytest.param("duckdb", "json", JSON, id="duckdb-json-lowercase"),
    pytest.param("duckdb", "JSON[]", JSON_LIST, id="duckdb-JSON[]"),
    pytest.param("duckdb", "INTEGER[]", LIST, id="duckdb-INTEGER[]"),
    pytest.param("duckdb", "JSON[3]", JSON_LIST, id="duckdb-JSON[3]"),
    pytest.param("duckdb", "JSON [2]", JSON_LIST, id="duckdb-JSON-space-[2]"),
    pytest.param("duckdb", "JSON[][]", JSON_LIST, id="duckdb-JSON[][]"),
    pytest.param("duckdb", "INTEGER[3]", LIST, id="duckdb-INTEGER[3]"),
    pytest.param("duckdb", "JSON[x]", OTHER, id="duckdb-JSON[x]-not-a-list"),    pytest.param("duckdb", "VARCHAR", OTHER, id="duckdb-varchar"),
    pytest.param("duckdb", "STRUCT(a JSON)", OTHER, id="duckdb-struct"),
    pytest.param("duckdb", None, OTHER, id="duckdb-no-type"),
    pytest.param("snowflake", 5, JSON, id="snowflake-variant"),
    pytest.param("snowflake", 9, JSON, id="snowflake-object"),
    pytest.param("snowflake", 10, LIST, id="snowflake-array"),
    pytest.param("snowflake", 2, OTHER, id="snowflake-text"),
    pytest.param("clickhouse", "JSON", JSON, id="clickhouse-json"),
    pytest.param("clickhouse", "Nullable(JSON)", JSON, id="clickhouse-nullable-json"),
    pytest.param("clickhouse", "Object('json')", JSON, id="clickhouse-object-json"),
    pytest.param("clickhouse", "Array(JSON)", JSON_LIST, id="clickhouse-array-json"),
    pytest.param("clickhouse", "Array(Nullable(JSON))", JSON_LIST, id="clickhouse-array-nullable-json"),
    pytest.param("clickhouse", "Array(Int64)", LIST, id="clickhouse-array-int"),
    pytest.param("clickhouse", "String", OTHER, id="clickhouse-string"),
    pytest.param("mysql", 245, JSON, id="mysql-json"),
    pytest.param("mysql", 253, OTHER, id="mysql-varchar"),
    pytest.param("bigquery", "JSON", JSON, id="bigquery-json"),
    pytest.param("bigquery", "ARRAY<JSON>", JSON_LIST, id="bigquery-array-json"),
    pytest.param("bigquery", "STRING", OTHER, id="bigquery-string"),
    pytest.param("trino", "json", JSON, id="trino-json"),
    pytest.param("trino", "array(json)", JSON_LIST, id="trino-array-json"),
    pytest.param("trino", "varchar", OTHER, id="trino-varchar"),
    pytest.param("sqlite", None, OTHER, id="sqlite-no-type"),
]


@pytest.mark.parametrize(("ds_type", "code", "kind"), CLASSIFIED)
def test_result_cell_kind(ds_type: str, code: Any, kind: ResultCellKind) -> None:
    assert dialect_for_ds_type(ds_type).result_cell_kind(_row("c", code)) is kind


# --------------------------------------------------------------------------- #
# The read step over cursor descriptions
# --------------------------------------------------------------------------- #
class _Result:
    """The slice of a SQLAlchemy result ``_fetch_rows`` reads."""

    returns_rows = True

    def __init__(self, description: Sequence[tuple[Any, ...]], rows: Sequence[tuple[Any, ...]]) -> None:
        self.cursor = SimpleNamespace(description=list(description))
        self._rows = list(rows)

    def keys(self) -> list[str]:
        return [d[0] for d in self.cursor.description]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


def _read(ds_type: str, columns: Sequence[tuple[str, Any]], *rows: tuple[Any, ...]) -> list[dict[str, Any]]:
    result = _Result([_row(name, code) for name, code in columns], rows)
    return client_module._fetch_rows(result, dialect=dialect_for_ds_type(ds_type), json_text=True)


class TestReadStep:
    def test_json_cells_are_json_text_and_sql_null_stays_null(self) -> None:
        rows = _read("postgres", [("j", 114), ("b", 3802)], ('{"a":1}', "null"), (None, None))
        _assert_json_texts(rows[0], {"j": '{"a":1}', "b": "null"})
        assert rows[1] == {"j": None, "b": None}

    def test_json_list_elements_are_json_text(self) -> None:
        (row,) = _read("postgres", [("l", 3807)], (['{"b": 2}', "null", None],))
        assert isinstance(row["l"], list)
        first, second, third = row["l"]
        assert _is_json_text(first, '{"b": 2}')
        assert _is_json_text(second, "null")
        assert third is None

    def test_a_driver_tuple_of_json_is_a_list_of_json_text(self) -> None:
        (row,) = _read("duckdb", [("l", "JSON[]")], (('{"b":2}', "null"),))
        assert row["l"] == ['{"b":2}', "null"]
        assert all(isinstance(e, JsonText) for e in row["l"])

    def test_a_column_not_typed_json_is_read_as_the_driver_returns_it(self) -> None:
        struct = {"a": 1}
        (row,) = _read("duckdb", [("t", "VARCHAR"), ("s", "STRUCT(a INTEGER)"), ("u", None)],
                       ('{"a":1}', struct, struct))
        assert type(row["t"]) is str
        assert row["s"] is struct
        assert row["u"] is struct

    def test_snowflake_variant_and_object_are_json_text_beside_an_array(self) -> None:
        (row,) = _read("snowflake", [("v", 5), ("o", 9), ("a", 10), ("t", 2)],
                       ('{\n  "k": 1\n}', '{"x": null}', '[1, "y"]', "plain"))
        _assert_json_texts(row, {"v": '{\n  "k": 1\n}', "o": '{"x": null}'})
        assert row["a"] == [1, "y"]
        assert not isinstance(row["a"], JsonText)
        assert type(row["t"]) is str

    def test_clickhouse_readers_keep_working_beside_a_json_column(self) -> None:
        (row,) = _read("clickhouse", [("j", "Nullable(JSON)"), ("b", "Bool"), ("a", "Array(Int64)")],
                       ('{"a":1}', "true", "[1,2]"))
        _assert_json_texts(row, {"j": '{"a":1}'})
        assert row["b"] is True
        assert row["a"] == [1, 2]

    def test_a_statement_returning_no_rows_reads_none(self) -> None:
        result = _Result([], [])
        result.returns_rows = False
        assert client_module._fetch_rows(result, dialect=dialect_for_ds_type("postgres"), json_text=True) == []

    def test_clickhouse_array_of_json_elements_are_json_text(self) -> None:
        (row,) = _read("clickhouse", [("l", "Array(Nullable(JSON))")], ("['{\"a\":1,\"b\":\"x, y\"}',NULL,'{\"c\":[1,2]}']",))
        first, second, third = row["l"]
        assert _is_json_text(first, '{"a":1,"b":"x, y"}')
        assert second is None
        assert _is_json_text(third, '{"c":[1,2]}')


# --------------------------------------------------------------------------- #
# DuckDB, in process
# --------------------------------------------------------------------------- #
_DUCKDB_SQL = (
    "SELECT '{\"a\":1}'::JSON AS o, 'null'::JSON AS jn, NULL::JSON AS sn, '\"abc\"'::JSON AS s, "
    "'12345678901234567890.12'::JSON AS n, ['{\"b\":2}'::JSON, 'null'::JSON, NULL::JSON] AS l"
)
_DUCKDB_TEXTS: dict[str, str | None] = {
    "o": '{"a":1}', "jn": "null", "sn": None, "s": '"abc"', "n": "12345678901234567890.12",
}


@pytest.fixture
def duckdb_client() -> Iterator[SlayerSQLClient]:
    ds = DatasourceConfig(name="json_duckdb", type="duckdb", database=":memory:")
    client = SlayerSQLClient(datasource=ds)
    yield client
    asyncio.run(client.aclose())
    client.close()
    engine_factory.invalidate_engine(ds)


def _assert_duckdb_row(row: dict[str, Any]) -> None:
    _assert_json_texts(row, _DUCKDB_TEXTS)
    first, second, third = row["l"]
    assert _is_json_text(first, '{"b":2}')
    assert _is_json_text(second, "null")
    assert third is None


class TestDuckdb:
    def test_execute(self, duckdb_client: SlayerSQLClient) -> None:
        (row,) = asyncio.run(duckdb_client.execute(_DUCKDB_SQL)).rows
        _assert_duckdb_row(row)

    def test_execute_sync(self, duckdb_client: SlayerSQLClient) -> None:
        (row,) = duckdb_client.execute_sync(_DUCKDB_SQL).rows
        _assert_duckdb_row(row)

    def test_a_stored_json_column(self, tmp_path: Any) -> None:
        path = str(tmp_path / "docs.duckdb")
        con = duckdb.connect(path)
        try:
            con.execute("CREATE TABLE docs (id INTEGER, doc JSON)")
            con.execute("INSERT INTO docs VALUES (1, '{\"a\": [1, \"x\"]}'), (2, 'null'), (3, NULL)")
        finally:
            con.close()
        ds = DatasourceConfig(name="json_duckdb_file", type="duckdb", database=path)
        client = SlayerSQLClient(datasource=ds)
        try:
            rows = asyncio.run(client.execute("SELECT id, doc FROM docs ORDER BY id")).rows
        finally:
            asyncio.run(client.aclose())
            client.close()
            engine_factory.invalidate_engine(ds)
        assert _is_json_text(rows[0]["doc"], '{"a": [1, "x"]}')
        assert _is_json_text(rows[1]["doc"], "null")
        assert rows[2]["doc"] is None


# --------------------------------------------------------------------------- #
# A caller-supplied engine: read as its driver returns it
# --------------------------------------------------------------------------- #
_CALLER_SQL = "SELECT '\"null\"'::JSON AS s, '{\"a\":1}'::JSON AS o"


class TestCallerEngine:
    def test_cells_are_what_the_callers_driver_returns(self) -> None:
        with disposable_engine("duckdb:///:memory:") as engine:
            client = SlayerSQLClient(
                DatasourceConfig(name="json_caller", type="duckdb", database=":memory:"), sa_engine=engine,
            )
            try:
                row = client.execute_sync(_CALLER_SQL).rows[0]
            finally:
                client.close()
            with engine.connect() as conn:
                direct = dict(conn.exec_driver_sql(_CALLER_SQL).mappings().one())
        assert type(row["s"]) is str
        assert row == {"s": "null", "o": {"a": 1}} == direct


# --------------------------------------------------------------------------- #
# MotherDuck, over the fake Postgres endpoint (psycopg's own loaders)
# --------------------------------------------------------------------------- #
_MD_SQL = "SELECT doc FROM docs"
_JSON_OID = 114
_JSON_ARRAY_OID = 199

Runner = Callable[[SlayerSQLClient, str], ExecutionResult]


def _md_sync(client: SlayerSQLClient, sql: str) -> ExecutionResult:
    return client.execute_sync(sql)


def _md_async(client: SlayerSQLClient, sql: str) -> ExecutionResult:
    return asyncio.run(client.execute(sql))


@pytest.fixture
def md_server(monkeypatch: pytest.MonkeyPatch) -> Iterator[fake.FakeServer]:
    engine_factory.reset_cache()
    yield fake.install(monkeypatch)
    engine_factory.reset_cache()


@pytest.fixture(params=[_md_sync, _md_async], ids=["sync", "async"])
def md_run(request: pytest.FixtureRequest) -> Runner:
    return request.param


class TestMotherDuck:
    def test_json_cells_are_the_endpoints_text(self, md_server: fake.FakeServer, md_run: Runner) -> None:
        md_server.answers(_MD_SQL, columns=[("doc", _JSON_OID)],
                          rows=[(b'{"a":1}',), (b"null",), (b'"abc"',), (b"12345678901234567890.12",), (None,)])
        rows = md_run(SlayerSQLClient(fake.datasource()), _MD_SQL).rows
        assert [r["doc"] for r in rows] == ['{"a":1}', "null", '"abc"', "12345678901234567890.12", None]
        assert all(isinstance(r["doc"], JsonText) for r in rows[:4])

    def test_json_list_elements_are_the_endpoints_text(self, md_server: fake.FakeServer, md_run: Runner) -> None:
        md_server.answers(_MD_SQL, columns=[("doc", _JSON_ARRAY_OID)], rows=[(b'{"{\\"b\\":2}",NULL,"null"}',)])
        (row,) = md_run(SlayerSQLClient(fake.datasource()), _MD_SQL).rows
        first, second, third = row["doc"]
        assert _is_json_text(first, '{"b":2}')
        assert second is None
        assert _is_json_text(third, "null")

    def test_the_fake_loads_json_with_psycopgs_default_loader(self, md_server: fake.FakeServer) -> None:
        connection = md_server.connect()
        assert connection.load(_JSON_OID, b'{"a":1}') == {"a": 1}
        assert connection.load(_JSON_OID, b"null") is None
