"""BigQuery JSON cells are the server's text in SLayer's fetches only (spec: results/value-encoding)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from slayer.core.format import JsonText
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import ExecutionResult, SlayerSQLClient

pytest.importorskip("sqlalchemy_bigquery")

from google.cloud.bigquery import SchemaField, _helpers, dbapi  # noqa: E402  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from google.cloud.bigquery.table import RowIterator  # noqa: E402  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from sqlalchemy_bigquery.base import BigQueryDialect  # noqa: E402  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

_SCHEMA = [
    SchemaField("o", "JSON"), SchemaField("jn", "JSON"), SchemaField("sn", "JSON"),
    SchemaField("l", "JSON", mode="REPEATED"), SchemaField("t", "STRING"),
    SchemaField("s", "RECORD", fields=[SchemaField("j", "JSON")]),
]
#: One REST result row: the server's JSON text per cell.
_ROW = {"f": [
    {"v": '{"a":1}'}, {"v": "null"}, {"v": None}, {"v": [{"v": '{"b":2}'}, {"v": "null"}]}, {"v": '{"a":1}'},
    {"v": {"f": [{"v": '{"a":1}'}]}},
]}
_FAILS = "SELECT fails"


class _FakeClient:
    """The ``google.cloud.bigquery.Client`` surface the DB-API cursor uses; rows go through the library's parser."""

    project = "p"

    def _ensure_bqstorage_client(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def close(self) -> None:
        return None

    def query_and_wait(self, sql: str, **_kwargs: Any) -> RowIterator:
        if sql == _FAILS:
            raise RuntimeError("the job failed")
        return _rows()


def _rows() -> RowIterator:
    return RowIterator(client=None, api_request=None, path=None, schema=_SCHEMA,
                       first_page_response={"rows": [_ROW], "totalRows": "1"}, total_rows=1)


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Iterator[SlayerSQLClient]:
    monkeypatch.setattr(BigQueryDialect, "create_connect_args", lambda _self, _url: ([], {}))
    monkeypatch.setattr(BigQueryDialect, "connect", lambda _self, *_a, **_k: dbapi.Connection(client=_FakeClient()))
    ds = DatasourceConfig(name="bq_json", type="bigquery", connection_string="bigquery://p/d")
    engine_factory.invalidate_engine(ds)
    slayer_client = SlayerSQLClient(ds)
    yield slayer_client
    slayer_client.close()
    engine_factory.invalidate_engine(ds)


def _sync(client: SlayerSQLClient, sql: str) -> ExecutionResult:
    return client.execute_sync(sql)


def _async(client: SlayerSQLClient, sql: str) -> ExecutionResult:
    return asyncio.run(client.execute(sql))


@pytest.fixture(params=[_sync, _async], ids=["sync", "async"])
def run(request: pytest.FixtureRequest) -> Callable[[SlayerSQLClient, str], ExecutionResult]:
    return request.param


def _assert_library_parses() -> None:
    assert _helpers.CELL_DATA_PARSER.json_to_py('{"a":1}', SchemaField("j", "JSON")) == {"a": 1}
    (row,) = list(_rows())
    assert row["o"] == {"a": 1}
    assert row["jn"] is None


def test_json_cells_are_the_servers_text(client: SlayerSQLClient, run: Callable[..., ExecutionResult]) -> None:
    (row,) = run(client, "SELECT 1").rows
    assert isinstance(row["o"], JsonText)
    assert row["o"] == '{"a":1}'
    assert isinstance(row["jn"], JsonText)
    assert row["jn"] == "null"
    assert row["sn"] is None
    assert row["l"] == ['{"b":2}', "null"]
    assert all(isinstance(e, JsonText) for e in row["l"])
    assert type(row["t"]) is str


def test_a_json_field_inside_a_struct_stays_decoded(
    client: SlayerSQLClient, run: Callable[..., ExecutionResult],
) -> None:
    (row,) = run(client, "SELECT 1").rows
    assert row["s"] == {"j": {"a": 1}}


def test_the_parser_the_wrapper_replaces_exists() -> None:
    assert isinstance(_helpers.CELL_DATA_PARSER, _helpers.CellDataParser)
    assert callable(_helpers.CellDataParser.json_to_py)


def test_outside_slayers_fetch_the_library_still_parses_json(
    client: SlayerSQLClient, run: Callable[..., ExecutionResult],
) -> None:
    run(client, "SELECT 1")
    _assert_library_parses()


def test_a_failed_fetch_leaves_the_library_parsing_json(
    client: SlayerSQLClient, run: Callable[..., ExecutionResult],
) -> None:
    with pytest.raises(Exception, match="the job failed"):
        run(client, _FAILS)
    _assert_library_parses()
