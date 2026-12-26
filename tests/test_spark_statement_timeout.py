"""Spark's statement timeout is a Thrift-server session setting sent once per connection, on mocked engines; Databricks
sends what it sent before (spec: database/execution › Spark enforces the statement timeout)."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable
from unittest.mock import MagicMock

import pytest
import sqlglot

from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient, get_result_column_types_sync, render_type_probe
from slayer.sql.dialects import dialect_for_ds_type
from tests.test_statement_timeout_per_connection import Link, Recorder

SQL = "SELECT 1 AS x"
_URLS = {"spark": "impala://u@db.invalid:10000/default", "databricks": "databricks://token:t@db.invalid?http_path=/sql/1"}
_SETTING = re.compile(r"SET spark\.sql\.thriftServer\.queryTimeout\s*=\s*(\d+)")

Calls = list[tuple[str, int]]
Runner = Callable[[SlayerSQLClient, Calls], None]


def _client(ds_type: str) -> SlayerSQLClient:
    return SlayerSQLClient(datasource=DatasourceConfig(name="ds", type=ds_type, connection_string=_URLS[ds_type]))


def _probe(ds_type: str) -> str:
    return render_type_probe(sqlglot.parse_one(SQL), dialect=dialect_for_ds_type(ds_type))


def _run_sync(client: SlayerSQLClient, calls: Calls) -> None:
    for sql, timeout in calls:
        client.execute_sync(sql, timeout_seconds=timeout)


def _run_async(client: SlayerSQLClient, calls: Calls) -> None:
    async def _go() -> None:
        for sql, timeout in calls:
            await client.execute(sql, timeout_seconds=timeout)

    asyncio.run(_go())


@pytest.fixture(params=["sync", "async"])
def run(request: pytest.FixtureRequest) -> Runner:
    return _run_sync if request.param == "sync" else _run_async


class _DescribingRecorder(Recorder):
    """Answers ``DESCRIBE`` as the Thrift server does: a ``col_name`` / ``data_type`` row per column."""

    def _run(self, sql: str, link: Link) -> MagicMock:
        result = super()._run(sql, link)
        if sql.lstrip().upper().startswith("DESCRIBE"):
            result.keys.return_value = ["col_name", "data_type", "comment"]
            result.fetchall.return_value = [("x", "int", None)]
        return result


@pytest.fixture
def rec(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    recorder = _DescribingRecorder()
    recorder.install(monkeypatch)
    return recorder


def _sent(rec: Recorder) -> list[str | int]:
    """The statements sent, each timeout setting as its seconds."""
    return [int(m[1]) if (m := _SETTING.fullmatch(s)) else s for s in rec.statements()]


def test_a_warm_connection_sets_the_timeout_once(rec: Recorder, run: Runner) -> None:
    """Spec: database/execution › A warm connection sets the timeout once."""
    run(_client("spark"), [(SQL, 120)] * 3)
    assert _sent(rec) == [120, SQL, SQL, SQL]


def test_a_changed_timeout_is_re_set(rec: Recorder, run: Runner) -> None:
    """Spec: database/execution › A changed timeout is re-set."""
    run(_client("spark"), [(SQL, 60), (SQL, 5), (SQL, 5)])
    assert _sent(rec) == [60, SQL, 5, SQL, SQL]


def test_a_replaced_connection_gets_the_timeout(rec: Recorder, run: Runner) -> None:
    """Spec: database/execution › A replaced connection gets the timeout."""
    client = _client("spark")
    run(client, [(SQL, 120)])
    rec.replace(Link())
    run(client, [(SQL, 120)])
    assert _sent(rec) == [120, SQL, 120, SQL]


def test_the_async_type_probe_is_timed(rec: Recorder) -> None:
    """Spec: database/execution › The type probe is timed."""
    asyncio.run(_client("spark").get_result_column_types(_probe("spark")))
    assert _sent(rec)[0] == 60


def test_the_sync_type_probe_is_timed(rec: Recorder) -> None:
    """Spec: database/execution › The type probe is timed."""
    get_result_column_types_sync(_probe("spark"), engine=rec.sync_engine(), db_type="spark", datasource_name="ds")  # pyright: ignore[reportArgumentType]
    assert _sent(rec)[0] == 60


def test_databricks_sends_only_the_statement(rec: Recorder, run: Runner) -> None:
    """Spec: database/execution › Databricks is unchanged."""
    run(_client("databricks"), [(SQL, 120)] * 2)
    assert rec.statements() == [SQL, SQL]


def test_databricks_sends_only_the_type_probe(rec: Recorder) -> None:
    """Spec: database/execution › Databricks is unchanged."""
    probe = _probe("databricks")
    asyncio.run(_client("databricks").get_result_column_types(probe))
    assert rec.statements() == [str(probe)]
