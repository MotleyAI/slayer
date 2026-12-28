"""ClickHouse runs a to-many restriction whatever its server profile reports (spec: sql/statement-assembly › ClickHouse
needs no server version, setting or privilege; database/client-contract › A ClickHouse server profile denying
correlated subqueries is ignored; queries/cross-model-aggregates › ClickHouse below 25.4 runs a semi-join pushdown, ›
ClickHouse readonly user with correlated subqueries off, › … already on, › Undeterminable correlated-subquery setting
does not matter)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig
from slayer.core.query import SlayerQuery
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects.base import ServerProfile
from slayer.storage.yaml_storage import YAMLStorage
from tests._ch_fake_http import CORRELATED_SETTING, FakeClickHouse, fake_ch_engine, route_engine
from tests._to_many_restrictions import SCENARIOS, outer_reads, suite_datasets

#: The servers a restriction ran on only with the gate's consent, by name.
SERVERS: dict[str, dict[str, Any]] = {
    "correlated-off": {"version": "25.8.3.1", "readonly": 0, "correlated": False},
    "unreadable-profile": {"fail_permission": True},
    "unreadable-setting": {"version": "25.8.3.1", "readonly": 1, "fail_correlated": True},
    "version-24.8": {"version": "24.8.1.1", "readonly": 0, "correlated": False},
    "readonly-correlated-off": {"version": "25.4.1.1", "readonly": 1, "correlated": False},
    "readonly-correlated-on": {"version": "25.8.3.1", "readonly": 1, "correlated": True},
}
MODES = ("dry_run", "explain", "execute")
QUERIES = ("dataset-filter", "null-extended")
#: The statement timeout reads the profile on EXPLAIN and execution; the fake ``execute`` skips that read.
UNREADABLE_PROFILE_EXPLAIN = pytest.param(
    "unreadable-profile", "explain",
    marks=pytest.mark.xfail(strict=True, reason="DEV-2836: an unreadable profile fails the statement-timeout read"),
    id="unreadable-profile-explain",
)
CASES = [
    *((server, mode) for server in sorted(SERVERS) for mode in MODES if server != "unreadable-profile"),
    ("unreadable-profile", "dry_run"), UNREADABLE_PROFILE_EXPLAIN,
]


class ChServer:
    """A fake ClickHouse answering the profile probes; executed statements are recorded, never sent."""

    def __init__(self, *, monkeypatch: pytest.MonkeyPatch, stack: contextlib.ExitStack) -> None:
        self._monkeypatch = monkeypatch
        self._stack = stack
        self.executed: list[str] = []

    def start(self, **kw: Any) -> FakeClickHouse:
        fake = FakeClickHouse(**kw)
        route_engine(self._monkeypatch, self._stack.enter_context(fake_ch_engine(fake)))
        return fake


@pytest.fixture
def ch_server(monkeypatch: pytest.MonkeyPatch) -> Iterator[ChServer]:
    with contextlib.ExitStack() as stack:
        server = ChServer(monkeypatch=monkeypatch, stack=stack)

        async def fake_execute(_self: SlayerSQLClient, sql: str, timeout_seconds: int = 120) -> ExecutionResult:  # NOSONAR(S7503) — must stay async
            server.executed.append(sql)
            return ExecutionResult(rows=[])

        monkeypatch.setattr(SlayerSQLClient, "execute", fake_execute)
        yield server


async def _engine(tmp_path: Path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name="test", type="clickhouse"))
    for dataset in suite_datasets(data_source="test"):
        await storage.save_dataset(dataset, _validate=False)
    return SlayerQueryEngine(storage=storage)


def _assert_uncorrelated(sql: str) -> None:
    assert not outer_reads(sql, read="clickhouse"), sql
    assert CORRELATED_SETTING not in sql


@pytest.mark.parametrize("query", QUERIES)
@pytest.mark.parametrize(("server", "mode"), CASES)
async def test_a_to_many_restriction_runs_whatever_the_profile_reports(
    server: str, mode: str, query: str, tmp_path: Path, ch_server: ChServer,
) -> None:
    fake = ch_server.start(**SERVERS[server])
    engine = await _engine(tmp_path)
    resp = await engine.execute(SlayerQuery.model_validate(SCENARIOS[query].query),
                                dry_run=mode == "dry_run", explain=mode == "explain")
    assert resp.sql is not None
    _assert_uncorrelated(resp.sql)
    assert fake.correlated_checks() == 0
    if mode == "dry_run":
        assert fake.permission_checks() == 0
    if mode == "execute":
        (sql,) = ch_server.executed
        _assert_uncorrelated(sql)


@pytest.mark.parametrize("query", QUERIES)
async def test_a_readonly_user_gets_one_statement_whatever_the_setting(
    query: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql: dict[str, str | None] = {}
    for server in ("readonly-correlated-off", "readonly-correlated-on"):
        with contextlib.ExitStack() as stack:
            ChServer(monkeypatch=monkeypatch, stack=stack).start(**SERVERS[server])
            engine = await _engine(tmp_path / server)
            sql[server] = (await engine.execute(SlayerQuery.model_validate(SCENARIOS[query].query), dry_run=True)).sql
    assert sql["readonly-correlated-off"] is not None
    assert sql["readonly-correlated-off"] == sql["readonly-correlated-on"]
    _assert_uncorrelated(sql["readonly-correlated-off"])


def test_a_server_profile_still_accepts_the_correlated_subqueries_field() -> None:
    assert ServerProfile.model_validate({"version": [25, 4], "correlated_subqueries": False}).version == (25, 4, 0)
