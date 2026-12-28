"""ClickHouse statements carry no correlated-subquery setting and read no server profile for it."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.policy import (
    ColumnFilterRuleset,
    JoinFilterRule,
    JoinFilterRuleset,
    SessionPolicy,
)
from slayer.engine.plan import plan_stages
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.sql.generator import generate_planned_stages
from slayer.storage.yaml_storage import YAMLStorage
from slayer.core.query import QueryMetric

from tests._ch_fake_http import FakeClickHouse, fake_ch_engine, route_engine
from tests._dev1840_fixtures import (
    bundle,
    dev1840_datasets,
    gen,
    q,
)

_SETTING = "allow_experimental_correlated_subqueries"

M = QueryMetric(metric="sum(orders.amount)", alias="m")
CM = QueryMetric(metric="sum(customers.spend)", alias="cm")

PUSHED = q(dimensions=["customers.tier"], metrics=[M, CM],
           filters=["orders.channel = 'app'"])

_ORDERS_RULE = JoinFilterRule(
    target_table="orders", join_path=("orders.customer_id = customers.id",),
)


async def _ch_engine(tmp_path, *, policy: SessionPolicy | None = None) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name="test", type="clickhouse"))
    for model in dev1840_datasets():
        await storage.save_dataset(model, _validate=False)
    return SlayerQueryEngine(storage=storage, policy=policy)


class ChServer:
    """A fake ClickHouse answering the profile probes; user statements are recorded, never sent."""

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

        async def fake_execute(self, sql, timeout_seconds=120):  # NOSONAR(S7503) — must stay async
            server.executed.append(sql)
            return ExecutionResult(rows=[])

        monkeypatch.setattr(SlayerSQLClient, "execute", fake_execute)
        yield server


async def _dry_sql(engine: SlayerQueryEngine, query) -> str:
    sql = (await engine.execute(query, dry_run=True)).sql
    assert sql is not None
    return sql


class TestOnlyEmittedStagesGate:
    async def test_pruned_spliced_semi_join_stage_neither_gates_nor_attaches(self, tmp_path, ch_server):
        """A spliced stage nothing reads is pruned: its semi-join must not refuse or add the setting."""
        fake = ch_server.start(version="25.4.1.1", readonly=1, correlated=False)
        engine = await _ch_engine(tmp_path)
        unused = PUSHED.model_copy(update={"name": "unused"})
        await engine.storage.save_dataset(
            SlayerDataset(name="qb", data_source="test", source_queries=[unused, q(dimensions=["orders.status"], metrics=[M])]),
            _validate=False,
        )
        sql = await _dry_sql(engine, q(population="qb", dimensions=["qb.status"]))
        assert "EXISTS" not in sql.upper()
        assert _SETTING not in sql
        assert fake.permission_checks() == 0


async def _always_present(**_kw) -> bool:  # NOSONAR(S7503) — must stay async
    return True


class TestPolicyNeedsNoProbe:
    @pytest.mark.parametrize(
        "ruleset",
        [
            JoinFilterRuleset(
                table="customers", column="organization_uuid", value="orgA",
                joins=(_ORDERS_RULE,),
            ),
            JoinFilterRuleset(
                table="customers", column="organization_uuid", value="orgA",
                whitelist=("orders",),
            ),
            ColumnFilterRuleset(column="organization_uuid", value="orgA"),
        ],
        ids=["join", "anchor_only", "column"],
    )
    async def test_policy_only_query_sends_nothing(self, tmp_path, ch_server, monkeypatch: pytest.MonkeyPatch, ruleset):
        fake = ch_server.start(version="25.4.1.1", readonly=1, correlated=False)
        engine = await _ch_engine(tmp_path, policy=SessionPolicy(ruleset=ruleset))
        monkeypatch.setattr(engine, "_column_present", _always_present)
        sql = await _dry_sql(engine, q(metrics=[M]))
        assert fake.requests == []
        assert _SETTING not in sql
        assert "EXISTS" not in sql.upper()


def _generated(query, *, dialect: str) -> str:
    b = bundle().model_copy(update={"dialect": dialect})
    return generate_planned_stages(plan_stages(queries=[query], bundle=b), bundle=b, dialect=dialect)


class TestGeneratorAttachesTheSetting:
    def test_inline_statement_carries_none(self):
        sql = _generated(q(dimensions=["customers.tier"], metrics=[CM]), dialect="clickhouse")
        assert _SETTING not in sql

class TestOtherDialects:
    async def test_non_clickhouse_emits_no_setting(self):
        sql = await gen(PUSHED, dialect="duckdb")
        assert _SETTING not in sql

    async def test_non_gated_dialect_runs_no_probe(self, monkeypatch: pytest.MonkeyPatch):
        async def boom(self):  # NOSONAR(S7503) — must stay async
            raise AssertionError("non-gated dialects need no server profile")

        monkeypatch.setattr(SlayerSQLClient, "server_profile", boom)
        await gen(PUSHED, dialect="duckdb")
