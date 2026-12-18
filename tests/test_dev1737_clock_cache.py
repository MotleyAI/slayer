"""Queries that read the clock (now() / current_date()) bypass the result cache; other date queries still cache."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.cache import CacheConfig, QueryCache
from slayer.database.client import SlayerSQLClient
from tests._dev1737_fixtures import exec_engine, scenario_datasets, scenario_tables
from slayer.engine.query_engine import SlayerQueryEngine

CLOCK_FILTER = "orders.created_at >= date_add(current_date(), -30, 'day')"


class _Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
async def engine():
    tables = scenario_tables(today=datetime.now(timezone.utc).date())
    async with exec_engine("sqlite", tables=tables, datasets=scenario_datasets()) as eng:
        yield eng


@pytest.fixture
def data_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []
    orig = SlayerSQLClient.execute

    async def spy(self, sql, timeout_seconds=120):
        calls.append(sql)
        return await orig(self, sql=sql, timeout_seconds=timeout_seconds)

    monkeypatch.setattr(SlayerSQLClient, "execute", spy)
    return calls


def _q(filters: list[str], **kw) -> SlayerQuery:
    return SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}], "filters": filters, **kw,
    })


def _data(calls: list[str]) -> list[str]:
    return [s for s in calls if "slayer_rk_" not in s]


class TestClockBypass:
    @pytest.mark.parametrize("query", [
        _q([CLOCK_FILTER]),
        _q(["orders.created_at <= now()"]),
        _q([], dimensions=[{"field": "date_diff('day', orders.created_at, now())", "alias": "age"}]),
        SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "max(date_diff('day', orders.created_at, current_date()))", "alias": "m"}],
        }),
    ])
    async def test_root_clock_query_never_cached(self, engine, data_calls, query) -> None:
        await engine.execute(query, cache=True)
        await engine.execute(query, cache=True)
        assert len(_data(data_calls)) == 2
        assert engine.cache_size == 0

    async def test_clock_inside_a_stage_never_cached(self, engine, data_calls) -> None:
        inner = SlayerQuery.model_validate({
            "name": "recent_orders", "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}], "filters": ["orders.created_at <= now()"],
        })
        outer = SlayerQuery.model_validate({"population": "recent_orders", "metrics": ["sum(recent_orders.n)"]})
        await engine.execute([inner, outer], cache=True)
        await engine.execute([inner, outer], cache=True)
        assert len(_data(data_calls)) == 2
        assert engine.cache_size == 0

    async def test_plain_date_query_still_cached(self, engine, data_calls) -> None:
        query = _q(["date_diff('day', orders.created_at, orders.shipped_at) > 3"])
        first = await engine.execute(query, cache=True)
        second = await engine.execute(query, cache=True)
        assert len(_data(data_calls)) == 1
        assert engine.cache_size == 1
        assert first.data == second.data

    async def test_refresh_does_not_repopulate_a_clock_query(self, engine: SlayerQueryEngine) -> None:
        clock = _Clock()
        engine._cache = QueryCache(config=CacheConfig(ttl_seconds=100), clock=clock)
        plain = {"population": "orders", "dimensions": ["orders.status"], "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}
        await engine.create_dataset_from_query(query=plain, name="obs")
        await engine.execute("obs", cache=True)
        assert engine.cache_size == 1

        await engine.save_dataset(SlayerDataset(name="obs", source_queries=[SlayerQuery.model_validate({
            **plain, "filters": ["orders.created_at <= now()"],
        })]))
        clock.t += 200
        await engine.refresh()
        assert engine.cache_size == 0
        await engine.execute("obs", cache=True)
        assert engine.cache_size == 0
