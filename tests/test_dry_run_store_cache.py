"""``_engine_generate`` builds one dry-run store per content key and runs every call on a fresh engine."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import CaseCollisionError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import _engine_generate, dry_run_store_builds

QUERY = SlayerQuery.model_validate(
    {"population": "orders", "dimensions": ["orders.status"], "metrics": [{"metric": "sum(orders.amount)"}]},
)


def _uniq() -> str:
    return f"dry_{uuid.uuid4().hex[:10]}"


def _orders(ds: str, *, extra: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name="orders", sql_table="orders", data_source=ds, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="amount", datatype=DataType.FLOAT),
        DatasetField(name="status", datatype=DataType.STRING),
        *(extra or []),
    ])


def _customers(ds: str) -> SlayerDataset:
    return SlayerDataset(name="customers", sql_table="customers", data_source=ds, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)])


async def test_same_key_builds_one_store() -> None:
    ds = _uniq()
    before = dry_run_store_builds()
    first = await _engine_generate(query=QUERY, dataset=_orders(ds), dialect="duckdb")
    second = await _engine_generate(query=QUERY, dataset=_orders(ds), dialect="duckdb")
    assert first == second
    assert dry_run_store_builds() - before == 1


async def test_each_key_part_builds_its_own_store() -> None:
    ds = _uniq()
    base: dict[str, Any] = {"query": QUERY, "dataset": _orders(ds), "dialect": "duckdb"}
    variants = [
        base,
        {**base, "dialect": "postgres"},
        {**base, "dataset": _orders(ds, extra=[DatasetField(name="region", datatype=DataType.STRING)])},
        {**base, "extra_datasets": [_customers(ds)]},
        {**base, "validate": False},
        {**base, "datasource_fields": {"description": "another"}},
    ]
    before = dry_run_store_builds()
    for kwargs in [*variants, *variants]:
        await _engine_generate(**kwargs)
    assert dry_run_store_builds() - before == len(variants)


async def test_an_uncached_call_builds_every_time() -> None:
    ds = _uniq()
    before = dry_run_store_builds()
    for _ in range(2):
        await _engine_generate(query=QUERY, dataset=_orders(ds), dialect="duckdb", cache=False)
    assert dry_run_store_builds() - before == 2


async def test_a_failing_save_raises_on_every_call() -> None:
    ds = _uniq()
    clashing = _orders(ds, extra=[DatasetField(name="Amount", datatype=DataType.FLOAT)])
    for _ in range(2):
        with pytest.raises(CaseCollisionError):
            await _engine_generate(query=QUERY, dataset=clashing, dialect="duckdb")
    assert await _engine_generate(query=QUERY, dataset=_orders(ds), dialect="duckdb")


async def test_every_call_gets_a_fresh_engine_with_its_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[tuple[SlayerQueryEngine, Any]] = []
    original = SlayerQueryEngine.__init__

    def recording_init(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> None:
        created.append((self, kwargs.get("clock")))
        original(self, *args, **kwargs)

    monkeypatch.setattr(SlayerQueryEngine, "__init__", recording_init)
    ds = _uniq()
    per_call: list[list[SlayerQueryEngine]] = []
    for year in (2020, 2031):
        def clock(year: int = year) -> datetime:
            return datetime(year, 1, 2, tzinfo=timezone.utc)
        start = len(created)
        await _engine_generate(query=QUERY, dataset=_orders(ds), dialect="duckdb", clock=clock)
        assert [c for _, c in created[start:] if c is not None] == [clock]
        per_call.append([engine for engine, _ in created[start:]])
    first, second = per_call
    assert first
    assert second
    assert not any(a is b for a in first for b in second)
