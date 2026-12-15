"""Under read-only storage a lazily profiled sample is held for the process, never saved; a stored one is served."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from mcp.client import Client
from mcp.types import TextContent

from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine import profiling
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from tests._read_only_storage_fixtures import (
    CUSTOMER_NAMES,
    DS,
    KINDS,
    changed,
    read_only,
    seed_store,
    snapshot,
    store_root,
    unsampled_customers,
    writable,
)


@pytest.fixture
def profiled(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every categorical profile run, as ``<dataset>.<field>``."""
    calls: list[str] = []
    real = profiling._profile_categorical

    async def counting(*, dataset: SlayerDataset, field: DatasetField, engine: SlayerQueryEngine) -> object:
        calls.append(f"{dataset.name}.{field.name}")
        return await real(dataset=dataset, field=field, engine=engine)

    monkeypatch.setattr(profiling, "_profile_categorical", counting)
    return calls


@pytest.fixture(params=KINDS)
def kind(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def seeded(tmp_path: Path, kind: str) -> Path:
    return await seed_store(kind, tmp_path)


@pytest.fixture
async def engine(kind: str, seeded: Path) -> AsyncGenerator[SlayerQueryEngine, None]:
    eng = SlayerQueryEngine(storage=read_only(kind, seeded))
    try:
        yield eng
    finally:
        await eng.aclose()
        eng.close()


async def _name_sample(engine: SlayerQueryEngine) -> list[str] | None:
    dataset = await engine.storage.get_dataset("customers", DS)
    assert dataset is not None
    fields = [f for f in dataset.fields if f.name == "name"]
    outcome = await profiling.ensure_samples_fresh(dataset=dataset, fields=fields, engine=engine,
                                                   storage=engine.storage)
    assert outcome.errors == []
    return outcome.fields[0].sampled_values


async def _stored_name_sample(kind: str, path: Path) -> list[str] | None:
    dataset = await read_only(kind, path).get_dataset("customers", DS)
    assert dataset is not None
    return next(f for f in dataset.fields if f.name == "name").sampled_values


class TestHeldSamples:
    async def test_profiled_once_and_never_saved(self, tmp_path: Path, kind: str, seeded: Path,
                                                 engine: SlayerQueryEngine, profiled: list[str]) -> None:
        before = snapshot(store_root(kind, tmp_path))
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        assert profiled == ["customers.name"]
        assert await _stored_name_sample(kind, seeded) is None
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    async def test_a_stored_sample_is_served_as_stored(self, kind: str, seeded: Path, profiled: list[str]) -> None:
        await writable(kind, seeded).update_field_sampled(
            data_source=DS, dataset_name="customers", field_name="name", sampled="Zed", sampled_values=["Zed"],
            distinct_count=1)
        eng = SlayerQueryEngine(storage=read_only(kind, seeded))
        try:
            assert await _name_sample(eng) == ["Zed"]
        finally:
            await eng.aclose()
            eng.close()
        assert profiled == []

    async def test_a_sample_stored_later_wins(self, kind: str, seeded: Path, engine: SlayerQueryEngine,
                                              profiled: list[str]) -> None:
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        await writable(kind, seeded).update_field_sampled(
            data_source=DS, dataset_name="customers", field_name="name", sampled="Zed", sampled_values=["Zed"],
            distinct_count=1)
        assert await _name_sample(engine) == ["Zed"]
        assert profiled == ["customers.name"]

    async def test_a_changed_definition_profiles_again(self, kind: str, seeded: Path, engine: SlayerQueryEngine,
                                                       profiled: list[str]) -> None:
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        redefined = unsampled_customers()
        redefined.fields[1] = redefined.fields[1].model_copy(update={"description": "The customer's name."})
        await writable(kind, seeded).save_dataset(redefined)
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        assert profiled == ["customers.name", "customers.name"]

    async def test_a_held_sample_does_not_expire(self, engine: SlayerQueryEngine, profiled: list[str],
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
        now = [1000.0]
        monkeypatch.setattr(profiling, "_clock", lambda: now[0])
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        now[0] += 10 * profiling._TTL_SECONDS
        assert await _name_sample(engine) == list(CUSTOMER_NAMES)
        assert profiled == ["customers.name"]


async def test_inspect_twice_on_a_read_only_server(tmp_path: Path, profiled: list[str]) -> None:
    path = await seed_store("yaml", tmp_path)
    before = snapshot(store_root("yaml", tmp_path))
    server = create_mcp_server(storage=read_only("yaml", path), read_only_storage=True)
    texts: list[str] = []
    try:
        async with Client(server, mode="legacy") as client:
            for _ in range(2):
                result = await client.call_tool("inspect", {"reference": f"{DS}.customers.name",
                                                            "entity_type": "field", "compact": False})
                (block,) = result.content
                assert isinstance(block, TextContent)
                texts.append(block.text)
    finally:
        await getattr(server, "_slayer_engine").aclose()
    for text in texts:
        assert all(name in text for name in CUSTOMER_NAMES), text
    assert profiled == ["customers.name"]
    assert await _stored_name_sample("yaml", path) is None
    assert changed(before, snapshot(store_root("yaml", tmp_path))) == []
