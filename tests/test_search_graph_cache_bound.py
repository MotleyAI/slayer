"""The search graph cache keeps a bounded number of stores' graphs: each open graph reserves 8 TiB of address space."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from slayer.core.models import DatasourceConfig
from slayer.search import graph
from slayer.search.graph import clear_cache, get_filtered_ids, is_available
from slayer.storage.yaml_storage import YAMLStorage

pytestmark = pytest.mark.skipif(not is_available(), reason="ladybug not installed")

DATASOURCES = "MATCH (d:Datasource) RETURN d.id AS id"
#: More stores than one process can hold open graphs for.
_STORES = 20


@pytest.fixture(autouse=True)
def _fresh_graph_cache() -> Iterator[None]:
    clear_cache()
    yield
    clear_cache()


async def _stores(base: Path, count: int) -> list[YAMLStorage]:
    stores = []
    for i in range(count):
        storage = YAMLStorage(base_dir=str(base / f"s{i}"))
        await storage.save_datasource(DatasourceConfig(name=f"ds{i}", type="sqlite", database=":memory:"))
        stores.append(storage)
    return stores


async def test_every_store_is_searched(tmp_path: Path) -> None:
    stores = await _stores(tmp_path, _STORES)
    found = [await get_filtered_ids(DATASOURCES, storage) for storage in stores]
    assert found == [frozenset({f"ds{i}"}) for i in range(_STORES)]


async def test_the_cache_holds_at_most_its_bound(tmp_path: Path) -> None:
    for storage in await _stores(tmp_path, _STORES):
        await get_filtered_ids(DATASOURCES, storage)
    assert len(graph._cache) == graph.MAX_CACHED_GRAPHS


async def test_an_evicted_stores_graph_is_rebuilt(tmp_path: Path) -> None:
    stores = await _stores(tmp_path, graph.MAX_CACHED_GRAPHS + 1)
    for storage in stores:
        await get_filtered_ids(DATASOURCES, storage)
    assert await get_filtered_ids(DATASOURCES, stores[0]) == frozenset({"ds0"})


async def test_the_least_recently_searched_store_is_evicted(tmp_path: Path) -> None:
    stores = await _stores(tmp_path, graph.MAX_CACHED_GRAPHS + 1)
    for storage in stores[:-1]:
        await get_filtered_ids(DATASOURCES, storage)
    await get_filtered_ids(DATASOURCES, stores[0])
    await get_filtered_ids(DATASOURCES, stores[-1])
    assert (await stores[0].cache_identity() in graph._cache, await stores[1].cache_identity() in graph._cache) == \
        (True, False)
