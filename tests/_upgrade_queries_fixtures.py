"""Stores for ``upgrade_queries``: a 1.x-shaped ``shop`` store written verbatim, and a snapshot of its loaded objects.

Physical tables (SQLite)::

    orders    (id, customer_id, seller_id, status, tier, amount, created_at)
    customers (id, region)
"""

from __future__ import annotations

import copy
import os
from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, NoReturn

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.embeddings.models import Embedding
from slayer.memories.models import Memory
from slayer.storage.base import StorageBackend, without_none
from slayer.storage.document_loading import Loaded
from slayer.storage.read_only import ReadOnlyBackend
from slayer.storage.sqlite_conn import transaction
from tests import _granularity_rename_fixtures as gran
from tests._integrator_1x import quiet

DS = "shop"
DS2 = "shop2"
#: The granularities the ``shop`` datasource defines: ``left`` is now a reserved library name.
GRANULARITIES = ("left", "mid_month")

# (id, customer_id, seller_id, status, tier, amount, created_at)
ORDER_ROWS = [
    (1, 1, 2, "paid", "gold", 10.0, "2024-12-31 10:00:00"),
    (2, 2, 1, "open", "basic", 20.0, "2025-01-20 00:00:00"),
    (3, 1, 1, "paid", "gold", 30.0, "2025-02-20 00:00:00"),
]
CUSTOMER_ROWS = [(1, "North"), (2, "South")]


def seed(db_path: str) -> None:
    with transaction(db_path) as cur:
        cur.execute("CREATE TABLE orders (id INTEGER, customer_id INTEGER, seller_id INTEGER, status TEXT, tier TEXT, "
                    "amount DOUBLE, created_at TIMESTAMP)")
        cur.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?)", ORDER_ROWS)
        cur.execute("CREATE TABLE customers (id INTEGER, region TEXT)")
        cur.executemany("INSERT INTO customers VALUES (?,?)", CUSTOMER_ROWS)


def _join(column: str) -> dict[str, Any]:
    return {"target_model": "customers", "join_pairs": [[column, "id"]], "cardinality": "many_to_one"}


def orders_doc(*, parallel: bool = False, joined: bool = True, data_source: str = DS) -> dict[str, Any]:
    """``orders`` as 1.x stored it; ``parallel`` adds a second unnamed join to ``customers``."""
    columns = [{"name": "id", "type": "INT", "primary_key": True}, {"name": "customer_id", "type": "INT"},
               {"name": "seller_id", "type": "INT"}, {"name": "status", "type": "TEXT"},
               {"name": "tier", "type": "TEXT"}, {"name": "amount", "type": "DOUBLE"},
               {"name": "created_at", "type": "TIMESTAMP"}]
    joins = [_join("customer_id"), *([_join("seller_id")] if parallel else [])] if joined else []
    return {"version": gran.STORED_VERSIONS["SlayerModel"], "name": "orders", "sql_table": "orders",
            "data_source": data_source, "columns": columns, "joins": joins}


def customers_doc(*, name: str = "customers", data_source: str = DS,
                  access_tags: Sequence[str] = ()) -> dict[str, Any]:
    return {"version": gran.STORED_VERSIONS["SlayerModel"], "name": name, "sql_table": "customers",
            "data_source": data_source, "access_tags": list(access_tags),
            "columns": [{"name": "id", "type": "INT", "primary_key": True}, {"name": "region", "type": "TEXT"}]}


def query_backed_doc(*, name: str, stages: list[dict[str, Any]]) -> dict[str, Any]:
    return {"version": gran.STORED_VERSIONS["SlayerModel"], "name": name, "data_source": DS, "source_queries": stages}


def datasource_doc(*, db_path: str, name: str = DS, granularities: Sequence[str] = GRANULARITIES) -> dict[str, Any]:
    """A datasource config as 1.x stored it; each granularity is months starting on the 15th."""
    doc: dict[str, Any] = {"version": gran.STORED_VERSIONS["DatasourceConfig"], "name": name, "type": "sqlite",
                           "database": db_path}
    if granularities:
        doc["granularities"] = [gran.granularity_definition(g) for g in granularities]
    return doc


def memory_doc(*, memory_id: str, query: dict[str, Any], version: int = 4) -> dict[str, Any]:
    return {"version": version, "id": memory_id, "learning": f"learning {memory_id}", "entities": [], "query": query}


async def shop_store(
    base: str, *, backend: str = "yaml", datasets: Sequence[dict[str, Any]] | None = None,
    datasources: Sequence[dict[str, Any]] | None = None, memories: Sequence[dict[str, Any]] = (),
) -> StorageBackend:
    """A store written verbatim over a seeded database: ``orders`` and ``customers`` in ``shop`` by default."""
    os.makedirs(base, exist_ok=True)
    db_path = os.path.join(base, "live.db")
    if not os.path.exists(db_path):
        seed(db_path)
    return await gran.write_raw_store(
        backend=backend, base=os.path.join(base, "store"),
        datasources=[datasource_doc(db_path=db_path)] if datasources is None else datasources,
        datasets=[orders_doc(), customers_doc()] if datasets is None else datasets, memories=memories)


def stored_documents(*, backend: str, base: str) -> dict[str, str]:
    """Every document of ``shop_store(base, backend=...)`` exactly as stored."""
    return gran.raw_documents(backend=backend, base=os.path.join(base, "store"))


def current(query: dict[str, Any]) -> dict[str, Any]:
    """A client query in the form the upgrade returns."""
    return without_none(SlayerQuery.model_validate(query).model_dump(mode="json"))


class SnapshotStorage(ReadOnlyBackend):
    """Loaded datasets, datasource configs and stored memory dicts only: no raw documents, no priority; every write
    refused and recorded in ``writes``."""

    reader: ClassVar[str] = "the snapshot"

    def __init__(self, *, datasets: Sequence[SlayerDataset], datasources: Sequence[DatasourceConfig],
                 memories: Mapping[str, dict[str, Any]] | None = None) -> None:
        self._datasets = {(d.data_source, d.name): d for d in datasets}
        self._datasources = {d.name: d for d in datasources}
        self._memories = dict(memories or {})
        self.writes: list[str] = []

    def _refuse(self, what: str) -> NoReturn:
        self.writes.append(what)
        super()._refuse(what)

    async def get_dataset(self, name: str, data_source: str | None = None) -> SlayerDataset | None:
        target = await self._resolve_target_or_none(name, data_source=data_source)
        found = self._datasets.get(target) if target is not None else None
        return found.model_copy(deep=True) if found is not None else None

    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        return sorted(self._datasets)

    async def get_datasource(self, name: str) -> DatasourceConfig | None:
        return self._datasources.get(name)

    async def list_datasources(self) -> list[str]:
        return sorted(self._datasources)

    async def get_datasource_priority(self) -> list[str]:
        return []

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        raw = self._memories.get(memory_id)
        if raw is None:
            return None
        return await self._memory_from_stored(memory_id=memory_id, decode=lambda: copy.deepcopy(raw))

    async def _list_memories_rows(self, *, entities: list[str] | None) -> Loaded[Memory]:
        rows = [await self._get_memory_row(m) for m in self._memories] if entities is None else []
        return [r for r in rows if r is not None], []

    async def get_embedding(self, *, canonical_id: str, embedding_model_name: str) -> Embedding | None:
        return None

    async def list_embeddings(self, *, embedding_model_name: str) -> list[Embedding]:
        return []


async def snapshot_of(storage: StorageBackend, *,
                      memories: Mapping[str, dict[str, Any]] | None = None) -> SnapshotStorage:
    """``storage``'s datasets and datasource configs as loaded, in a store holding only those objects."""
    with quiet():
        datasets, failed = await storage.load_datasets()
        assert not failed, failed
        datasources = [d for n in await storage.list_datasources() if (d := await storage.get_datasource(n))]
    return SnapshotStorage(datasets=datasets, datasources=datasources, memories=memories)
