"""Shared fixtures for the absent-value warning (specs: queries/string-matching, models/sample-profiling).

orders (id, org, status, region, note, flag, amount, item_skus — DuckDB only):
   1  a  completed  EU  x     true   10  [JAF-001]
   2  a  completed  US  y     false  20  [JAF-001, JAF-002]
   3  b  refunded   EU  z     true   30  [JAF-002]
   4  b  cancelled  US  NULL  false  40  []

Stored samples: ``status`` complete (``completed, refunded, cancelled``), ``region`` incomplete (``EU``, count unknown),
``note`` none, ``flag`` complete (``True, False``), ``item_skus`` complete elements (``JAF-001, JAF-002``).
"""

from __future__ import annotations

import contextlib
import os
import tempfile
from collections.abc import AsyncGenerator
from typing import Any, Optional

import duckdb

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.engine import profiling
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import owned_query_engine

DS = "shop"
BACKENDS = ("sqlite", "duckdb")
KIND = "absent_value"
STATUSES = ["completed", "refunded", "cancelled"]
SKUS = ["JAF-001", "JAF-002"]
ROWS: list[tuple[Any, ...]] = [
    (1, "a", "completed", "EU", "x", True, 10.0, ["JAF-001"]),
    (2, "a", "completed", "US", "y", False, 20.0, ["JAF-001", "JAF-002"]),
    (3, "b", "refunded", "EU", "z", True, 30.0, ["JAF-002"]),
    (4, "b", "cancelled", "US", None, False, 40.0, []),
]


def seed(backend: str, path: str) -> None:
    """The ``orders`` table at ``path``; the list column only on DuckDB."""
    if backend == "duckdb":
        with contextlib.closing(duckdb.connect(path)) as con:
            con.execute("CREATE TABLE orders (id INTEGER, org VARCHAR, status VARCHAR, region VARCHAR, note VARCHAR, "
                        "flag BOOLEAN, amount DOUBLE, item_skus VARCHAR[])")
            con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?)", ROWS)
        return
    with transaction(path) as con:
        con.execute("CREATE TABLE orders (id INTEGER, org TEXT, status TEXT, region TEXT, note TEXT, flag BOOLEAN, "
                    "amount REAL)")
        con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", [r[:-1] for r in ROWS])


def sampled(name: str, values: Optional[list[str]], *, count: Optional[int], datatype: DataType = DataType.STRING,
            **extra: Any) -> DatasetField:
    shown = None if values is None else ", ".join(values)
    return DatasetField(name=name, datatype=datatype, sampled=shown, sampled_values=values, distinct_count=count,
                        **extra)


def orders_dataset(*, backend: str = "duckdb", samples: bool = True, extra: tuple[DatasetField, ...] = (),
                   **fields: Any) -> SlayerDataset:
    """``orders`` with the stored samples above; ``samples=False`` stores none."""
    cols = [
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="org", datatype=DataType.STRING),
        sampled("status", STATUSES if samples else None, count=3 if samples else None),
        sampled("region", ["EU"] if samples else None, count=None),
        DatasetField(name="note", datatype=DataType.STRING),
        sampled("flag", ["True", "False"] if samples else None, count=2 if samples else None,
                datatype=DataType.BOOLEAN),
        DatasetField(name="amount", datatype=DataType.FLOAT),
    ]
    if backend == "duckdb":
        cols.append(sampled("item_skus", SKUS if samples else None, count=2 if samples else None,
                            datatype=DataType.ARRAY, element_type=DataType.STRING))
    return SlayerDataset(name="orders", source="orders", data_source=DS, primary_key=["id"],
                         fields=[*cols, *extra], **fields)


def policy(org: str = "a") -> SessionPolicy:
    return SessionPolicy(ruleset=ColumnFilterRuleset(column="org", value=org))


def _db_path(root: str, backend: str) -> str:
    return os.path.join(root, "shop.duckdb" if backend == "duckdb" else "shop.db")


@contextlib.asynccontextmanager
async def shop_store(backend: str, *, datasets: Optional[list[SlayerDataset]] = None,
                     ) -> AsyncGenerator[tuple[StorageBackend, DatasourceConfig, str]]:
    """A seeded database and a YAML store holding ``datasets`` (default: the sampled ``orders``); yields
    ``(storage, datasource, root)``."""
    with tempfile.TemporaryDirectory() as root:
        db = _db_path(root, backend)
        seed(backend, db)
        storage = YAMLStorage(base_dir=os.path.join(root, "store"))
        ds = DatasourceConfig(name=DS, type=backend, database=db)
        await storage.save_datasource(ds)
        for dataset in datasets if datasets is not None else [orders_dataset(backend=backend)]:
            await storage.save_dataset(dataset, _validate=False)
        try:
            yield storage, ds, root
        finally:
            engine_factory.invalidate_engine(ds)


@contextlib.asynccontextmanager
async def shop_engine(backend: str, *, datasets: Optional[list[SlayerDataset]] = None,
                      **engine_kwargs: Any) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over :func:`shop_store`."""
    async with shop_store(backend, datasets=datasets) as (storage, ds, _):
        async with owned_query_engine(storage=storage, datasources=[ds], **engine_kwargs) as engine:
            yield engine


@contextlib.asynccontextmanager
async def holding_engine(holder: str, backend: str, *, datasets: Optional[list[SlayerDataset]] = None,
                         saved: tuple[SlayerDataset, ...] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine whose profiled samples it holds itself: under the tenant-``a`` policy, or over the store reopened
    read-only. ``saved`` datasets are saved through a writable engine first."""
    async with shop_store(backend, datasets=datasets) as (storage, _, root):
        if saved:
            async with owned_query_engine(storage=storage) as writer:
                for dataset in saved:
                    await writer.save_dataset(dataset)
        if holder == "policy":
            kwargs: dict[str, Any] = {"storage": storage, "policy": policy()}
        else:
            kwargs = {"storage": YAMLStorage(base_dir=os.path.join(root, "store"), read_only=True)}
        async with owned_query_engine(**kwargs) as engine:
            yield engine


async def profile(engine: SlayerQueryEngine, name: str = "orders") -> list[DatasetField]:
    """Profile every field of stored dataset ``name`` through ``engine``; its fields as profiled."""
    dataset = await engine.storage.get_dataset(name, data_source=DS)
    assert dataset is not None
    outcome = await profiling.ensure_samples_fresh(dataset=dataset, fields=list(dataset.fields), engine=engine,
                                                   storage=engine.storage)
    assert outcome.errors == []
    return outcome.fields


def field_of(fields: list[DatasetField], name: str) -> DatasetField:
    return next(f for f in fields if f.name == name)


def q(**body: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", "metrics": ["count(orders.*)"], **body})


def filtered(*filters: str, **body: Any) -> SlayerQuery:
    return q(filters=list(filters), **body)


def absent(resp: SlayerResponse) -> list[Any]:
    """The response's ``absent_value`` warnings."""
    return [w for w in resp.warnings if w.kind == KIND]


def only(resp: SlayerResponse) -> dict[str, Any]:
    """The one ``absent_value`` warning, dumped."""
    found = absent(resp)
    assert len(found) == 1, resp.warnings
    return found[0].model_dump()


def count(resp: SlayerResponse) -> int:
    assert len(resp.data) == 1, resp.data
    return int(next(iter(resp.data[0].values())))
