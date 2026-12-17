"""Writes the fuller-payload compatibility corpus: ``fuller/yaml/`` and ``fuller/store.db`` hold version-4 ``SLAYER``
payloads with default values and entries that only repeat core, fingerprinted with fingerprint version 1.

Written once by this repository at commit ``dcc0cce08``, before payloads were written minimally, from the repository root:
``poetry run python tests/fixtures/format_freeze/build_fuller.py``. A later writer writes minimal payloads, so never
regenerate it; every later version must load it as its minimal form and re-save it unchanged.
"""

from __future__ import annotations

import asyncio
import shutil
import sys
from pathlib import Path

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

HERE = Path(__file__).parent / "fuller"
DS = "shop"


def datasets() -> list[SlayerDataset]:
    """A filtered dataset with a time-zoned field and a plain metric, and an unnamed default one-to-many relationship."""
    orders = SlayerDataset(name="orders", data_source=DS, source="orders", filters=["status <> 'test'"], fields=[
        DatasetField(name="order_id"), DatasetField(name="customer_id"), DatasetField(name="status"),
        DatasetField(name="amount", datatype=DataType.INTEGER),
        DatasetField(name="created_at", datatype=DataType.DATETIME, time_zone="Europe/Berlin")], primary_key=['order_id'],
        metrics=[DatasetMetric(name="total", expression="SUM(amount)")])
    customers = SlayerDataset(name="customers", data_source=DS, source="customers", fields=[
        DatasetField(name="customer_id"), DatasetField(name="region")], primary_key=['customer_id'],
        relationships=[DatasetRelationship(to="orders", from_columns=["customer_id"], to_columns=["customer_id"],
                                           cardinality=RelationshipCardinality.ONE_TO_MANY)])
    return [orders, customers]


async def build(storage: StorageBackend) -> None:
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database="corpus.duckdb"))
    for dataset in datasets():
        await storage.save_dataset(dataset, _validate=False)


def main() -> None:
    target, database = HERE / "yaml", HERE / "store.db"
    shutil.rmtree(target, ignore_errors=True)
    database.unlink(missing_ok=True)
    HERE.mkdir(exist_ok=True)
    asyncio.run(build(YAMLStorage(base_dir=str(target))))
    asyncio.run(build(SQLiteStorage(db_path=str(database))))
    for transient in (".locks", ".staging", "embeddings.db", "models", "memories"):
        path = target / transient
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink(missing_ok=True)
    for lock in target.rglob("*.lock"):
        lock.unlink()
    print(f"wrote {target} and {database}", file=sys.stderr)


if __name__ == "__main__":
    main()
