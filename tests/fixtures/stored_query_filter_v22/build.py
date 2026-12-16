"""Writes the ``SlayerQuery`` v22 stores (row filters spelled ``filter``): ``yaml/`` and ``store.db``.

Run once by the release that stored ``SlayerQuery`` at version 22; never rebuild, the committed files are the oracle.
"""

from __future__ import annotations

import asyncio
import shutil
import sys
from pathlib import Path

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

HERE = Path(__file__).parent
DS = "shop"


def _datasets() -> list[SlayerDataset]:
    orders = SlayerDataset(name="orders", data_source=DS, sql_table="orders", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="status", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.INTEGER)])
    paid = SlayerDataset(name="paid_by_status", data_source=DS, source_queries=[SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}], "filter": ["orders.status = 'paid'"]})])
    positive = SlayerDataset(name="positive", data_source=DS, source_queries=[SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        "filter": "orders.amount > 0"})])
    return [orders, paid, positive]


async def build(storage: StorageBackend) -> None:
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database="shop.sqlite"))
    for dataset in _datasets():
        await storage.save_dataset(dataset, _validate=False)
    await storage.save_memory(id="paid", learning="Paid orders by status.", entities=["orders"],
                              query=SlayerQuery.model_validate({
                                  "population": "orders", "dimensions": ["orders.status"],
                                  "metrics": ["sum(orders.amount)"], "filter": ["orders.status = 'paid'"]}))


def main() -> None:
    target = HERE / "yaml"
    database = HERE / "store.db"
    shutil.rmtree(target, ignore_errors=True)
    database.unlink(missing_ok=True)
    asyncio.run(build(YAMLStorage(base_dir=str(target))))
    asyncio.run(build(SQLiteStorage(db_path=str(database))))
    for transient in (".locks", ".staging", "embeddings.db"):
        path = target / transient
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink(missing_ok=True)
    print(f"wrote {target} and {database}", file=sys.stderr)


if __name__ == "__main__":
    main()
