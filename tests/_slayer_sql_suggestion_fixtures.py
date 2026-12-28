"""The scott model plus a small shop (``orders``, ``customers``, ``hr``) for the "did you mean" tests, on SQLite or
DuckDB; each variant changes one thing the guesses depend on."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator, Generator
from pathlib import Path
from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._ossie_gate_fixtures import QUERY_DS, Placement, Table
from tests._slayer_sql_fixtures import Backend, scott_engine
from tests._slayer_sql_surfaces import open_store

OTHER_DS = "other"
#: More datasets than an unknown bare relation lists.
MANY = 21


def _at(day: int) -> datetime.datetime:
    return datetime.datetime(2024, 1, day, 9, 30)


ORDERS = Table(schema_name="scott", name="orders", columns=(
    ("id", "INT"), ("customer_id", "INT"), ("order_total", "DOUBLE"), ("price", "DOUBLE"), ("cost", "DOUBLE"),
    ("ordered_at", "TIMESTAMP")), rows=(
    (1, 1, 40.0, 20.0, 10.0, _at(3)), (2, 1, 75.5, 25.0, 30.0, _at(20)), (3, 2, 12.0, 12.0, 2.0, _at(22))))
CUSTOMERS = Table(schema_name="scott", name="customers", columns=(("id", "INT"), ("region", "TEXT")),
                  rows=((1, "EU"), (2, "US")))
HR = Table(schema_name="scott", name="hr", columns=(("id", "INT"), ("salary", "DOUBLE")), rows=((1, 100.0),))
TABLES = (ORDERS, CUSTOMERS, HR)


class Shop(BaseModel):
    """One variant of the shop."""

    #: ``orders`` is hidden, with the hidden field ``cost`` and the hidden metric ``internal_margin``.
    hidden: bool = False
    #: A dataset named ``order`` beside ``orders``.
    order_dataset: bool = False
    #: A dataset named ``order lines``, not a regular identifier.
    spaced: bool = False
    #: ``orders`` has a field named ``limit``, a keyword.
    keyword_field: bool = False
    #: Further datasets ``filler_00`` …, so the bare names in scope exceed ``MANY - 1``.
    fillers: int = 0
    #: The datasource holding ``orders`` and ``customers`` (another one is created for it).
    data_source: str = QUERY_DS
    #: ``hr``, tagged ``{hr}``.
    hr: bool = True


def _orders(backend: Backend, shop: Shop, *, name: str = "orders") -> SlayerDataset:
    source = Placement(engine=backend).source("scott", "orders")
    return SlayerDataset(
        name=name, data_source=shop.data_source, source=source, primary_key=["id"], hidden=shop.hidden,
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="order_total", datatype=DataType.FLOAT),
                DatasetField(name="price", datatype=DataType.FLOAT),
                DatasetField(name="cost", datatype=DataType.FLOAT, hidden=shop.hidden),
                DatasetField(name="ordered_at", datatype=DataType.DATETIME),
                *([DatasetField(name="limit", datatype=DataType.INTEGER)] if shop.keyword_field else [])],
        metrics=[DatasetMetric(name="revenue", expression="SUM(order_total)"),
                 DatasetMetric(name="internal_margin", expression="SUM(order_total - cost)", hidden=shop.hidden)],
        aggregations=[Aggregation(name="my_agg", expression="SUM({value})")],
    )


def shop_datasets(backend: Backend, shop: Shop) -> list[SlayerDataset]:
    """The variant's datasets beyond scott's."""
    placement = Placement(engine=backend)
    out = [
        _orders(backend, shop),
        SlayerDataset(name="customers", data_source=shop.data_source, source=placement.source("scott", "customers"),
                      primary_key=["id"], fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                                  DatasetField(name="region", datatype=DataType.STRING)]),
    ]
    if shop.order_dataset:
        out.append(_orders(backend, shop, name="order"))
    if shop.spaced:
        out.append(_orders(backend, shop, name="order lines"))
    if shop.hr:
        out.append(SlayerDataset(name="hr", data_source=QUERY_DS, source=placement.source("scott", "hr"),
                                 primary_key=["id"], access_tags=["hr"],
                                 fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                         DatasetField(name="salary", datatype=DataType.FLOAT)]))
    out += [SlayerDataset(name=f"filler_{i:02d}", data_source=QUERY_DS, source=placement.source("scott", "customers"),
                          primary_key=["id"], fields=[DatasetField(name="id", datatype=DataType.INTEGER)])
            for i in range(shop.fillers)]
    return out


@contextlib.asynccontextmanager
async def shop_engine(backend: Backend, base: Path, shop: Shop | None = None) -> AsyncGenerator[SlayerQueryEngine]:
    """The scott engine on ``backend`` under ``base`` with ``shop``'s datasets, read unfiltered."""
    shop = shop or Shop()
    async with scott_engine(backend, base, tables=TABLES) as engine:
        if shop.data_source != QUERY_DS:
            here = await engine.storage.get_datasource(QUERY_DS)
            assert here is not None
            await engine.storage.save_datasource(
                DatasourceConfig.model_validate({**here.model_dump(), "name": shop.data_source}))
        for dataset in shop_datasets(backend, shop):
            await engine.storage.save_dataset(dataset, _validate=False)
        yield engine


def stored(base: Path) -> YAMLStorage:
    """The YAML store ``shop_engine(…, base)`` wrote (the doors' ``open_store``)."""
    return open_store(base)


@contextlib.contextmanager
def caller(base: Path, *, tags: set[str]) -> Generator[SlayerQueryEngine]:
    """An engine over the store under ``base`` as a caller with ``tags``."""
    engine = SlayerQueryEngine(storage=AccessFilteredStorage(stored(base), tags=tags, bypass=False))
    try:
        yield engine
    finally:
        engine.close()
