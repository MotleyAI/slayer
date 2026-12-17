"""Hand-built datasets on a seeded DuckDB file behind the in-process wire servers, and statement runners."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Generator, Iterator, Sequence
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests._wire_fixtures import flight_rows, flight_run, pg_error, pg_run

JAFFLE = "jaffle"


def _seed(storage: YAMLStorage, base: Path, *, statements: Sequence[str], datasets: Sequence[SlayerDataset],
          data_source: str) -> DatasourceConfig:
    path = str(base / f"{data_source}.duckdb")
    with contextlib.closing(duckdb.connect(path)) as connection:
        for statement in statements:
            connection.execute(statement)
    datasource = DatasourceConfig(name=data_source, type="duckdb", database=path)

    async def save() -> None:
        await storage.save_datasource(datasource)
        for dataset in datasets:
            await storage.save_dataset(dataset)

    asyncio.run(save())
    return datasource


def build_store(base: Path, *, statements: Sequence[str], datasets: Sequence[SlayerDataset],
                data_source: str = JAFFLE) -> FacadeStore:
    """``statements`` run on a fresh DuckDB file; ``datasets`` saved over it in datasource ``data_source``."""
    base.mkdir(parents=True, exist_ok=True)
    storage = YAMLStorage(base_dir=str(base / "store"))
    datasource = _seed(storage, base, statements=statements, datasets=datasets, data_source=data_source)
    return FacadeStore(storage=storage, datasource=datasource)


def add_datasource(store: FacadeStore, base: Path, *, statements: Sequence[str], datasets: Sequence[SlayerDataset],
                   data_source: str) -> None:
    """A second seeded DuckDB datasource in ``store``."""
    _seed(store.storage, base, statements=statements, datasets=datasets, data_source=data_source)


@contextlib.contextmanager
def served(base: Path, *, statements: Sequence[str], datasets: Sequence[SlayerDataset],
           data_source: str = JAFFLE) -> Generator[Servers]:
    with serve(build_store(base, statements=statements, datasets=datasets, data_source=data_source)) as running:
        yield running


def pg_rows(servers: Servers, sql: str, *, data_source: str = JAFFLE) -> list[tuple[Any, ...]]:
    return pg_run(servers.pg_port, sql, dbname=data_source).rows


def pg_columns(servers: Servers, sql: str, *, data_source: str = JAFFLE) -> list[str]:
    return pg_run(servers.pg_port, sql, dbname=data_source).columns


def pg_sqlstate(servers: Servers, sql: str) -> str | None:
    """The SQLSTATE ``sql`` is refused with."""
    return failure(servers, sql).sqlstate


def failure(servers: Servers, sql: str) -> psycopg.Error:
    return pg_error(servers.pg_port, sql)


def flight(servers: Servers, sql: str) -> list[tuple[Any, ...]]:
    return flight_rows(flight_run(servers.flight_port, sql))


# --------------------------------------------------------------------------- #
# The jaffle shop: orders → customers, orders → stores
# --------------------------------------------------------------------------- #
#: id, customer_id, store_id, revenue, status, ordered_at, delivered_at, is_paid
ORDERS = (
    (1, 1, 1, 10.0, "paid", "2024-01-05 10:00:00", "2024-01-07", True),
    (2, 1, 1, 20.0, "paid", "2024-01-20 09:00:00", "2024-01-22", True),
    (3, 2, 2, 30.0, "open", "2024-02-03 08:00:00", None, False),
    (4, 2, None, 40.0, "void", "2024-02-11 12:00:00", "2024-02-12", False),
    (5, 3, 2, 50.0, "paid", "2024-03-10 00:00:00", "2024-03-11", True),
)
CUSTOMERS = ((1, "north", "Ann", "ann@x.io"), (2, "south", "Bob", "bob@x.io"), (3, "north", "Cy", "cy@x.io"))
STORES = ((1, "Acme", 0.1, "2020-01-01 00:00:00"), (2, "Bolt", 0.2, "2021-06-01 00:00:00"))


def _values(rows: Sequence[Sequence[Any]]) -> str:
    def literal(value: Any) -> str:
        if value is None:
            return "NULL"
        return f"'{value}'" if isinstance(value, str) else str(value)

    return ", ".join("(" + ", ".join(literal(v) for v in row) + ")" for row in rows)


def jaffle_statements() -> list[str]:
    return [
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, region VARCHAR, name VARCHAR, email VARCHAR)",
        f"INSERT INTO customers VALUES {_values(CUSTOMERS)}",
        "CREATE TABLE stores (id INTEGER PRIMARY KEY, name VARCHAR, tax_rate DOUBLE, opened_at TIMESTAMP)",
        f"INSERT INTO stores VALUES {_values(STORES)}",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, store_id INTEGER, revenue DOUBLE, "
        "status VARCHAR, ordered_at TIMESTAMP, delivered_at DATE, is_paid BOOLEAN)",
        f"INSERT INTO orders VALUES {_values(ORDERS)}",
    ]


def _fields(*pairs: tuple[str, DataType]) -> list[DatasetField]:
    return [DatasetField(name=name, datatype=datatype) for name, datatype in pairs]


def jaffle_datasets(*, data_source: str = JAFFLE) -> list[SlayerDataset]:
    """``orders`` (saved metric ``aov``) reaching ``customers`` and ``stores`` to-one."""
    orders = SlayerDataset(
        name="orders", data_source=data_source, source="orders",
        fields=_fields(("id", DataType.INTEGER), ("customer_id", DataType.INTEGER), ("store_id", DataType.INTEGER),
                       ("revenue", DataType.FLOAT), ("status", DataType.STRING), ("ordered_at", DataType.DATETIME),
                       ("delivered_at", DataType.DATE), ("is_paid", DataType.BOOLEAN)),
        primary_key=["id"],
        metrics=[DatasetMetric(name="aov", expression="sum(revenue) / count(*)", datatype=DataType.FLOAT)],
        relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
            DatasetRelationship(to="stores", from_columns=["store_id"], to_columns=["id"]),
        ],
    )
    customers = SlayerDataset(
        name="customers", data_source=data_source, source="customers",
        fields=_fields(("id", DataType.INTEGER), ("region", DataType.STRING), ("name", DataType.STRING),
                       ("email", DataType.STRING)),
        primary_key=["id"])
    stores = SlayerDataset(
        name="stores", data_source=data_source, source="stores",
        fields=_fields(("id", DataType.INTEGER), ("name", DataType.STRING), ("tax_rate", DataType.FLOAT),
                       ("opened_at", DataType.DATETIME)),
        primary_key=["id"])
    return [orders, customers, stores]


def jaffle_fixture() -> Any:
    """Module fixture ``servers``: both wire servers over the jaffle shop."""

    @pytest.fixture(scope="module", name="servers")
    def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
        with served(tmp_path_factory.mktemp("jaffle_wire"), statements=jaffle_statements(),
                    datasets=jaffle_datasets()) as running:
            yield running

    return servers
