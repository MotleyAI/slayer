"""The GraphQL spec scenario data: datasource ``shop`` with ``orders`` -> ``customers`` and a saved ``revenue``."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any, TypeVar

import duckdb
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from slayer.api import server
from slayer.core.enums import DataType
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.graphql.schema import LiveSchema
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage

T = TypeVar("T")

ORDERS_ROWS = [
    (1, "10.50", "paid", "2025-01-01 03:30:00", 1),
    (2, "20.00", "paid", "2025-01-15 06:00:00", 2),
    (3, "30.25", "open", "2025-02-01 23:30:00", 1),
    (4, "40.00", "paid", "2025-03-09 06:30:00", 3),
    (5, "12345678901234567.89", "refund", "2025-03-10 08:00:00", 2),
]
CUSTOMERS_ROWS = [(1, "EU", "2024-12-31"), (2, "US", "2024-02-29"), (3, "APAC", "2024-06-01")]


def _seed(db: Path, *, orders: list[tuple]) -> None:
    with transaction(str(db)) as con:
        con.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount DECIMAL(30,2), status TEXT, "
                    "ordered_at TEXT, customer_id INTEGER)")
        con.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT, signed_up TEXT)")
        con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", orders)
        con.executemany("INSERT INTO customers VALUES (?, ?, ?)", CUSTOMERS_ROWS)


def orders_dataset(*, data_source: str = "shop") -> SlayerDataset:
    return SlayerDataset(
        name="orders", sql_table="orders", data_source=data_source,
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="amount", datatype=DataType.DECIMAL),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="ordered_at", datatype=DataType.DATETIME),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)")],
    )


def customers_dataset(*, data_source: str = "shop") -> SlayerDataset:
    return SlayerDataset(
        name="customers", sql_table="customers", data_source=data_source,
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="signed_up", datatype=DataType.DATE),
        ],
    )


def build_shop(base: Path, *, extra_datasource: str | None = None) -> YAMLStorage:
    """YAML storage under ``base/store`` with ``shop``; ``extra_datasource`` adds a second one with its own orders."""
    storage = YAMLStorage(base_dir=str(base / "store"))
    sources = [("shop", ORDERS_ROWS)]
    if extra_datasource is not None:
        sources.append((extra_datasource, ORDERS_ROWS[:2]))

    async def save() -> None:
        for name, rows in sources:
            db = base / f"{name}.db"
            _seed(db, orders=rows)
            await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=str(db)))
            await storage.save_dataset(customers_dataset(data_source=name))
            await storage.save_dataset(orders_dataset(data_source=name))

    asyncio.run(save())
    return storage


def build_shop_duckdb(base: Path) -> YAMLStorage:
    """``build_shop`` on DuckDB, a database with native lists."""
    storage = YAMLStorage(base_dir=str(base / "store"))
    db = base / "shop.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount DECIMAL(30,2), status TEXT, "
                "ordered_at TIMESTAMP, customer_id INTEGER)")
    con.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT, signed_up DATE)")
    con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", ORDERS_ROWS)
    con.executemany("INSERT INTO customers VALUES (?, ?, ?)", CUSTOMERS_ROWS)
    con.close()

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="shop", type="duckdb", database=str(db)))
        await storage.save_dataset(customers_dataset())
        await storage.save_dataset(orders_dataset())

    asyncio.run(save())
    return storage


def build_chain(base: Path, *, length: int) -> YAMLStorage:
    """Datasource ``chain``: datasets ``c0`` .. ``c<length-1>``, each with a to-one relationship to the next."""
    storage = YAMLStorage(base_dir=str(base / "chain"))
    db = base / "chain.db"
    with transaction(str(db)) as con:
        for i in range(length):
            con.execute(f"CREATE TABLE c{i} (id INTEGER PRIMARY KEY, next_id INTEGER)")
            con.execute(f"INSERT INTO c{i} VALUES (1, 1)")

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="chain", type="sqlite", database=str(db)))
        for i in range(length):
            relationships = ([DatasetRelationship(to=f"c{i + 1}", from_columns=["next_id"], to_columns=["id"])]
                             if i + 1 < length else [])
            await storage.save_dataset(SlayerDataset(
                name=f"c{i}", sql_table=f"c{i}", data_source="chain",
                fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                        DatasetField(name="next_id", datatype=DataType.INTEGER)],
                relationships=relationships,
            ))

    asyncio.run(save())
    return storage


def chain_selection(hops: int) -> str:
    """A selection below ``c0`` that follows ``hops`` relationship fields down the chain and reads ``id``."""
    return "".join(f"c{i} {{ " for i in range(1, hops + 1)) + "id" + " }" * hops


def build_unreachable(base: Path) -> YAMLStorage:
    """A storage whose only datasource, ``down``, points at a closed Postgres port."""
    storage = YAMLStorage(base_dir=str(base / "down"))

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(
            name="down", type="postgres", host="127.0.0.1", port=1, database="nope", username="u", password="secret-pw",
        ))
        await storage.save_dataset(customers_dataset(data_source="down"))
        await storage.save_dataset(orders_dataset(data_source="down"))

    asyncio.run(save())
    return storage


PARAMETER_ORDERS_ROWS = [
    (1, "paid", 10, 1, 1), (2, "paid", 20, 3, 1), (3, "open", 30, 2, 2),
    (4, "paid", 40, 1, 2), (5, "open", 150, 5, 3), (6, "paid", 200, 2, 3),
]
PARAMETER_CUSTOMERS_ROWS = [(1, "EU"), (2, "US"), (3, "EU")]
PARAMETER_AGGREGATIONS = [
    Aggregation(name="trimmed_mean", expression="avg(CASE WHEN {value} BETWEEN {low} AND {high} THEN {value} END)",
                params=[AggregationParam(name="low", sql="0"), AggregationParam(name="high", sql="1000")]),
    Aggregation(name="share_above", expression="avg(CASE WHEN {value} >= {threshold} THEN 1.0 ELSE 0.0 END)"),
    Aggregation(name="capped_sum", expression="sum(LEAST({value}, {cap})) * {factor}",
                params=[AggregationParam(name="factor", sql="1")]),
    Aggregation(name="per_unit", expression="sum({value}) / sum({by})",
                params=[AggregationParam(name="by", sql="quantity")]),
    Aggregation(name="percentile", params=[AggregationParam(name="p", sql="0.9")]),
]
VARIABLE_METRICS = [
    DatasetMetric(name="big_orders", expression="count(*) FILTER (WHERE amount >= {floor})"),
    DatasetMetric(name="band_orders", expression="count(*) FILTER (WHERE amount BETWEEN {min_amount} AND {max_amount})"),
    DatasetMetric(name="status_revenue", expression="sum(amount) FILTER (WHERE status = '{wanted}')"),
]
VARIABLE_DEFAULTS = {"floor": 25, "min_amount": 0}


def parameter_orders(**update: Any) -> SlayerDataset:
    """``orders`` of the parameter scenarios: a ``quantity`` and the scenario aggregations; ``update`` replaces
    attributes."""
    base = SlayerDataset(
        name="orders", sql_table="orders", data_source="shop",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.DECIMAL),
            DatasetField(name="quantity", datatype=DataType.INTEGER),
            DatasetField(name="ordered_at", datatype=DataType.TIMESTAMP),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)")],
        aggregations=PARAMETER_AGGREGATIONS,
    )
    return base.model_copy(update=update)


def variable_orders(**update: Any) -> SlayerDataset:
    """``orders`` of the variable scenarios: the three saved metrics that read a query variable, with the defaults
    ``floor`` and ``min_amount``."""
    given = {"metrics": [DatasetMetric(name="revenue", expression="sum(amount)"), *VARIABLE_METRICS],
             "query_variables": dict(VARIABLE_DEFAULTS), **update}
    return parameter_orders(**given)


def region_customers(**update: Any) -> SlayerDataset:
    """``customers`` with the filter ``region = '{region}'``."""
    return parameter_customers(**{"filters": ["region = '{region}'"], **update})


def parameter_customers(**update: Any) -> SlayerDataset:
    base = SlayerDataset(
        name="customers", sql_table="customers", data_source="shop",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="region", datatype=DataType.STRING)],
    )
    return base.model_copy(update=update)


def build_parameter_shop(
    base: Path, *, database: str = "duckdb", orders: SlayerDataset | None = None,
    customers: SlayerDataset | None = None,
) -> YAMLStorage:
    """The parameter and variable scenario data on DuckDB or SQLite; ``orders`` and ``customers`` replace the
    datasets."""
    storage = YAMLStorage(base_dir=str(base / "store"))
    db = base / f"shop.{database}"
    ddl = ("CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, amount DECIMAL(18,2), quantity INTEGER, "
           "customer_id INTEGER, ordered_at TIMESTAMP)", "CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT)")
    if database == "duckdb":
        con = duckdb.connect(str(db))
        for statement in ddl:
            con.execute(statement)
        con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, NULL)", PARAMETER_ORDERS_ROWS)
        con.executemany("INSERT INTO customers VALUES (?, ?)", PARAMETER_CUSTOMERS_ROWS)
        con.close()
    else:
        with transaction(str(db)) as lite:
            for statement in ddl:
                lite.execute(statement)
            lite.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, NULL)", PARAMETER_ORDERS_ROWS)
            lite.executemany("INSERT INTO customers VALUES (?, ?)", PARAMETER_CUSTOMERS_ROWS)

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="shop", type=database, database=str(db)))
        await storage.save_dataset(customers or parameter_customers())
        await storage.save_dataset(orders or parameter_orders())

    asyncio.run(save())
    return storage


GRAPHQL_RESPONSE = "application/graphql-response+json"
_SERVING: list[TestClient] = []


def serving(app: FastAPI) -> TestClient:
    """A client of ``app`` with its lifespan started; ``close_served_clients`` ends it after the test."""
    client = TestClient(app)
    client.__enter__()
    _SERVING.append(client)
    return client


@pytest.fixture(autouse=True)
def close_served_clients() -> Iterator[None]:
    """End the lifespan of every client ``serving`` started during the test."""
    yield
    while _SERVING:
        _SERVING.pop().__exit__(None, None, None)


@pytest.fixture
def runs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The arguments of every ``run_query`` call a GraphQL root field makes in apps created after this fixture."""
    found: list[dict[str, Any]] = []
    real = server.run_query

    async def spy(**kwargs: Any) -> Any:
        if "cap" in kwargs:  # only a root field passes ``cap``; POST /query does not
            found.append(kwargs)
        return await real(**kwargs)

    monkeypatch.setattr(server, "run_query", spy)
    return found


def gql(
    client: TestClient, query: str, variables: dict[str, Any] | None = None, *, accept: str = GRAPHQL_RESPONSE,
    **extra: Any,
) -> Any:
    """POST one GraphQL request as current clients send it; the raw response."""
    return client.post("/graphql", json={"query": query, **({"variables": variables} if variables else {}), **extra},
                       headers={"Accept": accept})


def live_schema(client: TestClient) -> LiveSchema:
    """The live GraphQL schema of ``client``'s app."""
    app = client.app
    assert isinstance(app, FastAPI)
    return app.state.graphql_schema


def on_loop(client: TestClient, fn: Callable[[], Awaitable[T]]) -> T:
    """``fn`` run on the event loop of ``client``, which must be in its ``with`` block."""
    assert client.portal is not None, "the client runs no event loop outside its with block"
    return client.portal.call(fn)


def rebuilt(client: TestClient) -> None:
    """Let ``client``'s app see the stored models as they are now: start the build a changed model needs and wait
    for it, as a request followed by the end of that build does."""
    live = live_schema(client)

    async def settle() -> None:
        await live.get()
        await live.wait_built()

    if client.portal is not None:
        on_loop(client, settle)
    else:
        asyncio.run(settle())
