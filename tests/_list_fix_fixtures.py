"""DuckDB datasets for the list and dotted-name fixes: ``products.ratings`` (numbers), ``customers.tags`` (text: ``[a, b]``,
``[b]``, ``[c, c]``, ``[]`` and NULL), ``orders`` with a timestamp, a date and a field ``c`` named like the alias of ``customers``."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any, Optional

import pytest
import pytest_asyncio

from slayer.core import errors
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import run, seal_database

LIST_DS = "lists"
#: SQL names SLayer mints for its own stages and raw-row relations.
MINTED = ("sql_stage_", "_rows", "stage._")

PRODUCTS = Table(name="products", columns=(("id", "INT"), ("category", "TEXT")),
                 rows=((1, "a"), (2, "a"), (3, "b")))
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("tier", "TEXT")),
                  rows=((1, "Ann", "gold"), (2, "Bob", "silver"), (3, "Cy", "gold")))
ORDERS = Table(name="orders", columns=(
    ("id", "INT"), ("customer_id", "INT"), ("amount", "DOUBLE"), ("order_date", "TIMESTAMP"), ("shipped_on", "DATE"),
    ("c", "INT")), rows=(
    (1, 1, 10.0, datetime.datetime(2024, 1, 3, 9), datetime.date(2024, 1, 4), 7),
    (2, 2, 20.0, datetime.datetime(2024, 2, 5, 10), datetime.date(2024, 2, 6), 8)))
#: Lists added after seeding: the gate tables hold scalars only.
LISTS = ("ALTER TABLE products ADD COLUMN ratings DOUBLE[]",
         "UPDATE products SET ratings = [4.0, 5.0] WHERE id = 1",
         "UPDATE products SET ratings = [3.0] WHERE id = 2",
         "ALTER TABLE customers ADD COLUMN tags VARCHAR[]",
         "UPDATE customers SET tags = ['a', 'b'] WHERE id = 1",
         "UPDATE customers SET tags = ['b'] WHERE id = 2")
#: The plain list engine's other tags: a repeated element (Cy), an empty list (Dee) and none (Eve).
MORE_TAGS = ("UPDATE customers SET tags = ['c', 'c'] WHERE id = 3",
             "INSERT INTO customers VALUES (4, 'Dee', 'silver', []::VARCHAR[]), (5, 'Eve', 'gold', NULL)")
#: The list model's third order: its customer has no tags.
THIRD_ORDER = "INSERT INTO orders VALUES (3, 3, 5.0, TIMESTAMP '2024-03-07 11:00:00', DATE '2024-03-08', 9)"
#: The either-end model's third order: customer 1 holds two.
SECOND_ORDER_OF_ANN = "INSERT INTO orders VALUES (3, 1, 5.0, TIMESTAMP '2024-03-07 11:00:00', DATE '2024-03-08', 9)"
#: Customer 3 tagged ``[b, b]``, and an order naming no customer.
REPEATED_AND_NULL = ("UPDATE customers SET tags = ['b', 'b'] WHERE id = 3",
                     "INSERT INTO orders VALUES (4, NULL, 7.0, TIMESTAMP '2024-04-09 12:00:00', DATE '2024-04-10', 9)")
#: The dataset declaring the one relationship between ``customers`` and ``orders``.
DECLARED_ON = ("orders", "customers")


def _f(name: str, datatype: DataType, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def list_datasets() -> list[SlayerDataset]:
    products = SlayerDataset(
        name="products", source="products", data_source=LIST_DS, primary_key=["id"],
        fields=[_f("id", DataType.INTEGER), _f("category", DataType.STRING),
                _f("ratings", DataType.ARRAY, element_type=DataType.FLOAT)])
    customers = SlayerDataset(
        name="customers", source="customers", data_source=LIST_DS, primary_key=["id"],
        fields=[_f("id", DataType.INTEGER), _f("name", DataType.STRING), _f("tier", DataType.STRING),
                _f("tags", DataType.ARRAY, element_type=DataType.STRING)])
    orders = SlayerDataset(
        name="orders", source="orders", data_source=LIST_DS, primary_key=["id"],
        fields=[_f("id", DataType.INTEGER), _f("customer_id", DataType.INTEGER), _f("amount", DataType.FLOAT),
                _f("order_date", DataType.DATETIME), _f("shipped_on", DataType.DATE), _f("c", DataType.INTEGER)],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)])
    return [products, customers, orders]


def named_edge_datasets(*names: str) -> list[SlayerDataset]:
    """The list datasets, ``orders`` declaring one relationship to ``customers`` per name."""
    edges = [DatasetRelationship(name=name, to="customers", from_columns=["customer_id"], to_columns=["id"],
                                 cardinality=RelationshipCardinality.MANY_TO_ONE) for name in names]
    return [d.model_copy(update={"relationships": edges}) if d.name == "orders" else d for d in list_datasets()]


def either_end_datasets(declared_on: str, *, edge: Optional[str] = None, keyed: bool = True,
                        **relationship: Any) -> list[SlayerDataset]:
    """The list datasets, their one relationship declared on ``orders`` (many-to-one) or on ``customers``
    (one-to-many) and named ``edge``; ``keyed=False`` drops ``customers``' primary key."""
    if declared_on == "orders":
        declared = DatasetRelationship(name=edge, to="customers", from_columns=["customer_id"], to_columns=["id"],
                                       cardinality=RelationshipCardinality.MANY_TO_ONE, **relationship)
    else:
        declared = DatasetRelationship(name=edge, to="orders", from_columns=["id"], to_columns=["customer_id"],
                                       cardinality=RelationshipCardinality.ONE_TO_MANY, **relationship)
    out = []
    for dataset in list_datasets():
        update: dict[str, Any] = {"relationships": [declared] if dataset.name == declared_on else []}
        if dataset.name == "customers" and not keyed:
            update["primary_key"] = []
        out.append(dataset.model_copy(update=update))
    return out


@contextlib.asynccontextmanager
async def either_end_engine(base: Path, declared_on: str, *, datasets: Optional[list[SlayerDataset]] = None,
                            statements: Sequence[str] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    """The three-order either-end model; ``datasets`` replaces ``either_end_datasets(declared_on)``."""
    async with list_engine(base, datasets=datasets if datasets is not None else either_end_datasets(declared_on),
                           statements=(SECOND_ORDER_OF_ANN, *statements)) as engine:
        yield engine


def either_end_fixture(name: str = "shop", *, sides: Sequence[str] = DECLARED_ON, statements: Sequence[str] = (),
                       **variant: Any) -> Any:
    """Module fixture ``name``: the either-end model under each declaration of ``sides``; ``variant`` goes to
    ``either_end_datasets``."""

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name=name, params=sides)
    async def model(request: pytest.FixtureRequest,
                    tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        datasets = either_end_datasets(request.param, **variant)
        async with either_end_engine(tmp_path_factory.mktemp(f"{name}_{request.param}"), request.param,
                                     datasets=datasets, statements=statements) as engine:
            yield engine

    return model


def inbound_edge_datasets(*names: str, forward: Sequence[str] = ()) -> list[SlayerDataset]:
    """The list datasets, ``customers`` declaring one relationship to ``orders`` per name and ``orders`` one to
    ``customers`` per ``forward`` name."""
    edges = [DatasetRelationship(name=name, to="orders", from_columns=["id"], to_columns=["customer_id"],
                                 cardinality=RelationshipCardinality.ONE_TO_MANY) for name in names]
    return [d.model_copy(update={"relationships": edges}) if d.name == "customers" else d
            for d in named_edge_datasets(*forward)]


@contextlib.asynccontextmanager
async def list_engine(base: Path, *, datasets: Optional[list[SlayerDataset]] = None,
                      statements: Sequence[str] = MORE_TAGS) -> AsyncGenerator[SlayerQueryEngine]:
    """The list engine on DuckDB; ``statements`` run after seeding."""
    provider = file_provider("duckdb", base / "db", [PRODUCTS, CUSTOMERS, ORDERS])
    provider.run((*LISTS, *statements))
    async with gate_engine(provider, base / "engine", data_source=LIST_DS,
                           datasets=datasets if datasets is not None else list_datasets()) as engine:
        yield engine


def list_fixture() -> Any:
    """Module fixture ``lists``: the list engine on DuckDB."""

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name="lists")
    async def lists(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with list_engine(tmp_path_factory.mktemp("list_fixes")) as engine:
            yield engine

    return lists


def list_model_fixture(name: str, *edges: str, inbound: Sequence[str] = ()) -> Any:
    """Module fixture ``name``: the three-order list model, ``orders``' relationships to ``customers`` named ``edges``
    and ``customers``' to ``orders`` named ``inbound``."""

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name=name)
    async def model(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        datasets = inbound_edge_datasets(*inbound, forward=edges) if inbound else None
        datasets = datasets or (named_edge_datasets(*edges) if edges else None)
        async with list_engine(tmp_path_factory.mktemp(name), datasets=datasets,
                               statements=(THIRD_ORDER,)) as engine:
            yield engine

    return model


async def refusal(engine: SlayerQueryEngine, text: str, kind: type[Exception]) -> Any:
    """``text`` fails with ``kind`` before any database is read; returns the error."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(kind) as raised:
            await run(engine, text)
    return raised.value


def list_refusal(engine: SlayerQueryEngine, text: str) -> Any:
    return refusal(engine, text, errors.ListTypeError)


def fix_text(error: Any) -> str:
    """The error's fix as the caller reads it."""
    return str(getattr(error, "suggestion", None) or "")


def assert_no_minted_name(text: str) -> None:
    assert not any(m in text for m in MINTED), text
