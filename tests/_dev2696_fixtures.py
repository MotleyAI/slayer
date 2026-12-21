"""Seed, document and engines for the any-Ossie-name tests.

Table ``my_orders`` holds one column per name class; datasets ``My Orders``, ``orders``, ``o``, ``mart`` and ``items``
read it, ``customers`` reads ``customers_t``. Every column of ``my_orders`` has a field of the same name on
``My Orders`` that reads it quoted.
"""

from __future__ import annotations

import contextlib
import os
import tempfile
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2243_fixtures import DS, dataset, document_text, field, make_storage, metric, relationship, store_document
from tests._engine_helpers import owned_query_engine

BACKENDS = ("duckdb", "sqlite")


def quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


#: Name class → (field name on ``My Orders``, its value per order O1..O4).
CLASSES: dict[str, tuple[str, list[Any]]] = {
    "space": ("Order Total", [100.0, 200.0, 50.0, 300.0]),
    "dot": ("x.y", [0.5, 1.5, -1.0, 2.0]),
    "colon": ("a:b", ["p", "q", "r", "s"]),
    "double-quote": ('say "hi"', ["h1", None, "h3", "h4"]),
    "non-ascii": ("Größe", [1.5, 2.5, 3.5, 4.5]),
    "keyword": ("select", ["k1", "k2", "k3", "k4"]),
    "leading-digit": ("1st", [1, 2, 0, 3]),
}
_KIND = {"space": "DOUBLE", "dot": "DOUBLE", "colon": "TEXT", "double-quote": "TEXT", "non-ascii": "DOUBLE",
         "keyword": "TEXT", "leading-digit": "INT"}
_DATATYPE = {"DOUBLE": "Float", "TEXT": "String", "INT": "Integer"}

ORDER_IDS = ["O1", "O2", "O3", "O4"]
AMOUNTS = [100.0, 200.0, 50.0, 300.0]
CUSTOMER_OF = ["C1", "C1", "C2", "C3"]
_EXTRA_COLUMNS: list[tuple[str, str, list[Any]]] = [
    ("Customer Id", "TEXT", CUSTOMER_OF),
    ("Order_Total", "DOUBLE", [10.0, 20.0, 5.0, 30.0]),
    ("tax.rate", "DOUBLE", [0.1, 0.2, 0.0, 0.5]),
    ("amount", "DOUBLE", AMOUNTS),
    ("amount.usd", "DOUBLE", [110.0, 220.0, 55.0, 330.0]),
    ("Net Amt", "DOUBLE", [90.0, 180.0, 45.0, 270.0]),
    ("from", "TEXT", ["f1", "f2", "f3", "f4"]),
    ("created_at", "DATE", ["2023-03-01", "2023-06-01", "2024-02-01", "2024-05-01"]),
    ("Größe in cm", "DOUBLE", [1.0, 2.0, 3.0, 4.0]),
]

MY_ORDERS = TableSpec(
    name="my_orders",
    columns=[("order_id", "TEXT"), *((quoted(n), _KIND[c]) for c, (n, _) in CLASSES.items()),
             *((quoted(n), k) for n, k, _ in _EXTRA_COLUMNS)],
    rows=[(oid, *(vals[i] for _, vals in CLASSES.values()), *(vals[i] for _, _, vals in _EXTRA_COLUMNS))
          for i, oid in enumerate(ORDER_IDS)],
)
CUSTOMERS = TableSpec(
    name="customers_t",
    columns=[(quoted("Customer Id"), "TEXT"), ("region", "TEXT"), (quoted("Full Name"), "TEXT"),
             (quoted("Full_Name"), "TEXT")],
    rows=[("C1", "EAST", "Ann Lee", "ann"), ("C2", "EAST", "Bob Ray", "bob"), ("C3", "WEST", "Cy Dow", "cy"),
          ("C4", "NORTH", "Di Fox", "di")],
)
TABLES = [MY_ORDERS, CUSTOMERS]
FULL_NAME_OF = {"C1": "Ann Lee", "C2": "Bob Ray", "C3": "Cy Dow", "C4": "Di Fox"}


def reader(name: str, *, datatype: str | None = None, **extra: Any) -> dict[str, Any]:
    """A field named ``name`` reading the column of that name, quoted."""
    return field(name, quoted(name), datatype=datatype, **extra)


def _class_fields() -> list[dict[str, Any]]:
    return [reader(n, datatype=_DATATYPE[_KIND[c]]) for c, (n, _) in CLASSES.items()]


MY_ORDERS_DATASET = dataset(
    "My Orders", source="my_orders", primary_key=["order_id"],
    fields=[field("order_id"), *_class_fields(), reader("Customer Id"), reader("Order_Total", datatype="Float"),
            reader("tax.rate", datatype="Float"), field("amount", datatype="Float"),
            reader("Größe in cm", datatype="Float")],
    metrics=[metric("Total Revenue", 'SUM("Order Total")'),
             *(metric(f"n {n}", f"COUNT({quoted(n)})") for n, _ in CLASSES.values())],
)
ORDERS_DATASET = dataset(
    "orders", source="my_orders", primary_key=["order_id"],
    fields=[field("order_id"), field("customer_id", quoted("Customer Id")), field("amount", datatype="Float"),
            reader("1st", datatype="Integer"), reader('say "hi"'), reader("from"),
            field("created_at", datatype="Date")],
    metrics=[metric("total_revenue", "SUM(amount)")],
)
CUSTOMERS_DATASET = dataset(
    "customers", source="customers_t", primary_key=["Customer Id"],
    fields=[reader("Customer Id"), field("region"), reader("Full Name"), reader("Full_Name")],
)
O_DATASET = dataset("o", source="my_orders", primary_key=["order_id"],
                    fields=[field("order_id"), reader("Net Amt", datatype="Float"), reader("x.y", datatype="Float")])
MART_DATASET = dataset(
    "mart", source="my_orders", primary_key=["order_id"],
    fields=[field("order_id"), field("MRR EoP", quoted("Order Total"), datatype="Float"),
            field("logo_churn", "amount", datatype="Float"), field("logo_bop", "amount", datatype="Float"),
            field("created_at", datatype="Date")],
)
ITEMS_DATASET = dataset("items", source="my_orders", primary_key=["order_id"], fields=[field("order_id")])

#: The semantic model ``sales``; SLayer SQL reads its datasets by bare name.
NAMES = document_text(
    name="sales",
    datasets=[MY_ORDERS_DATASET, ORDERS_DATASET, CUSTOMERS_DATASET, O_DATASET, MART_DATASET, ITEMS_DATASET],
    relationships=[
        relationship("order customer", src="My Orders", to="customers", from_columns=["Customer Id"],
                     to_columns=["Customer Id"]),
        relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                     to_columns=["Customer Id"]),
        relationship("the order", src="items", to="My Orders", from_columns=["order_id"], to_columns=["order_id"]),
    ],
    metrics=[metric("Rev / Customer", 'AGG("My Orders"."Total Revenue") / COUNT(DISTINCT customers."Customer Id")'),
             *(metric(f"m {n}", f'COUNT("My Orders".{quoted(n)})') for n, _ in CLASSES.values())],
)


#: ``orders`` declares a field ``amount.usd`` and a relationship ``amount`` to ``rates``, whose ``usd`` reads "Net Amt".
DOTTED = document_text(
    name="dotted",
    datasets=[dataset("orders", source="my_orders", primary_key=["order_id"],
                      fields=[field("order_id"), reader("amount.usd", datatype="Float")]),
              dataset("rates", source="my_orders", primary_key=["order_id"],
                      fields=[field("order_id"), field("usd", quoted("Net Amt"), datatype="Float")])],
    relationships=[relationship("amount", src="orders", to="rates", from_columns=["order_id"],
                                to_columns=["order_id"])])


def class_field(name_class: str) -> str:
    return CLASSES[name_class][0]


def class_ref(name_class: str, *, dataset_name: str = "My Orders") -> str:
    """The reference to the class's field on ``dataset_name``."""
    return f"{quoted(dataset_name)}.{quoted(class_field(name_class))}"


def non_null(name_class: str) -> list[Any]:
    return [v for v in CLASSES[name_class][1] if v is not None]


@contextlib.asynccontextmanager
async def names_engine(backend: str = "duckdb", *, kind: str = "yaml", documents: tuple[str, ...] = (NAMES,),
                       data_source: str = DS, base: Path | None = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the name-class seed with ``documents`` stored in ``data_source``."""
    with tempfile.TemporaryDirectory() as tmp:
        root = base or Path(tmp)
        db_path = os.path.join(tmp, f"names.{'duckdb' if backend == 'duckdb' else 'db'}")
        seed_backend(backend, db_path, TABLES)
        storage = make_storage(kind, root)
        datasource = DatasourceConfig(name=data_source, type=backend, database=db_path)
        async with owned_query_engine(storage=storage, datasources=[datasource]) as engine:
            for text in documents:
                await store_document(storage, text, data_source=data_source)
            yield engine


def ordered_rows(response: Any) -> list[tuple[Any, ...]]:
    """The response's rows in order, as tuples over its columns, numbers as floats."""
    return [tuple(float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v
                  for v in (row[c] for c in response.columns)) for row in response.data]


def rows(response: Any) -> list[tuple[Any, ...]]:
    return sorted(ordered_rows(response), key=repr)
