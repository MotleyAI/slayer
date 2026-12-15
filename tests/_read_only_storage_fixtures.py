"""Seeded stores, read-only opens and whole-tree snapshots for the read-only storage tests."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.memories.help_seed import seed_help_memories
from slayer.memories.service import MemoryService
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import dataset, document_text, field
from tests._dev2474_fixtures import SHOP_ONTOLOGY, concept, ontology_text, order_mapping
from tests._graphql_fixtures import GRAPHQL_RESPONSE
from tests.test_mcp_tool_metadata import TOOLS

DS = "shop"
MEMORY_ID = "kb.seed"
KINDS = ("yaml", "sqlite")
#: Values of ``customers.name``, which no seeded store holds a sample for.
CUSTOMER_NAMES = ("Ann", "Bob")

Snapshot = dict[str, Any]


def seed_database(path: Path) -> None:
    with transaction(str(path)) as conn:
        conn.executescript(
            "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id TEXT, amount REAL);"
            "CREATE TABLE customers (customer_id TEXT PRIMARY KEY, name TEXT);"
            "CREATE TABLE products (product_id INTEGER PRIMARY KEY, name TEXT);"
            "INSERT INTO customers VALUES ('c1', 'Ann'), ('c2', 'Bob');"
            "INSERT INTO orders VALUES (1, 'c1', 10.0), (2, 'c2', 20.0), (3, 'c1', 5.0);"
            "INSERT INTO products VALUES (1, 'pen');"
        )


def store_path(kind: str, base: Path) -> Path:
    """What ``--storage`` names: the YAML directory or the SQLite file."""
    return base / "store" if kind == "yaml" else base / "store" / "slayer.db"


def store_root(kind: str, base: Path) -> Path:
    """The directory holding everything the store persists."""
    return store_path(kind, base) if kind == "yaml" else store_path(kind, base).parent


def writable(kind: str, path: Path) -> StorageBackend:
    return YAMLStorage(base_dir=str(path)) if kind == "yaml" else SQLiteStorage(db_path=str(path))


def read_only(kind: str, path: Path) -> StorageBackend:
    if kind == "yaml":
        return YAMLStorage(base_dir=str(path), read_only=True)
    return SQLiteStorage(db_path=str(path), read_only=True)


def unsampled_customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers", sql_table="customers", data_source=DS,
        fields=[
            DatasetField(name="customer_id", datatype=DataType.STRING, primary_key=True),
            DatasetField(name="name", datatype=DataType.STRING),
        ],
    )


async def seed_store(kind: str, base: Path, *, help_topics: bool = False) -> Path:
    """A store over a live SQLite file: table-backed, query-backed and document datasets, none sampled, an ontology
    with a mapping, a spare ontology, a memory and a priority list; ``help_topics`` seeds the bundled help too."""
    db = base / "shop.db"
    seed_database(db)
    path = store_path(kind, base)
    path.parent.mkdir(parents=True, exist_ok=True)
    storage = writable(kind, path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=str(db)))
    await storage.save_dataset(SlayerDataset(
        name="orders", sql_table="orders", data_source=DS,
        fields=[
            DatasetField(name="order_id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="customer_id", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["customer_id"])],
    ))
    await storage.save_dataset(unsampled_customers())
    engine = SlayerQueryEngine(storage=storage)
    try:
        await engine.save_dataset(SlayerDataset(
            name="customer_totals", data_source=DS,
            source_queries=[SlayerQuery.model_validate({
                "population": "orders", "metrics": ["sum(orders.amount)"], "dimensions": ["orders.customer_id"],
            })],
        ))
    finally:
        await engine.aclose()
        engine.close()
    await storage.save_semantic_model_text(data_source=DS, name="catalog", text=document_text(name="catalog", datasets=[
        dataset("products", source="products", fields=[field("product_id", datatype="Integer"), field("name")]),
    ]))
    await storage.save_ontology_text(name="shop", text=SHOP_ONTOLOGY)
    await storage.save_ontology_text(name="spare", text=ontology_text(concept("Thing"), name="spare"))
    await storage.save_ontology_mapping_text(data_source=DS, name="shop_mapping", text=order_mapping(semantic_model=DS))
    await MemoryService(storage=storage).save_memory(
        learning="orders.amount is in USD", linked_entities=["orders.amount"], id=MEMORY_ID,
    )
    await storage.set_datasource_priority([DS])
    if help_topics:
        await seed_help_memories(storage)
    return path


def _sqlite_schema(path: Path) -> list[tuple[Any, ...]]:
    conn = sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)
    try:
        return sorted(conn.execute("SELECT type, name, tbl_name, sql FROM sqlite_master").fetchall(), key=repr)
    finally:
        conn.close()


def snapshot(root: Path) -> Snapshot:
    """Every directory and file under ``root`` with its bytes and mtime, and each SQLite file's schema."""
    out: Snapshot = {}
    if not root.exists():
        return out
    for dir_path, dir_names, file_names in os.walk(root):
        rel = os.path.relpath(dir_path, root)
        out[rel + "/"] = os.stat(dir_path).st_mtime_ns
        for name in file_names:
            path = Path(dir_path) / name
            out[os.path.join(rel, name)] = (path.read_bytes(), path.stat().st_mtime_ns)
            if name.endswith((".db", ".sqlite", ".sqlite3")):
                out[os.path.join(rel, name) + "#schema"] = _sqlite_schema(path)
        dir_names.sort()
    return out


def changed(before: Snapshot, after: Snapshot) -> list[str]:
    """The paths whose entry differs between two snapshots."""
    return sorted(k for k in before.keys() | after.keys() if before.get(k) != after.get(k))


READ_ONLY_TOOLS = frozenset(name for name, row in TOOLS.items() if row[1])

_RECOMMEND = {"items": ["orders.amount", "customers.name"]}
#: Every REST read route; GETs first, so no read that may record a sample runs before one showing stored content.
READ_REQUESTS: list[tuple[str, str, dict[str, Any] | None]] = [
    ("GET", "/health", None),
    ("GET", "/datasets", None),
    ("GET", "/datasets/orders", None),
    ("GET", "/models", None),
    ("GET", "/models/orders", None),
    ("GET", "/semantic-models", None),
    ("GET", f"/semantic-models/{DS}/catalog", None),
    ("GET", "/ontologies", None),
    ("GET", "/ontologies/shop", None),
    ("GET", "/ontology-mappings", None),
    ("GET", f"/ontology-mappings/{DS}/shop_mapping", None),
    ("GET", "/datasources/priority", None),
    ("GET", "/datasources", None),
    ("GET", f"/datasources/{DS}", None),
    ("POST", "/query", {"population": "orders", "metrics": ["sum(orders.amount)"]}),
    ("POST", "/validate-datasets", {"data_source": DS}),
    ("POST", "/validate-models", {"data_source": DS}),
    ("POST", "/recommend-population", _RECOMMEND),
    ("POST", "/recommend-root-model", _RECOMMEND),
    ("POST", "/graphql", {"query": "{ __typename }"}),
    ("POST", "/search", {"question": "customer names"}),
    ("POST", "/inspect", {"reference": "memory:help.intro", "entity_type": "memory"}),
    ("POST", "/inspect", {"reference": f"{DS}.customers.name", "entity_type": "field", "compact": False}),
]


def answer(client: TestClient, *, method: str, path: str, body: dict[str, Any] | None) -> tuple[int, Any]:
    """A request's status and decoded body."""
    headers = {"Accept": GRAPHQL_RESPONSE} if path == "/graphql" else None
    response = client.request(method, path, json=body, headers=headers)
    try:
        return response.status_code, response.json()
    except ValueError:
        return response.status_code, response.text
