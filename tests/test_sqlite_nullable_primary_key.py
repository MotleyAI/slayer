"""Spec: models/dataset-keys › Ingestion declares every reflected key (the SQLite primary-key rule)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path

import pytest

from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects.reflection import TableKeys, TableLocation
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2216_fixtures import cells, kinds, metric, query
from tests._engine_helpers import owned_query_engine

SHOP = "shop"

SALES = (
    "CREATE TABLE sales (source_ref TEXT PRIMARY KEY, tag_id INTEGER, amount INTEGER)",
    "CREATE TABLE tags (tag_id INTEGER, label TEXT)",
    "INSERT INTO sales VALUES ('a', 1, 10), (NULL, 1, 30), (NULL, 1, 40), ('d', 2, 90)",
    "INSERT INTO tags VALUES (1, 'shared'), (1, 'shared'), (2, 'other')",
)

#: Tables whose primary key SQLite keeps non-NULL, with that key.
CLAIMED = {
    "k_integer": ("CREATE TABLE k_integer (id INTEGER PRIMARY KEY, v TEXT)", ["id"]),
    "k_integer_tbl": ("CREATE TABLE k_integer_tbl (id INTEGER, v TEXT, PRIMARY KEY (id))", ["id"]),
    "k_not_null": ("CREATE TABLE k_not_null (id TEXT NOT NULL PRIMARY KEY, v TEXT)", ["id"]),
    "k_without_rowid": ("CREATE TABLE k_without_rowid (id TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID", ["id"]),
    "k_strict": ("CREATE TABLE k_strict (id TEXT PRIMARY KEY, v TEXT) STRICT", ["id"]),
    "k_composite": (
        "CREATE TABLE k_composite (a INTEGER NOT NULL, b TEXT NOT NULL, v TEXT, PRIMARY KEY (a, b))", ["a", "b"],
    ),
}

#: Tables whose primary key admits NULLs, with the key in declared order.
DEMOTED = {
    "d_text": ("CREATE TABLE d_text (id TEXT PRIMARY KEY, v TEXT)", ["id"]),
    "d_int": ("CREATE TABLE d_int (id INT PRIMARY KEY, v TEXT)", ["id"]),
    "d_desc": ("CREATE TABLE d_desc (id INTEGER PRIMARY KEY DESC, v TEXT)", ["id"]),
    "d_composite": ("CREATE TABLE d_composite (a INTEGER NOT NULL, b TEXT, v TEXT, PRIMARY KEY (b, a))", ["b", "a"]),
}

PARENT = (
    "CREATE TABLE parent (code TEXT PRIMARY KEY, label TEXT)",
    "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_code TEXT REFERENCES parent, points INTEGER)",
)

DUPLICATE_UNIQUE = "CREATE TABLE d_dup (code TEXT PRIMARY KEY, v TEXT, UNIQUE (code))"


#: Each demoted key column's type, for the FK columns referring to it.
KEY_TYPES = {"d_text": ["TEXT"], "d_int": ["INT"], "d_desc": ["INTEGER"], "d_composite": ["TEXT", "INTEGER"]}


def _child(parent: str, key: Sequence[str]) -> str:
    """A table whose FK names ``parent``'s ``key`` columns."""
    cols = [f"c_{c}" for c in key]
    typed = ", ".join(f"{c} {t}" for c, t in zip(cols, KEY_TYPES[parent], strict=True))
    return (
        f"CREATE TABLE child_{parent} (id INTEGER PRIMARY KEY, {typed}, "
        f"points INTEGER, FOREIGN KEY ({', '.join(cols)}) REFERENCES {parent} ({', '.join(key)}))"
    )


def _datasource(tmp_path: Path, statements: Sequence[str]) -> DatasourceConfig:
    path = tmp_path / "shop.db"
    with transaction(path) as con:
        for statement in statements:
            con.execute(statement)
    return DatasourceConfig(name=SHOP, type="sqlite", database=str(path))


@contextlib.asynccontextmanager
async def _engine(tmp_path: Path, ds: DatasourceConfig) -> AsyncGenerator[SlayerQueryEngine]:
    async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), datasources=[ds]) as eng:
        yield eng


async def _ingest(eng: SlayerQueryEngine, ds: DatasourceConfig) -> None:
    result = await eng.ingest_idempotent(ds)
    assert not result.errors, result.errors


async def _stored(eng: SlayerQueryEngine, name: str) -> SlayerDataset:
    dataset = await eng.storage.get_dataset(name, data_source=SHOP)
    assert dataset is not None
    return dataset


def _edge(dataset: SlayerDataset, to: str) -> DatasetRelationship:
    return next(r for r in dataset.relationships if r.to == to)


def _joins_inline(sql: str | None, table: str) -> bool:
    """A trusted to-one hop joins ``table`` itself, not a de-duplicated projection."""
    assert sql is not None
    return f"JOIN {table} AS {table} ON" in " ".join(sql.split())


async def _points_by(eng: SlayerQueryEngine, *, child: str, parent: str, dimension: str) -> str | None:
    resp = await eng.execute(query(
        population=child, dimensions=[f"{parent}.{dimension}"], metrics=[metric(f"sum({child}.points)", "points")],
    ))
    return resp.sql


@contextlib.asynccontextmanager
async def _client(ds: DatasourceConfig) -> AsyncGenerator[SlayerSQLClient]:
    engine_factory.invalidate_engine(ds)
    client = SlayerSQLClient(datasource=ds)
    try:
        yield client
    finally:
        await client.aclose()
        client.close()
        engine_factory.invalidate_engine(ds)


async def _keys(ds: DatasourceConfig, table: str) -> TableKeys:
    async with _client(ds) as client:
        return await client.reflect_table_keys(TableLocation(name=table, schema_name=None))


@pytest.mark.parametrize("source", ["sales", "tags"], ids=["local", "cross-model"])
async def test_an_associated_aggregate_over_a_nullable_primary_key_counts_every_row(
    tmp_path: Path, source: str,
) -> None:
    """Scenario: An associated aggregate over a nullable SQLite primary key counts every row."""
    ds = _datasource(tmp_path, SALES)
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        sales = await _stored(eng, "sales")
        sales.relationships = [DatasetRelationship(to="tags", from_columns=["tag_id"], to_columns=["tag_id"])]
        await eng.storage.save_dataset(sales, _validate=False)
        resp = await eng.execute(query(
            population=source, dimensions=["tags.label"],
            metrics=[metric("sum(sales.amount)", "total"), metric("count(sales.*)", "n")],
        ))
    assert cells(resp, "label", "total") == {"shared": 80.0, "other": 90.0}
    assert cells(resp, "label", "n") == {"shared": 3.0, "other": 1.0}
    assert kinds(resp, "associated")


@pytest.mark.parametrize("table", list(CLAIMED))
async def test_a_primary_key_sqlite_keeps_non_null_is_declared_the_primary_key(tmp_path: Path, table: str) -> None:
    """Scenario: A SQLite primary key SQLite keeps non-NULL is declared the primary key."""
    ddl, key = CLAIMED[table]
    ds = _datasource(tmp_path, (ddl,))
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        dataset = await _stored(eng, table)
    assert dataset.primary_key == key
    assert key not in dataset.unique_keys
    assert key in dataset.enforced_keys


@pytest.mark.parametrize("table", list(DEMOTED))
async def test_a_primary_key_that_admits_nulls_is_declared_a_unique_key(tmp_path: Path, table: str) -> None:
    """Scenario: A SQLite primary key that admits NULLs is declared a unique key."""
    ddl, key = DEMOTED[table]
    ds = _datasource(tmp_path, (ddl, _child(table, key)))
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        dataset = await _stored(eng, table)
        child = await _stored(eng, f"child_{table}")
        sql = await _points_by(eng, child=f"child_{table}", parent=table, dimension="v")
    assert dataset.primary_key == []
    assert dataset.unique_keys == [key]
    assert key in dataset.enforced_keys
    edge = _edge(child, table)
    assert (edge.to_columns, edge.cardinality) == (key, RelationshipCardinality.MANY_TO_ONE)
    assert _joins_inline(sql, table), sql


async def test_a_foreign_key_naming_no_parent_columns_refers_to_a_demoted_primary_key(tmp_path: Path) -> None:
    """Scenario: A foreign key naming no parent columns refers to a demoted primary key."""
    ds = _datasource(tmp_path, PARENT)
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        parent = await _stored(eng, "parent")
        child = await _stored(eng, "child")
        sql = await _points_by(eng, child="child", parent="parent", dimension="label")
    assert parent.primary_key == []
    edge = _edge(child, "parent")
    assert (edge.from_columns, edge.to_columns) == (["parent_code"], ["code"])
    assert edge.cardinality == RelationshipCardinality.MANY_TO_ONE
    assert _joins_inline(sql, "parent"), sql


async def test_a_dataset_stored_with_a_nullable_primary_key_keeps_it(tmp_path: Path) -> None:
    """Scenario: A dataset stored with a nullable SQLite primary key keeps it."""
    ds = _datasource(tmp_path, SALES)
    async with _engine(tmp_path, ds) as eng:
        await _ingest(eng, ds)
        fresh = await _stored(eng, "sales")
        assert (fresh.primary_key, fresh.unique_keys) == ([], [["source_ref"]])
        stored = fresh.model_copy(update={
            "primary_key": ["source_ref"], "unique_keys": [], "enforced_keys": [["source_ref"]],
        })
        await eng.storage.save_dataset(stored, _validate=False)
        await _ingest(eng, ds)
        entries = [e for e in await eng.validate_datasets(data_source=SHOP) if e.dataset_name == "sales"]
        result = await eng.apply_drift_deletes(entries)
        assert not result.errors, result.errors
        sales = await _stored(eng, "sales")
    assert entries == []
    assert sales.primary_key == ["source_ref"]
    assert sales.unique_keys == []
    assert sales.enforced_keys == [["source_ref"]]


class TestReflection:
    @pytest.mark.parametrize("table", list(CLAIMED))
    async def test_a_claimed_key_is_the_primary_key(self, tmp_path: Path, table: str) -> None:
        ddl, key = CLAIMED[table]
        keys = await _keys(_datasource(tmp_path, (ddl,)), table)
        assert (keys.primary_key, keys.unique_key_sets) == (key, [])

    @pytest.mark.parametrize("table", list(DEMOTED))
    async def test_a_demoted_key_is_a_unique_set_in_declared_order(self, tmp_path: Path, table: str) -> None:
        ddl, key = DEMOTED[table]
        keys = await _keys(_datasource(tmp_path, (ddl,)), table)
        assert (keys.primary_key, keys.unique_key_sets) == ([], [key])

    async def test_a_demoted_key_equal_to_a_unique_constraint_is_listed_once(self, tmp_path: Path) -> None:
        keys = await _keys(_datasource(tmp_path, (DUPLICATE_UNIQUE,)), "d_dup")
        assert (keys.primary_key, keys.unique_key_sets) == ([], [["code"]])

    async def test_a_foreign_key_naming_no_parent_columns_reads_the_declared_key(self, tmp_path: Path) -> None:
        keys = await _keys(_datasource(tmp_path, PARENT), "child")
        assert [(fk.columns, fk.referred_table, fk.referred_columns) for fk in keys.foreign_keys] == [
            (["parent_code"], "parent", ["code"]),
        ]
