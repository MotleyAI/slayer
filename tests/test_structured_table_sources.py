"""Spec: models/table-names (A structured source names its table by its parts; An edit keeps the shape of a dataset's
source), models/stored-format › Each Ossie construct is stored as Ossie defines it (`source`) and
models/semantic-model-documents › Datasets decompose (a structured source)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any

import pytest
import sqlalchemy as sa
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.errors import OssieDocumentInvalidError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.sql.ossie_dialects import source_digest
from slayer.storage.base import StorageBackend
from tests._dev2243_fixtures import DS, STORAGES, document_text, field, make_storage, semantic_model_module, store_document
from tests._engine_helpers import disposable_engine, owned_query_engine
from tests._pg_helpers import pg_database
from tests._stored_format_fixtures import folder, model_file, slayer_entry, store_with_datasource, stored_dataset

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

postgresql_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

PG_TABLES = ("CREATE TABLE orders (id INTEGER)", "INSERT INTO orders VALUES (1)",
             'CREATE TABLE "Orders" (id INTEGER)', 'INSERT INTO "Orders" VALUES (2)',
             "CREATE SCHEMA sales", 'CREATE TABLE sales."Order Items" (id INTEGER)',
             'INSERT INTO sales."Order Items" VALUES (3)')
DUCK_TABLES = ('CREATE TABLE main."eu.customers" (id INTEGER)', 'INSERT INTO main."eu.customers" VALUES (1), (2)',
               "CREATE SCHEMA eu", "CREATE TABLE eu.refunds (id INTEGER)", "INSERT INTO eu.refunds VALUES (9)")


def table(*parts: str) -> dict[str, Any]:
    return {"kind": "table", "identifier": list(parts)}


def entry(name: str, source: str | dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"name": name, "source": source, **extra, "fields": [field("id", datatype="Integer")]}


def sales(*datasets: dict[str, Any]) -> str:
    return document_text(datasets=list(datasets))


async def ids(engine: SlayerQueryEngine, dataset: str) -> list[Any]:
    rows = (await engine.execute({"population": dataset, "dimensions": [f"{dataset}.id"]})).data
    return sorted(r[f"{dataset}.id"] for r in rows)


async def must_get(storage: StorageBackend, name: str) -> SlayerDataset:
    found = await storage.get_dataset(name, data_source=DS)
    assert found is not None, name
    return found


def seed_duckdb(path: Path, statements: Sequence[str]) -> None:
    with disposable_engine(f"duckdb:///{path}") as engine, engine.connect() as conn:
        for statement in statements:
            conn.execute(sa.text(statement))
        conn.commit()


@contextlib.asynccontextmanager
async def engine_over(ds: DatasourceConfig, *, base: Path, text: str | None = None,
                      ) -> AsyncGenerator[tuple[StorageBackend, SlayerQueryEngine]]:
    storage = make_storage("yaml", base)
    async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
        if text is not None:
            await store_document(storage, text)
        yield storage, engine


@contextlib.asynccontextmanager
async def duck(tmp_path: Path, *, text: str | None = None) -> AsyncGenerator[tuple[StorageBackend, SlayerQueryEngine]]:
    db = tmp_path / "shop.duckdb"
    seed_duckdb(db, DUCK_TABLES)
    async with engine_over(DatasourceConfig(name=DS, type="duckdb", database=str(db)), base=tmp_path,
                           text=text) as pair:
        yield pair


@contextlib.asynccontextmanager
async def pg(info: Any, tmp_path: Path, *, text: str) -> AsyncGenerator[tuple[StorageBackend, SlayerQueryEngine]]:
    with pg_database(info, statements=PG_TABLES, name=DS) as ds:
        async with engine_over(ds, base=tmp_path, text=text) as pair:
            yield pair


# --------------------------------------------------------------------------- #
# A structured source names its table by its parts
# --------------------------------------------------------------------------- #
async def test_a_part_holding_a_dot(tmp_path: Path) -> None:
    async with duck(tmp_path, text=sales(entry("eu", table("main", "eu.customers")))) as (_, engine):
        assert await ids(engine, "eu") == [1, 2]
        assert await engine.validate_datasets(data_source=DS) == []


async def test_a_part_is_exact_whatever_its_case(postgresql_proc: Any, tmp_path: Path) -> None:
    async with pg(postgresql_proc, tmp_path, text=sales(entry("exact", table("public", "Orders")))) as (_, engine):
        assert await ids(engine, "exact") == [2]
        assert await engine.validate_datasets(data_source=DS) == []


async def test_a_structured_and_a_string_source_name_one_table(postgresql_proc: Any, tmp_path: Path) -> None:
    text = sales(entry("structured", table("public", "orders")), entry("plain", "public.orders"))
    async with pg(postgresql_proc, tmp_path, text=text) as (_, engine):
        assert await ids(engine, "structured") == [1]
        assert await ids(engine, "plain") == [1]


@pytest.mark.parametrize(("ds_type", "parts", "shown"), [
    ("duckdb", ("main", "eu.customers"), 'main."eu.customers"'),
    ("duckdb", ("main", 'we"ird'), 'main."we""ird"'),
    ("duckdb", ("Sales", "ORDERS"), "Sales.ORDERS"),
    ("postgres", ("public", "Orders"), 'public."Orders"'),
    ("postgres", ("public", "orders"), "public.orders"),
    ("postgres", ("My Schema", "orders"), '"My Schema".orders'),
    ("sqlite", ("order.items",), '"order.items"'),
])
async def test_sql_table_is_shown_minimally_quoted(tmp_path: Path, ds_type: str, parts: tuple[str, ...],
                                                   shown: str) -> None:
    storage = await store_with_datasource("yaml", tmp_path, ds_type=ds_type)
    await store_document(storage, sales(entry("t", table(*parts))))
    assert (await must_get(storage, "t")).sql_table == shown


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unsupported_kind_is_refused(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    text = sales(entry("vv", {"kind": "view", "identifier": ["v"]}))
    with pytest.raises(OssieDocumentInvalidError) as caught:
        await store_document(storage, text)
    assert all(word in str(caught.value) for word in ("vv", "view", "table")), str(caught.value)


def test_the_validity_check_names_an_unsupported_kind() -> None:
    data = yaml.safe_load(sales(entry("vv", {"kind": "view", "identifier": ["v"]})))
    reasons = " ".join(map(str, semantic_model_module().ossie_validity_errors(data)))
    assert all(word in reasons for word in ("vv", "view", "table")), reasons


def test_a_structured_source_passes_the_validity_check() -> None:
    data = yaml.safe_load(sales(entry("eu", table("prod", "sales", "eu.customers")), entry("r", table("refunds"))))
    assert semantic_model_module().ossie_validity_errors(data) == []


async def test_a_hand_placed_document_with_an_unsupported_kind_is_isolated(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await store_document(storage, document_text(name="good", datasets=[entry("ok", "orders")]))
    bad = folder(tmp_path) / "bad.semantic_model.yaml"
    bad.write_text(document_text(name="bad", datasets=[entry("vv", {"kind": "view", "identifier": ["v"]})]),
                   encoding="utf-8")
    loaded, failures = await make_storage("yaml", tmp_path).load_datasets(data_source=DS)
    assert [d.name for d in loaded] == ["ok"]
    assert any("view" in f.cause_text for f in failures), failures


# --------------------------------------------------------------------------- #
# An edit keeps the shape of a dataset's source
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("sql_table", "parts"), [
    ('sales."Order Items"', ["sales", "Order Items"]),
    ('PUBLIC."Orders"', ["public", "Orders"]),
])
async def test_renaming_the_table_of_a_structured_source(postgresql_proc: Any, tmp_path: Path, sql_table: str,
                                                         parts: list[str]) -> None:
    async with pg(postgresql_proc, tmp_path, text=sales(entry("o", table("public", "orders")))) as (storage, engine):
        dataset = await must_get(storage, "o")
        await storage.save_dataset(dataset.model_copy(update={"sql_table": sql_table}))
        assert stored_dataset("yaml", tmp_path, "o")["source"] == table(*parts)
        assert await ids(engine, "o") == ([3] if parts[0] == "sales" else [2])


ROUND_TRIPS = [
    pytest.param(("main", "eu.customers"), id="literal-dot"),
    pytest.param(("My Schema", "Order Items"), id="quoted-parts"),
    pytest.param(("Sales", "ORDERS"), id="case"),
    pytest.param(("main", 'we"ird'), id="quote-in-part"),
    pytest.param(("refunds",), id="one-part"),
]


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("parts", ROUND_TRIPS)
async def test_an_unchanged_save_keeps_the_text(tmp_path: Path, kind: str, parts: tuple[str, ...]) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    text = sales(entry("t", table(*parts)))
    await store_document(storage, text)
    await storage.save_dataset(await must_get(storage, "t"))
    assert await storage.get_semantic_model_text("sales", DS) == text
    assert stored_dataset(kind, tmp_path, "t")["source"] == table(*parts)


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("parts", ROUND_TRIPS)
async def test_an_unrelated_edit_keeps_the_source(tmp_path: Path, kind: str, parts: tuple[str, ...]) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await store_document(storage, sales(entry("t", table(*parts))))
    dataset = await must_get(storage, "t")
    await storage.save_dataset(dataset.model_copy(update={"description": "Edited."}))
    assert stored_dataset(kind, tmp_path, "t")["source"] == table(*parts)
    reread = await must_get(make_storage(kind, tmp_path), "t")
    assert (reread.description, reread.sql_table) == ("Edited.", dataset.sql_table)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_changed_to_a_query_stores_a_string(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await store_document(storage, sales(entry("t", table("main", "eu.customers"))))
    dataset = await must_get(storage, "t")
    await storage.save_dataset(dataset.model_copy(update={"sql_table": None, "sql": "SELECT 1 AS id"}))
    assert stored_dataset(kind, tmp_path, "t")["source"] == "SELECT 1 AS id"


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_new_dataset_stores_a_string(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await store_document(storage, sales(entry("t", table("main", "eu.customers"))))
    await storage.save_dataset(SlayerDataset(name="fresh", data_source=DS, sql_table='main."eu.customers"',
                                             semantic_model="sales"))
    assert stored_dataset(kind, tmp_path, "fresh")["source"] == 'main."eu.customers"'
    assert stored_dataset(kind, tmp_path, "t")["source"] == table("main", "eu.customers")


async def test_ingestion_writes_strings(tmp_path: Path) -> None:
    async with duck(tmp_path) as (storage, engine):
        datasource = await storage.get_datasource(DS)
        assert datasource is not None
        await ingest_datasource_idempotent(datasource=datasource, storage=storage, client=engine.client_for(datasource),
                                           all_schemas=True)
        names = await storage.list_datasets(data_source=DS)
        assert names
        assert all(isinstance(stored_dataset("yaml", tmp_path, n)["source"], str) for n in names)


# --------------------------------------------------------------------------- #
# The stored source and its digest
# --------------------------------------------------------------------------- #
async def test_the_slayer_entry_fingerprint_covers_a_structured_source(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await store_document(storage, sales(entry("t", table("main", "eu.customers"))))
    await storage.save_dataset((await must_get(storage, "t")).model_copy(update={"hidden": True}))
    stored = stored_dataset("yaml", tmp_path, "t")
    assert stored["source"] == table("main", "eu.customers")
    data = slayer_entry(stored)
    assert data is not None
    payload = ext.decode(data)
    assert ext.matches(payload, ossie=source_digest(stored["source"], reader="duckdb"))
    assert not ext.matches(payload, ossie=source_digest(table("main", "eu.other"), reader="duckdb"))
    assert (await must_get(make_storage("yaml", tmp_path), "t")).hidden is True
    path = folder(tmp_path) / model_file("yaml", tmp_path, "sales")
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    doc["datasets"][0]["source"]["identifier"] = ["main", "eu.other"]
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    edited = await must_get(make_storage("yaml", tmp_path), "t")
    # Ossie core has no dataset ``hidden``, so a stale entry still applies it.
    assert (edited.sql_table, edited.hidden) == ('main."eu.other"', True)
