"""Jaffle Shop demo: keys and relationships on any SQLAlchemy, exact money, stale-DB rebuild, self-healing setup."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from collections.abc import Awaitable, Callable
from decimal import Decimal
from pathlib import Path
from typing import Any, TypeVar

import duckdb
import pytest
from sqlalchemy import exc
from sqlalchemy.engine.reflection import Inspector

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.demo import jaffle_shop
from slayer.live_schema import ingestion
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.storage.yaml_storage import YAMLStorage
from tests._checked_setup import checked_setup
from tests._jaffle_generator import fake_jafgen

MONEY_FIELDS = {
    ("orders", "subtotal"),
    ("orders", "tax_paid"),
    ("orders", "order_total"),
    ("products", "price"),
    ("supplies", "cost"),
}

EXPECTED_EDGES = {
    ("items", "orders"),
    ("items", "products"),
    ("orders", "customers"),
    ("orders", "stores"),
    ("stores", "regions"),
    ("supplies", "products"),
    ("tweets", "customers"),
    ("loyalty_accounts", "customers"),
    ("products", "promotions"),
}

README_QUERY = {
    "population": "orders",
    "metrics": ["sum(orders.order_total)", "change_pct(sum(orders.order_total))"],
    "dimensions": ["stores.name", "date_trunc('month', orders.ordered_at)"],
}

# The bundled schema as shipped in 1.4.1: money stored as DOUBLE.
V141_SCHEMA_SQL = """\
CREATE TABLE customers (id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL);
CREATE TABLE stores (
    id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, opened_at DATE NOT NULL, tax_rate DOUBLE NOT NULL
);
CREATE TABLE products (
    sku VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, type VARCHAR NOT NULL,
    price DOUBLE NOT NULL, description VARCHAR NOT NULL
);
CREATE TABLE orders (
    id VARCHAR PRIMARY KEY,
    customer_id VARCHAR NOT NULL REFERENCES customers(id),
    ordered_at DATE NOT NULL,
    store_id VARCHAR NOT NULL REFERENCES stores(id),
    subtotal DOUBLE NOT NULL, tax_paid DOUBLE NOT NULL, order_total DOUBLE NOT NULL
);
CREATE TABLE items (
    id VARCHAR PRIMARY KEY,
    order_id VARCHAR NOT NULL REFERENCES orders(id),
    sku VARCHAR NOT NULL REFERENCES products(sku)
);
CREATE TABLE supplies (
    id VARCHAR NOT NULL, name VARCHAR NOT NULL, cost DOUBLE NOT NULL, perishable VARCHAR NOT NULL,
    sku VARCHAR NOT NULL REFERENCES products(sku),
    PRIMARY KEY (id, sku)
);
CREATE TABLE tweets (
    id VARCHAR PRIMARY KEY,
    user_id VARCHAR NOT NULL REFERENCES customers(id),
    tweeted_at DATE NOT NULL,
    content VARCHAR NOT NULL
);
"""

REGCLASS_ERROR = "Catalog Error: Type with name REGCLASS does not exist!"


@pytest.fixture
def store_dir(tmp_path: Path) -> str:
    return str(tmp_path / "store")


@pytest.fixture
def storage(store_dir: str) -> YAMLStorage:
    return YAMLStorage(base_dir=store_dir)


@pytest.fixture
def sa_without_generic_key_reflection(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLAlchemy >= 2.0.55 on DuckDB: the inherited Postgres key queries raise."""

    def _raise(*args: object, **kwargs: object) -> None:
        raise exc.ProgrammingError(statement="SELECT ... ::REGCLASS", params=None, orig=Exception(REGCLASS_ERROR))

    for name in ("get_pk_constraint", "get_foreign_keys", "get_unique_constraints"):
        monkeypatch.setattr(Inspector, name, _raise)


_T = TypeVar("_T")


async def _with_client(fn: Callable[..., Awaitable[_T]], /, *, datasource: DatasourceConfig, **kwargs: Any) -> _T:
    client = SlayerSQLClient(datasource=datasource)
    try:
        return await fn(datasource=datasource, client=client, **kwargs)
    finally:
        await client.aclose()
        client.close()


def _setup(storage: YAMLStorage, store_dir: str) -> tuple:
    return jaffle_shop.ensure_demo_datasource(storage, storage_path=store_dir, years=1)


def _stored_datasets(storage: YAMLStorage) -> dict[str, SlayerDataset]:
    names = run_sync(storage.list_datasets(data_source=jaffle_shop.DEMO_NAME))
    loaded = {name: run_sync(storage.get_dataset(name=name, data_source=jaffle_shop.DEMO_NAME)) for name in names}
    return {name: model for name, model in loaded.items() if model is not None}


def _edges(datasets: dict[str, SlayerDataset]) -> set[tuple[str, str]]:
    return {(name, j.to) for name, m in datasets.items() for j in m.relationships}


def _field(dataset: SlayerDataset, name: str) -> DatasetField:
    return next(c for c in dataset.fields if c.name == name)


def _db_path(store_dir: str) -> str:
    return jaffle_shop.resolve_demo_db_path(store_dir)


def _open_direct(db_path: str) -> duckdb.DuckDBPyConnection:
    """A raw connection; cached engines are released first (DuckDB refuses mixed configurations)."""
    engine_factory.reset_cache()
    return duckdb.connect(db_path)


def _live_types(db_path: str) -> dict[tuple[str, str], str]:
    conn = _open_direct(db_path)
    try:
        rows = conn.execute(
            "SELECT table_name, column_name, data_type FROM duckdb_columns() WHERE schema_name = 'main'"
        ).fetchall()
    finally:
        conn.close()
    return {(t, c): dt for t, c, dt in rows}


def _build_v141_db(*, db_path: str, data_dir: str, tmp_path: Path) -> None:
    schema_file = tmp_path / "v141_schema.sql"
    schema_file.write_text(V141_SCHEMA_SQL)
    conn = duckdb.connect(db_path)
    try:
        jaffle_shop.create_schema(conn, schema_path=str(schema_file))
        jaffle_shop.load_data(conn=conn, data_dir=data_dir)
    finally:
        conn.close()


def _register_demo_ds(*, storage: YAMLStorage, store_dir: str) -> DatasourceConfig:
    """The demo datasource record, saved without running demo setup."""
    ds = DatasourceConfig(name=jaffle_shop.DEMO_NAME, type="duckdb", database=_db_path(store_dir))
    run_sync(storage.save_datasource(ds))
    return ds


def _store_affected_datasets(*, storage: YAMLStorage, store_dir: str) -> None:
    """Persist demo datasets as an affected release left them: no relationships, no money ``db_type``."""
    ds = _register_demo_ds(storage=storage, store_dir=store_dir)
    for model in run_sync(_with_client(ingestion.ingest_datasource_async, datasource=ds)):
        jaffle_shop.apply_demo_enrichment(model)
        model.relationships = []
        for column in model.fields:
            if (model.name, column.name) in MONEY_FIELDS:
                column.db_type = None
        run_sync(storage.save_dataset(model))


EXPECTED_KEYS = {
    "customers": {"id"},
    "regions": {"id"},
    "stores": {"id"},
    "products": {"sku"},
    "orders": {"id"},
    "items": {"id"},
    "supplies": {"id", "sku"},
    "tweets": {"id"},
    "loyalty_accounts": {"customer_id"},
    "promotions": {"id"},
}


def _keys(datasets: dict[str, SlayerDataset]) -> dict[str, set[str]]:
    return {name: {c.name for c in m.fields if c.primary_key} for name, m in datasets.items()}


def _strip_relationships_and_edit(storage: YAMLStorage) -> None:
    for model in _stored_datasets(storage).values():
        model.relationships = []
        if model.name == "orders":
            _field(model, "order_total").description = "My own total"
        run_sync(storage.save_dataset(model))


def _run(storage: YAMLStorage, query: dict) -> list[dict]:
    return SlayerQueryEngine(storage=storage).execute_sync(query).data


@pytest.fixture(autouse=True)
def _reset_engines():
    yield
    engine_factory.reset_cache()


@pytest.fixture(scope="module")
def set_up(tmp_path_factory: pytest.TempPathFactory, jafgen_dir: str) -> YAMLStorage:
    """One demo setup shared by the tests that only read it."""
    store_dir = str(tmp_path_factory.mktemp("healing") / "store")
    storage = YAMLStorage(base_dir=store_dir)
    with checked_setup(), fake_jafgen(jafgen_dir):
        _setup(storage, store_dir)
    engine_factory.reset_cache()
    return storage


# ---------------------------------------------------------------------------
# Keys and relationships (models/fk-ingestion: DuckDB demo keeps its relationships)
# ---------------------------------------------------------------------------


class TestDemoKeysAndJoins:
    def _assert_keys_and_relationships(self, storage: YAMLStorage) -> None:
        models = _stored_datasets(storage)
        assert _edges(models) == EXPECTED_EDGES
        assert _keys(models) == EXPECTED_KEYS
        assert _run(storage, README_QUERY)

    def test_demo_ingests_its_joins_and_keys(self, set_up: YAMLStorage) -> None:
        self._assert_keys_and_relationships(set_up)

    def test_demo_keeps_joins_when_generic_key_reflection_raises(
        self, jaffle_generator, storage, store_dir, sa_without_generic_key_reflection,
    ) -> None:
        _setup(storage, store_dir)
        self._assert_keys_and_relationships(storage)


# ---------------------------------------------------------------------------
# Exact money (demo/jaffle-shop: Demo money is exact)
# ---------------------------------------------------------------------------


class TestDemoMoneyIsExact:
    def test_money_columns_are_decimal_12_2(self, set_up: YAMLStorage) -> None:
        types = _live_types(_db_path(set_up.base_dir))
        for key in MONEY_FIELDS:
            assert types[key] == "DECIMAL(12,2)", key
        assert types[("stores", "tax_rate")] == "DOUBLE"

    def test_money_converted_exactly_from_cents(self, jafgen_dir, set_up: YAMLStorage) -> None:
        raw = duckdb.connect()
        try:
            row = raw.execute(
                "SELECT sum(order_total) FROM read_csv_auto(?)",
                [os.path.join(jafgen_dir, "raw_orders.csv")],
            ).fetchone()
            assert row is not None
            cents = row[0]
        finally:
            raw.close()
        conn = _open_direct(_db_path(set_up.base_dir))
        try:
            stored_row = conn.execute("SELECT sum(order_total) FROM orders").fetchone()
            assert stored_row is not None
            stored = stored_row[0]
        finally:
            conn.close()
        assert isinstance(stored, Decimal)
        assert stored == Decimal(int(cents)) / 100

    def test_revenue_by_store_and_month_is_exact(self, set_up: YAMLStorage) -> None:
        rows = _run(set_up, {
            "population": "orders",
            "metrics": ["sum(orders.order_total)"],
            "dimensions": ["stores.name", "date_trunc('month', orders.ordered_at)"],
        })
        assert rows
        value_key = next(k for k in rows[0] if "order_total" in k)
        values = [row[value_key] for row in rows]
        assert all(isinstance(v, Decimal) for v in values)
        conn = _open_direct(_db_path(set_up.base_dir))
        try:
            expected = [
                r[0] for r in conn.execute(
                    "SELECT sum(o.order_total) FROM orders o JOIN stores s ON o.store_id = s.id "
                    "GROUP BY s.name, date_trunc('month', o.ordered_at)"
                ).fetchall()
            ]
        finally:
            conn.close()
        assert sorted(values) == sorted(expected)

    def test_demo_models_declare_decimal_db_type(self, set_up: YAMLStorage) -> None:
        models = _stored_datasets(set_up)
        for table, column in MONEY_FIELDS:
            assert _field(models[table], column).db_type == "DECIMAL(12,2)", (table, column)

    def test_enrichment_fills_only_an_empty_db_type(self) -> None:
        model = SlayerDataset(
            name="orders",
            sql_table="orders",
            data_source=jaffle_shop.DEMO_NAME,
            fields=[
                DatasetField(name="order_total", datatype=DataType.FLOAT),
                DatasetField(name="subtotal", datatype=DataType.FLOAT, db_type="NUMERIC(18,4)"),
            ],
        )
        jaffle_shop.apply_demo_enrichment(model)
        assert _field(model, "order_total").db_type == "DECIMAL(12,2)"
        assert _field(model, "subtotal").db_type == "NUMERIC(18,4)"

    def test_user_set_db_type_survives_setup(self, jaffle_generator, storage: YAMLStorage, store_dir) -> None:
        _setup(storage, store_dir)
        orders = _stored_datasets(storage)["orders"]
        _field(orders, "subtotal").db_type = "NUMERIC(18,4)"
        run_sync(storage.save_dataset(orders))
        _setup(storage, store_dir)
        assert _field(_stored_datasets(storage)["orders"], "subtotal").db_type == "NUMERIC(18,4)"


# ---------------------------------------------------------------------------
# Rebuild and healing (demo/jaffle-shop: stale DB rebuilt; setup heals datasets)
# ---------------------------------------------------------------------------


class TestStaleDemoDatabase:
    def test_float_money_db_is_rebuilt(self, jaffle_generator, jafgen_dir, storage, store_dir, tmp_path) -> None:
        _build_v141_db(db_path=_db_path(store_dir), data_dir=jafgen_dir, tmp_path=tmp_path)
        _setup(storage, store_dir)
        assert _live_types(_db_path(store_dir))[("orders", "order_total")] == "DECIMAL(12,2)"
        assert jaffle_generator.calls == 1

    def test_up_to_date_db_is_reused(self, jaffle_generator, storage, store_dir) -> None:
        _setup(storage, store_dir)
        stat = os.stat(_db_path(store_dir))
        _setup(storage, store_dir)
        assert jaffle_generator.calls == 1
        assert os.stat(_db_path(store_dir)).st_ino == stat.st_ino

    def test_rebuild_while_factory_engine_is_open(
        self, jaffle_generator, jafgen_dir, storage, store_dir, tmp_path,
    ) -> None:
        db_path = _db_path(store_dir)
        _build_v141_db(db_path=db_path, data_dir=jafgen_dir, tmp_path=tmp_path)
        ds = _register_demo_ds(storage=storage, store_dir=store_dir)
        held = engine_factory.get_engine(ds)
        with held.connect() as conn:
            conn.exec_driver_sql("SELECT count(*) FROM orders").fetchall()
        _setup(storage, store_dir)
        assert jaffle_generator.calls == 1
        with engine_factory.get_engine(ds).connect() as conn:
            total = conn.exec_driver_sql("SELECT sum(order_total) FROM orders").scalar()
        assert isinstance(total, Decimal)

    def test_file_held_by_another_process_fails_with_one_line_naming_it(
        self, jaffle_generator, jafgen_dir, storage, store_dir, tmp_path,
    ) -> None:
        db_path = _db_path(store_dir)
        _build_v141_db(db_path=db_path, data_dir=jafgen_dir, tmp_path=tmp_path)
        holder = subprocess.Popen(
            [sys.executable, "-c", textwrap.dedent(f"""
                import sys, duckdb
                conn = duckdb.connect({db_path!r})
                print("locked", flush=True)
                sys.stdin.read()
            """)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )
        try:
            assert holder.stdout is not None
            assert holder.stdout.readline().strip() == "locked"
            with pytest.raises(SlayerError) as excinfo:
                _setup(storage, store_dir)
        finally:
            holder.communicate(input="")
        message = str(excinfo.value)
        assert db_path in message
        assert "\n" not in message.strip()
        assert _live_types(db_path)[("orders", "order_total")] == "DOUBLE"


class TestDemoSetupHealsModels:
    def test_joinless_models_regain_joins_without_rebuild(self, jaffle_generator, storage, store_dir) -> None:
        _setup(storage, store_dir)
        _strip_relationships_and_edit(storage)
        _setup(storage, store_dir)
        models = _stored_datasets(storage)
        assert jaffle_generator.calls == 1
        assert _edges(models) == EXPECTED_EDGES
        assert _field(models["orders"], "order_total").description == "My own total"
        assert _run(storage, README_QUERY)

    def test_a_demo_model_that_is_not_stored_fails_setup(
        self, jaffle_generator, storage: YAMLStorage, store_dir, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        save_model_impl = storage._save_dataset_impl

        async def refuse_tweets(model: SlayerDataset):
            if model.name == "tweets":
                raise RuntimeError("disk full")
            return await save_model_impl(model)

        monkeypatch.setattr(storage, "_save_dataset_impl", refuse_tweets)
        with pytest.raises(SlayerError, match=r"tweets.*disk full"):
            _setup(storage, store_dir)

    def test_keyless_models_regain_their_keys(self, jaffle_generator, storage: YAMLStorage, store_dir) -> None:
        _setup(storage, store_dir)
        for model in _stored_datasets(storage).values():
            model.relationships = []
            model.enforced_keys = []  # a legacy store records none
            for column in model.fields:
                column.primary_key = False
            run_sync(storage.save_dataset(model))
        _setup(storage, store_dir)
        models = _stored_datasets(storage)
        assert _keys(models) == EXPECTED_KEYS
        assert _edges(models) == EXPECTED_EDGES

    def test_joinless_models_regain_joins_with_rebuild(
        self, jaffle_generator, jafgen_dir, storage, store_dir, tmp_path,
    ) -> None:
        _build_v141_db(db_path=_db_path(store_dir), data_dir=jafgen_dir, tmp_path=tmp_path)
        _store_affected_datasets(storage=storage, store_dir=store_dir)
        _strip_relationships_and_edit(storage)
        _setup(storage, store_dir)
        models = _stored_datasets(storage)
        assert jaffle_generator.calls == 1
        assert _edges(models) == EXPECTED_EDGES
        assert _field(models["orders"], "order_total").description == "My own total"
        for table, column in MONEY_FIELDS:
            assert _field(models[table], column).db_type == "DECIMAL(12,2)", (table, column)
        assert _run(storage, README_QUERY)
