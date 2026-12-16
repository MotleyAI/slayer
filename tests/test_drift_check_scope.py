"""Drift checks read only the schemas and objects the checked datasets name (spec: models/schema-drift)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Generator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import SQLAlchemyError

import slayer.live_schema.schema_drift as schema_drift
from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.live_schema.schema_drift import (
    DriftSnapshot,
    EditDatasetDelete,
    ToDeleteEntry,
    WholeDatasetDelete,
    validate_datasource,
)
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage

duckdb = pytest.importorskip("duckdb")

_ORDERS = "CREATE TABLE orders (id INTEGER, amount DOUBLE, region VARCHAR)"
_OTHER = (
    "CREATE SCHEMA other",
    # A same-named twin lacking ``region``: resolving a bare ``orders`` here would report a drop.
    "CREATE TABLE other.orders (id INTEGER, amount DOUBLE)",
    "CREATE TABLE other.items (id INTEGER, order_id INTEGER, sku VARCHAR)",
)
_THIRD = (
    "CREATE SCHEMA third",
    "CREATE TABLE third.items (id INTEGER)",
    "CREATE TABLE third.junk (x INTEGER)",
)
_BAD = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="no_such_fn(id)")])


def _duck_ds(path: Path, *statements: str) -> DatasourceConfig:
    with contextlib.closing(duckdb.connect(str(path))) as con:
        for stmt in statements:
            con.execute(stmt)
    return DatasourceConfig(name="ds", type="duckdb", database=str(path))


def _table(name: str, sql_table: str, **fields: DataType) -> SlayerDataset:
    return SlayerDataset(
        name=name, sql_table=sql_table, data_source="ds",
        fields=[DatasetField(name=f, datatype=t) for f, t in fields.items()],
    )


def _orders(sql_table: str = "orders", **extra: DataType) -> SlayerDataset:
    return _table("orders", sql_table, id=DataType.INTEGER, amount=DataType.FLOAT, region=DataType.STRING, **extra)


def _sql(name: str, sql: str) -> SlayerDataset:
    return SlayerDataset(
        name=name, sql=sql, data_source="ds",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="sku", datatype=DataType.STRING),
        ],
    )



def _name(ref: Any) -> str | None:
    return ref.location.name if ref is not None and ref.location is not None else None


def _catalog(ref: Any) -> str | None:
    return ref.location.catalog if ref is not None and ref.location is not None else None

class _Reads:
    """What a drift check listed and introspected, by schema."""

    def __init__(self, *, listing: MagicMock, introspect: MagicMock) -> None:
        self._listing = listing
        self._introspect = introspect

    def listed(self) -> list[tuple[str | None, str | None]]:
        return [(_catalog(c.kwargs["ref"]), _name(c.kwargs["ref"])) for c in self._listing.call_args_list]

    def introspected(self) -> list[tuple[str | None, str | None, str]]:
        out = []
        for c in self._introspect.call_args_list:
            ref = c.kwargs.get("ref")
            out.append((_catalog(ref), _name(ref), c.kwargs["table_name"]))
        return out

    def schemas(self) -> set[str | None]:
        return {s for _, s in self.listed()} | {s for _, s, _ in self.introspected()}

    def catalogs(self) -> set[str | None]:
        return {c for c, _ in self.listed()} | {c for c, _, _ in self.introspected()}


@contextlib.contextmanager
def _spy_reads() -> Generator[_Reads]:
    with patch.object(
        ingestion, "list_ingestable_objects", wraps=ingestion.list_ingestable_objects,
    ) as listing, patch.object(
        schema_drift, "_introspect_one_table", wraps=schema_drift._introspect_one_table,
    ) as introspect:
        yield _Reads(listing=listing, introspect=introspect)


async def _validate(
    ds: DatasourceConfig, datasets: list[SlayerDataset], *, snapshot: DriftSnapshot | None = None,
) -> list[ToDeleteEntry]:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client, snapshot=snapshot)
    finally:
        await client.aclose()
        client.close()
        engine_factory.invalidate_engine(ds)


def _dumped(entries: list[ToDeleteEntry]) -> list[dict[str, Any]]:
    return [e.model_dump(mode="json") for e in entries]


_PATHS = pytest.mark.parametrize("snapshot", [False, True], ids=["explicit", "snapshot"])


class TestExplicitValidationScope:
    async def test_bare_datasets_read_nothing_in_another_schema(self, tmp_path: Path) -> None:
        datasets = [_orders(ghost=DataType.STRING), _table("items", "items", id=DataType.INTEGER)]
        alone = _duck_ds(tmp_path / "alone.duckdb", _ORDERS, "CREATE TABLE items (id INTEGER)")
        crowded = _duck_ds(tmp_path / "crowded.duckdb", _ORDERS, "CREATE TABLE items (id INTEGER)", *_OTHER)
        expected = _dumped(await _validate(alone, datasets))
        with _spy_reads() as reads:
            entries = await _validate(crowded, datasets)
        assert "other" not in reads.schemas()
        assert _dumped(entries) == expected
        assert [e.dataset_name for e in entries] == ["orders"]

    async def test_only_the_named_objects_are_introspected(self, tmp_path: Path) -> None:
        ds = _duck_ds(
            tmp_path / "abc.duckdb",
            "CREATE TABLE a (id INTEGER)", "CREATE TABLE b (id INTEGER)", "CREATE TABLE c (id INTEGER)",
        )
        with _spy_reads() as reads:
            assert await _validate(ds, [_table("a", "a", id=DataType.INTEGER)]) == []
        assert [t for _, _, t in reads.introspected()] == ["a"]

    async def test_a_qualified_dataset_is_checked_in_its_own_schema(self, tmp_path: Path) -> None:
        ds = _duck_ds(tmp_path / "q.duckdb", _ORDERS, *_OTHER)
        entries = await _validate(ds, [_orders("other.orders")])
        assert [(type(e), e.dataset_name, e.remove.fields) for e in entries if isinstance(e, EditDatasetDelete)] == [
            (EditDatasetDelete, "orders", ["region"]),
        ]
        assert all(isinstance(e, EditDatasetDelete) for e in entries)

    @pytest.mark.parametrize("orders_table", ["orders", "main.orders"], ids=["bare", "qualified"])
    async def test_the_default_schema_is_read_beside_a_qualified_dataset(
        self, tmp_path: Path, orders_table: str,
    ) -> None:
        ds = _duck_ds(tmp_path / "d.duckdb", _ORDERS, *_OTHER)
        items = _table("items", "other.items", id=DataType.INTEGER, order_id=DataType.INTEGER, sku=DataType.STRING)
        assert await _validate(ds, [items, _orders(orders_table)]) == []

    @pytest.mark.parametrize(
        "sql_table", ["gone", "other.gone", "vanished.orders"], ids=["bare", "qualified", "vanished-schema"],
    )
    async def test_a_missing_table_is_a_whole_dataset_delete(self, tmp_path: Path, sql_table: str) -> None:
        ds = _duck_ds(tmp_path / "m.duckdb", _ORDERS, *_OTHER)
        entries = await _validate(ds, [_orders(), _table("gone", sql_table, id=DataType.INTEGER)])
        assert [(type(e), e.dataset_name) for e in entries] == [(WholeDatasetDelete, "gone")]


_LIST = ingestion.list_ingestable_objects


def _listing_fails_in(schema: str) -> Any:
    async def listing(**kwargs: Any) -> Any:
        if _name(kwargs["ref"]) == schema:
            raise SQLAlchemyError(f"Not found: schema {schema}")
        return await _LIST(**kwargs)
    return listing


class TestSchemaListingFailure:
    async def test_a_failed_listing_of_an_unenumerated_schema_reads_as_vanished(self, tmp_path: Path) -> None:
        ds = _duck_ds(tmp_path / "v.duckdb", _ORDERS, *_OTHER)
        with patch.object(ingestion, "list_ingestable_objects", side_effect=_listing_fails_in("vanished")):
            entries = await _validate(ds, [_orders(), _table("gone", "vanished.orders", id=DataType.INTEGER)])
        assert [(type(e), e.dataset_name) for e in entries] == [(WholeDatasetDelete, "gone")]

    async def test_a_failed_listing_of_an_enumerated_schema_gives_no_verdict(self, tmp_path: Path) -> None:
        ds = _duck_ds(tmp_path / "f.duckdb", _ORDERS, *_OTHER)
        datasets = [_orders(ghost=DataType.STRING), _table("items", "other.items", id=DataType.INTEGER)]
        with patch.object(ingestion, "list_ingestable_objects", side_effect=_listing_fails_in("other")):
            assert await _validate(ds, datasets) == []


async def _unreadable(**kwargs: Any) -> Any:
    raise SQLAlchemyError("metadata read timed out")


_INTROSPECT = schema_drift._introspect_one_table


async def _a_unreadable(**kwargs: Any) -> Any:
    if kwargs["table_name"] == "a":
        raise SQLAlchemyError("metadata read timed out")
    return await _INTROSPECT(**kwargs)


class TestUnreadableObjects:
    @_PATHS
    async def test_every_named_object_unreadable_gives_no_verdict(self, tmp_path: Path, snapshot: bool) -> None:
        ds = _duck_ds(tmp_path / "u.duckdb", _ORDERS, "CREATE TABLE a (id INTEGER)", "CREATE TABLE c (id INTEGER)")
        datasets = [_orders(ghost=DataType.STRING), _table("a", "a", id=DataType.INTEGER, ghost=DataType.STRING)]
        with patch.object(schema_drift, "_introspect_one_table", side_effect=_unreadable):
            entries = await _validate(ds, datasets, snapshot=DriftSnapshot(created_at=0.0) if snapshot else None)
        assert entries == []

    @_PATHS
    async def test_an_unreadable_object_withholds_only_its_own_verdict(self, tmp_path: Path, snapshot: bool) -> None:
        ds = _duck_ds(tmp_path / "u.duckdb", _ORDERS, "CREATE TABLE a (id INTEGER)")
        datasets = [_orders(ghost=DataType.STRING), _table("a", "a", id=DataType.INTEGER, ghost=DataType.STRING)]
        with patch.object(schema_drift, "_introspect_one_table", side_effect=_a_unreadable):
            entries = await _validate(ds, datasets, snapshot=DriftSnapshot(created_at=0.0) if snapshot else None)
        assert [e.dataset_name for e in entries] == ["orders"]


@contextlib.asynccontextmanager
async def _engine(ds: DatasourceConfig, tmp: Path, *datasets: SlayerDataset) -> AsyncGenerator[SlayerQueryEngine]:
    storage = YAMLStorage(base_dir=str(tmp / "store"))
    await storage.save_datasource(ds)
    for dataset in datasets:
        await storage.save_dataset(dataset)
    engine = SlayerQueryEngine(storage=storage)
    try:
        yield engine
    finally:
        await engine.aclose()
        engine.close()
        engine_factory.invalidate_engine(ds)


class TestQueryTimeAttributionScope:
    async def test_an_unrelated_failure_reads_nothing_in_another_schema(self, tmp_path: Path) -> None:
        ds = _duck_ds(tmp_path / "qt.duckdb", _ORDERS, *_OTHER)
        orders = _orders().model_copy(update={"fields": [*_orders().fields, DatasetField(
            name="bad", expression=_BAD, datatype=DataType.FLOAT)]})
        async with _engine(ds, tmp_path, orders) as engine:
            with _spy_reads() as reads, pytest.raises(SQLAlchemyError) as info:
                await engine.execute({"population": "orders", "metrics": [{"metric": "sum(orders.bad)"}]})
        assert not isinstance(info.value, SchemaDriftError)
        assert reads.introspected(), "attribution must have run"
        assert "other" not in reads.schemas()

    async def test_a_drift_failure_reads_nothing_in_another_schema(self, tmp_path: Path) -> None:
        ds = _duck_ds(tmp_path / "qt.duckdb", _ORDERS, *_OTHER)
        async with _engine(ds, tmp_path, _orders(ghost=DataType.FLOAT)) as engine:
            with _spy_reads() as reads, pytest.raises(SchemaDriftError) as info:
                await engine.execute({"population": "orders", "metrics": [{"metric": "sum(orders.ghost)"}]})
        assert info.value.datasets == ["orders"]
        assert "other" not in reads.schemas()


_JOIN_ALIASES = "SELECT o.id, o.amount, i.sku FROM orders AS o JOIN other.items AS i ON i.order_id = o.id"
_JOIN_CTE = (
    "WITH it AS (SELECT order_id, sku FROM other.items) "
    "SELECT o.id, o.amount, it.sku FROM orders AS o JOIN it ON it.order_id = o.id"
)
_SQL_SHAPES = pytest.mark.parametrize("sql", [_JOIN_ALIASES, _JOIN_CTE], ids=["aliases", "cte"])


class TestSqlModeScope:
    @_SQL_SHAPES
    async def test_unchanged_sources_read_only_their_schemas(self, tmp_path: Path, sql: str) -> None:
        ds = _duck_ds(tmp_path / "s.duckdb", _ORDERS, *_OTHER, *_THIRD)
        with _spy_reads() as reads:
            entries = await _validate(ds, [_orders(), _sql("joined", sql)])
        assert entries == []
        assert "third" not in reads.schemas()

    @_SQL_SHAPES
    async def test_a_dropped_source_column_is_drift_read_in_its_schema(self, tmp_path: Path, sql: str) -> None:
        ds = _duck_ds(
            tmp_path / "s.duckdb", _ORDERS, "CREATE SCHEMA other",
            "CREATE TABLE other.items (id INTEGER, order_id INTEGER)", *_THIRD,
        )
        with _spy_reads() as reads:
            entries = await _validate(ds, [_orders(), _sql("joined", sql)])
        assert [e.dataset_name for e in entries] == ["joined"]
        assert "third" not in reads.schemas()

    async def test_unattributable_sources_are_checked_without_a_scan(self, tmp_path: Path) -> None:
        ds = _duck_ds(tmp_path / "s.duckdb", _ORDERS, *_OTHER, *_THIRD)
        # Bare columns over two sources cannot be attributed to either.
        sql = "SELECT id, amount, sku FROM orders JOIN other.items USING (id)"
        with _spy_reads() as reads, patch.object(
            schema_drift, "_live_columns_for_sql_dataset", wraps=schema_drift._live_columns_for_sql_dataset,
        ) as trial:
            entries = await _validate(ds, [_orders(), _sql("unattributed", sql)])
        assert entries == []
        assert [c.kwargs["dataset"].name for c in trial.call_args_list] == ["unattributed"]
        assert "third" not in reads.schemas()


@pytest.fixture
def attached(tmp_path: Path) -> Generator[DatasourceConfig]:
    """A ``att_main`` datasource whose every connection attaches a second catalog ``aaa``."""
    main_path, aaa_path = tmp_path / "att_main.duckdb", tmp_path / "aaa.duckdb"
    ds = _duck_ds(main_path, _ORDERS, *_OTHER, *_THIRD)
    _duck_ds(aaa_path, "CREATE TABLE orders (id INTEGER)", "CREATE TABLE items (id INTEGER)")
    engine_factory.invalidate_engine(ds)
    engine = engine_factory.get_engine(ds)

    @sa.event.listens_for(engine, "connect")  # type: ignore[attr-defined]
    def _attach(dbapi_conn: Any, _rec: Any) -> None:
        dbapi_conn.execute(f"ATTACH IF NOT EXISTS '{aaa_path}' AS aaa")

    try:
        yield ds
    finally:
        engine_factory.invalidate_engine(ds)


class TestAttachedCatalog:
    async def test_reads_stay_in_the_current_catalog(self, attached: DatasourceConfig) -> None:
        client = SlayerSQLClient(datasource=attached)
        try:
            with _spy_reads() as reads:
                entries = await validate_datasource(
                    datasource=attached, datasets=[_orders(), _sql("joined", _JOIN_ALIASES)], client=client,
                )
        finally:
            await client.aclose()
            client.close()
        assert entries == []
        assert reads.catalogs() == {"att_main"}
        assert "third" not in reads.schemas()


def _sqlite_ds(tmp: Path) -> DatasourceConfig:
    db_path = str(tmp / "live.db")
    with transaction(db_path) as conn:
        conn.executescript(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT);"
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id));"
        )
    return DatasourceConfig(name="ds", type="sqlite", database=db_path)


def _drops_relationship_to(entry: ToDeleteEntry, target: str) -> bool:
    if isinstance(entry, WholeDatasetDelete):
        return False
    return any(edge.to == target for edge in entry.remove.relationship_edges)


class TestScopedIngest:
    async def test_a_relationship_to_an_out_of_scope_dataset_survives(self, tmp_path: Path) -> None:
        ds = _sqlite_ds(tmp_path)
        async with _engine(ds, tmp_path) as engine:
            await engine.ingest_idempotent(ds)
            orders = await engine.storage.get_dataset("orders", data_source="ds")
            assert orders is not None
            assert [r.to for r in orders.relationships] == ["customers"]
            result = await engine.ingest_idempotent(ds, include_tables=["orders"])
            stored = await engine.storage.get_dataset("orders", data_source="ds")
        assert not [e for e in result.to_delete if _drops_relationship_to(e, "customers")], result.to_delete
        assert stored is not None
        assert [r.to for r in stored.relationships] == ["customers"]

    async def test_an_unregistered_empty_datasource_ingests(self, tmp_path: Path) -> None:
        db_path = str(tmp_path / "empty.db")
        with transaction(db_path):
            pass
        ds = DatasourceConfig(name="ds", type="sqlite", database=db_path)
        engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "store")))
        try:
            result = await engine.ingest_idempotent(ds)
        finally:
            await engine.aclose()
            engine.close()
            engine_factory.invalidate_engine(ds)
        assert result.to_delete == []
