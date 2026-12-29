"""A bare ``sql_table`` resolves in the connection's default schema (the BigQuery URL dataset), however many schemas exist."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.exc import OperationalError

from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.live_schema import ingestion
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.schema_drift import (
    DriftSnapshot,
    EditDatasetDelete,
    ToDeleteEntry,
    validate_datasource,
)
from slayer.engine.statement_reads import StatementReads
from slayer.live_schema.schema_scope import (
    SchemaRef,
    default_schema_ref,
    resolve_ingest_scope,
)
from slayer.database.client import DelegatingSqlClient, ObjectListing, ObjectNotFound, SlayerSQLClient
from slayer.sql.dialects import dialect_for_ds_type
from slayer.database import engine_factory
from slayer.sql.dialects.reflection import (
    NameEquality,
    ReflectedColumn,
    ReflectedForeignKey,
    TableKeys,
    TableLocation,
)
from slayer.database.engine_factory import client_cache_key
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import disposable_engine

pytest.importorskip("sqlalchemy_bigquery")

_URL_DATASET = "ds_a"
_DS = DatasourceConfig(name="bq", type="bigquery", connection_string=f"bigquery://p/{_URL_DATASET}")
_TWO_DATASETS = [_URL_DATASET, "ds_b"]

_Layout = dict[str, dict[str, dict[str, DataType]]]

_ID_NAME = {"id": DataType.INTEGER, "name": DataType.STRING}
_WITH_SKILLS = {**_ID_NAME, "skills": DataType.STRING}


class _Inspector:
    """The ``sqlalchemy-bigquery`` shape: no ``default_schema_name``; ``None`` schemas = listing fails."""

    def __init__(self, schemas: list[str] | None) -> None:
        self.default_schema_name = None
        self._schemas = schemas

    def get_schema_names(self) -> list[str]:
        if self._schemas is None:
            raise RuntimeError("schema listing failed")
        return list(self._schemas)


class _LayoutClient(DelegatingSqlClient):
    """Serves ``layout`` (dataset → table → columns) as the live project; no dataset means the URL one, as in the driver."""

    def __init__(self, connection: Any, layout: _Layout, *, schemas: list[str] | None) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=_DS))
        self._connection = connection
        self._layout = layout
        self._inspector = _Inspector(schemas)

    def _tables(self, schema: str | None) -> dict[str, dict[str, DataType]]:
        return self._layout.get(schema or _URL_DATASET, {})

    async def ping(self) -> None:
        return None

    async def list_schemas(self) -> list[str]:
        return self._inspector.get_schema_names()

    async def default_schema(self) -> str | None:
        return dialect_for_ds_type(_DS.type).reflect_default_schema(connection=self._connection, inspector=self._inspector)

    async def current_catalog(self) -> str | None:
        return None

    async def name_equality(self) -> NameEquality:
        return NameEquality()

    async def list_objects(self, schema: str | None) -> ObjectListing:
        return ObjectListing(tables=list(self._tables(schema)))

    async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
        columns = self._tables(location.schema_name).get(location.name)
        if columns is None:
            raise ObjectNotFound(f"table {location.name!r} not found")
        return [ReflectedColumn(name=name, type=type_) for name, type_ in columns.items()]

    async def reflect_table_keys(self, location: TableLocation) -> TableKeys:
        return TableKeys()

    async def table_comment(self, location: TableLocation) -> str | None:
        return None

    async def schema_description(self, schema: str | None, configured_schema: str | None) -> str | None:
        return None


@pytest.fixture
def bq_connection() -> Iterator[MagicMock]:
    """Offline BigQuery connection on the URL dataset; any SQL it would run fails."""
    with disposable_engine(f"bigquery://p/{_URL_DATASET}?user_supplied_client=true") as engine:
        conn = MagicMock(dialect=engine.dialect)
        conn.exec_driver_sql.side_effect = RuntimeError("offline")
        conn.execute.side_effect = RuntimeError("offline")
        yield conn


def _dataset(name: str, *, sql_table: str, fields: dict[str, DataType]) -> SlayerDataset:
    return SlayerDataset(
        name=name,
        data_source=_DS.name,
        source=sql_table,
        fields=[DatasetField(name=c, datatype=t) for c, t in fields.items()],
    )


def _live(connection: Any, layout: _Layout, *, schemas: list[str] | None) -> _LayoutClient:
    return _LayoutClient(connection, layout, schemas=schemas)


def _verdicts(entries: list[ToDeleteEntry]) -> list[tuple[str, str, list[str]]]:
    return sorted(
        (type(e).__name__, e.dataset_name, list(e.remove.fields) if isinstance(e, EditDatasetDelete) else [])
        for e in entries
    )


def _name(ref: SchemaRef) -> str | None:
    return ref.location.name if ref.location is not None else None


class TestScope:
    async def test_all_schemas_marks_the_url_dataset_default(self, bq_connection: MagicMock) -> None:
        scope = await resolve_ingest_scope(
            client=_live(bq_connection, {}, schemas=_TWO_DATASETS),
            requested=None, all_schemas=True, datasource_schema=None,
        )
        assert {(_name(r), r.is_default) for r in scope.schemas} == {(_URL_DATASET, True), ("ds_b", False)}

    async def test_default_scope_is_the_url_dataset(self, bq_connection: MagicMock) -> None:
        scope = await resolve_ingest_scope(
            client=_live(bq_connection, {}, schemas=_TWO_DATASETS),
            requested=None, all_schemas=False, datasource_schema=None,
        )
        assert [(_name(r), r.is_default) for r in scope.schemas] == [(_URL_DATASET, True)]
        assert scope.other_schemas == ["ds_b"]

    async def test_default_schema_ref_is_the_url_dataset(self, bq_connection: MagicMock) -> None:
        ref = await default_schema_ref(_live(bq_connection, {}, schemas=_TWO_DATASETS))
        assert (_name(ref), ref.is_default) == (_URL_DATASET, True)


@pytest.mark.parametrize("snapshot", [False, True], ids=["validate_datasets", "snapshot"])
class TestValidateModels:
    async def _validate(self, datasets: list[SlayerDataset], *, client: _LayoutClient, snapshot: bool) -> list[ToDeleteEntry]:
        return await validate_datasource(
            datasource=_DS, datasets=datasets, client=client,
            snapshot=DriftSnapshot(created_at=0.0) if snapshot else None,
        )

    async def test_a_bare_model_in_the_url_dataset_survives_a_second_dataset(
        self, bq_connection: MagicMock, snapshot: bool,
    ) -> None:
        layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {"other": _ID_NAME}}
        models = [
            _dataset("contractors", sql_table="contractors", fields=_ID_NAME),
            _dataset("gone", sql_table="gone", fields=_ID_NAME),
        ]
        entries = await self._validate(
            models, client=_live(bq_connection, layout, schemas=_TWO_DATASETS), snapshot=snapshot,
        )
        assert _verdicts(entries) == [("WholeDatasetDelete", "gone", [])]

    async def test_column_drift_on_a_bare_model_is_an_edit(self, bq_connection: MagicMock, snapshot: bool) -> None:
        layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {}}
        entries = await self._validate(
            [_dataset("contractors", sql_table="contractors", fields=_WITH_SKILLS)],
            client=_live(bq_connection, layout, schemas=_TWO_DATASETS), snapshot=snapshot,
        )
        assert _verdicts(entries) == [("EditDatasetDelete", "contractors", ["skills"])]

    async def test_a_bare_name_never_resolves_to_another_dataset(
        self, bq_connection: MagicMock, snapshot: bool,
    ) -> None:
        layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {"orphans": _ID_NAME}}
        models = [
            _dataset("contractors", sql_table="contractors", fields=_ID_NAME),
            _dataset("orphans", sql_table="orphans", fields=_ID_NAME),
        ]
        entries = await self._validate(
            models, client=_live(bq_connection, layout, schemas=_TWO_DATASETS), snapshot=snapshot,
        )
        assert _verdicts(entries) == [("WholeDatasetDelete", "orphans", [])]

    async def test_a_same_named_table_elsewhere_does_not_shadow_the_default(
        self, bq_connection: MagicMock, snapshot: bool,
    ) -> None:
        layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {"contractors": _WITH_SKILLS}}
        models = [
            _dataset("contractors", sql_table="contractors", fields=_WITH_SKILLS),
            _dataset("b_contractors", sql_table="ds_b.contractors", fields=_WITH_SKILLS),
        ]
        entries = await self._validate(
            models, client=_live(bq_connection, layout, schemas=_TWO_DATASETS), snapshot=snapshot,
        )
        assert _verdicts(entries) == [("EditDatasetDelete", "contractors", ["skills"])]


@pytest.fixture
async def query_engine(tmp_path: Path) -> AsyncIterator[SlayerQueryEngine]:
    storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
    await storage.save_datasource(_DS)
    engine = SlayerQueryEngine(storage=storage)
    try:
        yield engine
    finally:
        await engine.aclose()


_UNRELATED = OperationalError("SELECT 1", {}, Exception("quota exceeded"))


@pytest.mark.parametrize("schemas", [_TWO_DATASETS, None], ids=["listed", "schema_list_unreadable"])
class TestQueryTimeAttribution:
    """``schema_list_unreadable`` resolves through the enumeration-failure fallback."""

    async def test_an_unchanged_bare_model_lets_the_original_error_propagate(
        self, bq_connection: MagicMock, query_engine: SlayerQueryEngine, schemas: list[str] | None,
    ) -> None:
        await query_engine.storage.save_dataset(_dataset("contractors", sql_table="contractors", fields=_ID_NAME))
        layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {"other": _ID_NAME}}
        query_engine._sql_clients[client_cache_key(_DS)] = _live(bq_connection, layout, schemas=schemas)
        await query_engine._maybe_raise_schema_drift(
            err=_UNRELATED, datasource=_DS, read_set={"contractors"},
            reads=StatementReads(fields={("contractors", "id"), ("contractors", "name")}),
        )

    async def test_a_dropped_column_on_a_bare_model_is_attributed(
        self, bq_connection: MagicMock, query_engine: SlayerQueryEngine, schemas: list[str] | None,
    ) -> None:
        await query_engine.storage.save_dataset(_dataset("contractors", sql_table="contractors", fields=_WITH_SKILLS))
        layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {"other": _ID_NAME}}
        reads = StatementReads(fields={("contractors", "skills")})
        query_engine._sql_clients[client_cache_key(_DS)] = _live(bq_connection, layout, schemas=schemas)
        with pytest.raises(SchemaDriftError) as exc:
            await query_engine._maybe_raise_schema_drift(
                err=_UNRELATED, datasource=_DS, read_set={"contractors"}, reads=reads,
            )
        assert _verdicts(exc.value.to_delete) == [("EditDatasetDelete", "contractors", ["skills"])]


async def test_reingest_with_the_url_dataset_heals_a_bare_model(bq_connection: MagicMock, tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
    await storage.save_datasource(_DS)
    await storage.save_dataset(_dataset("contractors", sql_table="contractors", fields=_ID_NAME))
    fresh = _dataset("contractors", sql_table=f"{_URL_DATASET}.contractors", fields=_ID_NAME)
    layout = {_URL_DATASET: {"contractors": _ID_NAME}, "ds_b": {"other": _ID_NAME}}
    with patch.object(
        ingestion, "ingest_datasource_report_async", return_value=ingestion.IngestionScanReport(datasets=[fresh]),
    ):
        result = await ingestion.ingest_datasource_idempotent(
            datasource=_DS, storage=storage, client=_live(bq_connection, layout, schemas=_TWO_DATASETS),
            schema=_URL_DATASET,
        )
    stored = await storage.get_dataset("contractors", data_source=_DS.name)
    assert stored is not None
    assert stored.source_table() == "contractors"
    assert result.skipped == []


async def test_a_same_dataset_foreign_key_becomes_a_join(bq_connection: MagicMock) -> None:
    keys = {
        "orders": TableKeys(
            primary_key=["id"],
            foreign_keys=[ReflectedForeignKey(
                columns=["customer_id"], referred_schema=_URL_DATASET,
                referred_table="customers", referred_columns=["id"],
            )],
        ),
        "customers": TableKeys(primary_key=["id"]),
    }
    columns = {"orders": ["id", "customer_id"], "customers": ["id"]}

    async def reflect_columns(**kw: Any) -> list[ReflectedColumn]:
        return [ReflectedColumn(name=n, type=DataType.INTEGER) for n in columns[kw["table_name"]]]

    with patch.object(ingestion, "reflect_table_keys", side_effect=lambda **kw: keys[kw["table_name"]]), \
            patch.object(ingestion, "reflect_columns", side_effect=reflect_columns):
        joins = await ingestion._generate_relationships(
            client=_live(bq_connection, {}, schemas=_TWO_DATASETS), source_table="orders", schema=None,
            table_set={"orders", "customers"},
        )
    assert [j.to for j in joins] == ["customers"]


async def test_the_client_reads_the_url_dataset_without_building_an_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    def _no_engine(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("an engine was built to resolve the default schema")

    monkeypatch.setattr(engine_factory, "get_engine", _no_engine)
    monkeypatch.setattr("slayer.database.client.create_async_engine", _no_engine)
    client = SlayerSQLClient(datasource=_DS)
    try:
        assert await client.default_schema() == _URL_DATASET
    finally:
        client.close()
