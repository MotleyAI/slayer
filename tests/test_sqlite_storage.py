"""Tests for SQLite storage."""

import contextlib
import tempfile
import os

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.storage import sqlite_storage
from slayer.storage.sqlite_conn import open_connection
from slayer.storage.sqlite_storage import SQLiteStorage


@pytest.fixture
def storage() -> SQLiteStorage:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = os.path.join(tmpdir, "test.db")
        yield SQLiteStorage(db_path=db_path)


@pytest.fixture
def sample_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="test_dataset",
        source="public.test_table",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="revenue", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )


@pytest.fixture
def sample_datasource() -> DatasourceConfig:
    return DatasourceConfig(
        name="test_ds",
        type="postgres",
        host="localhost",
        port=5432,
        database="testdb",
        username="user",
        password="pass",
    )


class TestSQLiteModelStorage:
    async def test_save_and_get(self, storage: SQLiteStorage, sample_dataset: SlayerDataset) -> None:
        await storage.save_dataset(sample_dataset)
        loaded = await storage.get_dataset("test_dataset")
        assert loaded is not None
        assert loaded.name == "test_dataset"
        assert loaded.source_table() == "public.test_table"
        assert len(loaded.fields) == 3

    async def test_list_models(self, storage: SQLiteStorage, sample_dataset: SlayerDataset) -> None:
        assert await storage.list_datasets() == []
        await storage.save_dataset(sample_dataset)
        assert await storage.list_datasets() == ["test_dataset"]

    async def test_delete_model(self, storage: SQLiteStorage, sample_dataset: SlayerDataset) -> None:
        await storage.save_dataset(sample_dataset)
        assert await storage.delete_dataset("test_dataset") is True
        assert await storage.get_dataset("test_dataset") is None
        assert await storage.delete_dataset("nonexistent") is False

    async def test_update_model(self, storage: SQLiteStorage, sample_dataset: SlayerDataset) -> None:
        await storage.save_dataset(sample_dataset)
        sample_dataset.description = "Updated"
        await storage.save_dataset(sample_dataset)
        loaded = await storage.get_dataset("test_dataset")
        assert loaded.description == "Updated"


class TestSQLiteDatasourceStorage:
    async def test_save_and_get(self, storage: SQLiteStorage, sample_datasource: DatasourceConfig) -> None:
        await storage.save_datasource(sample_datasource)
        loaded = await storage.get_datasource("test_ds")
        assert loaded is not None
        assert loaded.type == "postgres"

    async def test_list_datasources(self, storage: SQLiteStorage, sample_datasource: DatasourceConfig) -> None:
        assert await storage.list_datasources() == []
        await storage.save_datasource(sample_datasource)
        assert await storage.list_datasources() == ["test_ds"]

    async def test_delete_datasource(self, storage: SQLiteStorage, sample_datasource: DatasourceConfig) -> None:
        await storage.save_datasource(sample_datasource)
        assert await storage.delete_datasource("test_ds") is True
        assert await storage.get_datasource("test_ds") is None

    async def test_env_var_reference_kept_on_read(self, storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SQLITE_TEST_HOST", "resolved-host")
        ds = DatasourceConfig(name="env_ds", type="postgres", host="${SQLITE_TEST_HOST}")
        await storage.save_datasource(ds)
        loaded = await storage.get_datasource("env_ds")
        assert loaded is not None
        assert loaded.host == "${SQLITE_TEST_HOST}"


def test_a_folder_read_takes_both_document_tables_in_one_transaction(
        storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    statements: list[str] = []

    @contextlib.contextmanager
    def traced(db_path, **kwargs):
        with open_connection(db_path, **kwargs) as conn:
            conn.set_trace_callback(statements.append)
            yield conn

    monkeypatch.setattr(sqlite_storage, "open_connection", traced)
    storage._read_folder_sync("test_ds")
    assert statements[0] == "BEGIN"
    assert statements[-1] == "COMMIT"
    assert [s.split(" FROM ")[1].split()[0] for s in statements[1:-1]] == [
        "document_revisions", "documents", "semantic_models"]
