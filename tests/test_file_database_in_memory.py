"""A duckdb or sqlite datasource with no database named is in memory (spec: database/execution)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import DBAPIError

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from tests._engine_helpers import disposable_engine

_FILE_TYPES = ["duckdb", "sqlite"]


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.mark.parametrize("ds_type", _FILE_TYPES)
def test_no_database_named_is_in_memory(ds_type: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    ds = DatasourceConfig(name="unnamed", type=ds_type)
    assert ds.get_connection_string() == f"{ds_type}:///:memory:"
    client = SlayerSQLClient(ds)
    try:
        # One SELECT only: the client rolls a DuckDB statement that creates anything back.
        assert client.execute_sync("SELECT 1 AS x").rows == [{"x": 1}]
    finally:
        client.close()
        engine_factory.reset_cache()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("ds_type", _FILE_TYPES)
def test_no_database_named_is_the_memory_database(ds_type: str) -> None:
    unnamed = DatasourceConfig(name="d", type=ds_type)
    named = DatasourceConfig(name="d", type=ds_type, database=":memory:")
    assert unnamed.get_connection_string() == named.get_connection_string()
    assert engine_factory.client_cache_key(unnamed) == engine_factory.client_cache_key(named)


@pytest.mark.parametrize("database", [None, ":memory:"], ids=["unnamed", "memory"])
@pytest.mark.parametrize("ds_type", _FILE_TYPES)
def test_each_in_memory_datasource_has_its_own_database(ds_type: str, database: str | None) -> None:
    first = engine_factory.get_engine(DatasourceConfig(name="first", type=ds_type, database=database))
    second = engine_factory.get_engine(DatasourceConfig(name="second", type=ds_type, database=database))
    with first.begin() as conn:
        conn.execute(sa.text("CREATE TABLE only_first AS SELECT 1 AS x"))
    read = sa.text("SELECT x FROM only_first")
    with second.connect() as conn:
        with pytest.raises(DBAPIError):
            conn.execute(read)


@pytest.mark.parametrize("ds_type", _FILE_TYPES)
def test_a_named_database_is_unchanged(ds_type: str, tmp_path: Path) -> None:
    path = tmp_path / "data.db"
    with disposable_engine(f"{ds_type}:///{path}") as seeding, seeding.begin() as conn:
        conn.execute(sa.text("CREATE TABLE only_here AS SELECT 7 AS x"))
    ds = DatasourceConfig(name="named", type=ds_type, database=str(path))
    assert ds.get_connection_string() == f"{ds_type}:///{path}"
    client = SlayerSQLClient(ds)
    try:
        assert client.execute_sync("SELECT x FROM only_here").rows == [{"x": 7}]
    finally:
        client.close()
        engine_factory.reset_cache()
