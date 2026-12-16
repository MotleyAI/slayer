"""Catalog rows load into the wire catalog's DuckDB as built statements, their values bound as parameters."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

import slayer.facade.catalog_sql as catalog_sql
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from tests.facade._served_catalog import ServedCatalog, served

DS = "ds"
#: Column → its description: text that would break a statement it was spelled into.
DESCRIPTIONS = {"MixedCase": "it's", "marks": "a ? b", "n": "''"}
ODD = SlayerDataset(name="odd", sql_table="odd", data_source=DS, fields=[
    DatasetField(name="MixedCase", datatype=DataType.STRING, description=DESCRIPTIONS["MixedCase"]),
    DatasetField(name="marks", datatype=DataType.STRING, description=DESCRIPTIONS["marks"]),
    DatasetField(name="n", datatype=DataType.INTEGER, description=DESCRIPTIONS["n"]),
])


class _Recording:
    """A DuckDB connection that records every statement it runs."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, sink: list[str]) -> None:
        self._conn = conn
        self._sink = sink

    def execute(self, sql: str, *args: Any) -> Any:
        self._sink.append(sql)
        return self._conn.execute(sql, *args)

    def executemany(self, sql: str, *args: Any) -> Any:
        self._sink.append(sql)
        return self._conn.executemany(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


@pytest.fixture(scope="module")
def loaded(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[ServedCatalog, list[str]]]:
    """One load for the module: the catalog's DuckDB is built once per stored graph."""
    seen: list[str] = []
    real = duckdb.connect
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(catalog_sql.duckdb, "connect", lambda *a, **k: _Recording(real(*a, **k), seen))
        with served(tmp_path_factory.mktemp("relation_load"), {DS: [ODD]}) as wire:
            yield wire, seen


def test_rows_round_trip(loaded: tuple[ServedCatalog, list[str]]) -> None:
    wire, _ = loaded
    rows = wire.pg("SELECT column_name, description FROM information_schema.columns WHERE table_name = 'odd'")
    assert {r["column_name"]: r["description"] for r in rows} == DESCRIPTIONS


def test_values_are_bound_never_spelled(loaded: tuple[ServedCatalog, list[str]]) -> None:
    wire, seen = loaded
    assert wire.pg("SELECT column_name FROM information_schema.columns WHERE table_name = 'odd'")
    inserts = [s for s in seen if s.lstrip().upper().startswith("INSERT")]
    assert inserts
    assert all("?" in s for s in inserts)
    assert not [s for s in inserts if "it''s" in s or "a ? b" in s]
