"""One JSON-typed result column on a live database: an object, JSON null and SQL NULL (spec: results/value-encoding)."""

from __future__ import annotations

import asyncio
import json
from typing import Any

from slayer.core.format import JsonText
from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient


def _rows(ds: DatasourceConfig, sql: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """``sql``'s rows through ``execute`` and through ``execute_sync``."""
    client = SlayerSQLClient(ds)

    async def run() -> list[dict[str, Any]]:
        try:
            return (await client.execute(sql)).rows
        finally:
            await client.aclose()

    try:
        return asyncio.run(run()), client.execute_sync(sql).rows
    finally:
        client.close()


def _check_row(row: dict[str, Any], *, json_null: bool, sql_null: bool) -> None:
    assert isinstance(row["o"], JsonText), (type(row["o"]), row["o"])
    assert json.loads(row["o"]) == {"a": 1}
    if json_null:
        assert isinstance(row["jn"], JsonText), (type(row["jn"]), row["jn"])
        assert row["jn"] == "null"
    if sql_null:
        assert row["sn"] is None


def check_json_cells(ds: DatasourceConfig, sql: str, *, json_null: bool = True, sql_null: bool = True) -> None:
    """``sql`` selects ``o`` (the object ``{"a": 1}``), ``jn`` (JSON null; when ``json_null``) and ``sn`` (SQL NULL;
    when ``sql_null``), each of the database's JSON type; ``execute`` and ``execute_sync`` agree."""
    async_rows, sync_rows = _rows(ds, sql)
    assert sync_rows == async_rows
    for rows in (async_rows, sync_rows):
        (row,) = rows
        _check_row(row, json_null=json_null, sql_null=sql_null)
