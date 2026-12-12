"""One JSON-typed result column on a live database: an object, JSON null and SQL NULL (spec: results/value-encoding)."""

from __future__ import annotations

import asyncio
import json
from typing import Any

from slayer.core.format import JsonText
from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient


def _rows(ds: DatasourceConfig, sql: str) -> list[dict[str, Any]]:
    """``sql``'s rows through ``execute`` and ``execute_sync``; both must agree."""
    client = SlayerSQLClient(ds)

    async def run() -> list[dict[str, Any]]:
        try:
            return (await client.execute(sql)).rows
        finally:
            await client.aclose()

    try:
        rows = asyncio.run(run())
        assert client.execute_sync(sql).rows == rows
    finally:
        client.close()
    return rows


def check_json_cells(ds: DatasourceConfig, sql: str, *, json_null: bool = True, sql_null: bool = True) -> None:
    """``sql`` selects ``o`` (the object ``{"a": 1}``), ``jn`` (JSON null; when ``json_null``) and ``sn`` (SQL NULL;
    when ``sql_null``), each of the database's JSON type."""
    (row,) = _rows(ds, sql)
    assert isinstance(row["o"], JsonText), (type(row["o"]), row["o"])
    assert json.loads(row["o"]) == {"a": 1}
    if json_null:
        assert isinstance(row["jn"], JsonText), (type(row["jn"]), row["jn"])
        assert row["jn"] == "null"
    if sql_null:
        assert row["sn"] is None
