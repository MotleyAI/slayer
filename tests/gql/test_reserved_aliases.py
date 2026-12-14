"""The translator orders by member text and uses its column aliases only as result keys, so a member named like an
alias is read as POST /query reads it."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import gql, serving


def _serving(tmp_path: Path, *, rows: list[tuple[int, int, int]]) -> TestClient:
    """Dataset ``t`` with the fields ``id``, ``_d1`` and ``_m0`` and the saved metric ``total`` (``sum(_m0)``)."""
    db = tmp_path / "a.db"
    with transaction(str(db)) as con:
        con.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, _d1 INTEGER, _m0 INTEGER)")
        con.executemany("INSERT INTO t VALUES (?, ?, ?)", rows)
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="ds", type="sqlite", database=str(db)))
        await storage.save_dataset(SlayerDataset(name="t", sql_table="t", data_source="ds", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="_d1", datatype=DataType.INTEGER),
            DatasetField(name="_m0", datatype=DataType.INTEGER)],
            metrics=[DatasetMetric(name="total", expression="sum(_m0)")]))

    asyncio.run(save())
    return serving(create_app(storage=storage))


@pytest.fixture
def named_like_aliases(tmp_path: Path) -> TestClient:
    return _serving(tmp_path, rows=[(1, 30, 7), (2, 20, 5), (3, 10, 6)])


def _rows(response: Any) -> list[dict[str, Any]]:
    assert response.status_code == 200, response.text
    body = response.json()
    assert "errors" not in body, body
    assert "extensions" not in body, body
    return body["data"]["ds"]["t"]


def test_a_field_named_like_an_old_alias(named_like_aliases: TestClient) -> None:
    for direction, ids in (("DESC", [3, 2, 1]), ("ASC", [1, 2, 3])):
        rows = _rows(gql(named_like_aliases, "{ ds { t(orderBy: [{id: %s}]) { _d1 id } } }" % direction))
        assert [r["id"] for r in rows] == ids, direction


def test_a_field_named_like_an_old_metric_alias(named_like_aliases: TestClient) -> None:
    client = named_like_aliases
    ordered = _rows(gql(client, "{ ds { t(orderBy: [{total: DESC}]) { _d1 total } } }"))
    rest = client.post("/query", json={"population": "t", "dimensions": ["t._d1"], "metrics": ["t.total"],
                                       "order": [{"column": "t.total", "direction": "desc"}]})
    assert rest.status_code == 200, rest.text
    assert [(r["_d1"], int(r["total"])) for r in ordered] == [
        (r["t._d1"], int(r["t.total"])) for r in rest.json()["data"]]
    filtered = _rows(gql(client, "{ ds { t(where: {_m0: {gt: 5}}, orderBy: [{id: ASC}]) { id total } } }"))
    rest = client.post("/query", json={"population": "t", "dimensions": ["t.id"], "metrics": ["t.total"],
                                       "filter": ["t._m0 > 5"], "order": [{"column": "t.id", "direction": "asc"}]})
    assert rest.status_code == 200, rest.text
    assert [(r["id"], int(r["total"])) for r in filtered] == [
        (r["t.id"], int(r["t.total"])) for r in rest.json()["data"]]


def test_a_tie_breaker_named_like_a_field(tmp_path: Path) -> None:
    client = _serving(tmp_path, rows=[(3, 10, 1), (2, 10, 1), (1, 30, 1)])
    rows = _rows(gql(client, "{ ds { t(orderBy: [{_d1: ASC}]) { _d1 id } } }"))
    assert [r["id"] for r in rows] == [2, 3, 1]
