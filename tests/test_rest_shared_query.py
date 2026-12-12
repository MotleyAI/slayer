"""POST /query through the shared query function: the zone in the response, database failures, a pinned datasource."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import slayer.api.query_runner as query_runner
from slayer.api.query_runner import run_query
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, AggregationParam, DatasetField
from slayer.database.errors import (
    AuthenticationRefused,
    ObjectNotFound,
    SessionStatementRefused,
    SqlClientError,
    WriteStatementRefused,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_unreachable, orders_dataset

_REVENUE = {"population": "orders", "metrics": ["orders.revenue"]}


@pytest.fixture
def shop(tmp_path: Path) -> YAMLStorage:
    return build_shop(tmp_path)


def test_rest_response_carries_the_zone(shop: YAMLStorage) -> None:
    client = TestClient(create_app(storage=shop))
    zoned = client.post("/query", json={**_REVENUE, "time_zone": "America/New_York"})
    plain = client.post("/query", json=_REVENUE)
    assert (zoned.status_code, zoned.json()["time_zone"]) == (200, "America/New_York")
    assert (plain.status_code, plain.json()["time_zone"]) == (200, None)


def test_unreachable_database_is_a_typed_502(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    with TestClient(create_app(storage=build_unreachable(tmp_path))) as client, caplog.at_level(logging.ERROR):
        response = client.post("/query", json=_REVENUE)
    assert response.status_code == 502
    assert response.json() == {"detail": {"error": "database_error", "kind": "unavailable"}}
    assert not any(secret in response.text for secret in ("127.0.0.1", "secret-pw", "SELECT"))
    assert caplog.records


def test_a_statement_the_database_rejects_is_query_failed(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    overflow = DatasetField(name="broken", datatype=DataType.STRING, expression="abs(-9223372036854775807 - 1)")
    fields = [*orders_dataset().fields, overflow]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    with TestClient(create_app(storage=storage)) as client:
        response = client.post("/query", json={"population": "orders", "dimensions": ["orders.broken"]})
    assert response.status_code == 502
    assert response.json() == {"detail": {"error": "database_error", "kind": "query_failed"}}


@pytest.mark.parametrize(("failure", "kind"), [
    (AuthenticationRefused("bad password for secret-pw"), "authentication"),
    (WriteStatementRefused("DROP TABLE orders"), "refused"),
    (SessionStatementRefused("SET search_path"), "refused"),
    (ObjectNotFound("no table orders"), "not_found"),
])
def test_a_database_failure_names_its_kind(
    shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch, failure: SqlClientError, kind: str,
) -> None:
    async def fail(**_kwargs: object) -> object:
        raise failure

    monkeypatch.setattr(query_runner, "_execute", fail)
    with TestClient(create_app(storage=shop)) as client:
        response = client.post("/query", json=_REVENUE)
    assert response.status_code == 502
    assert response.json() == {"detail": {"error": "database_error", "kind": kind}}
    assert str(failure) not in response.text


def test_a_built_in_with_set_parameters_is_type_checked(shop: YAMLStorage) -> None:
    weighted = Aggregation(name="weighted_avg", params=[AggregationParam(name="weight", sql="amount")])
    asyncio.run(shop.save_dataset(orders_dataset().model_copy(update={"aggregations": [weighted]})))
    with TestClient(create_app(storage=shop)) as client:
        text = client.post("/query", json={"population": "orders", "metrics": ["weighted_avg(orders.status)"]})
        number = client.post("/query", json={"population": "orders", "metrics": ["weighted_avg(orders.customer_id)"]})
    assert text.status_code == 400
    assert text.json()["detail"].startswith("AggregationNotAllowedError:")
    assert "not applicable to String field 'status'" in text.json()["detail"]
    assert number.status_code == 200


def test_the_shared_function_pins_a_datasource(tmp_path: Path) -> None:
    storage = build_shop(tmp_path, extra_datasource="other")
    engine = SlayerQueryEngine(storage=storage)
    body = {"population": "orders", "metrics": ["count(orders.*)"]}
    shop_rows = asyncio.run(run_query(engine=engine, body=body, data_source="shop")).result.data
    other_rows = asyncio.run(run_query(engine=engine, body=body, data_source="other")).result.data
    assert (shop_rows, other_rows) == ([{"orders._count": 5}], [{"orders._count": 2}])


def test_rest_without_a_datasource_still_refuses_the_ambiguous_name(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path, extra_datasource="other")))
    response = client.post("/query", json={"population": "orders", "metrics": ["count(orders.*)"]})
    assert response.status_code == 400
    assert "multiple datasources" in response.json()["detail"]
