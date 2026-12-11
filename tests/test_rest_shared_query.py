"""POST /query through the shared query function: the zone in the response, database failures, a pinned datasource."""

from __future__ import annotations

import asyncio
import datetime
import logging
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import slayer.api.query_runner as query_runner
from slayer import usage_reporting
from slayer.api.query_runner import QueryInputError, run_query
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import Aggregation, AggregationParam, DatasetField
from slayer.database.errors import (
    AuthenticationRefused,
    ObjectNotFound,
    SessionStatementRefused,
    SqlClientError,
    StatementTimedOut,
    WriteStatementRefused,
    database_failure_kind,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_unreachable, orders_dataset
from tests._usage_reporting_helpers import end_process, quiet_config, show, usage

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
    (StatementTimedOut("statement timeout after 30s: SELECT 1"), "timeout"),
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


def test_a_statement_that_times_out_is_its_own_kind() -> None:
    assert database_failure_kind(StatementTimedOut("cancelled")) == "timeout"


def test_strict_conformance_keeps_the_502_body(tmp_path: Path) -> None:
    with TestClient(create_app(storage=build_unreachable(tmp_path))) as client:
        response = client.post("/query?conformance=ossie-l3", json={"metrics": ["orders.revenue"]})
    assert response.status_code == 502
    assert response.json() == {"detail": {"error": "database_error", "kind": "unavailable"}}


def test_the_openapi_description_lists_502(shop: YAMLStorage) -> None:
    responses = TestClient(create_app(storage=shop)).get("/openapi.json").json()["paths"]["/query"]["post"]["responses"]
    assert "502" in responses


def test_a_refused_request_body_is_a_typed_error_with_its_status(shop: YAMLStorage) -> None:
    assert issubclass(QueryInputError, SlayerError)
    response = TestClient(create_app(storage=shop)).post("/query", json={**_REVENUE, "refine": {"limit": 1}})
    assert response.status_code == 400
    assert response.json()["detail"] == "'refine' requires 'name' (a saved query-backed dataset)."


_T0 = datetime.datetime(2026, 5, 4, 12, 0, tzinfo=datetime.timezone.utc)


def test_a_rest_database_failure_is_counted_by_its_class(tmp_path: Path, usage_reporting_env) -> None:
    quiet_config(last_sent=_T0)
    usage_reporting_env.set_now(_T0)
    usage_reporting.start()
    with TestClient(create_app(storage=build_unreachable(tmp_path))) as client:
        assert client.post("/query", json=_REVENUE).status_code == 502
    end_process()
    assert usage(show(), "rest:/query") == {"ok": 0, "errors": {"db_error": 1}}
