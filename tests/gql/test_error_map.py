"""The one error map: codes in a fixed order, REST's text in GraphQL terms, engine text kept in the log, warnings by
GraphQL path, capped validation errors, the media type chosen by Accept, and one refusal exit."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import slayer.api.query_runner as query_runner
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.errors import MissingDriverError
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.database.errors import StatementTimedOut
from slayer.graphql.catalog import SchemaMeta
from slayer.graphql.translate import in_graphql_terms
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import GRAPHQL_RESPONSE, build_shop, gql, orders_dataset, serving
from tests._otel_helpers import OtelCapture

_INTERNAL_NAMES = ("__slayer_",)


def _save_orders(
    storage: YAMLStorage, *, fields: tuple[DatasetField, ...] = (), metrics: tuple[DatasetMetric, ...] = (),
) -> None:
    dataset = orders_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={
        "fields": [*dataset.fields, *fields], "metrics": [*dataset.metrics, *metrics]})))


def _raising(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """Make the shared query function raise ``error`` for every query."""
    async def fail(**_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr(query_runner, "_execute", fail)


def _field_error(response: Any) -> dict[str, Any]:
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["data"] == {"shop": {"orders": None}}
    [error] = body["errors"]
    assert error["path"] == ["shop", "orders"]
    return error


def test_one_field_fails_one_succeeds_with_rest_text(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, metrics=(DatasetMetric(name="running", expression="cumsum(revenue)"),))
    client = serving(create_app(storage=storage))
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.status"],
                                       "metrics": ["orders.running"]})
    assert rest.status_code == 400, rest.text
    response = gql(client, "{ shop { orders { status } r: orders { status running } } }")
    assert response.status_code == 200, response.text
    body = response.json()
    assert len(body["data"]["shop"]["orders"]) == 3
    assert body["data"]["shop"]["r"] is None
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", "r"])
    assert error["message"].startswith("shop.r: TimeAxisError: ")
    assert rest.json()["detail"] in error["message"]
    assert not any(name in response.text for name in _INTERNAL_NAMES)


def test_schema_drift(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ shop { orders(limit: 1) { status } } }").status_code == 200
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("ALTER TABLE orders DROP COLUMN status")
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.status"]})
    assert rest.status_code == 422, rest.text
    error = _field_error(gql(client, "{ shop { orders { status } } }"))
    assert error["extensions"] == {"code": "SCHEMA_DRIFT", "datasets": rest.json()["detail"]["datasets"]}
    assert error["message"].startswith("shop.orders: SchemaDriftError: ")
    assert "SELECT" not in error["message"]


def test_an_execution_result_without_data(
    shop: YAMLStorage, otel_env: OtelCapture, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(self: SchemaMeta, **_kwargs: Any) -> Any:
        raise RuntimeError("meta is broken")

    monkeypatch.setattr(SchemaMeta, "model_dump", broken)
    response = gql(serving(create_app(storage=shop)), "{ _meta { skipped { member } } shop { orders { id } } }")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["data"] is None
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INTERNAL"]
    assert "meta is broken" not in response.text
    assert otel_env.attributes("slayer.request")["error.type"] == "INTERNAL"


def test_a_failed_root_field_keeps_its_warnings(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    original = query_runner._execute

    async def without_columns(**kwargs: Any) -> Any:
        run = await original(**kwargs)
        run.result.data = [{}]
        return run

    monkeypatch.setattr(query_runner, "_execute", without_columns)
    response = gql(client, "{ shop { orders { id customers { aggregate { count } } } } }")
    error = _field_error(response)
    assert error["extensions"]["code"] == "INTERNAL"
    [warning] = response.json()["extensions"]["warnings"]["shop.orders"]
    assert warning["kind"] == "associated"


def test_validation_errors_are_capped(client: TestClient) -> None:
    unknown = gql(client, "{ shop { orders { " + " ".join(f"f{i}" for i in range(30)) + " } } }")
    aliased = gql(client, "{ shop { orders { " + " ".join(
        f"x: {'id' if i % 2 else 'status'}" for i in range(20)) + " } } }", accept=GRAPHQL_RESPONSE)
    for response in (unknown, aliased):
        assert response.status_code == 400, response.text
        errors = response.json()["errors"]
        assert 1 <= len(errors) <= 10
        assert all(len(e.get("locations", [])) <= 5 for e in errors)
    assert len(unknown.json()["errors"]) == 10


def test_engine_text_stays_in_the_log(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    _raising(monkeypatch, RuntimeError("SELECT secret"))
    with caplog.at_level(logging.WARNING, logger="slayer.graphql.errors"):
        response = gql(client, "{ shop { orders { id } } }")
    found = _field_error(response)
    assert found["extensions"]["code"] == "INTERNAL"
    assert "SELECT secret" not in response.text
    assert any("SELECT secret" in r.getMessage() or (r.exc_info and "SELECT secret" in str(r.exc_info[1]))
               for r in caplog.records)


def test_a_plain_value_error(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    _raising(monkeypatch, ValueError("no such thing as x"))
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"]})
    assert rest.status_code == 400
    assert "no such thing as x" in rest.json()["detail"]
    found = _field_error(gql(client, "{ shop { orders { id } } }"))
    assert found["extensions"]["code"] == "BAD_QUERY"
    assert found["message"].startswith("shop.orders: ValueError: ")
    assert "no such thing as x" in found["message"]


def _nested_where(depth: int) -> str:
    """A ``where`` alternating ``and`` and ``or`` ``depth`` times, two entries at each level, so nothing folds."""
    where = "{id: {gt: 0}}"
    for level in range(depth):
        where = f"{{{'and' if level % 2 else 'or'}: [{{id: {{gt: {level}}}}}, {where}]}}"
    return where


def test_a_where_nested_too_deeply_explains_itself(client: TestClient) -> None:
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"],
                                       "filter": ["(" * 40 + "orders.id > 0" + ")" * 40]})
    assert rest.status_code == 400, rest.text
    assert "nest more than" in rest.json()["detail"]
    error = _field_error(gql(client, "{ shop { orders(where: %s) { id } } }" % _nested_where(80)))
    assert error["extensions"]["code"] == "BAD_QUERY"
    assert "nest more than" in error["message"]
    assert "server log" not in error["message"]
    assert "__slayer_" not in error["message"]


def test_a_statement_that_times_out(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    _raising(monkeypatch, StatementTimedOut("statement timeout after 30s: SELECT secret"))
    error = _field_error(gql(client, "{ shop { orders { id } } }"))
    assert error["extensions"] == {"code": "DATABASE_ERROR", "kind": "timeout"}
    assert "SELECT secret" not in error["message"]


def test_a_text_or_boolean_value_the_type_cannot_represent(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    db = tmp_path / "leak.db"
    with transaction(str(db)) as con:
        con.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, secret TEXT, flag TEXT)")
        con.execute("INSERT INTO t VALUES (1, X'53454352455431', 'SSN-123-45-6789')")
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="ds", type="sqlite", database=str(db)))
        await storage.save_dataset(SlayerDataset(name="t", sql_table="t", data_source="ds", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="secret", datatype=DataType.STRING),
            DatasetField(name="flag", datatype=DataType.BOOLEAN)]))

    asyncio.run(save())
    with caplog.at_level(logging.DEBUG):
        response = gql(serving(create_app(storage=storage)), "{ ds { t { id secret flag } } }")
    body = response.json()
    assert body["data"] == {"ds": {"t": [{"id": 1, "secret": None, "flag": None}]}}
    assert sorted((e["extensions"]["code"], e["path"][-1]) for e in body["errors"]) == [
        ("INTERNAL", "flag"), ("INTERNAL", "secret")]
    logged = [r.getMessage() for r in caplog.records]
    assert any("secret" in m for m in logged)
    for leaked in ("SECRET1", "SSN-123-45-6789"):
        assert leaked not in response.text
        assert leaked not in caplog.text


def test_a_server_configuration_error_is_internal(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    _raising(monkeypatch, MissingDriverError(datasource_name="shop", ds_type="sqlite", missing="driver-x",
                                             hint="install driver-x", detail="not found"))
    response = gql(client, "{ shop { orders { id } } }")
    error = _field_error(response)
    assert error == {**error, "message": "Internal error.", "extensions": {"code": "INTERNAL"}}
    assert "driver-x" not in response.text


def test_a_malformed_time_operand_explains_itself(client: TestClient) -> None:
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"],
                                       "filter": ["orders.ordered_at = '2025-13-45'"]})
    assert rest.status_code == 400, rest.text
    error = _field_error(gql(client, '{ shop { orders(where: {ordered_at: {value: {eq: "2025-13-45"}}}) { id } } }'))
    assert error["extensions"]["code"] == "BAD_QUERY"
    assert error["message"] == f"shop.orders: {rest.json()['detail']}"
    assert "TimeLiteralError" in error["message"]
    assert "'2025-13-45' is not a time point" in error["message"]
    assert "ordered_at" in error["message"]
    assert "__slayer_w" not in error["message"]


def test_warnings_name_graphql_fields(client: TestClient) -> None:
    response = gql(client, "{ shop { orders { id customers { aggregate { count } } } } }")
    assert response.status_code == 200, response.text
    [warning] = response.json()["extensions"]["warnings"]["shop.orders"]
    assert (warning["kind"], warning["metric"], warning["dimensions"]) == (
        "associated", "customers.aggregate.count", ["id"])
    assert not any(name in response.text for name in _INTERNAL_NAMES)


def test_warnings_name_a_time_bucket_as_graphql_does(client: TestClient) -> None:
    response = gql(client, "{ shop { orders { status ordered_at { month } customers { aggregate { count } } } } }")
    assert response.status_code == 200, response.text
    [warning] = response.json()["extensions"]["warnings"]["shop.orders"]
    assert warning["dimensions"] == ["status", "ordered_at { month }"]


def test_a_longer_name_that_starts_with_a_mapped_name_is_kept() -> None:
    names = {"orders.id": "id", "_d0": "id"}
    assert in_graphql_terms("orders.idle and orders.id, _d0", names=names) == "orders.idle and id, id"


def test_one_error_per_position_one_log_line_per_field(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, fields=(DatasetField(name="ratio", datatype=DataType.FLOAT, expression="status"),))
    client = serving(create_app(storage=storage))
    with caplog.at_level(logging.ERROR, logger="slayer.graphql"):
        response = gql(client, "{ shop { orders(orderBy: [{id: ASC}]) { id ratio } } }")
    body = response.json()
    assert [r["ratio"] for r in body["data"]["shop"]["orders"]] == [None] * 5
    assert [(e["extensions"]["code"], e["path"]) for e in body["errors"]] == [
        ("INTERNAL", ["shop", "orders", i, "ratio"]) for i in range(5)]
    assert not any("paid" in e["message"] for e in body["errors"])
    assert len([r for r in caplog.records if "cannot represent" in r.getMessage()]) == 1


def test_aliases_of_one_field_log_one_line(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, fields=(DatasetField(name="ratio", datatype=DataType.FLOAT, expression="status"),))
    client = serving(create_app(storage=storage))
    with caplog.at_level(logging.ERROR, logger="slayer.graphql"):
        response = gql(client, "{ shop { orders(orderBy: [{id: ASC}]) { id a: ratio b: ratio } } }")
    assert len(response.json()["errors"]) == 10
    assert len([r for r in caplog.records if "cannot represent" in r.getMessage()]) == 1


@pytest.mark.parametrize(("accept", "status", "media_type"), [
    ("application/graphql-response+json;q=0, application/json", 200, "application/json"),
    ("Application/GraphQL-Response+JSON", 400, GRAPHQL_RESPONSE),
    ("application/json;q=0.5, application/graphql-response+json;q=0.9", 400, GRAPHQL_RESPONSE),
    ("application/json, application/graphql-response+json;q=0.9", 200, "application/json"),
    ("application/json, application/graphql-response+json", 400, GRAPHQL_RESPONSE),
    ("*/*", 200, "application/json"),
    ("text/html", 200, "application/json"),
    ("application/*", 400, GRAPHQL_RESPONSE),
    ("application/*, application/json;q=0.5", 400, GRAPHQL_RESPONSE),
    ("application/*;q=0.5, application/json", 200, "application/json"),
    ("application/*;q=0, application/json", 200, "application/json"),
    ("*/*, application/json;q=0.5", 200, "application/json"),
])
def test_accept_is_read_by_its_rules(client: TestClient, accept: str, status: int, media_type: str) -> None:
    response = gql(client, "mutation { x }", accept=accept)
    assert (response.status_code, response.headers["content-type"]) == (status, media_type)
    assert [e["extensions"]["code"] for e in response.json()["errors"]] == ["INVALID_QUERY"]


@pytest.mark.parametrize("accept", [GRAPHQL_RESPONSE, "application/json"])
def test_a_refusal_sets_the_error_type_of_the_request_span(
    shop: YAMLStorage, otel_env: OtelCapture, accept: str,
) -> None:
    assert "data" not in gql(serving(create_app(storage=shop)), "{ nonsense }", accept=accept).json()
    assert otel_env.attributes("slayer.request")["error.type"] == "INVALID_QUERY"
