"""Usage reporting for GraphQL: the route key, field failures, introspection and the first successful query."""

from __future__ import annotations

import asyncio
import datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import slayer.api.query_runner as query_runner
from slayer import usage_reporting
from slayer.api.server import create_app
from slayer.core.errors import SchemaDriftError
from slayer.database.errors import DatabaseUnavailable
from slayer.graphql import schema as schema_module
from slayer.graphql.catalog import SchemaMeta
from tests._graphql_fixtures import GRAPHQL_RESPONSE, build_shop, build_unreachable, close_served_clients, gql, serving
from tests._usage_reporting_helpers import end_process, quiet_config, raw_config, show, stored_first_query, usage

__all__ = ["close_served_clients"]

_T0 = datetime.datetime(2026, 5, 4, 12, 0, tzinfo=datetime.timezone.utc)


@pytest.fixture
def started(usage_reporting_env) -> None:
    quiet_config(last_sent=_T0)
    usage_reporting_env.set_now(_T0)
    usage_reporting.start()


def test_a_graphql_query_counts_and_sets_the_first_query(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ shop { orders { revenue } } }").status_code == 200
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 1, "errors": {}}
    assert stored_first_query() == "2026-05-04"


def test_a_field_error_counts_as_failed(tmp_path: Path, started) -> None:
    with TestClient(create_app(storage=build_unreachable(tmp_path))) as client:
        assert gql(client, "{ down { orders { revenue } } }").status_code == 200
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"database_error": 1}}
    assert raw_config().get("first_query_ok") is None


def test_introspection_has_its_own_key(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ __schema { queryType { name } } }").status_code == 200
    assert gql(client, "{ _meta { skipped { member } } }").status_code == 200
    end_process()
    report = show()
    assert usage(report, "rest:/graphql:introspection") == {"ok": 2, "errors": {}}
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {}}
    assert raw_config().get("first_query_ok") is None


def test_a_refused_introspection_fails_under_its_own_key(
    tmp_path: Path, started, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION", "off")
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ __schema { queryType { name } } }").status_code == 400
    end_process()
    report = show()
    assert usage(report, "rest:/graphql:introspection") == {"ok": 0, "errors": {"invalid_query": 1}}
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {}}


def test_a_request_that_reads_both_counts_as_a_query(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ __schema { queryType { name } } shop { orders { revenue } } }").status_code == 200
    end_process()
    report = show()
    assert usage(report, "rest:/graphql") == {"ok": 1, "errors": {}}
    assert usage(report, "rest:/graphql:introspection") == {"ok": 0, "errors": {}}
    assert stored_first_query() == "2026-05-04"


def test_an_unknown_root_field_counts_as_a_query(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ nonsense }").status_code == 400
    end_process()
    report = show()
    assert usage(report, "rest:/graphql")["errors"]
    assert usage(report, "rest:/graphql:introspection") == {"ok": 0, "errors": {}}


@pytest.mark.parametrize("accept", [GRAPHQL_RESPONSE, "application/json"])
def test_a_namespace_that_selects_only_typename(tmp_path: Path, started, accept: str) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert "errors" not in gql(client, "{ shop { __typename } }", accept=accept).json()
    end_process()
    report = show()
    assert usage(report, "rest:/graphql:introspection") == {"ok": 1, "errors": {}}
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {}}
    assert raw_config().get("first_query_ok") is None


def test_a_namespace_whose_dataset_root_fields_are_all_skipped(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert "errors" not in gql(client, "{ shop { orders @skip(if: true) { id } } }").json()
    end_process()
    report = show()
    assert usage(report, "rest:/graphql:introspection") == {"ok": 1, "errors": {}}
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {}}
    assert raw_config().get("first_query_ok") is None


def test_a_refused_document_fails_under_either_media_type(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ nonsense }", accept="application/json").status_code == 200
    assert gql(client, "{ nonsense }", accept=GRAPHQL_RESPONSE).status_code == 400
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"invalid_query": 2}}
    assert raw_config().get("first_query_ok") is None


@pytest.mark.parametrize("body", [
    {"query": "{ shop {"},
    {"query": "query A { __typename } query B { __typename }"},
    {"query": "query A { __schema { queryType { name } } }", "operationName": "C"},
    {"query": "fragment F on Query { __typename }"},
])
def test_a_document_with_no_operation_to_choose_counts_as_a_query(
    tmp_path: Path, started, body: dict[str, Any],
) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert client.post("/graphql", json=body, headers={"Accept": GRAPHQL_RESPONSE}).status_code == 400
    end_process()
    report = show()
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {"invalid_query": 1}}
    assert usage(report, "rest:/graphql:introspection") == {"ok": 0, "errors": {}}
    assert raw_config().get("first_query_ok") is None


@pytest.mark.parametrize("accept", [GRAPHQL_RESPONSE, "application/json"])
def test_a_body_of_another_media_type_fails(tmp_path: Path, started, accept: str) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    response = client.post("/graphql", content="{ shop { orders { id } } }",
                           headers={"Content-Type": "text/plain", "Accept": accept})
    assert response.status_code == 415
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"invalid_query": 1}}
    assert raw_config().get("first_query_ok") is None


@pytest.mark.parametrize("accept", [GRAPHQL_RESPONSE, "application/json"])
def test_a_body_that_is_not_a_graphql_request_fails(tmp_path: Path, started, accept: str) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    response = client.post("/graphql", json={"variables": {}}, headers={"Accept": accept})
    assert response.status_code == 400
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"invalid_query": 1}}


def test_a_request_with_no_schema_yet_fails_under_internal(
    tmp_path: Path, started, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def failing(**_kwargs: Any) -> Any:
        raise RuntimeError("cannot build")

    monkeypatch.setattr(schema_module, "build_schema", failing)
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "{ shop { orders { id } } }").status_code == 503
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"internal": 1}}
    assert raw_config().get("first_query_ok") is None


def test_the_graphiql_page_and_405_answers_are_not_counted(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path), graphiql=True))
    assert client.get("/graphql", headers={"Accept": "text/html"}).status_code == 200
    assert client.get("/graphql", headers={"Accept": "application/json"}).status_code == 405
    assert client.put("/graphql", json={"query": "{ __typename }"}).status_code == 405
    end_process()
    report = show()
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {}}
    assert usage(report, "rest:/graphql:introspection") == {"ok": 0, "errors": {}}
    assert raw_config().get("first_query_ok") is None


def test_the_first_failure_in_document_order(tmp_path: Path, started, monkeypatch: pytest.MonkeyPatch) -> None:
    async def fail(*, query: Any, **_kwargs: Any) -> Any:
        if query.limit == 1:
            await asyncio.sleep(0.2)  # the first field in the document finishes last
            raise ValueError("refused")
        raise DatabaseUnavailable("down")

    monkeypatch.setattr(query_runner, "_execute", fail)
    client = serving(create_app(storage=build_shop(tmp_path)))
    body = gql(client, "{ shop { a: orders(limit: 1) { id } b: orders(limit: 2) { id } } }").json()
    assert body["data"] == {"shop": {"a": None, "b": None}}
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"bad_query": 1}}


def test_a_schema_drift_counts_under_its_token(tmp_path: Path, started, monkeypatch: pytest.MonkeyPatch) -> None:
    async def drift(**_kwargs: Any) -> Any:
        raise SchemaDriftError(datasets=["orders"], to_delete=[], original=RuntimeError("drifted"))

    monkeypatch.setattr(query_runner, "_execute", drift)
    client = serving(create_app(storage=build_shop(tmp_path)))
    gql(client, "{ shop { orders { id } } }")
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"schema_drift": 1}}


def test_an_execution_result_without_data_counts_under_internal(
    tmp_path: Path, started, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(self: SchemaMeta, **_kwargs: Any) -> Any:
        raise RuntimeError("meta is broken")

    monkeypatch.setattr(SchemaMeta, "model_dump", broken)
    client = serving(create_app(storage=build_shop(tmp_path)))
    body = gql(client, "{ _meta { skipped { member } } shop { orders { id } } }").json()
    assert body["data"] is None
    end_process()
    assert usage(show(), "rest:/graphql") == {"ok": 0, "errors": {"internal": 1}}
    assert raw_config().get("first_query_ok") is None


def test_a_skip_on_a_variables_default_is_classified_as_it_runs(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    query = "query($s: Boolean = true) { __typename shop @skip(if: $s) { orders { id } } }"
    assert gql(client, query).json() == {"data": {"__typename": "Query"}}
    end_process()
    report = show()
    assert usage(report, "rest:/graphql:introspection") == {"ok": 1, "errors": {}}
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {}}


def test_a_document_refused_before_coercion_counts_as_a_query(tmp_path: Path, started) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert gql(client, "query($n: Int) { shop { orders(limit: $n) { nope } } }").status_code == 400
    end_process()
    report = show()
    assert usage(report, "rest:/graphql") == {"ok": 0, "errors": {"invalid_query": 1}}
    assert usage(report, "rest:/graphql:introspection") == {"ok": 0, "errors": {}}
