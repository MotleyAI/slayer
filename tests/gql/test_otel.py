"""OTel for GraphQL: a request span, one root-field span per root field over its query; content only with capture."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from opentelemetry.trace import StatusCode

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.graphql import schema as schema_module
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import (
    GRAPHQL_RESPONSE,
    build_parameter_shop,
    build_shop,
    gql,
    orders_dataset,
    serving,
    variable_orders,
)
from tests._otel_helpers import OtelCapture

_TWO_FIELDS = "query Revenue { shop { orders { revenue } customers { aggregate { count } } } }"


def test_two_root_fields_are_two_queries_under_one_request(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    assert gql(serving(create_app(storage=shop)), _TWO_FIELDS).status_code == 200
    assert otel_env.span_names().count("slayer.request") == 1
    request = otel_env.attributes("slayer.request")
    assert (request["slayer.surface"], request["slayer.operation"], request["graphql.operation.type"]) == (
        "rest", "/graphql", "query")
    request_context = otel_env.span("slayer.request").context
    assert request_context is not None
    fields = [s for s in otel_env.spans() if s.name == "slayer.graphql.root_field"]
    assert [s.parent.span_id if s.parent else None for s in fields] == [request_context.span_id] * 2
    field_ids = {s.context.span_id for s in fields if s.context is not None}
    queries = [s for s in otel_env.spans() if s.name == "slayer.query"]
    assert len(queries) == 2
    assert {s.parent.span_id if s.parent else None for s in queries} == field_ids


def test_operation_name_and_document_need_the_capture(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    gql(serving(create_app(storage=shop)), _TWO_FIELDS)
    request = otel_env.attributes("slayer.request")
    assert "graphql.operation.name" not in request
    assert "graphql.document" not in request


def test_with_the_capture_they_are_set(shop: YAMLStorage) -> None:
    capture = OtelCapture.build()
    capture.instrument(capture_content=True)
    try:
        gql(serving(create_app(storage=shop)), _TWO_FIELDS)
        request = capture.attributes("slayer.request")
    finally:
        capture.close()
    assert request["graphql.operation.name"] == "Revenue"
    assert request["graphql.document"] == _TWO_FIELDS


_ALIASED = "{ shop { recent: orders { status } customers { region } } }"


def _root_fields(capture: OtelCapture) -> dict[str, dict[str, Any]]:
    spans: list[dict[str, Any]] = [dict(s.attributes or {}) for s in capture.spans()
                                   if s.name == "slayer.graphql.root_field"]
    return {str(a["slayer.graphql.root_field.path"]): a for a in spans}


def test_two_root_fields_are_told_apart(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    gql(serving(create_app(storage=shop)), _ALIASED)
    fields = _root_fields(otel_env)
    assert sorted(fields) == ["shop.customers", "shop.orders"]
    assert "slayer.graphql.root_field.alias" not in fields["shop.orders"]


def test_the_alias_needs_the_capture(shop: YAMLStorage) -> None:
    capture = OtelCapture.build()
    capture.instrument(capture_content=True)
    try:
        gql(serving(create_app(storage=shop)), _ALIASED)
        fields = _root_fields(capture)
    finally:
        capture.close()
    assert fields["shop.orders"]["slayer.graphql.root_field.alias"] == "recent"
    assert "slayer.graphql.root_field.alias" not in fields["shop.customers"]


def test_a_refused_field_fails_its_own_span(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    query = ("{ shop { ok: customers { aggregate { count } } "
             "bad: orders(where: {status: {in: []}}) { status } } }")
    assert gql(serving(create_app(storage=shop)), query).status_code == 200
    fields = {dict(s.attributes or {})["slayer.graphql.root_field.path"]: s
              for s in otel_env.spans() if s.name == "slayer.graphql.root_field"}
    bad, ok = fields["shop.orders"], fields["shop.customers"]
    assert bad.status.status_code is StatusCode.ERROR
    assert dict(bad.attributes or {})["error.type"] == "BAD_QUERY"
    assert ok.status.status_code is StatusCode.UNSET
    parents = {s.parent.span_id if s.parent else None for s in otel_env.spans() if s.name == "slayer.query"}
    assert parents == {field.context.span_id if field.context else None for field in (ok, bad)}
    assert otel_env.span("slayer.request").status.status_code is StatusCode.UNSET


@pytest.mark.parametrize(("accept", "status"), [(GRAPHQL_RESPONSE, 400), ("application/json", 200)])
def test_a_refused_mutation_carries_its_type(otel_env: OtelCapture, shop: YAMLStorage, accept: str,
                                             status: int) -> None:
    assert gql(serving(create_app(storage=shop)), "mutation { x }", accept=accept).status_code == status
    request = otel_env.attributes("slayer.request")
    assert (request["graphql.operation.type"], request["error.type"]) == ("mutation", "INVALID_QUERY")


def test_no_operation_type_when_none_can_be_chosen(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    gql(serving(create_app(storage=shop)), "query A { __typename } query B { __typename }")
    request = otel_env.attributes("slayer.request")
    assert "graphql.operation.type" not in request
    assert request["error.type"] == "INVALID_QUERY"


def test_a_graphql_refusal_answered_200(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    assert gql(serving(create_app(storage=shop)), "{ nonsense }", accept="application/json").status_code == 200
    request = otel_env.attributes("slayer.request")
    assert (request["error.type"], request["http.response.status_code"]) == ("INVALID_QUERY", 200)


def test_refused_bodies_carry_their_code(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    client = serving(create_app(storage=shop))
    client.post("/graphql", content="{ __typename }", headers={"Content-Type": "text/plain"})
    client.post("/graphql", json={"extensions": {"persistedQuery": {"version": 1, "sha256Hash": "abc"}}})
    codes = [dict(s.attributes or {}).get("error.type") for s in otel_env.spans() if s.name == "slayer.request"]
    assert codes == ["INVALID_QUERY", "PERSISTED_QUERY_NOT_SUPPORTED"]


def test_a_405_carries_no_error_type(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    assert serving(create_app(storage=shop)).put("/graphql").status_code == 405
    request = otel_env.attributes("slayer.request")
    assert "error.type" not in request
    assert otel_env.span("slayer.request").status.status_code is StatusCode.UNSET


def _failing_build(**_kwargs: Any) -> Any:
    raise RuntimeError("cannot build")


def test_no_schema_yet_on_the_request_span(otel_env: OtelCapture, shop: YAMLStorage,
                                           monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(schema_module, "build_schema", _failing_build)
    assert gql(serving(create_app(storage=shop)), "{ __typename }").status_code == 503
    assert otel_env.attributes("slayer.request")["error.type"] == "503"
    assert otel_env.span("slayer.request").status.status_code is StatusCode.ERROR


def test_a_value_its_type_cannot_represent(otel_env: OtelCapture, tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("UPDATE orders SET amount = 'secret-text' WHERE id = 1")
    dataset = orders_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="ratio", datatype=DataType.FLOAT, expression="amount")]})))
    body = gql(serving(create_app(storage=storage)), "{ shop { orders(where: {id: {eq: 1}}) { id ratio } } }").json()
    assert body["data"]["shop"]["orders"] == [{"id": 1, "ratio": None}]
    assert otel_env.attributes("slayer.request")["error.type"] == "INTERNAL"
    field = otel_env.span("slayer.graphql.root_field")
    assert field.status.status_code is StatusCode.UNSET
    assert "error.type" not in dict(field.attributes or {})
    for span in otel_env.spans():
        assert "secret-text" not in str(dict(span.attributes or {}))
        assert all("secret-text" not in str(event.attributes) for event in span.events)


def test_a_document_that_does_not_parse_keeps_its_text(shop: YAMLStorage) -> None:
    capture = OtelCapture.build()
    capture.instrument(capture_content=True)
    try:
        assert gql(serving(create_app(storage=shop)), "{ shop {").status_code == 400
        request = capture.attributes("slayer.request")
    finally:
        capture.close()
    assert request["graphql.document"] == "{ shop {"
    assert "graphql.operation.type" not in request


_FILTERED = '{ shop { orders(where: {status: {eq: "paid"}}) { status aggregate { count } } } }'


def _field_query(capture: OtelCapture) -> str | None:
    value = capture.attributes("slayer.graphql.root_field").get("slayer.graphql.root_field.query")
    return None if value is None else str(value)


def test_the_translated_query_needs_the_capture(otel_env: OtelCapture, shop: YAMLStorage) -> None:
    gql(serving(create_app(storage=shop)), _FILTERED)
    assert _field_query(otel_env) is None


def test_the_translated_query_replays_on_rest(shop: YAMLStorage) -> None:
    capture = OtelCapture.build()
    capture.instrument(capture_content=True)
    try:
        client = serving(create_app(storage=shop))
        graphql = gql(client, _FILTERED).json()["data"]["shop"]["orders"]
        text = _field_query(capture)
    finally:
        capture.close()
    assert text is not None
    assert "paid" not in text
    assert "{__slayer_w0}" in text
    assert '"_d0"' in text
    assert '"_m0"' in text
    rest = client.post("/query", json={**json.loads(text), "variables": {"__slayer_w0": "paid"}})
    assert rest.status_code == 200
    assert [(r["_d0"], r["_m0"]) for r in rest.json()["data"]] == [
        (o["status"], o["aggregate"]["count"]) for o in graphql]


_VALUES = ('query ($t: Float!) { shop { orders(variables: {max_amount: 4242, wanted: "paidmarker"}) '
           "{ big_orders aggregate { share_above(threshold: $t) { amount } } } } }")


def _held(capture: OtelCapture, *, prefix: str = "") -> str:
    """Every span attribute value whose key starts with ``prefix``, the document aside."""
    return " ".join(str(value) for span in capture.spans_exporter.get_finished_spans()
                    for key, value in (span.attributes or {}).items()
                    if key.startswith(prefix) and not key.endswith("graphql.document"))


def test_argument_and_variable_values_are_on_no_span(otel_env: OtelCapture, tmp_path: Path) -> None:
    client = serving(create_app(storage=build_parameter_shop(tmp_path, orders=variable_orders())))
    assert "errors" not in gql(client, _VALUES, {"t": 7171}).json()
    held = _held(otel_env)
    assert held
    assert [v for v in ("7171", "4242", "paidmarker") if v in held] == []


def test_with_the_capture_a_call_holds_a_variable_for_its_argument(tmp_path: Path) -> None:
    """The translated query on the root-field span names each call with a variable in place of its argument value,
    and no GraphQL span attribute holds an argument value or a query variable's value."""
    capture = OtelCapture.build()
    capture.instrument(capture_content=True)
    try:
        client = serving(create_app(storage=build_parameter_shop(tmp_path, orders=variable_orders())))
        body = gql(client, _VALUES, {"t": 7171}).json()
        text = _field_query(capture)
        held = _held(capture, prefix="slayer.graphql.") + _held(capture, prefix="graphql.")
    finally:
        capture.close()
    assert "errors" not in body, body
    assert text is not None
    assert "share_above(orders.amount, threshold={__slayer_w0})" in text
    assert [v for v in ("7171", "4242", "paidmarker") if v in held] == []
