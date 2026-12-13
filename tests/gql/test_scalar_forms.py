"""Scalars write as POST /query writes, and operands compare as POST /query compares the same text."""

from __future__ import annotations

import asyncio
import datetime as dt
import decimal
import json
import math
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient
from graphql import GraphQLError, parse_value

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.format import JsonText
from slayer.core.models import DatasetField
from slayer.graphql.scalars import SCALARS
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_shop_duckdb, gql, orders_dataset, serving

_EXTRA_DUCKDB = [("opens_at", "TIME", "TIME '09:30:00'", DataType.TIME),
                 ("paid_at", "TIMESTAMPTZ", "TIMESTAMPTZ '2025-03-10 08:00:00+05:00'", DataType.DATETIME_TZ),
                 ("ratio", "DOUBLE", "CASE WHEN id = 1 THEN 'NaN'::DOUBLE WHEN id = 2 THEN 'Infinity'::DOUBLE "
                                     "ELSE id / 2 END", DataType.FLOAT)]


def _duckdb_shop(base: Path) -> YAMLStorage:
    """The shop on DuckDB with a time of day, a zoned timestamp and a float holding NaN and Infinity."""
    storage = build_shop_duckdb(base)
    con = duckdb.connect(str(base / "shop.duckdb"))
    for name, sql_type, value, _ in _EXTRA_DUCKDB:
        con.execute(f"ALTER TABLE orders ADD COLUMN {name} {sql_type}")
        con.execute(f"UPDATE orders SET {name} = {value}")
    con.close()
    extra = [DatasetField(name=name, datatype=datatype) for name, _, _, datatype in _EXTRA_DUCKDB]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields, *extra]})))
    return storage


def _sqlite_shop(base: Path) -> YAMLStorage:
    """The shop on SQLite with a time of day stored as text."""
    storage = build_shop(base)
    with transaction(str(base / "shop.db")) as con:
        con.execute("ALTER TABLE orders ADD COLUMN opens_at TEXT")
        con.execute("UPDATE orders SET opens_at = '09:30:00'")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields, DatasetField(name="opens_at", datatype=DataType.TIME)]})))
    return storage


@pytest.fixture(params=["sqlite", "duckdb"])
def engine_client(
    request: pytest.FixtureRequest, tmp_path: Path, runs: list[dict[str, Any]],
) -> Iterator[TestClient]:
    storage = _sqlite_shop(tmp_path) if request.param == "sqlite" else _duckdb_shop(tmp_path)
    with TestClient(create_app(storage=storage)) as client:
        yield client


@pytest.fixture
def duckdb_client(tmp_path: Path, runs: list[dict[str, Any]]) -> Iterator[TestClient]:
    with TestClient(create_app(storage=_duckdb_shop(tmp_path))) as client:
        yield client


class _Twin:
    """Runs a GraphQL root field, then the body and variables it passed to ``run_query``, as they are, on
    ``POST /query``."""

    def __init__(self, client: TestClient, runs: list[dict[str, Any]]) -> None:
        self.client = client
        self.calls = runs

    def both(self, document: str, variables: dict[str, Any] | None = None) -> tuple[Any, Any]:
        self.calls.clear()
        graphql = gql(self.client, document, variables).json()
        assert len(self.calls) == 1, graphql
        call = self.calls[0]
        rest = self.client.post("/query", json={**call["body"].model_dump(mode="json", exclude_none=True),
                                                "variables": call["variables"]})
        return graphql, rest


def _ids(graphql: Any) -> list[int] | None:
    rows = graphql["data"]["shop"]["orders"]
    return None if rows is None else sorted(r["id"] for r in rows)


def _rest_ids(rest: Any) -> list[int] | None:
    if rest.status_code != 200:
        return None
    return sorted(next(iter(r.values())) for r in rest.json()["data"])


def _same_answer(graphql: Any, rest: Any) -> None:
    """The same rows, or ``null`` with ``BAD_QUERY`` where ``POST /query`` refuses."""
    if rest.status_code == 200:
        assert "errors" not in graphql, graphql
        assert _ids(graphql) == _rest_ids(rest)
    else:
        assert rest.status_code in (400, 422), rest.text
        assert graphql["data"]["shop"]["orders"] is None
        assert graphql["errors"][0]["extensions"]["code"] == "BAD_QUERY"


def _filtered(where: str, *, value: str) -> str:
    """A root field filtering with ``where``, whose ``$v`` is ``value`` written in the document."""
    return "{ shop { orders(where: {%s}) { id } } }" % where.replace("$v", json.dumps(value))


_TIMESTAMP_GRAINS = ("value", "second", "minute", "hour", "day", "week", "week_sunday", "month", "quarter", "year")
_DATE_GRAINS = ("value", "day", "week", "week_sunday", "month", "quarter", "year")


def test_a_value_received_compares_as_post_query_compares_it(
    engine_client: TestClient, runs: list[dict[str, Any]],
) -> None:
    read = gql(engine_client, "{ shop { orders(where: {id: {eq: 2}}) { id opens_at ordered_at { %s } "
                              "customers { signed_up { %s } } } } }"
               % (" ".join(_TIMESTAMP_GRAINS), " ".join(_DATE_GRAINS))).json()
    assert "errors" not in read, read
    row = read["data"]["shop"]["orders"][0]
    received = [
        *((f"ordered_at: {{{g}: {{eq: $v}}}}", row["ordered_at"][g]) for g in _TIMESTAMP_GRAINS),
        *((f"customers: {{signed_up: {{{g}: {{eq: $v}}}}}}", row["customers"]["signed_up"][g]) for g in _DATE_GRAINS),
        ("opens_at: {eq: $v}", row["opens_at"]),
    ]
    twin = _Twin(engine_client, runs)
    for where, value in received:
        graphql, rest = twin.both(_filtered(where, value=value))
        _same_answer(graphql, rest)
        assert _ids(graphql), (where, value)


def test_datetimetz_names_its_format(duckdb_client: TestClient) -> None:
    query = '{ __type(name: "DateTimeTz") { specifiedByURL } }'
    found = gql(duckdb_client, query).json()["data"]["__type"]
    assert found["specifiedByURL"] == "https://www.rfc-editor.org/rfc/rfc3339#section-5.6"


def test_a_zoned_value_received_is_refused_as_post_query_refuses_it(
    duckdb_client: TestClient, runs: list[dict[str, Any]],
) -> None:
    value = gql(duckdb_client, "{ shop { orders(where: {id: {eq: 2}}) { paid_at { value } } } }").json()
    twin = _Twin(duckdb_client, runs)
    graphql, rest = twin.both(_filtered("paid_at: {value: {eq: $v}}",
                                        value=value["data"]["shop"]["orders"][0]["paid_at"]["value"]))
    assert rest.status_code == 400
    _same_answer(graphql, rest)


def test_a_datetimetz_value_is_written_as_post_query_writes_it(duckdb_client: TestClient) -> None:
    graphql = gql(duckdb_client, "{ shop { orders(where: {id: {eq: 2}}) { paid_at { value month } } } }").json()
    rest = duckdb_client.post("/query", json={
        "population": "orders", "dimensions": ["orders.paid_at"], "filter": ["orders.id = 2"],
        "time_dimensions": [{"field": "orders.paid_at", "granularity": "month", "alias": "m"}]}).json()["data"][0]
    paid_at = graphql["data"]["shop"]["orders"][0]["paid_at"]
    assert paid_at["value"] == rest["orders.paid_at"]
    assert paid_at["month"] == rest["m"]
    assert "+" not in paid_at["month"]
    written = dt.datetime.fromisoformat(paid_at["value"])
    assert written.utcoffset() is not None
    assert written == dt.datetime(2025, 3, 10, 3, 0, tzinfo=dt.timezone.utc)


def test_a_bucket_of_a_zoned_timestamp_is_a_datetime(duckdb_client: TestClient) -> None:
    query = '{ __type(name: "shop_orders_Time_paid_at") { fields { name type { name } } } }'
    fields = {f["name"]: f["type"]["name"] for f in gql(duckdb_client, query).json()["data"]["__type"]["fields"]}
    assert fields["value"] == "DateTimeTz"
    assert fields["month"] == "DateTime"


@pytest.mark.parametrize("operand", ["2025-03", "2025", "last 3 years", "today", "2025-03-01T00:00:00"])
def test_time_operands_compare_as_post_query_compares_them(
    engine_client: TestClient, runs: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, operand: str,
) -> None:
    monkeypatch.setenv("SLAYER_NOW", "2025-04-15T12:00:00")
    graphql, rest = _Twin(engine_client, runs).both(_filtered("ordered_at: {value: {eq: $v}}", value=operand))
    _same_answer(graphql, rest)


@pytest.mark.parametrize(("where", "operand"), [
    ("ordered_at: {value: {eq: $v}}", "2025-13-45"),
    ("ordered_at: {value: {eq: $v}}", ""),
    ("ordered_at: {value: {eq: $v}}", "last 3 fortnights"),
    ("customers: {signed_up: {value: {eq: $v}}}", "2025-03-01T10:00:00"),
    ("ordered_at: {value: {gte: $v}}", "2025-01-01T05:30:00+05:00"),
])
def test_a_malformed_or_offset_time_operand_is_answered_as_post_query_answers_it(
    engine_client: TestClient, runs: list[dict[str, Any]], where: str, operand: str,
) -> None:
    graphql, rest = _Twin(engine_client, runs).both(_filtered(where, value=operand))
    _same_answer(graphql, rest)


@pytest.mark.parametrize("where", [
    'paid_at: {value: {gte: "2025-01-01T05:30:00+05:00"}}',
    'paid_at: {value: {gte: "2025-01-01 00:00:00"}}',
    'paid_at: {value: {eq: "2025-03"}}',
    'paid_at: {value: {gte: "last month"}}',
])
def test_datetimetz_operands_compare_as_post_query_compares_them(
    duckdb_client: TestClient, runs: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, where: str,
) -> None:
    monkeypatch.setenv("SLAYER_NOW", "2025-04-15T12:00:00")
    graphql, rest = _Twin(duckdb_client, runs).both("{ shop { orders(where: {%s}) { id } } }" % where)
    _same_answer(graphql, rest)


def test_non_finite_values_are_null(duckdb_client: TestClient) -> None:
    graphql = gql(duckdb_client, "{ shop { orders(where: {id: {in: [1, 2]}}) { id ratio } } }").json()
    assert "errors" not in graphql, graphql
    assert sorted((r["id"], r["ratio"]) for r in graphql["data"]["shop"]["orders"]) == [(1, None), (2, None)]
    rest = duckdb_client.post("/query", json={"population": "orders", "dimensions": ["orders.id", "orders.ratio"],
                                               "filter": ["orders.id in (1, 2)"]}).json()["data"]
    assert [r["orders.ratio"] for r in rest] == [None, None]


def test_a_decimal_dimension_equals_post_query_on_duckdb(duckdb_client: TestClient) -> None:
    graphql = gql(duckdb_client, "{ shop { orders(orderBy: [{id: ASC}]) { id amount } } }").json()
    rest = duckdb_client.post("/query", json={"population": "orders", "dimensions": ["orders.id", "orders.amount"],
                                               "order": [{"field": "orders.id", "direction": "asc"}]})
    exact = json.loads(rest.content, parse_float=decimal.Decimal)["data"]
    assert [decimal.Decimal(r["amount"]) for r in graphql["data"]["shop"]["orders"]] == [
        r["orders.amount"] for r in exact]


def test_a_decimal_number_keeps_its_digits(duckdb_client: TestClient) -> None:
    literal = gql(duckdb_client, "{ shop { orders(where: {amount: {eq: 12345678901234567.89}}) { id } } }").json()
    assert literal["data"]["shop"]["orders"] == [{"id": 5}]
    raw = duckdb_client.post("/graphql", content='{"query": "query($a: Decimal) { shop { orders(where: '
                                                 '{amount: {eq: $a}}) { id } } }", "variables": '
                                                 '{"a": 12345678901234567.89}}',
                             headers={"Content-Type": "application/json"})
    assert raw.json()["data"]["shop"]["orders"] == [{"id": 5}]


def test_a_long_out_of_range_is_refused(engine_client: TestClient) -> None:
    for response in (gql(engine_client, "{ shop { orders(where: {id: {eq: 99999999999999999999}}) { id } } }"),
                     gql(engine_client, "query($i: Long) { shop { orders(where: {id: {eq: $i}}) { id } } }",
                         {"i": 2 ** 63})):
        assert response.status_code == 400
        assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


@pytest.mark.parametrize("operand", ["{a: 1}", "ASC"])
def test_a_value_filter_refuses_objects_and_enum_literals(tmp_path: Path, operand: str) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields, DatasetField(name="note", expression="status")]})))
    client = serving(create_app(storage=storage))
    response = gql(client, "{ shop { orders(where: {note: {eq: %s}}) { id } } }" % operand)
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


def test_a_value_operand_binds_by_its_json_type_whatever_the_data_type(
    tmp_path: Path, runs: list[dict[str, Any]],
) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields, DatasetField(name="raw", datatype=DataType.OPAQUE,
                                                          expression="customer_id")]})))
    client = serving(create_app(storage=storage))
    twin = _Twin(client, runs)
    for operand in ("1", 1, 1.5):
        graphql, rest = twin.both("query($v: Value) { shop { orders(where: {raw: {eq: $v}}) { id } } }", {"v": operand})
        _same_answer(graphql, rest)
        assert twin.calls[0]["variables"] == {"__slayer_w0": operand}


def test_a_float_is_written_without_its_non_finite_text() -> None:
    assert SCALARS["Float"].serialize(math.nan) is None
    assert SCALARS["Float"].serialize(1.5) == 1.5


@pytest.mark.parametrize(("text", "written"), [
    pytest.param('{"a": [1, "x"]}', {"a": [1, "x"]}, id="object"),
    pytest.param("null", None, id="json-null"),
    pytest.param('"abc"', "abc", id="json-string"),
    pytest.param("NaN", "NaN", id="not-strict-json"),
])
def test_a_json_text_cell_is_written_as_its_json_value(text: str, written: Any) -> None:
    assert SCALARS["Value"].serialize(JsonText.of(text)) == written


def test_a_plain_string_value_stays_a_string() -> None:
    assert SCALARS["Value"].serialize('{"a": 1}') == '{"a": 1}'


def test_an_integral_json_number_is_an_int_and_a_long(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    document = "query($n: Int, $v: Long) { shop { orders(where: {id: {gte: $v}}, limit: $n) { id } } }"
    body = gql(client, document, {"n": 2.0, "v": 3.0}).json()
    assert body["data"]["shop"]["orders"] == [{"id": 3}, {"id": 4}], body
    refused = gql(client, document, {"n": 2.5, "v": 3}).json()
    assert refused["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


def test_a_non_finite_float_literal_is_refused() -> None:
    assert SCALARS["Float"].parse_literal(parse_value("1.5")) == 1.5
    huge = parse_value("1e999")
    with pytest.raises(GraphQLError, match="finite"):
        SCALARS["Float"].parse_literal(huge)
