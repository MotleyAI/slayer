"""The ``timeZone`` argument of a dataset root field: the body's ``time_zone``, the answer of POST /query with that
zone, an unknown zone, the undeclared-zone warning, ``DateTimeTz`` values and telemetry."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient
from graphql import GraphQLObjectType, build_client_schema, get_introspection_query, get_named_type

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_shop_duckdb, gql, orders_dataset, serving
from tests._otel_helpers import OtelCapture

_DAYS = '{ shop { orders(timeZone: "America/New_York") { ordered_at { day } aggregate { sum { amount } } } } }'


def _zoned(base: Path, *, backend: str) -> YAMLStorage:
    """The shop with the datasource's zone declared as UTC, so ``ordered_at`` converts; on DuckDB with ``paid_at``,
    the same instant as a ``TIMESTAMPTZ``."""
    storage = build_shop(base) if backend == "sqlite" else build_shop_duckdb(base)
    database = str(base / ("shop.db" if backend == "sqlite" else "shop.duckdb"))
    fields = orders_dataset().fields
    if backend == "duckdb":
        con = duckdb.connect(database)
        con.execute("ALTER TABLE orders ADD COLUMN paid_at TIMESTAMPTZ")
        con.execute("UPDATE orders SET paid_at = ordered_at AT TIME ZONE 'UTC'")
        con.close()
        fields = [*fields, DatasetField(name="paid_at", datatype=DataType.DATETIME_TZ)]

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="shop", type=backend, database=database, time_zone="UTC"))
        await storage.save_dataset(orders_dataset().model_copy(update={"fields": fields}))

    asyncio.run(save())
    return storage


@pytest.fixture(params=["sqlite", "duckdb"])
def zoned(request: pytest.FixtureRequest, tmp_path: Path, runs: list[dict[str, Any]]) -> TestClient:
    return serving(create_app(storage=_zoned(tmp_path, backend=request.param)))


def _replayed(client: TestClient, call: dict[str, Any]) -> list[dict[str, Any]]:
    """The rows POST /query returns for the body and variables a root field passed to ``run_query``."""
    response = client.post("/query", json={**call["body"].model_dump(mode="json", exclude_none=True),
                                           "variables": call["variables"]})
    assert response.status_code == 200, response.text
    return response.json()["data"]


def _orders(response: Any, *, field: str = "orders") -> list[dict[str, Any]]:
    body = response.json()
    assert "errors" not in body, body
    return body["data"]["shop"][field]


def test_a_local_day(zoned: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _orders(gql(zoned, _DAYS))
    (call,) = runs
    assert call["body"].time_zone == "America/New_York"
    rest = _replayed(zoned, call)
    assert [r["ordered_at"]["day"][:10] for r in rows] == [str(next(iter(r.values())))[:10] for r in rest]
    assert rows[0]["ordered_at"]["day"] == "2024-12-31T00:00:00"  # stored at 2025-01-01 03:30 UTC


@pytest.mark.parametrize("argument", ["", "(timeZone: null)"])
def test_no_zone(zoned: TestClient, runs: list[dict[str, Any]], argument: str) -> None:
    rows = _orders(gql(zoned, "{ shop { orders%s { ordered_at { day } } } }" % argument))
    assert runs[0]["body"].time_zone is None
    assert rows[0]["ordered_at"]["day"] == "2025-01-01T00:00:00"


def test_two_root_fields_two_zones(zoned: TestClient, runs: list[dict[str, Any]]) -> None:
    response = gql(zoned, '{ shop { ny: orders(timeZone: "America/New_York") { ordered_at { day } } '
                          'tokyo: orders(timeZone: "Asia/Tokyo") { ordered_at { day } } } }')
    assert sorted(call["body"].time_zone for call in runs) == ["America/New_York", "Asia/Tokyo"]
    assert _orders(response, field="ny")[0]["ordered_at"]["day"] == "2024-12-31T00:00:00"
    assert _orders(response, field="tokyo")[0]["ordered_at"]["day"] == "2025-01-01T00:00:00"
    assert [r["ordered_at"]["day"][:10] for r in _orders(response, field="tokyo")][2] == "2025-02-02"


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_a_relative_operand_in_the_zone(
    tmp_path: Path, runs: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, backend: str,
) -> None:
    # A naive clock is host-local: 18:59 on 2024-12-31 is that day in New York for hosts from UTC-10 to UTC+13.
    monkeypatch.setenv("SLAYER_NOW", "2024-12-31T18:59:00")  # the engine reads the clock when the app is created
    client = serving(create_app(storage=_zoned(tmp_path, backend=backend)))
    document = ('{ shop { orders(timeZone: "America/New_York", where: {ordered_at: {value: {eq: "today"}}}) '
                "{ id } } }")
    rows = _orders(gql(client, document))
    assert [r["id"] for r in rows] == [1]  # stored at 2025-01-01 03:30 UTC, which is 2024-12-31 in New York
    assert len(_replayed(client, runs[0])) == 1


def test_the_zone_as_a_variable(zoned: TestClient, runs: list[dict[str, Any]]) -> None:
    document = "query($tz: String) { shop { orders(timeZone: $tz) { ordered_at { day } } } }"
    _orders(gql(zoned, document, {"tz": "Asia/Tokyo"}))
    assert runs[0]["body"].time_zone == "Asia/Tokyo"


def test_an_unknown_zone(zoned: TestClient, runs: list[dict[str, Any]]) -> None:
    body = gql(zoned, '{ shop { orders(timeZone: "Mars/Olympus") { id } customers { aggregate { count } } } }').json()
    assert body["data"]["shop"] == {"orders": None, "customers": [{"aggregate": {"count": 3}}]}
    (error,) = body["errors"]
    assert (error["path"], error["extensions"]["code"]) == (["shop", "orders"], "BAD_QUERY")
    assert "Mars/Olympus" in error["message"]
    assert len(runs) == 1  # only customers ran a query


def test_a_field_with_no_declared_source_zone(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    with pytest.warns(Warning, match="no source time zone"):
        response = gql(client, _DAYS)
    body = response.json()
    assert body["data"]["shop"]["orders"][0]["ordered_at"]["day"] == "2025-01-01T00:00:00"  # read as stored
    (warning,) = body["extensions"]["warnings"]["shop.orders"]
    assert warning["kind"] == "time_zone_undeclared"
    assert "ordered_at" in json.dumps(warning)


def test_a_datetimetz_value_under_a_zone(tmp_path: Path) -> None:
    client = serving(create_app(storage=_zoned(tmp_path, backend="duckdb")))
    document = "{ shop { orders(%swhere: {id: {eq: 3}}) { paid_at { value } } } }"
    (plain,) = _orders(gql(client, document % ""))
    (tokyo,) = _orders(gql(client, document % 'timeZone: "Asia/Tokyo", '))
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d[+-]\d\d:\d\d", plain["paid_at"]["value"])  # with an offset
    assert tokyo["paid_at"]["value"] == "2025-02-02T08:30:00"  # Tokyo wall clock, no offset


def test_the_argument_is_on_dataset_root_fields_only(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    schema = build_client_schema(gql(client, get_introspection_query()).json()["data"])
    holders = sorted(
        f"{type_.name}.{name}" for type_ in schema.type_map.values() if isinstance(type_, GraphQLObjectType)
        for name, field in type_.fields.items() if "timeZone" in field.args)
    assert holders == ["Namespace_shop.customers", "Namespace_shop.orders"]
    argument = schema.type_map["Namespace_shop"].fields["orders"].args["timeZone"]  # type: ignore[union-attr]
    assert get_named_type(argument.type).name == "String"
    assert "IANA" in (argument.description or "")


def test_the_zone_leaves_only_with_the_capture(otel_env: OtelCapture, tmp_path: Path) -> None:
    gql(serving(create_app(storage=_zoned(tmp_path, backend="sqlite"))), _DAYS)
    assert not any("New_York" in str(value) for span in otel_env.spans() for value in (span.attributes or {}).values())


def test_with_the_capture_the_query_carries_the_zone(tmp_path: Path) -> None:
    capture = OtelCapture.build()
    capture.instrument(capture_content=True)
    try:
        gql(serving(create_app(storage=_zoned(tmp_path, backend="sqlite"))), _DAYS)
        query = capture.attributes("slayer.graphql.root_field")["slayer.graphql.root_field.query"]
        assert json.loads(str(query))["time_zone"] == "America/New_York"
    finally:
        capture.close()
