"""Filters fold as logic does, operands keep their types, objects are groups, and pages are stable."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.storage.yaml_storage import YAMLStorage
from slayer.core.graphql_names import graphql_names
from slayer.graphql.types import build_schema
from slayer.graphql.translate import Selected, translate
from tests._graphql_fixtures import build_shop, customers_dataset, gql, orders_dataset, serving


def _orders(client: TestClient, where: str, *, select: str = "id") -> list[dict[str, Any]]:
    response = gql(client, "{ shop { orders(where: %s) { %s } } }" % (where, select))
    assert response.status_code == 200, response.text
    body = response.json()
    assert "errors" not in body, body
    return body["data"]["shop"]["orders"]


def test_one_object_per_group(client: TestClient) -> None:
    assert sorted(o["status"] for o in _orders(client, "{}", select="status")) == ["open", "paid", "refund"]


@pytest.mark.parametrize(("where", "count"), [
    ('{or: [{}, {status: {eq: "open"}}]}', 5),
    ("{not: {}}", 0),
    ("{or: []}", 0),
    ("{and: []}", 5),
])
def test_empty_operands_keep_their_logical_meaning(client: TestClient, where: str, count: int) -> None:
    assert len(_orders(client, where)) == count


def test_a_mixed_or_applies_to_groups(client: TestClient) -> None:
    graphql = _orders(client, '{or: [{status: {eq: "open"}}, {aggregate: {count: {gt: 1}}}]}', select="status")
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.status"],
                                       "filter": ["orders.status = 'open' or count(orders.*) > 1"]}).json()
    assert sorted(o["status"] for o in graphql) == sorted(r["orders.status"] for r in rest["data"])


async def _unused(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError


@pytest.mark.parametrize(("operand", "slot"), [("007", "'{__slayer_w0}'"), (7, "{__slayer_w0}")])
def test_a_value_operand_keeps_its_json_type(operand: Any, slot: str) -> None:
    dataset = orders_dataset()
    note = DatasetField(name="note", expression="status", datatype=None)
    dataset = dataset.model_copy(update={"fields": [*dataset.fields, note]})
    datasets = {"shop": [dataset, customers_dataset()]}
    built = build_schema(datasets_by_datasource=datasets, names=graphql_names(datasets), returned={}, granularities={},
                         failed=[], resolve=_unused)
    translated = translate(built.entries["shop"]["orders"], selection=Selected(leaves=[("id",)], objects=[]),
                           where={"note": {"eq": operand}}, order_by=None, limit=None, offset=None)
    assert translated.query.filter == [f"orders.note = {slot}"]
    assert translated.variables == {"__slayer_w0": operand}


def test_a_field_named_like_a_literal(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    dataset = orders_dataset()
    flag = DatasetField(name="flag", datatype=DataType.STRING, expression="status")
    asyncio.run(storage.save_dataset(dataset.model_copy(update={"fields": [*dataset.fields, flag]})))
    client = serving(create_app(storage=storage))
    assert [o["id"] for o in _orders(client, '{flag: {eq: "open"}}')] == [3]


def test_pages_do_not_overlap(client: TestClient) -> None:
    pages = []
    for offset in (0, 1):
        body = gql(client, "{ shop { customers(orderBy: [{orders: {aggregate: {count: DESC}}}], limit: 1, "
                           "offset: %d) { region } } }" % offset).json()
        pages.append(body["data"]["shop"]["customers"][0]["region"])
    assert sorted(pages) == ["EU", "US"]


def test_a_null_limit_is_no_limit(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_DEFAULT_LIMIT", "2")
    body = gql(serving(create_app(storage=shop)), "{ shop { orders(limit: null) { id } } }").json()
    assert len(body["data"]["shop"]["orders"]) == 2
    assert body["extensions"]["warnings"]["shop.orders"][0]["kind"] == "truncated"


def test_an_empty_in_fails_only_its_field(client: TestClient) -> None:
    body = gql(client, '{ shop { customers { region } orders(where: {status: {in: []}}) { id } } }').json()
    assert body["data"]["shop"]["orders"] is None
    assert len(body["data"]["shop"]["customers"]) == 3
    assert [e["extensions"]["code"] for e in body["errors"]] == ["BAD_QUERY"]
