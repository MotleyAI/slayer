"""Filters fold as logic does, operands keep their types, null tests and lists behave as POST /query's, objects are
groups, and pages are stable."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.graphql.names import graphql_names
from slayer.graphql.translate import Selected, translate
from slayer.graphql.types import build_schema
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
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
    assert translated.query.filters == [f"orders.note = {slot}"]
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


def _ids(response: Any) -> list[int]:
    assert response.status_code == 200, response.text
    body = response.json()
    assert "errors" not in body, body
    return sorted(r["id"] for r in body["data"]["shop"]["orders"])


def _refused(response: Any) -> None:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]


@pytest.fixture
def no_status(tmp_path: Path) -> TestClient:
    """The shop with order 3 holding no status."""
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("UPDATE orders SET status = NULL WHERE id = 3")
    return serving(create_app(storage=storage))


def _same_as_rest(client: TestClient, *, where: str, rest_filter: str, variables: dict[str, Any]) -> None:
    """The root field answers as POST /query answers the filter with ``variables`` bound."""
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"],
                                       "filter": [rest_filter], "variables": variables})
    response = gql(client, f"{{ shop {{ orders(where: {where}) {{ id }} }} }}")
    assert response.status_code == 200, response.text
    body = response.json()
    if rest.status_code == 200:
        assert _ids(response) == sorted(r["orders.id"] for r in rest.json()["data"])
        return
    assert rest.status_code == 400, rest.text
    assert body["data"] == {"shop": {"orders": None}}
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", "orders"])


@pytest.mark.parametrize(("op", "rest_op"), [("in", "in"), ("notIn", "not in")])
def test_an_empty_list(client: TestClient, op: str, rest_op: str) -> None:
    _same_as_rest(client, where=f"{{status: {{{op}: []}}}}", rest_filter=f"orders.status {rest_op} {{_w0}}",
                  variables={"_w0": []})


@pytest.mark.parametrize(("op", "rest_op"), [("in", "in"), ("notIn", "not in")])
def test_a_null_element_of_a_list(client: TestClient, op: str, rest_op: str) -> None:
    _same_as_rest(client, where=f'{{status: {{{op}: ["paid", null]}}}}',
                  rest_filter=f"orders.status {rest_op} {{_w0}}", variables={"_w0": ["paid", None]})


def test_null_tests(no_status: TestClient) -> None:
    def ids(test: str) -> list[int]:
        return _ids(gql(no_status, f"{{ shop {{ orders(where: {{status: {test}}}) {{ id }} }} }}"))

    assert ids("{eq: null}") == ids("{isNull: true}") == [3]
    assert ids("{ne: null}") == ids("{isNull: false}") == [1, 2, 4, 5]
    assert ids("{isNull: null}") == [1, 2, 3, 4, 5]


def test_an_eq_variable_set_to_null(no_status: TestClient) -> None:
    query = "query($s: String) { shop { orders(where: {status: {eq: $s}}) { id } } }"
    assert _ids(gql(no_status, query, {"s": None})) == [3]
    assert _ids(gql(no_status, query)) == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("paging", ["limit: -1", "offset: -1"])
def test_negative_paging(client: TestClient, no_engine: list[object], paging: str) -> None:
    _refused(gql(client, f"{{ shop {{ orders({paging}) {{ id }} }} }}"))
    assert no_engine == []


def test_offset_defaults_to_zero(client: TestClient) -> None:
    rows = [gql(client, f"{{ shop {{ orders(limit: 2, orderBy: [{{id: ASC}}]{paging}) {{ id status }} }} }}")
            for paging in ("", ", offset: 0")]
    assert rows[0].json() == rows[1].json()
    assert len(rows[0].json()["data"]["shop"]["orders"]) == 2
