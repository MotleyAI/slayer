"""Translation writes the query in qualified syntax: odd dataset names, filters and orders equal to POST /query."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.syntax import MAX_NESTING
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, gql, orders_dataset, serving


def _rows(response: Any, *path: str) -> Any:
    assert response.status_code == 200, response.text
    body = response.json()
    assert "errors" not in body, body
    found = body["data"]
    for key in path:
        found = found[key]
    return found


def _rest(client: TestClient, body: dict[str, Any]) -> list[dict[str, Any]]:
    response = client.post("/query", json=body)
    assert response.status_code == 200, response.text
    return response.json()["data"]


def _body(runs: list[dict[str, Any]]) -> Any:
    """The query body of the one root field that ran."""
    [run] = runs
    return run["body"]


@pytest.mark.parametrize(("dataset", "field", "quoted"), [
    ("Not", "Not", '"Not"'), ("true", "true", '"true"'), ("null", "null", '"null"'),
    ("order-items", "order_items", '"order-items"'), ("select", "select", '"select"'),
])
def test_a_dataset_whose_name_needs_quoting(tmp_path: Path, dataset: str, field: str, quoted: str) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"name": dataset, "relationships": []})))
    client = serving(create_app(storage=storage))
    graphql = _rows(gql(client, f'{{ shop {{ {field}(where: {{status: {{ne: "open"}}, revenue: {{gt: 15}}}}, '
                                f'orderBy: [{{revenue: DESC}}]) {{ status aggregate {{ count }} }} }} }}'),
                    "shop", field)
    rest = _rest(client, {
        "population": dataset, "dimensions": [f"{quoted}.status"], "metrics": [f"count({quoted}.*)"],
        "filter": [f"{quoted}.status != 'open'", f"{quoted}.revenue > 15"],
        "order": [{"field": f"{quoted}.revenue", "direction": "desc"}],
    })
    assert [(r["status"], r["aggregate"]["count"]) for r in graphql] == [tuple(r.values()) for r in rest]
    assert [r["status"] for r in graphql] == ["refund", "paid"]


def test_a_time_in_list_matches_what_post_query_matches(client: TestClient) -> None:
    graphql = _rows(gql(client, '{ shop { orders(where: {ordered_at: {value: {in: ["2025-01-01"]}}}) { id } } }'),
                    "shop", "orders")
    rest = _rest(client, {"population": "orders", "dimensions": ["orders.id"],
                          "filter": ["orders.ordered_at in ('2025-01-01')"]})
    assert [r["id"] for r in graphql] == [r["orders.id"] for r in rest]


def test_a_time_not_in_list_matches_what_post_query_matches(client: TestClient) -> None:
    [first] = _rows(gql(client, "{ shop { orders(limit: 1, orderBy: [{id: ASC}]) { id ordered_at { value } } } }"),
                    "shop", "orders")
    read = first["ordered_at"]["value"]
    query = "query($v: [DateTime]) { shop { i: orders(where: {ordered_at: {value: {in: $v}}}) { id } " \
            "n: orders(where: {ordered_at: {value: {notIn: $v}}}) { id } } }"
    found = _rows(gql(client, query, {"v": [read]}), "shop")
    assert found["i"] == []
    assert {"id": first["id"]} in found["n"]
    month = _rows(gql(client, query, {"v": ["2025-03"]}), "shop")
    for key, op in (("i", "in"), ("n", "not in")):
        rest = _rest(client, {"population": "orders", "dimensions": ["orders.id"],
                              "filter": [f"orders.ordered_at {op} ('2025-03')"]})
        assert sorted(r["id"] for r in month[key]) == sorted(r["orders.id"] for r in rest)


def test_no_order_by_sends_no_order(spied: TestClient, runs: list[dict[str, Any]]) -> None:
    graphql = _rows(gql(spied, "{ shop { orders { ordered_at { month } status } } }"), "shop", "orders")
    assert _body(runs).order is None
    rest = _rest(spied, {"population": "orders", "dimensions": ["orders.status"],
                          "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]})
    assert [r["status"] for r in graphql] == [r["orders.status"] for r in rest]
    assert [r["status"] for r in graphql] == sorted(r["status"] for r in graphql)


def test_tie_breakers_follow_an_order_by_in_document_order(spied: TestClient, runs: list[dict[str, Any]]) -> None:
    _rows(gql(spied, "{ shop { orders(orderBy: [{revenue: DESC}]) { status ordered_at { month } "
                     "customers { region } aggregate { count } } } }"), "shop", "orders")
    body = _body(runs)
    columns = {d.alias: d.field for d in [*body.dimensions, *body.time_dimensions]}
    assert [(o.field, o.direction) for o in body.order] == [
        ("orders.revenue", "desc"), ("__slayer_d0", "asc"), ("__slayer_t0", "asc"), ("__slayer_d1", "asc")]
    assert [columns[o.field] for o in body.order[1:]] == ["orders.status", "orders.ordered_at",
                                                         "orders.customers.region"]


def test_order_by_an_unselected_time_value(client: TestClient) -> None:
    graphql = _rows(gql(client, "{ shop { orders(orderBy: [{ordered_at: {value: DESC}}]) { status } } }"),
                    "shop", "orders")
    rest = _rest(client, {"population": "orders", "dimensions": ["orders.status"],
                          "order": [{"field": "orders.ordered_at", "direction": "desc"}]})
    assert [r["status"] for r in graphql] == [r["orders.status"] for r in rest]


def _nested(*, levels: int, alternate: bool) -> str:
    where = '{status: {eq: "paid"}}'
    for i in range(levels):
        combinator = "and" if alternate and i % 2 else "or"
        where = f'{{{combinator}: [{where}, {{status: {{eq: "x{i}"}}}}]}}'
    return where


def test_a_deeply_nested_where(client: TestClient) -> None:
    flat = _rows(gql(client, f"{{ shop {{ orders(where: {_nested(levels=40, alternate=False)}) {{ id }} }} }}"),
                 "shop", "orders")
    assert sorted(r["id"] for r in flat) == [1, 2, 4]
    deep = 2 * MAX_NESTING + 2
    text = "orders.status = 'paid'"
    for i in range(deep):
        text = f"({text} {'and' if i % 2 else 'or'} orders.status = 'x{i}')"
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"], "filter": [text]})
    assert rest.status_code == 400, rest.text
    response = gql(client, f"{{ shop {{ orders(where: {_nested(levels=deep, alternate=True)}) {{ id }} }} }}")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["data"] == {"shop": {"orders": None}}
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", "orders"])
    assert error["message"].startswith("shop.orders: ")
    assert "status" not in error["message"]
    assert "'paid'" not in error["message"]


def test_a_double_not_is_removed(spied: TestClient, runs: list[dict[str, Any]]) -> None:
    found = _rows(gql(spied, '{ shop { orders(where: {not: {not: {status: {eq: "paid"}}}}) { id } } }'),
                  "shop", "orders")
    assert sorted(r["id"] for r in found) == [1, 2, 4]
    assert "not" not in " ".join(str(f) for f in _body(runs).filter).lower()


def test_graphql_runs_without_a_zone(tmp_path: Path) -> None:
    storage: YAMLStorage = build_shop(tmp_path)
    dataset = orders_dataset()
    fields = [f.model_copy(update={"time_zone": "America/New_York"}) if f.name == "ordered_at" else f
              for f in dataset.fields]
    asyncio.run(storage.save_dataset(dataset.model_copy(update={"fields": fields})))
    client = serving(create_app(storage=storage))
    graphql = _rows(gql(client, "{ shop { orders(orderBy: [{id: ASC}]) { id ordered_at { value } } } }"),
                    "shop", "orders")
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id", "orders.ordered_at"],
                                       "order": [{"field": "orders.id", "direction": "asc"}]})
    assert rest.status_code == 200, rest.text
    assert rest.json().get("time_zone") is None
    assert [r["ordered_at"]["value"] for r in graphql] == [
        r["orders.ordered_at"].replace(" ", "T") for r in rest.json()["data"]]

