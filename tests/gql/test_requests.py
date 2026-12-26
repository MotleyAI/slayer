"""GraphQL requests: one query per root field, typed filters, order and paging, response and error shapes."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_shop_duckdb, build_unreachable, gql, orders_dataset, serving


def _rows(response: Any, *path: str) -> list[dict[str, Any]]:
    """The list a dataset root field answers with."""
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    for key in path:
        data = data[key]
    return data


def test_every_app_serves_graphql(client: TestClient) -> None:
    response = gql(client, "{ __typename }")
    assert response.status_code == 200
    assert response.json() == {"data": {"__typename": "Query"}}


def test_mutation_is_refused(client: TestClient) -> None:
    response = gql(client, "mutation { x }")
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"
    assert "data" not in response.json()


def test_same_results_as_rest(client: TestClient) -> None:
    graphql = gql(client, '{ shop { orders(where: {status: {eq: "paid"}}, orderBy: [{revenue: DESC}], limit: 5) '
                          '{ customers { region } revenue } } }')
    rest = client.post("/query", json={
        "population": "orders", "dimensions": ["orders.customers.region"], "metrics": ["orders.revenue"],
        "filter": ["orders.status = 'paid'"], "order": [{"field": "orders.revenue", "direction": "desc"}], "limit": 5,
    }).json()["data"]
    flat = [(row["customers"]["region"], float(row["revenue"])) for row in _rows(graphql, "shop", "orders")]
    assert flat == [(row["orders.customers.region"], float(row["orders.revenue"])) for row in rest]


def _row_type(client: TestClient) -> str:
    response = gql(client, "{ shop { orders(limit: 1) { __typename } } }")
    return response.json()["data"]["shop"]["orders"][0]["__typename"]


def _body(runs: list[dict[str, Any]]) -> str:
    """The query body of the one root field that ran, as JSON."""
    [run] = runs
    runs.clear()
    return run["body"].model_dump_json()


def test_fragments_and_aliases_change_only_the_shape(spied: TestClient, runs: list[dict[str, Any]]) -> None:
    inline = _rows(gql(spied, '{ shop { orders(where: {status: {ne: "open"}}, orderBy: [{status: ASC}]) '
                              "{ status revenue customers { region } } } }"), "shop", "orders")
    plain = _body(runs)
    row_type = _row_type(spied)
    runs.clear()
    aliased = _rows(gql(spied, '{ shop { orders(where: {status: {ne: "open"}}, orderBy: [{status: ASC}]) '
                               "{ ...R ... on %s { customers { ...C } } } } } "
                               "fragment R on %s { status total: revenue } fragment C on shop_customers { region }"
                               % (row_type, row_type)), "shop", "orders")
    assert _body(runs) == plain
    assert [(r["status"], r["revenue"]) for r in inline] == [(r["status"], r["total"]) for r in aliased]


def test_directives_leave_a_field_out_of_the_query(spied: TestClient, runs: list[dict[str, Any]]) -> None:
    query = ("query($with: Boolean!) { shop { orders(orderBy: [{customer_id: ASC}]) "
             "{ customer_id status @include(if: $with) aggregate { count } } } }")
    grouped = _rows(gql(spied, query, {"with": True}), "shop", "orders")
    [with_status] = runs
    runs.clear()
    assert [d.field for d in with_status["body"].dimensions] == ["orders.customer_id", "orders.status"]
    assert len(grouped) == 5
    merged = _rows(gql(spied, query, {"with": False}), "shop", "orders")
    [without] = runs
    assert [d.field for d in without["body"].dimensions] == ["orders.customer_id"]
    assert merged == [{"customer_id": 1, "aggregate": {"count": 2}}, {"customer_id": 2, "aggregate": {"count": 2}},
                      {"customer_id": 3, "aggregate": {"count": 1}}]
    runs.clear()
    _rows(gql(spied, "{ shop { orders { customer_id @skip(if: true) aggregate { count } } } }"), "shop", "orders")
    assert runs[0]["body"].dimensions is None


def test_no_member_selected_runs_count_star(spied: TestClient, runs: list[dict[str, Any]]) -> None:
    response = gql(spied, "{ shop { orders { __typename } } }")
    assert response.json()["data"]["shop"]["orders"] == [{"__typename": "shop_orders"}]
    [run] = runs
    body = run["body"]
    assert [(m.metric, m.alias) for m in body.metrics] == [("count(orders.*)", "_m0")]
    assert body.dimensions is None
    assert body.time_dimensions is None
    assert run["data_source"] == "shop"


def test_metric_through_a_to_many_relationship(client: TestClient) -> None:
    graphql = gql(client, "{ shop { customers(orderBy: [{region: ASC}]) { region orders { revenue } } } }")
    rest = client.post("/query", json={
        "population": "customers", "dimensions": ["customers.region"], "metrics": ["customers.orders.revenue"],
        "order": [{"field": "customers.region", "direction": "asc"}],
    }).json()["data"]
    got = [(c["region"], float(c["orders"]["revenue"])) for c in _rows(graphql, "shop", "customers")]
    assert got == [(r["customers.region"], float(r["customers.orders.revenue"])) for r in rest]


def test_a_shared_dataset_name_is_pinned_to_its_datasource(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path, extra_datasource="other")))
    response = gql(client, "{ shop { orders { aggregate { count } } } other { orders { aggregate { count } } } }")
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    assert (data["shop"]["orders"], data["other"]["orders"]) == (
        [{"aggregate": {"count": 5}}], [{"aggregate": {"count": 2}}])
    assert "errors" not in response.json()


@pytest.mark.parametrize("hostile", ["x' or 1=1 --", "{_w0}", "paid'; DROP TABLE orders; --", "%"])
def test_a_hostile_string_is_a_literal(client: TestClient, hostile: str) -> None:
    query = "query($v: String) { shop { orders(where: {status: {eq: $v}}) { id } } }"
    assert _rows(gql(client, query, {"v": hostile}), "shop", "orders") == []


def test_like_matches_the_pattern_as_given(client: TestClient) -> None:
    rows = _rows(gql(client, '{ shop { orders(where: {status: {like: "pa%"}}, orderBy: [{id: ASC}]) '
                             '{ id } } }'), "shop", "orders")
    assert [r["id"] for r in rows] == [1, 2, 4]
    assert _rows(gql(client, '{ shop { orders(where: {status: {like: "50%"}}) { id } } }'),
                 "shop", "orders") == []


def test_list_membership(client: TestClient) -> None:
    rows = _rows(gql(client, '{ shop { orders(where: {customers: {region: {in: ["EU", "US"]}}}, orderBy: [{id: ASC}]) '
                             '{ id } } }'), "shop", "orders")
    assert [r["id"] for r in rows] == [1, 2, 3, 5]


def test_boolean_combinators_and_null(client: TestClient) -> None:
    query = ('{ shop { orders(where: {or: [{status: {eq: "open"}}, {not: {customers: {region: {ne: "APAC"}}}}], '
             'id: {isNull: false}}, orderBy: [{id: ASC}]) { id } } }')
    assert [r["id"] for r in _rows(gql(client, query), "shop", "orders")] == [3, 4]


def test_metric_filter(client: TestClient) -> None:
    query = ("query($t: Decimal) { shop { orders(where: {revenue: {gt: $t}}, orderBy: [{customers: {region: ASC}}]) "
             "{ customers { region } } } }")
    rows = _rows(gql(client, query, {"t": "40.5"}), "shop", "orders")
    assert [r["customers"]["region"] for r in rows] == ["EU", "US"]


def test_ad_hoc_aggregation_has_the_meaning_of_rest(client: TestClient) -> None:
    graphql = gql(client, "{ shop { orders(orderBy: [{status: ASC}]) "
                          "{ status aggregate { count sum { amount } count_distinct { customer_id } } } } }")
    rest = client.post("/query", json={
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": ["count(orders.*)", "sum(orders.amount)", "count_distinct(orders.customer_id)"],
        "order": [{"field": "orders.status", "direction": "asc"}],
    })
    assert rest.status_code == 200, rest.text
    got = [(r["status"], r["aggregate"]["count"], float(r["aggregate"]["sum"]["amount"]),
            r["aggregate"]["count_distinct"]["customer_id"]) for r in _rows(graphql, "shop", "orders")]
    assert got == [(r["orders.status"], r["orders._count"], float(r["orders.amount_sum"]),
                    r["orders.customer_id_count_distinct"]) for r in rest.json()["data"]]


def test_collect_returns_a_list_per_group(tmp_path: Path) -> None:
    storage = build_shop_duckdb(tmp_path)
    client = serving(create_app(storage=storage))
    graphql = gql(client, "{ shop { orders(orderBy: [{customer_id: ASC}]) "
                          "{ customer_id aggregate { collect { status } } } } }")
    rest = client.post("/query", json={
        "population": "orders", "dimensions": ["orders.customer_id"], "metrics": ["collect(orders.status)"],
        "order": [{"field": "orders.customer_id", "direction": "asc"}],
    })
    assert rest.status_code == 200, rest.text
    got = [(r["customer_id"], sorted(r["aggregate"]["collect"]["status"])) for r in _rows(graphql, "shop", "orders")]
    want = [(r["orders.customer_id"], sorted(r["orders.status_collect"])) for r in rest.json()["data"]]
    assert got == want
    assert got[0] == (1, ["open", "paid"])


def test_collect_on_a_database_without_lists(client: TestClient) -> None:
    rest = client.post("/query", json={"population": "orders", "metrics": ["collect(orders.status)"]})
    assert rest.status_code == 400, rest.text
    response = gql(client, "{ shop { a: orders { aggregate { collect { status } } } "
                           "b: orders { aggregate { count } } } }")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["data"]["shop"]["a"] is None
    assert body["data"]["shop"]["b"] == [{"aggregate": {"count": 5}}]
    assert [e["extensions"]["code"] for e in body["errors"]] == ["BAD_QUERY"]


def test_filter_and_order_on_an_unselected_aggregation(client: TestClient) -> None:
    query = ('{ shop { orders(where: {aggregate: {sum: {amount: {gt: 40.5}}}}, '
             'orderBy: [{aggregate: {sum: {amount: DESC}}}]) { customers { region } aggregate { count } } } }')
    rows = _rows(gql(client, query), "shop", "orders")
    assert [(r["customers"]["region"], r["aggregate"]["count"]) for r in rows] == [("US", 2), ("EU", 2)]
    rest = client.post("/query", json={
        "population": "orders", "dimensions": ["orders.customers.region"], "metrics": ["count(orders.*)"],
        "filter": ["sum(orders.amount) > 40.5"], "order": [{"field": "sum(orders.amount)", "direction": "desc"}],
    }).json()["data"]
    assert [r["orders.customers.region"] for r in rest] == ["US", "EU"]


def test_count_filter_inside_a_relationship(client: TestClient) -> None:
    query = ("{ shop { customers(where: {orders: {aggregate: {count: {gte: 2}}}}, orderBy: [{region: ASC}]) "
             "{ region } } }")
    assert [r["region"] for r in _rows(gql(client, query), "shop", "customers")] == ["EU", "US"]


def test_the_default_limit_cuts_with_a_truncated_warning(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_DEFAULT_LIMIT", "2")
    response = gql(serving(create_app(storage=shop)), "{ shop { orders { id } } }")
    assert len(_rows(response, "shop", "orders")) == 2
    [warning] = response.json()["extensions"]["warnings"]["shop.orders"]
    assert (warning["kind"], warning["returned_rows"]) == ("truncated", 2)
    assert "limit" in warning["hint"]
    assert "offset" in warning["hint"]


def test_exactly_the_default_limit_is_not_announced(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_DEFAULT_LIMIT", "5")
    response = gql(serving(create_app(storage=shop)), "{ shop { orders { id } } }")
    assert len(_rows(response, "shop", "orders")) == 5
    assert "extensions" not in response.json()


def test_an_explicit_limit_is_not_announced(client: TestClient) -> None:
    response = gql(client, "{ shop { orders(limit: 2) { id } } }")
    assert len(_rows(response, "shop", "orders")) == 2
    assert "extensions" not in response.json()


def test_offset_skips_groups(client: TestClient) -> None:
    rows = _rows(gql(client, "{ shop { orders(orderBy: [{id: ASC}], limit: 2, offset: 1) { id } } }"),
                 "shop", "orders")
    assert [r["id"] for r in rows] == [2, 3]


@pytest.mark.parametrize(("document", "variables"), [
    ('{ shop { orders(offset: "2") { id } } }', None),
    ("query($o: Int) { shop { orders(offset: $o) { id } } }", {"o": "2"}),
    ("query($l: Int) { shop { orders(limit: $l) { id } } }", {"l": "ten"}),
])
def test_a_paging_argument_of_the_wrong_type_is_refused(
    spied: TestClient, runs: list[dict[str, Any]], document: str, variables: dict[str, Any] | None,
) -> None:
    response = gql(spied, document, variables)
    assert response.status_code == 400, response.text
    assert "data" not in response.json()
    assert [e["extensions"]["code"] for e in response.json()["errors"]] == ["INVALID_QUERY"]
    assert runs == []


def test_limit_above_the_maximum(client: TestClient) -> None:
    response = gql(client, "{ shop { orders(limit: 100001) { id } } }")
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


def test_order_entry_with_two_keys_is_refused(client: TestClient) -> None:
    response = gql(client, "{ shop { customers { region } orders(orderBy: [{id: ASC, status: DESC}]) "
                           "{ id } } }")
    body = response.json()
    assert response.status_code == 400
    assert "data" not in body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]


def test_database_down_is_database_error(tmp_path: Path) -> None:
    with TestClient(create_app(storage=build_unreachable(tmp_path))) as client:
        response = gql(client, "{ down { orders { revenue } customers { aggregate { count } } } }")
    body = response.json()
    assert response.status_code == 200
    assert body["data"]["down"] == {"orders": None, "customers": None}
    assert {e["extensions"]["code"] for e in body["errors"]} == {"DATABASE_ERROR"}
    assert {e["extensions"]["kind"] for e in body["errors"]} == {"unavailable"}
    assert not any(secret in response.text for secret in ("127.0.0.1", "secret-pw", "SELECT"))


def test_engine_warnings_are_listed_by_path(client: TestClient) -> None:
    response = gql(client, "{ shop { orders { status customers { aggregate { count } } } } }")
    assert response.status_code == 200, response.text
    warnings = response.json()["extensions"]["warnings"]
    assert list(warnings) == ["shop.orders"]
    assert "associated" in {w["kind"] for w in warnings["shop.orders"]}


def test_an_engine_refusal_fails_only_its_field(client: TestClient) -> None:
    response = gql(client, "{ shop { ok: orders(orderBy: [{id: ASC}], limit: 1) { id } "
                           "bad: orders { aggregate { collect { status } } } } }")
    assert response.status_code == 200
    body = response.json()
    assert body["data"]["shop"] == {"ok": [{"id": 1}], "bad": None}
    assert [(e["extensions"]["code"], e["path"]) for e in body["errors"]] == [("BAD_QUERY", ["shop", "bad"])]


@pytest.mark.parametrize("function", ["first", "last"])
def test_first_and_last_match_rest(tmp_path: Path, function: str) -> None:
    storage: YAMLStorage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"default_time_dimension": "ordered_at"})))
    client = serving(create_app(storage=storage))
    body = gql(client, "{ shop { orders { customer_id aggregate { %s { status } } } } }" % function).json()
    assert "errors" not in body, body
    graphql = {o["customer_id"]: o["aggregate"][function]["status"] for o in body["data"]["shop"]["orders"]}
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.customer_id"],
                                       "metrics": [{"metric": f"{function}(orders.status)", "alias": "v"}]}).json()
    assert graphql == {r["orders.customer_id"]: r["v"] for r in rest["data"]}
    assert graphql == ({1: "paid", 2: "paid", 3: "paid"} if function == "first" else {1: "open", 2: "refund", 3: "paid"})


def _refused(response: Any) -> None:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]


def test_a_document_nested_too_deeply_to_parse(client: TestClient) -> None:
    _refused(gql(client, "{ a " * 10_000 + "}" * 10_000))
    assert [o["id"] for o in _rows(gql(client, "{ shop { orders(limit: 1, orderBy: [{id: ASC}]) { id } } }"),
                                   "shop", "orders")] == [1]


def test_a_document_with_no_operation(client: TestClient) -> None:
    response = gql(client, "fragment F on Query { __typename }")
    _refused(response)
    assert "no operation" in response.json()["errors"][0]["message"]


def test_extensions_and_a_null_operation_name(client: TestClient) -> None:
    response = client.post("/graphql", json={"query": "{ __typename }", "operationName": None,
                                             "extensions": {"trace": True}})
    assert response.status_code == 200, response.text
    assert response.json() == {"data": {"__typename": "Query"}}


def test_a_dataset_variable_named_like_a_translator_variable(tmp_path: Path, runs: list[dict[str, Any]]) -> None:
    """Spec scenario: A dataset variable named like a translator variable."""
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "filters": ["status <> '{__slayer_w0}'"], "query_variables": {"__slayer_w0": "cancelled"}})))
    client = serving(create_app(storage=storage))
    graphql = _rows(gql(client, "{ shop { orders(where: {amount: {gt: 5}}) { id } } }"), "shop", "orders")
    [run] = runs
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"],
                                       "filter": ["orders.amount > 5"]})
    assert rest.status_code == 200, rest.text
    assert sorted(o["id"] for o in graphql) == sorted(r["orders.id"] for r in rest.json()["data"])
    variables = run["variables"] or {}
    assert "__slayer_w0" not in variables
    assert [str(v) for v in variables.values()] == ["5"]  # a Decimal operand travels as text
