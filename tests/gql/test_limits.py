"""Validation limits refuse a request before any query runs; settings come from SLAYER_GRAPHQL_* variables."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.graphql.settings import GraphQLSettings
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_chain, chain_selection, gql, serving


def no_engine(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Records every engine call, so a test can assert none ran."""
    calls: list[object] = []

    async def record(self, *args, **kwargs):
        calls.append(kwargs)
        raise AssertionError("a refused request ran a query")

    monkeypatch.setattr(SlayerQueryEngine, "execute", record)
    return calls


def _refused(response) -> None:
    assert response.status_code == 400, response.text
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"
    assert "data" not in response.json()


def test_too_many_root_fields(client: TestClient, no_engine: list[object]) -> None:
    fields = " ".join(f"o{i}: orders {{ aggregate {{ count }} }}" for i in range(11))
    _refused(gql(client, f"{{ shop {{ {fields} }} }}"))
    assert no_engine == []


def test_ten_root_fields_pass_validation(client: TestClient) -> None:
    fields = " ".join(f"o{i}: orders {{ aggregate {{ count }} }}" for i in range(10))
    assert gql(client, f"{{ shop {{ {fields} }} }}").status_code == 200


def test_too_many_aliases(client: TestClient, no_engine: list[object]) -> None:
    aliases = " ".join(f"a{i}: id" for i in range(51))
    _refused(gql(client, f"{{ shop {{ orders {{ {aliases} }} }} }}"))
    assert no_engine == []


def test_document_too_large(client: TestClient, no_engine: list[object]) -> None:
    response = gql(client, "{ shop { orders { aggregate { count } } } }" + " " * 64 * 1024)
    _refused(response)
    assert "document exceeds" in response.json()["errors"][0]["message"]
    assert no_engine == []


def test_limits_follow_the_settings(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_ROOT_FIELDS", "1")
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_LIMIT", "3")
    client = serving(create_app(storage=shop))
    _refused(gql(client, "{ shop { a: orders { aggregate { count } } b: orders { aggregate { count } } } }"))
    _refused(gql(client, "{ shop { orders(limit: 4) { aggregate { count } } } }"))
    assert gql(client, "{ shop { orders(limit: 3) { aggregate { count } } } }").status_code == 200


def test_an_invalid_setting_fails_startup(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_ALIASES", "many")
    with pytest.raises(ValueError, match="SLAYER_GRAPHQL_MAX_ALIASES"):
        create_app(storage=shop)


_DEFAULTS = {
    "max_request_bytes": 1_048_576, "max_document_bytes": 65_536, "max_fields": 1_000, "max_root_fields": 10,
    "max_aliases": 50, "max_depth": 5, "default_limit": 10_000, "max_limit": 100_000, "max_rows": 100_000,
    "max_concurrent_fields": 4, "rebuild_backoff_seconds": 10, "max_list_values": 1_000, "max_where_conditions": 100,
    "introspection_cache_bytes": 67_108_864,
}


def test_the_default_settings() -> None:
    assert GraphQLSettings.from_env({}).model_dump() == {**_DEFAULTS, "introspection": True}


@pytest.mark.parametrize("name", list(_DEFAULTS))
def test_each_setting_is_read_from_its_variable(name: str) -> None:
    settings = GraphQLSettings.from_env({f"SLAYER_GRAPHQL_{name.upper()}": str(_DEFAULTS[name] - 1)})
    assert settings.model_dump() == {**_DEFAULTS, name: _DEFAULTS[name] - 1, "introspection": True}


@pytest.mark.parametrize(("raw", "read"), [
    ("2147483647", 2_147_483_647), (" 7 ", 7), ("1", 1), ("2147483648", None), ("0", None), ("-1", None),
    ("1.5", None), ("ten", None),
])
def test_a_setting_is_a_positive_integer_up_to_2147483647(raw: str, read: int | None) -> None:
    environ = {"SLAYER_GRAPHQL_MAX_ROWS": raw}
    if read is None:
        with pytest.raises(ValueError, match="SLAYER_GRAPHQL_MAX_ROWS"):
            GraphQLSettings.from_env(environ)
    else:
        assert GraphQLSettings.from_env(environ).max_rows == read


_ONE_HOP = "{ shop { orders { customers { aggregate { count } } } } }"


def test_too_deep(tmp_path: Path, no_engine: list[object]) -> None:
    client = serving(create_app(storage=build_chain(tmp_path, length=7)))
    _refused(gql(client, "{ chain { c0 { " + chain_selection(6) + " } } }"))
    assert no_engine == []


@pytest.mark.parametrize("argument", ["where: {%s}", "orderBy: [{%s}]"])
def test_too_deep_in_where_and_order_by(tmp_path: Path, no_engine: list[object], argument: str) -> None:
    client = serving(create_app(storage=build_chain(tmp_path, length=8)))
    leaf = "id: {eq: 1}" if argument.startswith("where") else "id: ASC"

    def nested(hops: int) -> str:
        return argument % ("".join(f"c{i}: {{" for i in range(1, hops + 1)) + leaf + "}" * hops)

    _refused(gql(client, "{ chain { c0(" + nested(6) + ") { aggregate { count } } } }"))
    assert no_engine == []
    assert gql(client, "{ chain { c0(" + nested(5) + ") { aggregate { count } } } }").status_code != 400


def test_depth_follows_the_setting(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_DEPTH", "1")
    assert gql(serving(create_app(storage=shop)), _ONE_HOP).status_code == 200
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_DEPTH", "0")
    with pytest.raises(ValueError, match="SLAYER_GRAPHQL_MAX_DEPTH"):
        create_app(storage=shop)


def test_five_hops_pass_by_default(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_chain(tmp_path, length=7)))
    response = gql(client, "{ chain { c0 { " + chain_selection(5) + " } } }")
    assert response.status_code == 200, response.text


def test_aggregate_is_not_a_hop(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_chain(tmp_path, length=7)))
    selection = "".join(f"c{i} {{ " for i in range(1, 6)) + "aggregate { count }" + " }" * 5
    response = gql(client, "{ chain { c0(where: {aggregate: {count: {gt: 0}}}) { " + selection + " } } }")
    assert response.status_code == 200, response.text


def test_a_path_back_to_the_root_dataset(client: TestClient, no_engine: list[object]) -> None:
    response = gql(client, "{ shop { orders { customers { orders { revenue } } } } }")
    _refused(response)
    message = response.json()["errors"][0]["message"]
    assert "customers.orders" in message
    assert "'orders'" in message
    assert no_engine == []


def test_a_revisit_inside_where(client: TestClient, no_engine: list[object]) -> None:
    _refused(gql(client, "{ shop { customers(where: {orders: {customers: {aggregate: {count: {gt: 1}}}}}) "
                         "{ region } } }"))
    assert no_engine == []


def test_a_revisit_inside_a_where_variable(client: TestClient, no_engine: list[object]) -> None:
    query = "query($w: shop_customers_Where) { shop { customers(where: $w) { region } } }"
    _refused(gql(client, query, {"w": {"or": [{"orders": {"customers": {"aggregate": {"count": {"gt": 1}}}}}]}}))
    assert no_engine == []


def test_a_revisit_inside_order_by(client: TestClient, no_engine: list[object]) -> None:
    _refused(gql(client, "{ shop { orders(orderBy: [{customers: {orders: {revenue: ASC}}}]) { id } } }"))
    assert no_engine == []


def test_a_revisit_inside_a_fragment(client: TestClient, no_engine: list[object]) -> None:
    _refused(gql(client, "query { shop { orders { ...F } } } "
                         "fragment F on shop_orders { customers { orders { revenue } } }"))
    assert no_engine == []
