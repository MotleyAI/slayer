"""Aggregation parameters: arguments on the function fields under ``aggregate``, parameter keys in ``where`` and
``orderBy``, the kind of each parameter, and a field with the name of a parameter. Values are those ``POST /query``
gives the same call."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, AggregationParam, DatasetField
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import PARAMETER_AGGREGATIONS, build_parameter_shop, gql, parameter_orders, serving


@pytest.fixture(params=["duckdb", "sqlite"])
def storage(tmp_path: Path, request: pytest.FixtureRequest) -> YAMLStorage:
    return build_parameter_shop(tmp_path, database=request.param)


@pytest.fixture
def client(storage: YAMLStorage, runs: list[dict[str, Any]]) -> TestClient:
    return serving(create_app(storage=storage))


def _orders(client: TestClient, selection: str, variables: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    body = gql(client, "{ shop { %s } }" % selection, variables).json()
    assert "errors" not in body, body
    return body["data"]["shop"]["orders"]


def _rest(client: TestClient, *metrics: str, population: str = "orders", **body: Any) -> list[list[Any]]:
    response = client.post("/query", json={"population": population, "metrics": list(metrics), **body})
    assert response.status_code == 200, response.text
    return [list(row.values()) for row in response.json()["data"]]


def _refused(client: TestClient, selection: str, runs: list[dict[str, Any]]) -> str:
    """The message of a request refused before any query runs."""
    body = gql(client, "{ shop { %s } }" % selection).json()
    assert "data" not in body, body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]
    assert runs == []
    return body["errors"][0]["message"]


def _ran(runs: list[dict[str, Any]]) -> dict[str, Any]:
    [run] = runs
    runs.clear()
    return run


def _metrics(run: dict[str, Any]) -> list[str]:
    return [m.metric for m in run["body"].metrics]


_ARGS = ("query($name: String!) { __type(name: $name) { fields { name args { name description type { name kind "
         "ofType { name } } } } inputFields { name description type { name kind ofType { name } } } "
         "enumValues { name } } }")


def _sdl(ref: dict[str, Any]) -> str:
    return f"{ref['ofType']['name']}!" if ref["kind"] == "NON_NULL" else ref["name"]


def _type(client: TestClient, name: str) -> dict[str, Any] | None:
    return gql(client, _ARGS, {"name": name}).json()["data"]["__type"]


def _arguments(client: TestClient, function: str) -> dict[str, str]:
    """The arguments of a function field under ``aggregate`` of ``orders``, in order, as SDL writes their types."""
    fields = (_type(client, "shop_orders_AggregateFunctions") or {})["fields"]
    return {a["name"]: _sdl(a["type"]) for a in next(f for f in fields if f["name"] == function)["args"]}


def _keys(client: TestClient, name: str) -> dict[str, str]:
    return {f["name"]: _sdl(f["type"]) for f in (_type(client, name) or {})["inputFields"]}


# --- the schema ---


def test_arguments_of_a_custom_aggregation_with_defaults(client: TestClient) -> None:
    assert _arguments(client, "trimmed_mean") == {"low": "Float", "high": "Float"}


def test_a_parameter_with_no_default_is_required(client: TestClient) -> None:
    assert _arguments(client, "share_above") == {"threshold": "Float!"}
    assert list(_arguments(client, "capped_sum").items()) == [("factor", "Float"), ("cap", "Float!")]


def test_a_builtin_with_and_without_a_dataset_default(client: TestClient) -> None:
    assert _arguments(client, "percentile") == {"p": "Float"}
    assert _arguments(client, "percentile_disc") == {"p": "Float!"}


def test_the_same_keys_in_where_and_order_by(client: TestClient) -> None:
    for kind in ("Where", "Order"):
        keys = _keys(client, f"shop_orders_Aggregate{kind}_share_above")
        assert keys.pop("threshold") == "Float!"
        assert {"amount", "quantity"} <= set(keys)
        assert "Float!" not in keys.values()


def test_a_function_without_parameters_is_unchanged(client: TestClient) -> None:
    assert _arguments(client, "sum") == {}
    keys = _keys(client, "shop_orders_AggregateWhere_sum")
    assert set(keys) == {"amount", "quantity", "customer_id"}
    assert all(of.endswith("Filter") for of in keys.values())


def test_a_builtin_field_parameter(client: TestClient) -> None:
    assert _arguments(client, "weighted_avg") == {"weight": "shop_orders_NumericField!"}
    values = {v["name"] for v in (_type(client, "shop_orders_NumericField") or {})["enumValues"]}
    assert values == {"id", "amount", "customer_id", "quantity"}


def test_a_custom_parameter_whose_default_is_a_field(client: TestClient) -> None:
    assert _arguments(client, "per_unit") == {"by": "shop_orders_Field"}
    values = {v["name"] for v in (_type(client, "shop_orders_Field") or {})["enumValues"]}
    assert values == {"id", "status", "amount", "quantity", "ordered_at", "customer_id"}


def _scaled(tmp_path: Path) -> TestClient:
    scaled = Aggregation(name="scaled", expression="sum({value}) * {rate}",
                         params=[AggregationParam(name="rate", sql="1.0 / 3")])
    return serving(create_app(storage=build_parameter_shop(
        tmp_path / "scaled", orders=parameter_orders(aggregations=[*PARAMETER_AGGREGATIONS, scaled]))))


def test_a_custom_parameter_whose_default_is_another_expression(tmp_path: Path, runs: list[dict[str, Any]]) -> None:
    client = _scaled(tmp_path)
    assert _arguments(client, "scaled") == {"rate": "Float"}
    _refused(client, 'orders { aggregate { scaled(rate: "2") { amount } } }', runs)


def test_a_text_field_is_not_a_weight(client: TestClient, runs: list[dict[str, Any]]) -> None:
    _refused(client, "orders { aggregate { weighted_avg(weight: status) { amount } } }", runs)


def test_no_enum_without_a_use(client: TestClient) -> None:
    """``customers`` has only a text field beside its key, so no function with a field parameter holds a field."""
    assert _type(client, "shop_customers_NumericField") is None
    assert _type(client, "shop_customers_Field") is None
    assert _type(client, "shop_orders_NumericField") is not None


def test_a_dataset_named_like_an_enum_type(storage: YAMLStorage) -> None:
    asyncio.run(storage.save_dataset(parameter_orders(name="orders_Field", aggregations=[], relationships=[])))
    client = serving(create_app(storage=storage))
    body = gql(client, "{ _meta { skipped { dataset kind reason } } }").json()
    skipped = {s["dataset"] for s in body["data"]["_meta"]["skipped"]
               if s["kind"] == "dataset" and s["reason"] == "coinciding type names"}
    assert skipped == {"orders", "orders_Field"}


def test_a_default_in_the_description(client: TestClient) -> None:
    fields = (_type(client, "shop_orders_AggregateFunctions") or {})["fields"]
    described = {(f["name"], a["name"]): a["description"] for f in fields for a in f["args"]}
    assert all(described.values())
    assert "default applies: 0." in described[("trimmed_mean", "low")]
    assert "fraction" in described[("percentile", "p")]
    assert "from 0 to 1" in described[("percentile", "p")]
    assert "0.9" in described[("percentile", "p")]
    keys = (_type(client, "shop_orders_AggregateWhere_trimmed_mean") or {})["inputFields"]
    assert "default applies: 0." in next(k["description"] for k in keys if k["name"] == "low")


# --- a field with the name of a parameter ---


def _weighted(tmp_path: Path, *names: str) -> TestClient:
    base = parameter_orders()
    fields = [*base.fields, *(DatasetField(name=n, datatype=DataType.INTEGER, expression="quantity") for n in names)]
    return serving(create_app(storage=build_parameter_shop(tmp_path / "w", orders=parameter_orders(fields=fields))))


def _skipped(client: TestClient, member: str) -> list[dict[str, Any]]:
    body = gql(client, "{ _meta { skipped { dataset member kind reason detail } } }").json()
    return [s for s in body["data"]["_meta"]["skipped"] if s["member"] == member]


def test_a_field_named_weight(tmp_path: Path, runs: list[dict[str, Any]]) -> None:
    client = _weighted(tmp_path, "weight")
    output = {f["name"] for f in (_type(client, "shop_orders_Aggregate_weighted_avg") or {})["fields"]}
    assert "weight" in output
    for kind in ("Where", "Order"):
        assert _keys(client, f"shop_orders_Aggregate{kind}_weighted_avg")["weight"] == "shop_orders_NumericField!"
    [skip] = _skipped(client, "weight")
    assert (skip["kind"], skip["reason"]) == ("field", "collision")
    assert "weighted_avg" in skip["detail"]
    assert "'weight'" in skip["detail"]
    # the field stays selectable, and other functions keep it
    [row] = _orders(client, "orders { aggregate { weighted_avg(weight: quantity) { weight } } }")
    [[want]] = _rest(client, "weighted_avg(orders.weight, weight=orders.quantity)")
    assert row["aggregate"]["weighted_avg"]["weight"] == pytest.approx(want)
    assert "weight" in _keys(client, "shop_orders_AggregateWhere_sum")
    assert "weight" in _keys(client, "shop_orders_Where")


def test_one_field_under_several_functions(tmp_path: Path) -> None:
    base = parameter_orders()
    fields = [*base.fields, DatasetField(name="p", datatype=DataType.INTEGER, expression="quantity")]
    client = serving(create_app(storage=build_parameter_shop(
        tmp_path / "p", orders=parameter_orders(fields=fields, aggregations=[]))))
    [skip] = _skipped(client, "p")
    assert skip["reason"] == "collision"
    names = [skip["detail"].index(fn) for fn in ("percentile,", "percentile_approx,", "percentile_disc ")]
    assert names == sorted(names)


# --- arguments in the selection ---


def test_defaults_both_arguments_and_one_argument(client: TestClient) -> None:
    [row] = _orders(client, "orders { aggregate { a: trimmed_mean { amount } "
                            "b: trimmed_mean(low: 15, high: 100) { amount } c: trimmed_mean(high: 100) { amount } } }")
    got = [row["aggregate"][k]["amount"] for k in "abc"]
    assert got == [75.0, 30.0, 25.0]
    [want] = _rest(client, "trimmed_mean(orders.amount)", "trimmed_mean(orders.amount, low=15, high=100)",
                   "trimmed_mean(orders.amount, high=100)")
    assert got == want


def test_one_argument_set_covers_every_field(client: TestClient, runs: list[dict[str, Any]]) -> None:
    _orders(client, "orders { aggregate { trimmed_mean(high: 100) { amount quantity } } }")
    run = _ran(runs)
    assert _metrics(run) == ["trimmed_mean(orders.amount, high={__slayer_w0})",
                             "trimmed_mean(orders.quantity, high={__slayer_w0})"]
    assert run["variables"] == {"__slayer_w0": 100.0}


def test_a_required_argument(client: TestClient, runs: list[dict[str, Any]]) -> None:
    [row] = _orders(client, "orders { aggregate { share_above(threshold: 40) { amount } } }")
    assert row["aggregate"]["share_above"]["amount"] == 0.5
    assert _rest(client, "share_above(orders.amount, threshold=40)") == [[0.5]]
    run = _ran(runs)
    assert _metrics(run) == ["share_above(orders.amount, threshold={__slayer_w0})"]
    assert run["variables"] == {"__slayer_w0": 40.0}
    assert "threshold" in _refused(client, "orders { aggregate { share_above { amount } } }", runs)


def test_a_builtin_with_an_argument(client: TestClient) -> None:
    [row] = _orders(client, "orders { aggregate { percentile { amount } median: percentile(p: 0.5) { amount } "
                            "percentile_disc(p: 0.5) { amount } } }")
    got = [row["aggregate"][k]["amount"] for k in ("percentile", "median", "percentile_disc")]
    assert [float(v) for v in got] == [175.0, 35.0, 30.0]
    [want] = _rest(client, "percentile(orders.amount)", "percentile(orders.amount, p=0.5)",
                   "percentile_disc(orders.amount, p=0.5)")
    assert [float(v) for v in got] == [float(v) for v in want]


def test_a_field_argument(client: TestClient, runs: list[dict[str, Any]]) -> None:
    [row] = _orders(client, "orders { aggregate { weighted_avg(weight: quantity) { amount } per_unit { amount } "
                            "by_id: per_unit(by: id) { amount } } }")
    metrics = ["weighted_avg(orders.amount, weight=orders.quantity)", "per_unit(orders.amount)",
               "per_unit(orders.amount, by=orders.id)"]
    run = _ran(runs)
    assert _metrics(run) == metrics
    assert run["variables"] == {}
    [want] = _rest(client, *metrics)
    got = [row["aggregate"][k]["amount"] for k in ("weighted_avg", "per_unit", "by_id")]
    assert [float(v) for v in got] == pytest.approx([float(v) for v in want])


def test_a_field_argument_through_a_relationship(client: TestClient, runs: list[dict[str, Any]]) -> None:
    body = gql(client, "{ shop { customers(orderBy: [{region: ASC}]) { region orders { aggregate "
                       "{ weighted_avg(weight: quantity) { amount } } } } } }").json()
    assert "errors" not in body, body
    metric = "weighted_avg(customers.orders.amount, weight=customers.orders.quantity)"
    assert _metrics(_ran(runs)) == [metric]
    want = _rest(client, metric, population="customers", dimensions=["customers.region"],
                 order=[{"field": "customers.region", "direction": "asc"}])
    got = [[r["region"], r["orders"]["aggregate"]["weighted_avg"]["amount"]] for r in body["data"]["shop"]["customers"]]
    assert got == [[region, pytest.approx(float(value))] for region, value in want]


def test_two_argument_sets_grouped_by_a_dimension(client: TestClient) -> None:
    rows = _orders(client, "orders(orderBy: [{status: ASC}]) { status aggregate { all: trimmed_mean { amount } "
                           "mid: trimmed_mean(low: 15, high: 100) { amount } } }")
    assert rows == [{"status": "open", "aggregate": {"all": {"amount": 90.0}, "mid": {"amount": 30.0}}},
                    {"status": "paid", "aggregate": {"all": {"amount": 67.5}, "mid": {"amount": 30.0}}}]


def test_an_argument_as_a_graphql_variable(client: TestClient, runs: list[dict[str, Any]]) -> None:
    document = "query ($hi: Float) { shop { orders { aggregate { trimmed_mean(high: $hi) { amount } } } } }"
    given = gql(client, document, {"hi": 100}).json()
    assert given["data"]["shop"]["orders"][0]["aggregate"]["trimmed_mean"]["amount"] == 25.0
    assert _metrics(_ran(runs)) == ["trimmed_mean(orders.amount, high={__slayer_w0})"]
    absent = gql(client, document).json()
    assert absent["data"]["shop"]["orders"][0]["aggregate"]["trimmed_mean"]["amount"] == 75.0
    assert _metrics(_ran(runs)) == ["trimmed_mean(orders.amount)"]
    null = gql(client, "{ shop { orders { aggregate { trimmed_mean(high: null) { amount } } } } }").json()
    assert null["data"]["shop"]["orders"][0]["aggregate"]["trimmed_mean"]["amount"] == 75.0


def test_equal_calls_under_two_aliases_are_one_metric(client: TestClient, runs: list[dict[str, Any]]) -> None:
    [row] = _orders(client, "orders { aggregate { a: trimmed_mean(high: 100) { amount } "
                            "b: trimmed_mean(high: 100.0, low: null) { amount } } }")
    assert row["aggregate"] == {"a": {"amount": 25.0}, "b": {"amount": 25.0}}
    assert _metrics(_ran(runs)) == ["trimmed_mean(orders.amount, high={__slayer_w0})"]


def test_a_value_only_the_engine_refuses(client: TestClient) -> None:
    body = gql(client, "{ shop { orders { aggregate { percentile(p: 1.5) { amount } } } customers { region } } }").json()
    assert body["data"]["shop"]["orders"] is None
    assert len(body["data"]["shop"]["customers"]) == 2
    [error] = body["errors"]
    assert error["extensions"]["code"] == "BAD_QUERY"
    assert error["path"] == ["shop", "orders"]
    rest = client.post("/query", json={"population": "orders", "metrics": ["percentile(orders.amount, p=1.5)"]})
    assert rest.status_code == 400
    assert "must be in [0, 1]" in rest.text
    assert "must be in [0, 1]" in error["message"]
    assert "__slayer_" not in error["message"]


def test_an_unknown_argument_and_a_wrong_type(client: TestClient, runs: list[dict[str, Any]]) -> None:
    assert "top" in _refused(client, "orders { aggregate { trimmed_mean(top: 5) { amount } } }", runs)
    _refused(client, 'orders { aggregate { trimmed_mean(high: "abc") { amount } } }', runs)


def test_a_field_parameter_takes_the_type_of_its_default(client: TestClient) -> None:
    """``per_unit`` is typed from its default field; a declared ``datatype`` fixes the type for every call."""
    of = next(f for f in (_type(client, "shop_orders_Aggregate_per_unit") or {})["fields"] if f["name"] == "amount")
    assert of["args"] == []
    [row] = _orders(client, "orders { aggregate { per_unit(by: amount) { quantity } } }")
    [[want]] = _rest(client, "per_unit(orders.quantity, by=orders.amount)")
    assert row["aggregate"]["per_unit"]["quantity"] == pytest.approx(float(want))


# --- parameters in where and orderBy ---


def test_a_filter_with_a_parameter(client: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _orders(client, "orders(where: {aggregate: {share_above: {threshold: 40, amount: {gt: 0.3}}}}, "
                           "orderBy: [{status: ASC}]) { status }")
    run = _ran(runs)
    assert run["body"].filters == ["share_above(orders.amount, threshold={__slayer_w0}) > {__slayer_w1}"]
    assert run["variables"] == {"__slayer_w0": 40.0, "__slayer_w1": 0.3}
    want = _rest(client, dimensions=["orders.status"], filters=["share_above(orders.amount, threshold=40) > 0.3"],
                 order=[{"field": "orders.status", "direction": "asc"}])
    assert [[r["status"]] for r in rows] == want


def test_an_order_with_a_parameter(client: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _orders(client, "orders(orderBy: [{aggregate: {trimmed_mean: {high: 100, amount: DESC}}}]) { status }")
    assert [r["status"] for r in rows] == ["open", "paid"]
    order = _ran(runs)["body"].order
    assert (order[0].field, str(order[0].direction)) == ("trimmed_mean(orders.amount, high={__slayer_w0})", "desc")
    assert [o.field for o in order[1:]] == ["orders.status"]


def test_defaults_without_a_parameter_key(client: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _orders(client, "orders(where: {aggregate: {trimmed_mean: {amount: {gt: 70}}}}) { status }")
    assert _ran(runs)["body"].filters == ["trimmed_mean(orders.amount) > {__slayer_w0}"]
    assert [[r["status"]] for r in rows] == _rest(
        client, dimensions=["orders.status"], filters=["trimmed_mean(orders.amount) > 70"]) == [["open"]]


def test_a_required_parameter_key(client: TestClient, runs: list[dict[str, Any]]) -> None:
    message = _refused(client, "orders(where: {aggregate: {share_above: {amount: {gt: 0.3}}}}) { status }", runs)
    assert "threshold" in message


def test_the_same_call_in_the_selection_and_the_filter(client: TestClient, runs: list[dict[str, Any]]) -> None:
    _orders(client, "orders(where: {aggregate: {share_above: {threshold: 40, amount: {gt: 0.3}}}}) "
                    "{ status aggregate { share_above(threshold: 40) { amount } } }")
    run = _ran(runs)
    assert _metrics(run) == ["share_above(orders.amount, threshold={__slayer_w0})"]
    assert run["body"].filters == ["share_above(orders.amount, threshold={__slayer_w0}) > {__slayer_w1}"]


def test_parameter_keys_and_no_leaf_in_order_by(client: TestClient, runs: list[dict[str, Any]]) -> None:
    message = _refused(client, "orders(orderBy: [{aggregate: {trimmed_mean: {high: 100}}}]) { status }", runs)
    assert "shop.orders" in message
    assert "names no key" in message


def test_parameter_keys_and_no_field_in_where(client: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _orders(client, "orders(where: {aggregate: {trimmed_mean: {high: 100}}}) { status }")
    assert len(rows) == 2
    assert not _ran(runs)["body"].filters


def test_two_field_keys_share_the_parameter(client: TestClient, runs: list[dict[str, Any]]) -> None:
    _orders(client, "orders(where: {aggregate: {trimmed_mean: {high: 100, amount: {gt: 20}, quantity: {lt: 3}}}}) "
                    "{ status }")
    run = _ran(runs)
    assert run["body"].filters == ["trimmed_mean(orders.amount, high={__slayer_w0}) > {__slayer_w1} and "
                                  "trimmed_mean(orders.quantity, high={__slayer_w0}) < {__slayer_w2}"]
    assert run["variables"] == {"__slayer_w0": 100.0, "__slayer_w1": 20.0, "__slayer_w2": 3.0}


def test_parameter_keys_are_not_conditions(client: TestClient, runs: list[dict[str, Any]]) -> None:
    def entries(count: int) -> str:
        return ", ".join("{aggregate: {trimmed_mean: {high: 100, amount: {gt: %d}}}}" % n for n in range(count))

    _orders(client, "orders(where: {or: [%s]}) { status }" % entries(100))
    assert len(runs) == 1
    runs.clear()
    assert "100" in _refused(client, "orders(where: {or: [%s]}) { status }" % entries(101), runs)


# --- the parameters the engine reads ---


_DATABASES = pytest.mark.parametrize("database", ["duckdb", "sqlite"])
_PLUS = "sum({value}) + {__x}"


def _with(base: Path, *aggregations: Aggregation, database: str = "duckdb") -> TestClient:
    return serving(create_app(storage=build_parameter_shop(
        base / "with", database=database, orders=parameter_orders(aggregations=[*PARAMETER_AGGREGATIONS, *aggregations]))))


def _functions(client: TestClient) -> set[str]:
    return {f["name"] for f in (_type(client, "shop_orders_AggregateFunctions") or {})["fields"]}


def _the_rest_stays(client: TestClient) -> None:
    assert {"count", "sum", "trimmed_mean", "share_above", "capped_sum", "per_unit", "percentile"} <= _functions(client)
    assert {f["name"] for f in (_type(client, "Namespace_shop") or {})["fields"]} == {"orders", "customers"}
    [row] = _orders(client, "orders { aggregate { trimmed_mean { amount } } }")
    assert row["aggregate"]["trimmed_mean"]["amount"] == 75.0


def _value(client: TestClient, function: str, *, call: str, arguments: str = "") -> None:
    """The ``amount`` of ``function`` under ``aggregate`` equals ``POST /query`` for ``call``."""
    [row] = _orders(client, "orders { aggregate { %s%s { amount } } }" % (function, arguments))
    [[want]] = _rest(client, call)
    assert float(row["aggregate"][function]["amount"]) == pytest.approx(float(want))


@_DATABASES
def test_a_placeholder_inside_a_comment_is_no_parameter(tmp_path: Path, database: str) -> None:
    client = _with(tmp_path, Aggregation(name="noted", expression="sum({value}) /* {note} */"), database=database)
    assert _arguments(client, "noted") == {}
    _value(client, "noted", call="noted(orders.amount)")


@_DATABASES
def test_a_placeholder_with_spaces_is_a_parameter(tmp_path: Path, database: str) -> None:
    client = _with(tmp_path, Aggregation(name="raised", expression="sum({value}) + { step }"), database=database)
    assert _arguments(client, "raised") == {"step": "Float!"}
    _value(client, "raised", arguments="(step: 1)", call="raised(orders.amount, step=1)")


@_DATABASES
def test_a_defaulted_parameter_graphql_cannot_name(tmp_path: Path, database: str) -> None:
    plus = Aggregation(name="plus", expression=_PLUS, params=[AggregationParam(name="__x", sql="1")])
    client = _with(tmp_path, plus, database=database)
    assert _arguments(client, "plus") == {}
    for kind in ("Where", "Order"):
        assert "__x" not in _keys(client, f"shop_orders_Aggregate{kind}_plus")
    _value(client, "plus", call="plus(orders.amount)")
    assert _skipped(client, "plus") == []
    _the_rest_stays(client)


def test_a_required_parameter_graphql_cannot_name(tmp_path: Path) -> None:
    client = _with(tmp_path, Aggregation(name="plus", expression=_PLUS))
    assert "plus" not in _functions(client)
    [skip] = _skipped(client, "plus")
    assert (skip["dataset"], skip["kind"], skip["reason"]) == ("orders", "aggregation", "invalid name")
    assert "__x" in skip["detail"]
    _the_rest_stays(client)


def _unreadable(base: Path, *, database: str) -> TestClient:
    """The scenario data with ``escaped``, whose expression the dialect of ``database`` cannot tokenize: saved while
    the datasource was MySQL, which reads it."""
    storage = build_parameter_shop(base / "unreadable", database=database)
    source = asyncio.run(storage.get_datasource("shop"))
    assert source is not None
    escaped = Aggregation(name="escaped", expression="sum({value}) + 'a\\'b'")

    async def store() -> None:
        await storage.save_datasource(source.model_copy(update={"type": "mysql"}))
        await storage.save_dataset(parameter_orders(aggregations=[*PARAMETER_AGGREGATIONS, escaped]))
        await storage.save_datasource(source)

    asyncio.run(store())
    return serving(create_app(storage=storage))


@_DATABASES
def test_an_aggregation_whose_expression_cannot_be_read(tmp_path: Path, database: str) -> None:
    client = _unreadable(tmp_path, database=database)
    assert "escaped" not in _functions(client)
    [skip] = _skipped(client, "escaped")
    assert (skip["dataset"], skip["kind"], skip["reason"]) == ("orders", "aggregation", "failed to build")
    _the_rest_stays(client)


def test_a_field_named_like_a_parameter_is_not_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.DEBUG, logger="slayer.graphql"):
        client = _weighted(tmp_path, "weight", "not")
        assert [s["reason"] for s in _skipped(client, "weight")] == ["collision"]
    logged = [r.getMessage() for r in caplog.records]
    assert any("'not' skipped" in m for m in logged)
    assert not any("'weight' skipped" in m for m in logged)
