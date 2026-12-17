"""Query variables: the ``variables`` argument of a dataset root field, the datasets it brings into the schema, and
the answer of ``POST /query`` for the variables of a dataset read through a relationship."""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from graphql import GraphQLInputObjectType

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.graphql.names import fields_needing_variables, graphql_names
from slayer.graphql.types import build_schema
from tests._graphql_fixtures import (
    VARIABLE_DEFAULTS,
    VARIABLE_METRICS,
    build_parameter_shop,
    gql,
    parameter_customers,
    parameter_orders,
    region_customers,
    serving,
    variable_orders,
)
from tests._field_builders import native

_GIVEN = 'max_amount: 1000, wanted: "paid"'
_BOTH = ("SQLITE", "DUCKDB")
#: The variables input fields that only ``orders``' saved metrics use: all nullable.
_METRIC_ONLY = {"floor": "Value", "min_amount": "Value", "max_amount": "Value", "wanted": "Value"}


def _client(base: Path, **datasets: Any) -> TestClient:
    return serving(create_app(storage=build_parameter_shop(base, **{"orders": variable_orders(), **datasets})))


@pytest.fixture
def client(tmp_path: Path, runs: list[dict[str, Any]]) -> TestClient:
    return _client(tmp_path)


@pytest.fixture
def regional(tmp_path: Path, runs: list[dict[str, Any]]) -> TestClient:
    """A client whose ``customers`` has the ``region`` filter with no default."""
    return _client(tmp_path, customers=region_customers())


def _rows(client: TestClient, selection: str, *, field: str = "orders") -> list[dict[str, Any]]:
    body = gql(client, "{ shop { %s } }" % selection).json()
    assert "errors" not in body, body
    return body["data"]["shop"][field]


def _rest(client: TestClient, **body: Any) -> list[list[Any]]:
    response = client.post("/query", json={"population": "orders", **body})
    assert response.status_code == 200, response.text
    return [list(row.values()) for row in response.json()["data"]]


def _refused(client: TestClient, selection: str, runs: list[dict[str, Any]]) -> str:
    body = gql(client, "{ shop { %s } }" % selection).json()
    assert "data" not in body, body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]
    assert runs == []
    return body["errors"][0]["message"]


def _ran(runs: list[dict[str, Any]]) -> dict[str, Any]:
    [run] = runs
    runs.clear()
    return run


_INPUT = ("query($name: String!) { __type(name: $name) { inputFields { name description type { name kind "
          "ofType { name } } } fields { name args { name description type { name kind ofType { name } } } } } }")


def _sdl(ref: dict[str, Any]) -> str:
    return f"{ref['ofType']['name']}!" if ref["kind"] == "NON_NULL" else ref["name"]


def _input(client: TestClient, dataset: str) -> dict[str, str] | None:
    found = gql(client, _INPUT, {"name": f"shop_{dataset}_Variables"}).json()["data"]["__type"]
    return None if found is None else {f["name"]: _sdl(f["type"]) for f in found["inputFields"]}


def _root_arguments(client: TestClient, dataset: str) -> dict[str, dict[str, Any]]:
    fields = gql(client, _INPUT, {"name": "Namespace_shop"}).json()["data"]["__type"]["fields"]
    return {a["name"]: a for f in fields if f["name"] == dataset for a in f["args"]}


async def _unused(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError("building the schema runs no query")


def _skipped(client: TestClient) -> list[dict[str, Any]]:
    return gql(client, "{ _meta { skipped { dataset member reason detail } } }").json()["data"]["_meta"]["skipped"]


# --- the schema ---


def test_required_and_optional_variables(client: TestClient) -> None:
    argument = _root_arguments(client, "orders")["variables"]
    assert _sdl(argument["type"]) == "shop_orders_Variables"
    assert argument["description"]
    assert _input(client, "orders") == _METRIC_ONLY
    assert _skipped(client) == []


def test_a_variable_of_the_root_datasets_sql_with_no_default(tmp_path: Path) -> None:
    client = _client(tmp_path, orders=variable_orders(filters=["status <> '{excluded}'"]))
    assert _sdl(_root_arguments(client, "orders")["variables"]["type"]) == "shop_orders_Variables!"
    assert _input(client, "orders") == {**_METRIC_ONLY, "excluded": "Value!"}


def test_all_variables_have_defaults(tmp_path: Path) -> None:
    orders = variable_orders(query_variables={"floor": 25, "min_amount": 0, "max_amount": 1000, "wanted": "paid"})
    client = _client(tmp_path, orders=orders)
    assert _sdl(_root_arguments(client, "orders")["variables"]["type"]) == "shop_orders_Variables"
    assert set((_input(client, "orders") or {}).values()) == {"Value"}
    assert _rows(client, "orders { big_orders }") == [{"big_orders": 4}]


def test_no_variables_no_argument(tmp_path: Path) -> None:
    client = _client(tmp_path, orders=parameter_orders())
    assert "variables" not in _root_arguments(client, "orders")
    assert "variables" not in _root_arguments(client, "customers")
    assert _input(client, "orders") is None


def test_a_reached_datasets_variable_is_optional(regional: TestClient) -> None:
    assert (_input(regional, "orders") or {})["region"] == "Value"
    assert _input(regional, "customers") == {"region": "Value!", **_METRIC_ONLY}
    assert _sdl(_root_arguments(regional, "customers")["variables"]["type"]) == "shop_customers_Variables!"


@pytest.mark.parametrize("database", ["duckdb", "sqlite"])
def test_saved_metrics_that_read_a_variable_with_no_default_are_typed(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, database: str,
) -> None:
    with caplog.at_level(logging.WARNING, logger="slayer.graphql"):
        client = serving(create_app(storage=build_parameter_shop(tmp_path, database=database,
                                                                 orders=variable_orders())))
        fields = gql(client, '{ __type(name: "shop_orders") { fields { name type { name } } } }').json()
    types = {f["name"]: f["type"]["name"] for f in fields["data"]["__type"]["fields"]}
    assert {m: types[m] for m in ("revenue", "big_orders", "status_revenue", "band_orders")} == {
        "revenue": "Decimal", "big_orders": "Long", "status_revenue": "Decimal", "band_orders": "Long"}
    assert [r for r in caplog.records if "has no returned type" in r.getMessage()] == []


def test_metric_fields_take_no_arguments(client: TestClient) -> None:
    fields = gql(client, _INPUT, {"name": "shop_orders"}).json()["data"]["__type"]["fields"]
    assert next(f for f in fields if f["name"] == "big_orders")["args"] == []


def test_a_dataset_that_needs_a_variable(tmp_path: Path, runs: list[dict[str, Any]]) -> None:
    storage = build_parameter_shop(tmp_path)
    asyncio.run(storage.save_dataset(parameter_orders(
        name="big_orders", sql_table=None, sql="SELECT * FROM orders WHERE amount > {min_amount}", relationships=[],
        aggregations=[])))
    client = serving(create_app(storage=storage))
    assert _sdl(_root_arguments(client, "big_orders")["variables"]["type"]) == "shop_big_orders_Variables!"
    assert _input(client, "big_orders") == {"min_amount": "Value!"}
    rows = _rows(client, "big_orders(variables: {min_amount: 35}) { aggregate { count } }", field="big_orders")
    assert rows == [{"aggregate": {"count": 3}}]


@pytest.mark.parametrize("default", [None, 10])
def test_a_variable_graphql_cannot_name(tmp_path: Path, default: int | None) -> None:
    """With no default the dataset is skipped; with one it is exposed without the variable, and the default runs."""
    storage = build_parameter_shop(tmp_path)
    asyncio.run(storage.save_dataset(parameter_orders(
        name="big_orders", sql_table=None, sql="SELECT * FROM orders WHERE amount > {__min}", relationships=[],
        aggregations=[], query_variables={} if default is None else {"__min": default})))
    client = serving(create_app(storage=storage))
    reasons = [s["reason"] for s in _skipped(client) if s["dataset"] == "big_orders"]
    if default is None:
        assert _root_arguments(client, "big_orders") == {}
        assert gql(client, "{ shop { big_orders { id } } }").json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"
        assert reasons == ["needs a variable"]
        return
    assert reasons == []
    assert "variables" not in _root_arguments(client, "big_orders")
    assert _rows(client, "big_orders { aggregate { count } }", field="big_orders") == [{"aggregate": {"count": 5}}]


@pytest.mark.parametrize("declared", [{"bad-name": 1}, {"__lim": 3}])
def test_a_declared_variable_graphql_cannot_name(tmp_path: Path, declared: dict[str, int]) -> None:
    """``bad-name`` is used by nothing; ``__lim`` by a saved metric, whose query takes the default."""
    metrics = [DatasetMetric(name="revenue", expression="sum(amount)"), *VARIABLE_METRICS]
    if "__lim" in declared:
        metrics.append(DatasetMetric(name="limited", expression="count(*) FILTER (WHERE id <= {__lim})"))
    client = _client(tmp_path, orders=variable_orders(metrics=metrics, query_variables={**VARIABLE_DEFAULTS, **declared}))
    assert _input(client, "orders") == _METRIC_ONLY
    assert _skipped(client) == []
    if "__lim" in declared:
        assert _rows(client, "orders(variables: {%s}) { limited }" % _GIVEN) == [{"limited": 3}]
        assert _rest(client, metrics=["orders.limited"], variables={"max_amount": 1000, "wanted": "paid"}) == [[3]]


def test_a_default_that_is_a_date() -> None:
    """A stored default can be a date, as YAML reads an unquoted ``2026-01-01``."""
    since = DatasetMetric(name="recent", expression="count(*) FILTER (WHERE ordered_at >= '{since}')")
    orders = parameter_orders(metrics=[since], query_variables={"since": dt.date(2026, 1, 1)})
    datasets = {"shop": [orders, parameter_customers()]}
    built = build_schema(datasets_by_datasource=datasets, names=graphql_names(datasets), returned={}, granularities={},
                         failed=[], resolve=_unused)
    variables = built.graphql_schema.get_type("shop_orders_Variables")
    assert isinstance(variables, GraphQLInputObjectType)
    assert '"2026-01-01"' in (variables.fields["since"].description or "")


def test_a_variable_names_its_default_and_its_dataset(regional: TestClient) -> None:
    found = gql(regional, _INPUT, {"name": "shop_orders_Variables"}).json()["data"]["__type"]["inputFields"]
    described = {f["name"]: f["description"] for f in found}
    assert all(described.values())
    assert "default applies: 25." in described["floor"]
    assert "customers" in described["region"]
    assert "a query that reads it needs the value" in described["region"]
    assert "band_orders" in described["max_amount"]
    assert "needs the value" in described["max_amount"]


def _described(client: TestClient, type_name: str) -> dict[str, str]:
    found = gql(client, _INPUT, {"name": type_name}).json()["data"]["__type"]["inputFields"]
    return {f["name"]: f["description"] for f in found}


def test_a_metric_variable_names_its_metrics(regional: TestClient) -> None:
    root, reached = _described(regional, "shop_orders_Variables")["wanted"], \
        _described(regional, "shop_customers_Variables")["wanted"]
    for text in (root, reached):
        assert "status_revenue" in text, text
        assert "needs the value" in text, text
    assert "orders" in reached, reached


# --- requests ---


def test_a_default_and_a_replaced_default(client: TestClient) -> None:
    assert _rows(client, "orders(variables: {%s}) { big_orders }" % _GIVEN) == [{"big_orders": 4}]
    assert _rows(client, "orders(variables: {%s, floor: 100}) { big_orders }" % _GIVEN) == [{"big_orders": 2}]
    given = {"max_amount": 1000, "wanted": "paid"}
    assert _rest(client, metrics=["orders.big_orders"], variables=given) == [[4]]
    assert _rest(client, metrics=["orders.big_orders"], variables={**given, "floor": 100}) == [[2]]
    assert _rows(client, "orders(variables: {%s, floor: null}) { big_orders }" % _GIVEN) == [{"big_orders": 4}]


def test_several_variables_and_several_metrics(client: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _rows(client, 'orders(variables: {floor: 100, max_amount: 100, wanted: "paid"}) '
                         "{ big_orders band_orders status_revenue }")
    assert rows == [{"big_orders": 2, "band_orders": 4, "status_revenue": "270.00"}]
    assert _ran(runs)["variables"] == {"floor": 100, "max_amount": 100, "wanted": "paid"}


def _bad_query(client: TestClient, selection: str, *, field: str, **rest: Any) -> str:
    """The ``BAD_QUERY`` message of a ``null`` root field, which carries the 400 text ``POST /query`` gives ``rest``."""
    body = gql(client, "{ shop { %s } }" % selection).json()
    assert body["data"]["shop"][field] is None
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", field])
    response = client.post("/query", json=rest)
    assert response.status_code == 400
    assert response.json()["detail"] in error["message"]
    return error["message"]


def test_a_required_variable_is_missing(client: TestClient) -> None:
    assert len(_rows(client, "orders { status }")) == 2
    message = _bad_query(client, "orders { status status_revenue }", field="orders", population="orders",
                         dimensions=["orders.status"], metrics=["orders.status_revenue"])
    assert "Undefined variable 'wanted'" in message


def test_stand_ins_never_reach_a_request(client: TestClient) -> None:
    message = _bad_query(client, "orders { status_revenue }", field="orders", population="orders",
                         metrics=["orders.status_revenue"])
    assert "Undefined variable 'wanted'" in message


def test_a_metric_with_a_variable_in_where_and_order_by(client: TestClient) -> None:
    rows = _rows(client, "orders(variables: {floor: 100, %s}, where: {big_orders: {gt: 0}}, "
                         "orderBy: [{big_orders: DESC}, {status: ASC}]) { status big_orders }" % _GIVEN)
    want = _rest(client, dimensions=["orders.status"], metrics=["orders.big_orders"],
                 filters=["orders.big_orders > 0"],
                 order=[{"field": "orders.big_orders", "direction": "desc"},
                        {"field": "orders.status", "direction": "asc"}],
                 variables={"floor": 100, "max_amount": 1000, "wanted": "paid"})
    assert [[r["status"], r["big_orders"]] for r in rows] == want
    assert len(rows) == 2


def test_two_root_fields_with_two_values(client: TestClient, runs: list[dict[str, Any]]) -> None:
    body = gql(client, '{ shop { paid: orders(variables: {max_amount: 1000, wanted: "paid"}) { status_revenue } '
                       'open: orders(variables: {max_amount: 1000, wanted: "open"}) { status_revenue } } }').json()
    assert body["data"]["shop"] == {"paid": [{"status_revenue": "270.00"}], "open": [{"status_revenue": "180.00"}]}
    assert sorted(run["variables"]["wanted"] for run in runs) == ["open", "paid"]


def test_a_value_the_engine_refuses(client: TestClient) -> None:
    body = gql(client, '{ shop { orders(variables: {floor: "abc", %s}) { big_orders } } }' % _GIVEN).json()
    assert body["data"]["shop"]["orders"] is None
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", "orders"])
    rest = client.post("/query", json={"population": "orders", "metrics": ["orders.big_orders"],
                                       "variables": {"floor": "abc", "max_amount": 1000, "wanted": "paid"}})
    assert rest.status_code == 400
    assert "holds the text 'abc' in a number or boolean slot" in rest.text
    assert "holds the text 'abc' in a number or boolean slot" in error["message"]


def test_variables_beside_filter_operands(client: TestClient, runs: list[dict[str, Any]]) -> None:
    _rows(client, 'orders(variables: {floor: 100, %s}, where: {status: {eq: "paid"}}) { big_orders }' % _GIVEN)
    assert _ran(runs)["variables"] == {"floor": 100, "max_amount": 1000, "wanted": "paid", "__slayer_w0": "paid"}


def test_a_list_variable(tmp_path: Path, runs: list[dict[str, Any]]) -> None:
    picked = DatasetMetric(name="picked", expression="count(*) FILTER (WHERE id IN {ids})")
    client = _client(tmp_path, orders=variable_orders(
        metrics=[*VARIABLE_METRICS, picked], query_variables={"floor": 25, "min_amount": 0, "ids": [1]}))
    assert _rows(client, "orders(variables: {ids: [1, 2, 3], %s}) { picked }" % _GIVEN) == [{"picked": 3}]
    assert _ran(runs)["variables"]["ids"] == [1, 2, 3]
    assert _rest(client, metrics=["orders.picked"],
                 variables={"ids": [1, 2, 3], "max_amount": 1000, "wanted": "paid"}) == [[3]]
    assert _rows(client, "orders(variables: {%s}) { picked }" % _GIVEN) == [{"picked": 1}]
    runs.clear()
    long = ", ".join(str(n) for n in range(1001))
    message = _refused(client, "orders(variables: {ids: [%s], %s}) { picked }" % (long, _GIVEN), runs)
    assert "shop.orders" in message
    assert "1000" in message


# --- a related dataset's variables ---


_BY_REGION = "orders(variables: {%s}, orderBy: [{customers: {region: ASC}}]) { customers { region } big_orders }"


def _by_region(client: TestClient, **variables: Any) -> list[list[Any]]:
    return _rest(client, dimensions=["orders.customers.region"], metrics=["orders.big_orders"],
                 order=[{"field": "orders.customers.region", "direction": "asc"}],
                 variables={"max_amount": 1000, "wanted": "paid", **variables})


def test_the_variable_is_given(regional: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _rows(regional, _BY_REGION % (_GIVEN + ', region: "EU"'))
    assert _ran(runs)["variables"]["region"] == "EU"
    assert [[r["customers"]["region"], r["big_orders"]] for r in rows] == _by_region(regional, region="EU")
    assert {r["customers"]["region"] for r in rows} == {"EU", None}


def test_the_variable_has_a_default(tmp_path: Path, runs: list[dict[str, Any]]) -> None:
    client = _client(tmp_path, customers=region_customers(query_variables={"region": "EU"}))
    rows = _rows(client, _BY_REGION % _GIVEN)
    assert "region" not in _ran(runs)["variables"]
    got = [[r["customers"]["region"], r["big_orders"]] for r in rows]
    assert got == _by_region(client) == _by_region(client, region="EU")


def test_the_variable_is_missing(regional: TestClient) -> None:
    message = _bad_query_running_no_sql(regional, _BY_REGION % _GIVEN)
    rest = regional.post("/query", json={
        "population": "orders", "dimensions": ["orders.customers.region"], "metrics": ["orders.big_orders"],
        "order": [{"field": "orders.customers.region", "direction": "asc"}],
        "variables": {"max_amount": 1000, "wanted": "paid"}})
    assert rest.status_code == 400, rest.text
    assert "Undefined variable 'region'" in rest.text
    assert "Undefined variable 'region'" in message


def test_the_related_dataset_is_not_read(regional: TestClient, runs: list[dict[str, Any]]) -> None:
    rows = _rows(regional, "orders(variables: {%s}) { status big_orders }" % _GIVEN)
    assert len(rows) == 2
    assert "region" not in _ran(runs)["variables"]


def test_a_metric_with_a_variable_through_a_relationship(regional: TestClient) -> None:
    # EU orders 10 20 150 200
    for floor, expected in ((None, 2), (100, 2), (15, 3)):
        given = "" if floor is None else f", floor: {floor}"
        rows = _rows(regional, 'customers(variables: {region: "EU"%s}) { region orders { big_orders } }' % given,
                     field="customers")
        variables = {"region": "EU", **({} if floor is None else {"floor": floor})}
        response = regional.post("/query", json={"population": "customers", "dimensions": ["customers.region"],
                                                 "metrics": ["customers.orders.big_orders"], "variables": variables})
        assert response.status_code == 200, response.text
        want = [list(row.values()) for row in response.json()["data"]]
        assert [[r["region"], r["orders"]["big_orders"]] for r in rows] == want == [["EU", expected]]
    message = _bad_query(regional, 'customers(variables: {region: "EU"}) { region orders { status_revenue } }',
                         field="customers", population="customers", dimensions=["customers.region"],
                         metrics=["customers.orders.status_revenue"], variables={"region": "EU"})
    assert "Undefined variable 'wanted'" in message


def test_a_reached_datasets_metric_variables_are_not_fields(regional: TestClient) -> None:
    assert _input(regional, "customers") == {"region": "Value!", **_METRIC_ONLY}


def test_aggregating_a_related_dataset_needs_none_of_its_metric_variables(regional: TestClient) -> None:
    rows = _rows(regional, 'customers(variables: {region: "EU"}) { region orders { aggregate '
                           "{ count sum { amount } } } }", field="customers")
    response = regional.post("/query", json={
        "population": "customers", "dimensions": ["customers.region"],
        "metrics": ["count(customers.orders.*)", "sum(customers.orders.amount)"], "variables": {"region": "EU"}})
    assert response.status_code == 200, response.text
    [want] = [list(row.values()) for row in response.json()["data"]]
    [row] = rows
    got = [row["region"], row["orders"]["aggregate"]["count"], float(row["orders"]["aggregate"]["sum"]["amount"])]
    assert got == [want[0], want[1], float(want[2])] == ["EU", 4, 380.0]


def test_a_metric_without_a_variable_through_a_relationship(regional: TestClient, tmp_path: Path) -> None:
    selection = 'customers(variables: {region: "EU"}) { region orders { revenue } }'
    rows = _rows(regional, selection, field="customers")
    plain = _client(tmp_path / "plain", orders=parameter_orders(), customers=region_customers())
    assert rows == _rows(plain, selection, field="customers")
    assert float(rows[0]["orders"]["revenue"]) == 380.0


def test_parameter_customers_have_no_variables(tmp_path: Path) -> None:
    client = _client(tmp_path, customers=parameter_customers())
    assert "region" not in (_input(client, "orders") or {})


# --- a variable that only a field uses ---


def _bad_query_running_no_sql(client: TestClient, selection: str, *, field: str = "orders") -> str:
    """The message of the ``BAD_QUERY`` error ``selection`` gets; no SQL reaches the database."""
    executed: list[Any] = []

    async def _spy(self: Any, *args: Any, **kwargs: Any) -> Any:
        executed.append(args)
        raise AssertionError("SQL executed")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(SlayerSQLClient, "execute", _spy)
        body = gql(client, "{ shop { %s } }" % selection).json()
    assert executed == []
    assert body["data"]["shop"][field] is None, body
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", field])
    return error["message"]


def _with_field(dataset: Any, name: str, sql: str) -> Any:
    field = DatasetField(name=name, datatype=DataType.STRING, expression=native(sql, _BOTH))
    return dataset.model_copy(update={"fields": [*dataset.fields, field]})


def test_a_related_field_that_uses_a_variable(tmp_path: Path) -> None:
    client = _client(tmp_path, customers=_with_field(parameter_customers(), "tagged", "region || '{tag}'"))
    rows = _rows(client, _BY_REGION % _GIVEN)
    assert [[r["customers"]["region"], r["big_orders"]] for r in rows] == _by_region(client)
    message = _bad_query_running_no_sql(client, "orders(variables: {%s}) { customers { tagged } big_orders }" % _GIVEN)
    assert "Undefined variable 'tag'" in message


def test_a_variable_that_only_a_field_uses_is_optional(tmp_path: Path) -> None:
    client = _client(tmp_path, orders=_with_field(variable_orders(), "scaled", "amount * {k}"))
    assert (_input(client, "orders") or {})["k"] == "Value"
    assert len(_rows(client, "orders(variables: {%s}) { status }" % _GIVEN)) == 2
    message = _bad_query_running_no_sql(client, "orders(variables: {%s}) { scaled }" % _GIVEN)
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.scaled"],
                                       "variables": {"max_amount": 1000, "wanted": "paid"}})
    assert rest.status_code == 400, rest.text
    assert "Undefined variable 'k'" in rest.text
    assert "Undefined variable 'k'" in message


def test_a_field_reading_a_backtick_path_inherits_its_variable() -> None:
    """A BigQuery field's native SQL is read in BigQuery: backticks quote the path to the field it reads."""
    fields = [DatasetField(name="b", datatype=DataType.STRING, expression=native("region || {__tag}", ("BIGQUERY",))),
              DatasetField(name="a", datatype=DataType.STRING, expression=native("`orders`.`b`", ("BIGQUERY",)))]
    orders = SlayerDataset(name="orders", sql_table="ds.orders", data_source="bq", fields=fields)
    assert fields_needing_variables({"orders": orders}, data_source_type="bigquery") == {
        "orders": {"a": ["__tag"], "b": ["__tag"]}}
