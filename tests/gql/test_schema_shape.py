"""The fixed shape of the schema: nullability, operators per filter type, `_meta`, custom granularities, what an
access-filtered storage shows, and the notes on metrics that need a time dimension."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
from pathlib import Path
from typing import Any

import yaml
from fastapi.testclient import TestClient
from graphql import GraphQLInputObjectType, print_schema

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.granularity import CustomGranularity
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig
from slayer.core.graphql_names import graphql_names
from slayer.graphql.members import TIME_NOTE
from slayer.graphql.types import build_schema
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, customers_dataset, gql, live_schema, orders_dataset, serving

_TYPE = ("query($n: String!) { __type(name: $n) { description fields { name description type { kind name "
         "ofType { kind name ofType { kind name ofType { kind name } } } } } inputFields { name } } }")


def _type(client: TestClient, name: str) -> dict[str, Any]:
    found = gql(client, _TYPE, {"n": name}).json()["data"]["__type"]
    assert found is not None, name
    return found


def _fields(client: TestClient, name: str) -> dict[str, Any]:
    return {f["name"]: f["type"] for f in _type(client, name)["fields"]}


def _inputs(client: TestClient, name: str) -> set[str]:
    return {f["name"] for f in _type(client, name)["inputFields"]}


def _written(ref: dict[str, Any]) -> str:
    """The type reference as SDL writes it."""
    if ref["kind"] == "NON_NULL":
        return f"{_written(ref['ofType'])}!"
    if ref["kind"] == "LIST":
        return f"[{_written(ref['ofType'])}]"
    return ref["name"]


def _skipped(client: TestClient) -> list[dict[str, Any]]:
    body = gql(client, "{ _meta { skipped { datasource dataset member kind reason detail } } }").json()
    return body["data"]["_meta"]["skipped"]


def test_nullability_by_introspection(client: TestClient) -> None:
    query = _fields(client, "Query")
    assert _written(query["shop"]) == "Namespace_shop!"
    assert _written(query["_meta"]) == "_Meta!"
    assert _written(_fields(client, "Namespace_shop")["orders"]) == "[shop_orders!]"
    orders = _fields(client, "shop_orders")
    assert {name: _written(orders[name]) for name in ("aggregate", "ordered_at", "customers")} == {
        "aggregate": "shop_orders_AggregateFunctions!", "ordered_at": "shop_orders_Time_ordered_at!",
        "customers": "shop_customers!"}
    assert [orders[name]["kind"] for name in ("id", "revenue")] == ["SCALAR", "SCALAR"]
    functions = _fields(client, "shop_orders_AggregateFunctions")
    assert _written(functions["sum"]) == "shop_orders_Aggregate_sum!"
    assert functions["count"]["kind"] == "SCALAR"
    assert _fields(client, "shop_orders_Aggregate_sum")["amount"]["kind"] == "SCALAR"
    assert _written(functions["collect"]) == "shop_orders_Aggregate_collect!"
    assert _written(_fields(client, "shop_orders_Aggregate_collect")["status"]) == "[String]"
    assert all(ref["kind"] == "SCALAR" for ref in _fields(client, "shop_orders_Time_ordered_at").values())
    aggregate = _fields(client, "shop_customers_Aggregate")
    assert _written(aggregate["orders"]) == "shop_orders_Aggregate!"


def test_a_time_dimension_with_no_value(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("INSERT INTO orders VALUES (6, '1.00', 'open', NULL, 1)")
    client = serving(create_app(storage=storage))
    response = gql(client, "{ shop { orders(where: {id: {eq: 6}}) { id ordered_at { value month } } } }")
    assert response.json() == {"data": {"shop": {"orders": [{"id": 6, "ordered_at": {"value": None, "month": None}}]}}}


def test_operators_by_type(client: TestClient) -> None:
    ordered = {"eq", "ne", "gt", "gte", "lt", "lte", "in", "notIn", "isNull"}
    patterns = {"like", "notLike", "ilike"}
    assert _inputs(client, "StringFilter") == ordered | patterns
    names = {t["name"] for t in gql(client, "{ __schema { types { name } } }").json()["data"]["__schema"]["types"]}
    present = [s for s in ("Long", "Decimal", "Float", "Date", "LocalTime", "DateTime", "DateTimeTz")
               if f"{s}Filter" in names]
    assert {"Long", "Decimal", "Date", "DateTime"} <= set(present)
    for scalar in present:
        assert _inputs(client, f"{scalar}Filter") == ordered, scalar


def test_value_and_boolean_filters() -> None:
    dataset = orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields, DatasetField(name="note", expression="status", datatype=None),
                   DatasetField(name="paid", expression="status = 'paid'", datatype=DataType.BOOLEAN)]})
    datasets = {"shop": [dataset, customers_dataset()]}
    built = build_schema(datasets_by_datasource=datasets, names=graphql_names(datasets), returned={}, granularities={},
                         failed=[], resolve=_unused)
    value_filter = built.graphql_schema.get_type("ValueFilter")
    assert isinstance(value_filter, GraphQLInputObjectType)
    assert set(value_filter.fields) == {"eq", "ne", "gt", "gte", "lt", "lte", "in", "notIn", "isNull", "like",
                                        "notLike", "ilike"}
    boolean_filter = built.graphql_schema.get_type("BooleanFilter")
    assert isinstance(boolean_filter, GraphQLInputObjectType)
    assert set(boolean_filter.fields) == {"eq", "ne", "isNull"}


async def _unused(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError("building the schema runs no query")


def test_pattern_operators_run_as_post_query_runs_them(client: TestClient) -> None:
    for operator, condition in (("like", "status like 'pa%'"), ("notLike", "not status like 'pa%'"),
                                ("ilike", "status ilike 'PA%'")):
        pattern = "PA%" if operator == "ilike" else "pa%"
        response = gql(client, "query($p: String) { shop { orders(where: {status: {%s: $p}}, orderBy: [{id: ASC}]) "
                               "{ id } } }" % operator, {"p": pattern})
        rest = client.post("/query", json={"population": "orders", "fields": ["orders.id"], "filter": [condition],
                                           "order": [{"column": "orders.id", "direction": "asc"}]})
        assert rest.status_code == 200, rest.text
        expected = [{"id": row["orders.id"]} for row in rest.json()["data"]]
        assert expected, operator
        assert response.json()["data"]["shop"]["orders"] == expected, operator


def _shape(client: TestClient, name: str) -> dict[str, str]:
    return {field: _written(ref) for field, ref in _fields(client, name).items()}


def test_the_shape_of_meta(client: TestClient) -> None:
    assert _shape(client, "_Meta") == {"schemaHash": "String!", "adjusted": "[_MetaAdjusted!]!",
                                       "skipped": "[_MetaSkipped!]!"}
    assert _shape(client, "_MetaAdjusted") == {"datasource": "String!", "dataset": "String", "original": "String!",
                                               "name": "String!"}
    assert _shape(client, "_MetaSkipped") == {"datasource": "String!", "dataset": "String", "member": "String",
                                              "kind": "String!", "reason": "String!", "detail": "String"}


def test_a_collision_names_its_rival(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    fields = [*orders_dataset().fields, DatasetField(name="customers", datatype=DataType.STRING, expression="status")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    client = serving(create_app(storage=storage))
    assert _fields(client, "shop_orders")["customers"]["name"] == "String"
    found = [s for s in _skipped(client) if s["dataset"] == "orders" and s["member"] == "customers"]
    assert len(found) == 1
    assert (found[0]["kind"], found[0]["reason"]) == ("relationship", "collision")
    assert "field" in found[0]["detail"]
    assert "customers" in found[0]["detail"]


def test_the_hash_is_the_sha256_of_the_printed_schema(client: TestClient) -> None:
    got = gql(client, "{ _meta { schemaHash } }").json()["data"]["_meta"]["schemaHash"]
    built = asyncio.run(live_schema(client).get())
    assert got == hashlib.sha256(print_schema(built.graphql_schema).encode("utf-8")).hexdigest()
    assert got == got.lower()
    assert len(got) == 64


def test_access_filtered_storage(tmp_path: Path) -> None:
    inner = build_shop(tmp_path)
    secret = customers_dataset().model_copy(update={"access_tags": ["finance"]})
    asyncio.run(inner.save_dataset(secret))
    client = serving(create_app(storage=AccessFilteredStorage(inner, tags=[], bypass=False)))
    assert set(_fields(client, "Namespace_shop")) == {"orders"}
    assert "customers" not in _fields(client, "shop_orders")
    meta = gql(client, "{ _meta { adjusted { dataset original name } skipped { dataset member detail } } }").json()
    assert "customers" not in str(meta["data"])
    names = [t["name"] for t in gql(client, "{ __schema { types { name } } }").json()["data"]["__schema"]["types"]]
    assert not [n for n in names if "customers" in n]


def test_hidden_is_not_access_control(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(customers_dataset().model_copy(update={"hidden": True})))
    client = serving(create_app(storage=storage))
    assert "customers" not in _fields(client, "Namespace_shop")
    rest = client.post("/query", json={"population": "customers", "fields": ["customers.region"]})
    assert rest.status_code == 200, rest.text
    assert len(rest.json()["data"]) == 3


def _save_granularities(storage: YAMLStorage, *, db: Path, granularities: list[CustomGranularity]) -> None:
    config = DatasourceConfig(name="shop", type="sqlite", database=str(db), granularities=granularities)
    asyncio.run(storage.save_datasource(config))


_FISCAL_YEAR = CustomGranularity(name="fiscal_year", base="year", origin=dt.datetime(2024, 4, 1))


def test_a_custom_granularity(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_granularities(storage, db=tmp_path / "shop.db", granularities=[_FISCAL_YEAR])
    client = serving(create_app(storage=storage))
    assert "fiscal_year" in _fields(client, "shop_orders_Time_ordered_at")
    assert "fiscal_year" in _fields(client, "shop_customers_Time_signed_up")
    response = gql(client, "{ shop { orders(orderBy: [{ordered_at: {fiscal_year: ASC}}]) "
                           "{ ordered_at { fiscal_year } revenue } } }")
    assert "errors" not in response.json(), response.text
    rest = client.post("/query", json={
        "population": "orders", "metrics": ["orders.revenue"],
        "time_dimensions": [{"field": "orders.ordered_at", "granularity": "fiscal_year"}],
        "order": [{"column": "orders.ordered_at", "direction": "asc"}]})
    assert rest.status_code == 200, rest.text
    rows = rest.json()["data"]
    got = response.json()["data"]["shop"]["orders"]
    assert len(got) == len(rows)
    for mine, theirs in zip(got, rows):
        bucket = next(v for k, v in theirs.items() if "ordered_at" in k)
        assert mine["ordered_at"]["fiscal_year"] == bucket.replace(" ", "T")
        assert float(mine["revenue"]) == float(theirs["orders.revenue"])


def _hand_written_granularity(tmp_path: Path, *, name: str) -> YAMLStorage:
    """``shop`` with a custom granularity ``name`` written into its document by hand, which saving refuses."""
    storage = build_shop(tmp_path)
    path = tmp_path / "store" / "datasources" / "shop.yaml"
    document = yaml.safe_load(path.read_text())
    document["granularities"] = [{"name": name, "base": "year"}]
    path.write_text(yaml.safe_dump(document))
    return storage


def test_a_custom_granularity_named_value(tmp_path: Path) -> None:
    client = serving(create_app(storage=_hand_written_granularity(tmp_path, name="value")))
    time_fields = [f["name"] for f in _type(client, "shop_orders_Time_ordered_at")["fields"]]
    assert time_fields.count("value") == 1
    assert {"datasource": "shop", "dataset": None, "member": "value", "kind": "granularity",
            "reason": "reserved name"} in [{k: v for k, v in s.items() if k != "detail"} for s in _skipped(client)]


def test_a_custom_granularity_named_like_a_builtin(tmp_path: Path) -> None:
    """Loading renames the granularity to ``month_granularity``, so the time object keeps the built-in ``month``."""
    client = serving(create_app(storage=_hand_written_granularity(tmp_path, name="month")))
    fields = {f["name"]: f["description"] for f in _type(client, "shop_orders_Time_ordered_at")["fields"]}
    assert [name for name in fields if name.startswith("month")] == ["month", "month_granularity"]
    assert fields["month"] == "The value truncated to its month."
    assert not [s for s in _skipped(client) if s["kind"] == "granularity"]


def test_a_dataset_that_needs_a_variable(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    big = orders_dataset().model_copy(update={
        "name": "big_orders", "sql_table": None, "sql": "SELECT * FROM orders WHERE amount > {min_amount}",
        "relationships": [], "metrics": []})
    asyncio.run(storage.save_dataset(big))
    client = serving(create_app(storage=storage))
    assert "big_orders" not in _fields(client, "Namespace_shop")
    assert [s["reason"] for s in _skipped(client) if s["dataset"] == "big_orders"] == ["needs a variable"]


def test_a_metric_that_needs_a_variable(tmp_path: Path) -> None:
    """REST refuses every query on a dataset with such a metric, so the whole dataset is skipped."""
    storage = build_shop(tmp_path)
    above = DatasetMetric(name="above", expression="sum(case when amount > {threshold} then 1 else 0 end)")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "metrics": [*orders_dataset().metrics, above]})))
    client = serving(create_app(storage=storage))
    assert "orders" not in _fields(client, "Namespace_shop")
    assert [(s["member"], s["reason"]) for s in _skipped(client) if s["dataset"] == "orders"] == [
        (None, "needs a variable")]
    rest = client.post("/query", json={"population": "orders", "metrics": ["orders.revenue"]})
    assert rest.status_code >= 400


def _metric_description(client: TestClient, name: str) -> str | None:
    return next(f["description"] for f in _type(client, "shop_orders")["fields"] if f["name"] == name)


def test_a_metric_that_needs_a_time_dimension(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    running = DatasetMetric(name="running", expression="cumsum(revenue)")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "metrics": [*orders_dataset().metrics, running]})))
    client = serving(create_app(storage=storage))
    assert _metric_description(client, "running") == TIME_NOTE
    assert _metric_description(client, "revenue") is None
    response = gql(client, "{ shop { orders { status running } } }")
    assert response.json()["data"]["shop"]["orders"] is None
    assert response.json()["errors"][0]["extensions"]["code"] == "BAD_QUERY"
    rest = client.post("/query", json={"population": "orders", "fields": ["orders.status"],
                                       "metrics": ["orders.running"]})
    assert rest.status_code >= 400


def test_the_time_note_follows_the_description(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    metrics = [*orders_dataset().metrics,
               DatasetMetric(name="running", expression="cumsum(revenue)", description="Running revenue"),
               DatasetMetric(name="labelled", expression="cumsum(revenue)", label="Labelled", description="Both"),
               DatasetMetric(name="shifted", expression="running")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"metrics": metrics})))
    client = serving(create_app(storage=storage))
    assert _metric_description(client, "running") == f"Running revenue\n\n{TIME_NOTE}"
    assert _metric_description(client, "labelled") == f"Labelled\n\nBoth\n\n{TIME_NOTE}"
    assert _metric_description(client, "shifted") == TIME_NOTE


def test_relationship_description(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    buyer = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                description="The buyer")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"relationships": [buyer]})))
    client = serving(create_app(storage=storage))
    for type_name in ("shop_orders", "shop_orders_Aggregate"):
        field = next(f for f in _type(client, type_name)["fields"] if f["name"] == "customers")
        assert field["description"] == "The buyer", type_name
