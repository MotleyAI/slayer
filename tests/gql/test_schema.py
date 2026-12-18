"""The generated schema: per-dataset object and aggregate types, field types by data type, nullability, filter
operators, `_meta`, custom granularities, descriptions, and the names it adjusts or leaves out."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import logging
import os
import time
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from graphql import GraphQLInputObjectType, print_schema

import slayer.graphql.schema as schema_module
from slayer.api.server import create_app
from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.granularity import CustomGranularity
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.facade.catalog import build_catalog
from slayer.graphql.members import TIME_NOTE
from slayer.graphql.names import graphql_names
from slayer.graphql.scalars import SCALARS
from slayer.graphql.types import build_schema
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.document_loading import DocumentLoadFailures
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import (
    build_chain,
    build_shop,
    chain_selection,
    customers_dataset,
    gql,
    live_schema,
    on_loop,
    orders_dataset,
    rebuilt,
    serving,
)
from tests._field_builders import native

_TYPE = ("query($name: String!) { __type(name: $name) { fields { name type { name kind "
         "ofType { name kind ofType { name kind ofType { name kind } } } } } } }")


def _type_name(client: TestClient, *path: str) -> str:
    """The named type reached from the query root by ``path``, unwrapping lists and non-nulls."""
    name = "Query"
    for field in path:
        fields = gql(client, _TYPE, {"name": name}).json()["data"]["__type"]["fields"]
        ref = next(f["type"] for f in fields if f["name"] == field)
        while ref["name"] is None:
            ref = ref["ofType"]
        name = ref["name"]
    return name


def _fields(client: TestClient, type_name: str) -> dict[str, Any]:
    fields = gql(client, _TYPE, {"name": type_name}).json()["data"]["__type"]["fields"]
    return {f["name"]: f["type"] for f in fields}


def _row(client: TestClient, dataset: str) -> str:
    return _type_name(client, "shop", dataset)


_DIMENSIONS = {"id", "amount", "status", "ordered_at", "customer_id"}


_SHOP_GOLDEN = Path(__file__).parent / "golden" / "shop_schema.graphql"


def test_the_shop_schema_snapshot(client: TestClient) -> None:
    """Every named type of the shop schema as ``print_schema`` writes it; ``SLAYER_UPDATE_GOLDEN=1`` rewrites the
    golden file."""
    printed = print_schema(on_loop(client, live_schema(client).get).graphql_schema) + "\n"
    if os.environ.get("SLAYER_UPDATE_GOLDEN"):
        _SHOP_GOLDEN.write_text(printed)
    assert printed == _SHOP_GOLDEN.read_text()


def test_root_namespace_and_object_fields(client: TestClient) -> None:
    assert "shop" in _fields(client, "Query")
    namespace = _fields(client, _type_name(client, "shop"))
    assert {"orders", "customers"} <= set(namespace)
    assert namespace["orders"]["kind"] == "LIST"
    orders = _fields(client, _row(client, "orders"))
    assert set(orders) == {*_DIMENSIONS, "revenue", "aggregate", "customers"}


def test_aggregate_type_has_no_dimensions(client: TestClient) -> None:
    aggregate = set(_fields(client, _type_name(client, "shop", "customers", "orders")))
    assert aggregate == {"revenue", "aggregate", "customers"}


def test_to_one_leads_to_the_object_type(client: TestClient) -> None:
    target = _type_name(client, "shop", "orders", "customers")
    assert target == _row(client, "customers")
    assert {"region", "signed_up"} <= set(_fields(client, target))
    assert _fields(client, _row(client, "orders"))["customers"]["ofType"]["kind"] == "OBJECT"


def test_to_many_leads_to_the_aggregate_type(client: TestClient) -> None:
    assert _type_name(client, "shop", "customers", "orders") == "shop_orders_Aggregate"
    response = gql(client, "{ shop { customers(orderBy: [{region: ASC}]) "
                           "{ region orders { revenue aggregate { count } } } } }")
    assert response.status_code == 200, response.text
    got = [(c["region"], float(c["orders"]["revenue"]), c["orders"]["aggregate"]["count"])
           for c in response.json()["data"]["shop"]["customers"]]
    assert got == [("APAC", 40.0, 1), ("EU", 40.75, 2), ("US", 20.0 + 12345678901234567.89, 2)]


def test_below_an_aggregate_stays_aggregate(client: TestClient) -> None:
    assert _type_name(client, "shop", "customers", "orders", "customers") == "shop_customers_Aggregate"


def test_a_four_hop_path(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_chain(tmp_path, length=5)))
    response = gql(client, "{ chain { c0 { " + chain_selection(4) + " } } }")
    assert response.status_code == 200, response.text
    assert response.json()["data"]["chain"]["c0"] == [{"c1": {"c2": {"c3": {"c4": {"id": 1}}}}}]


def test_hidden_datasets_and_fields_are_absent(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    hidden = [f.model_copy(update={"hidden": f.name in ("status", "amount")}) for f in orders_dataset().fields]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": hidden})))
    asyncio.run(storage.save_dataset(customers_dataset().model_copy(update={"hidden": True})))
    client = serving(create_app(storage=storage))
    assert "customers" not in _fields(client, _type_name(client, "shop"))
    assert "status" not in _fields(client, _row(client, "orders"))
    assert "customers" not in _fields(client, _row(client, "orders"))
    assert "customers" not in {f["name"] for f in _described(client, "shop_orders_Where")["inputFields"]}
    assert "amount" not in _fields(client, "shop_orders_Aggregate_sum")
    for kind in ("Where", "Order"):
        assert not {"status", "amount"} & _inputs(client, f"shop_orders_{kind}"), kind
        assert not {"status", "amount"} & _inputs(client, f"shop_orders_Aggregate{kind}_max"), kind


def test_a_reserved_name_is_absent_from_order_by(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    fields = [*orders_dataset().fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    client = serving(create_app(storage=storage))
    order = {f["name"] for f in _described(client, "shop_orders_Order")["inputFields"]}
    assert "not" not in order
    assert "status" in order


def _members(client: TestClient, type_name: str) -> set[str]:
    """The dimension and metric fields of an object type: its fields that are not relationship fields."""
    names: set[str] = set()
    for name, ref in _fields(client, type_name).items():
        while ref["name"] is None:
            ref = ref["ofType"]
        if ref["kind"] != "OBJECT" or "value" in _fields(client, ref["name"]):
            names.add(name)
    return names


def test_same_members_as_the_sql_interface(client: TestClient, shop: YAMLStorage) -> None:
    datasets = list(DocumentLoadFailures().skip(run_sync(shop.load_datasets(data_source="shop"))))
    catalog = build_catalog(datasets_by_datasource={"shop": datasets})
    for table in catalog.schemas[0].tables:
        assert _members(client, _row(client, table.name)) == {c.name for c in table.columns}


def test_field_types_follow_data_types(client: TestClient) -> None:
    orders = _fields(client, _row(client, "orders"))
    assert {name: orders[name]["name"] for name in ("id", "amount", "status", "revenue")} == {
        "id": "Long", "amount": "Decimal", "status": "String", "revenue": "Decimal",
    }
    assert all(orders[name]["kind"] != "NON_NULL" for name in ("id", "amount", "status", "revenue"))
    assert _fields(client, "shop_orders_Aggregate_sum")["amount"]["name"] == "Decimal"
    assert _fields(client, "shop_orders_AggregateFunctions")["count"]["name"] == "Long"
    response = gql(client, "{ shop { orders(where: {id: {eq: 5}}) { aggregate { sum { amount } } } } }")
    summed = response.json()["data"]["shop"]["orders"][0]["aggregate"]["sum"]["amount"]
    assert isinstance(summed, str)
    assert Decimal(summed).is_finite()


def test_long_and_timestamps_serialize_as_rest_does() -> None:
    assert SCALARS["Long"].serialize(9007199254740993) == 9007199254740993
    assert SCALARS["DateTime"].serialize(dt.datetime(2025, 1, 1, 3, 30)) == "2025-01-01T03:30:00"
    assert SCALARS["Date"].serialize(dt.date(2025, 1, 1)) == "2025-01-01"
    assert SCALARS["LocalTime"].serialize(dt.time(9, 15)) == "09:15:00"


def test_month_bucket(client: TestClient) -> None:
    response = gql(client, "{ shop { orders(orderBy: [{ordered_at: {month: ASC}}]) "
                           "{ ordered_at { month } revenue } } }")
    rows = response.json()["data"]["shop"]["orders"]
    assert [row["ordered_at"]["month"][:10] for row in rows] == ["2025-01-01", "2025-02-01", "2025-03-01"]
    assert [float(row["revenue"]) for row in rows[:2]] == [30.5, 30.25]


def test_a_date_has_no_hour(client: TestClient) -> None:
    signed_up = _type_name(client, "shop", "customers", "signed_up")
    assert set(_fields(client, signed_up)) == {"value", "day", "week", "week_sunday", "month", "quarter", "year"}
    ordered_at = _type_name(client, "shop", "orders", "ordered_at")
    assert {"hour", "minute", "second"} <= set(_fields(client, ordered_at))


def test_adjusted_datasource_name(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    db = tmp_path / "shop.db"

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="sales-eu", type="sqlite", database=str(db)))
        await storage.save_dataset(customers_dataset(data_source="sales-eu"))

    asyncio.run(save())
    client = serving(create_app(storage=storage))
    assert "sales_eu" in _fields(client, "Query")
    meta = gql(client, "{ _meta { adjusted { original name } } }").json()["data"]["_meta"]
    assert {"original": "sales-eu", "name": "sales_eu"} in meta["adjusted"]


def test_adjusted_names_that_collide_are_skipped(tmp_path: Path, caplog: Any) -> None:
    storage = build_shop(tmp_path)
    db = tmp_path / "shop.db"

    async def save() -> None:
        for name in ("sales-eu", "sales_eu", "eu-west", "eu west"):
            await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=str(db)))
            await storage.save_dataset(customers_dataset(data_source=name))

    asyncio.run(save())
    client = serving(create_app(storage=storage))
    with caplog.at_level("WARNING"):
        roots = _fields(client, "Query")
    assert "sales_eu" in roots
    assert "eu_west" not in roots
    assert gql(client, "{ sales_eu { customers { aggregate { count } } } }").status_code == 200
    skipped = {s["datasource"] for s in _skipped(client) if s["dataset"] is None}
    assert skipped == {"sales-eu", "eu-west", "eu west"}
    warned = [r.getMessage() for r in caplog.records if "skipped" in r.getMessage()]
    assert all(any(name in m for m in warned) for name in ("sales-eu", "eu-west", "eu west"))


class _NoFingerprint(YAMLStorage):
    """YAML storage that reports no fingerprint, so a request after the back-off reads the models again."""

    async def graph_fingerprint(self) -> str | None:
        await asyncio.sleep(0)
        return None


def test_a_failed_build_keeps_the_last_schema(
    shop: YAMLStorage, monkeypatch: Any, caplog: Any,
) -> None:
    client = serving(create_app(storage=shop))
    assert gql(client, "{ shop { orders { id } } }").status_code == 200
    asyncio.run(shop.save_dataset(orders_dataset().model_copy(update={"description": "changed"})))

    async def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise OSError("storage is being written")

    monkeypatch.setattr(shop, "list_datasources", broken)
    with caplog.at_level("WARNING"):
        response = gql(client, "{ shop { orders(limit: 1) { id } } }")
        on_loop(client, live_schema(client).wait_built)
    assert response.status_code == 200, response.text
    assert response.json()["data"]["shop"]["orders"] == [{"id": 1}]
    assert any("schema" in r.getMessage().lower() for r in caplog.records)


def test_skipped_names_are_logged_only_when_they_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: Any,
) -> None:
    storage = _NoFingerprint(base_dir=str(build_shop(tmp_path).base_dir))
    fields = [*orders_dataset().fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    now = [time.monotonic()]
    monkeypatch.setattr(schema_module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    builds: list[int] = []
    real = schema_module.built_schema

    async def counted(*args: Any, **kwargs: Any) -> Any:
        builds.append(1)
        return await real(*args, **kwargs)

    monkeypatch.setattr(schema_module, "built_schema", counted)
    with TestClient(create_app(storage=storage)) as client, caplog.at_level("WARNING"):
        for _ in range(3):
            assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
            on_loop(client, live_schema(client).wait_built)
            now[0] += 60
    assert len(builds) >= 3
    assert len([r for r in caplog.records if "'not' skipped" in r.getMessage()]) == 1


def test_datasets_that_differ_by_underscores_or_case_get_their_own_types(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    for name in ("order_items", "orderItems"):
        asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"name": name, "relationships": []})))
    client = serving(create_app(storage=storage))
    for name in ("orders", "order_items", "orderItems"):
        assert _type_name(client, "shop", name) == f"shop_{name}"
    names = [t["name"] for t in gql(client, "{ __schema { types { name } } }").json()["data"]["__schema"]["types"]]
    assert not [n for n in names if n.startswith("shop") and n[-1].isdigit()]


def test_datasources_that_differ_by_an_underscore_or_a_leading_digit(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    db = str(tmp_path / "shop.db")
    for source in ("_shop", "1shop"):
        asyncio.run(storage.save_datasource(DatasourceConfig(name=source, type="sqlite", database=db)))
        asyncio.run(storage.save_dataset(orders_dataset(data_source=source).model_copy(update={"relationships": []})))
    client = serving(create_app(storage=storage))
    for namespace in ("shop", "_shop", "_1shop"):
        assert _type_name(client, namespace, "orders") == f"{namespace}_orders"
    body = gql(client, "{ shop { orders { aggregate { count } } } _shop { orders { aggregate { count } } } "
                       "_1shop { orders { aggregate { count } } } }").json()
    assert "errors" not in body
    assert [body["data"][n]["orders"][0]["aggregate"]["count"] for n in ("shop", "_shop", "_1shop")] == [5, 5, 5]


def test_datasets_whose_type_names_coincide_are_skipped(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    clash = orders_dataset().model_copy(update={"name": "orders_Aggregate", "relationships": [], "metrics": []})
    asyncio.run(storage.save_dataset(clash))
    client = serving(create_app(storage=storage))
    fields = {f["name"] for f in gql(client, '{ __type(name: "Namespace_shop") { fields { name } } }')
              .json()["data"]["__type"]["fields"]}
    assert not {"orders", "orders_Aggregate"} & fields
    skipped = gql(client, "{ _meta { skipped { datasource dataset reason } } }").json()["data"]["_meta"]["skipped"]
    assert {s["dataset"] for s in skipped if s["reason"] == "coinciding type names"} == {"orders", "orders_Aggregate"}



def _functions(client: TestClient, dataset: str) -> dict[str, set[str]]:
    container = _fields(client, _type_name(client, "shop", dataset, "aggregate"))
    return {fn: set() if fn == "count" else set(_fields(client, _type_name(client, "shop", dataset, "aggregate", fn)))
            for fn in container}


def test_functions_follow_each_field(client: TestClient) -> None:
    functions = _functions(client, "orders")
    assert {"count", "sum", "avg", "min", "max", "count_distinct"} <= set(functions)
    assert "amount" in functions["sum"]
    assert "status" not in functions["sum"]
    assert {"amount", "status", "ordered_at"} <= functions["min"]
    assert {"customer_id", "status"} <= functions["count_distinct"]


def test_a_primary_key_only_counts_and_bounds(client: TestClient) -> None:
    functions = _functions(client, "customers")
    assert all("id" in functions[fn] for fn in ("count_distinct", "min", "max"))
    assert all("id" not in functions.get(fn, set()) for fn in ("sum", "avg"))


def _save_orders(storage: YAMLStorage, **update: Any) -> None:
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update=update)))


def test_custom_aggregation_without_a_parameter(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, aggregations=[Aggregation(name="geomean", expression="EXP(AVG(LN({value})))")])
    functions = _functions(serving(create_app(storage=storage)), "orders")
    assert "amount" in functions["geomean"]
    assert functions["count"] == set()


def test_custom_aggregation_with_a_defaulted_parameter(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, aggregations=[
        Aggregation(name="trimmed_mean", expression="AVG({value}) * {p}", params=[AggregationParam(name="p", sql="0.1")]),
    ])
    client = serving(create_app(storage=storage))
    assert "amount" in _functions(client, "orders")["trimmed_mean"]
    response = gql(client, "{ shop { orders { aggregate { trimmed_mean { amount } } } } }")
    assert response.status_code == 200, response.text
    got = response.json()["data"]["shop"]["orders"][0]["aggregate"]["trimmed_mean"]["amount"]
    rest = client.post("/query", json={"population": "orders", "metrics": ["trimmed_mean(orders.amount)"]})
    assert rest.status_code == 200, rest.text
    assert float(got) == float(next(iter(rest.json()["data"][0].values())))


_ARGS = ("query($name: String!) { __type(name: $name) { fields { name args { name description type { name kind "
         "ofType { name kind } } } } } }")


def _arguments(client: TestClient, dataset: str, function: str) -> dict[str, Any]:
    """The arguments of a function field under ``aggregate`` of a shop dataset, by name: the type reference."""
    container = _type_name(client, "shop", dataset, "aggregate")
    fields = gql(client, _ARGS, {"name": container}).json()["data"]["__type"]["fields"]
    return {a["name"]: a for a in next(f for f in fields if f["name"] == function)["args"]}


def _argument_type(argument: dict[str, Any]) -> str:
    """An argument's type as SDL writes it."""
    ref = argument["type"]
    return f"{ref['ofType']['name']}!" if ref["kind"] == "NON_NULL" else ref["name"]


def test_builtin_with_a_parameter_the_dataset_sets(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))
    assert "amount" in _functions(client, "orders")["weighted_avg"]
    assert _argument_type(_arguments(client, "orders", "weighted_avg")["weight"]) == "shop_orders_NumericField!"
    _save_orders(storage, aggregations=[
        Aggregation(name="weighted_avg", params=[AggregationParam(name="weight", sql="amount")]),
    ])
    rebuilt(client)
    assert "amount" in _functions(client, "orders")["weighted_avg"]
    assert _argument_type(_arguments(client, "orders", "weighted_avg")["weight"]) == "shop_orders_NumericField"


_INPUTS = "query($name: String!) { __type(name: $name) { inputFields { name } } }"


def _inputs(client: TestClient, type_name: str) -> set[str]:
    return {f["name"] for f in gql(client, _INPUTS, {"name": type_name}).json()["data"]["__type"]["inputFields"]}


def test_collect_in_the_output_only(client: TestClient) -> None:
    container = _type_name(client, "shop", "orders", "aggregate")
    collect = _fields(client, _type_name(client, "shop", "orders", "aggregate", "collect"))
    assert collect["status"]["kind"] == "LIST"
    assert collect["status"]["ofType"]["name"] == "String"
    assert "collect" not in _inputs(client, f"{container}Where")
    assert "collect" not in _inputs(client, f"{container}Order")


def test_builtins_with_a_parameter_are_offered(client: TestClient) -> None:
    functions = _functions(client, "orders")
    for function, parameter, of in (("percentile", "p", "Float!"), ("percentile_disc", "p", "Float!"),
                                    ("percentile_approx", "p", "Float!"), ("corr", "other", "shop_orders_NumericField!"),
                                    ("covar_samp", "other", "shop_orders_NumericField!"),
                                    ("covar_pop", "other", "shop_orders_NumericField!")):
        assert "amount" in functions[function]
        assert {n: _argument_type(a) for n, a in _arguments(client, "orders", function).items()} == {parameter: of}
    assert functions["count"] == set()


def test_field_parameter_functions_need_a_field_to_take(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, fields=[DatasetField(name="id", datatype=DataType.STRING),
                                  DatasetField(name="status", datatype=DataType.STRING)],
                 primary_key=["id"], relationships=[], metrics=[])
    functions = _functions(serving(create_app(storage=storage)), "orders")
    assert not {"weighted_avg", "corr", "covar_samp", "covar_pop"} & set(functions)
    assert functions["count"] == set()


def test_a_required_parameter_is_planned_with_a_stand_in(tmp_path: Path) -> None:
    """The type planned with the stand-in is the type planned when the dataset sets the value itself."""
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))
    stood_in = _fields(client, _type_name(client, "shop", "orders", "aggregate", "percentile_disc"))["amount"]
    assert stood_in["name"] is not None
    _save_orders(storage, aggregations=[Aggregation(name="percentile_disc", params=[AggregationParam(name="p", sql="0.5")])])
    rebuilt(client)
    assert _fields(client, _type_name(client, "shop", "orders", "aggregate", "percentile_disc"))["amount"] == stood_in


def test_first_and_last_need_a_default_time_dimension(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))
    assert not {"first", "last"} & set(_functions(client, "orders"))
    _save_orders(storage, default_time_dimension="ordered_at")
    rebuilt(client)
    assert {"first", "last"} <= set(_functions(client, "orders"))


def _skipped(client: TestClient) -> list[dict[str, Any]]:
    body = gql(client, "{ _meta { skipped { datasource dataset member kind reason detail } } }").json()
    return body["data"]["_meta"]["skipped"]


def test_reserved_names_are_skipped_and_logged(tmp_path: Path, caplog: Any) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, fields=[
        *orders_dataset().fields,
        DatasetField(name="not", datatype=DataType.STRING, expression="status"),
        DatasetField(name="aggregate", datatype=DataType.STRING, expression="status"),
    ])
    client = serving(create_app(storage=storage))
    with caplog.at_level("WARNING", logger="slayer.graphql.schema"):
        orders = _fields(client, _row(client, "orders"))
    assert "not" not in orders
    assert orders["aggregate"]["ofType"]["name"] == "shop_orders_AggregateFunctions"
    where = gql(client, '{ __type(name: "shop_orders_Where") { inputFields { name type { name } } } }').json()
    inputs = {f["name"]: f["type"]["name"] for f in where["data"]["__type"]["inputFields"]}
    assert inputs["aggregate"] == "shop_orders_AggregateFunctionsWhere"
    assert inputs["not"] == "shop_orders_Where"
    skipped = {(s["member"], s["reason"]) for s in _skipped(client) if s["dataset"] == "orders"}
    assert {("not", "reserved name"), ("aggregate", "reserved name")} <= skipped
    logged = [r.getMessage() for r in caplog.records]
    assert any("'not' skipped" in m for m in logged)
    assert any("'aggregate' skipped" in m for m in logged)


def test_names_compare_with_exact_case(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, fields=[*orders_dataset().fields,
                                  DatasetField(name="Not", datatype=DataType.STRING, expression="status")])
    assert "Not" in _fields(serving(create_app(storage=storage)), "shop_orders")


def test_a_leading_double_underscore_is_skipped(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(storage, aggregations=[Aggregation(name="__geo", expression="AVG({value})")])
    client = serving(create_app(storage=storage))
    assert "__geo" not in _functions(client, "orders")
    assert any(s["member"] == "__geo" for s in _skipped(client))


def test_type_names_carry_exact_names(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _save_orders(
        storage,
        fields=[
            *orders_dataset().fields,
            DatasetField(name="orderedAt", datatype=DataType.DATETIME, expression="ordered_at"),
        ],
        aggregations=[Aggregation(name="foo_bar", expression="MAX({value})"),
                      Aggregation(name="fooBar", expression="MIN({value})")],
    )
    client = serving(create_app(storage=storage))
    functions = _functions(client, "orders")
    assert {"foo_bar", "fooBar"} <= set(functions)
    assert _type_name(client, "shop", "orders", "aggregate", "foo_bar") == "shop_orders_Aggregate_foo_bar"
    assert _type_name(client, "shop", "orders", "aggregate", "fooBar") == "shop_orders_Aggregate_fooBar"
    assert _type_name(client, "shop", "orders", "ordered_at") == "shop_orders_Time_ordered_at"
    assert _type_name(client, "shop", "orders", "orderedAt") == "shop_orders_Time_orderedAt"
    names = [t["name"] for t in gql(client, "{ __schema { types { name } } }").json()["data"]["__schema"]["types"]]
    assert not [n for n in names if n.startswith("shop_orders") and n[-1].isdigit()]


def test_adding_a_member_keeps_type_names(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))

    def names() -> set[str]:
        return {t["name"] for t in gql(client, "{ __schema { types { name } } }").json()["data"]["__schema"]["types"]}

    before = names()
    _save_orders(storage, aggregations=[Aggregation(name="geomean", expression="EXP(AVG(LN({value})))")])
    rebuilt(client)
    after = names()
    assert before <= after
    assert "shop_orders_Aggregate_geomean" in after


_DESCRIBED = ("query($name: String!) { __type(name: $name) { description "
              "fields { name description args { name description } } inputFields { name description } } }")


def _described(client: TestClient, type_name: str) -> dict[str, Any]:
    return gql(client, _DESCRIBED, {"name": type_name}).json()["data"]["__type"]


def _descriptions(client: TestClient, type_name: str) -> dict[str, str | None]:
    return {f["name"]: f["description"] for f in _described(client, type_name)["fields"]}


def test_dataset_and_field_descriptions(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    fields = [f.model_copy(update={"label": "Order amount", "description": "Net of discounts"}) if f.name == "amount"
              else f for f in orders_dataset().fields]
    _save_orders(storage, description="One row per order", fields=fields)
    client = serving(create_app(storage=storage))
    row = _row(client, "orders")
    assert _described(client, row)["description"] == "One row per order"
    assert _described(client, f"{row}_Aggregate")["description"] == "One row per order"
    assert _descriptions(client, _type_name(client, "shop"))["orders"] == "One row per order"
    expected = "Order amount\n\nNet of discounts"
    assert _descriptions(client, row)["amount"] == expected
    assert _descriptions(client, _type_name(client, "shop", "orders", "aggregate", "sum"))["amount"] == expected


def test_metric_and_custom_aggregation_descriptions(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    metrics = [m.model_copy(update={"description": "Gross revenue"}) for m in orders_dataset().metrics]
    _save_orders(storage, metrics=metrics, aggregations=[
        Aggregation(name="geomean", expression="EXP(AVG(LN({value})))", description="Geometric mean")])
    client = serving(create_app(storage=storage))
    assert _descriptions(client, _row(client, "orders"))["revenue"] == "Gross revenue"
    assert _descriptions(client, _type_name(client, "shop", "orders", "aggregate"))["geomean"] == "Geometric mean"


def test_no_description(client: TestClient) -> None:
    assert _descriptions(client, _row(client, "orders"))["status"] is None


def test_built_in_parts_are_described(client: TestClient) -> None:
    root = next(f for f in _described(client, _type_name(client, "shop"))["fields"] if f["name"] == "orders")
    assert all(a["description"] for a in root["args"])
    assert {a["name"] for a in root["args"]} == {"where", "orderBy", "limit", "offset", "timeZone"}
    where = {f["name"]: f["description"] for f in _described(client, "shop_orders_Where")["inputFields"]}
    assert where["and"]
    assert where["aggregate"]
    ops = {f["name"]: f["description"] for f in _described(client, "StringFilter")["inputFields"]}
    assert ops["gt"]
    assert ops["in"]
    container = _descriptions(client, _type_name(client, "shop", "orders", "aggregate"))
    assert container["count"]
    assert container["sum"]
    assert _descriptions(client, _row(client, "orders"))["aggregate"]
    assert _descriptions(client, "Query")["_meta"]
    for type_name in ("shop_orders_Time_ordered_at", "_Meta", "_MetaSkipped", "shop_orders_AggregateFunctions"):
        assert all(_descriptions(client, type_name).values()), type_name
    for type_name in ("StringFilter", "LongFilter"):
        assert all(f["description"] for f in _described(client, type_name)["inputFields"]), type_name
    enum = gql(client, '{ __type(name: "SortDirection") { enumValues { description } } }').json()["data"]["__type"]
    assert all(v["description"] for v in enum["enumValues"])


_SCALAR = "query($name: String!) { __type(name: $name) { description specifiedByURL } }"


def test_scalars_name_their_format(client: TestClient) -> None:
    def scalar(name: str) -> dict[str, Any]:
        return gql(client, _SCALAR, {"name": name}).json()["data"]["__type"]

    rfc = "https://www.rfc-editor.org/rfc/rfc3339#section-5.6"
    assert scalar("Date")["specifiedByURL"] == rfc
    assert SCALARS["LocalTime"].specified_by_url == rfc  # the shop data has no time-of-day field
    assert scalar("DateTime")["specifiedByURL"] == "https://www.iso.org/iso-8601-date-and-time-format.html"
    decimal_type = scalar("Decimal")
    assert decimal_type["specifiedByURL"] is None
    assert "string" in decimal_type["description"]
    assert "digits" in decimal_type["description"]


def test_a_hop_is_to_one_by_a_unique_key_or_a_declared_cardinality(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    customers = customers_dataset()
    asyncio.run(storage.save_dataset(customers.model_copy(update={"fields": [
        *customers.fields, DatasetField(name="key", datatype=DataType.INTEGER, expression="id"),
        DatasetField(name="ref", datatype=DataType.INTEGER, expression="id")],
        "unique_keys": [*customers.unique_keys, ["key"]]})))

    def to_customers(name: str, *, column: str, cardinality: RelationshipCardinality | None = None) -> Any:
        return DatasetRelationship(name=name, to="customers", from_columns=["customer_id"], to_columns=[column],
                                   cardinality=cardinality)

    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"relationships": [
        to_customers("by_key", column="key"),
        to_customers("declared", column="ref", cardinality=RelationshipCardinality.MANY_TO_ONE),
        to_customers("undeclared", column="ref")]})))
    client = serving(create_app(storage=storage))
    assert {hop: _type_name(client, "shop", "orders", hop) for hop in ("by_key", "declared", "undeclared")} == {
        "by_key": "shop_customers", "declared": "shop_customers", "undeclared": "shop_customers_Aggregate"}


def test_allowed_aggregations_choose_the_functions_of_a_field(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    fields = [f.model_copy(update={"allowed_aggregations": ["max", "geomean"]}) if f.name == "amount" else f
              for f in orders_dataset().fields]
    _save_orders(storage, fields=fields, aggregations=[Aggregation(name="geomean", expression="EXP(AVG(LN({value})))")])
    client = serving(create_app(storage=storage))
    functions = _functions(client, "orders")
    assert {fn for fn, members in functions.items() if "amount" in members} == {"max", "geomean"}
    assert "id" in functions["max"]
    response = gql(client, "{ shop { orders { aggregate { max { amount } geomean { amount } } } } }")
    assert "errors" not in response.json(), response.text


_FULL_TYPE = ("query($n: String!) { __type(name: $n) { description fields { name description type { kind name "
         "ofType { kind name ofType { kind name ofType { kind name } } } } } inputFields { name } } }")


def _type(client: TestClient, name: str) -> dict[str, Any]:
    found = gql(client, _FULL_TYPE, {"n": name}).json()["data"]["__type"]
    assert found is not None, name
    return found


def _written(ref: dict[str, Any]) -> str:
    """The type reference as SDL writes it."""
    if ref["kind"] == "NON_NULL":
        return f"{_written(ref['ofType'])}!"
    if ref["kind"] == "LIST":
        return f"[{_written(ref['ofType'])}]"
    return ref["name"]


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


async def _unused(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError("building the schema runs no query")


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
        "name": "big_orders", "source": "SELECT * FROM orders WHERE amount > {min_amount}",
        "relationships": [], "metrics": []})
    asyncio.run(storage.save_dataset(big))
    client = serving(create_app(storage=storage))
    assert "big_orders" in _fields(client, "Namespace_shop")
    assert [s for s in _skipped(client) if s["dataset"] == "big_orders"] == []
    hidden = big.model_copy(update={"source": "SELECT * FROM orders WHERE amount > {__min}"})
    asyncio.run(storage.save_dataset(hidden))
    rebuilt(client)
    assert "big_orders" not in _fields(client, "Namespace_shop")
    assert [s["reason"] for s in _skipped(client) if s["dataset"] == "big_orders"] == ["needs a variable"]


def test_a_metric_that_needs_a_variable(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    above = DatasetMetric(name="above", expression="sum(case when amount > {threshold} then 1 else 0 end)")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "metrics": [*orders_dataset().metrics, above]})))
    client = serving(create_app(storage=storage))
    assert "above" in _fields(client, _type_name(client, "shop", "orders"))
    assert [s for s in _skipped(client) if s["dataset"] == "orders"] == []
    found = gql(client, '{ shop: __type(name: "Namespace_shop") { fields { name args { name type { kind } } } } '
                        'input: __type(name: "shop_orders_Variables") { inputFields { name type { kind } } } }').json()
    [variables] = [a for f in found["data"]["shop"]["fields"] if f["name"] == "orders"
                   for a in f["args"] if a["name"] == "variables"]
    assert variables["type"]["kind"] != "NON_NULL"
    assert found["data"]["input"]["inputFields"] == [{"name": "threshold", "type": {"kind": "SCALAR"}}]
    rest = client.post("/query", json={"population": "orders", "metrics": ["orders.revenue"]})
    assert rest.status_code == 200, rest.text
    unread = gql(client, "{ shop { orders { revenue } } }").json()
    assert "errors" not in unread, unread
    [(revenue,)] = [row.values() for row in json.loads(rest.text, parse_float=Decimal)["data"]]
    assert [Decimal(r["revenue"]) for r in unread["data"]["shop"]["orders"]] == [revenue]
    given = gql(client, "{ shop { orders(variables: {threshold: 20}) { above } } }").json()
    want = client.post("/query", json={"population": "orders", "metrics": ["orders.above"],
                                       "variables": {"threshold": 20}}).json()["data"][0]
    assert given["data"]["shop"]["orders"] == [{"above": next(iter(want.values()))}]


def test_a_metric_with_a_variable_graphql_cannot_name(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    above = DatasetMetric(name="above", expression="sum(case when amount > {__threshold} then 1 else 0 end)")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "metrics": [*orders_dataset().metrics, above]})))
    client = serving(create_app(storage=storage))
    assert "orders" in _fields(client, "Namespace_shop")
    assert "above" not in _fields(client, _row(client, "orders"))
    assert "above" not in _fields(client, "shop_orders_Aggregate")
    for kind in ("Where", "Order"):
        assert "above" not in _inputs(client, f"shop_orders_{kind}"), kind
    [skip] = [s for s in _skipped(client) if s["dataset"] == "orders"]
    assert (skip["member"], skip["kind"], skip["reason"]) == ("above", "metric", "needs a variable")


def test_a_field_that_needs_a_variable_graphql_cannot_name(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    fields = [*orders_dataset().fields,
              DatasetField(name="scaled", datatype=DataType.FLOAT, expression=native("amount * {__k}", ("SQLITE", "DUCKDB"))),
              DatasetField(name="scaled_plus", datatype=DataType.FLOAT, expression="orders.scaled + 1")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    client = serving(create_app(storage=storage))
    assert "orders" in _fields(client, "Namespace_shop")
    assert not {"scaled", "scaled_plus"} & set(_fields(client, _row(client, "orders")))
    for kind in ("Where", "Order"):
        assert not {"scaled", "scaled_plus"} & _inputs(client, f"shop_orders_{kind}"), kind
    skipped = {(s["member"], s["kind"], s["reason"]) for s in _skipped(client) if s["dataset"] == "orders"}
    assert skipped == {("scaled", "field", "needs a variable"), ("scaled_plus", "field", "needs a variable")}
    assert "errors" not in gql(client, "{ shop { orders { status } } }").json()


def test_another_dialects_entry_that_needs_a_variable_keeps_its_field(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    expression = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="amount"),
                                                       DialectEntry(dialect="DUCKDB", expression="amount * {__k}")])
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="scaled", datatype=DataType.FLOAT, expression=expression)]})))
    client = serving(create_app(storage=storage))
    assert "scaled" in _fields(client, _row(client, "orders"))
    assert [s for s in _skipped(client) if s["dataset"] == "orders"] == []


def test_another_dialects_entry_reading_a_field_that_needs_a_variable_keeps_its_field(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    tagged = DatasetField(name="tagged", datatype=DataType.STRING,
                          expression=native("region || '{__k}'", ("SQLITE", "DUCKDB")))
    asyncio.run(storage.save_dataset(customers_dataset().model_copy(update={
        "fields": [*customers_dataset().fields, tagged]})))
    expression = ExpressionObject(sql="status", nonportable_dialects=[
        DialectEntry(dialect="DUCKDB", expression="customers.tagged")])
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="label", datatype=DataType.STRING, expression=expression)]})))
    client = serving(create_app(storage=storage))
    assert "label" in _fields(client, _row(client, "orders"))


def test_a_field_reading_another_datasets_field_that_needs_a_variable(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    tagged = DatasetField(name="tagged", datatype=DataType.STRING,
                          expression=native("region || '{__k}'", ("SQLITE", "DUCKDB")))
    asyncio.run(storage.save_dataset(customers_dataset().model_copy(update={
        "fields": [*customers_dataset().fields, tagged]})))
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="customer_tag", datatype=DataType.STRING,
                                               expression="customers.tagged")]})))
    client = serving(create_app(storage=storage))
    assert "customer_tag" not in _fields(client, _row(client, "orders"))
    skipped = {(s["member"], s["kind"], s["reason"]) for s in _skipped(client) if s["dataset"] == "orders"}
    assert skipped == {("customer_tag", "field", "needs a variable")}


def test_a_field_reading_a_field_two_hops_away_that_needs_a_variable(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    regions = SlayerDataset(name="regions", data_source="shop", source="SELECT 'EU' AS code", fields=[
        DatasetField(name="code", datatype=DataType.STRING),
        DatasetField(name="tagged", datatype=DataType.STRING,
                     expression=native("code || '{__k}'", ("SQLITE", "DUCKDB")))], primary_key=['code'])
    asyncio.run(storage.save_dataset(regions))
    asyncio.run(storage.save_dataset(customers_dataset().model_copy(update={"relationships": [
        DatasetRelationship(to="regions", from_columns=["region"], to_columns=["code"])]})))
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="region_tag", datatype=DataType.STRING,
                                               expression="customers.regions.tagged")]})))
    client = serving(create_app(storage=storage))
    assert "region_tag" not in _fields(client, _row(client, "orders"))
    assert ("region_tag", "field", "needs a variable") in {
        (s["member"], s["kind"], s["reason"]) for s in _skipped(client) if s["dataset"] == "orders"}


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


def test_a_metric_ordered_by_its_own_key_needs_no_time_dimension(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    ordered = DatasetMetric(name="by_status", expression="cumsum(revenue, order_by=status)")
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "metrics": [*orders_dataset().metrics, ordered]})))
    client = serving(create_app(storage=storage))
    assert _metric_description(client, "by_status") is None
    response = gql(client, "{ shop { orders { status by_status } } }")
    assert "errors" not in response.json(), response.json()
    assert response.json()["data"]["shop"]["orders"]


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


def _with_referrer(storage: YAMLStorage) -> YAMLStorage:
    dataset = customers_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="referrer_id", datatype=DataType.INTEGER)],
        "relationships": [DatasetRelationship(name="referrer", to="customers", from_columns=["referrer_id"],
                                              to_columns=["id"])]})))
    return storage


def _type_fields(client: TestClient, name: str) -> set[str]:
    response = gql(client, "query($n: String!) { __type(name: $n) { fields { name } } }", {"n": name})
    return {f["name"] for f in response.json()["data"]["__type"]["fields"]}


def _skips(client: TestClient) -> list[dict[str, Any]]:
    response = gql(client, "{ _meta { skipped { datasource dataset member reason } } }")
    assert response.status_code == 200, response.text
    return response.json()["data"]["_meta"]["skipped"]


def test_a_relationship_to_its_own_dataset(tmp_path: Path) -> None:
    client = serving(create_app(storage=_with_referrer(build_shop(tmp_path))))
    assert "referrer" not in _type_fields(client, "shop_customers")
    assert {"datasource": "shop", "dataset": "customers", "member": "referrer",
            "reason": "not a simple path"} in _skips(client)


def test_a_datasource_named_meta(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="_meta", type="sqlite", database=str(tmp_path / "shop.db")))
        await storage.save_dataset(orders_dataset(data_source="_meta").model_copy(update={"relationships": []}))

    asyncio.run(save())
    client = serving(create_app(storage=storage))
    assert {"datasource": "_meta", "dataset": None, "member": None, "reason": "reserved name"} in _skips(client)


def test_a_dataset_type_name_that_meets_a_namespace_type(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="Namespace", type="sqlite",
                                                       database=str(tmp_path / "shop.db")))
        await storage.save_dataset(orders_dataset(data_source="Namespace").model_copy(
            update={"name": "shop", "relationships": []}))
        await storage.save_dataset(orders_dataset(data_source="Namespace").model_copy(update={"relationships": []}))

    asyncio.run(save())
    client = serving(create_app(storage=storage))
    root = gql(client, "{ __schema { queryType { fields { name type { ofType { name } } } } } }").json()["data"]
    types = {f["name"]: f["type"]["ofType"]["name"] for f in root["__schema"]["queryType"]["fields"]}
    assert types["shop"] == "Namespace_shop"
    assert "orders" in _type_fields(client, "Namespace_shop")
    assert _type_fields(client, types["Namespace"]) == {"orders"}
    assert {"datasource": "Namespace", "dataset": "shop", "member": None,
            "reason": "coinciding type names"} in _skips(client)


def test_a_skipped_name_is_logged_once(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    storage = build_shop(tmp_path)
    dataset = orders_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]})))
    client = serving(create_app(storage=storage))
    with caplog.at_level(logging.WARNING):
        assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
        region = customers_dataset().model_copy(update={"description": "Where customers live."})
        assert client.put("/datasets/customers", json=region.model_dump(mode="json", exclude_none=True)).is_success
        rebuilt(client)
        schema = gql(client, '{ __type(name: "shop_customers") { description } }').json()["data"]["__type"]
        assert schema["description"] == "Where customers live."
    assert len([r for r in caplog.records if "'not' skipped" in r.getMessage()]) == 1
