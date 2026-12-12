"""The generated schema: per-dataset object and aggregate types, field types by data type, and the stored models."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import Aggregation, AggregationParam, DatasetField, DatasetRelationship, DatasourceConfig
from slayer.facade.catalog import build_catalog
from slayer.graphql.scalars import SCALARS
from slayer.mcp.server import create_mcp_server
from slayer.storage.document_loading import DocumentLoadFailures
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


def test_a_reserved_name_is_absent_from_order_by(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    fields = [*orders_dataset().fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    client = serving(create_app(storage=storage))
    order = {f["name"] for f in _described(client, "shop_orders_Order")["inputFields"]}
    assert "not" not in order
    assert "status" in order


def test_the_save_warning_over_mcp(tmp_path: Path) -> None:
    server = create_mcp_server(storage=build_shop(tmp_path))
    fields = [f.model_dump(mode="json", exclude_none=True) for f in orders_dataset().fields]
    fields.append({"name": "not", "datatype": "String", "expression": "status"})
    result = asyncio.run(server.call_tool(name="create_dataset", arguments={
        "name": "orders", "data_source": "shop", "sql_table": "orders", "fields": fields}))
    text = str(result)
    assert "Dataset 'orders' replaced." in text
    assert "'not'" in text
    assert "out of the GraphQL API (reserved name: " in text
    assert "only the GraphQL API leaves it out" in text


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
        "id": "Long", "amount": "Decimal", "status": "String", "revenue": "Float",
    }
    assert all(orders[name]["kind"] != "NON_NULL" for name in ("id", "amount", "status", "revenue"))
    assert _fields(client, "shop_orders_Aggregate_sum")["amount"]["name"] == "Float"
    assert _fields(client, "shop_orders_AggregateFunctions")["count"]["name"] == "Long"
    response = gql(client, "{ shop { orders(where: {id: {eq: 5}}) { aggregate { sum { amount } } } } }")
    assert isinstance(response.json()["data"]["shop"]["orders"][0]["aggregate"]["sum"]["amount"], float)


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
    """YAML storage that reports no fingerprint, so every request reads the models again."""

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


def test_skipped_names_are_logged_only_when_they_change(tmp_path: Path, caplog: Any) -> None:
    storage = _NoFingerprint(base_dir=str(build_shop(tmp_path).base_dir))
    fields = [*orders_dataset().fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))
    client = serving(create_app(storage=storage))
    with caplog.at_level("WARNING"):
        for _ in range(3):
            assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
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


def test_builtin_with_a_parameter_the_dataset_sets(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))
    assert "weighted_avg" not in _functions(client, "orders")
    _save_orders(storage, aggregations=[
        Aggregation(name="weighted_avg", params=[AggregationParam(name="weight", sql="customer_id")]),
    ])
    rebuilt(client)
    assert "amount" in _functions(client, "orders")["weighted_avg"]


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


def test_aggregations_that_need_an_argument_are_not_offered(client: TestClient) -> None:
    assert not {"percentile", "percentile_disc", "percentile_approx", "corr", "covar_samp", "covar_pop"} & set(
        _functions(client, "orders"))
    assert _functions(client, "orders")["count"] == set()


def test_first_and_last_need_a_default_time_dimension(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))
    assert not {"first", "last"} & set(_functions(client, "orders"))
    _save_orders(storage, default_time_dimension="ordered_at")
    rebuilt(client)
    assert {"first", "last"} <= set(_functions(client, "orders"))


def _skipped(client: TestClient) -> list[dict[str, Any]]:
    return gql(client, "{ _meta { skipped { datasource dataset member reason } } }").json()["data"]["_meta"]["skipped"]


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
        *customers.fields, DatasetField(name="key", datatype=DataType.INTEGER, expression="id", unique=True),
        DatasetField(name="ref", datatype=DataType.INTEGER, expression="id")]})))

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
