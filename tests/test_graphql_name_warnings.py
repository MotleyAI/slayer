"""In a process that serves GraphQL, saving a dataset warns about each name the GraphQL API cannot expose, over REST
and the mounted MCP server; elsewhere no save warns, unless an application registers the warning."""

from __future__ import annotations

import asyncio
import warnings
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import slayer.api.server as api_server
import slayer.graphql.names as names_module
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.graphql import register_name_warnings
from slayer.graphql.names import name_problem
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.core.warnings import SlayerGraphQLNameWarning
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._field_builders import native
from tests._graphql_fixtures import build_shop, customers_dataset, gql, orders_dataset, rebuilt


def _with_fields(*fields: DatasetField, **update: Any) -> dict[str, Any]:
    dataset = orders_dataset().model_copy(update={"fields": [*orders_dataset().fields, *fields], **update})
    return dataset.model_dump(mode="json", exclude_none=True)


def _graphql_warnings(response: Any) -> list[dict[str, Any]]:
    assert response.status_code == 200, response.text
    return [w for w in response.json()["warnings"] if w["kind"] == "graphql_name"]


def test_reserved_field_name_warns_and_still_queries(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(DatasetField(name="not", datatype=DataType.STRING, expression="status"))
    found = _graphql_warnings(client.put("/datasets/orders", json=body))
    assert [(w["dataset"], w["member"], w["member_kind"], w["reason"]) for w in found] == [
        ("orders", "not", "field", "reserved name")]
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.\"not\""],
                                       "order": [{"field": "orders.\"not\"", "direction": "asc"}]})
    assert rest.status_code == 200, rest.text
    assert [r["orders.not"] for r in rest.json()["data"]] == ["open", "paid", "refund"]


def test_a_field_that_needs_a_variable_graphql_cannot_name_gets_no_warning(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(DatasetField(name="scaled", datatype=DataType.FLOAT,
                                     expression=native("amount * {__k}", ("SQLITE", "DUCKDB"))))
    assert _graphql_warnings(client.put("/datasets/orders", json=body)) == []


def test_invalid_names_warn(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(DatasetField(name="order total", datatype=DataType.STRING, expression="status"),
                        aggregations=[Aggregation(name="__geo", expression="AVG({value})"),
                                      Aggregation(name="__trim", expression="AVG({value}) * {p}",
                                                  params=[AggregationParam(name="p", sql="1")])])
    found = {(w["member"], w["member_kind"]) for w in _graphql_warnings(client.put("/datasets/orders", json=body))}
    assert found == {("order total", "field"), ("__geo", "aggregation"), ("__trim", "aggregation")}


def test_a_collision_within_a_type_warns(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(DatasetField(name="customers", datatype=DataType.STRING, expression="status"))
    found = [(w["member"], w["member_kind"]) for w in _graphql_warnings(client.put("/datasets/orders", json=body))]
    assert found == [("customers", "relationship")]


def test_literal_names_are_reserved(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(*(DatasetField(name=n, datatype=DataType.STRING, expression="status")
                          for n in ("null", "true", "false")))
    found = {w["member"] for w in _graphql_warnings(client.put("/datasets/orders", json=body))}
    assert found == {"null", "true", "false"}


def test_exact_case_does_not_warn(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(DatasetField(name="Not", datatype=DataType.STRING, expression="status"))
    assert _graphql_warnings(client.put("/datasets/orders", json=body)) == []


def _aggregate_field() -> SlayerDataset:
    return orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="aggregate", datatype=DataType.STRING, expression="status")]})


def _python_warnings(engine: SlayerQueryEngine) -> list[SlayerGraphQLNameWarning]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        asyncio.run(engine.save_dataset(_aggregate_field()))
    return [w.message for w in caught if isinstance(w.message, SlayerGraphQLNameWarning)]


def test_a_bare_engine_does_not_warn(tmp_path: Path) -> None:
    assert _python_warnings(SlayerQueryEngine(storage=build_shop(tmp_path))) == []


def test_an_application_registers_the_warning(tmp_path: Path) -> None:
    engine = SlayerQueryEngine(storage=build_shop(tmp_path))
    register_name_warnings(engine)
    [found] = _python_warnings(engine)
    assert "left out of the GraphQL API" in str(found)


_NOT_FIELD = {"name": "not", "datatype": "String", "expression": "status"}


def _mcp_save(server: Any) -> str:
    fields = [f.model_dump(mode="json", exclude_none=True) for f in orders_dataset().fields]
    result = asyncio.run(server.call_tool(name="create_dataset", arguments={
        "name": "orders", "data_source": "shop", "sql_table": "orders", "fields": [*fields, _NOT_FIELD]}))
    text = str(result)
    assert "Dataset 'orders' replaced." in text
    return text


def test_saved_over_the_mounted_mcp_server(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    servers: list[Any] = []

    def capturing(*args: Any, **kwargs: Any) -> Any:
        servers.append(create_mcp_server(*args, **kwargs))
        return servers[-1]

    monkeypatch.setattr(api_server, "create_mcp_server", capturing)
    create_app(storage=build_shop(tmp_path))
    text = _mcp_save(servers[0])
    assert "'not'" in text
    assert "out of the GraphQL API (reserved name: " in text
    assert "only the GraphQL API leaves it out" in text


def test_standalone_mcp_does_not_warn(tmp_path: Path) -> None:
    assert "GraphQL" not in _mcp_save(create_mcp_server(storage=build_shop(tmp_path)))


def test_the_rule() -> None:
    assert name_problem("not", member=True) == ("reserved name", "the GraphQL API uses this name itself")
    assert name_problem("not", member=False) is None
    assert name_problem("Not", member=True) is None
    assert name_problem("__x", member=False) is not None
    assert name_problem("a-b", member=True) == ("invalid name", "not a valid GraphQL name")


def _put(client: TestClient, dataset: SlayerDataset) -> list[dict[str, Any]]:
    return _graphql_warnings(client.put(f"/datasets/{dataset.name}", json=dataset.model_dump(
        mode="json", exclude_none=True)))


def test_a_save_that_makes_a_reverse_hop_collide_warns(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    customers = customers_dataset().model_copy(update={"fields": [
        *customers_dataset().fields, DatasetField(name="orders", datatype=DataType.STRING, expression="region")]})
    assert _put(client, orders_dataset().model_copy(update={"relationships": []})) == []
    assert _put(client, customers) == []
    found = _put(client, orders_dataset())
    assert [(w["data_source"], w["dataset"], w["member"], w["member_kind"], w["reason"]) for w in found] == [
        ("shop", "customers", "orders", "relationship", "collision")]
    assert "field 'orders'" in found[0]["detail"]


def test_coinciding_type_names_across_datasources_warn(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = TestClient(create_app(storage=storage))
    for name in ("sales_eu", "sales"):
        asyncio.run(storage.save_datasource(DatasourceConfig(name=name, type="sqlite",
                                                             database=str(tmp_path / "shop.db"))))
    plain = orders_dataset(data_source="sales_eu").model_copy(update={"relationships": []})
    assert _put(client, plain) == []
    found = _put(client, plain.model_copy(update={"name": "eu_orders", "data_source": "sales"}))
    assert {(w["data_source"], w["dataset"], w["member_kind"], w["reason"]) for w in found} == {
        ("sales", "eu_orders", "dataset", "coinciding type names"),
        ("sales_eu", "orders", "dataset", "coinciding type names")}
    assert all("'sales.eu_orders'" in w["detail"] or "'sales_eu.orders'" in w["detail"] for w in found)


def test_a_custom_aggregation_named_count_warns(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    found = _put(client, orders_dataset().model_copy(update={
        "aggregations": [Aggregation(name="count", expression="SUM({value}) * 2")]}))
    assert [(w["member"], w["member_kind"], w["reason"]) for w in found] == [("count", "aggregation", "reserved name")]


def test_relationships_that_cannot_be_addressed_warn(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = TestClient(create_app(storage=storage))

    def dataset(name: str, *, key: str, to: str) -> SlayerDataset:
        return SlayerDataset(name=name, sql_table="orders", data_source="shop", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name=key, datatype=DataType.INTEGER, expression="customer_id")],
            relationships=[DatasetRelationship(to=to, from_columns=[key], to_columns=["id"])])

    assert _put(client, dataset("y", key="x_id", to="x")) == []
    found = _put(client, dataset("x", key="y_id", to="y"))
    assert {(w["dataset"], w["member"], w["reason"]) for w in found} == {
        ("x", "y", "unaddressable relationship"), ("y", "x", "unaddressable relationship")}
    assert all("name the relationships" in w["detail"] for w in found)


def test_a_hidden_dataset_does_not_warn(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _with_fields(DatasetField(name="not", datatype=DataType.STRING, expression="status"), hidden=True)
    assert _graphql_warnings(client.put("/datasets/orders", json=body)) == []


def test_a_skip_the_datasource_name_causes_does_not_warn(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    client = TestClient(create_app(storage=storage))
    asyncio.run(storage.save_datasource(DatasourceConfig(name="_", type="sqlite", database=str(tmp_path / "shop.db"))))
    assert _put(client, customers_dataset(data_source="_")) == []


def test_a_metric_that_needs_a_variable_at_save(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    above = DatasetMetric(name="above", expression="sum(case when amount > {threshold} then 1 else 0 end)")
    assert _put(client, orders_dataset().model_copy(update={"metrics": [*orders_dataset().metrics, above]})) == []
    above = DatasetMetric(name="above", expression="sum(case when amount > {__threshold} then 1 else 0 end)")
    found = _put(client, orders_dataset().model_copy(update={"metrics": [*orders_dataset().metrics, above]}))
    assert [(w["member"], w["member_kind"], w["reason"]) for w in found] == [("above", "metric", "needs a variable")]
    assert "cannot pass the variable __threshold" in found[0]["detail"]
    assert "leaves the whole dataset out" in found[0]["detail"]


def test_a_field_with_the_name_of_a_parameter_at_save(tmp_path: Path) -> None:
    dataset = orders_dataset()
    weighted = dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="weight", datatype=DataType.INTEGER, expression="customer_id")]})
    with TestClient(create_app(storage=build_shop(tmp_path))) as client:
        rebuilt(client)  # the startup build ends before the save, so the next build reads the saved dataset
        assert _put(client, weighted) == []
        rebuilt(client)
        body = gql(client, "{ _meta { skipped { dataset member kind reason } } }").json()
    assert {"dataset": "orders", "member": "weight", "kind": "field", "reason": "collision"} in \
        body["data"]["_meta"]["skipped"]


def test_an_aggregation_with_a_parameter_graphql_cannot_name_at_save(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    plus = Aggregation(name="plus", expression="sum({value}) + {__x}")
    found = _put(client, orders_dataset().model_copy(update={"aggregations": [plus]}))
    assert [(w["member"], w["member_kind"], w["reason"]) for w in found] == [("plus", "aggregation", "invalid name")]
    assert "__x" in found[0]["detail"]


@pytest.mark.parametrize(("data_source_type", "read"), [("mysql", False), ("postgres", True)])
def test_the_schema_and_a_save_read_a_parameter_on_the_datasource_dialect(
    tmp_path: Path, data_source_type: str, read: bool,
) -> None:
    """``#`` starts a comment in MySQL and is an operator in Postgres, so only Postgres reads ``{__x}``."""
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))

    async def setup() -> None:
        await storage.save_datasource(DatasourceConfig(
            name="shop", type=data_source_type, host="127.0.0.1", port=1, database="shop", username="u", password="p"))
        await storage.save_dataset(customers_dataset())

    asyncio.run(setup())
    hashed = Aggregation(name="hashed", expression="sum({value}) # {__x}")
    with TestClient(create_app(storage=storage)) as client:
        rebuilt(client)
        found = _put(client, orders_dataset().model_copy(update={"aggregations": [hashed]}))
        rebuilt(client)
        body = gql(client, "{ _meta { skipped { member reason } } __type(name: \"shop_orders_AggregateFunctions\") "
                           "{ fields { name args { name } } } }").json()
    assert [(w["member"], w["reason"]) for w in found] == ([("hashed", "invalid name")] if read else [])
    assert "errors" not in body, body
    skipped = [s["reason"] for s in body["data"]["_meta"]["skipped"] if s["member"] == "hashed"]
    functions = {f["name"]: f["args"] for f in body["data"]["__type"]["fields"]}
    if read:
        assert skipped == ["invalid name"]
        assert "hashed" not in functions
    else:
        assert skipped == []
        assert functions["hashed"] == []


def test_a_relationship_to_its_own_dataset_at_save(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    dataset = customers_dataset()
    found = _put(client, dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="referrer_id", datatype=DataType.INTEGER)],
        "relationships": [DatasetRelationship(name="referrer", to="customers", from_columns=["referrer_id"],
                                              to_columns=["id"])]}))
    assert [(w["member"], w["member_kind"], w["reason"]) for w in found] == [
        ("referrer", "relationship", "not a simple path")]
    assert "leads back to its own dataset" in found[0]["detail"]


def test_two_metrics_that_need_a_variable(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    above = DatasetMetric(name="above", expression="sum(case when amount > {__high} then 1 else 0 end)")
    below = DatasetMetric(name="below", expression="sum(case when amount < {__low} then 1 else 0 end)")
    found = _put(client, orders_dataset().model_copy(update={"metrics": [*orders_dataset().metrics, above, below]}))
    [warning] = [w for w in found if w["reason"] == "needs a variable"]
    text = f"{warning.get('member')} {warning.get('detail')}"
    assert 0 <= text.index("above") < text.index("below")


def test_an_unrelated_dataset_is_not_decided_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    assert _put(client, customers_dataset().model_copy(update={"name": "products"})) == []
    decided: list[str] = []
    rule = names_module.unexposed_members

    def counted(dataset: SlayerDataset, **kwargs: Any) -> Any:
        decided.append(dataset.name)
        return rule(dataset, **kwargs)

    monkeypatch.setattr(names_module, "unexposed_members", counted)
    assert _put(client, orders_dataset().model_copy(update={"description": "changed"})) == []
    assert set(decided) == {"orders", "customers"}
