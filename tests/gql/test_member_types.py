"""Members typed from the value the query returns, list fields, stamped granularities and function descriptions."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.granularity import CustomGranularity
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetMetric,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.members import TypeCache, _representatives, returned_types
from slayer.graphql.names import OfferedFunction, graphql_names
from slayer.storage.yaml_storage import YAMLStorage
from slayer.storage.base import StorageBackend
from tests._dev2476_fixtures import concept_query, dim, flights_engine
from tests._graphql_fixtures import build_shop, build_shop_duckdb, customers_dataset, gql, orders_dataset, serving


def _save(storage: YAMLStorage, dataset: SlayerDataset) -> YAMLStorage:
    asyncio.run(storage.save_dataset(dataset))
    return storage


def _orders(**update: Any) -> SlayerDataset:
    return orders_dataset().model_copy(update=update)


def _type(client: TestClient, name: str) -> dict[str, Any]:
    query = ('{ __type(name: "%s") { fields { name description type { name kind ofType { name } } } '
             "inputFields { name type { name kind ofType { name } } } } }") % name
    found = gql(client, query).json()["data"]["__type"]
    assert found is not None, name
    return found


def _field_types(client: TestClient, name: str) -> dict[str, str]:
    return {f["name"]: f["type"]["name"] or f"[{f['type']['ofType']['name']}]" for f in _type(client, name)["fields"]}


@pytest.fixture
def duckdb_storage(tmp_path: Path) -> YAMLStorage:
    return build_shop_duckdb(tmp_path)


def test_a_saved_metric_is_typed_from_the_value_the_query_returns(tmp_path: Path) -> None:
    storage = _save(build_shop(tmp_path), _orders(metrics=[
        *orders_dataset().metrics, DatasetMetric(name="n", expression="count(*)")]))
    types = _field_types(serving(create_app(storage=storage)), "shop_orders")
    assert types["revenue"] == "Decimal"
    assert types["n"] == "Long"


def test_a_metric_declared_decimal_and_computed_as_a_float(duckdb_storage: YAMLStorage) -> None:
    storage = _save(duckdb_storage, _orders(metrics=[
        *orders_dataset().metrics, DatasetMetric(name="exact_rev", expression="sum(amount)",
                                                 datatype=DataType.DECIMAL)]))
    client = serving(create_app(storage=storage))
    assert _field_types(client, "shop_orders")["exact_rev"] == "Decimal"
    graphql = gql(client, "{ shop { orders { exact_rev } } }").json()["data"]["shop"]["orders"][0]["exact_rev"]
    rest = client.post("/query", json={"population": "orders", "metrics": ["orders.exact_rev"]}).json()["data"][0]
    assert graphql == rest["orders.exact_rev"]


def test_a_float_average_declared_decimal_is_a_decimal(duckdb_storage: YAMLStorage) -> None:
    storage = _save(duckdb_storage, _orders(metrics=[*orders_dataset().metrics, *(
        DatasetMetric(name=name, expression=expression, datatype=DataType.DECIMAL)
        for name, expression in (("exact_rev", "sum(amount)"), ("mean_rev", "avg(amount)")))]))
    client = serving(create_app(storage=storage))
    types = _field_types(client, "shop_orders")
    assert (types["exact_rev"], types["mean_rev"]) == ("Decimal", "Decimal")
    row = gql(client, "{ shop { orders { exact_rev mean_rev } } }").json()["data"]["shop"]["orders"][0]
    rest = client.post("/query", json={"population": "orders", "metrics": ["orders.exact_rev", "orders.mean_rev"]})
    expected = rest.json()["data"][0]
    assert (row["exact_rev"], row["mean_rev"]) == (expected["orders.exact_rev"], expected["orders.mean_rev"])


def test_an_average_of_a_decimal_is_a_float_and_values_match_post_query(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert _field_types(client, "shop_orders_Aggregate_avg")["amount"] == "Float"
    for function in ("sum", "max", "avg"):
        graphql = gql(client, "{ shop { orders { aggregate { %s { amount } } } } }" % function).json()
        rest = client.post("/query", json={"population": "orders", "metrics": [f"{function}(orders.amount)"]})
        got = graphql["data"]["shop"]["orders"][0]["aggregate"][function]["amount"]
        assert got == rest.json()["data"][0][f"orders.amount_{function}"], function


def test_functions_are_typed_from_the_value_the_query_returns(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop(tmp_path)))
    assert _field_types(client, "shop_orders_Aggregate_sum")["amount"] == "Decimal"
    assert _field_types(client, "shop_orders_Aggregate_max")["amount"] == "Decimal"
    assert _field_types(client, "shop_orders_Aggregate_count_distinct")["status"] == "Long"
    graphql = gql(client, "{ shop { orders { aggregate { max { amount } } } } }").json()
    rest = client.post("/query", json={"population": "orders", "metrics": ["max(orders.amount)"]}).json()["data"][0]
    assert graphql["data"]["shop"]["orders"][0]["aggregate"]["max"]["amount"] == rest["orders.amount_max"]


def test_a_member_the_query_gives_no_type_is_a_value_logged_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    storage = _save(build_shop(tmp_path), _orders(metrics=[
        *orders_dataset().metrics, DatasetMetric(name="running", expression="cumsum(revenue)")]))
    client = serving(create_app(storage=storage))
    with caplog.at_level(logging.WARNING, logger="slayer.graphql"):
        assert _field_types(client, "shop_orders")["running"] == "Value"
        assert _field_types(client, "shop_orders")["revenue"] == "Float"
    logged = [r for r in caplog.records if "'running'" in r.getMessage()]
    assert len(logged) == 1


def test_geomean_is_not_offered_on_a_primary_key(tmp_path: Path) -> None:
    storage = _save(build_shop(tmp_path), customers_dataset().model_copy(update={
        "aggregations": [Aggregation(name="geomean", expression="EXP(AVG(LN({value})))")]}))
    client = serving(create_app(storage=storage))
    offered = {f["name"]: _field_types(client, f"shop_customers_Aggregate_{f['name']}")
               for f in _type(client, "shop_customers_AggregateFunctions")["fields"] if f["name"] != "count"}
    assert {fn for fn, fields in offered.items() if "id" in fields} == {
        "count_distinct", "count_distinct_approx", "min", "max", "collect"} & set(offered)
    response = gql(client, "{ shop { customers { aggregate { geomean { id } } } } }")
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


def test_sum_beside_a_dataset_aggregation_named_sum(tmp_path: Path) -> None:
    storage = _save(build_shop(tmp_path), _orders(aggregations=[Aggregation(name="Sum", expression="MAX({value})")]))
    client = serving(create_app(storage=storage))
    names = [f["name"] for f in _type(client, "shop_orders_AggregateFunctions")["fields"]]
    assert "sum" in names
    assert "Sum" not in names
    graphql = gql(client, "{ shop { orders { aggregate { sum { amount } } } } }").json()
    rest = client.post("/query", json={"population": "orders", "metrics": ["sum(orders.amount)"]}).json()["data"][0]
    summed = graphql["data"]["shop"]["orders"][0]["aggregate"]["sum"]["amount"]
    assert summed == pytest.approx(1.2345678901234668e16)  # the sum, not the dataset's MAX
    assert summed == rest["orders.amount_sum"]


def test_a_stamped_granularity_limits_the_time_fields(tmp_path: Path) -> None:
    storage = _save(build_shop(tmp_path), _orders(fields=[
        *orders_dataset().fields,
        DatasetField(name="m", datatype=DataType.DATE, expression="DATE(ordered_at, 'start of month')",
                     granularity=TimeGranularity.MONTH)]))
    client = serving(create_app(storage=storage))
    assert set(_field_types(client, "shop_orders_Time_m")) == {"value", "month", "quarter", "year"}


def test_a_stamp_of_a_granularity_graphql_leaves_out_keeps_its_buckets(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_datasource(DatasourceConfig(
        name="shop", type="sqlite", database=str(tmp_path / "shop.db"),
        granularities=[CustomGranularity(name="año", base="day")])))  # not a GraphQL name
    storage = _save(storage, _orders(fields=[
        *orders_dataset().fields,
        DatasetField(name="d", datatype=DataType.DATE, expression="DATE(ordered_at)", granularity="año")]))
    client = serving(create_app(storage=storage))
    assert {"value", "day", "month", "year"} <= set(_field_types(client, "shop_orders_Time_d"))


def test_a_built_in_with_a_bound_parameter_names_it(tmp_path: Path) -> None:
    storage = _save(build_shop(tmp_path), _orders(aggregations=[
        Aggregation(name="weighted_avg", params=[AggregationParam(name="weight", sql="customer_id")])]))
    client = serving(create_app(storage=storage))
    about = next(f["description"] for f in _type(client, "shop_orders_AggregateFunctions")["fields"]
                 if f["name"] == "weighted_avg")
    assert "weight" in about
    assert "customer_id" in about


def _tags_storage(base: Path) -> YAMLStorage:
    storage = build_shop_duckdb(base)
    con = duckdb.connect(str(base / "shop.duckdb"))
    con.execute("ALTER TABLE orders ADD COLUMN tags VARCHAR[]")
    con.execute("UPDATE orders SET tags = CASE WHEN id = 1 THEN ['a', 'b'] ELSE ['c'] END")
    con.close()
    return _save(storage, _orders(fields=[
        *orders_dataset().fields,
        DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING)]))


@pytest.fixture
def tags_client(tmp_path: Path) -> Iterator[TestClient]:
    with TestClient(create_app(storage=_tags_storage(tmp_path))) as client:
        yield client


def test_an_array_field_on_duckdb(tags_client: TestClient) -> None:
    assert _field_types(tags_client, "shop_orders")["tags"] == "[String]"
    rows = gql(tags_client, "{ shop { orders(orderBy: [{id: ASC}]) { id tags } } }").json()["data"]["shop"]["orders"]
    assert rows[0] == {"id": 1, "tags": ["a", "b"]}
    assert "tags" not in {f["name"] for f in _type(tags_client, "shop_orders_Order")["inputFields"]}
    where = {f["name"]: f["type"]["name"] for f in _type(tags_client, "shop_orders_Where")["inputFields"]}
    assert where["tags"] == "StringListFilter"
    assert {f["name"] for f in _type(tags_client, "StringListFilter")["inputFields"]} == {"eq", "ne", "isNull"}


def test_a_list_filter_compares_as_post_query_compares_two_lists(tags_client: TestClient) -> None:
    graphql = gql(tags_client, '{ shop { orders(where: {tags: {eq: ["a", "b"]}}) { id } } }').json()
    rest = tags_client.post("/query", json={
        "population": "orders", "dimensions": ["orders.id"], "filter": ["orders.tags = {t}"],
        "variables": {"t": ["a", "b"]}})
    assert rest.status_code == 200, rest.text
    assert graphql["data"]["shop"]["orders"] == [{"id": r["orders.id"]} for r in rest.json()["data"]]
    assert json.dumps(graphql["data"]["shop"]["orders"]) == '[{"id": 1}]'


@pytest.mark.filterwarnings("ignore::slayer.core.warnings.SlayerOntologyMismatchWarning")
def test_a_concept_query_dataset_is_typed_as_it_runs(tmp_path: Path) -> None:
    async def stored() -> StorageBackend:
        async with flights_engine("duckdb", tmp_path) as engine:
            await engine.create_dataset_from_query(concept_query(dimensions=[
                dim("Airport.code", "code"), dim("Airport.average_departure_delay", "d")]), name="delays")
            return engine.storage

    client = serving(create_app(storage=asyncio.run(stored())))
    assert _field_types(client, "flights_delays_Aggregate_max") == {"code": "String", "d": "Float"}
    assert "Value" not in _field_types(client, "flights_ROUTE_Aggregate_max").values()


def test_a_load_warned_field_stands_only_for_itself() -> None:
    def dataset(*, warned: bool) -> SlayerDataset:
        a = DatasetField(name="a", datatype=DataType.STRING)
        return SlayerDataset(name="t", sql_table="t", data_source="ds", fields=[
            a.model_copy(update={"load_warning": "cannot run"}) if warned else a,
            DatasetField(name="b", datatype=DataType.STRING)])

    shared = _representatives(dataset(warned=False), functions={"max": OfferedFunction(fields=["a", "b"])})
    assert len(set(shared.values())) == 1
    alone = _representatives(dataset(warned=True), functions={"max": OfferedFunction(fields=["a", "b"])})
    assert len(alone) == 2
    assert alone == {call: call for call in alone}


def test_related_datasets_share_one_digest_in_their_type_keys(tmp_path: Path) -> None:
    by_datasource = {"shop": [orders_dataset(), customers_dataset()]}
    kept = TypeCache()
    storage = build_shop(tmp_path)

    async def typed() -> None:
        engine = SlayerQueryEngine(storage=storage)
        try:
            await returned_types(engine, datasets_by_datasource=by_datasource, names=graphql_names(by_datasource),
                                 database_types={}, kept=kept)
        finally:
            await engine.aclose()
            engine.close()

    asyncio.run(typed())
    digests = {key[-1] for key in kept._kept}
    assert len(kept._kept) == 2
    assert len(digests) == 1
    assert re.fullmatch(r"[0-9a-f]{64}", digests.pop())
