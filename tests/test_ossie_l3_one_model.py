"""A strict query reads one model document, and its errors name that model.

Spec: queries/ossie-l3-binding › Errors are Ossie's, in Ossie's order; The strict binding reads the model as an Ossie
model (Another model's dataset is on no path).
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import ReadOnlyStorageError
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.model_scope import ModelScopedStorage
from tests._dev2217_fixtures import NATIVE, fixture_engine, load_sql, rows, run_as, sql_engine, strict_error
from tests._dev2243_fixtures import dataset, document_text, field, make_storage, metric, store_document
from tests._engine_helpers import owned_query_engine

SQL = """
CREATE TABLE orders (order_id INTEGER, account_id INTEGER, customer_id INTEGER, amount DOUBLE);
CREATE TABLE customers (customer_id INTEGER, region VARCHAR);
CREATE TABLE accounts (account_id INTEGER, customer_id INTEGER);
CREATE TABLE tickets (ticket_id INTEGER);
INSERT INTO orders VALUES (1, 10, 100, 5.0), (2, 11, 101, 7.0);
INSERT INTO customers VALUES (100, 'EAST'), (101, 'WEST');
INSERT INTO accounts VALUES (10, 100), (11, 101);
INSERT INTO tickets VALUES (1), (2), (3);
"""
ORDERS = dataset("orders", primary_key=["order_id"], metrics=[metric("total_revenue", "SUM(amount)")],
                 fields=[field("order_id", datatype="Integer"), field("account_id", datatype="Integer"),
                         field("customer_id", datatype="Integer"), field("amount", datatype="Float")])
CUSTOMERS = dataset("customers", primary_key=["customer_id"],
                    fields=[field("customer_id", datatype="Integer"), field("region")])
ACCOUNTS = dataset("accounts", primary_key=["account_id"],
                   fields=[field("account_id", datatype="Integer"), field("customer_id", datatype="Integer")])
TICKETS = dataset("tickets", primary_key=["ticket_id"], metrics=[metric("ticket_count", "COUNT(*)")],
                  fields=[field("ticket_id", datatype="Integer")])
SALES = document_text(name="sales", datasets=[ORDERS], metrics=[metric("big_revenue", "AGG(orders.total_revenue) * 2")])
SUPPORT = document_text(name="support", datasets=[TICKETS])
SPANNING = {"metrics": ["orders.total_revenue", "tickets.ticket_count"]}
NAME_NOT_FOUND = "E_NAME_NOT_FOUND"


def _named_in_order(message: str, *models: str) -> bool:
    """Whether ``message`` names each of ``models`` quoted, in the given order."""
    places = [message.find(f"'{m}'") for m in models]
    return all(p >= 0 for p in places) and places == sorted(places)


@contextlib.asynccontextmanager
async def two_datasources(base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """``sales`` (``orders``) in datasource ``a``, ``support`` (``tickets``) in datasource ``b``."""
    databases = {name: base / f"{name}.duckdb" for name in ("a", "b")}
    for database in databases.values():
        load_sql(SQL, database)
    storage = make_storage("yaml", base)
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=name, type="duckdb", database=str(database)) for name, database in databases.items()
    ]) as engine:
        await store_document(storage, SALES, data_source="a")
        await store_document(storage, SUPPORT, data_source="b")
        yield engine


# --------------------------------------------------------------------------- #
# Errors name the model
# --------------------------------------------------------------------------- #
async def test_an_unknown_name_names_the_model_not_the_datasource(tmp_path: Path) -> None:
    async with fixture_engine(tmp_path) as engine:
        error = await strict_error(engine, {"metrics": ["orders.no_such_metric"]}, NAME_NOT_FOUND)
    assert "of the model 'retail_model'" in str(error), error
    assert "'wide_table'" not in str(error), error


async def test_a_datasource_model_is_named_after_its_datasource(tmp_path: Path) -> None:
    """A regression pin: the datasource model's name is its datasource's, so today's text already holds it."""
    standalone = SlayerDataset(name="orders", source="orders", data_source="shop", primary_key=["order_id"],
                               fields=[DatasetField(name="order_id", datatype=DataType.INTEGER)])
    async with sql_engine(tmp_path, sql=SQL, datasets=[standalone], data_source="shop") as engine:
        error = await strict_error(engine, {"dimensions": ["orders.nope"]}, NAME_NOT_FOUND)
    assert "of the model 'shop'" in str(error), error


async def test_a_moved_dataset_belongs_to_its_new_model(tmp_path: Path) -> None:
    standalone = SlayerDataset(name="orders", source="orders", data_source="shop", primary_key=["order_id"],
                               fields=[DatasetField(name="order_id", datatype=DataType.INTEGER)])
    async with sql_engine(tmp_path, sql=SQL, datasets=[standalone], data_source="shop") as engine:
        await engine.storage.create_semantic_model(data_source="shop", name="sales", datasets=["orders"])
        assert await engine.storage.semantic_model_owner("orders", "shop") == "sales"
        error = await strict_error(engine, {"dimensions": ["orders.nope"]}, NAME_NOT_FOUND)
    assert "of the model 'sales'" in str(error), error


# --------------------------------------------------------------------------- #
# One model per query
# --------------------------------------------------------------------------- #
async def test_references_in_two_models_of_one_datasource(tmp_path: Path) -> None:
    async with sql_engine(tmp_path, sql=SQL, documents=[SALES, SUPPORT]) as engine:
        error = await strict_error(engine, SPANNING, NAME_NOT_FOUND)
        native = await run_as(engine, SPANNING, NATIVE)
    assert _named_in_order(str(error), "sales", "support"), error
    assert rows(native, "orders.total_revenue", "tickets.ticket_count") == [(12.0, 3.0)]


async def test_a_bare_model_metric_belongs_to_its_model(tmp_path: Path) -> None:
    async with sql_engine(tmp_path, sql=SQL, documents=[SALES, SUPPORT]) as engine:
        error = await strict_error(engine, {"metrics": ["big_revenue", "tickets.ticket_count"]}, NAME_NOT_FOUND)
    assert _named_in_order(str(error), "sales", "support"), error


async def test_a_query_in_one_of_several_models_answers(tmp_path: Path) -> None:
    async with sql_engine(tmp_path, sql=SQL, documents=[SALES, SUPPORT]) as engine:
        response = await engine.execute({"metrics": ["tickets.ticket_count"]}, conformance="ossie")
    assert rows(response, "tickets.ticket_count") == [(3.0,)]


async def test_a_name_no_model_holds_is_judged_against_the_identified_model(tmp_path: Path) -> None:
    async with sql_engine(tmp_path, sql=SQL, documents=[SALES, SUPPORT]) as engine:
        error = await strict_error(engine, {"metrics": ["orders.total_revenue", "nope.x"]}, NAME_NOT_FOUND)
    assert "'nope.x'" in str(error), error
    assert "of the model 'sales'" in str(error), error
    assert "'support'" not in str(error), error


async def test_row_one_precedes_the_spanning_error(tmp_path: Path) -> None:
    dated = {**ORDERS, "fields": [*ORDERS["fields"], field("ordered_on", datatype="Date")]}
    sales = document_text(name="sales", datasets=[dated])
    query = {**SPANNING, "filters": ["orders.ordered_on = 'EAST'"]}
    async with sql_engine(tmp_path, sql=SQL, documents=[sales, SUPPORT]) as engine:
        error = await strict_error(engine, query, "E_INVALID_QUERY")
    assert "'EAST' is not an ISO-8601" in str(error), error


async def test_references_in_two_datasources(tmp_path: Path) -> None:
    async with two_datasources(tmp_path) as engine:
        error = await strict_error(engine, SPANNING, NAME_NOT_FOUND)
    assert _named_in_order(str(error), "sales", "support"), error


async def test_another_models_dataset_is_on_no_path(tmp_path: Path) -> None:
    sales = document_text(name="sales", datasets=[ORDERS, CUSTOMERS])
    crm = document_text(name="crm", datasets=[ACCOUNTS])
    query = {"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}
    async with sql_engine(tmp_path, sql=SQL, documents=[sales, crm]) as engine:
        for name, to, column in (("orders", "accounts", "account_id"), ("accounts", "customers", "customer_id")):
            held = await engine.storage.get_dataset(name, data_source="wide_table")
            assert held is not None
            await engine.save_dataset(held.model_copy(update={"relationships": [DatasetRelationship(
                name=f"{name}_to_{to}", to=to, from_columns=[column], to_columns=[column])]}))
        await strict_error(engine, query, "E_NO_PATH")
        native = await run_as(engine, query, NATIVE)
    assert rows(native, "customers.region", "orders.total_revenue") == [("EAST", 5.0), ("WEST", 7.0)]


async def test_a_models_view_reads_that_model_alone(tmp_path: Path) -> None:
    sales = document_text(name="sales", datasets=[ORDERS, CUSTOMERS],
                          metrics=[metric("big_revenue", "AGG(orders.total_revenue) * 2")])
    support = document_text(name="support", datasets=[TICKETS],
                            metrics=[metric("big_tickets", "AGG(tickets.ticket_count) * 2")])
    async with sql_engine(tmp_path, sql=SQL, documents=[sales, support]) as engine:
        held = await engine.storage.get_dataset("orders", data_source="wide_table")
        assert held is not None
        await engine.save_dataset(held.model_copy(update={"relationships": [DatasetRelationship(
            name="orders_to_tickets", to="tickets", from_columns=["order_id"], to_columns=["ticket_id"])]}))
        view = ModelScopedStorage(engine.storage, data_source="wide_table", model="sales",
                                  datasets=["orders", "customers"])
        loaded, _ = await view.load_datasets(data_source="wide_table")
        orders = await view.get_dataset("orders", data_source="wide_table")
        metrics = await view.list_model_scoped_metrics("wide_table")
        assert await view.get_dataset("tickets", data_source="wide_table") is None
        assert await view.cache_identity() != await engine.storage.cache_identity()
        with pytest.raises(ReadOnlyStorageError):
            await view.save_dataset(held)
        with pytest.raises(ReadOnlyStorageError):
            await view.delete_dataset("orders", data_source="wide_table")
    assert sorted(d.name for d in loaded) == ["customers", "orders"]
    assert orders is not None
    assert orders.relationships == []
    assert [m.name for m in metrics] == ["big_revenue"]


async def test_another_models_route_leaves_a_strict_query_unchanged(tmp_path: Path) -> None:
    bridges = dataset("bridges", primary_key=["account_id"],
                      fields=[field("account_id", datatype="Integer"), field("customer_id", datatype="Integer")])
    sales = document_text(name="sales", datasets=[ORDERS, bridges, CUSTOMERS])
    crm = document_text(name="crm", datasets=[ACCOUNTS])
    query = {"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}
    sql = SQL + "CREATE TABLE bridges (account_id INTEGER, customer_id INTEGER);\nINSERT INTO bridges VALUES (10, 100), (11, 101);\n"
    async with sql_engine(tmp_path, sql=sql, documents=[sales, crm]) as engine:
        for name, edges in (("orders", (("bridges", "account_id"), ("accounts", "account_id"))),
                            ("bridges", (("customers", "customer_id"),)), ("accounts", (("customers", "customer_id"),))):
            held = await engine.storage.get_dataset(name, data_source="wide_table")
            assert held is not None
            await engine.save_dataset(held.model_copy(update={"relationships": [DatasetRelationship(
                name=f"{name}_to_{to}", to=to, from_columns=[column], to_columns=[column]) for to, column in edges]}))
        response = await engine.execute(query, conformance="ossie", dry_run=True)
        answered = await engine.execute(query, conformance="ossie")
    assert "bridges" in (response.sql or ""), response.sql
    assert "accounts" not in (response.sql or ""), response.sql
    assert rows(answered, "customers.region", "orders.total_revenue") == [("EAST", 5.0), ("WEST", 7.0)]
