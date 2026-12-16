"""Edge names are visible on inspection, summary, facade and ingest-report surfaces."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterator

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.live_schema.ingestion import _updated_detail_lines
from slayer.live_schema.schema_drift import DatasetAddition
from slayer.inspect.collection_render import render_datasets_summary
from slayer.inspect.dataset_render import dataset_skeleton_fields, render_dataset_inspection

from tests._dev2172_fixtures import Servers
from tests.facade._served_catalog import ServedCatalog
from tests.facade._served_catalog import served as served_catalog
from tests.facade._wire import pg_rows, served
from tests._dev2073_fixtures import (
    DS,
    addresses_dataset,
    relationship_to,
    dataset_store,
    named_pair,
    orders_with,
    unnamed_pair,
)

EDGE_NAMES = ["billing_address", "shipping_address"]


def _orders() -> SlayerDataset:
    return orders_with(*named_pair())


async def _inspect(dataset: SlayerDataset, **kwargs) -> str:
    async with dataset_store(addresses_dataset(), _orders()) as storage:
        return await render_dataset_inspection(dataset=dataset, storage=storage, engine=None, **kwargs)


class TestInspectShowsEdgeNames:
    async def test_json_join_rows_carry_names(self) -> None:
        payload = json.loads(await _inspect(_orders(), format="json"))
        assert sorted(j["name"] for j in payload["relationships"]) == EDGE_NAMES

    async def test_incoming_hops_carry_names(self) -> None:
        payload = json.loads(await _inspect(addresses_dataset(), format="json"))
        assert sorted(j["name"] for j in payload["relationships"]) == EDGE_NAMES

    async def test_markdown_join_table_has_a_name_cell(self) -> None:
        md = await _inspect(_orders(), format="markdown")
        assert re.search(r"\| billing_address \|", md)

    async def test_names_only_view_lists_edge_references(self) -> None:
        payload = json.loads(await _inspect(_orders(), format="json", sections=["fields"]))
        assert sorted(payload["relationships_names"]) == EDGE_NAMES

    def test_skeleton_lists_edge_references(self) -> None:
        assert dataset_skeleton_fields(dataset=_orders())["relationships_to"] == EDGE_NAMES


def _summary_relationships(*datasets: SlayerDataset) -> dict[str, list[str]]:
    out = json.loads(render_datasets_summary(datasource_name=DS, datasets=list(datasets), fmt="json", compact=True))
    return {m["name"]: m["relationships_to"] for m in out["datasets"]}


class TestModelsSummaryListsAddressableTokens:
    def test_named_parallel_edges_list_their_names(self) -> None:
        joins = _summary_relationships(addresses_dataset(), _orders())
        assert joins["orders"] == EDGE_NAMES
        assert joins["addresses"] == EDGE_NAMES

    def test_unnamed_parallel_pair_is_marked_ambiguous(self) -> None:
        joins = _summary_relationships(addresses_dataset(), orders_with(*unnamed_pair()))
        assert joins["orders"] == ["addresses (ambiguous: name the edges)"]


@pytest.fixture(scope="module")
def catalog(tmp_path_factory: pytest.TempPathFactory) -> Iterator[ServedCatalog]:
    with served_catalog(tmp_path_factory.mktemp("edge-names"), {DS: [_orders(), addresses_dataset()]}) as running:
        yield running


def _constraints(catalog: ServedCatalog, table: str) -> set[tuple[str, str, str]]:
    rows = catalog.pg("SELECT constraint_name, target_table_name, target_columns FROM "
                      f"information_schema.table_constraints WHERE constraint_type = 'RELATIONSHIP' "
                      f"AND table_name = '{table}'")
    return {(r["constraint_name"], r["target_table_name"], r["target_columns"]) for r in rows}


class TestWireCatalogListsNamedEdges:
    def test_declaring_side_carries_names(self, catalog: ServedCatalog) -> None:
        assert _constraints(catalog, "orders") == {
            ("billing_address", "addresses", "id"), ("shipping_address", "addresses", "id")}
        usage = catalog.pg("SELECT constraint_name, column_name FROM information_schema.key_column_usage "
                           "WHERE table_name = 'orders'")
        assert {(r["constraint_name"], r["column_name"]) for r in usage} == {
            ("billing_address", "billing_address_id"), ("shipping_address", "shipping_address_id"),
            ("billing_address_fkey", "billing_address_id"), ("shipping_address_fkey", "shipping_address_id"),
            ("orders_pkey", "id")}

    def test_target_side_lists_no_incoming_edge(self, catalog: ServedCatalog) -> None:
        assert _constraints(catalog, "addresses") == set()


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers", data_source=DS, sql_table="customers",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                 DatasetField(name="name", datatype=DataType.STRING)],
    )


#: Order → (billing city, shipping city); Cy has no order.
SEED = [
    "CREATE TABLE addresses (id INTEGER PRIMARY KEY, city VARCHAR)",
    "INSERT INTO addresses VALUES (1, 'Oslo'), (2, 'Lima'), (3, 'Kyiv')",
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR)",
    "INSERT INTO customers VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Cy')",
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, billing_address_id INTEGER, shipping_address_id INTEGER, "
    "legacy_addr INTEGER, customer_id INTEGER, status VARCHAR)",
    "INSERT INTO orders VALUES (1, 1, 2, NULL, 1, 'paid'), (2, 1, 1, NULL, 1, 'open'), (3, 2, 3, NULL, 2, 'void')",
]


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    orders = orders_with(*named_pair(), relationship_to([["customer_id", "id"]], target="customers"))
    with served(tmp_path_factory.mktemp("edge-rows"), statements=SEED,
                datasets=[orders, addresses_dataset(), _customers()], data_source=DS) as running:
        yield running


class TestWireStatementsFollowTheDeclaredEdge:
    def test_reverse_direction_join_returns_each_customers_orders(self, servers: Servers) -> None:
        sql = (
            'SELECT "Orders"."status" AS "s" FROM "ds"."customers" '
            'LEFT JOIN (SELECT "ds"."orders"."id" AS "id", "ds"."orders"."customer_id" AS "customer_id", '
            '"ds"."orders"."status" AS "status" FROM "ds"."orders") AS "Orders" '
            'ON "ds"."customers"."id" = "Orders"."customer_id"'
        )
        assert Counter(pg_rows(servers, sql, data_source=DS)) == Counter([("paid",), ("open",), ("void",), (None,)])

    def test_parallel_join_reads_the_edge_its_columns_name(self, servers: Servers) -> None:
        sql = (
            'SELECT "ds"."orders"."id" AS "id", "Ship"."city" AS "c" FROM "ds"."orders" '
            'LEFT JOIN (SELECT "ds"."addresses"."id" AS "id", "ds"."addresses"."city" AS "city" '
            'FROM "ds"."addresses") AS "Ship" '
            'ON "ds"."orders"."shipping_address_id" = "Ship"."id"'
        )
        assert sorted(pg_rows(servers, sql, data_source=DS)) == [(1, "Lima"), (2, "Oslo"), (3, "Kyiv")]

    def test_an_edge_name_is_a_path_segment(self, servers: Servers) -> None:
        sql = "SELECT id, orders.shipping_address.city, orders.billing_address.city FROM ds.orders ORDER BY id"
        assert pg_rows(servers, sql, data_source=DS) == [(1, "Lima", "Oslo"), (2, "Oslo", "Oslo"), (3, "Kyiv", "Lima")]


class TestIngestReportListsNamedEdges:
    def test_name_only_update_is_rendered(self) -> None:
        addition = DatasetAddition(dataset_name="transactions", data_source=DS, named_relationships=["coupon_usage"])
        assert addition.has_changes
        assert any("coupon_usage" in d for d in _updated_detail_lines(addition))

    def test_metadata_only_update_is_rendered(self) -> None:
        addition = DatasetAddition(dataset_name="orders", data_source=DS, metadata_changed=True)
        assert (addition.has_changes, _updated_detail_lines(addition)) == (True, ["+key metadata"])

    def test_table_rename_only_update_has_changes(self) -> None:
        addition = DatasetAddition(dataset_name="reports", data_source=DS, sql_table_change="reports → rest.reports")
        assert addition.has_changes
