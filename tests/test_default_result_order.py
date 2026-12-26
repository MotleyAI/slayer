"""A query with dimensions and no ``order`` is ordered by its dimensions (spec: queries/result-order)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.sqlite_conn import transaction
from tests._dataset_dimension_fixtures import TWINS, twins_engine
from tests._engine_helpers import _engine_generate, seeded_exec_engine
from tests._query_namespace_fixtures import tpch_engine
from tests._wire_engine import wire_of

REVENUE = "sum(orders.order_total)"
STORE_MONTH: dict[str, Any] = {
    "population": "orders", "metrics": [REVENUE], "dimensions": ["stores.name", "date_trunc('month', orders.ordered_at)"],
}
STATUS_MONTH: dict[str, Any] = {
    "population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status", "date_trunc('month', orders.ordered_at)"],
}
STATUS_MONTH_EXPLICIT: dict[str, Any] = {
    **STATUS_MONTH,
    "order": [
        {"field": "orders.status", "direction": "asc"},
        {"field": "date_trunc('month', orders.ordered_at)", "direction": "asc"},
    ],
}
PER_CUSTOMER_STAGE: dict[str, Any] = {
    "name": "per_customer", "population": "orders",
    "dimensions": ["orders.customer_id", "orders.region"], "metrics": [{"metric": REVENUE, "alias": "rev"}],
}
BY_REGION_STAGE: dict[str, Any] = {
    "population": "per_customer", "dimensions": ["per_customer.region"], "metrics": [{"metric": "sum(per_customer.rev)", "alias": "total"}],
}
SPINE: dict[str, Any] = {
    "population": "orders", "dimensions": ["orders.region"], "metrics": [REVENUE],
    "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month",
                         "date_range": ["2024-01-01", "2024-03-31"]}],
}

_STORES_ROWS = [(1, "Beta"), (2, "Alpha"), (3, "Gamma")]
_CUSTOMERS_ROWS = [(1, "Zed"), (2, "Amy"), (3, "Mo")]
# (id, store_id, customer_id, status, region, order_total, ordered_at) — deliberately unsorted.
_ORDERS_ROWS = [
    (1, 1, 1, "c", "EU", 10.0, "2024-02-10"),
    (2, 2, 2, "a", "US", 20.0, "2024-01-05"),
    (3, 3, 3, None, "EU", 70.0, "2024-03-01"),
    (4, 1, 2, "d", "US", 55.0, "2024-01-20"),
    (5, 2, 3, "b", "EU", 30.0, "2024-02-25"),
    (6, 3, 1, "a", "US", 5.0, "2024-03-15"),
    (7, 1, 3, "d", "EU", 80.0, "2024-02-02"),
]


def _stores() -> SlayerDataset:
    return SlayerDataset(
        name="stores", data_source="test", source="stores",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="name", datatype=DataType.STRING)], primary_key=['id'],
    )


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers", data_source="test", source="customers",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="name", datatype=DataType.STRING)], primary_key=['id'],
    )


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders", data_source="test", source="orders", default_time_dimension="ordered_at",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="store_id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="order_total", datatype=DataType.FLOAT),
            DatasetField(name="ordered_at", datatype=DataType.DATE),
            # Sorts opposite to order_total: big orders label "a-big".
            DatasetField(
                name="size_label", datatype=DataType.STRING,
                expression="CASE WHEN order_total >= 50 THEN 'a-big' ELSE 'b-small' END",
            ),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="stores", from_columns=["store_id"], to_columns=["id"]),
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
        ],
    )


def _per_customer_backed() -> SlayerDataset:
    return SlayerDataset(
        name="per_customer_m", data_source="test",
        source_queries=[SlayerQuery.model_validate({k: v for k, v in PER_CUSTOMER_STAGE.items() if k != "name"})],
    )


def _datasets() -> list[SlayerDataset]:
    return [_orders(), _stores(), _customers()]


def _seed_sqlite(db_path: str) -> None:
    with transaction(db_path) as con:
        con.execute("CREATE TABLE stores (id INTEGER PRIMARY KEY, name TEXT)")
        con.executemany("INSERT INTO stores VALUES (?,?)", _STORES_ROWS)
        con.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)")
        con.executemany("INSERT INTO customers VALUES (?,?)", _CUSTOMERS_ROWS)
        con.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, store_id INTEGER, customer_id INTEGER, "
            "status TEXT, region TEXT, order_total REAL, ordered_at TEXT)")
        con.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?)", _ORDERS_ROWS)


def _seed_duckdb(db_path: str) -> None:
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect(db_path)
    try:
        con.execute("CREATE TABLE stores (id INTEGER, name VARCHAR)")
        con.executemany("INSERT INTO stores VALUES (?,?)", _STORES_ROWS)
        con.execute("CREATE TABLE customers (id INTEGER, name VARCHAR)")
        con.executemany("INSERT INTO customers VALUES (?,?)", _CUSTOMERS_ROWS)
        con.execute(
            "CREATE TABLE orders (id INTEGER, store_id INTEGER, customer_id INTEGER, "
            "status VARCHAR, region VARCHAR, order_total DOUBLE, ordered_at DATE)")
        con.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?)", _ORDERS_ROWS)
    finally:
        con.close()


_SEEDS = {"sqlite": _seed_sqlite, "duckdb": _seed_duckdb}


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request) -> AsyncIterator[SlayerQueryEngine]:
    async with seeded_exec_engine(
        dialect=request.param, seed=_SEEDS[request.param], datasets=[*_datasets(), _per_customer_backed()],
    ) as (eng, _db):
        yield eng


async def _sql(query: Any, *, dialect: str) -> str:
    models = [*_datasets(), _per_customer_backed()]
    return await _engine_generate(query=query, dataset=models[0], extra_datasets=models[1:], dialect=dialect)


def _outer_order(sql: str, *, dialect: str) -> exp.Order | None:
    """The top-level statement's ORDER BY."""
    return sqlglot.parse_one(sql, dialect=dialect).args.get("order")


def _ordered_ctes(sql: str, *, dialect: str) -> list[str]:
    """Names of CTEs whose body carries an ORDER BY."""
    tree = sqlglot.parse_one(sql, dialect=dialect)
    return [cte.alias for cte in tree.find_all(exp.CTE) if cte.this.args.get("order") is not None]


def _order_text(sql: str, *, dialect: str) -> str:
    order = _outer_order(sql, dialect=dialect)
    assert order is not None, f"no outermost ORDER BY:\n{sql}"
    return order.sql(dialect=dialect)


def _null_last_key(value: Any) -> tuple[bool, Any]:
    return (value is None, "" if value is None else str(value))


def _column(resp: SlayerResponse, key: str) -> list[Any]:
    return [row[key] for row in resp.data]


def _month(value: Any) -> str:
    return str(value)[:7]


DIALECTS = ["sqlite", "duckdb", "postgres"]


class TestEmission:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_default_order_is_the_explicit_ascending_order(self, dialect) -> None:
        explicit = {**STORE_MONTH, "order": [
            {"field": "stores.name", "direction": "asc"},
            {"field": "date_trunc('month', orders.ordered_at)", "direction": "asc"},
        ]}
        default_sql = await _sql(STORE_MONTH, dialect=dialect)
        assert _outer_order(default_sql, dialect=dialect) is not None
        assert default_sql == await _sql(explicit, dialect=dialect)

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_dimensions_then_time_dimensions(self, dialect) -> None:
        query = {
            "population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status", "orders.region"],
            "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
        }
        explicit = {**query, "order": [
            {"field": "orders.status", "direction": "asc"},
            {"field": "orders.region", "direction": "asc"},
            {"field": "date_trunc('month', orders.ordered_at)", "direction": "asc"},
        ]}
        assert await _sql(query, dialect=dialect) == await _sql(explicit, dialect=dialect)

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_empty_order_list_means_no_order(self, dialect) -> None:
        assert await _sql({**STATUS_MONTH, "order": []}, dialect=dialect) == await _sql(
            STATUS_MONTH_EXPLICIT, dialect=dialect,
        )

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_explicit_order_used_verbatim(self, dialect) -> None:
        query = {
            "population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status", "orders.region"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        }
        text = _order_text(await _sql(query, dialect=dialect), dialect=dialect)
        assert "status" not in text
        assert "region" not in text

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_raw_rows_are_not_ordered(self, dialect) -> None:
        query = {"population": "orders", "dimensions": ["orders.status", "orders.region"], "distinct_dimension_values": False}
        assert _outer_order(await _sql(query, dialect=dialect), dialect=dialect) is None

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_measure_only_is_not_ordered(self, dialect) -> None:
        query = {"population": "orders", "metrics": [REVENUE, "count(orders.*)"]}
        assert _outer_order(await _sql(query, dialect=dialect), dialect=dialect) is None


class TestExecution:
    async def test_monthly_revenue_by_store_is_sorted(self, engine) -> None:
        resp = await engine.execute(STORE_MONTH)
        keys = [(r["stores.name"], _month(r["orders.ordered_at"])) for r in resp.data]
        assert keys == sorted(keys)
        assert len(keys) == 5

    async def test_null_dimension_sorts_last(self, engine) -> None:
        resp = await engine.execute({"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status"]})
        assert _column(resp, "orders.status") == ["a", "b", "c", "d", None]

    async def test_identical_to_explicit_spelling(self, engine) -> None:
        default = await engine.execute(STATUS_MONTH)
        explicit = await engine.execute(STATUS_MONTH_EXPLICIT)
        assert default.data == explicit.data
        statuses = _column(default, "orders.status")
        assert statuses[-1] is None
        assert statuses.index(None) == len(statuses) - 1

    async def test_default_order_picks_the_page(self, engine) -> None:
        resp = await engine.execute({
            "population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status"], "limit": 2, "offset": 1,
        })
        assert _column(resp, "orders.status") == ["b", "c"]

    async def test_explicit_order_wins(self, engine) -> None:
        resp = await engine.execute({
            "population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.region"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        })
        # EU has 4 orders, US 3.
        assert _column(resp, "orders.region") == ["EU", "US"]

    async def test_computed_and_joined_dimensions_sort_by_projected_values(self, engine) -> None:
        resp = await engine.execute({
            "population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.size_label", "customers.name"],
        })
        keys = [(r["orders.size_label"], r["customers.name"]) for r in resp.data]
        assert keys == [("a-big", "Amy"), ("a-big", "Mo"), ("b-small", "Amy"), ("b-small", "Mo"), ("b-small", "Zed")]


class TestOnlyOutermost:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_query_list_inner_stage_unordered(self, dialect) -> None:
        sql = await _sql([PER_CUSTOMER_STAGE, BY_REGION_STAGE], dialect=dialect)
        assert _ordered_ctes(sql, dialect=dialect) == []
        assert "region" in _order_text(sql, dialect=dialect)
        assert "customer_id" not in _order_text(sql, dialect=dialect)

    async def test_query_list_final_stage_rows_sorted(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute([PER_CUSTOMER_STAGE, BY_REGION_STAGE])
        assert [r for r in resp.columns if r.endswith("region")]
        region_key = next(c for c in resp.columns if c.endswith("region"))
        assert _column(resp, region_key) == ["EU", "US"]

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_query_backed_model_backing_query_unordered(self, dialect) -> None:
        sql = await _sql({
            "population": "per_customer_m", "dimensions": ["per_customer_m.region"],
            "metrics": [{"metric": "sum(per_customer_m.rev)", "alias": "total"}],
        }, dialect=dialect)
        assert _ordered_ctes(sql, dialect=dialect) == []
        assert "region" in _order_text(sql, dialect=dialect)

    async def test_saved_query_used_as_source_unordered(self, engine: SlayerQueryEngine) -> None:
        await engine.create_dataset_from_query(query=[PER_CUSTOMER_STAGE, BY_REGION_STAGE], name="by_region")
        resp = await engine.execute(
            {"population": "by_region", "dimensions": ["by_region.region"], "metrics": ["sum(by_region.total)"]}, dry_run=True,
        )
        assert resp.sql is not None
        assert _ordered_ctes(resp.sql, dialect="duckdb") == []
        assert _outer_order(resp.sql, dialect="duckdb") is not None

    async def test_saved_query_run_by_name_is_ordered(self, engine: SlayerQueryEngine) -> None:
        await engine.create_dataset_from_query(
            query={"population": "orders", "dimensions": ["orders.status"], "metrics": ["count(orders.*)"]},
            name="status_counts",
        )
        resp = await engine.execute("status_counts")
        assert _column(resp, "orders.status") == ["a", "b", "c", "d", None]

    async def test_refined_saved_query_is_ordered(self, engine: SlayerQueryEngine) -> None:
        await engine.create_dataset_from_query(
            query={"population": "orders", "dimensions": ["orders.status"], "metrics": ["count(orders.*)"]},
            name="status_counts",
        )
        resp = await engine.execute("status_counts", refine={"dimensions": ["orders.region"]})
        keys = [(r["orders.status"], r["orders.region"]) for r in resp.data]
        assert keys == sorted(keys, key=lambda k: (_null_last_key(k[0]), _null_last_key(k[1])))
        assert keys[-1][0] is None

    async def test_saved_multistage_query_ordered_on_final_stage(self, engine: SlayerQueryEngine) -> None:
        await engine.create_dataset_from_query(query=[PER_CUSTOMER_STAGE, BY_REGION_STAGE], name="by_region")
        resp = await engine.execute("by_region")
        region_key = next(c for c in resp.columns if c.endswith("region"))
        assert _column(resp, region_key) == ["EU", "US"]
        sql = (await engine.execute("by_region", dry_run=True)).sql
        assert sql is not None
        assert _outer_order(sql, dialect="duckdb") is not None
        assert _ordered_ctes(sql, dialect="duckdb") == []


class TestCombinations:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_transform_measure_matches_explicit_spelling(self, dialect) -> None:
        query = {"population": "orders", "metrics": [REVENUE, f"change_pct({REVENUE})"],
                 "dimensions": ["date_trunc('month', orders.ordered_at)"]}
        explicit = {**query, "order": [{"field": "date_trunc('month', orders.ordered_at)", "direction": "asc"}]}
        sql = await _sql(query, dialect=dialect)
        assert _outer_order(sql, dialect=dialect) is not None
        assert sql == await _sql(explicit, dialect=dialect)

    async def test_transform_values_unchanged(self, engine) -> None:
        query = {"population": "orders", "metrics": [REVENUE, f"change_pct({REVENUE})"],
                 "dimensions": ["date_trunc('month', orders.ordered_at)"]}
        explicit = {**query, "order": [{"field": "date_trunc('month', orders.ordered_at)", "direction": "asc"}]}
        default = await engine.execute(query)
        assert default.data == (await engine.execute(explicit)).data
        months = [_month(v) for v in _column(default, "orders.ordered_at")]
        assert months == ["2024-01", "2024-02", "2024-03"]

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_hidden_order_only_slot_gets_no_default(self, dialect) -> None:
        query = {"population": "orders", "dimensions": ["orders.status"], "metrics": ["count(orders.*)"],
                 "order": [{"field": REVENUE, "direction": "desc"}]}
        assert "status" not in _order_text(await _sql(query, dialect=dialect), dialect=dialect)

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_filter_only_hidden_value_excluded_from_default(self, dialect) -> None:
        query = {"population": "orders", "dimensions": ["orders.status"], "metrics": ["count(orders.*)"],
                 "filter": [f"{REVENUE} > 0"]}
        explicit = {**query, "order": [{"field": "orders.status", "direction": "asc"}]}
        sql = await _sql(query, dialect=dialect)
        assert _outer_order(sql, dialect=dialect) is not None
        assert sql == await _sql(explicit, dialect=dialect)

    async def test_filter_only_hidden_value_rows_sorted(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute({"population": "orders", "dimensions": ["orders.status"], "metrics": ["count(orders.*)"],
                                     "filter": [f"{REVENUE} > 0"]})
        assert resp.columns == ["orders.status", "orders._count"]
        assert _column(resp, "orders.status") == ["a", "b", "c", "d", None]

    async def test_time_spine_query_is_ordered(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(SPINE)
        spine_key = next(c for c in resp.columns if "timestamp" in c)
        keys = [(r["orders.region"], _month(r[spine_key])) for r in resp.data]
        assert keys == sorted(keys, key=lambda k: (_null_last_key(k[0]), k[1]))
        assert len(keys) == 6
        explicit = {**SPINE, "order": [
            {"field": "orders.region", "direction": "asc"},
            {"field": "date_trunc('month', time_spine.timestamp)", "direction": "asc"},
        ]}
        sql = (await engine.execute(SPINE, dry_run=True)).sql
        assert sql is not None
        assert _outer_order(sql, dialect="duckdb") is not None
        assert sql == (await engine.execute(explicit, dry_run=True)).sql


class TestFacades:
    SQL = "SELECT status, SUM(order_total) FROM orders GROUP BY status"

    async def test_pg_facade_query_is_ordered(self, engine) -> None:
        async with wire_of(engine, data_source="test") as wire:
            rows = (await wire.pg(self.SQL)).rows
        assert [row[0] for row in rows] == ["a", "b", "c", "d", None]

    async def test_flight_facade_query_is_ordered(self, engine) -> None:
        async with wire_of(engine, data_source="test") as wire:
            table = await wire.flight(self.SQL)
        assert table.column(0).to_pylist() == ["a", "b", "c", "d", None]


class TestDatasetDimensions:
    """A dataset dimension's row identity follows the shown columns in the default order."""

    @pytest.mark.parametrize("dialect", ["sqlite", "duckdb"])
    async def test_rows_alike_in_every_shown_column_page_deterministically(self, dialect: str) -> None:
        async with twins_engine(dialect) as twins:
            first = await twins.execute({**TWINS, "limit": 1})
            second = await twins.execute({**TWINS, "limit": 1, "offset": 1})
        assert [(r["orders.customers.name"], r["orders.amount_sum"]) for r in first.data] == [("Ann", 30.0)]
        assert [(r["orders.customers.name"], r["orders.amount_sum"]) for r in second.data] == [("Ann", 5.0)]
        assert first.sql is not None
        order = _outer_order(first.sql, dialect=dialect)
        assert order is not None
        assert len(order.expressions) == 2

    @pytest.mark.parametrize("dialect", ["sqlite", "duckdb"])
    async def test_a_composite_row_identity_orders_by_each_of_its_fields(self, dialect: str) -> None:
        query: dict[str, Any] = {"population": "lineitem", "dimensions": ["lineitem.partsupp.*"],
                                 "metrics": ["sum(lineitem.quantity)"]}
        fields = {**query, "dimensions": ["lineitem.partsupp.part_key", "lineitem.partsupp.supp_key"]}
        async with tpch_engine(dialect) as tpch:
            star = await tpch.execute(query)
            twin = await tpch.execute(fields)
        key = "lineitem.quantity_sum"
        assert _column(star, key) == _column(twin, key)
        assert star.sql is not None
        order = _outer_order(star.sql, dialect=dialect)
        assert order is not None
        assert len(order.expressions) == 2

    async def test_a_stage_grain_identity_holding_null_sorts_as_an_ascending_order(self, engine) -> None:
        stage = {"name": "s1", "population": "orders", "dimensions": ["orders.status"],
                 "metrics": [{"metric": REVENUE, "alias": "rev"}]}
        final = {"population": "s1", "metrics": [{"metric": "sum(s1.rev)", "alias": "total"}]}
        star = await engine.execute([stage, {**final, "dimensions": ["s1.*"]}])
        twin = await engine.execute([stage, {**final, "dimensions": ["s1.status"]}])
        assert _column(star, "total") == _column(twin, "total") == [25.0, 30.0, 10.0, 135.0, 70.0]

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_an_explicit_order_appends_no_row_identity(self, dialect: str) -> None:
        sql = await _sql({"population": "orders", "dimensions": ["orders.customers.*"], "metrics": [REVENUE],
                          "order": [{"field": REVENUE, "direction": "desc"}]}, dialect=dialect)
        order = _outer_order(sql, dialect=dialect)
        assert order is not None
        assert len(order.expressions) == 1
