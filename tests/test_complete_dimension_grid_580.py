"""Unit tests for issue #580: complete dimension grid with fill values across SQLite and DuckDB."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from pydantic import ValidationError

from slayer.core.enums import DataType
from slayer.core.errors import (
    AmbiguousReferenceError,
    UnknownReferenceError,
)
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.lang import to_slayer_sql

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2015_fixtures import (
    BACKENDS,
    JAN_MAR,
    NOW,
    bucket_key,
    by_bucket,
    m,
    num,
    spine_engine,
    spine_query,
)
from tests._dev2474_fixtures import FLIGHTS_DS
from tests._dev2476_fixtures import concept_query, dim, flights, metric, offline_engine_store, rewritten
from tests._engine_helpers import _engine_generate, owned_query_engine, seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked
from tests._time_points_fixtures import PinnedClock


# ---------------------------------------------------------------------------
# Fixtures: transition matrix + nullable values + multi-category orders
# ---------------------------------------------------------------------------

# 4 distinct values of tier_last_year (bronze, silver, gold, plat) and
# 4 distinct values of tier_this_year (bronze, silver, gold, plat),
# with sparse transitions (only 5 of 16 cells populated).
TRANSITIONS_TABLE = TableSpec(
    name="transitions",
    columns=[
        ("id", "INT"),
        ("customer_id", "INT"),
        ("region", "TEXT"),
        ("tier_last_year", "TEXT"),
        ("tier_this_year", "TEXT"),
        ("amount", "DOUBLE"),
        ("note", "TEXT"),
    ],
    rows=[
        (1, 101, "N", "bronze", "bronze", 10.0, "kept"),
        (2, 102, "N", "bronze", "silver", 25.0, "up"),
        (3, 102, "N", "bronze", "silver", 15.0, "up2"),
        (4, 103, "S", "silver", "gold", 50.0, "jump"),
        (5, 104, "S", "gold", "plat", 100.0, "top"),
        (6, 105, "N", "plat", "gold", 80.0, "down"),
        # Real row with NULL amount to verify present NULL aggregates vs missing cells.
        (7, 106, "S", "silver", "silver", None, None),
    ],
)

NULLABLE_DIMS_TABLE = TableSpec(
    name="nullable_events",
    columns=[("id", "INT"), ("cat_a", "TEXT"), ("cat_b", "TEXT"), ("val", "DOUBLE")],
    rows=[
        (1, None, "X", 10.0),
        (2, "A", "Y", 20.0),
        (3, "A", None, 30.0),
    ],
)

SPINE_ORDERS_TABLE = TableSpec(
    name="orders",
    columns=[
        ("id", "INT"),
        ("customer_id", "INT"),
        ("order_date", "DATE"),
        ("amount", "DOUBLE"),
        ("channel", "TEXT"),
    ],
    rows=[
        (1, 1, "2025-01-10", 100.0, "web"),
        (2, 2, "2025-01-20", 50.0, "store"),
        (3, 1, "2025-02-05", 70.0, "web"),
    ],
)

SPINE_CUSTOMERS_TABLE = TableSpec(
    name="customers",
    columns=[("id", "INT"), ("region", "TEXT")],
    rows=[(1, "N"), (2, "S"), (3, "E")],
)


def _transitions_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="transitions",
        source="transitions",
        data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="tier_last_year", datatype=DataType.STRING),
            DatasetField(name="tier_this_year", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="note", datatype=DataType.STRING),
        ],
        primary_key=["id"],
        metrics=[
            DatasetMetric(name="customer_count", expression="count(id)"),
            DatasetMetric(name="distinct_customers", expression="count_distinct(customer_id)"),
            DatasetMetric(name="avg_per_row", expression="sum(amount) / count(id)"),
        ],
    )


def _nullable_events_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="nullable_events",
        source="nullable_events",
        data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="cat_a", datatype=DataType.STRING),
            DatasetField(name="cat_b", datatype=DataType.STRING),
            DatasetField(name="val", datatype=DataType.FLOAT),
        ],
        primary_key=["id"],
    )


def _channel_orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        source="orders",
        data_source="test",
        default_time_dimension="order_date",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="order_date", datatype=DataType.DATE),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="channel", datatype=DataType.STRING),
        ],
        primary_key=["id"],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )


def _simple_customers_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        source="customers",
        data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region", datatype=DataType.STRING),
        ],
        primary_key=["id"],
    )


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def grid_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    backend = request.param
    async with checked(seeded_exec_engine(
        dialect=backend,
        seed=lambda p: seed_backend(
            backend, p, [TRANSITIONS_TABLE, NULLABLE_DIMS_TABLE, SPINE_ORDERS_TABLE, SPINE_CUSTOMERS_TABLE],
        ),
        datasets=[
            _transitions_dataset(),
            _nullable_events_dataset(),
            _channel_orders_dataset(),
            _simple_customers_dataset(),
        ],
        clock=PinnedClock(NOW),
    )) as (engine, _db):
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def ts_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with checked(spine_engine(request.param)) as eng:
        yield eng


# ---------------------------------------------------------------------------
# 1. Backward compatibility: queries without complete are unchanged
# ---------------------------------------------------------------------------

class TestBackwardCompatibility:
    def test_default_serialization_omits_complete_and_fill_value(self) -> None:
        q = SlayerQuery.model_validate({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": ["count(transitions.*)"],
        })
        assert q.complete is None
        assert q.fill_value is None
        dumped = q.model_dump(mode="json")
        assert "complete" not in dumped
        assert "fill_value" not in dumped

    @MODULE_LOOP
    async def test_query_without_complete_is_unchanged(self, grid_engine: SlayerQueryEngine) -> None:
        base = {
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
        }
        without = await grid_engine.execute(base)
        with_false = await grid_engine.execute({**base, "complete": False})
        assert len(without.data) == 6
        assert without.data == with_false.data
        assert without.sql == with_false.sql
        assert "complete_grid" not in (without.sql or "")


# ---------------------------------------------------------------------------
# 2. Core transition matrix & fill semantics
# ---------------------------------------------------------------------------

class TestTransitionMatrixAndFills:
    @MODULE_LOOP
    async def test_4x4_transition_matrix_count_defaults_to_zero(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 16
        grid = {
            (r["transitions.tier_last_year"], r["transitions.tier_this_year"]): r["n"]
            for r in resp.data
        }
        assert grid[("bronze", "bronze")] == 1
        assert grid[("bronze", "silver")] == 2
        assert grid[("silver", "gold")] == 1
        assert grid[("silver", "silver")] == 1
        assert grid[("gold", "plat")] == 1
        assert grid[("plat", "gold")] == 1
        # Missing cells get 0 for count
        assert grid[("bronze", "plat")] == 0
        assert grid[("plat", "bronze")] == 0
        assert sum(1 for v in grid.values() if v == 0) == 10

    @MODULE_LOOP
    async def test_complete_true_matches_explicit_all_dimensions(self, grid_engine: SlayerQueryEngine) -> None:
        explicit = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        all_dims = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": True,
        })
        assert explicit.data == all_dims.data

    @MODULE_LOOP
    async def test_count_like_vs_non_count_vs_expression_measures(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [
                m("count(transitions.*)", "cnt"),
                m("count_distinct(transitions.customer_id)", "cnt_d"),
                m("count(transitions.*) FILTER (WHERE transitions.amount > 20)", "cnt_flt"),
                m("transitions.customer_count", "saved_cnt"),
                m("sum(transitions.amount)", "total"),
                m("avg(transitions.amount)", "avg_amt"),
                m("count(transitions.*) + 1", "expr_over_cnt"),
                m("transitions.avg_per_row", "saved_expr"),
            ],
            "complete": ["tier_last_year", "tier_this_year"],
        })
        assert len(resp.data) == 16
        by_key = {(r["transitions.tier_last_year"], r["transitions.tier_this_year"]): r for r in resp.data}

        # Populated cell
        bs = by_key[("bronze", "silver")]
        assert bs["cnt"] == 2
        assert bs["cnt_d"] == 1
        assert bs["cnt_flt"] == 1
        assert bs["saved_cnt"] == 2
        assert num(bs["total"]) == 40.0
        assert num(bs["avg_amt"]) == 20.0
        assert bs["expr_over_cnt"] == 3
        assert num(bs["saved_expr"]) == 20.0

        # Missing cell: count-like -> 0; non-count and expressions -> None
        bp = by_key[("bronze", "plat")]
        assert bp["cnt"] == 0
        assert bp["cnt_d"] == 0
        assert bp["cnt_flt"] == 0
        assert bp["saved_cnt"] == 0
        assert bp["total"] is None
        assert bp["avg_amt"] is None
        assert bp["expr_over_cnt"] is None
        assert bp["saved_expr"] is None

    @MODULE_LOOP
    async def test_explicit_fill_value_applies_to_all_missing_measures(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [
                m("count(transitions.*)", "cnt"),
                m("sum(transitions.amount)", "total"),
                m("count(transitions.*) + 1", "expr_cnt"),
            ],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "fill_value": 0,
        })
        by_key = {(r["transitions.tier_last_year"], r["transitions.tier_this_year"]): r for r in resp.data}

        # Missing cell gets fill_value=0 for every measure
        bp = by_key[("bronze", "plat")]
        assert bp["cnt"] == 0
        assert num(bp["total"]) == 0.0
        assert bp["expr_cnt"] == 0

        # Present cell with genuinely NULL amount keeps NULL (not a missing cell)
        ss = by_key[("silver", "silver")]
        assert ss["cnt"] == 1
        assert ss["total"] is None

    @MODULE_LOOP
    async def test_negative_and_string_fill_values(self, grid_engine: SlayerQueryEngine) -> None:
        resp_neg = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("sum(transitions.amount)", "total"), m("count(transitions.*)", "cnt")],
            "complete": True,
            "fill_value": -1,
        })
        by_key = {(r["transitions.tier_last_year"], r["transitions.tier_this_year"]): r for r in resp_neg.data}
        assert num(by_key[("bronze", "plat")]["total"]) == -1.0
        assert by_key[("bronze", "plat")]["cnt"] == -1

        resp_str = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("min(transitions.note)", "first_note")],
            "complete": True,
            "fill_value": "none",
        })
        by_key_str = {(r["transitions.tier_last_year"], r["transitions.tier_this_year"]): r for r in resp_str.data}
        assert by_key_str[("bronze", "plat")]["first_note"] == "none"
        assert by_key_str[("bronze", "bronze")]["first_note"] == "kept"

    @MODULE_LOOP
    async def test_complete_without_metrics_dimension_only(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 16


# ---------------------------------------------------------------------------
# 3. Single dimension, partial subset, computed dimensions, NULLs
# ---------------------------------------------------------------------------

class TestDimensionShapes:
    @MODULE_LOOP
    async def test_single_dimension(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year"],
        })
        got = {r["transitions.tier_last_year"]: r["n"] for r in resp.data}
        assert got == {"bronze": 3, "silver": 2, "gold": 1, "plat": 1}

    @MODULE_LOOP
    async def test_partial_subset_of_dimensions(self, grid_engine: SlayerQueryEngine) -> None:
        # 3 dimensions: region (2 values: N, S), tier_last_year (4 values), tier_this_year (4 values).
        # Completing only tier_last_year and tier_this_year produces 2 * 4 * 4 = 32 rows.
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.region", "transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 32
        by_key = {
            (r["transitions.region"], r["transitions.tier_last_year"], r["transitions.tier_this_year"]): r["n"]
            for r in resp.data
        }
        assert by_key[("N", "bronze", "silver")] == 2
        assert by_key[("S", "bronze", "silver")] == 0
        assert by_key[("N", "gold", "plat")] == 0
        assert by_key[("S", "gold", "plat")] == 1

    @MODULE_LOOP
    async def test_computed_dimensions_aliased_and_unaliased(self, grid_engine: SlayerQueryEngine) -> None:
        # Aliased computed dimension referenced by alias
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": [
                {"field": "CASE WHEN transitions.amount >= 50 THEN 'high' ELSE 'low' END", "alias": "band"},
                "transitions.region",
            ],
            "metrics": [m("count(transitions.*)", "n")],
            "filters": ["transitions.amount IS NOT NULL"],
            "complete": ["band", "transitions.region"],
        })
        got = {(r["band"], r["transitions.region"]): r["n"] for r in resp.data}
        assert got == {("high", "N"): 1, ("high", "S"): 2, ("low", "N"): 3, ("low", "S"): 0}

        # Unaliased computed dimension with complete=True
        resp_unaliased = await grid_engine.execute({
            "population": "transitions",
            "dimensions": [
                "CASE WHEN transitions.amount >= 50 THEN 'high' ELSE 'low' END",
                "transitions.region",
            ],
            "metrics": [m("count(transitions.*)", "n")],
            "filters": ["transitions.amount IS NOT NULL"],
            "complete": True,
        })
        assert len(resp_unaliased.data) == 4
        assert sorted(r["n"] for r in resp_unaliased.data) == [0, 1, 2, 3]

    @MODULE_LOOP
    async def test_null_dimension_values_preserved_null_safely(self, grid_engine: SlayerQueryEngine) -> None:
        # cat_a has {None, 'A'}; cat_b has {None, 'X', 'Y'} -> 2 * 3 = 6 combinations.
        resp = await grid_engine.execute({
            "population": "nullable_events",
            "dimensions": ["nullable_events.cat_a", "nullable_events.cat_b"],
            "metrics": [m("count(nullable_events.*)", "cnt"), m("sum(nullable_events.val)", "s")],
            "complete": ["nullable_events.cat_a", "nullable_events.cat_b"],
        })
        assert len(resp.data) == 6
        got = {
            (r["nullable_events.cat_a"], r["nullable_events.cat_b"]): (r["cnt"], num(r["s"]))
            for r in resp.data
        }
        assert got == {
            (None, "X"): (1, 10.0),
            (None, "Y"): (0, None),
            (None, None): (0, None),
            ("A", "X"): (0, None),
            ("A", "Y"): (1, 20.0),
            ("A", None): (1, 30.0),
        }

    @MODULE_LOOP
    async def test_duplicate_complete_entries_deduplicated(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 16


# ---------------------------------------------------------------------------
# 4. Time dimensions + time spine gap-filling
# ---------------------------------------------------------------------------

class TestTimeDimensionsAndSpine:
    @MODULE_LOOP
    async def test_regular_time_dimension_with_categorical_dimension(self, grid_engine: SlayerQueryEngine) -> None:
        # orders has Jan (web, store) and Feb (web only) -> completing channel gives 2 months * 2 channels = 4 rows.
        for complete_spec in (
            ["orders.channel"],
            ["orders.channel", "orders.order_date"],
            ["orders.channel", "date_trunc('month', orders.order_date)"],
            True,
        ):
            resp = await grid_engine.execute({
                "population": "orders",
                "dimensions": ["orders.channel"],
                "time_dimensions": [{"field": "orders.order_date", "granularity": "month"}],
                "metrics": [m("count(orders.*)", "n"), m("sum(orders.amount)", "s")],
                "complete": complete_spec,
            })
            got = {
                (r["orders.channel"], bucket_key(r["orders.order_date"])): (r["n"], num(r["s"]))
                for r in resp.data
            }
            assert got == {
                ("web", "2025-01"): (1, 100.0),
                ("store", "2025-01"): (1, 50.0),
                ("web", "2025-02"): (1, 70.0),
                ("store", "2025-02"): (0, None),
            }, complete_spec

    @MODULE_LOOP
    async def test_time_spine_with_categorical_dimensions(self, grid_engine: SlayerQueryEngine) -> None:
        # orders has (N, web) in Jan/Feb and (S, store) in Jan.
        # With time_spine Jan..Mar and complete=["customers.region", "orders.channel"]:
        # 3 months * 2 regions (N, S) * 2 channels (web, store) = 12 rows!
        resp = await grid_engine.execute({
            "dimensions": ["customers.region", "orders.channel"],
            "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
            "metrics": [m("count(orders.id)", "n"), m("sum(orders.amount)", "s")],
            "complete": ["customers.region", "orders.channel"],
        })
        assert len(resp.data) == 12
        got = {
            (r["customers.region"], r["orders.channel"], bucket_key(r["time_spine.timestamp"])): (r["n"], num(r["s"]))
            for r in resp.data
        }
        assert got[("N", "web", "2025-01")] == (1, 100.0)
        assert got[("N", "web", "2025-02")] == (1, 70.0)
        assert got[("N", "web", "2025-03")] == (0, None)
        assert got[("S", "store", "2025-01")] == (1, 50.0)
        assert got[("S", "web", "2025-01")] == (0, None)
        assert got[("N", "store", "2025-03")] == (0, None)

        # With fill_value=0: BOTH missing (region, channel) combos AND spine empty months fill sum with 0.0
        resp_zero = await grid_engine.execute({
            "dimensions": ["customers.region", "orders.channel"],
            "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
            "metrics": [m("count(orders.id)", "n"), m("sum(orders.amount)", "s")],
            "complete": ["customers.region", "orders.channel"],
            "fill_value": 0,
        })
        assert len(resp_zero.data) == 12
        got_zero = {
            (r["customers.region"], r["orders.channel"], bucket_key(r["time_spine.timestamp"])): (r["n"], num(r["s"]))
            for r in resp_zero.data
        }
        assert got_zero[("N", "web", "2025-03")] == (0, 0.0)
        assert got_zero[("S", "web", "2025-01")] == (0, 0.0)
        assert got_zero[("N", "store", "2025-02")] == (0, 0.0)
        assert got_zero[("N", "web", "2025-01")] == (1, 100.0)

    @MODULE_LOOP
    async def test_time_spine_single_categorical_dimension_with_fill_value(self, ts_engine: SlayerQueryEngine) -> None:
        resp = await ts_engine.execute(spine_query(
            metrics=[m("sum(orders.amount)", "o"), m("count(orders.id)", "n")],
            date_range=JAN_MAR,
            dimensions=["customers.region"],
            complete=["customers.region"],
            fill_value=0,
        ))
        assert by_bucket(resp, ["o", "n"], by=["region"]) == {
            ("N", "2025-01"): (100.0, 1.0),
            ("N", "2025-02"): (70.0, 1.0),
            ("N", "2025-03"): (0.0, 0.0),
            ("S", "2025-01"): (50.0, 1.0),
            ("S", "2025-02"): (0.0, 0.0),
            ("S", "2025-03"): (0.0, 0.0),
        }


# ---------------------------------------------------------------------------
# 5. Filters, empty result sets, ordering, limit, offset
# ---------------------------------------------------------------------------

class TestFiltersOrderingPagination:
    @MODULE_LOOP
    async def test_filters_scope_completed_dimension_values(self, grid_engine: SlayerQueryEngine) -> None:
        # Region N only has tier_last_year in {bronze, plat} and tier_this_year in {bronze, silver, gold} -> 2 * 3 = 6
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "filters": ["transitions.region = 'N'"],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 6
        assert {r["transitions.tier_last_year"] for r in resp.data} == {"bronze", "plat"}
        assert {r["transitions.tier_this_year"] for r in resp.data} == {"bronze", "silver", "gold"}

    @MODULE_LOOP
    async def test_empty_result_set_stays_empty(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "filters": ["transitions.region = 'NO_SUCH_REGION'"],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "fill_value": 0,
        })
        assert resp.data == []

    @MODULE_LOOP
    async def test_order_by_filled_measure_and_dimensions(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": True,
            "order": [
                {"field": "n", "direction": "asc"},
                {"field": "transitions.tier_last_year", "direction": "asc"},
                {"field": "transitions.tier_this_year", "direction": "asc"},
            ],
        })
        assert len(resp.data) == 16
        # Filled zeros sort FIRST under ASC (not as NULLs at the end!)
        counts = [r["n"] for r in resp.data]
        assert counts == [0] * 10 + [1] * 5 + [2]

    @MODULE_LOOP
    async def test_order_by_unprojected_measure(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": True,
            "order": [
                {"field": "sum(transitions.amount)", "direction": "desc"},
                {"field": "transitions.tier_last_year", "direction": "asc"},
                {"field": "transitions.tier_this_year", "direction": "asc"},
            ],
        })
        assert len(resp.data) == 16
        # Highest sum(amount) is (gold, plat)=100, then (plat, gold)=80, then (silver, gold)=50
        top3 = [(r["transitions.tier_last_year"], r["transitions.tier_this_year"]) for r in resp.data[:3]]
        assert top3 == [("gold", "plat"), ("plat", "gold"), ("silver", "gold")]

    @MODULE_LOOP
    async def test_limit_and_offset_apply_after_completion(self, grid_engine: SlayerQueryEngine) -> None:
        full = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": True,
            "order": [
                {"field": "transitions.tier_last_year", "direction": "asc"},
                {"field": "transitions.tier_this_year", "direction": "asc"},
            ],
        })
        paged = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": True,
            "order": [
                {"field": "transitions.tier_last_year", "direction": "asc"},
                {"field": "transitions.tier_this_year", "direction": "asc"},
            ],
            "limit": 5,
            "offset": 3,
        })
        assert len(full.data) == 16
        assert paged.data == full.data[3:8]

    @MODULE_LOOP
    async def test_having_filter_scopes_completed_grid(self, grid_engine: SlayerQueryEngine) -> None:
        # Groups with sum(amount) >= 50: (silver, gold)=50, (gold, plat)=100, (plat, gold)=80.
        # Distinct tier_last_year = {silver, gold, plat}, tier_this_year = {gold, plat} -> 3 * 2 = 6 rows.
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n"), m("sum(transitions.amount)", "s")],
            "filters": ["sum(transitions.amount) >= 50"],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 6
        assert {r["transitions.tier_last_year"] for r in resp.data} == {"silver", "gold", "plat"}
        assert {r["transitions.tier_this_year"] for r in resp.data} == {"gold", "plat"}

    @MODULE_LOOP
    async def test_nulls_first_and_last_ordering_on_completed_grid(self, grid_engine: SlayerQueryEngine) -> None:
        first = await grid_engine.execute({
            "population": "nullable_events",
            "dimensions": ["nullable_events.cat_a", "nullable_events.cat_b"],
            "metrics": [m("count(nullable_events.*)", "n")],
            "complete": True,
            "order": [
                {"field": "nullable_events.cat_a", "direction": "asc", "nulls": "first"},
                {"field": "nullable_events.cat_b", "direction": "asc", "nulls": "first"},
            ],
        })
        assert first.data[0]["nullable_events.cat_a"] is None
        assert first.data[0]["nullable_events.cat_b"] is None

        last = await grid_engine.execute({
            "population": "nullable_events",
            "dimensions": ["nullable_events.cat_a", "nullable_events.cat_b"],
            "metrics": [m("count(nullable_events.*)", "n")],
            "complete": True,
            "order": [
                {"field": "nullable_events.cat_a", "direction": "asc", "nulls": "last"},
                {"field": "nullable_events.cat_b", "direction": "asc", "nulls": "last"},
            ],
        })
        assert last.data[-1]["nullable_events.cat_a"] is None
        assert last.data[-1]["nullable_events.cat_b"] is None

    @MODULE_LOOP
    async def test_rootless_query_with_complete(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        })
        assert len(resp.data) == 16

    @MODULE_LOOP
    async def test_cross_dataset_count_and_sum_fill_semantics(self, grid_engine: SlayerQueryEngine) -> None:
        # Cross-dataset query: customers.region + orders.channel with count(orders.id) and sum(orders.amount)
        resp = await grid_engine.execute({
            "dimensions": ["customers.region", "orders.channel"],
            "metrics": [m("count(orders.id)", "cnt"), m("sum(orders.amount)", "s")],
            "complete": ["customers.region", "orders.channel"],
        })
        got = {(r["customers.region"], r["orders.channel"]): (r["cnt"], num(r["s"])) for r in resp.data}
        assert got == {
            ("N", "web"): (2, 170.0),
            ("N", "store"): (0, None),
            ("S", "web"): (0, None),
            ("S", "store"): (1, 50.0),
        }


# ---------------------------------------------------------------------------
# 6. Multi-stage queries, dry_run, SLayer SQL round-trip
# ---------------------------------------------------------------------------

class TestStagesDryRunAndSql:
    @MODULE_LOOP
    async def test_multistage_query_reads_completed_grid(self, grid_engine: SlayerQueryEngine) -> None:
        stage1 = {
            "name": "matrix",
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        }
        stage2 = {
            "population": "matrix",
            "metrics": [
                m("count(matrix.*)", "total_cells"),
                m("sum(matrix.n)", "total_transitions"),
            ],
        }
        resp = await grid_engine.execute([stage1, stage2])
        assert resp.data == [{"total_cells": 16, "total_transitions": 7}]

    @MODULE_LOOP
    async def test_dry_run_emits_grid_sql(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
        }, dry_run=True)
        assert resp.data == []
        assert resp.sql is not None
        assert "CROSS JOIN" in resp.sql.upper()
        assert "LEFT JOIN" in resp.sql.upper()

    @MODULE_LOOP
    async def test_slayer_sql_round_trip(self, grid_engine: SlayerQueryEngine) -> None:
        q = SlayerQuery.model_validate({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "metrics": [m("count(transitions.*)", "n")],
            "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
            "fill_value": 0,
        })
        sql_text = to_slayer_sql(q)
        assert "complete" in sql_text
        assert "fill_value" in sql_text
        native = await grid_engine.execute(q)
        via_sql = await grid_engine.execute_slayer_sql(sql_text)
        assert [tuple(r.values()) for r in via_sql.data] == [tuple(r.values()) for r in native.data]


# ---------------------------------------------------------------------------
# 7. Validation errors
# ---------------------------------------------------------------------------

class TestValidationErrors:
    def test_fill_value_without_complete_rejected(self) -> None:
        with pytest.raises((ValidationError, ValueError)):
            SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year"],
                "metrics": ["count(transitions.*)"],
                "fill_value": 0,
            })

    def test_fill_value_with_complete_false_rejected(self) -> None:
        with pytest.raises((ValidationError, ValueError)):
            SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year"],
                "metrics": ["count(transitions.*)"],
                "complete": False,
                "fill_value": 0,
            })

    def test_complete_with_distinct_dimension_values_false_rejected(self) -> None:
        with pytest.raises(ValidationError, match="DistinctDimensionValuesError"):
            SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year"],
                "distinct_dimension_values": False,
                "complete": ["transitions.tier_last_year"],
            })

    def test_empty_complete_list_rejected(self) -> None:
        with pytest.raises((ValidationError, ValueError)):
            SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year"],
                "complete": [],
            })

    def test_blank_complete_entry_rejected(self) -> None:
        with pytest.raises((ValidationError, ValueError)):
            SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year"],
                "complete": ["   "],
            })

    def test_complete_without_dimensions_rejected(self) -> None:
        with pytest.raises((ValidationError, ValueError)):
            SlayerQuery.model_validate({
                "population": "transitions",
                "metrics": ["count(transitions.*)"],
                "complete": True,
            })

    def test_camel_case_fill_value_heals(self) -> None:
        q = SlayerQuery.model_validate({
            "population": "transitions",
            "dimensions": ["transitions.tier_last_year"],
            "complete": True,
            "fillValue": 0,
        })
        assert q.fill_value == 0

    @MODULE_LOOP
    @pytest.mark.parametrize("bad_ref", ["transitions.region", "n", "nonexistent"])
    async def test_complete_unselected_dimension_rejected(
        self, grid_engine: SlayerQueryEngine, bad_ref: str,
    ) -> None:
        with pytest.raises(UnknownReferenceError):
            await grid_engine.execute({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year"],
                "metrics": [m("count(transitions.*)", "n")],
                "complete": [bad_ref],
            }, dry_run=True)

    @MODULE_LOOP
    async def test_complete_ambiguous_time_dimension_rejected(self, grid_engine: SlayerQueryEngine) -> None:
        with pytest.raises(AmbiguousReferenceError):
            await grid_engine.execute({
                "population": "orders",
                "time_dimensions": [
                    {"field": "orders.order_date", "granularity": "year"},
                    {"field": "orders.order_date", "granularity": "month"},
                ],
                "metrics": [m("count(orders.*)", "n")],
                "complete": ["orders.order_date"],
            }, dry_run=True)


# ---------------------------------------------------------------------------
# 8. Review regression tests (dialects, binding, variables, ontology, spine)
# ---------------------------------------------------------------------------

SPINE_NULL_ORDERS_TABLE = TableSpec(
    name="orders",
    columns=[
        ("id", "INT"),
        ("customer_id", "INT"),
        ("order_date", "DATE"),
        ("amount", "DOUBLE"),
        ("channel", "TEXT"),
    ],
    rows=[
        (1, 1, "2025-01-10", 100.0, "web"),
        # Real order row in Jan for (S, store) whose amount is genuinely NULL.
        (2, 2, "2025-01-20", None, "store"),
        (3, 1, "2025-02-05", 70.0, "web"),
    ],
)


def _tagged_items_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="items",
        source="items",
        data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
        ],
        primary_key=["id"],
    )


class TestReviewRegressions:
    async def test_clickhouse_nullable_present_marker_and_null_default_branch(self) -> None:
        ds = _transitions_dataset()
        sql_no_fill = await _engine_generate(
            dataset=ds,
            dialect="clickhouse",
            query=SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
                "metrics": [
                    m("count(transitions.*)", "cnt"),
                    m("sum(transitions.amount)", "total"),
                    m("min(transitions.note)", "first_note"),
                    m("count(transitions.*) + 1", "expr_cnt"),
                    m("collect(transitions.note)", "notes"),
                ],
                "complete": ["transitions.tier_last_year", "transitions.tier_this_year"],
            }),
        )
        assert 'toNullable(1) AS "__slayer__complete_present"' in sql_no_fill
        assert 'WHEN complete_agg."__slayer__complete_present" IS NULL\n    THEN NULL\n    ELSE complete_agg."total"' in sql_no_fill
        assert 'WHEN complete_agg."__slayer__complete_present" IS NULL\n    THEN NULL\n    ELSE complete_agg."first_note"' in sql_no_fill
        assert 'WHEN complete_agg."__slayer__complete_present" IS NULL\n    THEN NULL\n    ELSE complete_agg."expr_cnt"' in sql_no_fill
        # Array measures also read NULL, not the padded empty array, in a missing cell.
        assert 'WHEN complete_agg."__slayer__complete_present" IS NULL\n    THEN NULL\n    ELSE complete_agg."notes"' in sql_no_fill

        sql_with_fill = await _engine_generate(
            dataset=ds,
            dialect="clickhouse",
            query=SlayerQuery.model_validate({
                "population": "transitions",
                "dimensions": ["transitions.tier_last_year", "transitions.tier_this_year"],
                "metrics": [m("count(transitions.*)", "cnt"), m("sum(transitions.amount)", "total")],
                "complete": True,
                "fill_value": -1,
            }),
        )
        assert 'toNullable(1) AS "__slayer__complete_present"' in sql_with_fill
        assert 'THEN -1\n    ELSE complete_agg."cnt"' in sql_with_fill

    @MODULE_LOOP
    async def test_aliased_date_trunc_object_dimension_in_complete(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "orders",
            "dimensions": [
                {"field": "date_trunc('month', orders.order_date)", "alias": "m"},
                "orders.channel",
            ],
            "metrics": [m("count(orders.*)", "n")],
            "complete": ["date_trunc('month', orders.order_date)", "orders.channel"],
        })
        got = {(bucket_key(r["m"]), r["orders.channel"]): r["n"] for r in resp.data}
        assert got == {
            ("2025-01", "web"): 1,
            ("2025-01", "store"): 1,
            ("2025-02", "web"): 1,
            ("2025-02", "store"): 0,
        }

        with pytest.raises(UnknownReferenceError):
            await grid_engine.execute({
                "population": "orders",
                "dimensions": [
                    {"field": "date_trunc('month', orders.order_date)", "alias": "m"},
                    "orders.channel",
                ],
                "metrics": [m("count(orders.*)", "n")],
                "complete": ["date_trunc('year', orders.order_date)"],
            }, dry_run=True)

    @MODULE_LOOP
    async def test_variables_substituted_in_complete_expressions(self, grid_engine: SlayerQueryEngine) -> None:
        resp = await grid_engine.execute({
            "population": "transitions",
            "dimensions": ["transitions.amount + {bump}", "transitions.region"],
            "metrics": [m("count(transitions.*)", "n")],
            "filters": ["transitions.amount IS NOT NULL"],
            "variables": {"bump": 1},
            "complete": ["transitions.amount + {bump}", "transitions.region"],
        })
        # Distinct (amount + 1) = {11, 16, 26, 51, 81, 101} (6 values) * 2 regions = 12 rows.
        assert len(resp.data) == 12
        assert sum(r["n"] for r in resp.data) == 6
        assert sum(1 for r in resp.data if r["n"] == 0) == 6

        # Whole-IN list variable placeholder in a computed dimension also resolves in complete.
        resp_in = await grid_engine.execute({
            "population": "transitions",
            "dimensions": [
                "CASE WHEN transitions.region IN {regions} THEN 'target' ELSE 'other' END",
                "transitions.tier_last_year",
            ],
            "metrics": [m("count(transitions.*)", "n")],
            "variables": {"regions": ["N"]},
            "complete": [
                "CASE WHEN transitions.region IN {regions} THEN 'target' ELSE 'other' END",
                "transitions.tier_last_year",
            ],
        })
        # 2 buckets ('target', 'other') * 4 tiers = 8 rows.
        assert len(resp_in.data) == 8

    async def test_ontology_rewrite_respells_complete_entries(self, tmp_path: Path) -> None:
        storage = await offline_engine_store(flights(), tmp_path)
        q = concept_query(
            dimensions=[dim("Airport.code", "c"), dim("upper(Airport.name)", "n")],
            metrics=[metric("count(Airport.*)", "cnt")],
            complete=["Airport.code", "upper(Airport.name)"],
        )
        entries = rewritten([q], await storage.ontology_use(FLIGHTS_DS))
        assert entries[-1].complete == ["c_airport.k0", "upper(c_airport.e.v1)"]

        async with owned_query_engine(storage=storage) as eng:
            resp = await eng.execute(q, dry_run=True)
            assert resp.sql is not None
            assert "CROSS JOIN" in resp.sql.upper()

            # Alias entries alongside concept expressions continue to resolve.
            q_alias = concept_query(
                dimensions=[dim("Airport.code", "c"), dim("upper(Airport.name)", "n")],
                metrics=[metric("count(Airport.*)", "cnt")],
                complete=["c", "upper(Airport.name)"],
            )
            resp_alias = await eng.execute(q_alias, dry_run=True)
            assert resp_alias.sql is not None
            assert "CROSS JOIN" in resp_alias.sql.upper()

    @MODULE_LOOP
    @pytest.mark.parametrize("complete_entry", ["orders.channel", "channel"])
    async def test_duplicate_slot_differing_only_by_label_in_complete(
        self, grid_engine: SlayerQueryEngine, complete_entry: str,
    ) -> None:
        resp = await grid_engine.execute({
            "population": "orders",
            "dimensions": [
                {"field": "orders.channel", "alias": "a", "label": "A"},
                {"field": "orders.channel", "alias": "b", "label": "B"},
                "customers.region",
            ],
            "metrics": [m("count(orders.*)", "n")],
            "complete": [complete_entry, "customers.region"],
        })
        assert len(resp.data) == 4
        for row in resp.data:
            assert row["a"] == row["b"]
        got = {(r["a"], r["customers.region"]): r["n"] for r in resp.data}
        assert got == {("web", "N"): 2, ("store", "N"): 0, ("web", "S"): 0, ("store", "S"): 1}

    @MODULE_LOOP
    async def test_distinct_slots_sharing_leaf_remain_ambiguous(self, grid_engine: SlayerQueryEngine) -> None:
        with pytest.raises(AmbiguousReferenceError):
            await grid_engine.execute({
                "population": "orders",
                "dimensions": [
                    {"field": "orders.id", "alias": "oid"},
                    {"field": "customers.id", "alias": "cid"},
                ],
                "metrics": [m("count(orders.*)", "n")],
                "complete": ["id"],
            }, dry_run=True)

    async def test_bigquery_array_grain_uses_list_key_in_grid_and_join(self) -> None:
        ds = _tagged_items_dataset()
        for complete_spec in (["items.tags", "items.status"], ["items.status"]):
            sql = await _engine_generate(
                dataset=ds,
                dialect="bigquery",
                query=SlayerQuery.model_validate({
                    "population": "items",
                    "dimensions": ["items.tags", "items.status"],
                    "metrics": [m("count(items.*)", "cnt")],
                    "complete": complete_spec,
                }),
            )
            assert "ANY_VALUE(`items___tags`) AS `items___tags`" in sql
            assert "GROUP BY\n      TO_JSON_STRING(`items___tags`)" in sql
            assert (
                "TO_JSON_STRING(complete_grid.`items___tags`) IS NOT DISTINCT FROM "
                "TO_JSON_STRING(complete_agg.`items___tags`)"
            ) in sql
            assert "complete_grid.`items___tags` AS `items___tags`" in sql
            assert "SELECT DISTINCT\n      `items___tags`" not in sql

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_time_spine_fill_value_preserves_present_null_aggregate(self, backend: str) -> None:
        async with checked(seeded_exec_engine(
            dialect=backend,
            seed=lambda p: seed_backend(backend, p, [SPINE_NULL_ORDERS_TABLE, SPINE_CUSTOMERS_TABLE]),
            datasets=[_channel_orders_dataset(), _simple_customers_dataset()],
            clock=PinnedClock(NOW),
            cache=False,
        )) as (engine, _db):
            # Single categorical dim + time_spine + fill_value=0:
            # (S, 2025-01) has an order with amount=NULL -> count=1, sum MUST stay None (not 0.0).
            # Empty spine months (N, 2025-03), (S, 2025-02), (S, 2025-03) get 0.0.
            resp = await engine.execute({
                "dimensions": ["customers.region"],
                "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
                "metrics": [m("count(orders.id)", "n"), m("sum(orders.amount)", "s")],
                "complete": ["customers.region"],
                "fill_value": 0,
            })
            got = {
                (r["customers.region"], bucket_key(r["time_spine.timestamp"])): (r["n"], num(r["s"]))
                for r in resp.data
            }
            assert got == {
                ("N", "2025-01"): (1, 100.0),
                ("N", "2025-02"): (1, 70.0),
                ("N", "2025-03"): (0, 0.0),
                ("S", "2025-01"): (1, None),
                ("S", "2025-02"): (0, 0.0),
                ("S", "2025-03"): (0, 0.0),
            }

            # Works even when only sum() is requested (no count() metric) and with negative fill_value=-1.
            resp_sum_only = await engine.execute({
                "dimensions": ["customers.region"],
                "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
                "metrics": [m("sum(orders.amount)", "s")],
                "complete": ["customers.region"],
                "fill_value": -1,
            })
            got_sum = {
                (r["customers.region"], bucket_key(r["time_spine.timestamp"])): num(r["s"])
                for r in resp_sum_only.data
            }
            assert got_sum == {
                ("N", "2025-01"): 100.0,
                ("N", "2025-02"): 70.0,
                ("N", "2025-03"): -1.0,
                ("S", "2025-01"): None,
                ("S", "2025-02"): -1.0,
                ("S", "2025-03"): -1.0,
            }

            # Two categorical dims + time_spine + fill_value=0:
            # present NULL cell (S, store, 2025-01) keeps None; empty spine & completed grid cells get 0.0.
            resp_two = await engine.execute({
                "dimensions": ["customers.region", "orders.channel"],
                "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
                "metrics": [m("count(orders.id)", "n"), m("sum(orders.amount)", "s")],
                "complete": ["customers.region", "orders.channel"],
                "fill_value": 0,
            })
            got_two = {
                (r["customers.region"], r["orders.channel"], bucket_key(r["time_spine.timestamp"])): (r["n"], num(r["s"]))
                for r in resp_two.data
            }
            assert got_two[("N", "web", "2025-01")] == (1, 100.0)
            assert got_two[("S", "store", "2025-01")] == (1, None)
            assert got_two[("N", "web", "2025-03")] == (0, 0.0)
            assert got_two[("S", "web", "2025-01")] == (0, 0.0)
            assert got_two[("N", "store", "2025-02")] == (0, 0.0)
