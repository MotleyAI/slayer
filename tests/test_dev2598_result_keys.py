"""Result keys of unnamed entries come from one namer (spec: queries/measure-naming, queries/time-dimensions).

Data: ``tests/_dev2598_fixtures.py``.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio
import sqlglot
from sqlglot import exp

from slayer.core.errors import NameCollisionError
from slayer.core.query import SlayerQuery
from slayer.engine.population.stage_reading import stage_names
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2420_fixtures import by_key, outcome
from tests._dev2598_fixtures import BACKENDS, folded, hash_count, namer_engine
from tests._module_engines import MODULE_LOOP, checked

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(namer_engine(request.param)) as eng:
        yield eng


_NESTED = "sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))"
_NESTED_NAME = "amount_sum_partition_by_amount_sum_partition_by_status"
_LONG_FILTERED = "sum(orders.amount) FILTER (WHERE orders.status = 'ok' or orders.city = 'A' or orders.region = 'North')"
_LONG_FILTERED_NAME = "amount_sum_filter_status_ok_or_city_a_or_region_north"


@MODULE_LOOP
class TestOneName:
    async def test_one_name_whichever_shape_reaches_it(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "dimensions": ["orders.region"], "metrics": [
            "sum(orders.amount - 1)", "sum(orders.amount - 1) * 2",
            "sum(orders.amount - 1) FILTER (WHERE orders.status = 'ok')", "count(iif(orders.amount > 30, 1, 0))",
            "sum(orders.amount - sum(orders.amount, partition_by=orders.region))"]})
        assert o.columns == ["orders.region", "orders.amount_1_sum", "orders.amount_1_sum_2",
                             "orders.amount_1_sum_filter_status_ok", "orders.iif_amount_30_1_0_count",
                             "orders.amount_amount_sum_partition_by_region_sum"], o
        assert by_key(o, "orders.region") == {("North",): (101.0, 202.0, 82.0, 4, -315.0),
                                              ("South",): (107.0, 214.0, 83.0, 3, -220.0)}

    async def test_aggregate_valued_parameters_named_as_their_own_columns(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "metrics": [
            "weighted_avg(orders.amount, weight=sum(orders.amount * orders.id))",
            "weighted_avg(orders.amount, weight=sum(orders.amount * 2))"]})
        assert o.error is None, o
        assert o.columns == ["orders.amount_weighted_avg_weight_amount_id_sum",
                             "orders.amount_weighted_avg_weight_amount_2_sum"]

    async def test_time_buckets_inside_a_name_keep_their_granularity(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {
            "population": "orders",
            "time_dimensions": [{"field": "orders.created_at", "granularity": "month"},
                                {"field": "orders.created_at", "granularity": "year"}],
            "metrics": ["sum(orders.amount, partition_by=date_trunc('month', orders.created_at))",
                        "sum(orders.amount, partition_by=date_trunc('year', orders.created_at))"]})
        assert o.columns == ["orders.created_at.month", "orders.created_at.year",
                             "orders.amount_sum_partition_by_created_at_month",
                             "orders.amount_sum_partition_by_created_at_year"], o
        assert sorted(o.rows) == [("2024-01-01 00:00:00", "2024-01-01 00:00:00", 90.0, 215.0),
                                  ("2024-02-01 00:00:00", "2024-01-01 00:00:00", 40.0, 215.0),
                                  ("2024-03-01 00:00:00", "2024-01-01 00:00:00", 85.0, 215.0)]

    async def test_a_saved_metric_inside_a_formula_is_named_by_its_name(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "dimensions": ["orders.grp"],
                                   "metrics": ["orders.rev * 2", "sum(orders.amount, partition_by=orders.grp)"]})
        assert o.columns == ["orders.grp", "orders.rev_2", "orders.amount_sum_partition_by_grp"], o

    async def test_saved_metric_in_a_parameter_and_a_transform(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders",
                                   "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
                                   "metrics": ["weighted_avg(orders.amount, weight=orders.wt)", "cumsum(orders.rev)"]})
        assert o.columns == ["orders.created_at", "orders.amount_weighted_avg_weight_wt", "orders.cumsum_rev"], o

    async def test_a_joined_saved_metric_inside_a_formula(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "dimensions": ["orders.region"],
                                   "metrics": ["customers.ncust * 2"]})
        assert o.columns == ["orders.region", "customers.ncust_2"], o

    async def test_written_parameters_only(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders",
                                   "metrics": ["wsum(orders.amount)", "wsum(orders.amount, weight=orders.id)"]})
        assert o.columns == ["orders.amount_wsum", "orders.amount_wsum_weight_id"], o

    async def test_filtered_aggregates_key_by_their_anchor(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "metrics": [
            "sum(orders.amount) FILTER (WHERE orders.status = 'ok')",
            "count(orders.*) FILTER (WHERE orders.status = 'ok')"]})
        assert o.columns == ["orders.amount_sum_filter_status_ok", "orders._count_filter_status_ok"], o
        assert o.rows == [(170.0, 5)]

    async def test_references_with_no_common_anchor(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "metrics": [
            "sum(orders.amount) / count(customers.*)", "sum(orders.amount - customers.region_id)"]})
        assert o.columns == ["orders_amount_sum_customers_count", "orders_amount_customers_region_id_sum"], o

    async def test_a_star_inside_a_formula_contributes_nothing(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "metrics": ["count(customers.*) * 2"]})
        assert o.columns == ["customers.count_2"], o


# --------------------------------------------------------------------------- #
# Folding
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestFolding:
    async def test_long_name_folds_once(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders",
                                   "dimensions": ["sum(orders.amount, partition_by=orders.status)", "orders.status"],
                                   "metrics": [_NESTED]})
        key = "orders." + folded(_NESTED_NAME)
        assert key.startswith("orders.amount_sum_partition_by_amou_")
        assert key.endswith("_y_status")
        assert o.columns == ["orders.amount_sum_partition_by_status", "orders.status", key], o

    async def test_no_hash_inside_a_name(self, engine: SlayerQueryEngine) -> None:
        o = await outcome(engine, {"population": "orders", "dimensions": ["orders.status"],
                                   "metrics": [f"{_NESTED} * 2", _NESTED]})
        outer, inner = "orders." + folded(f"{_NESTED_NAME}_2"), "orders." + folded(_NESTED_NAME)
        assert o.columns == ["orders.status", outer, inner], o
        assert hash_count(outer) == hash_count(inner) == 1
        assert by_key(o, "orders.status") == {("new",): (90.0, 45.0), ("ok",): (340.0, 170.0)}

    async def test_folded_names_are_referenceable(self, engine: SlayerQueryEngine) -> None:
        key = folded(_LONG_FILTERED_NAME)
        assert key != _LONG_FILTERED_NAME
        o = await outcome(engine, {"population": "orders", "dimensions": ["orders.status"],
                                   "metrics": [_LONG_FILTERED],
                                   "filter": [f"{key} > 0"], "order": [{"field": key, "direction": "desc"}]})
        assert o.error is None, o
        assert o.columns == ["orders.status", f"orders.{key}"]


    async def test_an_emitted_name_equal_to_another_entrys_fails_closed(self, engine: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "dimensions": ["orders.status"], "metrics": [
            _NESTED, {"metric": "count(orders.*)", "alias": folded(_NESTED_NAME)}]})
        with pytest.raises(NameCollisionError):
            await engine.execute(query)


# --------------------------------------------------------------------------- #
# Collisions
# --------------------------------------------------------------------------- #
_EFF = "coalesce(orders.shipped_at, orders.created_at)"
_EFF_NAME = "coalesce_shipped_at_created_at"
_EFF_MONTH = {"field": _EFF, "granularity": "month"}
_YEAR_NAMED_EFF = {"field": "orders.created_at", "granularity": "year", "alias": _EFF_NAME}


def _counted(**body: Any) -> dict[str, Any]:
    return {"population": "orders", "metrics": ["count(orders.*)"], **body}


_COLLIDING: dict[str, dict[str, Any]] = {
    "computed_and_time_dimension": _counted(dimensions=[_EFF], time_dimensions=[_EFF_MONTH]),
    "named_computed_and_time_dimension": _counted(dimensions=[{"field": "upper(orders.city)", "alias": _EFF_NAME}],
                                                  time_dimensions=[_EFF_MONTH]),
    "named_time_dimension_after": _counted(time_dimensions=[_EFF_MONTH, _YEAR_NAMED_EFF]),
    "named_time_dimension_before": _counted(time_dimensions=[_YEAR_NAMED_EFF, _EFF_MONTH]),
    "two_computed_dimensions": _counted(dimensions=["orders.amount + 1", "orders.amount - 1"]),
    "two_time_dimensions": _counted(time_dimensions=[
        {"field": "iif(orders.amount > 30, orders.shipped_at, orders.created_at)", "granularity": "month"},
        {"field": "iif(orders.amount < 30, orders.shipped_at, orders.created_at)", "granularity": "year"}]),
    "derived_and_alias_differ_in_case": _counted(dimensions=["orders.amount + 1",
                                                             {"field": "orders.amount", "alias": "Amount_1"}]),
}
_SHARED_NAME = {case: _EFF_NAME for case in _COLLIDING} | {
    "two_computed_dimensions": "amount_1", "two_time_dimensions": "iif_amount_30_shipped_at_created_at",
    "derived_and_alias_differ_in_case": "Amount_1"}


@pytest.mark.parametrize("case", list(_COLLIDING))
def test_derived_name_clash_constructs(case: str) -> None:
    SlayerQuery.model_validate(_COLLIDING[case])


@MODULE_LOOP
@pytest.mark.parametrize("case", list(_COLLIDING))
async def test_derived_name_clash_fails_at_binding(engine: SlayerQueryEngine, case: str) -> None:
    query = SlayerQuery.model_validate(_COLLIDING[case])
    with pytest.raises(NameCollisionError) as err:
        await engine.execute(query)
    assert _SHARED_NAME[case] in str(err.value)
    assert "alias" in str(err.value)


@MODULE_LOOP
async def test_operators_still_collide_loudly(engine: SlayerQueryEngine) -> None:
    query = SlayerQuery.model_validate({"population": "orders", "metrics": [
        "weighted_avg(orders.amount, weight=sum(orders.amount * orders.id))",
        "weighted_avg(orders.amount, weight=sum(orders.amount + orders.id))"]})
    with pytest.raises(NameCollisionError, match="alias"):
        await engine.execute(query)


# --------------------------------------------------------------------------- #
# Emitted SQL aliases
# --------------------------------------------------------------------------- #
_LEAK = re.compile(r"[A-Z][A-Za-z]*Key|frozenset|Decimal|(?<![a-z0-9])(?:path|leaf|anchor)(?![a-z0-9])")


@MODULE_LOOP
async def test_sql_aliases_fold_and_carry_no_internal_spelling(engine: SlayerQueryEngine,
                                                              request: pytest.FixtureRequest) -> None:
    o = await outcome(engine, {"population": "orders", "dimensions": ["orders.status"],
                               "metrics": [f"{_NESTED} * 2", _NESTED,
                                           "weighted_avg(orders.amount, weight=sum(orders.amount * orders.id))"]})
    assert o.sql is not None, o
    dialect = request.node.callspec.params["engine"]
    names = {i.name for i in sqlglot.parse_one(o.sql, read=dialect).find_all(exp.Identifier)}
    assert not {n for n in names if _LEAK.search(n)}
    assert all(hash_count(n) <= 1 for n in names), names


# --------------------------------------------------------------------------- #
# Names a bare reference reads
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_root_less_partition_by_reads_a_derived_dimension_name(engine: SlayerQueryEngine) -> None:
    o = await outcome(engine, {"dimensions": ["orders.amount + 1"],
                               "metrics": ["sum(orders.amount, partition_by=amount_1)"]})
    assert o.columns == ["orders.amount_1", "orders.amount_sum_partition_by_amount_1"], o


@MODULE_LOOP
async def test_a_root_less_stage_reads_a_sibling_column_by_its_compiled_name(engine: SlayerQueryEngine) -> None:
    """Inference reads a sibling stage's columns over its datasets: an alias hop by its canonical route."""
    s1 = {"name": "s1", "population": "orders", "dimensions": ["orders.region"],
          "metrics": ["sum(customers.regions.population)"]}
    s3 = {"name": "s3", "dimensions": ["s1.region", "s1.customers__hr__population_sum"]}
    o = await outcome(engine, [s1, s3, {"population": "s3", "dimensions": ["s3.region"]}])
    assert o.columns == ["s3.region"], o


@MODULE_LOOP
async def test_a_root_less_stage_reads_a_root_less_siblings_column_by_its_compiled_name(
    engine: SlayerQueryEngine,
) -> None:
    """A root-less sibling's columns are read over the datasets of the population it is lent."""
    s1 = {"name": "s1", "dimensions": ["orders.region"], "metrics": ["sum(orders.customers.regions.population)"]}
    s3 = {"name": "s3", "dimensions": ["s1.region", "s1.customers__hr__population_sum"]}
    o = await outcome(engine, [s1, s3, {"population": "s3", "dimensions": ["s3.region"]}])
    assert o.columns == ["s3.region"], o


_CHAINED = {"population": "orders", "dimensions": [
    {"field": "orders.status || orders.city", "alias": "k"},
    {"field": "sum(orders.amount, partition_by=k)", "alias": "b"}], "metrics": ["sum(orders.amount, partition_by=b)"]}


@MODULE_LOOP
async def test_a_chained_partition_alias_is_named_by_the_expression_it_names(engine: SlayerQueryEngine) -> None:
    name = folded("amount_sum_partition_by_amount_sum_partition_by_concat_status_city")
    o = await outcome(engine, _CHAINED)
    assert o.columns == ["k", "b", f"orders.{name}"], o
    chained = SlayerQuery.model_validate(_CHAINED)
    assert stage_names(chained, among=(), datasets={}, data_source="test").outputs[-1] == name


@MODULE_LOOP
async def test_windows_differing_only_in_null_placement_or_frame_take_distinct_keys(
        engine: SlayerQueryEngine) -> None:
    o = await outcome(engine, {"population": "orders", "dimensions": [
        "orders.id",
        "row_number() over (order by orders.shipped_at nulls first)",
        "row_number() over (order by orders.shipped_at nulls last)",
        "sum(orders.amount) over (order by orders.id rows between 1 preceding and current row)",
        "sum(orders.amount) over (order by orders.id rows between 2 preceding and current row)"]})
    assert o.columns == [
        "orders.id", "orders.row_number_over_order_by_shipped_at_nulls_first",
        "orders.row_number_over_order_by_shipped_at",
        f"orders.{folded('amount_sum_over_order_by_id_rows_1_preceding_current_row')}",
        f"orders.{folded('amount_sum_over_order_by_id_rows_2_preceding_current_row')}"], o
