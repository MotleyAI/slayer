"""Queries that print as SLayer SQL and convert back to their own SQL, and statements that convert as written."""

from __future__ import annotations

import inspect
import os
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog, convert
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1737_fixtures import seed_backend
from tests._dev1739_fixtures import make_exec_engine as make_region_engine
from tests._dev1739_fixtures import month_td
from tests._dev1747_fixtures import make_sqlite_engine as make_dev1747_engine
from tests._dev1747_fixtures import seed_dev1747_sqlite
from tests._dev1824_fixtures import q as orders_q
from tests._dev1838_fixtures import make_exec_engine as make_dev1838_engine
from tests._dev1847_fixtures import make_exec_engine as make_sales_engine
from tests._dev1847_fixtures import sales_q
from tests._dev1948_fixtures import make_dev1948_engine, root_over_b, stage_b, stage_c, stage_x
from tests._dev2015_fixtures import spine_engine
from tests._dev2187_fixtures import orders_engine
from tests._dev2217_fixtures import fixture_texts, sql_engine
from tests._dev2219_fixtures import ext, m, over, per_customer, q, relationship_to
from tests._dev2219_fixtures import shop as inheritance_shop
from tests._dev2476_fixtures import FLIGHTS_DS, concept_query, flights_engine, metric
from tests._dev2501_fixtures import join, joined
from tests._dev2598_fixtures import namer_engine
from tests._dev2677_fixtures import SALES_SQL, sales_dataset
from tests._engine_helpers import seeded_exec_engine
from tests._graphql_fixtures import build_parameter_shop, region_customers, variable_orders
from tests._inferred_host_fixtures import routing_engine
from tests._library_names_fixtures import agg, stored_engine, t_doc
from tests._library_names_fixtures import metric as library_metric
from tests._module_engines import checked
from tests._osi_export_helpers import make_env, save
from tests._query_namespace_fixtures import tpch_engine
from tests._slayer_sql_fixtures import scott_engine
from tests._slayer_sql_roundtrip import printed_with_catalog, round_trip_problem
from tests._slayer_sql_shop import shop_engine
from tests.test_boolean_variable_text import _datasets as boolean_datasets
from tests.test_boolean_variable_text import _seed as boolean_seed
from tests.test_dev2212_home_routing import DATASETS as HOME_DATASETS
from tests.test_dev2212_home_routing import TABLES as HOME_TABLES
from tests.test_dev2388_own_anchor import TWO_ROUTE_TABLES, two_route_datasets
from tests.test_osi_roundtrip import _datasets as osi_datasets
from tests.test_spine_axis_relationship_names import ROUTES
from tests.test_spine_axis_relationship_names import _datasets as spine_datasets

SQLITE = "sqlite"
ORD = {"name": "ord", "dimensions": ["orders.id", "orders.region"],
       "metrics": [{"metric": "sum(orders.amount)", "alias": "amt"}]}


class _Param(BaseModel):
    """What a fixture factory reads of its ``request``."""

    param: str


def _values(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return sorted((tuple(r.values()) for r in rows), key=repr)


@pytest.fixture
async def scott(tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine(SQLITE, tmp_path) as engine:
        yield engine


# --------------------------------------------------------------------------- #
# Stage columns
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("exec_engine", [SQLITE], indirect=True)
async def test_root_less_stage_columns_named_over_the_lent_population(exec_engine: SlayerQueryEngine) -> None:
    """A root-less stage's columns are named as the engine lends it its population."""
    upstream = SlayerQuery.model_validate({**ORD, "filters": [
        "orders.amount <= avg(orders.amount, partition_by=orders.customer_id)"]})
    downstream = SlayerQuery.model_validate({
        "population": "ord", "dimensions": ["ord.region"],
        "metrics": [{"metric": "count(ord.*)", "alias": "n"}, {"metric": "sum(ord.amt)", "alias": "s"},
                    {"metric": "sum(ord.amt, partition_by=[])", "alias": "grand"}],
        "filters": ["ord.amt >= avg(ord.amt, partition_by=ord.region)"],
    })
    assert await round_trip_problem(exec_engine, [upstream, downstream]) is None


@pytest.mark.parametrize("exec_engine", [SQLITE], indirect=True)
async def test_a_fresh_catalog_names_a_root_less_stages_columns(exec_engine: SlayerQueryEngine) -> None:
    """A fresh catalog names a root-less stage's columns without any dataset loaded first."""
    columns = StorageCatalog(exec_engine.storage, engine=exec_engine).stage_columns(ORD, stages=[])
    if inspect.isawaitable(columns):
        columns = await columns
    assert columns == ["id", "region", "amt"]


async def test_a_root_less_stage_over_a_root_less_sibling() -> None:
    """A root-less stage reads a root-less sibling's column by its compiled name."""
    s1 = {"name": "s1", "dimensions": ["orders.region"], "metrics": ["sum(orders.customers.regions.population)"]}
    s3 = {"name": "s3", "dimensions": ["s1.region", "s1.customers__hr__population_sum"]}
    async with checked(namer_engine(SQLITE)) as engine:
        assert await round_trip_problem(engine, [s1, s3, {"population": "s3", "dimensions": ["s3.region"]}]) is None


@pytest.mark.parametrize("exec_engine", [SQLITE], indirect=True)
async def test_a_from_less_cte_read_by_name(exec_engine: SlayerQueryEngine) -> None:
    """A CTE with no FROM is read by its name as a stage population."""
    text = ("WITH ord AS (SELECT orders.id, orders.region, AGG(sum(orders.amount)) AS amt GROUP BY 1, 2) "
            "SELECT ord.region, AGG(count(ord.*)) AS n FROM ord GROUP BY 1")
    conversion = await convert(exec_engine, text, conformance="slayer", data_source=None)
    final = SlayerQuery.model_validate(conversion.queries[-1])
    assert [d.field for d in final.dimensions or []] == ["ord.region"]
    got = await exec_engine.execute_slayer_sql(text)
    want = await exec_engine.execute([ORD, {"population": "ord", "dimensions": ["ord.region"],
                                            "metrics": [{"metric": "count(ord.*)", "alias": "n"}]}])
    assert _values(got.data) == _values(want.data)


# --------------------------------------------------------------------------- #
# Shared unaliased stage columns
# --------------------------------------------------------------------------- #
async def test_a_stage_keeps_its_column_names(tmp_path: Path) -> None:
    """A stage's unaliased columns sharing a name are read as the JSON stage names them."""
    stage = {"name": "s", "dimensions": ["customers.tier", "orders.orders_to_customers.tier"],
             "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
             "metrics": [{"metric": "time_shift(sum(orders.amount), -1)", "alias": "m"}]}
    final = {"population": "s", "metrics": ["max(s.m)"],
             "dimensions": ["s.customers__tier", "s.orders_to_customers__tier", "s.created_at"]}
    async with shop_engine(tmp_path, backend=SQLITE) as engine:
        assert await round_trip_problem(engine, [stage, final]) is None


async def test_one_source_edge_through_two_upstream_stages() -> None:
    """Two upstream stages' shared ``customer_id`` columns print unaliased and convert back."""
    a = per_customer("a")
    b = q(name="b", population="orders", dimensions=["orders.customer_id"], metrics=[m("count(orders.*)", "nb")])
    d = q(name="d", population="a", extensions=[ext("a", relationship_to("b", [("customer_id", "customer_id")]))],
          dimensions=["a.customer_id", "b.customer_id"], metrics=[m("sum(a.revenue)", "rev_d")])
    query: list[SlayerQuery | dict[str, Any]] = [a, b, d, over("d", dimensions=["customers.region"],
                                                              metric="sum(d.rev_d)")]
    async with inheritance_shop(SQLITE) as engine:
        assert await round_trip_problem(engine, query) is None


# --------------------------------------------------------------------------- #
# Placeholders in string literals
# --------------------------------------------------------------------------- #
async def test_a_boolean_placeholder_alone_in_a_literal() -> None:
    """A placeholder alone in a string literal keeps a boolean's text value."""
    raw = {"population": "orders", "dimensions": ["orders.id"], "filters": ["orders.status = '{n}'"],
           "variables": {"n": True}}
    async with checked(seeded_exec_engine(dialect=SQLITE, seed=boolean_seed, datasets=boolean_datasets())) as (e, _):
        assert await round_trip_problem(e, raw) is None


async def test_a_numeric_placeholder_alone_in_a_literal() -> None:
    """A placeholder alone in a string literal keeps a number's text value."""
    query = {"population": "orders", "filters": ["orders.note = '{x}'"], "metrics": ["count(orders.*)"],
             "variables": {"x": 1}}
    async with orders_engine(SQLITE) as engine:
        assert await round_trip_problem(engine, query) is None


# --------------------------------------------------------------------------- #
# Aggregates and grouping keys
# --------------------------------------------------------------------------- #
async def test_a_ranks_sort_keys_are_no_aggregates() -> None:
    """A rank's ``asc()``/``desc()`` sort keys leave the rank a grouping key."""
    formula = ("rank(order_by=[desc(sum(sales.amount, partition_by=[sales.region, sales.city])), "
               "asc(sales.city)], partition_by=sales.region)")
    query = sales_q(dimensions=["sales.region", "sales.city", {"field": formula, "alias": "rk"}],
                    metrics=[QueryMetric(metric="sum(sales.amount)", alias="a")])
    async for engine in make_sales_engine(_Param(param=SQLITE)):
        assert await round_trip_problem(engine, query) is None


LAST_REGION_TOTAL = "last(sum(orders.amount, partition_by=[orders.region, orders.ordered_at]))"


async def test_a_second_order_last_as_a_dimension() -> None:
    """An aggregate over per-partition values named by GROUP BY is a grouping key."""
    query = orders_q(dimensions=["orders.region", {"field": LAST_REGION_TOTAL, "alias": "d"}],
                     time_dimensions=month_td(), metrics=[QueryMetric(metric="sum(orders.amount)", alias="v")])
    async for engine in make_region_engine(_Param(param=SQLITE)):
        assert await round_trip_problem(engine, query) is None


async def test_a_grouped_aggregate_over_per_partition_values_converts_to_a_dimension() -> None:
    """The statement's GROUP BY names ``d``: it converts to a dimension and returns the JSON query's rows."""
    text = (f"SELECT orders.region, {LAST_REGION_TOTAL} AS d, date_trunc('month', orders.ordered_at), "
            "AGG(sum(orders.amount)) AS v FROM orders GROUP BY 1, 2, 3")
    query = orders_q(dimensions=["orders.region", {"field": LAST_REGION_TOTAL, "alias": "d"}],
                     time_dimensions=month_td(), metrics=[QueryMetric(metric="sum(orders.amount)", alias="v")])
    async for engine in make_region_engine(_Param(param=SQLITE)):
        conversion = await convert(engine, text, conformance="slayer", data_source=None)
        final = SlayerQuery.model_validate(conversion.queries[-1])
        assert "d" in [d.alias for d in final.dimensions or []]
        got = await engine.execute_slayer_sql(text)
        want = await engine.execute(query)
        assert _values(got.data) == _values(want.data)


async def test_a_metric_aggregating_nothing_outside_group_by(tmp_path: Path) -> None:
    """A metric aggregating nothing, selected outside GROUP BY, stays a metric."""
    env = await make_env(tmp_path, dialect=SQLITE)
    await save(env, *osi_datasets())
    engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(env.store)))
    try:
        assert await round_trip_problem(engine, {"population": "orders", "dimensions": ["orders.region"],
                                                 "metrics": ["orders.region_total"]}) is None
    finally:
        engine.close()


async def test_a_fill_in_a_per_partition_key_inside_another_aggregate() -> None:
    """A fill in a per-partition key inside another aggregate converts back."""
    fill = {"metric": "avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id, "
                      "customers.customer_id))), 0))", "alias": "f"}
    async with routing_engine(SQLITE) as engine:
        query = SlayerQuery.model_validate({"dimensions": ["regions.name"], "metrics": [fill]})
        assert await round_trip_problem(engine, query) is None


SHARE = "emp.sum_sal / length(emp.emp_to_dept.dname)"


async def test_a_windows_aggregate_over_a_path_reads_the_groups(scott: SlayerQueryEngine) -> None:
    """A window's aggregate over a path reads the query's groups."""
    query = {"population": "emp", "dimensions": ["emp.deptno"], "order": [{"field": "emp.deptno"}], "metrics": [
        {"metric": f"rank({SHARE}, direction='desc')", "alias": "r"}, {"metric": f"SUM({SHARE}) OVER ()", "alias": "w"}]}
    assert await round_trip_problem(scott, query) is None


# --------------------------------------------------------------------------- #
# Joined relations
# --------------------------------------------------------------------------- #
async def test_a_raw_row_ctes_carried_measure_through_a_join_alias(scott: SlayerQueryEngine) -> None:
    """A raw-row stage's carried measure is read bare through its join alias."""
    clerks = {"name": "s", "population": "emp", "dimensions": ["emp.empno", "emp.deptno"],
              "distinct_dimension_values": False, "filters": ["emp.job = 'CLERK'"]}
    query = {"population": joined("s", "x", join("inner", "dept", "d", on="x.deptno = d.deptno")),
             "metrics": ["x.dept.dept_count", "x.emp_count"], "filters": ["d.dname = 'SALES'"]}
    assert await round_trip_problem(scott, [clerks, query]) is None


async def test_a_bare_metric_one_join_alias_has(scott: SlayerQueryEngine) -> None:
    """A bare metric only one join alias has stays bare."""
    population = joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno"))
    assert await round_trip_problem(scott, {"population": population, "metrics": ["dept_count", "sum_sal"]}) is None


# --------------------------------------------------------------------------- #
# Ordering
# --------------------------------------------------------------------------- #
async def test_an_alias_that_is_no_valid_name_ordered_by(tmp_path: Path) -> None:
    """An alias that is no valid name converts to an order field that validates, and runs."""
    text = 'SELECT orders.status, AGG(sum(orders.amount)) AS "1" FROM orders GROUP BY 1 ORDER BY "1"'
    db = os.path.join(tmp_path, "dev1747.db")
    seed_dev1747_sqlite(db)
    engine = await make_dev1747_engine(str(tmp_path), db)
    conversion = await convert(engine, text, conformance="slayer", data_source=None)
    assert len(SlayerQuery.model_validate(conversion.queries[-1]).order or []) == 1
    response = await engine.execute_slayer_sql(text)
    assert [row["1"] for row in response.data] == [17.0, 19.0, 24.0]


async def test_an_order_entry_naming_a_field_and_a_metric_alias_alike(tmp_path: Path) -> None:
    """Order entries naming a population field and a metric alias spelled alike each keep their target."""
    query = {"population": "orders", "dimensions": ["orders.status"],
             "metrics": [{"metric": "orders.revenue", "alias": "status"}],
             "order": [{"field": "orders.status", "direction": "asc"}, {"field": "status", "direction": "asc"}]}
    async with shop_engine(tmp_path) as engine:
        assert await round_trip_problem(engine, query) is None


# --------------------------------------------------------------------------- #
# Time spine
# --------------------------------------------------------------------------- #
async def test_a_spine_populations_time_dimension_prints_once() -> None:
    """A spine population's time dimension is bucketed once in print."""
    query = ROUTES["spine-rooted-reverse"][0]
    async with spine_engine(SQLITE, datasets=spine_datasets("time_spine")) as engine:
        text = await printed_with_catalog(engine, query)
        assert "date_trunc('month', time_spine.timestamp)" in text
        assert "date_trunc('month', date_trunc(" not in text
        assert await round_trip_problem(engine, query) is None


# --------------------------------------------------------------------------- #
# Earlier families
# --------------------------------------------------------------------------- #
async def test_an_aggregation_reads_another_anchor_from_its_own() -> None:
    """An aggregation reading another anchor's field converts back."""
    query = {"population": "regions", "dimensions": ["regions.name"],
             "metrics": [{"metric": "last(orders.amount, customers.weight)", "alias": "v"}]}
    async with seeded_exec_engine(dialect=SQLITE, seed=lambda p: seed_backend(SQLITE, p, TWO_ROUTE_TABLES),
                                  datasets=two_route_datasets()) as (engine, _):
        assert await round_trip_problem(engine, query) is None


@pytest.fixture
def regional(tmp_path: Path) -> YAMLStorage:
    """The parameter shop whose ``customers`` has the ``region`` filter; built off the test's loop."""
    return build_parameter_shop(tmp_path, orders=variable_orders(), customers=region_customers())


async def test_a_metric_with_a_variable_through_a_relationship(regional: YAMLStorage) -> None:
    """A saved metric with a variable, reached through a relationship, converts back."""
    engine = SlayerQueryEngine(storage=regional)
    query = {"population": "customers", "dimensions": ["customers.region"],
             "metrics": ["customers.orders.big_orders"], "variables": {"region": "EU", "floor": 15}}
    try:
        assert await round_trip_problem(engine, query) is None
    finally:
        engine.close()


async def test_a_chain_of_stages_supplied_out_of_order() -> None:
    """A stage chain supplied out of dependency order converts back."""
    async for engine in make_dev1948_engine(_Param(param=SQLITE)):
        assert await round_trip_problem(engine, [stage_b(), stage_c(), stage_x(), root_over_b()]) is None


async def test_a_transform_reads_a_metric_alias() -> None:
    """A transform reading a metric alias converts back."""
    query = {"population": "lineitem", "time_dimensions": [{"field": "orders.ordered_at", "granularity": "year"}],
             "metrics": [{"metric": "lineitem.revenue", "alias": "rev"}, {"metric": "change_pct(rev)", "alias": "g"}]}
    async with checked(tpch_engine(SQLITE)) as engine:
        assert await round_trip_problem(engine, query) is None


async def test_a_custom_aggregation_as_written() -> None:
    """A custom aggregation spelled as a library function converts back."""
    async with stored_engine(datasets=[t_doc(aggregations=[agg("reverse")])]) as engine:
        assert await round_trip_problem(engine, {"population": "t", "metrics": [library_metric("REVERSE(t.a)")]}) is None


async def test_a_keyless_order_by_a_dimension_name() -> None:
    """An order entry naming a keyless computed dimension converts back."""
    band = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 25 THEN 'hi' ELSE 'lo' END"
    query = orders_q(dimensions=[{"field": band, "alias": "cband"}],
                     metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
                     order=[{"field": "orders.cband", "direction": "asc"}])
    async for engine in make_dev1838_engine(_Param(param=SQLITE)):
        assert await round_trip_problem(engine, query) is None


async def test_a_concept_query_with_variables(tmp_path: Path) -> None:
    """A concept query with a variable converts back."""
    query = concept_query(metrics=[metric("count(Flight.*)", "n")], filter=["Flight.operated_by.code = '{carrier}'"])
    async with flights_engine(SQLITE, tmp_path) as engine:
        assert await round_trip_problem(engine, query, variables={"carrier": "DL"}, data_source=FLIGHTS_DS) is None


async def test_a_filter_restricting_a_home_is_routed_from_that_home() -> None:
    """A filter restricting an aggregation's home converts back."""
    query = {"dimensions": ["regions.name"], "metrics": ["orders.total_revenue"],
             "filters": ["customers.segment = 'retail'"]}
    async with seeded_exec_engine(dialect=SQLITE, seed=lambda p: seed_backend(SQLITE, p, HOME_TABLES),
                                  datasets=HOME_DATASETS) as (engine, _):
        assert await round_trip_problem(engine, query) is None


async def test_a_bucket_kept_a_dimension_beside_its_time_dimension(tmp_path: Path) -> None:
    """A date_trunc kept a dimension beside the same bucket as a time dimension converts and runs."""
    text = ("SELECT date_trunc('month', sales.sold_on) AS month WITH (dimension = TRUE), "
            "date_trunc('month', sales.sold_on), cumsum(AGG(sum(sales.amount))) AS running GROUP BY 1, 2")
    retail_sql, model = fixture_texts("retail")
    async with sql_engine(tmp_path, sql=retail_sql + SALES_SQL, documents=[model],
                          datasets=[sales_dataset()]) as engine:
        final = SlayerQuery.model_validate((await convert(engine, text, conformance="slayer",
                                                          data_source=None)).queries[-1])
        assert [d.alias for d in final.dimensions or []] == ["month"]
        assert [row["running"] for row in (await engine.execute_slayer_sql(text)).data] == [15, 22, 26]
