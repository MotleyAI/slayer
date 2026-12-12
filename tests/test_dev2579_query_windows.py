"""A query window reads the rows the query's field filters keep.

Spec: queries/window-functions › A window with no aggregate-valued operand is homed on one dataset;
queries/positions › Filter conjuncts stratify by position; lang/query-results › A statement with no aggregation
returns the relation's rows (the native query of A window over the rows WHERE keeps).
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import WindowFunctionError
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1737_fixtures import TableSpec
from tests._dev2000_fixtures import BACKENDS as TZ_BACKENDS
from tests._dev2000_fixtures import ROWS as TZ_ROWS
from tests._dev2000_fixtures import TOKYO, local, naive, tz_engine
from tests._dev2101_fixtures import emit
from tests._dev2457_fixtures import (
    BACKENDS,
    RN,
    RN_INLINE,
    TABLES,
    by,
    col,
    column,
    customers_dataset,
    grouped,
    ints,
    orders_dataset,
    raw,
    run,
    window_datasets,
    window_engine,
)
from tests._slayer_sql_fixtures import assert_rows, scott_engine

PINGS = TableSpec(name="pings", columns=[("region", "TEXT"), ("v", "INT")],
                  rows=[("EU", 1), ("EU", 1), ("US", 2), ("US", 9)])
REGIONS = TableSpec(name="regions", columns=[("region", "TEXT")], rows=[("EU",), ("US",)])
FLAGS = TableSpec(name="flags", columns=[("id", "INT"), ("is_on", "INT")], rows=[(1, 1), (2, 0)])
LABELS = TableSpec(name="labels", columns=[("region", "TEXT"), ("label", "TEXT")],
                   rows=[("EU", "Europe"), ("US", "States"), ("AS", "Asia")])
#: Every order's ``RN_INLINE`` over the orders ``orders.id > 1`` keeps.
RN_OVER_KEPT = {2: 1, 3: 2, 4: 1, 5: 2, 6: 3, 7: 1}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def engine(backend: str) -> AsyncIterator[SlayerQueryEngine]:
    async with window_engine(backend) as eng:
        yield eng


def pings_dataset() -> SlayerDataset:
    return SlayerDataset(name="pings", data_source="test", sql_table="pings",
                         fields=[col("region", DataType.STRING), col("v")])


def regions_dataset() -> SlayerDataset:
    return SlayerDataset(name="regions", data_source="test", sql_table="regions",
                         fields=[col("region", DataType.STRING, primary_key=True)],
                         relationships=[DatasetRelationship(to="pings", from_columns=["region"], to_columns=["region"],
                                                            cardinality=RelationshipCardinality.ONE_TO_MANY)])


def flags_dataset() -> SlayerDataset:
    return SlayerDataset(name="flags", data_source="test", sql_table="flags",
                         fields=[col("id", primary_key=True), col("is_on")])


def labels_dataset() -> SlayerDataset:
    return SlayerDataset(name="labels", data_source="test", sql_table="labels",
                         fields=[col("region", DataType.STRING), col("label", DataType.STRING)])


def _keyed(*expressions: str, **extra: Any) -> dict[str, Any]:
    """``raw("orders", …)`` grouped: ``orders.id`` keeps one row per order and admits aggregate dimensions."""
    return {**raw("orders", *expressions, **extra), "distinct_dimension_values": True}


def _rows(resp: Any, *keys: str) -> list[tuple[Any, ...]]:
    return sorted(tuple(None if r[k] is None else (r[k] if isinstance(r[k], str) else int(r[k])) for k in keys)
                  for r in resp.data)


# --------------------------------------------------------------------------- #
# A window with no aggregate-valued operand is homed on one dataset
# --------------------------------------------------------------------------- #
async def test_a_query_filter_restricts_the_window(engine):
    assert ints(await column(engine, "orders", RN_INLINE, filter=["orders.id > 1"])) == RN_OVER_KEPT


async def test_a_window_dimension_under_a_filter(engine):
    resp = await run(engine, grouped("orders", "NTILE(2) OVER (ORDER BY orders.amount)", "count(orders.*)",
                                     filter=["orders.region = 'US'"]))
    assert ints(by(resp, "d", "m")) == {1: 2, 2: 1}


async def test_a_dimension_window_and_a_metric_rank_agree(engine):
    eu = ["orders.region = 'EU'"]
    window = await column(engine, "orders", "RANK() OVER (ORDER BY orders.amount DESC)", filter=eu)
    metric = await run(engine, grouped("orders", "orders.id", "rank(sum(orders.amount), direction='desc')", filter=eu))
    assert ints(window) == ints(by(metric, "d", "m")) == {1: 3, 2: 2, 3: 1}


async def test_a_window_and_the_partitioned_aggregate_it_spells_read_the_same_rows(engine):
    resp = await run(engine, _keyed("SUM(orders.amount) OVER (PARTITION BY orders.region)",
                                    "sum(orders.amount, partition_by=orders.region)", filter=["orders.amount > 10"]))
    expected = {2: 50, 3: 50, 4: 150, 5: 150, 6: 150, 7: 70}
    assert ints(by(resp)) == ints(by(resp, value="v1")) == expected


@pytest.mark.parametrize("first", [True, False], ids=["id_first", "window_first"])
async def test_a_filter_on_a_window_applies_after_the_windows(engine, first):
    conjuncts = ["orders.id > 1", f"{RN_INLINE} = 1"]
    resp = await run(engine, grouped("orders", "orders.region", "sum(orders.amount)",
                                     filter=conjuncts if first else conjuncts[::-1]))
    assert ints(by(resp, "d", "m")) == {"EU": 20, "US": 40, "AS": 70}


async def test_a_window_inside_filter_under_a_query_filter(engine):
    resp = await run(engine, {"population": "orders", "filter": ["orders.id > 1"], "metrics": [
        {"metric": f"sum(orders.amount) FILTER (WHERE {RN_INLINE} = 1)", "alias": "m"}]})
    assert [int(r["m"]) for r in resp.data] == [130]


async def test_a_date_range_restricts_the_window(engine):
    resp = await run(engine, {
        "population": "orders", "distinct_dimension_values": False,
        "dimensions": [{"field": "orders.id", "alias": "id"}, {"field": RN_INLINE, "alias": "v0"}],
        "time_dimensions": [{"field": "orders.ordered_at", "granularity": "day", "alias": "t",
                             "date_range": ["2024-01-02", "2024-01-03"]}]})
    assert ints(by(resp)) == {2: 1, 3: 2, 5: 1, 6: 2}


async def test_a_filter_restricts_a_joined_anchor_by_association(engine):
    got = await column(engine, "orders", "RANK() OVER (ORDER BY customers.id DESC)", filter=["orders.amount >= 50"])
    assert ints(got) == {5: 1, 6: 1, 7: 2}


async def test_a_filter_across_a_fanning_path_restricts_the_anchor_by_association(engine):
    got = await column(engine, "customers", "ROW_NUMBER() OVER (ORDER BY customers.id)", filter=["orders.amount > 50"])
    assert ints(got) == {1: 1, 3: 2}


async def test_a_window_anchored_at_a_fanning_dataset(engine):
    resp = await run(engine, grouped("customers", "customers.id", "max(ROW_NUMBER() OVER (ORDER BY orders.amount))",
                                     filter=["orders.amount > 20"]))
    assert ints(by(resp, "d", "m")) == {1: 5, 2: 2, 3: 4}


async def test_a_query_declared_inner_join_restricts_the_window(engine):
    body = raw("customers", "ROW_NUMBER() OVER (ORDER BY customers.id DESC)", extensions=[{
        "dataset": "customers", "relationships": [{"to": "orders", "from_columns": ["id"],
                                                    "to_columns": ["customer_id"], "join_type": "inner"}]}])
    assert ints(by(await run(engine, body))) == {1: 3, 2: 2, 3: 1}


async def test_a_window_inside_a_window_under_a_filter(engine):
    got = await column(engine, "orders", f"MAX({RN_INLINE}) OVER ()", filter=["orders.ordered_at < '2024-01-03'"])
    assert ints(got) == {1: 2, 2: 2, 4: 2, 5: 2, 7: 2}


async def test_a_measure_filter_does_not_change_a_query_window(engine):
    resp = await run(engine, grouped("orders", RN_INLINE, "sum(orders.amount)", filter=["sum(orders.amount) > 80"]))
    assert ints(by(resp, "d", "m")) == {1: 120, 3: 90}


async def test_order_limit_and_offset_do_not_change_a_query_window(engine):
    got = await column(engine, "orders", RN_INLINE, filter=["orders.id > 1"], limit=2, offset=1,
                       order=[{"field": "orders.id", "direction": "asc"}])
    assert ints(got) == {3: 2, 4: 1}


async def test_a_window_inside_a_window_keeps_its_type():
    """SQL Server's AVG casts only a non-DOUBLE input: the inner LAG column stays Decimal."""
    datasets = [orders_dataset(fields=[col("price", DataType.DECIMAL, expression="amount")]), customers_dataset()]
    body = raw("orders", "AVG(LAG(orders.price) OVER (ORDER BY orders.id)) OVER ()", filter=["orders.id > 1"])
    sql = await emit(SlayerQuery.model_validate(body), dialect="tsql", datasets=datasets)
    (avg,) = sqlglot.parse_one(sql, dialect="tsql").find_all(exp.Avg)
    assert not isinstance(avg.this, exp.Cast), sql


@pytest.mark.parametrize("dialect", ["snowflake", "oracle", "postgres"])
async def test_a_window_column_is_read_as_it_is_named(dialect: str):
    """Snowflake and Oracle fold unquoted names upper: the plan reads each window column by its alias's spelling."""
    body = raw("orders", "LAG(LAG(orders.amount) OVER (ORDER BY orders.id)) OVER (ORDER BY orders.id)",
               filter=["orders.id > 1"])
    sql = await emit(SlayerQuery.model_validate(body), dialect=dialect, datasets=window_datasets())
    tree = normalize_identifiers(sqlglot.parse_one(sql, dialect=dialect), dialect=dialect)
    named = {a.alias for a in tree.find_all(exp.Alias) if a.alias.lower().startswith("__slayer_w")}
    read = {c.name for c in tree.find_all(exp.Column) if c.name.lower().startswith("__slayer_w")}
    assert read, sql
    assert read <= named, sql


def _stored(column: int) -> Callable[[int], datetime]:
    return lambda i: datetime.fromisoformat(str(TZ_ROWS[i][column]))


#: (field, datasource zone, session zone, each order's value as read).
TIMESTAMP_READS = {
    "datasource_zone": ("ordered_at", "UTC", TOKYO, lambda i: local(i, TOKYO)),
    "instant": ("paid_at", "UTC", TOKYO, lambda i: local(i, TOKYO)),
    "civil_field": ("local_slot", "UTC", TOKYO, _stored(2)),
    "undeclared": ("ordered_at", None, TOKYO, _stored(1)),
    "no_zone": ("ordered_at", "UTC", None, _stored(1)),
}


@pytest.mark.parametrize("tz_backend", TZ_BACKENDS)
@pytest.mark.parametrize("read", list(TIMESTAMP_READS))
@pytest.mark.parametrize("shape", ["layer", "nested", "producer"])
async def test_a_window_over_a_timestamp_is_read_once(tz_backend, read, shape):
    """Each window is the previous order's value as read, read once beneath the plan reading it."""
    stamp, ds_zone, zone, value = TIMESTAMP_READS[read]
    lag = f"LAG(orders.{stamp}) OVER (ORDER BY orders.id)"
    raw_rows = {"distinct_dimension_values": False, "dimensions": [{"field": "orders.id", "alias": "id"}, {
        "field": lag if shape == "layer" else f"MAX({lag}) OVER (ORDER BY orders.id)", "alias": "v"}]}
    per_order = {"dimensions": [{"field": "orders.id", "alias": "id"}], "metrics": [{"metric": f"max({lag})", "alias": "v"}]}
    async with tz_engine(tz_backend, ds_zone=ds_zone) as eng:
        resp = await eng.execute({"population": "orders", "time_zone": zone,
                                  **(per_order if shape == "producer" else raw_rows)})
    ids = sorted(TZ_ROWS)
    expected = {i: value(ids[k - 1]) if k else None for k, i in enumerate(ids)}
    assert {int(r["id"]): None if r["v"] is None else naive(r["v"]) for r in resp.data} == expected, resp.sql


async def test_a_windowed_field_does_not_see_the_query_filter(engine):
    await engine.storage.save_dataset(orders_dataset(fields=[col("rn", expression=RN)]), _validate=False)
    resp = await run(engine, raw("orders", "orders.rn", RN_INLINE, filter=["orders.id > 1"]))
    assert ints(by(resp)) == {2: 2, 3: 3, 4: 1, 5: 2, 6: 3, 7: 1}
    assert ints(by(resp, value="v1")) == RN_OVER_KEPT


async def test_a_window_over_a_keyless_dataset(backend):
    async with window_engine(backend, datasets=[pings_dataset()], tables=[PINGS]) as eng:
        resp = await run(eng, {"population": "pings", "distinct_dimension_values": False, "filter": ["pings.v < 5"],
                               "dimensions": ["pings.region", "pings.v",
                                              {"field": "COUNT(*) OVER (PARTITION BY pings.region)", "alias": "n"}]})
    assert _rows(resp, "pings.region", "pings.v", "n") == [("EU", 1, 2), ("EU", 1, 2), ("US", 2, 1)]


async def test_a_window_over_a_filtered_query_stage(engine):
    stage = {"name": "by_region", "population": "orders", "dimensions": ["orders.region"],
             "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}
    final = {"population": "by_region", "distinct_dimension_values": False, "filter": ["by_region.region <> 'US'"],
             "dimensions": [{"field": "by_region.region", "alias": "region"},
                            {"field": "RANK() OVER (ORDER BY by_region.total DESC)", "alias": "v0"}]}
    resp = await engine.execute([stage, final])
    assert ints(by(resp, key="region")) == {"AS": 1, "EU": 2}


async def test_the_session_policy_and_a_query_filter_restrict_the_rows_before_the_window(engine):
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="region", value="US", on_unapplicable="pass"))
    scoped = SlayerQueryEngine(storage=engine.storage, policy=policy)
    try:
        got = await column(scoped, "orders", "ROW_NUMBER() OVER (ORDER BY orders.id)", filter=["orders.id > 4"])
    finally:
        scoped.close()
    assert ints(got) == {5: 1, 6: 2}


# --------------------------------------------------------------------------- #
# Codex-folded coverage
# --------------------------------------------------------------------------- #
async def test_a_keyless_anchor_read_across_a_join(backend):
    """Duplicate ``pings`` rows attach one to one: EU's two windows of 2 sum to 4."""
    async with window_engine(backend, datasets=[regions_dataset(), pings_dataset()], tables=[REGIONS, PINGS]) as eng:
        resp = await run(eng, grouped("regions", "regions.region", "sum(COUNT(*) OVER (PARTITION BY pings.region))",
                                      filter=["pings.v < 5"]))
    assert ints(by(resp, "d", "m")) == {"EU": 4, "US": 1}


async def test_a_saved_query_refined_by_a_filter(engine):
    await engine.storage.save_dataset(orders_dataset(fields=[col("rn", expression=RN)]), _validate=False)
    await engine.create_dataset_from_query(query=raw("orders", "orders.rn", RN_INLINE), name="numbered")
    resp = await engine.execute("numbered", refine={"filter": ["orders.id > 1"]})
    assert ints(by(resp)) == {2: 2, 3: 3, 4: 1, 5: 2, 6: 3, 7: 1}
    assert ints(by(resp, value="v1")) == RN_OVER_KEPT


async def test_a_keyless_anchor_other_than_the_population_is_refused(backend):
    orders = orders_dataset(relationships=[DatasetRelationship(
        to="labels", from_columns=["region"], to_columns=["region"], cardinality=RelationshipCardinality.MANY_TO_ONE)])
    async with window_engine(backend, datasets=[orders, labels_dataset()], tables=[*TABLES, LABELS]) as eng:
        with pytest.raises(WindowFunctionError, match="no primary key"):
            await column(eng, "orders", "ROW_NUMBER() OVER (ORDER BY labels.label)")


@pytest.mark.parametrize(("flag", "expected"), [
    (1, {1: 1, 2: 2, 3: 3, 4: 1, 5: 2, 6: 3, 7: 1}), (5, {}),
], ids=["a_row_passes", "no_row_passes"])
async def test_a_filter_on_an_unrelated_dataset(backend, flag, expected):
    async with window_engine(backend, datasets=[*window_datasets(), flags_dataset()],
                             tables=[*TABLES, FLAGS]) as eng:
        got = await column(eng, "orders", RN_INLINE, filter=[f"flags.is_on = {flag}"])
    assert ints(got) == expected


# --------------------------------------------------------------------------- #
# queries/positions › Query windows and dimension aggregates share a stratum
# --------------------------------------------------------------------------- #
async def test_query_windows_and_dimension_aggregates_share_a_stratum(engine):
    resp = await run(engine, _keyed("sum(orders.amount, partition_by=orders.region)",
                                    filter=["orders.id > 1", f"{RN_INLINE} <= 2"]))
    assert ints(by(resp)) == {2: 50, 3: 50, 4: 150, 5: 150, 7: 70}


# --------------------------------------------------------------------------- #
# lang/query-results › A window over the rows WHERE keeps (the native query)
# --------------------------------------------------------------------------- #
async def test_the_native_window_over_the_rows_where_keeps(backend, tmp_path: Path):
    query = {"population": "emp", "distinct_dimension_values": False, "filter": ["emp.job = 'CLERK'"],
             "dimensions": ["emp.deptno", {"field": "SUM(emp.sal) OVER (PARTITION BY emp.deptno)", "alias": "t"}]}
    async with scott_engine(backend, tmp_path) as scott:
        resp = await scott.execute(query)
    assert_rows(resp, [(10, 1300), (20, 1900), (20, 1900), (30, 950)], backend=backend, ordered=False)
