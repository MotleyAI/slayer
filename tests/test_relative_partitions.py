"""Relative ``partition_by=plus(…)`` / ``except(…)`` resolve against the context grain, on SQLite and DuckDB.

Specs: queries/partitioned-aggregates › A relative partition_by is the context grain with keys added or removed;
queries/window-functions › A measure-level window's PARTITION BY may be relative;
queries/transforms › A rank-family partition_by may be relative.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence

import pytest
import pytest_asyncio

from slayer.core.errors import (
    ComputedDimensionError,
    PartitionKeyError,
    SlayerError,
    UnknownFunctionError,
    UnknownReferenceError,
)
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2015_fixtures import BACKENDS, ORDERS_ROWS, orders_dataset, spine_engine, spine_tables
from tests._engine_helpers import seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked
from tests._relative_grain_fixtures import (
    MONTH,
    MONTH_TD,
    OD,
    R,
    by_months,
    by_regions,
    cells,
    first_line,
    query,
    refused,
    seed_datasets,
)

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
PLUS_CUSTOMER = "avg(sum(orders.amount, partition_by=plus(orders.customer_id)))"
ABS_CUSTOMER = f"avg(sum(orders.amount, partition_by=[{MONTH}, orders.customer_id]))"
EXCEPT_DATE = "sum(orders.amount, partition_by=except(orders.order_date))"
RUNNING = ("SUM(SUM({a})) OVER (PARTITION BY except({d}) ORDER BY date_trunc('month', {d}) "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")
TOTAL = Aggregation(name="total", expression="SUM({value})")
#: A custom aggregation whose name a relative form shadows inside ``partition_by=``.
PLUS_AGG = Aggregation(name="plus", expression="SUM({value})")


def _orders_with(*, metrics: Sequence[DatasetMetric] = (), aggregations: Sequence[Aggregation] = ()) -> SlayerDataset:
    ds = orders_dataset()
    ds.metrics = [*metrics]
    ds.aggregations = [*aggregations]
    return ds


def _datasets(orders: SlayerDataset) -> list[SlayerDataset]:
    return [orders if d.name == "orders" else d for d in seed_datasets()]


@SHARED
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed: orders (1, c1, 01-10, 100), (2, c2, 01-20, 50), (3, c1, 02-05, 70); customers N, S, E."""
    async with checked(spine_engine(request.param, datasets=_datasets(_orders_with(aggregations=[TOTAL])))) as eng:
        yield eng


@SHARED
async def saved(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with saved relative metrics on ``orders``."""
    orders = _orders_with(metrics=[
        DatasetMetric(name="avg_per_customer", expression="avg(sum(amount, partition_by=plus(customer_id)))"),
        DatasetMetric(name="running", expression=RUNNING.format(a="amount", d="order_date")),
    ])
    async with checked(spine_engine(request.param, datasets=_datasets(orders))) as eng:
        yield eng


@SHARED
async def december(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with the added order (4, c1, 2024-12-20, 5)."""
    tables = spine_tables(orders_rows=[*ORDERS_ROWS, (4, 1, "2024-12-20", 5.0)])
    async with checked(spine_engine(request.param, tables=tables, datasets=seed_datasets())) as eng:
        yield eng


@SHARED
async def shadowed(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with a custom aggregation named ``plus``."""
    async with checked(spine_engine(request.param, datasets=_datasets(_orders_with(aggregations=[PLUS_AGG])))) as eng:
        yield eng


@pytest.fixture(params=BACKENDS)
async def private(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with spine_engine(request.param, datasets=seed_datasets()) as eng:
        yield eng


async def _twins(engine: SlayerQueryEngine, relative: str, absolute: str, **extra) -> dict:
    """Both forms read the same cells; returns them."""
    dims = extra.get("dimensions", [])
    tds = extra.get("time_dimensions", [])
    by = [*(d if isinstance(d, str) else d["alias"] for d in dims), *(t.get("alias", t["field"]) for t in tds)]
    want = cells(await engine.execute(query(absolute, **extra)), by=by)
    got = cells(await engine.execute(query(relative, **extra)), by=by)
    assert got == want
    return got


# --------------------------------------------------------------------------- #
# The context grain
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestContextGrain:
    async def test_plus_is_the_query_grain_plus_the_key(self, engine) -> None:
        got = await _twins(engine, PLUS_CUSTOMER, ABS_CUSTOMER, time_dimensions=[MONTH_TD])
        assert got == {"2025-01": 75.0, "2025-02": 70.0}

    async def test_plus_is_one_computation_with_its_absolute_twin(self, engine) -> None:
        alone = (await engine.execute(query(ABS_CUSTOMER, time_dimensions=[MONTH_TD]))).sql.upper()
        both = await engine.execute(query(PLUS_CUSTOMER, ABS_CUSTOMER, time_dimensions=[MONTH_TD]))
        sql = both.sql.upper()
        assert (sql.count("SUM("), sql.count("AVG(")) == (alone.count("SUM("), alone.count("AVG("))
        assert cells(both, by=[OD], n=2) == {"2025-01": (75.0, 75.0), "2025-02": (70.0, 70.0)}

    async def test_the_result_name_derives_from_the_written_text(self, engine) -> None:
        def unaliased(metric: str):
            return engine.execute({"metrics": [metric], "time_dimensions": [MONTH_TD]})
        rel = [c for c in (await unaliased(PLUS_CUSTOMER)).columns if c != OD]
        absolute = [c for c in (await unaliased(ABS_CUSTOMER)).columns if c != OD]
        assert len(rel) == 1
        assert "plus" in rel[0]
        assert rel != absolute

    async def test_except_is_the_query_grain_minus_the_key(self, engine) -> None:
        resp = await engine.execute(query(EXCEPT_DATE, dimensions=[R], time_dimensions=[MONTH_TD]))
        twin = await engine.execute(query("sum(orders.amount, partition_by=[customers.region])",
                                          dimensions=[R], time_dimensions=[MONTH_TD]))
        got = cells(resp, by=["region", OD])
        assert got == cells(twin, by=["region", OD])
        assert got == {("N", "2025-01"): 170.0, ("N", "2025-02"): 170.0, ("S", "2025-01"): 50.0}

    async def test_an_except_key_the_query_does_not_group_by_is_ignored(self, engine) -> None:
        assert await by_regions(engine, EXCEPT_DATE) == await by_regions(engine, "sum(orders.amount)")
        assert await by_regions(engine, EXCEPT_DATE) == {"N": 170.0, "S": 50.0}

    async def test_a_plus_key_already_in_the_grain_changes_nothing(self, engine) -> None:
        got = await by_regions(engine, "sum(orders.amount, partition_by=plus(customers.region))")
        assert got == {"N": 170.0, "S": 50.0}

    async def test_an_absent_except_key_must_still_bind(self, engine) -> None:
        err = await refused(engine, query("sum(orders.amount, partition_by=except(orders.no_such))", dimensions=[R]),
                            error=UnknownReferenceError)
        assert "no_such" in str(err)

    async def test_a_key_not_in_the_context_grain_is_not_removed_by_determination(self, engine) -> None:
        dims = ["orders.customers.id", R]
        resp = await engine.execute(query("sum(orders.amount, partition_by=except(orders.customers.id))",
                                          dimensions=dims))
        assert cells(resp, by=dims) == {(1, "N"): 170.0, (2, "S"): 50.0}

    async def test_a_relative_inner_composes_with_a_relative_outer(self, engine) -> None:
        got = await _twins(
            engine,
            "max(avg(sum(orders.amount, partition_by=plus(orders.customer_id)), partition_by=plus(orders.order_date)))",
            "max(avg(sum(orders.amount, partition_by=[customers.region, orders.order_date, orders.customer_id]), "
            "partition_by=[customers.region, orders.order_date]))",
            dimensions=[R],
        )
        assert got == {"N": 100.0, "S": 50.0}

    async def test_a_first_or_last_typed_by_its_operand_is_skipped(self, engine) -> None:
        await _twins(
            engine,
            "sum(last(sum(orders.amount, partition_by=plus(orders.customer_id))))",
            f"sum(last(sum(orders.amount, partition_by=[customers.region, {MONTH}, orders.customer_id])))",
            dimensions=[R], time_dimensions=[MONTH_TD],
        )

    async def test_an_except_key_matches_a_filled_member_of_its_context(self, engine) -> None:
        def outer(member: str) -> str:
            return (f"max(avg(sum(orders.amount, partition_by=except(orders.customer_id)), "
                    f"partition_by=plus({member})))")
        filled = await by_months(engine, outer("fill(orders.customer_id, customers.id)"))
        assert filled == await by_months(engine, outer("orders.customer_id")) == {"2025-01": 150.0, "2025-02": 70.0}

    async def test_a_transform_between_is_transparent(self, engine) -> None:
        await _twins(
            engine,
            "max(change(sum(orders.amount, partition_by=plus(orders.customer_id))))",
            f"max(change(sum(orders.amount, partition_by=[{MONTH}, orders.customer_id])))",
            time_dimensions=[MONTH_TD],
        )


@MODULE_LOOP
class TestKeysMatchAsBoundKeys:
    async def test_a_time_field_removes_each_of_its_buckets_a_bucket_only_itself(self, december) -> None:
        tds = [{"field": OD, "granularity": "year", "alias": "y"}, {"field": OD, "granularity": "month", "alias": "m"}]
        resp = await december.execute(query(EXCEPT_DATE, f"sum(orders.amount, partition_by=except({MONTH}))",
                                            time_dimensions=tds))
        got = cells(resp, by=["y", "m"], n=2)
        assert got == {("2024-01", "2024-12"): (225.0, 5.0), ("2025-01", "2025-01"): (225.0, 220.0),
                       ("2025-01", "2025-02"): (225.0, 220.0)}

    async def test_a_dataset_star_stands_for_its_primary_key(self, engine) -> None:
        got = await _twins(engine, "avg(sum(orders.amount, partition_by=plus(customers.*)))",
                           f"avg(sum(orders.amount, partition_by=[{MONTH}, customers.id]))", time_dimensions=[MONTH_TD])
        assert got == {"2025-01": 75.0, "2025-02": 70.0}
        dims = ["customers.id", R]
        resp = await engine.execute(query("sum(orders.amount, partition_by=except(customers.*))", dimensions=dims))
        assert cells(resp, by=dims) == {(1, "N"): 170.0, (2, "S"): 50.0}

    async def test_a_computed_dimension_matches_by_its_alias(self, engine) -> None:
        dims = [R, {"field": "CASE WHEN orders.amount > 80 THEN 'big' ELSE 'small' END", "alias": "size"}]
        got = await _twins(engine, "sum(orders.amount, partition_by=except(size))",
                           "sum(orders.amount, partition_by=[customers.region])", dimensions=dims)
        assert got == {("N", "big"): 170.0, ("N", "small"): 170.0, ("S", "small"): 50.0}


# --------------------------------------------------------------------------- #
# Saved metrics
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestSavedMetrics:
    async def test_a_saved_relative_metric_adapts_to_each_query(self, saved) -> None:
        metric = "orders.avg_per_customer"
        assert await by_months(saved, metric) == {"2025-01": 75.0, "2025-02": 70.0}
        assert await by_regions(saved, metric) == {"N": 170.0, "S": 50.0}
        resp = await saved.execute(query(metric))
        assert [r["v0"] for r in resp.data] == [pytest.approx(110.0)]

    async def test_the_same_saved_window_adapts_to_a_coarser_query(self, saved) -> None:
        assert await by_months(saved, "orders.running") == {"2025-01": 150.0, "2025-02": 220.0}


async def test_a_saved_relative_metric_with_an_unknown_key_is_refused_at_save_time(private) -> None:
    bad = _orders_with(metrics=[DatasetMetric(name="bad", expression="sum(amount, partition_by=plus(no_such_field))")])
    with pytest.raises(UnknownReferenceError, match="no_such_field"):
        await private.save_dataset(bad)


async def test_a_saved_relative_key_may_use_a_datasource_granularity(private) -> None:
    text = "avg(sum(amount, partition_by=plus(date_trunc('billing_month', order_date))))"
    await private.save_dataset(_orders_with(metrics=[DatasetMetric(name="m", expression=text)]))
    stored = await private.storage.get_dataset("orders")
    assert [m.expression for m in stored.metrics] == [text]


async def test_a_saved_relative_metric_is_stored_as_written(private) -> None:
    text = "avg(sum(amount, partition_by=except(order_date)))"
    await private.save_dataset(_orders_with(metrics=[DatasetMetric(name="m", expression=text)]))
    stored = await private.storage.get_dataset("orders")
    assert [m.expression for m in stored.metrics] == [text]


# --------------------------------------------------------------------------- #
# Positions and refusals
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestPositions:
    async def test_plus_in_measure_position_follows_the_measure_rule(self, engine) -> None:
        rel = await refused(engine, query("sum(orders.amount, partition_by=plus(orders.customer_id))", dimensions=[R]))
        twin = await refused(engine, query("sum(orders.amount, partition_by=[customers.region, orders.customer_id])",
                                           dimensions=[R]))
        assert isinstance(twin, PartitionKeyError)
        assert type(rel) is type(twin)
        assert first_line(rel) == first_line(twin)

    @pytest.mark.parametrize("value", [
        "[customers.region, plus(orders.customer_id)]",
        "plus(except(orders.order_date))",
        "except(plus(orders.customer_id))",
        "plus()",
        "except()",
    ], ids=["listed", "nested", "nested-except", "empty-plus", "empty-except"])
    async def test_malformed_relative_values_are_refused(self, engine, value: str) -> None:
        err = await refused(engine, query(f"avg(sum(orders.amount, partition_by={value}))", dimensions=[R]))
        assert not isinstance(err, UnknownFunctionError)
        text = str(err)
        assert "plus" in text or "except" in text, text
        assert "partition_by" in text, text

    async def test_a_relative_grain_in_top_level_dimension_position_is_refused(self, engine) -> None:
        def dim(field: str):
            return query("count(orders.*)", dimensions=[{"field": field, "alias": "c"}])
        twin = await refused(engine, dim("sum(orders.amount)"))
        rel = await refused(engine, dim("sum(orders.amount, partition_by=plus(orders.customer_id))"))
        assert isinstance(twin, ComputedDimensionError)
        assert type(rel) is type(twin)
        assert "partition_by" in str(rel)

    async def test_a_relative_grain_inside_an_explicitly_grained_dimension_aggregate_resolves(self, engine) -> None:
        best = "max(sum(orders.amount, partition_by=plus(orders.order_date)), partition_by=[orders.customer_id])"
        resp = await engine.execute(query("count(orders.*)", dimensions=[
            "orders.customer_id", {"field": best, "alias": "best_day"}]))
        assert {r["orders.customer_id"]: float(r["best_day"]) for r in resp.data} == {1: 100.0, 2: 50.0}


@MODULE_LOOP
class TestComposition:
    @pytest.mark.parametrize(("relative", "absolute"), [
        ("sum(orders.amount, partition_by=except(orders.order_date), window='60d')",
         "sum(orders.amount, partition_by=[], window='60d')"),
        ("sum(orders.amount, partition_by=except(orders.order_date)) FILTER (WHERE orders.amount > 60)",
         "sum(orders.amount, partition_by=[]) FILTER (WHERE orders.amount > 60)"),
        ("total(orders.amount, partition_by=except(orders.order_date))", "total(orders.amount, partition_by=[])"),
        ("sum(sum(orders.amount, partition_by=plus(orders.customer_id)), window='2m')",
         f"sum(sum(orders.amount, partition_by=[{MONTH}, orders.customer_id]), window='2m')"),
        ("avg(sum(orders.amount, partition_by=plus(orders.customer_id)) FILTER (WHERE orders.amount > 60))",
         f"avg(sum(orders.amount, partition_by=[{MONTH}, orders.customer_id]) FILTER (WHERE orders.amount > 60))"),
        ("avg(total(orders.amount, partition_by=plus(orders.customer_id)))",
         f"avg(total(orders.amount, partition_by=[{MONTH}, orders.customer_id]))"),
    ], ids=["window", "filter", "custom", "outer-window", "inner-filter", "custom-inner"])
    async def test_relative_forms_compose_with_the_other_aggregation_arguments(
            self, engine, relative: str, absolute: str) -> None:
        await _twins(engine, relative, absolute, time_dimensions=[MONTH_TD])


@MODULE_LOOP
class TestShadowedCustomAggregation:
    async def test_plus_inside_partition_by_is_relative(self, shadowed) -> None:
        assert await by_months(shadowed, PLUS_CUSTOMER) == {"2025-01": 75.0, "2025-02": 70.0}

    async def test_plus_elsewhere_is_still_the_custom_aggregation(self, shadowed) -> None:
        assert await by_months(shadowed, "plus(orders.amount)") == {"2025-01": 150.0, "2025-02": 70.0}


# --------------------------------------------------------------------------- #
# Measure-level windows
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestWindows:
    async def test_a_running_total_per_everything_but_the_month(self, engine) -> None:
        dims, tds = [R], [MONTH_TD]
        rel = RUNNING.format(a="orders.amount", d=OD)
        twin = rel.replace(f"except({OD})", R)
        resp = await engine.execute(query(rel, dimensions=dims, time_dimensions=tds))
        want = cells(await engine.execute(query(twin, dimensions=dims, time_dimensions=tds)), by=["region", OD])
        got = cells(resp, by=["region", OD])
        assert got == want == {("N", "2025-01"): 100.0, ("N", "2025-02"): 170.0, ("S", "2025-01"): 50.0}

    async def test_a_relative_form_inside_a_longer_partition_list_is_refused(self, engine) -> None:
        rel = RUNNING.format(a="orders.amount", d=OD).replace(f"except({OD})", f"{R}, except({OD})")
        err = await refused(engine, query(rel, dimensions=[R], time_dimensions=[MONTH_TD]))
        assert not isinstance(err, UnknownFunctionError)
        assert "except" in str(err)

    async def test_a_row_level_window_in_a_query_refuses_a_relative_partition(self, engine) -> None:
        rn = {"field": "ROW_NUMBER() OVER (PARTITION BY except(orders.id) ORDER BY orders.order_date)", "alias": "rn"}
        err = await refused(engine, query("count(orders.*)", dimensions=[rn]))
        assert not isinstance(err, UnknownFunctionError)
        assert "except" in str(err)


async def test_a_dataset_field_with_a_row_level_window_refuses_a_relative_partition(private) -> None:
    orders = orders_dataset()
    orders.fields = [*orders.fields, DatasetField(
        name="rn", expression="ROW_NUMBER() OVER (PARTITION BY except(id) ORDER BY order_date)")]
    with pytest.raises(SlayerError) as err:
        await private.save_dataset(orders)
    assert not isinstance(err.value, UnknownFunctionError)
    assert "except" in str(err.value)


# --------------------------------------------------------------------------- #
# The rank family
# --------------------------------------------------------------------------- #
STORES = TableSpec(name="stores", columns=[("id", "INT"), ("region", "TEXT"), ("city", "TEXT")],
                   rows=[(1, "N", "Oslo"), (2, "N", "Bergen"), (3, "S", "Rome"), (4, "S", "Milan")])
SALES = TableSpec(name="orders", columns=[("id", "INT"), ("store_id", "INT"), ("amount", "DOUBLE")],
                  rows=[(1, 1, 100.0), (2, 2, 50.0), (3, 3, 30.0), (4, 4, 80.0), (5, 3, 10.0)])


def _store_datasets() -> list[SlayerDataset]:
    stores = SlayerDataset(name="stores", source="stores", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="region", datatype=DataType.STRING),
        DatasetField(name="city", datatype=DataType.STRING)])
    orders = SlayerDataset(name="orders", source="orders", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="store_id", datatype=DataType.INTEGER),
        DatasetField(name="amount", datatype=DataType.FLOAT)],
        relationships=[DatasetRelationship(to="stores", from_columns=["store_id"], to_columns=["id"])])
    return [stores, orders]


@SHARED
async def stores(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """City totals: Oslo 100, Bergen 50 (N); Rome 40, Milan 80 (S)."""
    async with checked(seeded_exec_engine(
        dialect=request.param, seed=lambda p: seed_backend(request.param, p, [STORES, SALES]),
        datasets=_store_datasets(),
    )) as (eng, _db):
        yield eng


@MODULE_LOOP
class TestRankFamily:
    DIMS = ["stores.region", "stores.city"]

    @pytest.mark.parametrize("op", ["rank", "dense_rank", "percent_rank"])
    async def test_rank_within_everything_but_the_city(self, stores, op: str) -> None:
        def ranked(partition: str):
            return stores.execute(query(f"{op}(sum(orders.amount), partition_by={partition}, direction='desc')",
                                        dimensions=self.DIMS))
        got = cells(await ranked("except(stores.city)"), by=self.DIMS)
        assert got == cells(await ranked("stores.region"), by=self.DIMS)
        if op == "rank":
            assert got == {("N", "Oslo"): 1.0, ("N", "Bergen"): 2.0, ("S", "Milan"): 1.0, ("S", "Rome"): 2.0}

    async def test_partition_by_before_order_by_reads_the_same(self, stores) -> None:
        def ranked(args: str):
            return stores.execute(query(f"rank({args})", dimensions=self.DIMS))
        first = cells(await ranked("partition_by=except(stores.city), order_by=[desc(sum(orders.amount))]"),
                      by=self.DIMS)
        assert first == cells(await ranked("order_by=[desc(sum(orders.amount))], partition_by=except(stores.city)"),
                              by=self.DIMS)

    async def test_ntile_takes_a_relative_partition(self, stores) -> None:
        def tiled(partition: str):
            return stores.execute(query(f"ntile(sum(orders.amount), n=2, partition_by={partition}, direction='desc')",
                                        dimensions=self.DIMS))
        assert cells(await tiled("except(stores.city)"), by=self.DIMS) == cells(await tiled("stores.region"),
                                                                                  by=self.DIMS)

    async def test_a_relative_rank_key_outside_the_operand_grain_is_refused(self, stores) -> None:
        def ranked(partition: str):
            return query(f"rank(sum(orders.amount, partition_by=[stores.region]), partition_by={partition}, "
                         "direction='desc')", dimensions=self.DIMS)
        twin = await refused(stores, ranked("stores.city"))
        rel = await refused(stores, ranked("except(stores.region)"))
        assert type(rel) is type(twin)
        assert "city" in str(rel)
        assert first_line(rel) == first_line(twin)

    async def test_time_ordered_transforms_keep_refusing_partition_by(self, engine) -> None:
        err = await refused(engine, query("cumsum(sum(orders.amount), partition_by=except(customers.region))",
                                          dimensions=[R], time_dimensions=[MONTH_TD]), error=ValueError)
        assert not isinstance(err, UnknownFunctionError)
        assert "is no parameter of cumsum" in str(err)
