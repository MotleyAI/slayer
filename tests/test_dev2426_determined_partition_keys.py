"""Partition, rank and window keys are judged by determination (spec: queries/partitioned-aggregates › Determined
partition keys execute as their by-name spelling; queries/transforms › Rank-family partition keys are determined by
the operand grain; queries/window-functions › A window with an aggregate-valued operand is a transform over its cells).

The by-name spelling — the key declared as a dimension and named — is the oracle wherever it runs.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import PartitionKeyError, UnsafeRelationshipInputError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2119_fixtures import (
    BACKENDS,
    BALANCES,
    CUSTOMERS,
    NOW,
    ORDERS,
    REGIONS,
    by_bucket,
    by_dims,
    dev2119_datasets,
    engine_for,
    m,
    q,
    td,
)
from tests._engine_helpers import seeded_exec_engine
from tests._time_points_fixtures import PinnedClock

RC = ["orders.region", "orders.city"]
LOWER = "lower(orders.city)"
ATTACHED = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 35 THEN 1 ELSE 0 END"
TOP = ("CASE WHEN rank(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by=orders.region, "
       "direction='desc') = 1 THEN 'top' ELSE 'rest' END")
BAND45 = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 45 THEN 'hi' ELSE 'lo' END"
BAND100 = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 100 THEN 'hi' ELSE 'lo' END"
SUM_BY = "sum(orders.amount, partition_by={key})"
RANK_BY = "rank(sum(orders.amount), partition_by={key}, direction='desc')"

LOWER_TOTALS = {("EU", "Berlin"): 70.0, ("EU", "Paris"): 50.0, ("EU", "berlin"): 70.0, ("US", "NYC"): 90.0,
                ("US", "paris"): 50.0}
LOWER_RANKS = {("EU", "Berlin"): 2.0, ("EU", "Paris"): 2.0, ("EU", "berlin"): 1.0, ("US", "NYC"): 1.0,
               ("US", "paris"): 1.0}
SPINE_RANGE = ["2024-11-01", "2025-03-31"]


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with engine_for(backend) as e:
        yield e


async def inline_and_by_name(
    engine: SlayerQueryEngine, *, key: str, template: str, dims: list[Any], **kw: Any,
) -> tuple[SlayerResponse, SlayerResponse]:
    """The query with ``key`` inline, and with ``key`` declared as the dimension ``k`` and named."""
    inline = await engine.execute(q(dimensions=dims, metrics=[m(template.format(key=key))], **kw))
    named = await engine.execute(q(dimensions=[*dims, {"field": key, "alias": "k"}],
                                   metrics=[m(template.format(key="k"))], **kw))
    return inline, named


def without(resp: SlayerResponse, column: str) -> list[dict[str, Any]]:
    return [{c: v for c, v in row.items() if c != column} for row in resp.data]


def num_rows(rows: list[dict[str, Any]]) -> list[tuple]:
    return [tuple(float(v) if isinstance(v, (int, float)) else v for v in row.values()) for row in rows]


def assert_by_name_minus_key(inline: SlayerResponse, named: SlayerResponse) -> None:
    """``inline`` is ``named`` without the key column ``k``: rows in order, columns, row count and metadata."""
    assert inline.columns == [c for c in named.columns if c != "k"]
    assert num_rows(inline.data) == num_rows(without(named, "k"))
    assert inline.row_count == named.row_count
    assert inline.attributes.dimensions == {c: v for c, v in named.attributes.dimensions.items() if c != "k"}
    assert inline.attributes.metrics == named.attributes.metrics
    assert (inline.population, inline.population_inferred, inline.row_sources) == (
        named.population, named.population_inferred, named.row_sources)


def query_with(population: Optional[str], **body: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({**body, **({"population": population} if population else {})})


# --------------------------------------------------------------------------- #
# partitioned-aggregates › Determined partition keys execute as their by-name spelling
# --------------------------------------------------------------------------- #
class TestDeterminedKeys:
    async def test_an_expression_of_a_dimension(self, engine: SlayerQueryEngine) -> None:
        inline, named = await inline_and_by_name(engine, key=LOWER, template=SUM_BY, dims=RC)
        assert inline.columns == [*RC, "v"], inline.columns
        assert by_dims(inline, RC) == LOWER_TOTALS, inline.sql
        assert by_dims(named, RC) == LOWER_TOTALS

    @pytest.mark.parametrize(("key", "want"), [
        pytest.param(ATTACHED, {("EU", "Berlin"): 30.0, ("EU", "Paris"): 30.0, ("EU", "berlin"): 180.0,
                                ("US", "NYC"): 180.0, ("US", "paris"): 180.0}, id="attached-aggregate"),
        pytest.param(TOP, {("EU", "Berlin"): 70.0, ("EU", "Paris"): 70.0, ("EU", "berlin"): 140.0,
                           ("US", "NYC"): 140.0, ("US", "paris"): 70.0}, id="transform"),
    ])
    async def test_a_key_carrying_an_attached_constituent(
        self, engine: SlayerQueryEngine, key: str, want: dict[tuple, float],
    ) -> None:
        inline, named = await inline_and_by_name(engine, key=key, template=SUM_BY, dims=RC)
        assert inline.columns == [*RC, "v"], inline.columns
        assert by_dims(inline, RC) == want, inline.sql
        assert by_dims(named, RC) == want

    @pytest.mark.parametrize(("template", "want"), [
        pytest.param(SUM_BY, {("EU",): 80.0, ("US",): 130.0}, id="aggregate"),
        pytest.param(RANK_BY, {("EU",): 1.0, ("US",): 1.0}, id="rank"),
    ])
    async def test_a_key_whose_inner_aggregate_is_ungrained(
        self, engine: SlayerQueryEngine, template: str, want: dict[tuple, float],
    ) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"],
                                      metrics=[m(template.format(key="sum(orders.amount)"))]))
        assert by_dims(resp, ["orders.region"]) == want, resp.sql

    @pytest.mark.parametrize("population", ["orders", None], ids=["named", "omitted"])
    async def test_a_filter_position(self, engine: SlayerQueryEngine, population: Optional[str]) -> None:
        def query(key: str, extra: list[Any]) -> SlayerQuery:
            return query_with(population, dimensions=[*RC, *extra], metrics=[m("sum(orders.amount)")],
                              filters=[f"sum(orders.amount, partition_by={key}) > 60"])

        inline = await engine.execute(query(LOWER, []))
        named = await engine.execute(query("k", [{"field": LOWER, "alias": "k"}]))
        assert inline.columns == [*RC, "v"], inline.columns
        assert by_dims(inline, RC) == {("EU", "Berlin"): 20.0, ("EU", "berlin"): 50.0, ("US", "NYC"): 90.0}
        assert_by_name_minus_key(inline, named)

    @pytest.mark.parametrize("population", ["orders", None], ids=["named", "omitted"])
    async def test_an_order_position(self, engine: SlayerQueryEngine, population: Optional[str]) -> None:
        def query(key: str, extra: list[Any]) -> SlayerQuery:
            return query_with(population, dimensions=[*RC, *extra], metrics=[m("sum(orders.amount)")],
                              order=[{"field": f"sum(orders.amount, partition_by={key})", "direction": "desc"},
                                     {"field": "orders.city", "direction": "asc"}])

        inline = await engine.execute(query(LOWER, []))
        named = await engine.execute(query("k", [{"field": LOWER, "alias": "k"}]))
        assert inline.columns == [*RC, "v"], inline.columns
        assert [r["orders.city"].lower() for r in inline.data] == ["nyc", "berlin", "berlin", "paris", "paris"]
        assert by_dims(inline, RC) == {("EU", "Berlin"): 20.0, ("EU", "Paris"): 10.0, ("EU", "berlin"): 50.0,
                                       ("US", "NYC"): 90.0, ("US", "paris"): 40.0}
        assert_by_name_minus_key(inline, named)

    @pytest.mark.parametrize("population", ["orders", None], ids=["named", "omitted"])
    async def test_a_sibling_never_observes_the_key(
        self, engine: SlayerQueryEngine, population: Optional[str],
    ) -> None:
        siblings = [m("sum(orders.amount)", "a"), m("count(orders.*)", "n")]

        def query(metrics: list[Any]) -> SlayerQuery:
            body: dict[str, Any] = {"dimensions": RC, "metrics": metrics}
            if population is not None:
                body["population"] = population
            return SlayerQuery.model_validate(body)

        base = await engine.execute(query(siblings))
        added = await engine.execute(query([*siblings, m(SUM_BY.format(key=LOWER))]))
        assert added.columns == [*base.columns, "v"]
        assert added.row_count == base.row_count
        assert num_rows(without(added, "v")) == num_rows(base.data)
        assert added.attributes.dimensions == base.attributes.dimensions
        assert {k: v for k, v in added.attributes.metrics.items() if k != "v"} == base.attributes.metrics
        assert (added.population, added.population_inferred, added.row_sources) == (
            base.population, base.population_inferred, base.row_sources)
        assert by_dims(added, RC) == LOWER_TOTALS

    async def test_a_field_pinned_over_a_to_one_hop(self, engine: SlayerQueryEngine) -> None:
        dims = ["orders.customers.id"]
        inline, named = await inline_and_by_name(engine, key="orders.customers.region", template=SUM_BY, dims=dims)
        want = {(1,): 140.0, (2,): 70.0, (3,): 140.0}
        assert inline.columns == [*dims, "v"], inline.columns
        assert by_dims(inline, dims) == want, inline.sql
        assert by_dims(named, dims) == want

    async def test_a_calendar_coarser_bucket(self, engine: SlayerQueryEngine) -> None:
        metric = m("sum(orders.amount, partition_by=date_trunc('year', orders.created_at))")
        month = td("orders.created_at")
        inline = await engine.execute(q(dimensions=["orders.region"], time_dimensions=[month], metrics=[metric]))
        named = await engine.execute(q(dimensions=["orders.region"], metrics=[metric],
                                       time_dimensions=[month, td("orders.created_at", "year")]))
        want = {("EU", "2025-01"): 150.0, ("EU", "2025-03"): 150.0, ("US", "2024-12"): 60.0,
                ("US", "2025-02"): 150.0}
        [bucket_col] = [c for c in inline.columns if c not in ("orders.region", "v")]
        assert by_bucket(inline, bucket_col, by=["orders.region"]) == want, inline.sql
        assert by_bucket(named, "orders.created_at.month", by=["orders.region"]) == want

    async def test_a_week_bucket_is_not_determined_by_month(self, engine: SlayerQueryEngine) -> None:
        query = q(dimensions=["orders.region"], time_dimensions=[td("orders.created_at")],
                  metrics=[m("sum(orders.amount, partition_by=date_trunc('week', orders.created_at))")])
        with pytest.raises(PartitionKeyError) as ei:
            await engine.execute(query, dry_run=True)
        assert "date_trunc('week'" in str(ei.value)

    async def test_a_calendar_coarser_bucket_on_the_time_spine(self, engine: SlayerQueryEngine) -> None:
        month = {"field": "time_spine.timestamp", "granularity": "month", "date_range": SPINE_RANGE}
        year = {**month, "granularity": "year"}
        metric = m("sum(orders.amount, partition_by=date_trunc('year', time_spine.timestamp))")
        inline = await engine.execute(SlayerQuery.model_validate({"time_dimensions": [month], "metrics": [metric]}))
        named = await engine.execute(SlayerQuery.model_validate({"time_dimensions": [month, year],
                                                                 "metrics": [metric]}))
        want = {"2024-11": 60.0, "2024-12": 60.0, "2025-01": 150.0, "2025-02": 150.0, "2025-03": 150.0}
        [bucket_col] = [c for c in inline.columns if c != "v"]
        assert by_bucket(inline, bucket_col) == want, inline.sql
        assert by_bucket(named, "time_spine.timestamp.month") == want

    async def test_a_finer_key_in_the_reaggregation_operand_position(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"],
                                      metrics=[m(f"avg(sum(orders.amount, partition_by=[orders.region, {BAND45}]))")]))
        assert by_dims(resp, ["orders.region"]) == {("EU",): 40.0, ("US",): 65.0}, resp.sql

    async def test_an_aggregate_bearing_key_over_a_grain_determining_it(self, engine: SlayerQueryEngine) -> None:
        inline, named = await inline_and_by_name(engine, key=BAND100, template=SUM_BY, dims=RC)
        want = dict.fromkeys(LOWER_TOTALS, 210.0)
        assert by_dims(inline, RC) == want, inline.sql
        assert by_dims(named, RC) == want

    @pytest.mark.parametrize("mode", [None, "error"], ids=["omitted", "error"])
    async def test_a_cross_dataset_aggregate(self, engine: SlayerQueryEngine, mode: Optional[str]) -> None:
        dims = ["orders.customers.region"]
        kw = {"to_many_handling": mode} if mode else {}
        inline, named = await inline_and_by_name(
            engine, key="lower(customers.region)", template="sum(customers.spend, partition_by={key})", dims=dims, **kw)
        want = {("North",): 400.0, ("South",): 200.0}
        assert inline.columns == [*dims, "v"], inline.columns
        assert by_dims(inline, dims) == want, inline.sql
        assert by_dims(named, dims) == want

    async def test_a_cross_dataset_key_unattributable_from_the_home(self, engine: SlayerQueryEngine) -> None:
        dims = ["orders.city"]
        template = "sum(customers.spend, partition_by={key})"
        inline, named = await inline_and_by_name(engine, key=LOWER, template=template, dims=dims)
        assert by_dims(inline, dims) == by_dims(named, dims), inline.sql
        assert inline.columns == [*dims, "v"], inline.columns
        for key, extra, shown in ((LOWER, [], "city"), ("k", [{"field": LOWER, "alias": "k"}], "partition_by=k")):
            query = q(dimensions=[*dims, *extra], to_many_handling="error", metrics=[m(template.format(key=key))])
            with pytest.raises(PartitionKeyError) as ei:
                await engine.execute(query, dry_run=True)
            assert shown in str(ei.value)

    @pytest.mark.parametrize(("dims", "metric", "want"), [
        pytest.param([], SUM_BY.format(key="1"), {(): 210.0}, id="sum-dimensionless"),
        pytest.param(["orders.region"], SUM_BY.format(key="[orders.region, 1 + 1]"), {("EU",): 80.0, ("US",): 130.0},
                     id="sum-beside-a-member"),
        pytest.param(["orders.city"], RANK_BY.format(key="1"),
                     {("Berlin",): 4.0, ("NYC",): 1.0, ("Paris",): 5.0, ("berlin",): 2.0, ("paris",): 3.0}, id="rank"),
        pytest.param(["orders.city"], RANK_BY.format(key="1 IN (1, 2)"),
                     {("Berlin",): 4.0, ("NYC",): 1.0, ("Paris",): 5.0, ("berlin",): 2.0, ("paris",): 3.0},
                     id="rank-literal-predicate"),
    ])
    async def test_a_constant_key_partitions_nothing(
        self, engine: SlayerQueryEngine, dims: list[str], metric: str, want: dict[tuple, float],
    ) -> None:
        resp = await engine.execute(q(dimensions=dims, metrics=[m(metric)]))
        assert by_dims(resp, dims) == want, resp.sql

    async def test_a_constant_key_on_an_empty_population(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m(SUM_BY.format(key="1"))], filters="orders.amount > 1000"))
        assert resp.row_count == 1, resp.sql

    async def test_a_dimension_alias_inside_a_nested_aggregate_key(self, engine: SlayerQueryEngine) -> None:
        dims = [{"field": "upper(orders.region)", "alias": "ureg"}]
        band = "CASE WHEN sum(orders.amount, partition_by={key}) > 100 THEN 1 ELSE 0 END"
        by_alias = await engine.execute(q(dimensions=dims, metrics=[m(SUM_BY.format(key=band.format(key="ureg")))]))
        spelled = await engine.execute(q(dimensions=dims, metrics=[m(SUM_BY.format(
            key=band.format(key="upper(orders.region)")))]))
        assert by_dims(by_alias, ["ureg"]) == by_dims(spelled, ["ureg"]) == {("EU",): 80.0, ("US",): 130.0}

    @pytest.mark.parametrize(("key", "shown"), [
        pytest.param("upper(orders.city)", "upper(city)", id="expression"),
        pytest.param(BAND45, "sum(amount", id="attached-aggregate"),
    ])
    async def test_an_undetermined_key_keeps_its_error(self, engine: SlayerQueryEngine, key: str, shown: str) -> None:
        query = q(dimensions=["orders.region"], metrics=[m(SUM_BY.format(key=key))])
        with pytest.raises(PartitionKeyError) as ei:
            await engine.execute(query, dry_run=True)
        msg = str(ei.value)
        assert shown in msg
        assert "dimension" in msg.lower()
        assert "join-back" not in msg.lower()


# --------------------------------------------------------------------------- #
# A pinned key across an untrusted to-one hop (customer 1 duplicated with another region)
# --------------------------------------------------------------------------- #
DIRTY_CUSTOMERS = TableSpec(name="customers", columns=CUSTOMERS.columns,
                            rows=[*CUSTOMERS.rows, (1, "A", "South", "gold", None, None, None, 100.0)])
DIRTY_TIERED_CUSTOMERS = TableSpec(name="customers", columns=CUSTOMERS.columns,
                                   rows=[*CUSTOMERS.rows, (1, "A", "South", "silver", None, None, None, 100.0)])
PINNED = {"population": "orders", "dimensions": ["orders.customer_id"],
          "metrics": [m(SUM_BY.format(key="orders.customers.region"))]}


#: ``orders.cust_region`` is a derived field reading ``customers.region``.
CUST_REGION = DatasetField(name="cust_region", datatype=DataType.STRING, expression="customers.region")


def _datasets(*, trusted: bool) -> list[SlayerDataset]:
    out = dev2119_datasets()
    orders = out[0]
    rels = [r.model_copy(update={"trusted": trusted}) if r.to == "customers" else r for r in orders.relationships]
    return [orders.model_copy(update={"relationships": rels, "fields": [*orders.fields, CUST_REGION]}), *out[1:]]


@contextlib.asynccontextmanager
async def _engine(backend: str, *, customers: TableSpec, trusted: bool) -> AsyncGenerator[SlayerQueryEngine]:
    tables = [ORDERS, customers, BALANCES, REGIONS]
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables),
                                  datasets=_datasets(trusted=trusted), clock=PinnedClock(NOW)) as (e, _):
        yield e


class TestUntrustedPin:
    async def test_violating_data_never_splits_or_multiplies_a_cell(self, backend: str) -> None:
        async with _engine(backend, customers=DIRTY_CUSTOMERS, trusted=False) as e:
            resp = await e.execute(SlayerQuery.model_validate(PINNED))
        assert sorted(r["orders.customer_id"] for r in resp.data) == [1, 2, 3], resp.sql
        v = {r["orders.customer_id"]: float(r["v"]) for r in resp.data}
        # 2 (South) and 3 (North) share no partition: together they count every order exactly once.
        assert v[2] + v[3] == 210.0, resp.data
        assert v[1] in (v[2], v[3]), resp.data

    @pytest.mark.parametrize("key", ["orders.customers.region", "orders.cust_region"], ids=["by-name", "derived"])
    async def test_error_mode_refuses(self, backend: str, key: str) -> None:
        query = SlayerQuery.model_validate({**PINNED, "metrics": [m(SUM_BY.format(key=key))], "to_many_handling": "error"})
        async with _engine(backend, customers=DIRTY_CUSTOMERS, trusted=False) as e:
            with pytest.raises(UnsafeRelationshipInputError):
                await e.execute(query)

    @pytest.mark.xfail(strict=True, raises=pytest.fail.Exception,
                       reason="DEV-2535: a nested aggregate's pinned key is judged at the query grain, not its operand's")
    async def test_error_mode_refuses_a_pin_at_a_nested_operand_grain(self, backend: str) -> None:
        metric = m("avg(sum(orders.amount, partition_by=[orders.customer_id, orders.city]) "
                   "/ sum(orders.amount, partition_by=orders.customers.region))")
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [metric], "to_many_handling": "error"})
        async with _engine(backend, customers=DIRTY_CUSTOMERS, trusted=False) as e:
            with pytest.raises(UnsafeRelationshipInputError):
                await e.execute(query)

    @pytest.mark.parametrize("order", [(0, 1), (1, 0)], ids=["coarser-first", "finer-first"])
    async def test_sibling_producers_read_one_matching_value(self, backend: str, order: tuple[int, int]) -> None:
        metrics = [m(SUM_BY.format(key="orders.customers.region"), "a"),
                   m(SUM_BY.format(key="[orders.customers.region, orders.customers.tier]"), "b")]
        query = SlayerQuery.model_validate({**PINNED, "metrics": [metrics[i] for i in order]})
        async with _engine(backend, customers=DIRTY_TIERED_CUSTOMERS, trusted=False) as e:
            resp = await e.execute(query)
        # 2 and 3 share no partition in either producer: together they count every order exactly once.
        for name in ("a", "b"):
            v = {r["orders.customer_id"]: float(r[name]) for r in resp.data}
            assert v[2] + v[3] == 210.0, (name, resp.data)

    async def test_a_trusted_hop_on_clean_data(self, backend: str) -> None:
        async with _engine(backend, customers=CUSTOMERS, trusted=True) as e:
            resp = await e.execute(SlayerQuery.model_validate(PINNED))
        assert by_dims(resp, ["orders.customer_id"]) == {(1,): 140.0, (2,): 70.0, (3,): 140.0}, resp.sql


# A rank or window key pinned over a to-one hop is carried at the reader's cells like an aggregate's.
CITY_CELLS = ["orders.customer_id", "orders.city"]
PINNED_KEY = "orders.customers.region"
CELL_READ_TEMPLATES = [
    pytest.param(RANK_BY, id="rank"),
    pytest.param("rank(sum(orders.amount, partition_by=[orders.customer_id, orders.city]), partition_by={key}, "
                 "direction='desc')", id="rank-explicit-operand"),
    pytest.param("SUM(SUM(orders.amount)) OVER (PARTITION BY {key})", id="window-partition"),
    pytest.param("SUM(SUM(orders.amount)) OVER (PARTITION BY orders.city ORDER BY {key})", id="window-order"),
]


class TestPinnedTransformKeys:
    @pytest.mark.parametrize("template", CELL_READ_TEMPLATES)
    async def test_executes_as_its_member_spelling(self, engine: SlayerQueryEngine, template: str) -> None:
        metric = m(template.format(key=PINNED_KEY))
        inline = await engine.execute(q(dimensions=CITY_CELLS, metrics=[metric]))
        member = await engine.execute(q(dimensions=[*CITY_CELLS, {"field": PINNED_KEY, "alias": "k"}], metrics=[metric]))
        assert_by_name_minus_key(inline, member)

    @pytest.mark.parametrize("template", CELL_READ_TEMPLATES)
    async def test_error_mode_refuses_an_untrusted_pin(self, backend: str, template: str) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "dimensions": CITY_CELLS, "to_many_handling": "error",
                                            "metrics": [m(template.format(key=PINNED_KEY))]})
        async with _engine(backend, customers=DIRTY_CUSTOMERS, trusted=False) as e:
            with pytest.raises(UnsafeRelationshipInputError):
                await e.execute(query)

    @pytest.mark.parametrize("template", CELL_READ_TEMPLATES)
    async def test_violating_data_never_splits_a_cell(self, backend: str, template: str) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "dimensions": CITY_CELLS,
                                            "metrics": [m(template.format(key=PINNED_KEY))]})
        async with _engine(backend, customers=DIRTY_CUSTOMERS, trusted=False) as e:
            resp = await e.execute(query)
        cells = [(r["orders.customer_id"], r["orders.city"]) for r in resp.data]
        assert len(cells) == len(set(cells)) == 6, resp.data


# --------------------------------------------------------------------------- #
# transforms › Rank-family partition keys are determined by the operand grain
# --------------------------------------------------------------------------- #
class TestRankFamily:
    async def test_a_determined_key_over_the_query_grain(self, engine: SlayerQueryEngine) -> None:
        inline, named = await inline_and_by_name(engine, key=LOWER, template=RANK_BY, dims=RC)
        assert inline.columns == [*RC, "v"], inline.columns
        assert by_dims(inline, RC) == LOWER_RANKS, inline.sql
        assert by_dims(named, RC) == LOWER_RANKS

    async def test_a_determined_key_over_an_explicit_operand_grain(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=RC, metrics=[m(
            f"rank(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by={LOWER}, "
            "direction='desc')")]))
        assert by_dims(resp, RC) == LOWER_RANKS, resp.sql

    async def test_a_key_only_the_union_of_the_inner_grains_determines(self, engine: SlayerQueryEngine) -> None:
        operand = "sum(orders.amount, partition_by=orders.region) + sum(orders.amount, partition_by=orders.city)"
        key = f"concat(orders.region, '-', {LOWER})"
        resp = await engine.execute(q(dimensions=RC, metrics=[
            m(operand, "o"), m(f"rank({operand}, partition_by={key}, direction='desc')")]))
        assert by_dims(resp, RC, "o") == {("EU", "Berlin"): 100.0, ("EU", "berlin"): 130.0, ("EU", "Paris"): 90.0,
                                          ("US", "NYC"): 220.0, ("US", "paris"): 170.0}, resp.sql
        assert by_dims(resp, RC) == {("EU", "Berlin"): 2.0, ("EU", "berlin"): 1.0, ("EU", "Paris"): 1.0,
                                     ("US", "NYC"): 1.0, ("US", "paris"): 1.0}


# --------------------------------------------------------------------------- #
# window-functions › keys determined by the operand grain
# --------------------------------------------------------------------------- #
class TestWindowKeys:
    @pytest.mark.parametrize(("template", "want"), [
        pytest.param("SUM(SUM(orders.amount)) OVER (PARTITION BY {key})", LOWER_TOTALS, id="partition"),
        pytest.param("SUM(SUM(orders.amount)) OVER (PARTITION BY orders.region ORDER BY {key})",
                     {("EU", "Berlin"): 70.0, ("EU", "berlin"): 70.0, ("EU", "Paris"): 80.0, ("US", "NYC"): 90.0,
                      ("US", "paris"): 130.0}, id="order"),
    ])
    async def test_a_key_the_operand_grain_determines(
        self, engine: SlayerQueryEngine, template: str, want: dict[tuple, float],
    ) -> None:
        metric = m(template.format(key=LOWER))
        inline = await engine.execute(q(dimensions=RC, metrics=[metric]))
        member = await engine.execute(q(dimensions=[*RC, LOWER], metrics=[metric]))
        assert inline.columns == [*RC, "v"], inline.columns
        assert by_dims(inline, RC) == want, inline.sql
        assert by_dims(member, RC) == want
