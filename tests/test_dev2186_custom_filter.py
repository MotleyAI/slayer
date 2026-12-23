"""``FILTER (WHERE c)`` on a custom aggregation restricts every row its expression reads.

Spec: aggregations/functional-form › An aggregation accepts a FILTER clause.
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.keys import AggregateKey, ArithmeticKey, FieldKey, LiteralKey, ValueKey, Phase
from slayer.core.models import Aggregation, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine import plan
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.planned import PlannedQuery, RegroupAttachPlan, slots_in_phase
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.generator import SQLGenerator
from tests._dev2101_fixtures import (
    CUSTOM_PAID,
    EXEC_BACKENDS,
    TIER1_DIALECTS,
    by_key,
    check_filtered_custom_aggregations,
    customers_dataset,
    dev2101_datasets,
    emit,
    m,
    make_exec_engine,
    num,
    orders_dataset,
    q,
    seed_duckdb,
    seed_sqlite,
    single,
)
from tests._engine_helpers import seeded_exec_engine

PAID = "orders.status = 'paid'"
ROWS_PAID = f"rows(amount) FILTER (WHERE {PAID})"
MONTH = [{"field": "created_at", "granularity": "month"}]


@pytest.fixture(params=EXEC_BACKENDS)
async def engine(request):
    async for e in make_exec_engine(request):
        yield e


def _by_region(resp: SlayerResponse, value: str = "v") -> dict[Any, float | None]:
    return {k: num(v) for k, v in by_key(resp, "region", value).items()}


def _by_month(resp: SlayerResponse) -> dict[str, float | None]:
    return {str(r["orders.created_at"])[:7]: num(r["v"]) for r in resp.data}


class TestValues:
    @pytest.mark.parametrize(("formula", "by_region", "total"), CUSTOM_PAID, ids=[f for f, _, _ in CUSTOM_PAID])
    async def test_grouped_and_ungrouped(self, engine: SlayerQueryEngine, formula: str, by_region: dict,
                                         total: float) -> None:
        measure = m(f"{formula} FILTER (WHERE {PAID})")
        assert _by_region(await engine.execute(q(dimensions=["orders.region"], metrics=[measure]))) == pytest.approx(by_region)
        assert num(single(await engine.execute(q(metrics=[measure])))) == pytest.approx(total)

    async def test_shared_server_check(self, engine: SlayerQueryEngine) -> None:
        await check_filtered_custom_aggregations(engine)

    async def test_placeholder_only_formula_equals_the_restricted_query(self, engine: SlayerQueryEngine) -> None:
        filtered = await engine.execute(q(metrics=[m(f"wsum(orders.price) FILTER (WHERE {PAID})")]))
        restricted = await engine.execute(q(metrics=[m("wsum(orders.price)")], filters=[PAID]))
        assert num(single(filtered)) == pytest.approx(18.0)
        assert num(single(filtered)) == pytest.approx(num(single(restricted)))

    async def test_ungrouped_with_no_passing_rows_reads_the_formula_over_no_rows(
        self, engine: SlayerQueryEngine,
    ) -> None:
        resp = await engine.execute(q(metrics=[m("rows(orders.amount) FILTER (WHERE orders.status = 'none')")]))
        assert num(single(resp)) == 0


class TestComposition:
    async def test_with_partition_by(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region", "orders.city"], metrics=[
            m(f"rows(orders.amount, partition_by=orders.region) FILTER (WHERE {PAID})"),
        ]))
        got = {(r["orders.region"], r["orders.city"]): num(r["v"]) for r in resp.data}
        assert got == {("EU", "Paris"): 2, ("EU", "Berlin"): 2, ("US", "NYC"): 1, ("US", "LA"): 1, (None, "Rome"): None}

    async def test_query_row_filter_and_clause_both_restrict(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m(ROWS_PAID)], filters=["orders.amount > 15"]))
        assert num(single(resp)) == 2

    async def test_joined_model_condition(self, engine: SlayerQueryEngine) -> None:
        measure = m("rows(orders.amount) FILTER (WHERE customers.tier = 'gold')")
        resp = await engine.execute(q(metrics=[measure]))
        assert num(single(resp)) == 3
        assert not resp.warnings
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[measure]))
        assert _by_region(resp) == {"EU": 2, "US": None, None: 1}
        assert not resp.warnings

    async def test_attached_parameter_keeps_its_population(self, engine: SlayerQueryEngine) -> None:
        # The weight averages every row of its region (EU 1.5, US 2.5), paid or not.
        measure = m(f"wsum(price, weight=avg(quantity, partition_by=region)) FILTER (WHERE {PAID})")
        assert num(single(await engine.execute(q(metrics=[measure])))) == pytest.approx(20.0)
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[measure]))
        assert _by_region(resp) == pytest.approx({"EU": 7.5, "US": 12.5, None: None})

    async def test_a_term_filter_reaches_an_aggregate_parameter(self, engine: SlayerQueryEngine) -> None:
        # A FILTER on the term restricts every aggregate it reads, the weight's average included (US: 5 × 2).
        term = m(f"(wsum(price, weight=avg(quantity, partition_by=region))) FILTER (WHERE {PAID})")
        written = m(f"wsum(price, weight=avg(quantity, partition_by=region) FILTER (WHERE {PAID})) "
                    f"FILTER (WHERE {PAID})")
        by_term = _by_region(await engine.execute(q(dimensions=["orders.region"], metrics=[term])))
        assert by_term == _by_region(await engine.execute(q(dimensions=["orders.region"], metrics=[written])))
        assert by_term == pytest.approx({"EU": 7.5, "US": 10.0, None: None})

    async def test_a_ranked_pick_keeps_its_written_iif(self, engine: SlayerQueryEngine) -> None:
        # The earliest row (amount 10) picks NULL; an authored iif is a value, never a recovered FILTER mask.
        pick = "first(iif(orders.amount > 15, orders.amount, NULL), orders.created_at)"
        filtered = await engine.execute(q(metrics=[m(f"{pick} FILTER (WHERE orders.amount > 0)")]))
        assert (num(single(filtered)), num(single(await engine.execute(q(metrics=[m(pick)]))))) == (None, None)

    async def test_unfiltered_siblings_unchanged(self, engine: SlayerQueryEngine) -> None:
        siblings = [m("rows(orders.amount)", "r"), m("count(orders.*)", "c")]
        alone = await engine.execute(q(dimensions=["orders.region"], metrics=siblings))
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m(ROWS_PAID), *siblings]))
        assert len(resp.data) == 3
        assert _by_region(resp) == {"EU": 2, "US": 1, None: None}
        for name in ("r", "c"):
            assert _by_region(resp, name) == _by_region(alone, name) == {"EU": 2, "US": 2, None: 1}


class TestWindow:
    async def test_unfiltered_calibration(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=MONTH, metrics=[m("rows(orders.amount, window='2m')")]))
        assert _by_month(resp) == {"2024-01": 2, "2024-02": 4, "2024-03": 3}

    async def test_bucket_without_passing_rows_reads_its_frame(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=MONTH, metrics=[
            m(f"rows(orders.amount, window='2m') FILTER (WHERE {PAID})"),
        ]))
        assert _by_month(resp) == {"2024-01": 2, "2024-02": 3, "2024-03": 1}

    async def test_date_range_bounds_buckets_not_the_frame(self, engine: SlayerQueryEngine) -> None:
        td = [{**MONTH[0], "date_range": ["2024-02-01", "2024-03-31"]}]
        custom = await engine.execute(q(time_dimensions=td, metrics=[
            m(f"rows(orders.amount, window='2m') FILTER (WHERE {PAID})"),
        ]))
        builtin = await engine.execute(q(time_dimensions=td, metrics=[
            m(f"count(orders.*, window='2m') FILTER (WHERE {PAID})"),
        ]))
        assert _by_month(custom) == _by_month(builtin) == {"2024-02": 3, "2024-03": 1}

    async def test_empty_frame_reads_null(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=MONTH, metrics=[
            m("rows(orders.amount, window='2m') FILTER (WHERE orders.status = 'void')"),
        ]))
        assert _by_month(resp) == {"2024-01": None, "2024-02": None, "2024-03": 1}

    @pytest.mark.parametrize(("condition", "expected"), [
        ("orders.created_at >= '2024-02-01'", {"2024-01": None, "2024-02": 2, "2024-03": 3}),
        (f"created_at >= '2024-02-01' AND {PAID}", {"2024-01": None, "2024-02": 1, "2024-03": 1}),
    ], ids=["time-bound", "time-bound-and-status"])
    async def test_time_column_condition_restricts_the_frame(
        self, engine: SlayerQueryEngine, condition: str, expected: dict,
    ) -> None:
        resp = await engine.execute(q(time_dimensions=MONTH, metrics=[
            m(f"rows(orders.amount, window='2m') FILTER (WHERE {condition})"),
        ]))
        assert _by_month(resp) == expected

    async def test_attached_parameter_keeps_the_restriction(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=MONTH, metrics=[m(
            "wsum(price, weight=avg(quantity, partition_by=region), window='2m') "
            "FILTER (WHERE created_at >= '2024-02-01')",
        )]))
        assert _by_month(resp) == pytest.approx({"2024-01": None, "2024-02": 22.5, "2024-03": 26.5})

    async def test_condition_equal_to_a_query_frame_bound(self, engine: SlayerQueryEngine) -> None:
        bound = "orders.created_at >= '2024-02-01'"
        resp = await engine.execute(q(time_dimensions=MONTH, filters=[bound], metrics=[
            m(f"rows(orders.amount, window='2m') FILTER (WHERE {bound} AND {PAID})"),
            m(f"rows(orders.amount, window='2m') FILTER (WHERE {bound})", "b"),
        ]))
        assert _by_month(resp) == {"2024-02": 1, "2024-03": 1}
        assert {str(r["orders.created_at"])[:7]: num(r["b"]) for r in resp.data} == {"2024-02": 2, "2024-03": 3}

    async def test_cross_model_time_column_condition(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "customers",
            "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
            "metrics": [{"metric": "rows(orders.amount, window='2m') FILTER (WHERE orders.created_at >= '2024-02-01')",
                          "alias": "v"}],
        }))
        got = {str(r["orders.created_at"])[:7]: num(r["v"]) for r in resp.data}
        assert got == {"2024-01": None, "2024-02": 2, "2024-03": 3}


class TestPositions:
    async def test_saved_measure_equals_the_inline_form(self, engine: SlayerQueryEngine) -> None:
        for dims in ([], ["region"]):
            saved = await engine.execute(q(dimensions=dims, metrics=[m("orders.paid_rows")]))
            inline = await engine.execute(q(dimensions=dims, metrics=[m(ROWS_PAID)]))
            assert saved.data == inline.data

    async def test_inside_arithmetic(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m(f"{ROWS_PAID} / count(orders.*)")]))
        assert _by_region(resp) == {"EU": 1, "US": 0.5, None: None}

    async def test_measure_typed_filter(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m("count(orders.*)")], filters=[f"{ROWS_PAID} > 1"]))
        assert set(by_key(resp, "region")) == {"EU"}

    @pytest.mark.parametrize(("direction", "expected"), [("desc", ["EU", "US", None]), ("asc", ["US", "EU", None])])
    async def test_order_target(self, engine: SlayerQueryEngine, direction: str, expected: list) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m("count(orders.*)")], order=[
            {"field": ROWS_PAID, "direction": direction, "nulls": "last"},
        ]))
        assert [r["orders.region"] for r in resp.data] == expected


def _attaches(pq: PlannedQuery) -> list[RegroupAttachPlan]:
    out = []
    for a in pq.regroup_attach_plans:
        out.append(a)
        out.extend(_attaches(a.producer_plan))
    return out


def _aggregates(pq: PlannedQuery, agg: str) -> list[AggregateKey]:
    return [s.key for s in slots_in_phase(pq.slots, phase=Phase.AGGREGATE) if isinstance(s.key, AggregateKey) and s.key.agg == agg]


class TestProducerIsolation:
    async def test_same_condition(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[
            m(ROWS_PAID, "r"), m(f"per_order(orders.amount) FILTER (WHERE {PAID})", "p"),
        ]))
        assert _by_region(resp, "r") == {"EU": 2, "US": 1, None: None}
        assert _by_region(resp, "p") == pytest.approx({"EU": 15, "US": 40, None: None})

    async def test_different_conditions_beside_unfiltered(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[
            m(ROWS_PAID, "paid"), m("rows(orders.amount) FILTER (WHERE orders.status = 'Pending')", "pending"), m("rows(orders.amount)", "all"),
        ]))
        assert _by_region(resp, "paid") == {"EU": 2, "US": 1, None: None}
        assert _by_region(resp, "pending") == {"EU": None, "US": 1, None: None}
        assert _by_region(resp, "all") == {"EU": 2, "US": 2, None: 1}

    def test_different_conditions_never_share_a_producer(self) -> None:
        orders, *rest = dev2101_datasets()
        bundle = ResolvedSourceBundle(dialect="sqlite", population=orders, referenced_datasets=rest)
        planned = plan.plan_query(query=q(dimensions=["orders.region"], metrics=[
            m(f"rows(orders.amount) FILTER (WHERE {PAID})", "paid"),
            m("rows(orders.amount) FILTER (WHERE orders.status = 'Pending')", "pending"),
        ]), bundle=bundle)
        producers = [a for a in _attaches(planned) if _aggregates(a.producer_plan, "rows")]
        assert len(producers) >= 2, planned.regroup_attach_plans


class TestCrossModelAndStage:
    async def test_cross_model_source(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "customers", "dimensions": ["customers.name"],
            "metrics": [{"metric": "rows(orders.amount) FILTER (WHERE orders.status = 'paid')", "alias": "v"}],
        }))
        assert {k: num(v) for k, v in by_key(resp, "name", dataset="customers").items()} == {"A": 2, "B": 1, "C": None}
        assert not resp.warnings

    @pytest.mark.parametrize(("mode", "expected"), [
        ("associate", {"EU": 1, "US": None, None: 1}), ("broadcast", {"EU": 2, "US": 2, None: 2}),
    ])
    async def test_unattributable_dimension(self, engine: SlayerQueryEngine, mode: str, expected: dict) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], to_many_handling=mode, metrics=[
            m("rows(customers.name) FILTER (WHERE customers.tier = 'gold')"),
        ]))
        assert _by_region(resp) == expected

    async def test_non_final_stage(self, engine: SlayerQueryEngine) -> None:
        stage = q(name="s", dimensions=["orders.region"], metrics=[m(ROWS_PAID, "pr")])
        final = SlayerQuery.model_validate({"population": "s", "metrics": [{"metric": "sum(s.pr)", "alias": "v"}]})
        resp = await engine.execute([stage, final])
        assert num(single(resp, dataset="s")) == 3


def _override_datasets() -> list[SlayerDataset]:
    """``count`` redeclared with an expression (non-built-in); ``sum`` redeclared without one (built-in)."""
    orders, *rest = dev2101_datasets()
    extra = [Aggregation(name="count", expression="COUNT(*)"), Aggregation(name="sum")]
    return [orders.model_copy(update={"aggregations": [*orders.aggregations, *extra]}), *rest]


@pytest.fixture(params=EXEC_BACKENDS)
async def override_engine(request):
    if request.param == "duckdb":
        pytest.importorskip("duckdb")
    seed = seed_duckdb if request.param == "duckdb" else seed_sqlite
    async with seeded_exec_engine(dialect=request.param, seed=seed, datasets=_override_datasets()) as (e, _):
        yield e


class TestBuiltinNamedOverride:
    async def test_values(self, override_engine: SlayerQueryEngine) -> None:
        resp = await override_engine.execute(q(dimensions=["orders.region"], metrics=[
            m(f"count(orders.amount) FILTER (WHERE {PAID})", "c"), m(f"sum(orders.amount) FILTER (WHERE {PAID})", "s"),
        ]))
        assert _by_region(resp, "c") == {"EU": 2, "US": 1, None: None}
        assert _by_region(resp, "s") == {"EU": 30, "US": 40, None: None}

    def test_only_the_formula_override_takes_a_producer(self) -> None:
        orders, *rest = _override_datasets()
        bundle = ResolvedSourceBundle(dialect="sqlite", population=orders, referenced_datasets=rest)
        planned = plan.plan_query(query=q(dimensions=["orders.region"], metrics=[
            m(f"count(orders.amount) FILTER (WHERE {PAID})", "c"), m(f"sum(orders.amount) FILTER (WHERE {PAID})", "s"),
        ]), bundle=bundle)
        producers = [a.producer_plan for a in _attaches(planned)]
        assert any(_aggregates(p, "count") for p in producers)
        assert not any(_aggregates(p, "sum") for p in producers)


class TestTyping:
    @pytest.mark.parametrize("condition", [
        "orders.amount > avg(orders.amount)",
        "cumsum(sum(orders.amount)) > 1",
        "amount > avg(amount, partition_by=region)",
        "balances.status = 'active'",
    ], ids=["aggregate", "transform", "partitioned-aggregate", "undetermined"])
    async def test_custom_rejected_like_builtin(self, engine: SlayerQueryEngine, condition: str) -> None:
        errors = []
        for agg in ("sum", "rows"):
            query = q(metrics=[m(f"{agg}(orders.amount) FILTER (WHERE {condition})")])
            with pytest.raises(Exception) as info:  # noqa: B017  # NOSONAR(S5958) — parity: type and message asserted equal below
                await engine.execute(query)
            errors.append(info.value)
        builtin, custom = errors
        assert type(custom) is type(builtin)
        assert str(custom).splitlines()[0] == str(builtin).splitlines()[0]


class TestEmission:
    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    @pytest.mark.parametrize("formula", ["rows(orders.amount)", "per_order(orders.amount)", "wsum(orders.price)"])
    async def test_emits(self, dialect: str, formula: str) -> None:
        await emit(q(dimensions=["orders.region"], metrics=[m(f"{formula} FILTER (WHERE {PAID})")]), dialect=dialect)


def _paid_condition() -> ValueKey:
    return ArithmeticKey(op="=", operands=(FieldKey(leaf="status"), LiteralKey(value="paid")))


class TestRendererFailsClosed:
    def test_filtered_custom_key_never_renders_inline(self) -> None:
        key = AggregateKey(source=FieldKey(leaf="amount"), agg="rows", filter=_paid_condition(), builtin=False)
        gen = SQLGenerator(dialect="postgres")
        orders = orders_dataset()
        bundle = ResolvedSourceBundle(dialect="postgres", population=orders, referenced_datasets=[customers_dataset()])
        with pytest.raises(RuntimeError, match="(?i)filter"):
            gen._build_agg_render_spec_from_planned(
                slot=None, key=key, source_dataset=orders, source_relation="orders", full_alias="v",
                bundle=bundle,
            )
