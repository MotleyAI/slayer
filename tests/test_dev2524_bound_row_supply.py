"""An inferred query's rows are planned from bound values: one supply rule for the query and every second-order
operand (spec: queries/population › Rows of an inferred query are the row supply; queries/semantics › Second-order
aggregation over attached values; queries/time-spine › A spine query's population is the spine times P)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from typing import Any, Optional

import pytest
import pytest_asyncio
from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.core.errors import PopulationInferenceError, UnresolvableDimensionRelationshipError
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.memories.resolver import extract_entities_from_query

import tests.test_dev2212_home_routing as home_routing
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2015_fixtures import JAN_MAR, bucket_key, m, spine_datasets, spine_engine, spine_query
from tests._dev2212_fixtures import (
    BACKENDS,
    BASKETS_STATEMENTS,
    DS,
    HIDE_C3,
    NOTES,
    baskets_dataset,
    customers_dataset,
    notes_dataset,
    orders_dataset,
    rows,
    run,
    seed_datasets,
    seed_engine,
    table,
    to_customers,
    with_policy,
)
from tests._dev2243_fixtures import document_engine
from tests._engine_helpers import seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked

R, S, CID = "customers.region", "customers.segment", "customers.customer_id"
MONTH = [{"field": "orders.ordered_at", "granularity": "month"}]
FEB_MAR, MAR_JUN = ["2025-02-01", "2025-03-31"], ["2025-03-01", "2025-06-30"]

A = "sum(returns.amount, partition_by=[customers.region])"
B = "count(orders.order_id, partition_by=[customers.segment])"
AB, BA = f"coalesce({A}, 0) + coalesce({B}, 0)", f"coalesce({B}, 0) + coalesce({A}, 0)"
F = ("coalesce(sum(returns.amount, partition_by=[customers.customer_id]), 0) + "
     "coalesce(sum(returns.amount, partition_by=[customers.region]), 0)")
X = ("coalesce(sum(orders.amount, partition_by=[orders.status]), 0) + "
     "coalesce(sum(returns.amount, partition_by=[customers.region]), 0)")
RET0, ORD_N = "coalesce(sum(returns.amount), 0)", "count(orders.order_id)"
TWO_HOMES = f"{RET0} + {ORD_N}"


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def v(metric: str) -> dict[str, str]:
    return {"metric": metric, "alias": "v"}


def _norm(x: Any) -> Any:
    return float(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x


class Got(BaseModel):
    """A query's rows (values in column order, sorted) and ``row_sources``, or the type of the error it raised."""

    rows: list[tuple] = []
    row_sources: Optional[list[str]] = None
    error: Optional[str] = None


#: Result keys holding a month bucket, compared as ``YYYY-MM`` on every backend.
BUCKETS = {"time_spine.timestamp", "orders.ordered_at", "orders.ordered_ts"}


def got(resp: SlayerResponse) -> Got:
    data = [tuple(_norm(bucket_key(x) if k in BUCKETS and x is not None else x) for k, x in r.items())
            for r in resp.data]
    return Got(rows=sorted(data, key=repr), row_sources=resp.row_sources)


async def attempt(engine: SlayerQueryEngine, query: Mapping[str, Any] | SlayerQuery, **kw: Any) -> Got:
    try:
        parsed = query if isinstance(query, SlayerQuery) else SlayerQuery.model_validate(query)
        return got(await engine.execute(parsed, **kw))
    except Exception as exc:  # noqa: BLE001 — the outcome IS the error type
        return Got(error=type(exc).__name__)


# --------------------------------------------------------------------------- #
# queries/population: the new scenarios
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("metric", [AB, f"sum({AB})", f"sum({BA})"], ids=["operand", "a-first", "b-first"])
async def test_an_operand_with_no_full_grain_constituent_supplies_the_union_of_its_extended_cells(
        backend: str, metric: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, S], metrics=[v(metric)])
    assert table(resp, R, S, "v") == rows(
        ("EAST", "corporate", 26), ("EAST", "retail", 28), ("NORTH", "retail", 13), ("WEST", "retail", 3))
    assert resp.row_sources == ["customers"]


@pytest.mark.parametrize("metric", [f"sum({F})", f"sum(sum({F}, partition_by=[customers.region]))"],
                         ids=["single", "nested"])
async def test_a_finer_operands_rows_are_read_on_the_querys_dimensions(backend: str, metric: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R], metrics=[v(metric)])
    assert table(resp, R, "v") == rows(("EAST", 75), ("NORTH", 20))
    assert resp.row_sources == ["customers"]


async def test_a_finer_operand_as_a_metric_supplies_its_extended_cells(backend: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[CID, R], metrics=[v(F)])
    assert table(resp, CID, R, "v") == rows(("C1", "EAST", 50), ("C2", "EAST", 25), ("C4", "NORTH", 20))
    assert resp.row_sources == ["customers"]


@pytest.mark.parametrize("source", ["revenue_per_customer", "sum(orders.amount) / count(distinct customers.customer_id)"],
                         ids=["by-name", "written-out"])
async def test_a_saved_metric_inside_an_aggregation_supplies_the_rows_of_its_formula(backend: str, source: str) -> None:
    async with document_engine(backend=backend) as eng:
        resp = await run(eng, dimensions=[R], metrics=[v(f"max({source})")])
        hand = await run(eng, dimensions=[R], metrics=[
            v("max(sum(orders.amount) / count(distinct customers.customer_id))")])
    assert table(resp, R, "v") == rows(("EAST", 175), ("NORTH", None), ("WEST", 300))
    assert resp.row_sources == hand.row_sources


# --------------------------------------------------------------------------- #
# queries/semantics: the new scenarios
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("operand", [AB, BA], ids=["a-first", "b-first"])
async def test_each_coarser_constituent_extends_the_operands_cells(backend: str, operand: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R], metrics=[v(f"sum({operand})")])
    assert table(resp, R, "v") == rows(("EAST", 54), ("NORTH", 13), ("WEST", 3))


def _keyless_datasets() -> list[SlayerDataset]:
    """``orders → customers`` with no declared cardinality, ``customers`` with no covering unique key."""
    return seed_datasets(customers=customers_dataset(keyed=False),
                         orders=orders_dataset(relationship=to_customers(cardinality=None)))


@pytest.mark.parametrize("keyless", [False, True], ids=["many-to-one", "unproven"])
async def test_the_operands_anchor_is_the_dimension_anchor_of_its_grain(backend: str, keyless: bool) -> None:
    async with seed_engine(backend, **({"datasets": _keyless_datasets()} if keyless else {})) as eng:
        operand = await run(eng, dimensions=["orders.status", R], metrics=[v(X)])
        outer = await run(eng, dimensions=["orders.status", R], metrics=[v(f"sum({X})")])
        coarser = await run(eng, dimensions=["orders.status"], metrics=[v(f"sum({X})")])
    expected = rows(("completed", "EAST", 175), ("open", "EAST", 525), ("open", "WEST", 500))
    assert table(operand, "orders.status", R, "v") == expected
    assert table(outer, "orders.status", R, "v") == expected
    assert table(coarser, "orders.status", "v") == rows(("completed", 175), ("open", 1025))


# --------------------------------------------------------------------------- #
# Parity: a second-order aggregation at the query's grain has its operand's rows and row_sources.
# --------------------------------------------------------------------------- #
#: kind → (operand, extra query fields); dimensions are ``[R]`` unless the extra fields name them.
PLAIN_KINDS: dict[str, tuple[str, dict[str, Any]]] = {
    "first_order": ("sum(orders.amount)", {}),
    "combined": (TWO_HOMES, {}),
    "transform": ("cumsum(sum(orders.amount))", {"time_dimensions": MONTH}),
    "second_order": (f"sum({TWO_HOMES})", {}),
    "nested": (f"sum(sum({TWO_HOMES}))", {}),
    "partitioned": (AB, {"dimensions": [R, S]}),
    "windowed": ("sum(orders.amount, window='60d')", {"time_dimensions": MONTH}),
    "shifted": ("time_shift(sum(orders.amount), -1)", {"time_dimensions": MONTH}),
    "saved_by_name": ("coalesce(returns.total_returns, 0) + coalesce(orders.total_revenue, 0)", {}),
    "saved_written_out": ("coalesce(sum(returns.amount), 0) + coalesce(sum(orders.amount), 0)", {}),
}


def _plain(operand: str, extra: dict[str, Any]) -> dict[str, Any]:
    return {"dimensions": [R], **extra, "metrics": [v(operand)]}


@pytest.mark.parametrize("kind", list(PLAIN_KINDS))
async def test_a_second_order_aggregation_has_its_operands_rows(backend: str, kind: str) -> None:
    operand, extra = PLAIN_KINDS[kind]
    async with seed_engine(backend) as eng:
        alone = await attempt(eng, _plain(operand, extra))
        outer = await attempt(eng, _plain(f"sum({operand})", extra))
    assert alone.error is None, alone
    assert outer == alone


@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["metric", "inside-aggregation"])
async def test_a_saved_metric_and_its_formula_supply_the_same_rows(backend: str, wrap: str) -> None:
    async with seed_engine(backend) as eng:
        name = await attempt(eng, _plain(wrap.format(PLAIN_KINDS["saved_by_name"][0]), {}))
        hand = await attempt(eng, _plain(wrap.format(PLAIN_KINDS["saved_written_out"][0]), {}))
    assert hand.rows == rows(("EAST", 375), ("NORTH", 10), ("WEST", 300))
    assert name == hand


def _spine_saved_datasets() -> list[SlayerDataset]:
    """The spine seed with ``orders.revenue`` and ``returns.refunds``, each ``sum(amount)``."""
    extra = {"orders": DatasetMetric(name="revenue", expression="sum(amount)"),
             "returns": DatasetMetric(name="refunds", expression="sum(amount)")}
    return [d.model_copy(update={"metrics": [*d.metrics, extra[d.name]]}) if d.name in extra else d
            for d in spine_datasets()]


SPINE_COMBINED = "coalesce(sum(orders.amount), 0) + coalesce(sum(returns.amount), 0)"
SPINE_KINDS: dict[str, str] = {
    "first_order": "sum(orders.amount)",
    "combined": SPINE_COMBINED,
    "transform": "cumsum(sum(orders.amount))",
    "second_order": f"sum({SPINE_COMBINED})",
    "nested": f"sum(sum({SPINE_COMBINED}))",
    "partitioned": "coalesce(sum(orders.amount, partition_by=[customers.region]), 0) + coalesce(sum(returns.amount), 0)",
    "windowed": "sum(orders.amount, window='60d')",
    "shifted": "time_shift(sum(orders.amount), -1)",
    "saved_by_name": "coalesce(orders.revenue, 0) + coalesce(returns.refunds, 0)",
    "saved_written_out": SPINE_COMBINED,
}


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def spine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """Read-only, one per param per module."""
    async with checked(spine_engine(request.param, datasets=_spine_saved_datasets())) as eng:
        yield eng


def _per_group(metric: str, date_range: list[str], **extra: Any) -> SlayerQuery:
    return spine_query(metrics=[m(metric, "v")], date_range=date_range, dimensions=["customers.region"], **extra)


@MODULE_LOOP
@pytest.mark.parametrize("date_range", [FEB_MAR, MAR_JUN], ids=["feb-mar", "mar-jun"])
@pytest.mark.parametrize("kind", list(SPINE_KINDS))
async def test_a_second_order_spine_aggregation_has_its_operands_rows(
        spine: SlayerQueryEngine, kind: str, date_range: list[str]) -> None:
    operand = SPINE_KINDS[kind]
    alone = await attempt(spine, _per_group(operand, date_range))
    outer = await attempt(spine, _per_group(f"sum({operand})", date_range))
    assert alone.error is None, alone
    assert outer == alone


@MODULE_LOOP
@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["metric", "inside-aggregation"])
async def test_a_saved_spine_metric_and_its_formula_supply_the_same_rows(spine: SlayerQueryEngine, wrap: str) -> None:
    name = await attempt(spine, _per_group(wrap.format(SPINE_KINDS["saved_by_name"]), FEB_MAR))
    hand = await attempt(spine, _per_group(wrap.format(SPINE_KINDS["saved_written_out"]), FEB_MAR))
    assert hand.error is None, hand
    assert name == hand


# --------------------------------------------------------------------------- #
# A window and a shift nested inside a second-order source on the spine
# --------------------------------------------------------------------------- #
FULL_SHIFTED_WINDOW = "time_shift(sum(orders.amount, window='60d'), -1)"
#: A (region, month) constituent beside a customer one: neither is at the union grain, whose anchor is ``orders``.
EXTENDED_SHIFTED_WINDOW = (
    "coalesce(time_shift(sum(orders.amount, window='60d', partition_by=[customers.region]), -1), 0) + "
    "coalesce(count(order_items.id, partition_by=[orders.customer_id]), 0)")


@MODULE_LOOP
async def test_a_nested_window_and_shift_over_a_full_grain_supply(spine: SlayerQueryEngine) -> None:
    alone = await attempt(spine, _per_group(FULL_SHIFTED_WINDOW, MAR_JUN))
    outer = await attempt(spine, _per_group(f"sum({FULL_SHIFTED_WINDOW})", MAR_JUN))
    # N's January and February orders reach March through the window and the shift; S's value awaits DEV-2528
    assert [r for r in alone.rows if r[0] == "N"] == [
        ("N", "2025-03", 170.0), ("N", "2025-04", 70.0), ("N", "2025-05", None), ("N", "2025-06", None)]
    assert outer == alone


#: (customer, region, month) → the region's shifted 60-day window plus the customer's item count.
EXTENDED_VALUES = {(1.0, "N", "2025-01"): 3.0, (1.0, "N", "2025-02"): 103.0, (1.0, "N", "2025-03"): 173.0,
                   (2.0, "S", "2025-01"): 1.0, (2.0, "S", "2025-02"): 51.0, (2.0, "S", "2025-03"): 51.0}


@MODULE_LOOP
@pytest.mark.xfail(strict=True, reason="DEV-2527: a windowed aggregate partitioned coarser than the query grain "
                                       "sums wrong values on the spine, and fails on SQLite under time_shift")
async def test_a_nested_window_and_shift_over_an_extended_supply(spine: SlayerQueryEngine) -> None:
    def query(metric: str) -> SlayerQuery:
        return spine_query(metrics=[m(metric, "v")], date_range=JAN_MAR,
                           dimensions=["orders.customer_id", "customers.region"])

    alone = await attempt(spine, query(EXTENDED_SHIFTED_WINDOW))
    outer = await attempt(spine, query(f"sum({EXTENDED_SHIFTED_WINDOW})"))
    assert alone.error is None, alone
    assert alone.rows
    assert all(EXTENDED_VALUES[r[:3]] == r[3] for r in alone.rows), alone
    assert outer == alone


# --------------------------------------------------------------------------- #
# The supply's inputs reach every cells plan: the query's branches and a second-order operand's.
# Covered elsewhere for first-order metrics: test_dev2212_row_supply.py ::
# test_a_filter_on_a_computed_dimension_alias_restricts_the_supply, test_row_supply_cells_read_the_stage_variables,
# test_a_policy_hidden_dimension_row_does_not_exist, test_a_model_filtered_dimension_row_does_not_exist,
# test_producer_forms_supply_rows_alike[list_child / keyless].
# --------------------------------------------------------------------------- #
FORMS = {"operand": TWO_HOMES, "second-order": f"sum({TWO_HOMES})", "extended": f"sum({AB})"}


@pytest.fixture(params=list(FORMS))
def form(request: pytest.FixtureRequest) -> str:
    return request.param


def _dims(form: str, *dims: Any) -> list[Any]:
    """``dims``, with ``customers.segment`` for the extended form (its operand's union grain needs it)."""
    return [*dims, S] if form == "extended" else list(dims)


#: form → the rows by region of the Appendix B seed (the extended form also by segment).
BY_REGION = {
    "operand": [("EAST", 28), ("NORTH", 10), ("WEST", 1)],
    "second-order": [("EAST", 28), ("NORTH", 10), ("WEST", 1)],
    "extended": [("EAST", "corporate", 26), ("EAST", "retail", 28), ("NORTH", "retail", 13), ("WEST", "retail", 3)],
}
#: form → its rows under a field filter keeping EAST: every home restricted, so B counts EAST orders only.
EAST_ONLY = {"operand": [("EAST", 28)], "second-order": [("EAST", 28)],
             "extended": [("EAST", "corporate", 26), ("EAST", "retail", 27)]}


async def test_a_field_filter_through_a_dimension_alias_of_an_expression(backend: str, form: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=_dims(form, {"field": "upper(customers.region)", "alias": "region"}),
                         metrics=[v(FORMS[form])], filters=["region = 'EAST'"])
    assert table(resp, *resp.columns) == rows(*EAST_ONLY[form])


async def test_a_dimension_alias_sharing_a_saved_metrics_name_is_a_field(backend: str, form: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=_dims(form, {"field": R, "alias": "customer_count"}),
                         metrics=[v(FORMS[form])], filters=["customer_count = 'EAST'"])
    assert table(resp, *resp.columns) == rows(*EAST_ONLY[form])


async def test_a_conjunction_mixing_field_and_aggregate_conjuncts(backend: str, form: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=_dims(form, R), metrics=[v(FORMS[form])],
                         filters=["customers.region <> 'NORTH' and count(orders.order_id) > 1"])
    expected = [("EAST", "retail", 28)] if form == "extended" else [("EAST", 28)]
    assert table(resp, *resp.columns) == rows(*expected)


async def test_a_variable_bound_per_stage(backend: str, form: str) -> None:
    stage = SlayerQuery.model_validate({"name": "st", "dimensions": _dims(form, R), "metrics": [v(FORMS[form])],
                                        "filters": ["orders.status = '{s}'"], "variables": {"s": "completed"}})
    over = SlayerQuery.model_validate({"population": "st", "metrics": [{"metric": "sum(st.v)", "alias": "t"},
                                                                     {"metric": "count(st.*)", "alias": "c"}]})
    async with seed_engine(backend) as eng:
        direct = await eng.execute(stage)
        resp = await eng.execute([stage, over])
    # completed orders: O1 (C1) and O3 (C2), both EAST; returns restricted to their customers by association
    expected = {"operand": [("EAST", 27)], "second-order": [("EAST", 27)],
                "extended": [("EAST", "corporate", 26), ("EAST", "retail", 26)]}[form]
    assert table(direct, *direct.columns) == rows(*expected)
    assert table(resp, "t", "c") == rows((sum(r[-1] for r in expected), len(expected)))


#: Rows when C3 (WEST) does not exist: O4 lands in the NULL tuple.
WITHOUT_C3 = {
    "operand": [("EAST", 28), ("NORTH", 10), (None, 1)],
    "second-order": [("EAST", 28), ("NORTH", 10), (None, 1)],
}


@pytest.mark.parametrize("form_", list(WITHOUT_C3))
async def test_a_policy_hidden_row_does_not_exist_for_any_supply(backend: str, form_: str) -> None:
    async with seed_engine(backend) as eng, with_policy(eng, HIDE_C3) as hidden:
        resp = await run(hidden, dimensions=[R], metrics=[v(FORMS[form_])])
    assert table(resp, R, "v") == rows(*WITHOUT_C3[form_])


@pytest.mark.parametrize("form_", list(WITHOUT_C3))
async def test_a_model_filtered_row_does_not_exist_for_any_supply(backend: str, form_: str) -> None:
    datasets = seed_datasets(customers=customers_dataset(filters=["region <> 'WEST'"]))
    async with seed_engine(backend, datasets=datasets) as eng:
        resp = await run(eng, dimensions=[R], metrics=[v(FORMS[form_])])
    assert table(resp, R, "v") == rows(*WITHOUT_C3[form_])


@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["operand", "second-order"])
async def test_a_list_child_supplies_its_parents_tuples(wrap: str) -> None:
    async with seed_engine("duckdb", orphan=True, extra_statements=BASKETS_STATEMENTS,
                           datasets=seed_datasets(extra=(baskets_dataset(),))) as eng:
        resp = await run(eng, dimensions=[R], metrics=[
            v(wrap.format(f"coalesce(count(baskets.items.*), 0) + {ORD_N}"))])
    # B1 (C1, EAST) holds two items, B2 is an orphan; the orphan order O5 lands in the NULL tuple too
    assert table(resp, R, "v") == rows(("EAST", 5), ("WEST", 1), (None, 2))


@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["operand", "second-order"])
async def test_a_keyless_home_supplies_its_tuples(backend: str, wrap: str) -> None:
    async with seed_engine(backend, extra_tables=(NOTES,), datasets=seed_datasets(extra=(notes_dataset(),))) as eng:
        resp = await run(eng, dimensions=[R], metrics=[v(wrap.format(f"coalesce(sum(notes.amount), 0) + {ORD_N}"))])
    assert table(resp, R, "v") == rows(("EAST", 8), ("WEST", 7), (None, 7))


@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["operand", "second-order"])
async def test_an_extension_metric_supplies_the_rows_of_its_formula(backend: str, wrap: str) -> None:
    extensions = [{"dataset": "returns", "metrics": [{"name": "refunds", "expression": "sum(amount)"}]}]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R], extensions=extensions,
                         metrics=[v(wrap.format(f"coalesce(returns.refunds, 0) + {ORD_N}"))])
    assert table(resp, R, "v") == rows(*BY_REGION["operand"])


#: ``orders.ordered_ts`` (UTC): noon on ``ordered_at``, except O2 (C1, EAST) at 02:00 on 1 Feb, 31 Jan in New York.
TS_STATEMENTS = (
    "ALTER TABLE orders ADD COLUMN ordered_ts TIMESTAMP",
    "UPDATE orders SET ordered_ts = CASE order_id WHEN 'O2' THEN '2025-02-01 02:00:00' "
    "ELSE CAST(ordered_at AS VARCHAR) || ' 12:00:00' END",
)
TS_MONTH = [{"field": "orders.ordered_ts", "granularity": "month"}]


def _ts_datasets() -> list[SlayerDataset]:
    orders = orders_dataset()
    return seed_datasets(orders=orders.model_copy(update={"fields": [
        *orders.fields, DatasetField(name="ordered_ts", datatype=DataType.DATETIME, time_zone="UTC")]}))


#: (zone, form) → rows by region (and segment), month: O2 is February in UTC, January in New York.
ZONED = {
    (None, "operand"): [("EAST", "2025-01", 27), ("EAST", "2025-02", 26), ("NORTH", None, 10), ("WEST", "2025-02", 1)],
    ("America/New_York", "operand"): [("EAST", "2025-01", 28), ("NORTH", None, 10), ("WEST", "2025-02", 1)],
    (None, "extended"): [("EAST", "corporate", "2025-01", 26), ("EAST", "retail", "2025-01", 28),
                         ("EAST", "retail", "2025-02", 28), ("WEST", "retail", "2025-02", 3)],
    ("America/New_York", "extended"): [("EAST", "corporate", "2025-01", 26), ("EAST", "retail", "2025-01", 28),
                                       ("WEST", "retail", "2025-02", 3)],
}


@pytest.mark.parametrize("zone", [None, "America/New_York"], ids=["utc", "new-york"])
async def test_a_query_zone_reaches_every_cells_plan(backend: str, form: str, zone: Optional[str]) -> None:
    async with seed_engine(backend, datasets=_ts_datasets(), extra_statements=TS_STATEMENTS) as eng:
        resp = await run(eng, dimensions=_dims(form, R), time_dimensions=TS_MONTH, metrics=[v(FORMS[form])],
                         **({"time_zone": zone} if zone else {}))
    assert got(resp).rows == rows(*ZONED[(zone, "extended" if form == "extended" else "operand")])


# --------------------------------------------------------------------------- #
# One anchor rule for every grain: an operand grain's anchor is a query grouped by it's.
# --------------------------------------------------------------------------- #
B0 = f"coalesce({B}, 0)"


def _region_lc_datasets() -> list[SlayerDataset]:
    customers = customers_dataset()
    lc = DatasetField(name="region_lc", expression="lower(region)", datatype=DataType.STRING)
    return seed_datasets(customers=customers.model_copy(update={"fields": [*customers.fields, lc]}))


#: kind → (operand, the query's dimensions = its union grain, extra query fields, datasets).
ANCHOR_KINDS: dict[str, tuple[str, list[Any], dict[str, Any], Optional[list[SlayerDataset]]]] = {
    "expression_key": (f"coalesce(sum(returns.amount, partition_by=[upper(customers.region)]), 0) + {B0}",
                       ["upper(customers.region)", S], {}, None),
    "expression_key_alias": (f"coalesce(sum(returns.amount, partition_by=[rr]), 0) + {B0}",
                             [{"field": "upper(customers.region)", "alias": "rr"}, S], {}, None),
    "derived_column": (f"coalesce(sum(returns.amount, partition_by=[customers.region_lc]), 0) + {B0}",
                       ["customers.region_lc", S], {}, _region_lc_datasets()),
    "time_bucket": ("coalesce(sum(orders.amount, window='31d', partition_by=[]), 0) + "
                    "coalesce(sum(returns.amount, partition_by=[customers.region]), 0)",
                    [R], {"time_dimensions": MONTH}, None),
    "attached_value": (
        "coalesce(sum(returns.amount, partition_by=[sum(orders.amount, partition_by=[customers.region]) > 300]), 0)"
        f" + {B0}", ["sum(orders.amount, partition_by=[customers.region]) > 300", S], {}, None),
    "unproven_hop": (X, ["orders.status", R], {}, _keyless_datasets()),
}


@pytest.mark.parametrize("kind", list(ANCHOR_KINDS))
async def test_an_operand_grains_anchor_is_the_anchor_of_a_query_grouped_by_it(backend: str, kind: str) -> None:
    operand, dims, extra, datasets = ANCHOR_KINDS[kind]
    async with seed_engine(backend, **({"datasets": datasets} if datasets else {})) as eng:
        alone = await attempt(eng, {"dimensions": dims, **extra, "metrics": [v(operand)]})
        outer = await attempt(eng, {"dimensions": dims, **extra, "metrics": [v(f"sum({operand})")]})
    assert alone.error is None, alone
    assert outer == alone


#: ``accounts`` (customer_id PK, tier), which ``orders`` and ``returns`` both join many-to-one.
ACCOUNTS = TableSpec(name="accounts", columns=[("customer_id", "TEXT"), ("tier", "TEXT")],
                     rows=[("C1", "gold"), ("C2", "gold"), ("C3", "silver"), ("C4", "silver")])


def _two_fact_datasets() -> list[SlayerDataset]:
    to_accounts = DatasetRelationship(to="accounts", from_columns=["customer_id"], to_columns=["customer_id"])
    accounts = SlayerDataset(name="accounts", source="accounts", data_source=DS, fields=[
        DatasetField(name="customer_id", datatype=DataType.STRING),
        DatasetField(name="tier", datatype=DataType.STRING)], primary_key=['customer_id'])
    return [d.model_copy(update={"relationships": [*d.relationships, to_accounts]}) if d.name in ("orders", "returns")
            else d for d in seed_datasets(extra=(accounts,))]


@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["operand", "second-order"])
async def test_an_operand_grain_with_an_ambiguous_anchor_is_refused(backend: str, wrap: str) -> None:
    operand = ("coalesce(sum(orders.amount, partition_by=[customers.region]), 0) + "
               "coalesce(sum(returns.amount, partition_by=[accounts.tier]), 0)")
    query = SlayerQuery.model_validate({"dimensions": [R, "accounts.tier"], "metrics": [v(wrap.format(operand))]})
    async with seed_engine(backend, extra_tables=(ACCOUNTS,), datasets=_two_fact_datasets()) as eng:
        with pytest.raises(PopulationInferenceError):
            await eng.execute(query)


async def test_a_filter_ambiguous_from_the_provisional_host_reads_from_the_final_host(backend: str) -> None:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, home_routing.TABLES),
                                  datasets=home_routing.DATASETS) as (eng, _):
        resp = await run(eng, dimensions=["regions.name"], metrics=["orders.total_revenue"],
                         filters=["orders.amount > 60"])
        with pytest.raises(UnresolvableDimensionRelationshipError):
            await run(eng, population="regions", dimensions=["regions.name"], metrics=["orders.total_revenue"],
                      filters=["orders.amount > 60"])
    assert table(resp, "regions.name", "orders.total_revenue") == rows(("North", 100), ("South", 300))


# --------------------------------------------------------------------------- #
# A nested operand keeps its finer restriction when read on a coarser grain (decision 16).
# --------------------------------------------------------------------------- #
#: Customer-grain returns beside region-grain visits: the operand's cells are C1, C3 and C4, all retail.
G = ("coalesce(sum(returns.amount, partition_by=[customers.customer_id]), 0) + "
     "coalesce(count(visits.visit_id, partition_by=[customers.region]), 0)")


async def test_an_operand_read_on_a_coarser_grain_keeps_its_finer_restriction(backend: str) -> None:
    async with seed_engine(backend) as eng:
        cells = await run(eng, dimensions=[CID, R], metrics=[v(G)])
        single = await run(eng, dimensions=[S], metrics=[v(f"sum({G})")])
        nested = await run(eng, dimensions=[S], metrics=[v(f"sum(sum({G}, partition_by=[customers.segment]))")])
    assert table(cells, CID, R, "v") == rows(("C1", "EAST", 25), ("C3", "WEST", 1), ("C4", "NORTH", 12))
    # C2, the only corporate customer, is no operand cell: dropping the customer restriction would add it
    assert table(single, S, "v") == rows(("retail", 38))
    assert table(nested, S, "v") == rows(("retail", 38))


# --------------------------------------------------------------------------- #
# A stored inferred stage over a query-backed dataset plans its rows after the splice (decision 15).
# --------------------------------------------------------------------------- #
async def test_a_stored_inferred_stage_over_a_query_backed_dataset(backend: str) -> None:
    by_customer = SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.customer_id"], "metrics": [{"metric": "sum(orders.amount)",
                                                                                   "alias": "rev"}]})
    stage = SlayerQuery.model_validate({"name": "per_customer", "dimensions": ["ob.customer_id"], "metrics": [
        {"metric": "sum(ob.rev)", "alias": "o"}, {"metric": "sum(sum(ob.rev, partition_by=[ob.customer_id]))",
                                                  "alias": "s"}]})
    over = SlayerQuery.model_validate({"population": "per_customer", "metrics": [
        {"metric": "sum(per_customer.o)", "alias": "t"}, {"metric": "sum(per_customer.s)", "alias": "u"},
        {"metric": "count(per_customer.*)", "alias": "c"}]})
    async with seed_engine(backend) as eng:
        await eng.create_dataset_from_query(query=by_customer, name="ob")
        direct = await eng.execute([stage, over])
        await eng.create_dataset_from_query(query=stage, name="per_customer")
        saved = await eng.execute(over)
    assert table(saved, "t", "u", "c") == table(direct, "t", "u", "c") == rows((650, 650, 3))


# --------------------------------------------------------------------------- #
# The memory resolver roots a rootless query at its dimension anchor, else the first dataset it names.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("query", "root"), [
    ({"dimensions": [R], "metrics": ["orders.total_revenue"]}, "customers"),
    ({"dimensions": ["orders.status"], "metrics": ["customers.customer_count"]}, "orders"),
    ({"metrics": ["orders.total_revenue"]}, "orders"),
    ({"metrics": ["tickets.ticket_count", "orders.total_revenue"]}, "tickets"),
    ({"metrics": ["orders.total_revenue", "tickets.ticket_count"]}, "orders"),
], ids=["dimensions", "associated-dimensions", "one-dataset", "two-datasets-tickets-first", "two-datasets-orders-first"])
async def test_the_resolver_roots_a_rootless_query(query: dict[str, Any], root: str) -> None:
    async with seed_engine("duckdb") as eng:
        found = await extract_entities_from_query(SlayerQuery.model_validate(query), storage=eng.storage)
    assert found.canonical_forms[0] == f"{DS}.{root}"


async def test_a_grain_reading_no_dataset_anchors_at_the_provisional_host(backend: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[{"field": "'all'", "alias": "k"}],
                         metrics=[v("sum(orders.amount, partition_by=[])")])
    # Only the row set: a dimension reading no dataset is not yet grouped (repeated rows await DEV-2529)
    assert set(table(resp, "k", "v")) == {("all", 650)}


async def test_a_dataset_named_only_in_an_aggregate_filter_hosts_the_query(backend: str) -> None:
    metric = v("sum(1) FILTER (WHERE orders.status = 'completed')")
    async with seed_engine(backend) as eng:
        inferred = await attempt(eng, {"metrics": [metric]})
        named = await attempt(eng, {"metrics": [metric], "population": "orders"})
    assert inferred.rows == named.rows == [(2.0,)]
