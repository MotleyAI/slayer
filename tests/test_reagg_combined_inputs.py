"""Every input of an aggregation over attached values is read constituent-wise (spec: queries/semantics).

City seed of ``test_transform_operand_grain``: city totals A 35, B 70 (North), C 50, D 60 (South); region totals
North 105, South 110; ``rank`` of the region totals, descending: South 1, North 2. The named seed renames the cities
Oslo, Bergen, Rome, Verona (name lengths 4, 6, 4, 6). Cross-dataset cases run on the Appendix B seed of
``_dev2212_fixtures``.
"""

from __future__ import annotations

import contextlib
import math
from collections.abc import AsyncGenerator, Iterator
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.errors import AssociationError, ParameterGrainError
from slayer.core.keys import KeyPath, AggregateKey, FieldKey, Grain, anchor_token, Phase
from slayer.core.models import Aggregation, AggregationParam, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.compile import stages
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.planned import PlannedQuery, slots_in_phase
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2212_fixtures import BACKENDS, kinds, rows, run, seed_engine, table
from tests._engine_helpers import seeded_exec_engine
from tests.test_transform_operand_grain import (
    AT_RC,
    AT_RCM,
    AT_RM,
    BARE,
    BY_REGION,
    CITY_ORDERS,
    MONTH,
    RM,
    TD,
    X_AT_RS,
    X_BARE,
    X_BY_REGION,
    C,
    R,
    _assert_cells,
    _by,
    _mt,
    _region_months,
    city_dataset,
)

# A combined parameter hangs or recurses without end before the fix.
pytestmark = pytest.mark.timeout(30)

X, REG = AT_RC, BY_REGION
RK = f"rank({REG}, direction='desc')"
RK_X = f"rank({X}, direction='desc')"
#: ``orders.id`` is a field the operand grain does not determine. Per city 38, 77, 55, 73: ranks B 1, D 2, C 3, A 4.
OPAQUE = f"rank(sum(orders.amount + orders.id, partition_by=[{R}, {C}]), direction='desc')"
OPAQUE_BY_REGION = f"rank(sum(orders.amount + orders.id, partition_by={R}), direction='desc')"

CITY_NAMES = {"A": "Oslo", "B": "Bergen", "C": "Rome", "D": "Verona"}
NAMED_ORDERS = TableSpec(
    name="orders", columns=CITY_ORDERS.columns,
    rows=[(*row[:3], CITY_NAMES[row[3]], *row[4:]) for row in CITY_ORDERS.rows],
)
WSUM = Aggregation(name="wsum", expression="SUM({value} * {weight})",
                   params=[AggregationParam(name="weight", sql="amount")])

REGION_KEY = FieldKey(path=(), leaf="region")
AMOUNT_KEY = FieldKey(path=(), leaf="amount")
P2 = ("customers.region", "tickets.priority")


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def orders_dataset() -> SlayerDataset:
    dataset = city_dataset()
    dataset.aggregations.append(WSUM)
    return dataset


@contextlib.asynccontextmanager
async def orders_engine(backend: str, *, named: bool = False) -> AsyncGenerator[SlayerQueryEngine]:
    table_spec = NAMED_ORDERS if named else CITY_ORDERS
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, [table_spec]),
                                  datasets=[orders_dataset()]) as (eng, _):
        yield eng


async def _orders(backend: str, keys: tuple[Any, ...], *metrics: dict, named: bool = False,
                  **kw: Any) -> SlayerResponse:
    dims = [k for k in keys if k != MONTH]
    if MONTH in keys:
        kw["time_dimensions"] = TD
    async with orders_engine(backend, named=named) as eng:
        return await run(eng, population="orders", dimensions=dims, metrics=list(metrics), **kw)


async def _scalar(backend: str, metric: str, *, named: bool = False) -> Any:
    (row,) = (await _orders(backend, (), _mt(metric), named=named)).data
    return row["m"]


async def _cells(backend: str, keys: tuple[str, ...], metric: str) -> dict:
    return _by(await _orders(backend, keys, _mt(metric)), keys)


def _wavg(weight: str, source: str = X) -> str:
    return f"weighted_avg({source}, weight={weight})"


def _regions(north: Any, south: Any) -> dict:
    return {"North": north, "South": south}


def _plan(metric: str, dimensions: tuple[Any, ...] = ()) -> PlannedQuery:
    query = SlayerQuery.model_validate({"population": "orders", "dimensions": list(dimensions),
                                        "metrics": [_mt(metric)]})
    return plan_query(query=query, bundle=ResolvedSourceBundle(
        dialect="duckdb", population=orders_dataset(), referenced_datasets=[]))


def _producers(plan: PlannedQuery) -> Iterator[PlannedQuery]:
    """Every producer plan attached under ``plan``, once per attach."""
    for attach in plan.regroup_attach_plans:
        yield attach.producer_plan
        yield from _producers(attach.producer_plan)


def _computes_region_total(plan: PlannedQuery) -> bool:
    """``sum(amount)`` per region: grained by region, or ungrained in a producer grouped by region."""
    by_region = [slot.key for slot in slots_in_phase(plan.slots, phase=Phase.ROW)] == [REGION_KEY]
    return any(
        isinstance(key, AggregateKey) and key.agg == "sum" and key.source == AMOUNT_KEY
        and (key.partition_keys == Grain.of([REGION_KEY]) or (key.partition_keys is None and by_region))
        for key in (slot.key for slot in slots_in_phase(plan.slots, phase=Phase.AGGREGATE))
    )


def _assert_no_row_column(resp: SlayerResponse, field: str) -> None:
    """``field`` is read only inside an aggregate, never as a column of a relation."""
    assert resp.sql is not None
    refs = [col for col in sqlglot.parse_one(resp.sql).find_all(exp.Column) if col.name == field]
    assert refs, resp.sql
    assert all(col.find_ancestor(exp.AggFunc) is not None for col in refs), resp.sql


# --------------------------------------------------------------------------- #
# A parameter combining attached values
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("weight", "expected"), [
    (f"{REG} * {X}", 1314125 / 23125),
    (f"{RK} + 0", 320 / 6),
    (f"{RK} * {X}", 18350 / 320),
], ids=["two-aggregates", "transform-and-literal", "transform-and-aggregate"])
async def test_a_combined_parameter_without_dimensions(backend: str, weight: str, expected: float) -> None:
    assert await _scalar(backend, _wavg(weight)) == pytest.approx(expected)


async def test_a_transform_plus_zero_equals_the_transform(backend: str) -> None:
    assert await _scalar(backend, _wavg(f"{RK} + 0")) == pytest.approx(await _scalar(backend, _wavg(RK)))


async def test_a_combined_parameter_by_region(backend: str) -> None:
    _assert_cells(await _cells(backend, (R,), _wavg(f"{REG} * {X}")), _regions(6125 / 105, 6100 / 110))


# --------------------------------------------------------------------------- #
# An ungrained aggregate inside a combination
# --------------------------------------------------------------------------- #
async def test_an_ungrained_aggregate_plus_zero_equals_it_alone(backend: str) -> None:
    combined = await _scalar(backend, _wavg(f"{BARE} + 0"))
    assert combined == pytest.approx(53.75)
    assert combined == pytest.approx(await _scalar(backend, _wavg(BARE)))


async def test_an_ungrained_aggregate_times_a_grained_one(backend: str) -> None:
    assert await _scalar(backend, _wavg(f"{BARE} * {X}")) == pytest.approx(12225 / 215)


SHARED_UNGRAINED = _wavg(f"{BARE} * {X}", source=f"{X} / {BARE}")
REPEATED_UNGRAINED = _wavg(f"{BARE} * {X} + {BARE}")
REPEATED_GRAINED = _wavg(f"{REG} * {X} + {REG}")


async def test_an_ungrained_aggregate_in_the_source_and_in_a_combined_parameter(backend: str) -> None:
    # typed at [region]: the region total
    _assert_cells(await _cells(backend, (R,), SHARED_UNGRAINED), _regions(6125 / 105 ** 2, 6100 / 110 ** 2))


async def test_an_ungrained_aggregate_twice_in_one_parameter(backend: str) -> None:
    _assert_cells(await _cells(backend, (R,), REPEATED_UNGRAINED), _regions(6230 / 107, 6210 / 112))


async def test_a_grained_aggregate_twice_in_one_parameter(backend: str) -> None:
    assert await _scalar(backend, REPEATED_GRAINED) == pytest.approx(1337250 / 23555)


@pytest.mark.parametrize(("metric", "dimensions"), [
    (SHARED_UNGRAINED, (R,)), (REPEATED_UNGRAINED, (R,)), (REPEATED_GRAINED, ()),
    (_wavg(f"{REG} * {X}", source=f"{X} / {REG}"), ()),
], ids=["ungrained-shared", "ungrained-repeated", "grained-repeated", "grained-shared"])
def test_a_repeated_constituent_is_carried_once(metric: str, dimensions: tuple[str, ...]) -> None:
    carrying = [p for p in _producers(_plan(metric, dimensions)) if _computes_region_total(p)]
    assert len(carrying) == 1


# --------------------------------------------------------------------------- #
# An attached value beside a row-level field
# --------------------------------------------------------------------------- #
async def test_an_aggregate_times_a_field_of_varying_value(backend: str) -> None:
    # 560 * 215 / 2150; 23125 / 430 without the name lengths
    assert await _scalar(backend, _wavg(f"{REG} * length({C})"), named=True) == pytest.approx(56.0)


@pytest.mark.parametrize("metric", [
    _wavg(f"{X} + 0", source=REG),
    _wavg(f"{REG} * sum(orders.amount, partition_by=[{R}, orders.status])"),
    _wavg(f"{REG} * orders.id"),
], ids=["finer-aggregate", "one-undetermined-aggregate", "undetermined-field"])
async def test_a_combination_the_operand_grain_does_not_determine_is_refused(backend: str, metric: str) -> None:
    metrics = [_mt(metric)]
    async with orders_engine(backend) as eng:
        with pytest.raises(ParameterGrainError):
            await run(eng, population="orders", dimensions=[], metrics=metrics)


async def test_the_refusal_is_the_single_parameters(backend: str) -> None:
    async with orders_engine(backend) as eng:
        errors = []
        for weight in (X, f"{X} + 0"):
            metrics = [_mt(_wavg(weight, source=REG))]
            with pytest.raises(ParameterGrainError) as ei:
                await run(eng, population="orders", dimensions=[], metrics=metrics)
            errors.append(str(ei.value))
    assert errors[0] == errors[1]


# --------------------------------------------------------------------------- #
# Every parameterised aggregation
# --------------------------------------------------------------------------- #
CITY_TOTALS = (35.0, 70.0, 50.0, 60.0)
OTHER = tuple(reg * x for reg, x in zip((105.0, 105.0, 110.0, 110.0), CITY_TOTALS, strict=True))


def _covar(xs: tuple[float, ...], ys: tuple[float, ...], *, ddof: int) -> float:
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / (len(xs) - ddof)


@pytest.mark.parametrize(("agg", "expected"), [
    ("corr", _covar(CITY_TOTALS, OTHER, ddof=0) / math.sqrt(
        _covar(CITY_TOTALS, CITY_TOTALS, ddof=0) * _covar(OTHER, OTHER, ddof=0))),
    ("covar_samp", _covar(CITY_TOTALS, OTHER, ddof=1)),
    ("covar_pop", _covar(CITY_TOTALS, OTHER, ddof=0)),
])
async def test_a_combined_other_parameter(backend: str, agg: str, expected: float) -> None:
    assert await _scalar(backend, f"{agg}({X}, other={REG} * {X})") == pytest.approx(expected)


async def test_a_model_defined_aggregation_with_a_combined_parameter(backend: str) -> None:
    metric = f"wsum({X}, weight={REG} * {X})"
    assert await _scalar(backend, metric) == pytest.approx(1314125)
    _assert_cells(await _cells(backend, (R,), metric), _regions(643125, 671000))


# --------------------------------------------------------------------------- #
# Windows, time-ordered transforms, joined homes
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("weight", "expected"), [
    # the region total weights a region's cells equally
    (REG, _region_months(20, 26.25, 35, 110 / 3)),
    (X, _region_months(70 / 3, 6125 / 210, 3700 / 110, 6100 / 170)),
], ids=["coarser", "city-total"])
async def test_a_combined_parameter_on_a_windowed_aggregation(backend: str, weight: str, expected: dict) -> None:
    for spelling in (weight, f"{weight} + 0"):
        metric = f"weighted_avg({AT_RCM}, weight={spelling}, window='2m')"
        _assert_cells(await _cells(backend, RM, metric), expected)


@pytest.mark.parametrize(("weight", "expected"), [
    # running region totals weight a (region, month) cell's cities equally
    (f"cumsum({AT_RM})", _region_months(20, 32.5, 35, 40)),
    # running city totals: A 10, 35; B 30, 70; C 50; D 20, 60
    (f"cumsum({AT_RCM})", _region_months(25, 35, 2900 / 70, 40)),
], ids=["region-month", "city-month"])
async def test_a_time_ordered_transform_in_a_combined_parameter(backend: str, weight: str, expected: dict) -> None:
    for spelling in (weight, f"{weight} + 0"):
        _assert_cells(await _cells(backend, RM, _wavg(spelling, source=AT_RCM)), expected)


async def _cross(backend: str, weight: str) -> Any:
    async with seed_engine(backend) as eng:
        (row,) = (await run(eng, population="customers", dimensions=[],
                            metrics=[_mt(_wavg(weight, source=X_AT_RS))])).data
    return row["m"]


async def test_a_combined_parameter_over_a_joined_dataset(backend: str) -> None:
    # cells (EAST, retail) 300, (EAST, corporate) 50, (WEST, retail) 300; regions EAST 350, WEST 300; total 650
    assert await _cross(backend, f"{X_BARE} + 0") == pytest.approx(650 / 3)
    assert await _cross(backend, f"{X_BARE} + 0") == pytest.approx(await _cross(backend, X_BARE))
    assert await _cross(backend, f"{X_BY_REGION} * {X_AT_RS}") == pytest.approx(59375000 / 212500)


# --------------------------------------------------------------------------- #
# A re-aggregation compiled at its reduced home
# --------------------------------------------------------------------------- #
#: Homed on orders in customers × tickets; one cell per region, so the weight shows as a NULL: WEST has one order.
AT_HOME = "weighted_avg(sum(orders.amount), weight=count(orders.*) - 1)"


@pytest.fixture
def reduced_homes(monkeypatch: pytest.MonkeyPatch) -> list[Optional[KeyPath]]:
    """The home each weighted re-aggregation was dispatched to."""
    seen: list[Optional[KeyPath]] = []
    original = stages._reduced_home

    def spy(root: AggregateKey, **kw: Any) -> Optional[KeyPath]:
        home = original(root, **kw)
        if root.agg == "weighted_avg":
            seen.append(home)
        return home

    monkeypatch.setattr(stages, "_reduced_home", spy)
    return seen


@pytest.mark.parametrize("mode", [None, "associate"])
async def test_a_combined_parameter_at_the_reduced_home(backend: str, mode: Optional[str],
                                                        reduced_homes: list) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=list(P2), metrics=[_mt(AT_HOME, "v")], to_many_handling=mode)
    assert table(resp, *P2, "v") == rows(*((region, priority, value) for region, value in
                                           {"EAST": 350.0, "WEST": None}.items() for priority in ("high", "low")))
    assert (anchor_token("orders"),) in reduced_homes
    assert [(u.dataset, u.population) for u in kinds(resp, "unrelated_dataset")] == [("orders", "customers × tickets")]


async def test_a_combined_parameter_at_the_reduced_home_in_error_mode(backend: str, reduced_homes: list) -> None:
    dimensions, metrics = list(P2), [_mt(AT_HOME, "v")]
    async with seed_engine(backend) as eng:
        with pytest.raises(AssociationError) as ei:
            await run(eng, dimensions=dimensions, metrics=metrics, to_many_handling="error")
    assert "unattributable dimension(s)" in str(ei.value)
    assert "priority" in str(ei.value)
    assert (anchor_token("orders"),) in reduced_homes


async def test_a_parameter_homed_on_another_dataset_at_the_reduced_home(backend: str, reduced_homes: list) -> None:
    # WEST has no returns: a NULL weight
    metric = _mt("weighted_avg(sum(orders.amount), weight=sum(returns.amount))", "v")
    async with seed_engine(backend) as eng:
        by_region = await run(eng, dimensions=[P2[0]], metrics=[metric])
        reduced_homes.clear()
        resp = await run(eng, dimensions=list(P2), metrics=[metric])
    per_region = {region: value for region, value in table(by_region, P2[0], "v")}
    assert {region: per_region[region] for region in ("EAST", "WEST")} == {"EAST": 350.0, "WEST": None}
    got = table(resp, *P2, "v")
    assert {(region, priority) for region, priority, _ in got} >= {
        (region, priority) for region in ("EAST", "WEST") for priority in ("high", "low")}
    assert all(value == per_region.get(region) for region, _, value in got), got
    # customers joins both homes; it is spelled () when it hosts the stage
    assert {home for home in reduced_homes if home is not None} <= {(), (anchor_token("customers"),)}
    assert any(home is not None for home in reduced_homes)
    assert [u.dataset for u in kinds(resp, "unrelated_dataset")] == ["customers"]


# --------------------------------------------------------------------------- #
# Nested re-aggregations
# --------------------------------------------------------------------------- #
INNER = f"weighted_avg({X}, weight={REG} * {X}, partition_by={R})"


@pytest.mark.parametrize(("metric", "expected"), [
    (_wavg(f"sum({X}, partition_by={R}) * 2"), 23125 / 430),
    (_wavg(f"sum({X}, partition_by={R}) * {X}"), 1314125 / 23125),
    (f"max({INNER})", 6125 / 105),
    (f"sum({INNER})", 6125 / 105 + 6100 / 110),
    # the region total is in the inner parameter and beside the inner aggregation
    (f"max({INNER} + {REG})", 6100 / 110 + 110),
], ids=["reagg-times-literal", "reagg-times-aggregate", "max-of-inner", "sum-of-inner", "repeated-constituent"])
async def test_nested_reaggregations(backend: str, metric: str, expected: float) -> None:
    assert await _scalar(backend, metric) == pytest.approx(expected)


# --------------------------------------------------------------------------- #
# A combined ranking key and a combined outer key
# --------------------------------------------------------------------------- #
#: rank × total × name length: Oslo 560, Bergen 420, Rome 600, Verona 720; every two-factor key picks another city.
RANKING_KEY = f"{RK_X} * {X} * length({C})"


@pytest.mark.parametrize(("pick", "expected"), [("last", 60.0), ("first", 70.0)])
async def test_a_combined_ranking_key(backend: str, pick: str, expected: float) -> None:
    assert await _scalar(backend, f"{pick}({X}, {RANKING_KEY}, partition_by=[])", named=True) == expected


async def test_a_combined_outer_key(backend: str) -> None:
    # name length - 2 × the region's rank: Oslo 0, Bergen 2, Rome 2, Verona 4
    key = {"field": f"length({C}) - 2 * {RK}", "alias": "k"}
    resp = await _orders(backend, (key,), _mt(f"sum({X})"), named=True)
    assert _by(resp, ("k",)) == {0.0: 35.0, 2.0: 120.0, 4.0: 60.0}


# --------------------------------------------------------------------------- #
# A transform's interior is never judged nor carried
# --------------------------------------------------------------------------- #
async def test_an_opaque_transform_in_a_combined_parameter(backend: str) -> None:
    resp = await _orders(backend, (), _mt(_wavg(f"{OPAQUE} + 0")))
    assert resp.data[0]["m"] == pytest.approx(480 / 10)
    _assert_no_row_column(resp, "id")


async def test_an_opaque_transform_in_a_combined_ranking_key(backend: str) -> None:
    resp = await _orders(backend, (), _mt(f"last({X}, {OPAQUE} + length({C}), partition_by=[])"))
    assert resp.data[0]["m"] == 35.0
    _assert_no_row_column(resp, "id")


async def test_an_opaque_transform_in_a_combined_outer_key(backend: str) -> None:
    # per region 115 and 128: South ranks 1
    key = {"field": f"{OPAQUE_BY_REGION} + length({R})", "alias": "k"}
    resp = await _orders(backend, (key,), _mt(f"max({X})"))
    assert _by(resp, ("k",)) == {7.0: 70.0, 6.0: 60.0}
    _assert_no_row_column(resp, "id")


@pytest.mark.parametrize(("metric", "dimensions"), [
    (_wavg(f"{OPAQUE} + 0"), ()),
    (f"last({X}, {OPAQUE} + length({C}), partition_by=[])", ()),
    (f"max({X})", ({"field": f"{OPAQUE_BY_REGION} + length({R})", "alias": "k"},)),
], ids=["parameter", "ranking-key", "outer-key"])
def test_an_interior_field_is_no_slot_of_any_producer(metric: str, dimensions: tuple[Any, ...]) -> None:
    plan = _plan(metric, dimensions)
    slots = [slot.key for p in (plan, *_producers(plan)) for slot in slots_in_phase(p.slots, phase=Phase.ROW)]
    assert FieldKey(path=(), leaf="id") not in slots


# --------------------------------------------------------------------------- #
# A row-level source keeps its values
# --------------------------------------------------------------------------- #
async def test_a_combined_parameter_on_a_row_level_source(backend: str) -> None:
    assert await _scalar(backend, _wavg(f"{REG} * {X}", source="orders.amount")) == pytest.approx(1314125 / 40750)
