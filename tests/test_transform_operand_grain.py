"""An aggregate with no ``partition_by=`` has the query grain wherever it stands (spec: queries/transforms).

City seed, one dataset ``orders``: North/A 10 (Jan) and 25 (Feb), North/B 30 and 40, South/C 50 (Jan),
South/D 20 and 40 (2025). City totals A 35, B 70, C 50, D 60; region totals North 105, South 110.
Cross-dataset cases run on the Appendix B seed of ``_dev2212_fixtures``, and on the three-dataset seed
(``customers`` ← ``orders`` ← ``items``) at the end of the module.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable
from typing import Any, Optional

import pytest
import pytest_asyncio
from pydantic import ValidationError

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import (
    AggregationFilterError,
    AssociationError,
    ComputedDimensionError,
    ParameterGrainError,
    PartitionKeyError,
    ReaggregationError,
    SlayerError,
)
from slayer.core.keys import (
    NON_IDENTITY_KEY_FIELDS,
    AggregateKey,
    ArithmeticKey,
    FieldKey,
    Grain,
    TransformKey,
    ValueKey,
    effective_root_grain,
    reroot_value_key,
    substitute_value_keys,
    transform_operand_grain,
    walk_value_keys,
)
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    SlayerDataset,
)
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.core.refs import key_display
from slayer.engine.compile.stages import _strip_redundant_partitions, _substitute_prebound
from slayer.engine.elaborate import elaborate_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.elaborated import ElaboratedStage
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev1832_fixtures import TimeDimension, TimeGranularity, monthly_q
from tests._dev1832_fixtures import make_exec_engine as make_monthly_engine
from tests._dev1832_fixtures import month_td as monthly_month_td
from tests._dev2212_fixtures import BACKENDS, DS, kinds, run, seed_engine, warned_metrics
from tests._engine_helpers import seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked
from tests.test_dev2419_windowed_supply import CAT_KEYS, CAT_ORDER_MONTH
from tests.test_dev2419_windowed_supply import _cells as windowed_cells
from tests.test_dev2419_windowed_supply import _engine as windowed_engine
from tests.test_dev2419_windowed_supply import _run as run_windowed

R, C, MONTH = "orders.region", "orders.city", "orders.ordered_at"
CR, CS = "customers.region", "customers.segment"
RC, RM, RCM = (R, C), (R, MONTH), (R, C, MONTH)
TD = [{"field": MONTH, "granularity": "month"}]
JAN, FEB = "2025-01", "2025-02"

A = "orders.amount"
BARE = f"sum({A})"
BY_REGION = f"sum({A}, partition_by={R})"
AT_RC = f"sum({A}, partition_by=[{R}, {C}])"
AT_RM = f"sum({A}, partition_by=[{R}, {MONTH}])"
AT_RCM = f"sum({A}, partition_by=[{R}, {C}, {MONTH}])"
WIN = f"sum({A}, window='2m')"
WIN_AT_RM = f"sum({A}, window='2m', partition_by=[{R}, {MONTH}])"
SHARE = f"{BARE} / {BY_REGION}"

X_BARE = "sum(orders.amount)"
X_BY_REGION = f"sum(orders.amount, partition_by={CR})"
X_AT_RS = f"sum(orders.amount, partition_by=[{CR}, {CS}])"
X_AT_RM = f"sum(orders.amount, partition_by=[{CR}, {MONTH}])"

Template = Callable[[str], str]

CITY_ORDERS = TableSpec(
    name="orders",
    columns=[("id", "INT"), ("customer_id", "INT"), ("region", "TEXT"), ("city", "TEXT"), ("status", "TEXT"),
             ("amount", "DOUBLE"), ("ordered_at", "DATE")],
    rows=[(1, 1, "North", "A", "ok", 10.0, "2025-01-10"), (2, 1, "North", "A", "new", 25.0, "2025-02-10"),
          (3, 2, "North", "B", "ok", 30.0, "2025-01-11"), (4, 2, "North", "B", "new", 40.0, "2025-02-11"),
          (5, 3, "South", "C", "ok", 50.0, "2025-01-12"), (6, 4, "South", "D", "ok", 20.0, "2025-01-13"),
          (7, 4, "South", "D", "new", 40.0, "2025-02-13")],
)


def city_dataset() -> SlayerDataset:
    def f(name: str, datatype: DataType, *, pk: bool = False) -> DatasetField:
        return DatasetField(name=name, datatype=datatype, primary_key=pk)

    return SlayerDataset(
        name="orders", sql_table="orders", data_source=DS,
        fields=[f("id", DataType.INTEGER, pk=True), f("customer_id", DataType.INTEGER), f("region", DataType.STRING),
                f("city", DataType.STRING), f("status", DataType.STRING), f("amount", DataType.FLOAT),
                f("ordered_at", DataType.DATE)],
        metrics=[DatasetMetric(name="share", expression="sum(amount) / sum(amount, partition_by=region)"),
                 DatasetMetric(name="share_at_city",
                               expression="sum(amount, partition_by=[region, city]) / sum(amount, partition_by=region)")],
    )


@pytest.fixture(scope="module", params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def seed(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """Read-only Appendix B engine, one per backend per module."""
    async with checked(seed_engine(backend)) as eng:
        yield eng


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def city(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """Read-only city engine, one per backend per module."""
    async with checked(city_engine(backend)) as eng:
        yield eng


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """Read-only three-dataset engine, one per backend per module."""
    async with checked(shop_engine(backend)) as eng:
        yield eng


@contextlib.asynccontextmanager
async def city_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, [CITY_ORDERS]),
                                  datasets=[city_dataset()]) as (eng, _):
        yield eng


def _mt(expr: str, alias: str = "m") -> dict[str, str]:
    return {"metric": expr, "alias": alias}


def _num(v: Any) -> Any:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v


def _by(resp: SlayerResponse, keys: tuple[str, ...], name: str = "m") -> dict:
    """``{key or key tuple: value}``; a time key reads as ``YYYY-MM``."""
    def cell(row: dict) -> Any:
        parts = tuple(None if row[k] is None else str(row[k])[:7] if k == MONTH else _num(row[k]) for k in keys)
        return parts[0] if len(parts) == 1 else parts
    out = {cell(r): _num(r[name]) for r in resp.data}
    assert len(out) == len(resp.data), resp.data
    return out


def _assert_cells(got: dict, expected: dict) -> None:
    assert set(got) == set(expected), (got, expected)
    for key, value in expected.items():
        assert got[key] == (None if value is None else pytest.approx(value, abs=1e-3)), (key, got[key], value)


async def _city(city: SlayerQueryEngine, keys: tuple[str, ...], *metrics: dict, **kw: Any) -> SlayerResponse:
    dims = [k for k in keys if k != MONTH]
    if MONTH in keys:
        kw["time_dimensions"] = TD
    return await run(city, population="orders", dimensions=dims, metrics=list(metrics), **kw)


async def _assert_spellings(city: SlayerQueryEngine, keys: tuple[str, ...], template: Template, *, explicit: str,
                            expected: dict, implicit: str = BARE) -> None:
    """``template`` over the ungrained aggregate reads ``expected``, as over its explicit-grain spelling."""
    written = _by(await _city(city, keys, _mt(template(explicit))), keys)
    _assert_cells(written, expected)
    _assert_cells(_by(await _city(city, keys, _mt(template(implicit))), keys), expected)


def _cities(a: Any, b: Any, c: Any, d: Any) -> dict:
    return {("North", "A"): a, ("North", "B"): b, ("South", "C"): c, ("South", "D"): d}


def _region_months(n_jan: Any, n_feb: Any, s_jan: Any, s_feb: Any) -> dict:
    return {("North", JAN): n_jan, ("North", FEB): n_feb, ("South", JAN): s_jan, ("South", FEB): s_feb}


def _city_months(*values: Any) -> dict:
    cells = [("North", "A", JAN), ("North", "A", FEB), ("North", "B", JAN), ("North", "B", FEB),
             ("South", "C", JAN), ("South", "D", JAN), ("South", "D", FEB)]
    return dict(zip(cells, values, strict=True))


# --------------------------------------------------------------------------- #
# A transform over a mixed operand evaluates at the query grain
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("template", "expected"), [
    (lambda n: f"rank({n} / {BY_REGION}, direction='desc')", _cities(4, 1, 3, 2)),
    (lambda n: f"dense_rank({n} / {BY_REGION}, direction='desc')", _cities(4, 1, 3, 2)),
    (lambda n: f"percent_rank({n} / {BY_REGION})", _cities(0, 1, 1 / 3, 2 / 3)),
    (lambda n: f"ntile({n} / {BY_REGION}, n=2)", _cities(1, 2, 1, 2)),
], ids=["rank", "dense_rank", "percent_rank", "ntile"])
async def test_the_rank_family_ranks_the_query_cells(
        city: SlayerQueryEngine, template: Template, expected: dict) -> None:
    await _assert_spellings(city, RC, template, explicit=AT_RC, expected=expected)


@MODULE_LOOP
async def test_the_rank_as_a_filter(city: SlayerQueryEngine) -> None:
    for share in (SHARE, f"{AT_RC} / {BY_REGION}"):
        resp = await _city(city, RC, _mt(BARE), filter=[f"rank({share}, direction='desc') = 1"])
        assert _by(resp, RC) == {("North", "B"): 70.0}


@MODULE_LOOP
async def test_the_rank_as_an_order_key(city: SlayerQueryEngine) -> None:
    for share in (SHARE, f"{AT_RC} / {BY_REGION}"):
        resp = await _city(city, RC, _mt(BARE),
                           order=[{"field": f"rank({share}, direction='desc')", "direction": "asc"}])
        assert [r[C] for r in resp.data] == ["B", "D", "C", "A"]


@MODULE_LOOP
@pytest.mark.parametrize(("template", "implicit", "explicit", "expected"), [
    (lambda n: f"rank({n} - {BY_REGION}, direction='desc')", BARE, AT_RC, _cities(4, 1, 3, 2)),
    (lambda n: f"rank({n}, direction='desc')", "orders.share", "orders.share_at_city", _cities(4, 1, 3, 2)),
    # counts 2, 2, 1, 2 over region totals 105 and 110
    (lambda n: f"rank({n} / {BY_REGION}, direction='desc')", "count(orders.*)",
     f"count(orders.*, partition_by=[{R}, {C}])", _cities(1, 1, 4, 3)),
    (lambda n: f"rank({n} / {BY_REGION} + sum({A}, partition_by=[]), direction='desc')", BARE, AT_RC,
     _cities(4, 1, 3, 2)),
], ids=["minus", "dataset-metric", "count", "three-way"])
async def test_other_spellings_of_the_mixed_operand(
        city: SlayerQueryEngine, template: Template, implicit: str, explicit: str,
                                                    expected: dict) -> None:
    await _assert_spellings(city, RC, template, implicit=implicit, explicit=explicit, expected=expected)


@MODULE_LOOP
@pytest.mark.parametrize(("template", "expected"), [
    (lambda n: f"rank({n} / {BY_REGION}, direction='desc')", _city_months(7, 5, 4, 2, 1, 6, 3)),
    (lambda n: f"rank({n} / {BY_REGION}, partition_by={R}, direction='desc')", _city_months(4, 3, 2, 1, 1, 3, 2)),
], ids=["all-cells", "within-region"])
async def test_a_month_bucket_joins_the_query_grain(
        city: SlayerQueryEngine, template: Template, expected: dict) -> None:
    await _assert_spellings(city, RCM, template, explicit=AT_RCM, expected=expected)


@MODULE_LOOP
@pytest.mark.parametrize(("template", "expected"), [
    (lambda n: f"cumsum({n} / {BY_REGION})", _region_months(40 / 105, 1, 70 / 110, 1)),
    (lambda n: f"lag({n} / {BY_REGION})", _region_months(None, 40 / 105, None, 70 / 110)),
    (lambda n: f"lead({n} / {BY_REGION})", _region_months(65 / 105, None, 40 / 110, None)),
    (lambda n: f"consecutive_periods({n} / {BY_REGION} > 0.5)", _region_months(0, 1, 1, 0)),
], ids=["cumsum", "lag", "lead", "consecutive_periods"])
async def test_time_ordered_transforms_over_a_mixed_operand(
        city: SlayerQueryEngine, template: Template, expected: dict) -> None:
    await _assert_spellings(city, RM, template, explicit=AT_RM, expected=expected)


@MODULE_LOOP
@pytest.mark.parametrize(("template", "expected"), [
    # running totals 40, 105, 70, 110 over region totals 105 and 110
    (lambda n: f"rank(cumsum({n}) / {BY_REGION}, direction='desc')", _region_months(4, 1, 3, 1)),
    # share ranks 3, 2, 1, 4 accumulated per region
    (lambda n: f"cumsum(rank({n} / {BY_REGION}, direction='desc'))", _region_months(3, 5, 1, 5)),
], ids=["rank-of-cumsum", "cumsum-of-rank"])
async def test_nested_transforms_over_a_mixed_operand(
        city: SlayerQueryEngine, template: Template, expected: dict) -> None:
    await _assert_spellings(city, RM, template, explicit=AT_RM, expected=expected)


@MODULE_LOOP
@pytest.mark.parametrize(("template", "explicit", "expected"), [
    (lambda n: f"time_shift({n} / {BY_REGION}, -1)", AT_RM, _region_months(None, 40 / 105, None, 70 / 110)),
    (lambda n: f"change({n} / {BY_REGION})", AT_RM, _region_months(None, 25 / 105, None, -30 / 110)),
    (lambda n: f"change_pct({n} / {BY_REGION})", AT_RM, _region_months(None, 0.625, None, -3 / 7)),
    (lambda n: f"first({n} / {BY_REGION})", AT_RM, _region_months(40 / 105, 40 / 105, 70 / 110, 70 / 110)),
    (lambda n: f"last({n} / {BY_REGION})", AT_RM, _region_months(65 / 105, 65 / 105, 40 / 110, 40 / 110)),
    # cell totals 40, 65, 70, 40 over the grand total
    (lambda n: f"rank({n} / sum({A}, partition_by=[]), direction='desc')", AT_RM, _region_months(3, 2, 1, 3)),
], ids=["time_shift", "change", "change_pct", "first", "last", "scalar-denominator"])
async def test_shapes_that_already_work_keep_their_values(city: SlayerQueryEngine, template: Template, explicit: str,
                                                          expected: dict) -> None:
    await _assert_spellings(city, RM, template, explicit=explicit, expected=expected)


@MODULE_LOOP
async def test_a_top_level_windowed_numerator_keeps_its_values(city: SlayerQueryEngine) -> None:
    # 2-month totals 40, 105, 70, 110 over region totals 105 and 110
    await _assert_spellings(city, RM, lambda n: f"rank({n} / {BY_REGION}, direction='desc')", implicit=WIN,
                            explicit=WIN_AT_RM, expected=_region_months(4, 1, 3, 1))


@MODULE_LOOP
async def test_a_shifted_operand_with_a_dimension_leaf_keeps_its_values(city: SlayerQueryEngine) -> None:
    expr = f"time_shift({AT_RM} * iif({R} = 'North', 1, 2), -1)"
    _assert_cells(_by(await _city(city, RM, _mt(expr)), RM), _region_months(None, 40, None, 140))


@MODULE_LOOP
async def test_a_row_level_leaf_beside_a_coarser_aggregate(city: SlayerQueryEngine) -> None:
    expr = f"rank({BY_REGION} * iif({C} = 'A', 1, 2), direction='desc')"
    _assert_cells(_by(await _city(city, RC, _mt(expr)), RC), _cities(4, 3, 1, 1))


# --------------------------------------------------------------------------- #
# Nested layers: second-order aggregations, finer operands, windowed inners
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_second_order_aggregation_under_a_transform(city: SlayerQueryEngine) -> None:
    # the largest city total is 70 in North and 60 in South
    await _assert_spellings(city, RC, lambda n: f"rank(max({n}, partition_by={R}), direction='desc')",
                            explicit=AT_RC, expected=_cities(1, 1, 2, 2))


@MODULE_LOOP
async def test_a_cross_dataset_second_order_aggregation_under_a_transform(seed: SlayerQueryEngine) -> None:
    expected = {("EAST", "corporate"): 1.0, ("EAST", "retail"): 1.0, ("WEST", "retail"): 1.0, ("NORTH", "retail"): None}
    for inner in (X_AT_RS, X_BARE):
        resp = await run(seed, population="customers", dimensions=[CR, CS],
                         metrics=[_mt(f"rank(max({inner}, partition_by={CR}), direction='desc')")])
        assert _by(resp, (CR, CS)) == expected, inner


@MODULE_LOOP
async def test_a_finer_operand_with_a_windowed_inner_as_an_aggregation_source(city: SlayerQueryEngine) -> None:
    # 2-month region totals over city-month totals rank A-Feb 1, A-Jan 2, D-Jan 3, D-Feb 4, B-Feb 5, C-Jan 6, B-Jan 7
    await _assert_spellings(city, RM, lambda n: f"max(rank({n} / {AT_RCM}, direction='desc'))", implicit=WIN,
                            explicit=WIN_AT_RM, expected=_region_months(7, 5, 6, 4))


@MODULE_LOOP
async def test_a_finer_operand_with_a_windowed_inner_under_last(city: SlayerQueryEngine) -> None:
    # each city's last ratio: A 105/25, B 105/40, C 70/50, D 110/40
    await _assert_spellings(city, RM, lambda n: f"max(last({n} / {AT_RCM}))", implicit=WIN, explicit=WIN_AT_RM,
                            expected=_region_months(4.2, 4.2, 2.75, 2.75))


@MODULE_LOOP
async def test_a_finer_operand_with_a_cross_dataset_inner_as_an_aggregation_source(seed: SlayerQueryEngine) -> None:
    # region totals 350 and 300 over (EAST, retail) 300, (EAST, corporate) 50, (WEST, retail) 300
    for inner in (X_BY_REGION, X_BARE):
        resp = await run(seed, population="customers", dimensions=[CR],
                         metrics=[_mt(f"max(rank({inner} / {X_AT_RS}, direction='desc'))")])
        assert _by(resp, (CR,)) == {"EAST": 2.0, "WEST": 3.0, "NORTH": None}, inner


@MODULE_LOOP
async def test_a_finer_operand_with_a_cross_dataset_inner_under_last(seed: SlayerQueryEngine) -> None:
    finer = f"sum(orders.amount, partition_by=[{CR}, {CS}, {MONTH}])"
    expected = {("EAST", JAN): 3.0, ("EAST", FEB): 1.0, ("WEST", FEB): 1.0, ("NORTH", None): None}
    for inner in (X_AT_RM, X_BARE):
        resp = await run(seed, population="customers", dimensions=[CR], time_dimensions=TD,
                         metrics=[_mt(f"max(last({inner} / {finer}))")])
        _assert_cells(_by(resp, (CR, MONTH)), expected)


@MODULE_LOOP
async def test_a_windowed_inner_nested_in_transforms_inside_an_aggregation(city: SlayerQueryEngine) -> None:
    # running 2-month totals 40, 145, 70, 180 over region totals 105 and 110
    await _assert_spellings(city, RM, lambda n: f"max(rank(cumsum({n}) / {BY_REGION}, direction='desc'))",
                            implicit=WIN, explicit=WIN_AT_RM, expected=_region_months(4, 2, 3, 1))


@MODULE_LOOP
async def test_a_windowed_inner_under_last_inside_an_aggregation(city: SlayerQueryEngine) -> None:
    await _assert_spellings(city, RM, lambda n: f"max(last({n}))", implicit=WIN, explicit=WIN_AT_RM,
                            expected=_region_months(105, 105, 110, 110))


# Customers per (category, order month) over 60 days: food-Mar 1, toys-Jan 1, toys-Feb 2, none-Apr 1, no order 0.
FANNING_CELLS = [("food", "2024-03"), ("toys", "2024-01"), ("toys", "2024-02"), (None, "2024-04"), (None, None)]
FANNING_WINDOW = "count(customers.*, window='60d')"


@pytest.mark.parametrize("operand, expected", [
    (FANNING_WINDOW, [1.0, 1.0, 3.0, 1.0, 0.0]),
    # customers per category: food 1, toys 2, none 3
    (f"{FANNING_WINDOW} / count(customers.*, partition_by=products.category)", [1.0, 0.5, 1.5, 1 / 3, 0.0]),
    # customers per cell: 1, 1, 1, 1 and 2 without an order
    (f"{FANNING_WINDOW} / count(customers.*, partition_by=[products.category, orders.ordered_at])",
     [1.0, 1.0, 3.0, 1.0, 0.0]),
], ids=["alone", "by-category", "by-cell"])
async def test_a_windowed_operand_over_a_fanning_time_axis_associates(backend: str, operand: str,
                                                                       expected: list) -> None:
    async with windowed_engine(backend) as eng:
        resp = await run_windowed(eng, CAT_ORDER_MONTH, metrics=[_mt(f"cumsum({operand})", "v")])
    _assert_cells(windowed_cells(resp, CAT_KEYS), dict(zip(FANNING_CELLS, expected)))


@pytest.fixture(params=BACKENDS)
async def monthly_engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async for engine in make_monthly_engine(request):
        yield engine


@pytest.mark.parametrize("month_first", [True, False], ids=["month-year", "year-month"])
async def test_two_time_buckets_are_both_in_the_defaulted_grain(monthly_engine, month_first: bool) -> None:
    year = TimeDimension(field="monthly.ordered_at", granularity=TimeGranularity.YEAR)
    month = monthly_month_td("monthly")
    resp = await monthly_engine.execute(monthly_q(
        metrics=[QueryMetric(metric="sum(rank(sum(monthly.amount), direction='desc'))", alias="m")],
        time_dimensions=[*month, year] if month_first else [year, *month]))
    # monthly totals 15, 35, 30
    assert {str(r["monthly.ordered_at.month"])[:7]: r["m"] for r in resp.data} == {
        "2024-01": 3, "2024-02": 1, "2024-03": 2}


# --------------------------------------------------------------------------- #
# Cross-dataset shares
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("population", [None, "customers"])
async def test_a_cross_dataset_share_ranks_at_the_query_grain(
        seed: SlayerQueryEngine, population: Optional[str]) -> None:
    # shares: (EAST, corporate) 50/350, (EAST, retail) 300/350, (WEST, retail) 300/300
    expected: dict[tuple, Optional[float]] = {
        ("EAST", "corporate"): 3.0, ("EAST", "retail"): 2.0, ("WEST", "retail"): 1.0}
    kw: dict[str, Any] = {"dimensions": [CR, CS]}
    if population is not None:
        kw["population"] = population
        expected[("NORTH", "retail")] = None
    for inner in (X_AT_RS, X_BARE):
        resp = await run(seed, metrics=[_mt(f"rank({inner} / {X_BY_REGION}, direction='desc')")], **kw)
        assert _by(resp, (CR, CS)) == expected, inner


@MODULE_LOOP
async def test_a_difference_across_two_datasets_ranks_at_the_query_grain(seed: SlayerQueryEngine) -> None:
    # orders minus the region's returns: (EAST, corporate) 50 - 25, (EAST, retail) 300 - 25, WEST has no returns
    expected = {("EAST", "corporate"): 2.0, ("EAST", "retail"): 1.0, ("WEST", "retail"): None}
    for inner in (X_AT_RS, X_BARE):
        resp = await run(seed, dimensions=[CR, CS], metrics=[_mt(
            f"rank({inner} - sum(returns.amount, partition_by={CR}), direction='desc')")])
        assert _by(resp, (CR, CS)) == expected, inner


@MODULE_LOOP
async def test_a_running_cross_dataset_share(seed: SlayerQueryEngine) -> None:
    # EAST 150 then 200 of 350, WEST 300 of 300
    expected = {("EAST", JAN): 150 / 350, ("EAST", FEB): 1.0, ("WEST", FEB): 1.0}
    for inner in (X_AT_RM, X_BARE):
        resp = await run(seed, dimensions=[CR], time_dimensions=TD,
                         metrics=[_mt(f"cumsum({inner} / {X_BY_REGION})")])
        _assert_cells(_by(resp, (CR, MONTH)), expected)


# --------------------------------------------------------------------------- #
# A defaulted grain stays unwritten for the mode axis
# --------------------------------------------------------------------------- #
BY_STATUS: dict[str, Any] = {"population": "orders", "dimensions": ["orders.status"]}
ONE_EACH = {"completed": 1.0, "open": 1.0}
MODE_TABLE = [
    pytest.param(BY_STATUS, "max(rank(sum(returns.amount), direction='desc'))", ONE_EACH, "returns.amount_sum",
                 id="returns"),
    pytest.param(BY_STATUS, "max(rank(count(customers.*), direction='desc'))", ONE_EACH, "customers._count",
                 id="customers"),
    pytest.param(BY_STATUS, "weighted_avg(orders.amount, weight=rank(sum(returns.amount), direction='desc'))",
                 {"completed": 75.0, "open": 250.0}, "returns.amount_sum", id="parameter"),
    pytest.param({"dimensions": [CR]}, "max(rank(count(tickets.*), direction='desc'))",
                 {"EAST": 1.0, "NORTH": 1.0, "WEST": 1.0}, "m", id="unrelated"),
]
PICK = "max(last(sum(returns.amount)))"
ASSOCIATING = [pytest.param(None, id="default"), pytest.param("associate", id="associate")]


def _mode(mode: Optional[str]) -> dict[str, str]:
    return {} if mode is None else {"to_many_handling": mode}


def _no_unwritten_grain_is_named(text: str) -> None:
    assert "_partition_by_" not in text, text
    assert "declares partition_by" not in text, text


def _assert_names_no_unwritten_grain(resp: SlayerResponse) -> None:
    for kind in ("associated", "broadcast"):
        for name in warned_metrics(resp, kind):
            _no_unwritten_grain_is_named(name)


@MODULE_LOOP
@pytest.mark.parametrize("mode", ASSOCIATING)
@pytest.mark.parametrize(("query", "metric", "expected", "inner"), MODE_TABLE)
async def test_a_defaulted_grain_associates_with_its_warning(
        seed: SlayerQueryEngine, query: dict, metric: str, expected: dict,
                                                             inner: str, mode: Optional[str]) -> None:
    resp = await run(seed, metrics=[_mt(metric)], **query, **_mode(mode))
    assert _by(resp, tuple(query["dimensions"])) == expected
    assert warned_metrics(resp, "associated") == {inner}
    assert not kinds(resp, "broadcast")


@MODULE_LOOP
@pytest.mark.parametrize(("query", "metric", "expected", "inner"), MODE_TABLE)
async def test_a_defaulted_grain_broadcasts_under_the_deprecated_mode(seed: SlayerQueryEngine, query: dict, metric: str,
                                                                      expected: dict, inner: str) -> None:
    resp = await run(seed, metrics=[_mt(metric)], to_many_handling="broadcast", **query)
    assert _by(resp, tuple(query["dimensions"])) == expected
    assert warned_metrics(resp, "broadcast") == {inner}
    assert not kinds(resp, "associated")


@MODULE_LOOP
@pytest.mark.parametrize(("query", "metric", "_values", "inner"), MODE_TABLE)
async def test_a_defaulted_grain_is_refused_in_error_mode(
        seed: SlayerQueryEngine, query: dict, metric: str, _values: dict,
                                                          inner: str) -> None:
    metrics = [_mt(metric)]
    with pytest.raises(AssociationError) as ei:
        await run(seed, metrics=metrics, to_many_handling="error", **query)
    assert not isinstance(ei.value, PartitionKeyError), str(ei.value)
    assert f"metric '{inner}'" in str(ei.value)
    _no_unwritten_grain_is_named(str(ei.value))


@MODULE_LOOP
async def test_a_pick_over_a_defaulted_grain_keeps_the_mode_axis(seed: SlayerQueryEngine) -> None:
    query: dict[str, Any] = {**BY_STATUS, "time_dimensions": TD, "metrics": [_mt(PICK)]}
    keys = ("orders.status", MONTH)
    associated = await run(seed, **query)
    broadcast = await run(seed, to_many_handling="broadcast", **query)
    with pytest.raises(ReaggregationError) as ei:
        await run(seed, to_many_handling="error", **query)
    # C1's return (25) is the only one an order row reaches; all returns are 35
    assert _by(associated, keys) == {("completed", JAN): 25.0, ("open", FEB): 25.0}
    assert warned_metrics(associated, "associated") == {"m", "returns.amount_sum"}
    assert _by(broadcast, keys) == {("completed", JAN): 35.0, ("open", FEB): 35.0}
    assert warned_metrics(broadcast, "broadcast") == {"m", "returns.amount_sum"}
    assert "at metric 'm'" in str(ei.value)
    _no_unwritten_grain_is_named(str(ei.value))


FINER_SIBLING = ("max(rank(sum(returns.amount) / "
                 f"sum(returns.amount, partition_by=[orders.status, {CR}]), direction='desc'))")


@MODULE_LOOP
@pytest.mark.parametrize("mode", ASSOCIATING)
async def test_a_finer_operand_does_not_make_a_siblings_grain_written(
        seed: SlayerQueryEngine, mode: Optional[str]) -> None:
    resp = await run(seed, metrics=[_mt(FINER_SIBLING)], **BY_STATUS, **_mode(mode))
    assert _by(resp, ("orders.status",)) == ONE_EACH
    assert warned_metrics(resp, "associated") == {"returns.amount_sum"}


@MODULE_LOOP
@pytest.mark.parametrize(("mode", "error", "named"), [
    ("broadcast", PartitionKeyError, "customers_region"),
    # The implicit sibling is checked first; its remedy clears both.
    ("error", AssociationError, "metric 'returns.amount_sum'"),
])
async def test_a_written_unattributable_grain_is_still_refused(
        seed: SlayerQueryEngine, mode: str, error: type, named: str) -> None:
    metrics = [_mt(FINER_SIBLING)]
    with pytest.raises(error) as ei:
        await run(seed, metrics=metrics, to_many_handling=mode, **BY_STATUS)
    assert type(ei.value) is error
    assert named in str(ei.value)


# A same-dataset inner under a transform inside an aggregation, by a dimension across a fanning hop.
FAN: dict[str, Any] = {"population": "customers", "dimensions": ["orders.status"],
                       "metrics": [_mt("max(rank(count(customers.*), direction='desc'))")]}


@MODULE_LOOP
@pytest.mark.parametrize("mode", ASSOCIATING)
async def test_a_same_dataset_inner_associates_with_its_warning(seed: SlayerQueryEngine, mode: Optional[str]) -> None:
    resp = await run(seed, **FAN, **_mode(mode))
    # customers per status: completed C1, C2; open C1, C3; none C4
    assert _by(resp, ("orders.status",)) == {"completed": 1.0, "open": 1.0, None: 3.0}
    assert kinds(resp, "associated")
    _assert_names_no_unwritten_grain(resp)


@MODULE_LOOP
async def test_a_same_dataset_inner_broadcasts_under_the_deprecated_mode(seed: SlayerQueryEngine) -> None:
    resp = await run(seed, to_many_handling="broadcast", **FAN)
    assert _by(resp, ("orders.status",)) == {"completed": 1.0, "open": 1.0, None: 1.0}
    assert kinds(resp, "broadcast")
    _assert_names_no_unwritten_grain(resp)


@MODULE_LOOP
async def test_a_same_dataset_inner_is_refused_in_error_mode(seed: SlayerQueryEngine) -> None:
    with pytest.raises(AssociationError) as ei:
        await run(seed, to_many_handling="error", **FAN)
    assert not isinstance(ei.value, PartitionKeyError), str(ei.value)
    assert "unattributable dimension(s)" in str(ei.value)
    _no_unwritten_grain_is_named(str(ei.value))


# An aggregate parameter under a transform inside an aggregation, whose home (returns) does not determine the query
# dimension: its defaulted grain is determined by construction.
PARAM_QUERY: dict[str, Any] = {"population": "customers", "dimensions": ["orders.status"]}
PARAM_SHAPES = [
    pytest.param("sum(orders.amount)", {"completed": 1, "open": 1, None: None}, id="cross-dataset"),
    pytest.param("count(visits.*)", {"completed": None, "open": 1, None: 2}, id="sibling-dataset"),
    pytest.param("count(customers.*)", {"completed": 1, "open": 1, None: 3}, id="population"),
]


def _weighted_rank(weight: str) -> str:
    return f"rank(weighted_avg(returns.amount, weight={weight}), direction='desc')"


def _param_rank(weight: str) -> dict[str, str]:
    return _mt(f"max({_weighted_rank(weight)})")


@MODULE_LOOP
@pytest.mark.parametrize("weight, expected", PARAM_SHAPES)
async def test_a_defaulted_parameter_grain_is_determined_by_construction(seed: SlayerQueryEngine, weight: str,
                                                                         expected: dict) -> None:
    resp = await run(seed, metrics=[_param_rank(weight)], **PARAM_QUERY)
    assert _by(resp, ("orders.status",)) == expected
    assert kinds(resp, "associated")
    _assert_names_no_unwritten_grain(resp)


@MODULE_LOOP
@pytest.mark.parametrize("weight, expected", PARAM_SHAPES)
async def test_a_parameter_transform_reads_its_metric_position_value(seed: SlayerQueryEngine, weight: str,
                                                                     expected: dict) -> None:
    resp = await run(seed, metrics=[_mt(_weighted_rank(weight))], **PARAM_QUERY)
    assert _by(resp, ("orders.status",)) == expected


@MODULE_LOOP
@pytest.mark.parametrize("weight, _expected", PARAM_SHAPES)
async def test_a_defaulted_parameter_grain_is_refused_by_the_mode_axis_only(seed: SlayerQueryEngine, weight: str,
                                                                            _expected: dict) -> None:
    metrics = [_param_rank(weight)]
    with pytest.raises(AssociationError) as ei:
        await run(seed, metrics=metrics, to_many_handling="error", **PARAM_QUERY)
    assert "unattributable dimension(s)" in str(ei.value)
    _no_unwritten_grain_is_named(str(ei.value))


@MODULE_LOOP
async def test_a_written_parameter_grain_must_still_be_determined(seed: SlayerQueryEngine) -> None:
    metrics = [_param_rank("count(customers.*, partition_by=orders.status)")]
    with pytest.raises(ParameterGrainError):
        await run(seed, metrics=metrics, **PARAM_QUERY)


# --------------------------------------------------------------------------- #
# Spelling and sibling invariance
# --------------------------------------------------------------------------- #
DEFAULTED_RANK = f"max(rank({BARE}, direction='desc'))"
WRITTEN_RANK = f"max(rank({AT_RC}, direction='desc'))"


@MODULE_LOOP
async def test_a_written_and_a_defaulted_spelling_of_one_grain_agree(city: SlayerQueryEngine) -> None:
    resp = await _city(city, RC, _mt(DEFAULTED_RANK, "d"), _mt(WRITTEN_RANK, "w"))
    assert {"d", "w"} <= set(resp.columns)
    assert _by(resp, RC, "d") == _by(resp, RC, "w") == _cities(4, 1, 3, 2)


@MODULE_LOOP
async def test_a_sibling_measure_changes_no_value(city: SlayerQueryEngine) -> None:
    mixed = _mt(f"rank({SHARE}, direction='desc')")
    alone = await _city(city, RC, mixed)
    both = await _city(city, RC, mixed, _mt(BARE, "s"), _mt(f"rank({BARE}, direction='desc')", "r"))
    assert _by(alone, RC) == _by(both, RC) == _cities(4, 1, 3, 2)
    assert _by(both, RC, "s") == _cities(35, 70, 50, 60)
    assert _by(both, RC, "r") == _cities(4, 1, 3, 2)


@MODULE_LOOP
async def test_a_mixed_operand_measure_beside_a_computed_dimension(city: SlayerQueryEngine) -> None:
    resp = await run(city, population="orders",
                     dimensions=[R, {"field": f"sum({A}, partition_by={C})", "alias": "total"}],
                     metrics=[_mt(f"rank({SHARE}, direction='desc')")])
    assert _by(resp, (R, "total")) == {("North", 35.0): 4.0, ("North", 70.0): 1.0, ("South", 50.0): 3.0,
                                       ("South", 60.0): 2.0}


@MODULE_LOOP
async def test_an_ungrained_aggregate_in_a_dimension_is_still_refused(city: SlayerQueryEngine) -> None:
    metrics = [_mt(BARE)]
    with pytest.raises(ComputedDimensionError):
        await run(city, population="orders",
                  dimensions=[R, {"field": f"rank({BARE}, direction='desc')", "alias": "r"}],
                  metrics=metrics)


# --------------------------------------------------------------------------- #
# Keys: the planner reads the checker's grain; the defaulted marker
# --------------------------------------------------------------------------- #
REGION = FieldKey(path=(), leaf="region")
CITY = FieldKey(path=(), leaf="city")
BUCKET = FieldKey(path=(), leaf="month")
AMOUNT = FieldKey(path=(), leaf="amount")
SUM = AggregateKey(source=AMOUNT, agg="sum")
SUM_BY_REGION = AggregateKey(source=AMOUNT, agg="sum", partition_keys=Grain.of([REGION]))
SUM_SCALAR = AggregateKey(source=AMOUNT, agg="sum", partition_keys=Grain.EMPTY)
SUM_FINER = AggregateKey(source=AMOUNT, agg="sum", partition_keys=Grain.of([REGION, CITY, BUCKET]))
SUM_WINDOWED = AggregateKey(source=AMOUNT, agg="sum", kwargs=(("window", "2m"),))
MIXED = ArithmeticKey(op="/", operands=(SUM, SUM_BY_REGION))


def _rank(operand: ValueKey) -> TransformKey:
    return TransformKey(op="rank", input=operand)


@pytest.mark.parametrize(("operand", "dims", "bucket", "expected"), [
    (MIXED, [REGION, CITY], None, [REGION, CITY]),
    (MIXED, [REGION], BUCKET, [REGION, BUCKET]),
    (ArithmeticKey(op="+", operands=(MIXED, SUM_SCALAR)), [REGION, CITY], None, [REGION, CITY]),
    (ArithmeticKey(op="*", operands=(SUM_BY_REGION, CITY)), [REGION, CITY], None, [REGION, CITY]),
    (AggregateKey(source=SUM, agg="max", partition_keys=Grain.of([REGION])), [REGION, CITY], None, [REGION]),
    (ArithmeticKey(op="/", operands=(SUM_WINDOWED, SUM_FINER)), [REGION], BUCKET, [REGION, CITY, BUCKET]),
    (ArithmeticKey(op="/", operands=(TransformKey(op="cumsum", input=SUM, time_key=BUCKET), SUM_BY_REGION)),
     [REGION], BUCKET, [REGION, BUCKET]),
    (ArithmeticKey(op="/", operands=(SUM, SUM_SCALAR)), [REGION], BUCKET, [REGION, BUCKET]),
    (REGION, [REGION, CITY], None, [REGION, CITY]),
], ids=["mixed", "mixed-by-month", "three-way", "row-leaf", "second-order", "windowed-finer", "nested-transform",
        "scalar-denominator", "no-aggregate"])
def test_the_planner_reads_the_checkers_operand_grain(operand: ValueKey, dims: list, bucket: Optional[FieldKey],
                                                      expected: list) -> None:
    tds: list[ValueKey] = [] if bucket is None else [bucket]
    producer, _ = effective_root_grain(
        agg=_rank(operand), projected_dim_keys=dims, projected_td_keys=tds, active_bucket=bucket)
    assert producer == Grain.of(expected)
    assert producer == transform_operand_grain(
        operand, query_grain=Grain.of([*dims, *tds]), active_bucket=bucket)


def _defaulted(grain: Grain = Grain.of([REGION, CITY]), source: ValueKey = AMOUNT) -> AggregateKey:
    return AggregateKey.model_validate(
        {"source": source, "agg": "sum", "partition_keys": grain, "grain_defaulted": True})


def test_a_defaulted_grain_needs_a_grain() -> None:
    with pytest.raises(ValidationError):
        AggregateKey.model_validate({"source": AMOUNT, "agg": "sum", "grain_defaulted": True})


def test_a_defaulted_and_a_written_grain_are_one_value() -> None:
    defaulted = _defaulted()
    written = AggregateKey(source=AMOUNT, agg="sum", partition_keys=Grain.of([REGION, CITY]))
    assert defaulted.grain_defaulted
    assert not written.grain_defaulted
    assert defaulted == written
    assert hash(defaulted) == hash(written)
    assert "grain_defaulted" in NON_IDENTITY_KEY_FIELDS


def test_a_defaulted_grain_is_spelled_as_unwritten() -> None:
    assert key_display(_defaulted()) == key_display(SUM)


def test_rewrites_keep_the_marker() -> None:
    defaulted = _defaulted()
    mapped = defaulted.map_children(lambda c: BUCKET if c == CITY else c)
    assert mapped.partition_keys == Grain.of([REGION, BUCKET])
    assert mapped.grain_defaulted

    joined = _defaulted(source=FieldKey(path=("customers",), leaf="spend"))
    rerooted = reroot_value_key(joined, target_path=("customers",))
    assert rerooted.source == FieldKey(path=(), leaf="spend")
    assert rerooted.grain_defaulted

    substituted = substitute_value_keys(_rank(defaulted), {AMOUNT: FieldKey(path=(), leaf="net")})
    assert [k.grain_defaulted for k in walk_value_keys(substituted) if isinstance(k, AggregateKey)] == [True]


def _elaborated(*metrics: str, dimensions: tuple[Any, ...] = RC) -> ElaboratedStage:
    query = SlayerQuery.model_validate({
        "population": "orders", "dimensions": list(dimensions),
        "metrics": [_mt(expr, f"m{i}") for i, expr in enumerate(metrics)]})
    return elaborate_query(query=query, bundle=ResolvedSourceBundle(
        dialect="duckdb", population=city_dataset(), referenced_datasets=[]))


def _metric_aggregates(elab: ElaboratedStage) -> list[AggregateKey]:
    n = elab.prebound.n_dims + elab.prebound.n_time_dimensions
    return [k for dm in elab.prebound.declared_metrics[n:] for k in walk_value_keys(dm.bound.value_key)
            if isinstance(k, AggregateKey)]


def _unpartitioned_sums(elab: ElaboratedStage) -> list[AggregateKey]:
    by_region = Grain.of([REGION])
    return [k for k in _metric_aggregates(elab) if k.agg == "sum" and k.partition_keys != by_region]


def test_binding_defaults_a_nested_aggregate_to_the_query_grain() -> None:
    elab = _elaborated(f"max(rank({SHARE}, direction='desc'))")
    (inner,) = _unpartitioned_sums(elab)
    assert inner.partition_keys == Grain.of([REGION, CITY])
    assert inner.grain_defaulted


def test_binding_defaults_under_a_transform_whose_operand_grain_differs() -> None:
    elab = _elaborated(f"rank(max({BARE}, partition_by={R}), direction='desc')")
    (inner,) = _unpartitioned_sums(elab)
    assert inner.partition_keys == Grain.of([REGION, CITY])
    assert inner.grain_defaulted


def test_binding_leaves_a_top_level_query_grain_operand_unpinned() -> None:
    elab = _elaborated(f"rank({SHARE}, direction='desc')")
    (inner,) = _unpartitioned_sums(elab)
    assert inner.partition_keys is None
    assert not inner.grain_defaulted


def test_a_grain_the_query_also_writes_is_pinned_without_the_marker() -> None:
    for metrics in ((DEFAULTED_RANK, WRITTEN_RANK), (WRITTEN_RANK, DEFAULTED_RANK)):
        inners = _unpartitioned_sums(_elaborated(*metrics))
        assert [k.partition_keys for k in inners] == [Grain.of([REGION, CITY])] * 2
        assert not any(k.grain_defaulted for k in inners)


@pytest.mark.parametrize("inner", [f"max(sum({A}){{}})", f"weighted_avg({A}, weight=sum({A}){{}})"])
@pytest.mark.parametrize("written_first", [False, True])
def test_a_written_grain_over_a_nested_aggregate_is_pinned_without_the_marker(inner: str, written_first: bool) -> None:
    defaulted, written = (f"max(rank({inner.format(g)}, direction='desc'))" for g in ("", f", partition_by=[{R}, {C}]"))
    elab = _elaborated(*((written, defaulted) if written_first else (defaulted, written)))
    outers = [k for k in _metric_aggregates(elab) if k.agg != "sum" and k.partition_keys is not None]
    assert len(outers) == 2
    assert outers[0] == outers[1]
    assert not any(k.grain_defaulted for k in outers)


@MODULE_LOOP
@pytest.mark.parametrize("written_first", [False, True])
async def test_a_grain_the_query_also_writes_resolves_as_written(seed: SlayerQueryEngine, written_first: bool) -> None:
    twins = [_mt("max(rank(sum(returns.amount), direction='desc'))", "d"),
             _mt("max(rank(sum(returns.amount, partition_by=orders.status), direction='desc'))", "w")]
    resp = await run(seed, metrics=twins[::-1] if written_first else twins, **BY_STATUS)
    assert _by(resp, ("orders.status",), "d") == _by(resp, ("orders.status",), "w") == ONE_EACH
    assert not kinds(resp, "associated")


NESTED_TWINS = {"d": "max(rank(max(sum(returns.amount)), direction='desc'))",
                "w": "max(rank(max(sum(returns.amount), partition_by=orders.status), direction='desc'))"}


async def _twins_outcome(seed: SlayerQueryEngine, order: str, mode: str) -> Any:
    """Both columns' cells, or the refusal's text."""
    try:
        resp = await run(seed, metrics=[_mt(NESTED_TWINS[a], a) for a in order], to_many_handling=mode, **BY_STATUS)
    except SlayerError as exc:
        return str(exc)
    return _by(resp, ("orders.status",), "d"), _by(resp, ("orders.status",), "w"), kinds(resp, "broadcast")


@MODULE_LOOP
@pytest.mark.parametrize("mode", ["broadcast", "error"])
async def test_metric_order_does_not_change_a_nested_twins_outcome(seed: SlayerQueryEngine, mode: str) -> None:
    defaulted_first = await _twins_outcome(seed, "dw", mode)
    assert defaulted_first == await _twins_outcome(seed, "wd", mode)
    if mode == "error":
        assert "unattributable dimension(s)" in defaulted_first
    else:
        assert defaulted_first[:2] == (ONE_EACH, ONE_EACH)
        assert defaulted_first[2]


def test_a_written_grain_naming_a_settled_dimension_is_pinned_without_the_marker() -> None:
    # the pick's grain drops its ranking key when it settles, so the dimension's key changes after binding
    pick = f"last({A}, orders.ordered_at, partition_by=[{R}, orders.ordered_at])"
    written = f"max(rank(sum({A}, partition_by=[{R}, {pick}]), direction='desc'))"
    elab = _elaborated(DEFAULTED_RANK, written, dimensions=(R, {"field": pick, "alias": "p"}))
    inners = [k for k in _metric_aggregates(elab) if k.agg == "sum"]
    assert len(inners) == 2
    assert inners[0].partition_keys == inners[1].partition_keys
    assert not any(k.grain_defaulted for k in inners)


def test_stripping_a_grain_clears_the_marker() -> None:
    # a row-grain root with an attached input, partitioned by exactly the query grain, is what the pass strips
    elab = _elaborated(f"sum({A} * {BY_REGION}, partition_by=[{R}, {C}])")
    written = elab.prebound.declared_metrics[-1].bound.value_key
    assert isinstance(written, AggregateKey)
    assert written.partition_keys is not None
    marked = _substitute_prebound(
        elab.prebound, {written: _defaulted(grain=written.partition_keys, source=written.source)})
    root = marked.declared_metrics[-1].bound.value_key
    assert isinstance(root, AggregateKey)
    assert root.grain_defaulted
    stripped, _ = _strip_redundant_partitions(elab.model_copy(update={"prebound": marked}))
    root = stripped.declared_metrics[-1].bound.value_key
    assert isinstance(root, AggregateKey)
    assert root.partition_keys is None
    assert not root.grain_defaulted


@pytest.mark.parametrize("metrics", [
    (DEFAULTED_RANK,), (DEFAULTED_RANK, AT_RC), (f"rank(max({BARE}, partition_by={R}), direction='desc')",),
    (f"max(rank({SHARE}, direction='desc'))", BARE),
], ids=["nested", "beside-the-written-grain", "second-order", "beside-the-ungrained"])
def test_no_ungrained_aggregate_carries_the_marker_after_stripping(metrics: tuple[str, ...]) -> None:
    stripped, _ = _strip_redundant_partitions(_elaborated(*metrics))
    n = stripped.n_dims + stripped.n_time_dimensions
    for dm in stripped.declared_metrics[n:]:
        for key in walk_value_keys(dm.bound.value_key):
            if isinstance(key, AggregateKey) and key.partition_keys is None:
                assert not key.grain_defaulted, key


# --------------------------------------------------------------------------- #
# Three-dataset seed: every input of an aggregation takes the query grain
# --------------------------------------------------------------------------- #
# Cells (region, month): North Jan, Feb, Mar, Apr; South Jan, Mar. Per cell: customers.spend 10, 20, 10, 40, 40, 20;
# items.qty 5, 1, 4, NULL, 5, 6.
SHOP_TABLES = [
    TableSpec(name="customers", columns=[("id", "INT"), ("spend", "DOUBLE")],
              rows=[(1, 10.0), (2, 20.0), (3, 40.0)]),
    TableSpec(name="orders",
              columns=[("id", "INT"), ("customer_id", "INT"), ("region", "TEXT"), ("amount", "DOUBLE"),
                       ("ordered_at", "DATE")],
              rows=[(1, 1, "North", 30.0, "2025-01-05"), (2, 2, "North", 70.0, "2025-02-05"),
                    (3, 1, "North", 70.0, "2025-03-05"), (4, 3, "North", 35.0, "2025-04-05"),
                    (5, 3, "South", 50.0, "2025-01-15"), (6, 2, "South", 60.0, "2025-03-15")]),
    TableSpec(name="items", columns=[("id", "INT"), ("order_id", "INT"), ("qty", "DOUBLE")],
              rows=[(1, 1, 2.0), (2, 1, 3.0), (3, 2, 1.0), (4, 3, 4.0), (5, 5, 5.0), (6, 6, 6.0)]),
]


def shop_datasets() -> list[SlayerDataset]:
    def f(name: str, datatype: DataType, *, pk: bool = False) -> DatasetField:
        return DatasetField(name=name, datatype=datatype, primary_key=pk)

    def to(target: str, column: str) -> DatasetRelationship:
        return DatasetRelationship(to=target, from_columns=[column], to_columns=["id"],
                                   cardinality=RelationshipCardinality.MANY_TO_ONE)

    return [
        SlayerDataset(name="customers", sql_table="customers", data_source=DS,
                      fields=[f("id", DataType.INTEGER, pk=True), f("spend", DataType.FLOAT)]),
        SlayerDataset(
            name="orders", sql_table="orders", data_source=DS,
            fields=[f("id", DataType.INTEGER, pk=True), f("customer_id", DataType.INTEGER),
                    f("region", DataType.STRING), f("amount", DataType.FLOAT), f("ordered_at", DataType.DATE)],
            relationships=[to("customers", "customer_id")],
            metrics=[DatasetMetric(name="spend_peak", expression="max(sum(customers.spend) * 1)")],
            aggregations=[Aggregation(name="wsum", expression="SUM({value} * {weight})",
                                      params=[AggregationParam(name="weight", sql="amount")])]),
        SlayerDataset(name="items", sql_table="items", data_source=DS,
                      fields=[f("id", DataType.INTEGER, pk=True), f("order_id", DataType.INTEGER),
                              f("qty", DataType.FLOAT)],
                      relationships=[to("orders", "order_id")]),
    ]


SHOP_KEYS = (R, MONTH)
SHOP_GRAIN = f"partition_by=[{R}, {MONTH}]"


@contextlib.asynccontextmanager
async def shop_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, SHOP_TABLES),
                                  datasets=shop_datasets()) as (eng, _):
        yield eng


async def _shop(shop: SlayerQueryEngine, *metrics: dict, **kw: Any) -> SlayerResponse:
    return await run(shop, population="orders", dimensions=[R], time_dimensions=TD, metrics=list(metrics), **kw)


def _shop_cells(*values: Any) -> dict:
    cells = [("North", "2025-01"), ("North", "2025-02"), ("North", "2025-03"), ("North", "2025-04"),
             ("South", "2025-01"), ("South", "2025-03")]
    return dict(zip(cells, values, strict=True))


def _at_query_grain(inner: str) -> str:
    """``inner`` (an aggregate call) with the query grain written."""
    return f"{inner[:-1]}, {SHOP_GRAIN})"


def _metric_cells(resp: SlayerResponse) -> dict:
    return _by(resp, SHOP_KEYS)


SHOP_SPEND = _shop_cells(10, 20, 10, 40, 40, 20)
SHOP_QTY = _shop_cells(5, 1, 4, None, 5, 6)
SHOP_AMOUNT = _shop_cells(30, 70, 70, 35, 50, 60)
SHOP_SPEND_BROADCAST = _shop_cells(*[70] * 6)
SHOP_SPEND_INNER = "customers.spend_sum"

SHOP_INNERS = {"windowed": "sum(orders.amount, window='3m')", "to-one": "sum(customers.spend)",
               "to-many": "sum(items.qty)"}
TIME_ORDERED = {"cumsum": "cumsum({})", "lag": "lag({})", "lead": "lead({})", "time_shift": "time_shift({}, -1)",
                "change": "change({})", "change_pct": "change_pct({})"}
AGGREGATION_POSITIONS = {"source": "max({})", "parameter": "weighted_avg(orders.amount, weight={})"}


async def _shop_spellings(shop: SlayerQueryEngine, template: Template, inner: str) -> tuple[dict, dict]:
    """``template`` over ``inner`` and over its explicit-grain spelling, each in its own query."""
    out = []
    for spelling in (inner, _at_query_grain(inner)):
        resp = await run(shop, population="orders", dimensions=[R], time_dimensions=TD,
                         metrics=[_mt(template(spelling))])
        out.append(_metric_cells(resp))
    return out[0], out[1]


@MODULE_LOOP
@pytest.mark.parametrize("position", list(AGGREGATION_POSITIONS.values()), ids=list(AGGREGATION_POSITIONS))
@pytest.mark.parametrize("transform", list(TIME_ORDERED.values()), ids=list(TIME_ORDERED))
@pytest.mark.parametrize("inner", list(SHOP_INNERS.values()), ids=list(SHOP_INNERS))
async def test_a_time_ordered_transform_over_an_ungrained_inner_inside_an_aggregation(
        shop: SlayerQueryEngine, position: str, transform: str, inner: str) -> None:
    implicit, explicit = await _shop_spellings(shop, lambda x: position.format(transform.format(x)), inner)
    _assert_cells(implicit, explicit)


# Per cell minus the previous month: items 5, 1, 4 (North Jan-Mar); customers 10, 20, 10, 40 (North Jan-Apr).
SHOP_ITEM_STEPS = _shop_cells(None, -4, 3, None, None, None)
SHOP_SPEND_STEPS = _shop_cells(None, 10, -10, 30, None, None)


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "expected"), [
    ("max(sum(items.qty) - time_shift(sum(items.qty), -1))", SHOP_ITEM_STEPS),
    ("max(change(sum(items.qty)))", SHOP_ITEM_STEPS),
    ("max(change(sum(customers.spend)))", SHOP_SPEND_STEPS),
], ids=["items-bare-twin", "items-change", "customers-change"])
async def test_a_bare_aggregate_beside_its_transformed_twin_in_an_aggregation(shop: SlayerQueryEngine, metric: str,
                                                                              expected: dict) -> None:
    _assert_cells(_metric_cells(await _shop(shop, _mt(metric))), expected)


@pytest.mark.parametrize("inner", ["sum(items.qty)", "sum(customers.spend)"], ids=["items", "customers"])
@MODULE_LOOP
async def test_a_bare_twin_as_an_aggregation_parameter(shop: SlayerQueryEngine, inner: str) -> None:
    implicit, explicit = await _shop_spellings(
        shop, lambda x: f"weighted_avg(orders.amount, weight={x} - time_shift({x}, -1))", inner)
    _assert_cells(implicit, explicit)


# (metric, values when associated, values under "broadcast", the unattributable inner or None, degenerate)
TRANSFORM_FREE = [
    pytest.param("max(sum(customers.spend))", SHOP_SPEND, SHOP_SPEND_BROADCAST, SHOP_SPEND_INNER, True, id="to-one"),
    pytest.param("max(sum(items.qty))", SHOP_QTY, SHOP_QTY, None, True, id="to-many"),
    pytest.param("max(sum(orders.amount))", SHOP_AMOUNT, SHOP_AMOUNT, None, True, id="same-dataset"),
    pytest.param("weighted_avg(orders.amount, weight=sum(customers.spend))", SHOP_AMOUNT, SHOP_AMOUNT, SHOP_SPEND_INNER, False,
                 id="to-one-parameter"),
    pytest.param("weighted_avg(orders.amount, weight=sum(items.qty))", _shop_cells(30, 70, 70, None, 50, 60),
                 _shop_cells(30, 70, 70, None, 50, 60), None, False, id="to-many-parameter"),
    pytest.param("wsum(sum(items.qty), weight=count(orders.*))", SHOP_QTY, SHOP_QTY, None, True, id="custom"),
    pytest.param("max(sum(customers.spend) * 2 + 1)", _shop_cells(21, 41, 21, 81, 81, 41),
                 _shop_cells(*[141] * 6), SHOP_SPEND_INNER, True, id="scalar-wrapped"),
    pytest.param("max(coalesce(sum(items.qty), 0))", _shop_cells(5, 1, 4, 0, 5, 6), _shop_cells(5, 1, 4, 0, 5, 6),
                 None, True, id="coalesce"),
    pytest.param("max(sum(items.qty) + sum(customers.spend))", _shop_cells(15, 21, 14, None, 45, 26),
                 _shop_cells(75, 71, 74, None, 75, 76), SHOP_SPEND_INNER, True, id="two-datasets"),
    pytest.param("max(sum(customers.spend), partition_by=orders.region)", _shop_cells(*[40] * 6), SHOP_SPEND_BROADCAST,
                 SHOP_SPEND_INNER, False, id="partitioned-outer"),
    pytest.param("orders.spend_peak", SHOP_SPEND, SHOP_SPEND_BROADCAST, SHOP_SPEND_INNER, True, id="dataset-metric"),
]
QUERY_DIMENSION_ORDER = ["region", "date_trunc('month', ordered_at)"]


@MODULE_LOOP
@pytest.mark.parametrize("mode", [None, "associate", "broadcast", "error"], ids=["default", "associate",
                                                                                  "broadcast", "error"])
@pytest.mark.parametrize(("metric", "associated", "broadcast", "inner", "degenerate"), TRANSFORM_FREE)
async def test_a_transform_free_inner_inside_an_aggregation_keeps_its_values_and_diagnostics(
        shop: SlayerQueryEngine, metric: str, associated: dict, broadcast: dict, inner: Optional[str], degenerate: bool,
        mode: Optional[str]) -> None:
    if inner is not None and mode == "error":
        query_metrics = _mt(metric)
        with pytest.raises(AssociationError) as ei:
            await _shop(shop, query_metrics, to_many_handling=mode)
        assert not isinstance(ei.value, PartitionKeyError), str(ei.value)
        assert f"metric '{inner}'" in str(ei.value)
        _no_unwritten_grain_is_named(str(ei.value))
        return
    resp = await _shop(shop, _mt(metric), **_mode(mode))
    _assert_cells(_metric_cells(resp), broadcast if mode == "broadcast" else associated)
    inners = set() if inner is None else {inner}
    assert warned_metrics(resp, "broadcast") == (inners if mode == "broadcast" else set())
    assert warned_metrics(resp, "associated") == (set() if mode == "broadcast" else inners)
    _assert_names_no_unwritten_grain(resp)
    warnings = kinds(resp, "degenerate_reaggregation")
    assert [w.metric for w in warnings] == (["m"] if degenerate else [])
    for w in warnings:
        assert w.operand_grain == w.outer_grain == QUERY_DIMENSION_ORDER, w


@MODULE_LOOP
async def test_a_nested_second_order_aggregation_reads_its_inner_at_the_query_grain_under_broadcast(
        shop: SlayerQueryEngine) -> None:
    resp = await _shop(shop, _mt("sum(max(sum(items.qty), partition_by=orders.region))"),
                       to_many_handling="broadcast")
    # the largest monthly item total: North 5, South 6
    _assert_cells(_metric_cells(resp), _shop_cells(5, 5, 5, 5, 6, 6))
    assert not kinds(resp, "degenerate_reaggregation")


@MODULE_LOOP
async def test_a_written_twin_makes_a_defaulted_inner_resolve_as_written(shop: SlayerQueryEngine) -> None:
    resp = await _shop(shop, _mt(f"max(sum(customers.spend)) + max({_at_query_grain('sum(customers.spend)')})"))
    _assert_cells(_metric_cells(resp), {cell: 2 * v for cell, v in SHOP_SPEND.items()})
    assert SHOP_SPEND_INNER not in warned_metrics(resp, "associated")
    assert len(kinds(resp, "degenerate_reaggregation")) == 1


@MODULE_LOOP
@pytest.mark.parametrize("condition", ["time_shift(sum(items.qty), -1) > 0", "sum(items.qty) > 2"],
                         ids=["transform", "aggregate"])
async def test_an_aggregations_filter_clause_stays_row_level(shop: SlayerQueryEngine, condition: str) -> None:
    metrics = [_mt(f"max(sum(items.qty)) FILTER (WHERE {condition})")]
    with pytest.raises(AggregationFilterError) as ei:
        await run(shop, population="orders", dimensions=[R], time_dimensions=TD, metrics=metrics)
    assert "needs a row-level condition" in str(ei.value)


@pytest.mark.parametrize("metric", [
    f"max({BARE})", f"weighted_avg({A}, weight={BARE})", f"max({BARE} + rank({BARE}, direction='desc'))",
    f"sum(max({BARE}, partition_by={R}))", f"max(coalesce({BARE}, 0))",
], ids=["source", "parameter", "beside-a-transform", "nested", "scalar-wrapped"])
def test_every_aggregation_input_takes_the_defaulted_query_grain(metric: str) -> None:
    inners = [k for k in _metric_aggregates(_elaborated(metric)) if k.agg == "sum" and k.source == AMOUNT]
    assert inners
    assert {k.partition_keys for k in inners} == {Grain.of([REGION, CITY])}
    assert all(k.grain_defaulted for k in inners)
