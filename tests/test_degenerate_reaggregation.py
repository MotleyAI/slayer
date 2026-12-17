"""A degenerate re-aggregation reads its operand's value in every cell (spec: queries/semantics).

Three-dataset seed of ``test_transform_operand_grain``: cells North Jan-Apr, South Jan and Mar. Order 4, alone in
North April, has no ``items`` rows, so ``CZ`` reads 5, 1, 4, 0, 5, 6 there and its operand dataset lacks that cell.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import AssociationError, ReaggregationError
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2015_fixtures import MONTHS, by_bucket, spine_engine, spine_query
from tests._dev2212_fixtures import BACKENDS, DS, kinds, q, rows, run, seed_engine, table, warned_metrics
from tests._engine_helpers import seeded_exec_engine
from tests.test_transform_operand_grain import (
    MONTH,
    SHOP_KEYS,
    SHOP_TABLES,
    TD,
    R,
    _assert_cells,
    _by,
    _mt,
    _shop_cells,
    shop_datasets,
)

G = f"partition_by=[{R}, {MONTH}]"
CZ = "coalesce(sum(items.qty), 0)"
CZG = f"coalesce(sum(items.qty, {G}), 0)"
#: Region-grained, reading 0 for North and 6 for South.
Z = "coalesce(sum(items.qty, partition_by=orders.region) FILTER (WHERE items.qty > 5), 0)"
AMOUNT = "sum(orders.amount)"
SEED: dict[str, Any] = {"population": "orders", "dimensions": [R], "time_dimensions": TD}
NORTH_APRIL = ("North", "2025-04")

CZ_CELLS = _shop_cells(5, 1, 4, 0, 5, 6)
AMOUNT_CELLS = _shop_cells(30, 70, 70, 35, 50, 60)
WITH_ITEMS = {cell: v for cell, v in CZ_CELLS.items() if cell != NORTH_APRIL}

EMPTIES = TableSpec(name="empties", columns=[("id", "INT"), ("amount", "DOUBLE")], rows=[])


def _datasets() -> list[SlayerDataset]:
    customers, orders, items = shop_datasets()
    saved = [DatasetMetric(name="qty_peak", expression=f"max({CZ})"), DatasetMetric(name="qty_floor", expression=CZ)]
    empties = SlayerDataset(name="empties", sql_table="empties", data_source=DS,
                            fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                                    DatasetField(name="amount", datatype=DataType.FLOAT)])
    return [customers, orders.model_copy(update={"metrics": [*orders.metrics, *saved]}), items, empties]


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@contextlib.asynccontextmanager
async def _engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, [*SHOP_TABLES, EMPTIES]),
                                  datasets=_datasets()) as (eng, _):
        yield eng


def _metrics(metrics: tuple[Any, ...]) -> list[Any]:
    return [_mt(m) if isinstance(m, str) else m for m in metrics]


async def _seed(backend: str, *metrics: Any, **kw: Any) -> SlayerResponse:
    """A query on the seed; a metric given as text is aliased ``m``."""
    async with _engine(backend) as eng:
        return await run(eng, **{**SEED, "metrics": _metrics(metrics), **kw})


def _cells(resp: SlayerResponse, name: str = "m") -> dict:
    return _by(resp, SHOP_KEYS, name)


def _value(key: str, v: Any) -> Any:
    if v is None or isinstance(v, str) and not key.endswith("ordered_at"):
        return v
    return str(v)[:7] if key.endswith("ordered_at") else round(float(v), 6)


def _rows(resp: SlayerResponse, *, ordered: bool = False) -> list[tuple]:
    """Every row of ``resp`` as a tuple, months as ``YYYY-MM``; sorted unless ``ordered``."""
    out = [tuple(_value(k, v) for k, v in row.items()) for row in resp.data]
    return out if ordered else sorted(out, key=repr)


def _degenerate(resp: SlayerResponse) -> list[str]:
    return [w.metric for w in kinds(resp, "degenerate_reaggregation")]


# --------------------------------------------------------------------------- #
# Each aggregation over the cell's one row
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("metric", [f"max({CZ})", f"min({CZ})", f"sum({CZ})", f"avg({CZ})", f"median({CZ})",
                                    f"max({CZG}, {G})"],
                         ids=["max", "min", "sum", "avg", "median", "grain-written"])
async def test_a_value_aggregation_reads_the_operands_value(backend: str, metric: str) -> None:
    resp = await _seed(backend, metric)
    _assert_cells(_cells(resp), CZ_CELLS)
    assert _degenerate(resp) == ["m"]


@pytest.mark.parametrize(("metric", "expected"), [
    (f"count({CZ})", _shop_cells(1, 1, 1, 1, 1, 1)),
    (f"count_distinct({CZ})", _shop_cells(1, 1, 1, 1, 1, 1)),
    ("count(sum(items.qty))", _shop_cells(1, 1, 1, 0, 1, 1)),
    ("count_distinct(sum(items.qty))", _shop_cells(1, 1, 1, 0, 1, 1)),
    ("max(count(items.*))", _shop_cells(2, 1, 1, 0, 1, 1)),
], ids=["count", "count-distinct", "count-of-null", "count-distinct-of-null", "max-of-count"])
async def test_the_count_family_counts_the_cells_one_row(backend: str, metric: str, expected: dict) -> None:
    _assert_cells(_cells(await _seed(backend, metric)), expected)


@pytest.mark.parametrize(("metric", "expected"), [
    ("max(sum(items.qty))", _shop_cells(5, 1, 4, None, 5, 6)),
    ("max(sum(items.qty) + sum(customers.spend))", _shop_cells(15, 21, 14, None, 45, 26)),
], ids=["bare", "two-datasets"])
async def test_a_null_operand_value_stays_null(backend: str, metric: str, expected: dict) -> None:
    _assert_cells(_cells(await _seed(backend, metric)), expected)


async def test_a_custom_aggregation_reads_its_formula_over_the_one_row(backend: str) -> None:
    _assert_cells(_cells(await _seed(backend, f"wsum({CZ}, weight=count(orders.*))")), CZ_CELLS)


@pytest.mark.parametrize("pick", ["first", "last"])
async def test_a_ranked_aggregation_at_its_operands_grain_is_degenerate(backend: str, pick: str) -> None:
    resp = await _seed(backend, f"{pick}({CZ}, {AMOUNT})")
    _assert_cells(_cells(resp), CZ_CELLS)
    assert _degenerate(resp) == ["m"]


async def test_a_ranked_aggregation_dropping_its_key_keeps_its_values(backend: str) -> None:
    resp = await _seed(backend, f"last({CZ})")
    _assert_cells(_cells(resp), _shop_cells(4, 4, 4, 4, 6, 6))
    assert not _degenerate(resp)


async def test_a_coarser_constituent_is_read_in_the_cell(backend: str) -> None:
    by_region = "sum(orders.amount, partition_by=orders.region)"
    resp = await _seed(backend, _mt(f"max({CZ} + {by_region})"), _mt(f"{CZ} + {by_region}", "operand"))
    _assert_cells(_cells(resp), _shop_cells(210, 206, 209, 205, 115, 116))
    assert _cells(resp) == _cells(resp, "operand")


# --------------------------------------------------------------------------- #
# Every reading position: the form over ``max(CZ)`` equals the form over ``CZ``
# --------------------------------------------------------------------------- #
X = {"max": f"max({CZ})", "bare": CZ}
X_WRITTEN = {"max": f"max({CZG}, {G})", "bare": CZG}
X_SAVED = {"max": "orders.qty_peak", "bare": "orders.qty_floor"}
X_DIMENSION = {"max": f"max({Z}, partition_by=orders.region)", "bare": Z}
BY_VALUE = [{"field": "v", "direction": "asc", "nulls": "last"}, {"field": R, "direction": "asc"}]


def _on_seed(metric: str, **kw: Any) -> dict[str, Any]:
    return {**SEED, "metrics": [_mt(metric)], **kw}


def _two_stages(form: str) -> list:
    return [q(name="s1", **SEED, metrics=[_mt(X[form], "v")]),
            q(population="s1", dimensions=["s1.region"],
              metrics=[_mt("sum(s1.v)", "total"), _mt("count(s1.v)", "non_null"), _mt("count(*)", "n")])]


Position = Callable[[str], Any]
POSITIONS: dict[str, Position] = {
    "metric": lambda f: _on_seed(X[f]),
    "arithmetic": lambda f: _on_seed(f"{X[f]} + 1"),
    "scalar-function": lambda f: _on_seed(f"coalesce({X[f]}, -1)"),
    "measure-filter": lambda f: _on_seed(AMOUNT, filter=[f"{X[f]} = 0"]),
    "order-key": lambda f: {**SEED, "metrics": [_mt(AMOUNT), _mt(X[f], "v")], "order": BY_VALUE},
    "undeclared-order-key": lambda f: _on_seed(AMOUNT, order=[{**BY_VALUE[0], "field": X[f]}, BY_VALUE[1]]),
    "row-mixed-source": lambda f: _on_seed(f"sum(orders.amount + {X[f]})"),
    "aggregation-parameter": lambda f: _on_seed(f"weighted_avg(orders.amount, weight={X[f]} + 1)"),
    "nested": lambda f: _on_seed(f"sum({X[f]})"),
    "constituent": lambda f: _on_seed(
        f"avg({X_WRITTEN[f]} + sum(orders.amount, {G}), partition_by=orders.region)"),
    "computed-dimension": lambda f: {"population": "orders", "metrics": [_mt(AMOUNT)],
                                     "dimensions": [{"field": X_DIMENSION[f], "alias": "d"}]},
    "saved-metric": lambda f: _on_seed(X_SAVED[f]),
    "later-stage": _two_stages,
}
ORDERED = {"order-key", "undeclared-order-key"}


async def _read(eng: SlayerQueryEngine, query: Any) -> SlayerResponse:
    return await (eng.execute(query) if isinstance(query, list) else run(eng, **query))


@pytest.mark.parametrize("position", list(POSITIONS))
async def test_every_reading_position_reads_the_operands_value(backend: str, position: str) -> None:
    async with _engine(backend) as eng:
        wrapped = await _read(eng, POSITIONS[position]("max"))
        operand = await _read(eng, POSITIONS[position]("bare"))
    ordered = position in ORDERED
    assert wrapped.data
    assert _rows(wrapped, ordered=ordered) == _rows(operand, ordered=ordered)


@pytest.mark.parametrize(("position", "north_april"), [
    ("arithmetic", 1), ("scalar-function", 0), ("row-mixed-source", 35), ("aggregation-parameter", 35),
    ("nested", 0), ("constituent", 53.75), ("saved-metric", 0),
])
async def test_a_reading_position_pins_north_april(backend: str, position: str, north_april: float) -> None:
    async with _engine(backend) as eng:
        resp = await _read(eng, POSITIONS[position]("max"))
    got = _cells(resp)
    assert len(got) == 6
    assert got[NORTH_APRIL] == pytest.approx(north_april)


async def test_a_measure_filter_keeps_the_cell_reading_zero(backend: str) -> None:
    resp = await _seed(backend, AMOUNT, filters=[f"max({CZ}) = 0"])
    assert _cells(resp) == {NORTH_APRIL: 35.0}


async def test_an_order_key_sorts_the_cell_by_its_value(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await _read(eng, POSITIONS["undeclared-order-key"]("max"))
    # by CZ then region: 0, 1, 4, 5 (North), 5 (South), 6
    assert [r["m"] for r in resp.data] == [35.0, 70.0, 70.0, 30.0, 50.0, 60.0]
    assert _rows(resp, ordered=True)[0][:2] == NORTH_APRIL


async def test_a_saved_metric_reads_the_value(backend: str) -> None:
    _assert_cells(_cells(await _seed(backend, "orders.qty_peak")), CZ_CELLS)


async def test_a_later_stage_reads_the_value(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await eng.execute(_two_stages("max"))
    assert table(resp, "s1.region", "total", "non_null", "n") == rows(("North", 10, 4, 4), ("South", 11, 2, 2))


async def test_a_computed_dimension_reads_the_value(backend: str) -> None:
    async with _engine(backend) as eng:
        for form in ("max", "bare"):
            resp = await _read(eng, POSITIONS["computed-dimension"](form))
            assert table(resp, "d", "m") == rows((0, 205), (6, 110)), form


async def test_one_value_in_every_position_of_one_query(backend: str) -> None:
    resp = await _seed(backend, _mt(f"max({CZ})", "a"), _mt(f"max({CZ}) + 1", "b"),
                       _mt(f"sum(orders.amount + max({CZ}))", "c"))
    _assert_cells(_cells(resp, "a"), CZ_CELLS)
    _assert_cells(_cells(resp, "b"), {cell: v + 1 for cell, v in CZ_CELLS.items()})
    _assert_cells(_cells(resp, "c"), {cell: v + AMOUNT_CELLS[cell] for cell, v in CZ_CELLS.items()})


# --------------------------------------------------------------------------- #
# Populations: the one row adds no operand cell and no supplied row
# --------------------------------------------------------------------------- #
INFERRED: dict[str, Any] = {"dimensions": [R], "time_dimensions": TD}


async def test_inferred_alone_the_cell_is_absent(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await run(eng, **INFERRED, metrics=[_mt(f"max({CZ})")])
    _assert_cells(_cells(resp), WITH_ITEMS)
    assert resp.row_sources == ["items"]


async def test_inferred_beside_a_sibling_the_cell_reads_the_value(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await run(eng, **INFERRED, metrics=[_mt(f"max({CZ})"), _mt(AMOUNT, "amount")])
    _assert_cells(_cells(resp), CZ_CELLS)
    _assert_cells(_cells(resp, "amount"), AMOUNT_CELLS)
    assert resp.row_sources == ["items", "orders"]


@pytest.mark.parametrize("occurrence", [
    {"order": [{"field": f"max({CZ})", "direction": "asc"}]}, {"filter": [f"max({CZ}) >= 0"]},
], ids=["order-only", "filter-only"])
async def test_an_inferred_filter_or_order_occurrence_supplies_no_row(backend: str, occurrence: dict) -> None:
    async with _engine(backend) as eng:
        resp = await run(eng, **INFERRED, metrics=[_mt("sum(items.qty)")], **occurrence)
    _assert_cells(_cells(resp), WITH_ITEMS)
    assert resp.row_sources == ["items"]


async def test_population_customers_reads_the_value(backend: str) -> None:
    _assert_cells(_cells(await _seed(backend, f"max({CZ})", population="customers")), CZ_CELLS)


async def test_population_items_has_no_such_cell(backend: str) -> None:
    _assert_cells(_cells(await _seed(backend, f"max({CZ})", population="items")), WITH_ITEMS)


async def test_a_field_filter_keeps_the_cells_one_row(backend: str) -> None:
    resp = await _seed(backend, _mt(f"max({CZ})"), _mt(f"sum(orders.amount + max({CZ}))", "mixed"),
                       filters=["orders.amount < 50"])
    assert _cells(resp) == {("North", "2025-01"): 5.0, NORTH_APRIL: 0.0}
    assert _cells(resp, "mixed") == {("North", "2025-01"): 35.0, NORTH_APRIL: 35.0}


@pytest.mark.parametrize(("metric", "expected"), [
    (f"max({CZ}) FILTER (WHERE orders.region = 'South')", _shop_cells(None, None, None, None, 5, 6)),
    (f"max({CZ}) FILTER (WHERE orders.region = 'none')", _shop_cells(*[None] * 6)),
    (f"count({CZ}) FILTER (WHERE orders.region = 'none')", _shop_cells(*[0] * 6)),
], ids=["south-only", "max-none", "count-none"])
async def test_an_outer_filter_rejecting_the_cell_gives_the_empty_value(backend: str, metric: str,
                                                                        expected: dict) -> None:
    _assert_cells(_cells(await _seed(backend, metric)), expected)


# --------------------------------------------------------------------------- #
# Reader shapes: dimensionless, keyless, spine, product anchor
# --------------------------------------------------------------------------- #
def _named(population: Optional[str]) -> dict[str, str]:
    return {} if population is None else {"population": population}


async def _single(eng: SlayerQueryEngine, metric: str, population: Optional[str]) -> Any:
    resp = await run(eng, metrics=[_mt(metric)], **_named(population))
    assert len(resp.data) == 1, resp.data
    return resp.data[0]["m"]


@pytest.mark.parametrize("inner", ["sum(items.qty) FILTER (WHERE items.qty > 100)",
                                   "sum(items.qty, partition_by=[]) FILTER (WHERE items.qty > 100)"],
                         ids=["ungrained", "keyless"])
async def test_a_dimensionless_query(backend: str, inner: str) -> None:
    async with _engine(backend) as eng:
        assert await _single(eng, f"max(coalesce({inner}, 0))", "orders") == 0


@pytest.mark.parametrize("population", ["empties", None], ids=["named", "omitted"])
async def test_a_keyless_re_aggregation_over_no_rows(backend: str, population: Optional[str]) -> None:
    operand = "coalesce(sum(empties.amount, partition_by=[]), 0)"
    async with _engine(backend) as eng:
        assert await _single(eng, operand, population) == 0
        assert await _single(eng, f"max({operand})", population) == 0


@pytest.mark.parametrize("population", ["orders", None], ids=["named", "omitted"])
async def test_a_keyless_re_aggregation_over_rows(backend: str, population: Optional[str]) -> None:
    operand = "coalesce(sum(orders.amount, partition_by=[]), 0)"
    async with _engine(backend) as eng:
        assert await _single(eng, operand, population) == 315
        assert await _single(eng, f"max({operand})", population) == 315


@pytest.mark.parametrize("population", [None, "customers"], ids=["inferred", "customers"])
async def test_a_spine_bucket_the_operands_home_does_not_reach(backend: str, population: Optional[str]) -> None:
    operand = "coalesce(sum(orders.amount), 0)"
    async with spine_engine(backend) as eng:
        got = [by_bucket(await eng.execute(spine_query(metrics=[_mt(metric, "v")], dimensions=["customers.region"],
                                                       **_named(population))), ["v"], by=["region"])
               for metric in (f"max({operand})", operand)]
    assert got[0] == got[1]
    # N orders in January and February, S in January; E, a customer with no order, only under the named population
    regions = "NS" if population is None else "NSE"
    assert set(got[0]) == {(g, k) for g in regions for k in MONTHS}
    assert got[0][("N", "2025-02")] == (70.0,)
    assert got[0][("S", "2025-02")] == (0.0,)


async def test_a_product_of_unrelated_dimension_groups(backend: str) -> None:
    operand = "coalesce(sum(orders.amount), 0)"
    dims = ["customers.region", "tickets.priority"]
    async with seed_engine(backend) as eng:
        got = [table(await run(eng, dimensions=dims, metrics=[_mt(metric, "v"), "customers.customer_count"]),
                     *dims, "v", "customers.customer_count")
               for metric in (f"max({operand})", operand)]
    assert got[0] == got[1]
    # NORTH has a customer and no order
    assert got[0] == rows(*((region, p, v, n) for region, v, n in (("EAST", 350, 2), ("NORTH", 0, 1), ("WEST", 300, 1))
                            for p in ("high", "low")))


@pytest.mark.parametrize(("outer", "north"), [("max", None), ("count", 0)], ids=["max", "count"])
async def test_a_product_dimension_broadcast_by_the_mode_is_not_degenerate(backend: str, outer: str,
                                                                           north: Optional[int]) -> None:
    dims = ["customers.region", "tickets.priority"]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=dims, to_many_handling="broadcast",
                         metrics=[_mt(f"{outer}(coalesce(sum(orders.amount), 0))", "v"), "customers.customer_count"])
    assert "v" in warned_metrics(resp, "broadcast")
    # NORTH has a customer and no order: no operand cell, so the empty value, as before
    assert {r["v"] for r in resp.data if r["customers.region"] == "NORTH"} == {north}


async def test_a_product_dimension_is_refused_in_error_mode(backend: str) -> None:
    metrics = [_mt("max(coalesce(sum(orders.amount), 0))", "v")]
    async with seed_engine(backend) as eng:
        with pytest.raises(AssociationError, match=r"unattributable dimension\(s\) .*tickets\.priority") as ei:
            await run(eng, dimensions=["customers.region", "tickets.priority"], to_many_handling="error",
                      metrics=metrics)
    assert "metric 'v'" in str(ei.value)


async def test_a_product_of_unrelated_dimension_groups_over_the_spine(backend: str) -> None:
    operand = "coalesce(sum(orders.amount), 0)"
    spine = [{"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}]
    async with seed_engine(backend) as eng:
        got = [by_bucket(await run(eng, dimensions=["customers.region", "tickets.priority"], time_dimensions=spine,
                                   metrics=[_mt(metric, "v"), "customers.customer_count"]),
                         ["v", "customers.customer_count"], by=["customers.region", "tickets.priority"])
               for metric in (f"max({operand})", operand)]
    assert got[0] == got[1]
    # WEST has no order in January
    assert got[0] == {(region, p, month): cell for (region, month), cell in {
        ("EAST", "2025-01"): (150.0, 2.0), ("EAST", "2025-02"): (200.0, 1.0),
        ("WEST", "2025-01"): (0.0, 0.0), ("WEST", "2025-02"): (300.0, 1.0),
    }.items() for p in ("high", "low")}


@pytest.mark.parametrize("dims", [
    ["customers.region", {"field": "tickets.priority", "alias": "region"}],
    [{"field": "tickets.priority", "alias": "region"}, "customers.region"],
], ids=["alias-second", "alias-first"])
async def test_a_product_over_the_spine_keeps_a_dimension_aliased_as_the_others_name(
    backend: str, dims: list[Any],
) -> None:
    spine = [{"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}]
    metrics = [_mt("max(coalesce(sum(orders.amount), 0))", "v")]
    async with seed_engine(backend) as eng:
        plain = await run(eng, dimensions=["customers.region", "tickets.priority"], time_dimensions=spine,
                          metrics=metrics)
        aliased = await run(eng, dimensions=dims, time_dimensions=spine, metrics=metrics)
    # Exact result keys: ``region`` is a suffix of ``customers.region``.
    cells = [sorted((str(r["customers.region"]), str(r[other]), str(r["time_spine.timestamp"]), r["v"]) for r in d)
             for d, other in ((plain.data, "tickets.priority"), (aliased.data, "region"))]
    assert cells[1] == cells[0]
    assert {c[1] for c in cells[1]} == {"high", "low"}


# --------------------------------------------------------------------------- #
# Unchanged: the operand's cells, and the shapes that are not degenerate
# --------------------------------------------------------------------------- #
async def test_the_operands_cells_are_unchanged(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await run(eng, population="orders", dimensions=[R],
                         metrics=[_mt(f"avg({CZG})", "a"), _mt(f"count(max({CZG}, {G}))", "c")])
    # North April is no operand cell: North averages 5, 1, 4
    assert table(resp, R, "c") == rows(("North", 3), ("South", 2))
    assert {r[R]: r["a"] for r in resp.data} == {"North": pytest.approx(10 / 3), "South": pytest.approx(5.5)}


@pytest.mark.parametrize(("metric", "expected"), [
    (f"cumsum(max({CZ}))", _shop_cells(5, 6, 10, None, 5, 11)),
    (f"sum({CZ}, window='2m')", _shop_cells(5, 6, 5, 4, 5, 6)),
    (f"max({CZ}, window='2m')", _shop_cells(5, 5, 4, 4, 5, 6)),
    (f"max({CZ}, partition_by=orders.region)", _shop_cells(5, 5, 5, 5, 6, 6)),
], ids=["transform-domain", "windowed-sum", "windowed-max", "coarser-outer"])
async def test_a_shape_that_is_not_degenerate_keeps_its_values(backend: str, metric: str, expected: dict) -> None:
    _assert_cells(_cells(await _seed(backend, metric)), expected)


ASSOCIATED: dict[str, Any] = {"population": "orders", "dimensions": [R, "customers.id"],
                              "metrics": [_mt("max(coalesce(sum(items.qty, partition_by=orders.region), 0))")]}


@pytest.mark.parametrize("mode", [None, "associate"], ids=["default", "associate"])
async def test_a_dimension_resolved_by_the_mode_is_not_degenerate(backend: str, mode: Optional[str]) -> None:
    async with _engine(backend) as eng:
        resp = await run(eng, **ASSOCIATED, **({} if mode is None else {"to_many_handling": mode}))
    # customer 3's only North order has no items
    assert table(resp, R, "customers.id", "m") == rows(
        ("North", 1, 10), ("North", 2, 10), ("North", 3, None), ("South", 2, 11), ("South", 3, 11))
    assert warned_metrics(resp, "associated")
    assert not _degenerate(resp)


async def test_a_dimension_resolved_by_the_mode_is_refused_in_error_mode(backend: str) -> None:
    async with _engine(backend) as eng:
        with pytest.raises(ReaggregationError, match=r"customers\.id"):
            await run(eng, **ASSOCIATED, to_many_handling="error")


# --------------------------------------------------------------------------- #
# One producer per degenerate expression
# --------------------------------------------------------------------------- #
def _max_ctes(resp: SlayerResponse, backend: str) -> list[str]:
    """Aliases of the CTEs aggregating with ``MAX``: the only ``MAX`` in these queries is the re-aggregation."""
    tree = sqlglot.parse_one(resp.sql or "", read=backend)
    return [cte.alias for cte in tree.find_all(exp.CTE) if cte.this.find(exp.Max) is not None]


@pytest.mark.parametrize("second", [f"max({CZ}) + 1", f"sum(orders.amount + max({CZ}))"],
                         ids=["two-metrics", "both-phases"])
async def test_one_degenerate_expression_renders_one_producer(backend: str, second: str) -> None:
    resp = await _seed(backend, _mt(f"max({CZ})", "a"), _mt(second, "b"))
    assert _cells(resp, "a")[NORTH_APRIL] == 0
    assert len(_max_ctes(resp, backend)) == 1, _max_ctes(resp, backend)
