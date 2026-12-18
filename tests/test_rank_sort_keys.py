"""Rank-family transforms take several sort keys (spec: queries/transforms › Rank-family transforms take several sort
keys; › Rank-family ordering direction; › Rank-family NULL inputs rank NULL; queries/measure-naming › Rank-family sort
keys spelled with their directions)."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core import errors as core_errors
from slayer.core.formula import _parse_formula
from slayer.core.keys import FieldKey, TransformKey, ValueKey
from slayer.core.models import Aggregation, DatasetMetric
from slayer.core.query import QueryMetric
from slayer.core.scope import DatasetScope
from slayer.core.syntax import metric_dependency_problems, parse_expr
from slayer.engine.binding import bind_expr
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.naming import derived_key, name_of_key, name_of_parsed

from tests._dev1847_fixtures import (
    _SALES_ROWS_WIDE,
    chain_q,
    corders_dataset,
    customers_dataset,
    dev1847_datasets,
    gen,
    make_exec_engine,
    regions_dataset,
    rows_by,
    sales_dataset,
    sales_q,
)
from tests._osi_export_fixtures import customers, orders, slayer_metric
from tests._osi_export_helpers import all_metrics, carries, dataset, export_datasets, make_env, mentions, reimport, stored
from tests._rank_direction_fixtures import (
    DENSE_AMOUNT_QUANTITY,
    DIALECTS,
    MAX_TIE_RANK,
    NESTED_RANK,
    NTILE2_DESC,
    NTILE_TIE_ASC_CITY,
    NTILE_TIE_DESC_CITY,
    NULL_FIRST_KEY_RANK,
    NULL_LATER_KEY_ASC,
    NULL_LATER_KEY_DESC,
    PERCENT_RANK_DESC,
    RATIO_RANK,
    REGION_TOTALS,
    TIE_RANK_ASC_CITY,
    TIE_RANK_DESC_CITY,
    WEIGHTED_TIE_RANK,
    cell_sums,
    rank_windows,
    sort_ntile,
    sort_rank,
)

TIE = "rank(order_by=[desc(sum(sales.amount)), asc(sales.city)], partition_by=sales.region)"
REGION_CITY = ["sales.region", "sales.city"]


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request):
    async for e in make_exec_engine(request=request):
        yield e


def _sales_with(*, metric: str | None = None, aggregation: Aggregation | None = None):
    model = sales_dataset()
    if metric is not None:
        model.metrics = [DatasetMetric(name="saved_rank", expression=metric)]
    if aggregation is not None:
        model.aggregations.append(aggregation)
    return [model, regions_dataset(), customers_dataset(), corders_dataset()]


@pytest.fixture(params=["sqlite", "duckdb"])
async def saved_tie_engine(request):
    async for e in make_exec_engine(request=request, datasets=_sales_with(metric=TIE)):
        yield e


#: A customers metric whose first key ties every region, so the later key alone decides.
CUSTOMER_TIE = ("rank(order_by=[asc(min(customers.region_id) / min(customers.region_id)), "
                "desc(customers.region_id)])")


@pytest.fixture(params=["sqlite", "duckdb"])
async def saved_customer_tie_engine(request):
    customers_model = customers_dataset()
    customers_model.metrics = [DatasetMetric(name="saved_rank", expression=CUSTOMER_TIE)]
    datasets = [sales_dataset(), regions_dataset(), customers_model, corders_dataset()]
    async for e in make_exec_engine(request=request, datasets=datasets):
        yield e


@pytest.fixture(params=["sqlite", "duckdb"])
async def saved_malformed_engine(request):
    async for e in make_exec_engine(request=request, datasets=_sales_with(metric="rank(order_by=[sum(sales.amount)])")):
        yield e


@pytest.fixture(params=["sqlite", "duckdb"])
async def saved_bare_desc_engine(request):
    async for e in make_exec_engine(request=request, datasets=_sales_with(metric="desc(sum(sales.amount))")):
        yield e


@pytest.fixture(params=["sqlite", "duckdb"])
async def desc_aggregation_engine(request):
    agg = Aggregation(name="desc", expression="MAX({value})")
    async for e in make_exec_engine(request=request, datasets=_sales_with(aggregation=agg)):
        yield e


def _m(expression: str, name: str = "r") -> QueryMetric:
    return QueryMetric(metric=expression, alias=name)


def _by_region(resp, name: str = "r") -> dict:
    return {k[0]: v[name] for k, v in rows_by(resp, "sales.region").items()}


def _by_cell(resp, name: str = "r") -> dict:
    return {k: v[name] for k, v in rows_by(resp, *REGION_CITY).items()}


def _approx(d: dict) -> dict:
    return {k: (None if v is None else pytest.approx(v)) for k, v in d.items()}


def _bind(expression: str) -> ValueKey:
    models = dev1847_datasets()
    bundle = ResolvedSourceBundle(dialect="postgres", population=models[0], referenced_datasets=models[1:])
    return bind_expr(parse_expr(expression), scope=DatasetScope(population=models[0]), bundle=bundle).value_key


def _rank_key(expression: str) -> TransformKey:
    key = _bind(expression)
    assert isinstance(key, TransformKey), key
    return key


def _metric_columns(resp) -> list[str]:
    return [c for c in resp.columns if c not in REGION_CITY]


async def _refused(engine, query) -> str:
    """The ``TransformArgumentError`` message ``query`` fails with, before any SQL, dry-run or not."""
    messages = set()
    for dry_run in (True, False):
        with pytest.raises(core_errors.TransformArgumentError) as ei:
            await engine.execute(query, dry_run=dry_run)
        messages.add(str(ei.value))
    [msg] = messages
    return msg


# --------------------------------------------------------------------------- #
# The oracles, re-derived from the fixture rows.
# --------------------------------------------------------------------------- #
class TestOracleSelfCheck:
    amounts = cell_sums(lambda r: (r[1], r[2]))
    quantities = cell_sums(lambda r: (r[1], r[2]), column=5)

    def test_tie_break(self):
        values = {k: (a, k[1]) for k, a in self.amounts.items()}
        assert sort_rank(values, descending=(True, False)) == TIE_RANK_ASC_CITY
        assert sort_rank(values, descending=(True, True)) == TIE_RANK_DESC_CITY
        assert sort_ntile(values, n=2, descending=(True, True)) == NTILE_TIE_DESC_CITY
        assert sort_ntile(values, n=2, descending=(True, False)) == NTILE_TIE_ASC_CITY

    def test_measure_and_formula_keys(self):
        both = {k: (a, self.quantities[k]) for k, a in self.amounts.items()}
        assert sort_rank(both, descending=(True, True), dense=True) == DENSE_AMOUNT_QUANTITY
        ratio = {k: (None if a is None else a / self.quantities[k], k[1]) for k, a in self.amounts.items()}  # type: ignore[operator]
        assert sort_rank(ratio, descending=(True, False)) == RATIO_RANK

    def test_nested_first_key(self):
        inner = sort_rank({k: (a,) for k, a in self.amounts.items()}, descending=(True,))
        nested = {k: (inner[k], k[1]) for k in self.amounts}
        assert sort_rank(nested, descending=(False, False), part=lambda _: None) == NESTED_RANK

    def test_max_of_the_tie_break(self):
        regions = {r for r, _c in TIE_RANK_ASC_CITY}
        got = {r: max((v for (rr, _c), v in TIE_RANK_ASC_CITY.items() if rr == r and v is not None), default=None)
               for r in regions}
        assert got == MAX_TIE_RANK

    def test_weighted_tie_rank(self):
        """A rank weight is its operand-grain cell's rank, broadcast to the cell's rows."""
        regions = cell_sums(lambda r: (r[1],))
        ranks = sort_rank({k: (regions[(k[0],)], a) for k, a in self.amounts.items()}, descending=(False, True),
                          part=lambda _: None)
        weighted = [(r[4], ranks[(r[1], r[2])]) for r in _SALES_ROWS_WIDE if r[4] is not None]
        assert sum(a * w for a, w in weighted) / sum(w for _a, w in weighted) == pytest.approx(WEIGHTED_TIE_RANK)  # type: ignore[operator]

    def test_descending_ntile_and_percent_rank(self):
        flat ={(None, r): (v,) for r, v in REGION_TOTALS.items()}
        assert {k[1]: v for k, v in sort_ntile(flat, n=2, descending=(True,)).items()} == NTILE2_DESC
        ranks = sort_rank(flat, descending=(True,))
        assert {k[1]: None if v is None else (v - 1) / 3 for k, v in ranks.items()} == _approx(PERCENT_RANK_DESC)

    def test_null_keys(self):
        cells = list(self.amounts)
        flat = lambda _k: None  # noqa: E731
        assert sort_rank({k: (k[1], k[0]) for k in cells}, descending=(False, False), part=flat) == NULL_FIRST_KEY_RANK
        assert sort_rank({k: (k[0], k[1]) for k in cells}, descending=(False, False), part=flat) == NULL_LATER_KEY_ASC
        assert sort_rank({k: (k[0], k[1]) for k in cells}, descending=(False, True), part=flat) == NULL_LATER_KEY_DESC


# --------------------------------------------------------------------------- #
# Executed values.
# --------------------------------------------------------------------------- #
class TestSortKeyValues:
    @pytest.mark.parametrize(("city", "want"), [("asc", TIE_RANK_ASC_CITY), ("desc", TIE_RANK_DESC_CITY)])
    async def test_tie_break_orders_tied_cells(self, engine, city, want):
        formula = f"rank(order_by=[desc(sum(sales.amount)), {city}(sales.city)], partition_by=sales.region)"
        resp = await engine.execute(sales_q(dimensions=REGION_CITY, metrics=[_m(formula)]))
        assert _by_cell(resp) == want

    async def test_top_n_per_group_with_tie_break(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=REGION_CITY, metrics=[_m("sum(sales.amount)", "a")], filters=[f"{TIE} <= 2"]))
        assert set(_by_cell(resp, "a")) == {k for k, v in TIE_RANK_ASC_CITY.items() if v is not None and v <= 2}
        one_key = await engine.execute(sales_q(
            dimensions=REGION_CITY, metrics=[_m("sum(sales.amount)", "a")],
            filters=["rank(sum(sales.amount), partition_by=sales.region, direction='desc') <= 2"]))
        assert {c for r, c in _by_cell(one_key, "a") if r == "East"} == {"Zeta", "Delta", "Epsilon"}
        assert {c for r, c in _by_cell(resp, "a") if r == "East"} == {"Zeta", "Delta"}

    async def test_measure_breaks_the_tie(self, engine):
        formula = "dense_rank(order_by=[desc(sum(sales.amount)), desc(sum(sales.quantity))], partition_by=sales.region)"
        resp = await engine.execute(sales_q(dimensions=REGION_CITY, metrics=[_m(formula)]))
        assert _by_cell(resp) == DENSE_AMOUNT_QUANTITY

    async def test_formula_first_key(self, engine):
        formula = ("rank(order_by=[desc(sum(sales.amount) / sum(sales.quantity)), asc(sales.city)], "
                   "partition_by=sales.region)")
        resp = await engine.execute(sales_q(dimensions=REGION_CITY, metrics=[_m(formula)]))
        assert _by_cell(resp) == RATIO_RANK

    async def test_nested_transform_first_key(self, engine):
        formula = ("rank(order_by=[asc(rank(sum(sales.amount), partition_by=sales.region, direction='desc')), "
                   "asc(sales.city)])")
        resp = await engine.execute(sales_q(dimensions=REGION_CITY, metrics=[_m(formula)]))
        assert _by_cell(resp) == NESTED_RANK

    @pytest.mark.parametrize(("ntile", "percent_rank"), [
        pytest.param("ntile(n=2, order_by=[desc(sum(sales.amount))])",
                     "percent_rank(order_by=[desc(sum(sales.amount))])", id="order_by"),
        pytest.param("ntile(sum(sales.amount), n=2, direction='desc')",
                     "percent_rank(sum(sales.amount), direction='desc')", id="direction"),
    ])
    async def test_descending_ntile_and_percent_rank(self, engine, ntile, percent_rank):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"], metrics=[_m(ntile, "nt"), _m(percent_rank, "pr")]))
        assert _by_region(resp, "nt") == NTILE2_DESC
        assert _by_region(resp, "pr") == _approx(PERCENT_RANK_DESC)

    @pytest.mark.parametrize(("city", "want"), [("desc", NTILE_TIE_DESC_CITY), ("asc", NTILE_TIE_ASC_CITY)])
    async def test_tie_break_decides_the_ntile_bucket(self, engine, city, want):
        formula = f"ntile(n=2, order_by=[desc(sum(sales.amount)), {city}(sales.city)], partition_by=sales.region)"
        resp = await engine.execute(sales_q(dimensions=REGION_CITY, metrics=[_m(formula)]))
        assert _by_cell(resp) == want

    async def test_an_aggregation_named_desc_never_shadows_the_sort_item(self, desc_aggregation_engine):
        resp = await desc_aggregation_engine.execute(sales_q(dimensions=REGION_CITY, metrics=[_m(TIE)]))
        assert _by_cell(resp) == TIE_RANK_ASC_CITY


class TestEveryPosition:
    async def test_saved_metric(self, saved_tie_engine):
        resp = await saved_tie_engine.execute(sales_q(dimensions=REGION_CITY, metrics=["sales.saved_rank"]))
        assert _by_cell(resp, "sales.saved_rank") == TIE_RANK_ASC_CITY

    async def test_saved_metric_read_through_a_join(self, saved_customer_tie_engine):
        resp = await saved_customer_tie_engine.execute(chain_q(
            dimensions=["customers.region_id"], metrics=["customers.saved_rank"]))
        assert {r["customers.region_id"]: r["customers.saved_rank"] for r in resp.data} == {1: 2, 2: 1}

    async def test_order_key(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=REGION_CITY, metrics=[_m("sum(sales.amount)", "a")], filters=["sales.region <> 'Void'"],
            order=[{"field": TIE, "direction": "asc"}, {"field": "sum(sales.amount)", "direction": "desc"}]))
        amounts = cell_sums(lambda r: (r[1], r[2]))
        want = sorted((k for k in TIE_RANK_ASC_CITY if k[0] != "Void"),
                      key=lambda k: (TIE_RANK_ASC_CITY[k], -(amounts[k] or 0.0)))
        assert [(r["sales.region"], r["sales.city"]) for r in resp.data] == want

    async def test_computed_dimension(self, engine):
        formula = ("rank(order_by=[desc(sum(sales.amount, partition_by=[sales.region, sales.city])), "
                   "asc(sales.city)], partition_by=sales.region)")
        resp = await engine.execute(sales_q(
            dimensions=[*REGION_CITY, {"field": formula, "alias": "rk"}], metrics=[_m("sum(sales.amount)", "a")]))
        assert {k[:2]: k[2] for k in rows_by(resp, *REGION_CITY, "rk")} == TIE_RANK_ASC_CITY

    async def test_aggregation_source(self, engine):
        formula = ("max(rank(order_by=[desc(sum(sales.amount, partition_by=[sales.region, sales.city])), "
                   "asc(min(sales.city, partition_by=[sales.region, sales.city]))], partition_by=sales.region))")
        resp = await engine.execute(sales_q(dimensions=["sales.region"], metrics=[_m(formula)]))
        assert _by_region(resp) == MAX_TIE_RANK

    async def test_aggregation_parameter(self, engine):
        formula = ("weighted_avg(sales.amount, weight=rank(order_by=[asc(sum(sales.amount, partition_by=sales.region)), "
                   "desc(sum(sales.amount, partition_by=[sales.region, sales.city]))]))")
        [row] = (await engine.execute(sales_q(metrics=[_m(formula, "w")]))).data
        assert float(row["w"]) == pytest.approx(WEIGHTED_TIE_RANK)


# --------------------------------------------------------------------------- #
# NULL sort keys.
# --------------------------------------------------------------------------- #
class TestNullSortKeys:
    async def test_null_first_key_ranks_null(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=REGION_CITY, metrics=[_m("rank(order_by=[asc(sales.city), asc(sales.region)])")]))
        assert _by_cell(resp) == NULL_FIRST_KEY_RANK

    @pytest.mark.parametrize(("city", "want"), [("asc", NULL_LATER_KEY_ASC), ("desc", NULL_LATER_KEY_DESC)])
    async def test_null_later_key_sorts_as_the_largest_value(self, engine, city, want):
        resp = await engine.execute(sales_q(
            dimensions=REGION_CITY, metrics=[_m(f"rank(order_by=[asc(sales.region), {city}(sales.city)])")]))
        assert _by_cell(resp) == want


# --------------------------------------------------------------------------- #
# Binding: one canonical value per rank.
# --------------------------------------------------------------------------- #
class TestIdentity:
    @pytest.mark.parametrize("spellings", [
        ["rank(sum(sales.amount), direction='desc')", "rank(order_by=[desc(sum(sales.amount))])",
         "rank(order_by=desc(sum(sales.amount)))"],
        ["dense_rank(sum(sales.amount), direction='asc')", "dense_rank(order_by=[asc(sum(sales.amount))])"],
        ["ntile(sum(sales.amount), n=2)", "ntile(sum(sales.amount), n=2, direction='asc')",
         "ntile(n=2, order_by=[asc(sum(sales.amount))])"],
        ["ntile(sum(sales.amount), n=2, direction='desc')", "ntile(n=2, order_by=[desc(sum(sales.amount))])"],
        ["percent_rank(sum(sales.amount))", "percent_rank(sum(sales.amount), direction='asc')",
         "percent_rank(order_by=[asc(sum(sales.amount))])"],
        ["percent_rank(sum(sales.amount), direction='desc')", "percent_rank(order_by=desc(sum(sales.amount)))"],
    ])
    def test_spellings_bind_identically(self, spellings):
        keys = [_rank_key(s) for s in spellings]
        assert all(k == keys[0] for k in keys), keys
        assert len({hash(k) for k in keys}) == 1

    def test_canonical_shape(self):
        key = _rank_key("rank(order_by=[desc(sum(sales.amount)), asc(sales.city)])")
        assert key.input == _bind("sum(sales.amount)")
        assert key.order == (_bind("sales.city"),)
        assert key.descending == (True, False)
        assert "direction" not in dict(key.kwargs)
        assert key.order[0] in key.children()

    def test_one_key_shape(self):
        key = _rank_key("ntile(sum(sales.amount), n=4)")
        assert (key.order, key.descending) == ((), (False,))
        assert "direction" not in dict(key.kwargs)

    def test_other_transforms_carry_no_sort_keys(self):
        key = _rank_key("cumsum(sum(sales.amount))")
        assert (key.order, key.descending) == ((), ())

    def test_map_children_reaches_later_keys(self):
        key = _rank_key("rank(order_by=[desc(sum(sales.amount)), asc(sales.city)])")
        city, region = _bind("sales.city"), _bind("sales.region")
        mapped = key.map_children(lambda k: region if k == city else k)
        assert isinstance(mapped, TransformKey)
        assert mapped.order == (region,)
        assert mapped == _rank_key("rank(order_by=[desc(sum(sales.amount)), asc(sales.region)])")

    def test_different_items_stay_distinct(self):
        formulas = [
            "rank(order_by=[desc(sum(sales.amount)), asc(sales.city)])",
            "rank(order_by=[desc(sum(sales.amount)), desc(sales.city)])",
            "rank(order_by=[asc(sales.city), desc(sum(sales.amount))])",
            "rank(order_by=[desc(sum(sales.amount)), asc(sales.city), asc(sales.city)])",
            "rank(order_by=[desc(sum(sales.amount))])",
        ]
        assert len({_rank_key(f) for f in formulas}) == len(formulas)

    def test_later_key_reads_are_field_keys(self):
        key = _rank_key("ntile(n=2, order_by=[asc(sum(sales.amount)), desc(sales.city)])")
        assert key.order == (FieldKey(path=(), leaf="city"),)
        assert key.descending == (False, True)


class TestDeduplication:
    async def test_equal_spellings_merge(self, engine):
        resp = await engine.execute(sales_q(
            dimensions=["sales.region"],
            metrics=["rank(sum(sales.amount), direction='desc')", "rank(order_by=[desc(sum(sales.amount))])"]))
        assert len([c for c in resp.columns if c != "sales.region"]) == 1, resp.columns

    @pytest.mark.parametrize("other", [
        "rank(order_by=[desc(sum(sales.amount)), desc(sales.city)])",
        "rank(order_by=[asc(sales.city), desc(sum(sales.amount))])",
        "rank(order_by=[desc(sum(sales.amount)), asc(sales.city), asc(sales.city)])",
    ])
    async def test_different_spellings_stay_distinct(self, engine, other):
        resp = await engine.execute(sales_q(
            dimensions=REGION_CITY, metrics=["rank(order_by=[desc(sum(sales.amount)), asc(sales.city)])", other]))
        assert len(_metric_columns(resp)) == 2, resp.columns


# --------------------------------------------------------------------------- #
# Refusals.
# --------------------------------------------------------------------------- #
_MALFORMED = [
    pytest.param("rank(order_by=[sum(sales.amount)])", ("asc(", "desc("), id="bare-item"),
    pytest.param("rank(order_by=[])", ("order_by",), id="empty"),
    pytest.param("rank(sum(sales.amount), order_by=[asc(sales.city)])", ("order_by",), id="positional-and-order-by"),
    pytest.param("rank(order_by=[desc(sum(sales.amount))], direction='desc')", ("direction", "order_by=[desc("),
                 id="direction-and-order-by"),
    pytest.param("ntile(n=2, order_by=[desc(sum(sales.amount))], direction='asc')", ("direction=", "order_by="),
                 id="ntile-direction-and-order-by"),
]

_BAD = "rank(order_by=[sum(sales.amount)])"
_POSITIONS = [
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m(_BAD)]}, id="measure"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("sum(sales.amount)", "a")],
                  "filters": [f"{_BAD} <= 2"]}, id="filter"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("sum(sales.amount)", "a")],
                  "order": [{"field": _BAD, "direction": "asc"}]}, id="order"),
    pytest.param({"dimensions": ["sales.region", {"field": "rank(order_by=[sum(sales.amount, partition_by=sales.region)])",
                                                  "alias": "rk"}],
                  "metrics": [_m("sum(sales.amount)", "a")]}, id="computed-dimension"),
    pytest.param({"dimensions": ["sales.region"],
                  "metrics": [_m("max(rank(order_by=[sum(sales.amount, partition_by=[sales.region, sales.city])]))")]},
                 id="aggregation-source"),
    pytest.param({"metrics": [_m("weighted_avg(sales.amount, weight=rank(order_by=[sum(sales.amount, "
                                 "partition_by=sales.region)]))", "w")]}, id="aggregation-parameter"),
]

_OUTSIDE = [
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("desc(sum(sales.amount))")]}, id="measure"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("sum(sales.amount)", "a")],
                  "filters": ["asc(sales.city) = 'x'"]}, id="filter"),
    pytest.param({"dimensions": ["sales.region"],
                  "metrics": [_m("sum(sales.amount, partition_by=desc(sales.region))")]}, id="partition-by"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("sum(sales.amount)", "a")],
                  "order": [{"field": "desc(sales.region)", "direction": "asc"}]}, id="order"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("rank(desc(sum(sales.amount)), direction='asc')")]},
                 id="positional-rank-value"),
    pytest.param({"dimensions": ["sales.region", {"field": "desc(sum(sales.amount, partition_by=sales.region))",
                                                  "alias": "d"}],
                  "metrics": [_m("sum(sales.amount)", "a")]}, id="computed-dimension"),
    pytest.param({"dimensions": ["sales.region"], "metrics": [_m("max(desc(sum(sales.amount, partition_by=sales.city)))")]},
                 id="aggregation-source"),
    pytest.param({"metrics": [_m("weighted_avg(sales.amount, weight=asc(sales.quantity))", "w")]},
                 id="aggregation-parameter"),
]


class TestRefusals:
    @pytest.mark.parametrize(("formula", "parts"), _MALFORMED)
    async def test_malformed_order_by(self, engine, formula, parts):
        msg = await _refused(engine, sales_q(dimensions=["sales.region"], metrics=[_m(formula)]))
        for part in parts:
            assert part in msg, (part, msg)

    @pytest.mark.parametrize("fields", _POSITIONS)
    async def test_malformed_in_every_position(self, engine, fields):
        msg = await _refused(engine, sales_q(**fields))
        assert "asc(" in msg, msg
        assert "desc(" in msg, msg

    async def test_malformed_saved_metric(self, saved_malformed_engine):
        msg = await _refused(saved_malformed_engine, sales_q(dimensions=["sales.region"], metrics=["sales.saved_rank"]))
        assert "asc(" in msg, msg
        assert "desc(" in msg, msg

    @pytest.mark.parametrize("fields", _OUTSIDE)
    async def test_asc_and_desc_outside_order_by(self, engine, fields):
        msg = await _refused(engine, sales_q(**fields))
        assert "order_by=" in msg, msg

    async def test_asc_and_desc_outside_order_by_in_a_saved_metric(self, saved_bare_desc_engine):
        msg = await _refused(saved_bare_desc_engine, sales_q(dimensions=["sales.region"], metrics=["sales.saved_rank"]))
        assert "order_by=" in msg, msg

    async def test_grain_refining_sort_item(self, engine):
        query = sales_q(dimensions=REGION_CITY,
                        metrics=[_m("rank(order_by=[desc(sum(sales.amount)), asc(sales.product)])")])
        with pytest.raises(core_errors.TransformInputError) as ei:
            await engine.execute(query, dry_run=True)
        msg = str(ei.value)
        assert "'rank'" in msg, msg
        assert "product" in msg, msg
        assert "refines the query grain" in msg, msg


class TestSavedMetricDependencies:
    FIELDS = frozenset({"amount", "city"})

    def _problems(self, *metrics: tuple[str | None, str]) -> list[str | None]:
        return metric_dependency_problems(list(metrics), fields=self.FIELDS)

    @pytest.mark.parametrize("formula", [
        "rank(order_by=[desc(sum(amount)), asc(r)])",
        "ntile(n=2, order_by=[desc(sum(amount)), asc(r)])",
    ])
    def test_cycle_through_a_later_sort_key(self, formula):
        assert self._problems(("r", formula)) == ["saved metric 'r' has a cyclic reference: r → r"]

    @pytest.mark.parametrize(("formula", "problem"), [
        ("rank(order_by=[desc(sum(amount)), asc(nope)])", "sort key reads 'nope', which is not a field of the dataset"),
        ("ntile(n=2, order_by=[desc(sum(amount)), asc(sum(nope))])",
         "aggregation 'sum' reads 'nope', which is not a field of the dataset"),
        ("rank(order_by=[desc(sum(nope)), asc(city)])", "aggregation 'sum' reads 'nope', which is not a field of the dataset"),
    ])
    def test_sort_key_reads_are_checked(self, formula, problem):
        assert self._problems(("r", formula)) == [problem]

    def test_peer_metric_and_field_tie_breaks_resolve(self):
        assert self._problems(("base", "sum(amount)"),
                              ("r", "rank(order_by=[desc(sum(amount)), asc(base), desc(city)])")) == [None, None]

    def test_first_sort_key_judged_like_the_positional_input(self):
        assert self._problems(("r", "rank(order_by=[asc(city)])")) == self._problems(("r", "rank(city, direction='asc')"))


class TestImporterParity:
    @pytest.mark.parametrize("formula", [
        "rank(order_by=[sum(sales.amount)])",
        "rank(sum(sales.amount), order_by=[asc(sales.city)])",
        "rank(order_by=[desc(sum(sales.amount))], direction='desc')",
        "desc(sum(sales.amount))",
        "iif(asc(sales.city) = 'x', 1, 0)",
        "sum(sales.amount, partition_by=desc(sales.region))",
        "rank(sum(sales.amount))",
        "rank(sum(sales.amount), direction='sideways')",
        "ntile(sum(sales.amount), n=4, direction='up')",
        "rank(order_by=[desc(sum(sales.amount)), asc(rank(sum(sales.quantity)))])",
        "rank(order_by=[desc(sum(sales.amount)), asc(rank(sum(sales.quantity), direction='sideways'))])",
    ])
    def test_importer_raises_the_binder_error(self, formula):
        with pytest.raises(core_errors.TransformArgumentError) as bound:
            _bind(formula)
        with pytest.raises(core_errors.TransformArgumentError) as imported:
            _parse_formula(formula)
        assert str(imported.value) == str(bound.value)

    def test_unrecognised_ntile_direction_names_the_value(self):
        with pytest.raises(core_errors.TransformArgumentError) as ei:
            _parse_formula("ntile(sum(sales.amount), n=4, direction='up')")
        assert "'up'" in str(ei.value), ei.value

    @pytest.mark.parametrize("formula", [
        "rank(order_by=[desc(sum(amount)), asc(city)])",
        "ntile(n=4, order_by=[asc(sum(amount)), desc(city)], partition_by=region)",
        "ntile(sum(amount), n=4, direction='desc')",
        "percent_rank(sum(amount), direction='asc')",
    ])
    def test_importer_accepts(self, formula):
        _parse_formula(formula)


# --------------------------------------------------------------------------- #
# Emission shape across dialects.
# --------------------------------------------------------------------------- #
_TWO_KEYS = [
    pytest.param(f"{call}(order_by=[{first}(sum(sales.amount)), {second}(sales.city)]{n})", fn, first == "desc",
                 second == "desc", id=f"{call}-{first}-{second}")
    for call, fn, n in [("rank", "RANK", ""), ("dense_rank", "DENSERANK", ""), ("ntile", "NTILE", ", n=2"),
                        ("percent_rank", "PERCENTRANK", "")]
    for first, second in [("desc", "asc"), ("asc", "desc")]
]


class TestEmission:
    @pytest.mark.parametrize("dialect", DIALECTS)
    @pytest.mark.parametrize(("formula", "fn", "first_desc", "second_desc"), _TWO_KEYS)
    async def test_only_the_first_key_is_guarded(self, dialect, formula, fn, first_desc, second_desc):
        sql = await gen(sales_q(dimensions=REGION_CITY, metrics=[_m(formula)]), dialect=dialect)
        [window] = rank_windows(sql, dialect=dialect, later=1)
        assert window.fn == fn
        assert window.descending is first_desc
        assert window.null_flag, sql
        assert window.null_guarded, sql
        assert window.partition_sql == [], sql
        [later] = window.later
        assert "city" in later.sql, sql
        assert later.descending is second_desc
        # NULL sorts as the largest value: last ascending, first descending.
        assert later.nulls_first is second_desc, sql
        assert len(window.tie_sql) == (2 if fn == "NTILE" else 0), sql

    @pytest.mark.parametrize(("formula", "fn", "first_desc", "second_desc"), _TWO_KEYS)
    async def test_tsql_matches_postgres(self, formula, fn, first_desc, second_desc):
        query = sales_q(dimensions=REGION_CITY, metrics=[_m(formula)])
        [pg] = rank_windows(await gen(query, dialect="postgres"), dialect="postgres", later=1)
        [ts] = rank_windows(await gen(query, dialect="tsql"), dialect="tsql", later=1)
        shape = lambda w: (w.fn, w.descending, w.null_flag, w.null_guarded,  # noqa: E731
                           [(k.descending, k.nulls_first) for k in w.later], len(w.tie_sql))
        assert shape(ts) == shape(pg) == (fn, first_desc, True, True, [(second_desc, second_desc)],
                                          2 if fn == "NTILE" else 0)


# --------------------------------------------------------------------------- #
# Result-key naming.
# --------------------------------------------------------------------------- #
_NAMES = [
    ("rank(order_by=[desc(sum(amount))])", "rank_amount_sum_desc"),
    ("rank(order_by=[desc(sum(amount)), asc(city)], partition_by=region)",
     "rank_amount_sum_partition_by_region_desc_city_asc"),
    ("ntile(sum(amount), n=4, direction='desc')", "ntile_amount_sum_n_4_desc"),
    ("ntile(sum(amount), n=4, direction='asc')", "ntile_amount_sum_n_4"),
    ("ntile(n=4, order_by=[asc(sum(amount)), desc(city)])", "ntile_amount_sum_n_4_city_desc"),
    ("percent_rank(order_by=[desc(sum(amount))])", "percent_rank_amount_sum_desc"),
    ("percent_rank(order_by=[asc(sum(amount))])", "percent_rank_amount_sum"),
    ("rank(sum(amount), direction='desc')", "rank_amount_sum_desc"),
]


class TestNaming:
    @pytest.mark.parametrize(("formula", "name"), _NAMES)
    def test_parse_tree_and_bound_key_agree(self, formula, name):
        assert name_of_parsed(parse_expr(formula)) == name
        assert name_of_key(_bind(formula)) == name

    @pytest.mark.parametrize(("formula", "name"), _NAMES)
    async def test_unnamed_result_key(self, engine, formula, name):
        qualified = (formula.replace("amount", "sales.amount").replace("city", "sales.city")
                     .replace("region", "sales.region"))
        resp = await engine.execute(sales_q(dimensions=REGION_CITY, metrics=[qualified]))
        assert derived_key(prefix=("sales",), name=name) in resp.columns, resp.columns


# --------------------------------------------------------------------------- #
# Ossie export.
# --------------------------------------------------------------------------- #
async def test_multi_key_rank_metric_exports_as_slayer_only(tmp_path: Path):
    env = await make_env(tmp_path)
    formula = "rank(order_by=[desc(sum(amount)), asc(status)])"
    result = await export_datasets(env, customers(), orders(metrics=[slayer_metric("tie_rank", formula)]))
    assert "tie_rank" not in {m["name"] for m in all_metrics(result.document)}
    assert carries(dataset(result.document, "orders"), formula)
    [entry] = mentions(result, "tie_rank", severity="info", category="extension_only")
    assert "is a transform" in entry.message, entry.message
    target, _ = await reimport(env, result)
    metric = (await stored(target, "orders")).get_metric("tie_rank")
    assert metric is not None
    assert metric.expression == formula
