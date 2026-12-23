"""A metric homed in one group of a product anchor broadcasts across the other groups (spec: queries/population),
resolving them per ``to_many_handling`` (spec: queries/unrelated-datasets)."""

from __future__ import annotations

import inspect
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import AssociationError, UnrelatedDatasetError
from slayer.core.keys import FieldKey
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.warnings import SlayerUnrelatedDatasetWarning
from slayer.engine import elaborate, plan
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev1737_fixtures import TableSpec
from tests._dev2212_fixtures import (
    BACKENDS,
    DS,
    customers_dataset,
    kinds,
    q,
    rows,
    run,
    seed_datasets,
    seed_engine,
    table,
)
from tests._unrelated_datasets_fixtures import execute_capturing, product_hop_violations

R, P, CH = "customers.region", "tickets.priority", "promos.channel"
CC, TIX = "customers.customer_count", "tickets.ticket_count"
PRIORITIES = ("high", "low")
CC_ROWS = {"EAST": 2, "NORTH": 1, "WEST": 1}
TIX_ROWS = {"high": 1, "low": 2}
SPINE = [{"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}]

PROMOS = TableSpec(name="promos", columns=[("promo_id", "TEXT"), ("channel", "TEXT")],
                   rows=[("P1", "web"), ("P2", "store")])


def promos_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="promos", source="promos", data_source=DS,
        fields=[DatasetField(name="promo_id", datatype=DataType.STRING),
                DatasetField(name="channel", datatype=DataType.STRING)], primary_key=['promo_id'],
        metrics=[DatasetMetric(name="promo_count", expression="count(*)")],
    )


def _promos_engine(backend: str):
    return seed_engine(backend, extra_tables=(PROMOS,), datasets=seed_datasets(extra=(promos_dataset(),)))


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _cc_by_priority(per_region: dict[str, Any], priorities: tuple[str, ...] = PRIORITIES) -> list[tuple]:
    return rows(*((region, p, v) for region, v in per_region.items() for p in priorities))


def _associated(resp: SlayerResponse, metric: str) -> list:
    return [w for w in kinds(resp, "associated") if w.metric == metric]


def _broadcast(resp: SlayerResponse, metric: str) -> list:
    return [w for w in kinds(resp, "broadcast") if w.metric == metric]


def _names(dims: list[str], leaf: str) -> bool:
    return any(d == leaf or d.endswith(f".{leaf}") for d in dims)


# --------------------------------------------------------------------------- #
# queries/population › A metric homed in one group of a product anchor broadcasts across the other groups
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("metric, per_region", [
    (CC, CC_ROWS),
    ("sum(orders.amount)", {"EAST": 350, "WEST": 300}),
], ids=["count", "sum"])
async def test_the_order_of_the_dimension_groups_does_not_matter(backend: str, metric: str,
                                                                 per_region: dict) -> None:
    m = {"metric": metric, "alias": "v"}
    async with seed_engine(backend) as eng:
        forward = await run(eng, dimensions=[R, P], metrics=[m])
        reverse = await run(eng, dimensions=[P, R], metrics=[m])
    assert table(forward, R, P, "v") == table(reverse, R, P, "v") == _cc_by_priority(per_region)


@pytest.mark.parametrize("condition, expected", [
    ("tickets.priority = 'high'", _cc_by_priority(CC_ROWS, ("high",))),
    ("customers.segment = 'retail'", _cc_by_priority({"EAST": 1, "NORTH": 1, "WEST": 1})),
    ("tickets.priority = 'urgent'", []),
], ids=["other-group", "home-group", "other-group-empty"])
@pytest.mark.parametrize("order", ["forward", "reverse"])
async def test_filters_on_either_group(backend: str, condition: str, expected: list, order: str) -> None:
    dims = [R, P] if order == "forward" else [P, R]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=dims, metrics=[CC], filters=[condition])
    assert table(resp, R, P, CC) == expected


@pytest.mark.parametrize("order", ["forward", "reverse"])
async def test_metrics_of_both_groups(backend: str, order: str) -> None:
    dims = [R, P] if order == "forward" else [P, R]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=dims, metrics=[CC, TIX])
    assert table(resp, R, P, CC, TIX) == rows(
        *((region, p, n, TIX_ROWS[p]) for region, n in CC_ROWS.items() for p in PRIORITIES))


@pytest.mark.parametrize("order", ["forward", "reverse"])
async def test_metrics_of_both_groups_combined(backend: str, order: str) -> None:
    dims = [R, P] if order == "forward" else [P, R]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=dims, metrics=[{"metric": f"{CC} / {TIX}", "alias": "v"}])
    assert table(resp, R, P, "v") == rows(
        ("EAST", "high", 2), ("EAST", "low", 1), ("NORTH", "high", 1), ("NORTH", "low", 0.5),
        ("WEST", "high", 1), ("WEST", "low", 0.5))


@pytest.mark.parametrize("dims", [[R, P, CH], [CH, P, R], [P, R, CH]], ids=["rpc", "cpr", "prc"])
async def test_three_unconnected_groups(backend: str, dims: list[str]) -> None:
    async with _promos_engine(backend) as eng:
        resp = await run(eng, dimensions=dims, metrics=[CC])
    assert table(resp, R, P, CH, CC) == rows(
        *((region, p, ch, n) for region, n in CC_ROWS.items() for p in PRIORITIES for ch in ("store", "web")))


async def test_a_named_population_still_refuses_the_other_groups_dimension(backend: str) -> None:
    async with seed_engine(backend) as eng:
        with pytest.raises(UnrelatedDatasetError) as exc:
            await run(eng, population="customers", dimensions=[R, P], metrics=[CC])
    msg = str(exc.value)
    for name in ("tickets", P, "customers"):
        assert name in msg
    assert "aggregate" in msg.lower()


# --------------------------------------------------------------------------- #
# queries/unrelated-datasets › Product-anchor metrics resolve the other groups' dimensions per mode
# --------------------------------------------------------------------------- #
TIX_TABLE = rows(*((region, p, TIX_ROWS[p]) for region in CC_ROWS for p in PRIORITIES))


@pytest.mark.parametrize("metric, other_dim", [(CC, "priority"), (TIX, "region")])
@pytest.mark.parametrize("mode", [None, "associate"])
async def test_associate_mode_broadcasts_by_association(backend: str, mode: Optional[str], metric: str,
                                                        other_dim: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, P], metrics=[metric], to_many_handling=mode)
    assert table(resp, R, P, metric) == (_cc_by_priority(CC_ROWS) if metric == CC else TIX_TABLE)
    (w,) = _associated(resp, metric)
    assert _names(w.dimensions, other_dim)
    assert not kinds(resp, "broadcast")


@pytest.mark.parametrize("metric, other_dim", [(CC, "priority"), (TIX, "region")])
async def test_broadcast_mode_returns_the_same_values(backend: str, metric: str, other_dim: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, P], metrics=[metric], to_many_handling="broadcast")
    assert table(resp, R, P, metric) == (_cc_by_priority(CC_ROWS) if metric == CC else TIX_TABLE)
    (w,) = _broadcast(resp, metric)
    assert _names([d.dimension for d in w.dimensions], other_dim)
    assert not kinds(resp, "associated")


@pytest.mark.parametrize("metric, other_dim", [(CC, "priority"), (TIX, "region")])
async def test_error_mode_refuses_with_the_unattributable_dimension_error(backend: str, metric: str,
                                                                         other_dim: str) -> None:
    async with seed_engine(backend) as eng:
        with pytest.raises(AssociationError) as exc:
            await run(eng, dimensions=[R, P], metrics=[metric], to_many_handling="error")
    msg = str(exc.value)
    assert "unattributable dimension(s)" in msg
    assert metric in msg
    assert other_dim in msg


#: Re-aggregations homed in each group → (home, the other group's dimension, rows).
REAGGS = {
    "sum(sum(orders.amount))": ("orders", "priority", _cc_by_priority({"EAST": 350, "WEST": 300})),
    "sum(count(tickets.*))": ("tickets", "region", TIX_TABLE),
    # A transform ranks its home's cells, never the product's repeated ones (Law 11).
    "max(rank(count(tickets.*), direction='desc'))": (
        "tickets", "region", rows(*((region, p, {"high": 2, "low": 1}[p]) for region in CC_ROWS for p in PRIORITIES))),
    # Two homes of one group: computed at the group's anchor.
    "sum(count(orders.*) + count(customers.*))": (
        "customers", "priority", _cc_by_priority({"EAST": 5, "NORTH": 1, "WEST": 2})),
}


@pytest.mark.parametrize("metric", list(REAGGS))
@pytest.mark.parametrize("mode", [None, "associate"])
async def test_a_reaggregation_associates_like_its_operand(backend: str, mode: Optional[str], metric: str) -> None:
    home, other_dim, expected = REAGGS[metric]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, P], metrics=[{"metric": metric, "alias": "v"}], to_many_handling=mode)
    assert table(resp, R, P, "v") == expected
    (w,) = _associated(resp, "v")
    assert _names(w.dimensions, other_dim)
    assert [(u.dataset, u.population, u.metrics) for u in kinds(resp, "unrelated_dataset")] == [
        (home, "customers × tickets", ["v"])]


@pytest.mark.parametrize("metric", list(REAGGS))
async def test_a_reaggregation_broadcasts_like_its_operand(backend: str, metric: str) -> None:
    home, other_dim, expected = REAGGS[metric]
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, P], metrics=[{"metric": metric, "alias": "v"}],
                         to_many_handling="broadcast")
    assert table(resp, R, P, "v") == expected
    (w,) = _broadcast(resp, "v")
    assert _names([d.dimension for d in w.dimensions], other_dim)
    assert not kinds(resp, "associated")
    assert [u.dataset for u in kinds(resp, "unrelated_dataset")] == [home]


@pytest.mark.parametrize("metric", list(REAGGS))
async def test_a_reaggregation_does_not_depend_on_group_order(backend: str, metric: str) -> None:
    async with seed_engine(backend) as eng:
        forward = await run(eng, dimensions=[R, P], metrics=[{"metric": metric, "alias": "v"}])
        backward = await run(eng, dimensions=[P, R], metrics=[{"metric": metric, "alias": "v"}])
    assert table(backward, R, P, "v") == table(forward, R, P, "v")
    assert [(u.dataset, u.metrics) for u in kinds(backward, "unrelated_dataset")] == [
        (u.dataset, u.metrics) for u in kinds(forward, "unrelated_dataset")]


@pytest.mark.parametrize("metric", list(REAGGS))
async def test_a_reaggregation_is_refused_in_error_mode(backend: str, metric: str) -> None:
    _home, other_dim, _expected = REAGGS[metric]
    async with seed_engine(backend) as eng:
        with pytest.raises(AssociationError) as exc:
            await run(eng, dimensions=[R, P], metrics=[{"metric": metric, "alias": "v"}], to_many_handling="error")
    msg = str(exc.value)
    assert "unattributable dimension(s)" in msg
    assert "'v'" in msg
    assert other_dim in msg


COHORT = [{"field": "min(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month", "alias": "cohort"}]


@pytest.mark.parametrize("metric", [TIX, "sum(count(tickets.*))"])
async def test_an_attached_dimension_of_the_other_group_is_broadcast_across(backend: str, metric: str) -> None:
    # tickets reaches no grain key of the cohort: every (region, cohort) cell carries each priority's count.
    # Only the customers-first order: DEV-2542 makes the tickets-first one read customers and orders joined.
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, P], time_dimensions=COHORT, metrics=[{"metric": metric, "alias": "v"}])
    assert table(resp, R, P, "v") == rows(*((region, p, TIX_ROWS[p]) for region in ("EAST", "WEST") for p in PRIORITIES))


#: Re-aggregations no one home computes: a window, a written grain (outer or inner), an operand in both groups.
UNPLANNED = [
    pytest.param("sum(sum(orders.amount), window='2m')", {"time_dimensions": SPINE}, id="windowed"),
    pytest.param("sum(count(tickets.*), partition_by=[tickets.priority])", {}, id="outer-grain"),
    pytest.param("max(count(orders.*, partition_by=[customers.customer_id]))", {}, id="inner-grain"),
    pytest.param("sum(count(tickets.*) + count(customers.*))", {}, id="both-groups"),
]


@pytest.mark.parametrize("dims", [[R, P], [P, R]], ids=["customers-first", "tickets-first"])
@pytest.mark.parametrize(("metric", "extra"), UNPLANNED)
async def test_a_reaggregation_no_one_home_computes_is_refused_in_either_order(
        backend: str, metric: str, extra: dict[str, Any], dims: list[str]) -> None:
    async with seed_engine(backend) as eng:
        with pytest.raises(UnrelatedDatasetError):
            await run(eng, dimensions=dims, metrics=[{"metric": metric, "alias": "v"}], **extra)


@pytest.mark.parametrize("mode", [None, "associate", "broadcast", "error"])
async def test_a_product_anchor_with_no_metrics_answers_in_every_mode(backend: str, mode: Optional[str]) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[R, P], to_many_handling=mode)
    assert table(resp, R, P) == rows(*((region, p) for region in CC_ROWS for p in PRIORITIES))


# --------------------------------------------------------------------------- #
# queries/unrelated-datasets › Reading an unrelated dataset is announced
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("mode, resolution", [(None, "associated"), ("broadcast", "broadcast")])
@pytest.mark.parametrize("dims, population", [([R, P], "customers × tickets"), ([P, R], "tickets × customers")],
                         ids=["forward", "reverse"])
async def test_a_product_anchor_names_each_metric_home(backend: str, dims: list[str], population: str,
                                                       mode: Optional[str], resolution: str) -> None:
    async with seed_engine(backend) as eng:
        resp, caught = await execute_capturing(eng, q(dimensions=dims, metrics=[CC, TIX], to_many_handling=mode))
    assert resp.population == population
    entries = kinds(resp, "unrelated_dataset")
    assert sorted((w.dataset, w.population, tuple(w.metrics)) for w in entries) == [
        ("customers", population, (CC,)), ("tickets", population, (TIX,))]
    assert {w.metric for w in kinds(resp, resolution)} == {CC, TIX}
    python_warnings = [c for c in caught if isinstance(c.message, SlayerUnrelatedDatasetWarning)]
    assert len(python_warnings) == 2
    assert {d for c in python_warnings for d in ("customers", "tickets") if repr(d) in str(c.message)} == {
        "customers", "tickets"}


# --------------------------------------------------------------------------- #
# Emitted SQL: an unrelated table only in its producers, the anchor's cells and agreement / existence tests
# --------------------------------------------------------------------------- #
SQL_SHAPES: dict[str, dict[str, Any]] = {
    "count": {"dimensions": [R, P], "metrics": [CC]},
    "count-reverse": {"dimensions": [P, R], "metrics": [CC]},
    "sum": {"dimensions": [R, P], "metrics": ["sum(orders.amount)"]},
    "spine": {"dimensions": [R, P], "metrics": [CC, "sum(orders.amount)"], "time_dimensions": SPINE},
    "filtered-other": {"dimensions": [R, P], "metrics": [CC], "filter": ["tickets.priority = 'high'"]},
    "filtered-home": {"dimensions": [R, P], "metrics": [TIX, CC], "filter": ["customers.segment = 'retail'"]},
    "both": {"dimensions": [R, P], "metrics": [CC, TIX]},
    "three-groups": {"dimensions": [R, P, CH], "metrics": [CC]},
}


@pytest.mark.parametrize("shape", list(SQL_SHAPES))
async def test_product_hops_never_multiply_rows(backend: str, shape: str) -> None:
    three = shape == "three-groups"
    async with (_promos_engine(backend) if three else seed_engine(backend)) as eng:
        resp = await eng.execute(q(**SQL_SHAPES[shape]), dry_run=True)
    unrelated = ["tickets", "promos"] if three else ["tickets"]
    assert product_hop_violations(resp.sql, dialect=backend, unrelated=unrelated,
                                  physical=["customers", "orders"], product_anchor=True) == []


class TestProductAnchorChecker:
    """The product-anchor mode of the emitted-SQL checker admits cells and producer agreement, nothing more."""

    CHECK = {"dialect": "duckdb", "unrelated": ["tickets"], "physical": ["customers"], "product_anchor": True}

    def test_cells_and_producer_agreement_pass(self) -> None:
        sql = (
            "WITH cells AS (SELECT c.region, t.priority FROM customers c CROSS JOIN tickets t "
            "GROUP BY c.region, t.priority), n AS (SELECT region, COUNT(*) AS n FROM customers GROUP BY region) "
            "SELECT cells.region, cells.priority, n.n FROM cells LEFT JOIN n ON cells.region = n.region "
            "WHERE EXISTS (SELECT 1 FROM (SELECT priority FROM tickets GROUP BY priority) a "
            "WHERE a.priority = cells.priority)"
        )
        assert product_hop_violations(sql, **self.CHECK) == []

    @pytest.mark.parametrize("sql", [
        "SELECT c.region, t.priority, COUNT(*) FROM customers c CROSS JOIN tickets t GROUP BY c.region, t.priority",
        "SELECT c.region, t.priority FROM customers c CROSS JOIN tickets t",
        "SELECT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM tickets t WHERE t.priority = c.region)",
        "SELECT c.region, t.priority FROM customers c CROSS JOIN tickets t GROUP BY c.region, t.priority "
        "HAVING COUNT(*) > 1",
    ], ids=["aggregate-over-product", "raw-product-rows", "correlated-raw-read", "aggregate-having-over-product"])
    def test_forbidden_shapes_trip(self, sql: str) -> None:
        assert product_hop_violations(sql, **self.CHECK) != []


# --------------------------------------------------------------------------- #
# Mixed-side filters stay refused beside a home-group metric
# --------------------------------------------------------------------------- #
def _customers_with_derived_field() -> SlayerDataset:
    base = customers_dataset()
    derived = DatasetField(name="region_lower", datatype=DataType.STRING, expression="lower(region)")
    return base.model_copy(update={"fields": [*base.fields, derived]})


@pytest.mark.parametrize("condition", [
    "tickets.priority = customers.region",
    "tickets.priority = 'high' or customers.region = 'EAST'",
    "customers.region || tickets.priority = 'EASThigh'",
    "customers.region_lower = tickets.priority",
], ids=["comparison", "or", "expression", "derived-field"])
@pytest.mark.parametrize("order", ["forward", "reverse"])
async def test_a_mixed_side_filter_is_refused(backend: str, condition: str, order: str) -> None:
    dims = [R, P] if order == "forward" else [P, R]
    async with seed_engine(backend, datasets=seed_datasets(customers=_customers_with_derived_field())) as eng:
        with pytest.raises(UnrelatedDatasetError) as exc:
            await run(eng, dimensions=dims, metrics=[CC], filters=[condition])
    assert "split" in str(exc.value).lower()


# --------------------------------------------------------------------------- #
# The query scope is derived from its bundle: every planning pass binds one key
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fn", [plan.plan_query, elaborate.elaborate_query, elaborate.bind_inferred_stage],
                         ids=["plan_query", "elaborate_query", "bind_inferred_stage"])
def test_planning_entry_points_take_no_scope(fn: Any) -> None:
    assert "scope" not in inspect.signature(fn).parameters


@pytest.mark.parametrize("metric", [TIX, CC])
async def test_every_planning_pass_binds_the_other_groups_dimension_anchored(
        monkeypatch: pytest.MonkeyPatch, metric: str) -> None:
    keys: list[Any] = []
    bind = elaborate.bind_query_inputs

    def spy(**kw: Any):
        prebound = bind(**kw)
        keys.append(prebound.declared_metrics[1].bound.value_key)
        return prebound

    monkeypatch.setattr(elaborate, "bind_query_inputs", spy)
    async with seed_engine("duckdb") as eng:
        await _execute_dry(eng, dimensions=[R, P], metrics=[metric])
    assert len(keys) == 1
    assert len(set(keys)) == 1, keys
    assert isinstance(keys[0], FieldKey)
    assert keys[0].anchor == ("tickets",)


async def _execute_dry(eng: SlayerQueryEngine, **kw: Any) -> SlayerResponse:
    return await eng.execute(q(**kw), dry_run=True)
