"""Join paths whose key equalities select the same rows are one path (spec: queries/references › Paths that select
the same rows are one path; queries/dotted-dimension-routing › Fan-out-free tie-break among ambiguous routes).
Seeds: ``tests/_dev2618_fixtures.py``."""

from __future__ import annotations

from typing import Any, Optional

import pytest

from slayer.core.keys import KeyPath
from slayer.core import relationship_search
from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.errors import UnresolvableDimensionRelationshipError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.relationship_search import HopFilter, Route, count_routes, routes
from slayer.core.relationship_walker import OrientedRelationship, list_child_name, with_list_children
from slayer.core.time_spine import TIME_SPINE_DATASET

from tests._dev2212_fixtures import rows, table
from tests import _conditioned_fixtures as cf
from tests._dev2217_fixtures import strict_error
from tests._dev2618_fixtures import (
    BACKENDS,
    DS,
    dataset,
    date_role_datasets,
    date_role_engine,
    fanning_twin_datasets,
    fanning_twin_engine,
    parallel_edges_datasets,
    parallel_edges_engine,
    rel,
    tpch_datasets,
    tpch_engine,
    twin_datasets,
    twin_engine,
)

BRANDS = rows(("Brand#1", 2), ("Brand#2", 2), ("Brand#3", 1), ("Brand#4", 2))


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def engine(backend: str):
    async with tpch_engine(backend) as eng:
        yield eng


def _brands(dimension: str) -> dict[str, Any]:
    return {"population": "lineitem", "dimensions": [{"field": dimension, "alias": "d"}],
            "metrics": [{"metric": "count(lineitem.*)", "alias": "n"}]}


# --------------------------------------------------------------------------- #
# Queries
# --------------------------------------------------------------------------- #
async def test_two_paths_to_the_same_row_are_one_path(engine) -> None:
    short = await engine.execute(_brands("part.brand"))
    written = await engine.execute(_brands("lineitem.part.brand"))
    assert table(short, "d", "n") == table(written, "d", "n") == BRANDS


async def test_the_shortest_member_is_taken(engine) -> None:
    # L4 has no partsupp row; read over lineitem → part it still counts under Brand#4.
    resp = await engine.execute(_brands("part.brand"))
    assert dict(table(resp, "d", "n"))["Brand#4"] == 2


async def test_a_written_route_keeps_its_intermediate(engine) -> None:
    resp = await engine.execute(_brands("lineitem.partsupp.part.brand"))
    assert table(resp, "d", "n") == rows(("Brand#1", 2), ("Brand#2", 2), ("Brand#3", 1), ("Brand#4", 1), (None, 1))


async def test_paths_relating_rows_differently_stay_ambiguous(backend: str) -> None:
    async with date_role_engine(backend) as eng:
        with pytest.raises(UnresolvableDimensionRelationshipError) as raised:
            await eng.execute({"population": "store_sales", "dimensions": ["date_dim.year"]})
    assert "store_sales.date_dim.year" in str(raised.value)
    assert "store_sales.store.date_dim.year" in str(raised.value)


async def test_two_equally_short_identical_paths_stay_ambiguous(backend: str) -> None:
    async with parallel_edges_engine(backend) as eng:
        with pytest.raises(UnresolvableDimensionRelationshipError) as raised:
            await eng.execute({"population": "orders", "dimensions": ["customers.region"]})
    assert "orders.buyer.region" in str(raised.value)
    assert "orders.payer.region" in str(raised.value)


async def test_determination_counts_paths_up_to_path_identity(engine) -> None:
    resp = await engine.execute({"population": "lineitem",
                                 "metrics": [{"metric": "sum(lineitem.quantity * part.retail_price)", "alias": "n"}]})
    assert [r["n"] for r in resp.data] == [410]


async def test_a_one_to_one_twin_meets_through_path_identity(backend: str) -> None:
    async with twin_engine(backend) as eng:
        resp = await eng.execute({"population": "orders",
                                  "metrics": [{"metric": "sum(orders.amount * profiles.score)", "alias": "n"}]})
    assert [r["n"] for r in resp.data] == [75]


async def test_two_fanning_routes_with_one_term_count_each_row_once(backend: str) -> None:
    async with fanning_twin_engine(backend) as eng:
        resp = await eng.execute({"population": "a", "dimensions": [{"field": "a.a_id", "alias": "d"}],
                                  "metrics": [{"metric": "count(b.*)", "alias": "n"}],
                                  "filter": ["b.b_id <> 'B3'"]})
    # `a` reads `b` over a ← b and a ← c ← b, one class; B3 fails the filter, so A2 drops out.
    assert table(resp, "d", "n") == rows(("A1", 2))


async def test_a_null_key_selects_nothing_on_either_path(backend: str) -> None:
    async with tpch_engine(backend, null_part_line=True) as eng:
        resp = await eng.execute(_brands("part.brand"))
    assert table(resp, "d", "n") == rows(*BRANDS, (None, 1))


async def test_inference_counts_paths_up_to_path_identity(engine) -> None:
    resp = await engine.execute({"dimensions": [{"field": "part.brand", "alias": "d"}],
                                 "metrics": [{"metric": "lineitem.line_count", "alias": "n"}]})
    assert table(resp, "d", "n") == BRANDS


async def test_the_strict_ossie_binding_still_refuses_two_paths(engine) -> None:
    await strict_error(engine, {"dimensions": ["part.brand"], "metrics": ["lineitem.line_count"]}, "E_AMBIGUOUS_PATH")


# --------------------------------------------------------------------------- #
# The route search counts classes
# --------------------------------------------------------------------------- #
def _by_name(datasets: list[SlayerDataset]) -> dict[str, SlayerDataset]:
    return {d.name: d for d in datasets}


def _tokens(found: list[Route]) -> list[KeyPath]:
    return [r.tokens for r in found]


TPCH = _by_name(tpch_datasets())


def test_two_fan_out_free_routes_to_the_same_row_are_one_route() -> None:
    found = routes(root=TPCH["lineitem"], target="part", datasets_by_name=TPCH, hop_filter=HopFilter.TO_ONE)
    assert _tokens(found) == [("part",)]


def test_routes_relating_rows_differently_stay_two() -> None:
    datasets = _by_name(date_role_datasets())
    found = routes(root=datasets["store_sales"], target="date_dim", datasets_by_name=datasets,
                   hop_filter=HopFilter.TO_ONE)
    assert sorted(_tokens(found)) == [("date_dim",), ("store", "date_dim")]
    assert count_routes(root=datasets["store_sales"], target="date_dim", datasets_by_name=datasets) == 2


def test_equally_short_members_of_one_class_stay_two() -> None:
    datasets = _by_name(parallel_edges_datasets())
    found = routes(root=datasets["orders"], target="customers", datasets_by_name=datasets)
    assert sorted(_tokens(found)) == [("buyer",), ("payer",)]
    assert count_routes(root=datasets["orders"], target="customers", datasets_by_name=datasets) == 2


def test_a_one_to_one_twin_is_one_class() -> None:
    datasets = _by_name(twin_datasets())
    found = routes(root=datasets["orders"], target="profiles", datasets_by_name=datasets,
                   hop_filter=HopFilter.TO_ONE)
    assert _tokens(found) == [("profiles",)]


S = DataType.STRING


def _derived_key_schema(*, b_from: str) -> dict[str, SlayerDataset]:
    """``a.kd`` is derived from ``a.raw``; ``a → m`` joins on ``kd``; ``a → b`` on ``b_from``."""
    a = SlayerDataset(name="a", source="a", data_source=DS,
                      fields=[DatasetField(name="a_id", datatype=S), DatasetField(name="raw", datatype=S),
                              DatasetField(name="kd", datatype=S, expression="upper(raw)")], primary_key=['a_id'],
                      relationships=[rel("m", "kd", to_cols=("mk",)), rel("b", b_from, to_cols=("bk",))])
    return _by_name([a, dataset("m", [("mk", S)], keys=("mk",), rels=(rel("b", "mk", to_cols=("bk",)),)),
                     dataset("b", [("bk", S)], keys=("bk",))])


@pytest.mark.parametrize("b_from, classes", [("kd", 1), ("raw", 2)])
def test_a_derived_key_field_compares_by_field_identity(b_from: str, classes: int) -> None:
    datasets = _derived_key_schema(b_from=b_from)
    assert count_routes(root=datasets["a"], target="b", datasets_by_name=datasets) == classes


def test_two_fanning_routes_with_one_term_are_one_class() -> None:
    datasets = _by_name(fanning_twin_datasets())
    found = routes(root=datasets["a"], target="b", datasets_by_name=datasets)
    assert _tokens(found) == [("b",)]
    assert count_routes(root=datasets["a"], target="b", datasets_by_name=datasets) == 1


def _edge(source: str, to: str, *, pairs: Optional[list[tuple[str, str]]] = None, name: Optional[str] = None,
          cardinality: RelationshipCardinality = RelationshipCardinality.MANY_TO_ONE, **extra: Any,
          ) -> OrientedRelationship:
    return OrientedRelationship(source_dataset=source, to=to, column_pairs=pairs or [], join_type=JoinType.INNER,
                                cardinality=cardinality, name=name or to, declaring_dataset=source, **extra)


def _route(*edges: OrientedRelationship) -> Route:
    return Route(edges=edges, tokens=tuple(e.name or e.to for e in edges))


KEYED_AB = _edge("a", "b", pairs=[("k", "k")])
CHILD = list_child_name(parent="b", field="tags", datasets_by_name={})
LATERAL = _edge("b", CHILD, name="tags", lateral="tags",
                cardinality=RelationshipCardinality.ONE_TO_MANY)


@pytest.mark.parametrize("first, second, same", [
    pytest.param(_route(KEYED_AB, LATERAL), _route(KEYED_AB, LATERAL), True, id="identical-through-a-list-child"),
    pytest.param(_route(KEYED_AB, LATERAL),
                 _route(_edge("a", "m", pairs=[("k", "k")]), _edge("m", "b", pairs=[("k", "k")]), LATERAL),
                 True, id="list-child-after-one-path-prefixes"),
    pytest.param(_route(_edge("a", "b", name="p1", product="unrelated")),
                 _route(_edge("a", "b", name="p2", product="unrelated")), False, id="two-product-hops"),
    pytest.param(_route(_edge("a", "b", name="p1", product="unrelated")), _route(KEYED_AB), False,
                 id="product-against-keyed"),
    pytest.param(_route(_edge("a", TIME_SPINE_DATASET, product="spine")),
                 _route(KEYED_AB, _edge("b", TIME_SPINE_DATASET, product="spine")), False, id="two-spine-hops"),
])
def test_a_hop_with_no_key_equality_is_identified_by_itself(first: Route, second: Route, same: bool) -> None:
    assert relationship_search.one_path(first, second) is same


def test_keyed_routes_selecting_the_same_rows_are_one_path() -> None:
    via_m = _route(_edge("a", "m", pairs=[("k", "mk")]), _edge("m", "b", pairs=[("mk", "k")]))
    other = _route(_edge("a", "m", pairs=[("j", "mk")]), _edge("m", "b", pairs=[("mk", "k")]))
    assert relationship_search.one_path(_route(KEYED_AB), via_m) is True
    assert relationship_search.one_path(_route(KEYED_AB), other) is False


def test_a_search_through_an_opaque_hop_after_one_path_finds_one_path() -> None:
    k = DataType.STRING
    datasets = with_list_children(_by_name([
        dataset("a", [("k", k)], keys=("k",), rels=(rel("b", "k"), rel("m", "k", to_cols=("mk",)))),
        dataset("m", [("mk", k)], keys=("mk",), rels=(rel("b", "mk", to_cols=("k",)),)),
        SlayerDataset(name="b", source="b", data_source=DS, fields=[
            DatasetField(name="k", datatype=k),
            DatasetField(name="tags", datatype=DataType.ARRAY, element_type=k)], primary_key=['k']),
    ]))
    assert count_routes(root=datasets["a"], target=CHILD, datasets_by_name=datasets) == 1
    [short] = routes(root=datasets["a"], target=CHILD, datasets_by_name=datasets)
    long_ = routes(root=datasets["a"], target=CHILD, datasets_by_name=datasets,
                   admit_edge=lambda e: (e.source_dataset, e.to) != ("a", "b"))
    assert [r.tokens[:2] for r in long_] == [("m", "b")]
    assert relationship_search.one_path(short, long_[0]) is True


def test_an_equally_long_state_prunes_only_one_with_a_visited_superset() -> None:
    """Two ``a → x → n`` routes (``p``, ``q``) visit ``x``; ``a → y → n`` (same rows) alone continues ``n → x → t``."""
    k = DataType.STRING
    datasets = _by_name([
        dataset("a", [("k", k)], keys=("k",), rels=(rel("x", "k"), rel("y", "k"))),
        dataset("x", [("k", k)], keys=("k",), rels=(rel("n", "k", name="p"), rel("n", "k", name="q"), rel("t", "k"))),
        dataset("y", [("k", k)], keys=("k",), rels=(rel("n", "k"),)),
        dataset("n", [("k", k), ("j", k)], keys=("k",), rels=(rel("x", "j", to_cols=("k",)),)),
        dataset("t", [("k", k)], keys=("k",)),
    ])
    assert count_routes(root=datasets["a"], target="t", datasets_by_name=datasets) == 2


def _ladder(levels: int) -> dict[str, SlayerDataset]:
    """``a0 → … → a{levels}``, each step also detouring through ``b{i}``, every hop on ``k``: 2**levels routes,
    one class."""
    out = [dataset(f"a{levels}", [("k", S)], keys=("k",))]
    for i in range(levels):
        out.append(dataset(f"b{i}", [("k", S)], keys=("k",), rels=(rel(f"a{i + 1}", "k"),)))
        out.append(dataset(f"a{i}", [("k", S)], keys=("k",), rels=(rel(f"a{i + 1}", "k"), rel(f"b{i}", "k"))))
    return _by_name(out)


@pytest.mark.parametrize("search", ["routes", "count_routes"])
def test_the_class_search_is_bounded(monkeypatch: pytest.MonkeyPatch, search: str) -> None:
    levels = 8
    datasets = _ladder(levels)
    expanded = 0
    incident = relationship_search._Graph.incident

    def counting(self: Any, name: str) -> Any:
        nonlocal expanded
        expanded += 1
        return incident(self, name)

    monkeypatch.setattr(relationship_search._Graph, "incident", counting)
    if search == "routes":
        found = routes(root=datasets["a0"], target=f"a{levels}", datasets_by_name=datasets)
        assert _tokens(found) == [tuple(f"a{i}" for i in range(1, levels + 1))]
    else:
        assert count_routes(root=datasets["a0"], target=f"a{levels}", datasets_by_name=datasets) == 1
    # 2**8 = 256 member routes; the search expands a bounded number of states, never each member.
    assert expanded <= 20 * len(datasets)


# --------------------------------------------------------------------------- #
# Conditioned hops in route search (spec: models/relationship-conditions › A conditioned hop is its own path)
# --------------------------------------------------------------------------- #
def _versioned() -> dict[str, SlayerDataset]:
    """``orders`` with ``tier_at_sale`` and ``tier_now``, both on ``customer_id``, and nothing else to ``tier_history``."""
    return _by_name([cf.orders_dataset(relationships=[cf.tier_at_sale(), cf.tier_now()]),
                     cf.tier_history_dataset(relationships=[])])


def _bands(*, range_key: bool) -> dict[str, SlayerDataset]:
    """``emp`` with two keyless conditioned edges to ``salgrade``."""
    floor = cf.rel("salgrade", condition="sal >= grade_floor.losal", name="grade_floor")
    return _by_name([cf.emp_dataset(relationships=[cf.rel("salgrade", condition=cf.BAND, name="grade"), floor]),
                     cf.salgrade_dataset(with_range_key=range_key)])


def test_two_conditioned_hops_on_one_key_are_two_routes() -> None:
    datasets = _versioned()
    assert count_routes(root=datasets["orders"], target="tier_history", datasets_by_name=datasets) == 2


def test_interval_hops_are_to_one_routes() -> None:
    datasets = _versioned()
    found = routes(root=datasets["orders"], target="tier_history", datasets_by_name=datasets,
                   hop_filter=HopFilter.TO_ONE)
    assert sorted(_tokens(found)) == [("tier_at_sale",), ("tier_now",)]


def test_two_keyless_conditioned_hops_are_two_routes() -> None:
    datasets = _bands(range_key=False)
    assert count_routes(root=datasets["emp"], target="salgrade", datasets_by_name=datasets) == 2


def test_only_the_band_hop_is_a_to_one_route() -> None:
    datasets = _bands(range_key=True)
    found = routes(root=datasets["emp"], target="salgrade", datasets_by_name=datasets, hop_filter=HopFilter.TO_ONE)
    assert _tokens(found) == [("grade",)]


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_anchored_target_of_two_interval_hops_is_ambiguous(cond_backend: str) -> None:
    async with cf.engine(cond_backend) as eng:
        query = cf.q(population="orders", dimensions=["tier_history.tier"], metrics=[cf.REVENUE])
        with pytest.raises(UnresolvableDimensionRelationshipError) as refused:
            await eng.execute(query)
    assert "tier_at_sale" in str(refused.value), str(refused.value)
    assert "tier_now" in str(refused.value), str(refused.value)


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_anchored_target_of_one_interval_hop_takes_it(cond_backend: str) -> None:
    datasets = cf.all_datasets(orders=cf.orders_dataset(relationships=[cf.tier_at_sale()]))
    async with cf.engine(cond_backend, datasets) as eng:
        got = await cf.revenue_by(eng, "tier_history.tier", population="orders")
    assert got == cf.TIER_AT_SALE_REVENUE


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_anchored_band_target_takes_the_band_hop(cond_backend: str) -> None:
    async with cf.engine(cond_backend) as eng:
        resp = await eng.execute(cf.q(population="emp", dimensions=["salgrade.grade"],
                                      metrics=[{"metric": "count(emp.*)", "alias": "n"}]))
    assert cf.by(resp, "salgrade.grade", "n") == {1: 1, 3: 1, 4: 1, 5: 1}


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
async def test_an_anchored_target_of_two_unproven_band_hops_is_ambiguous(cond_backend: str) -> None:
    datasets = cf.all_datasets(**_bands(range_key=False))
    async with cf.engine(cond_backend, datasets) as eng:
        query = cf.q(population="emp", dimensions=["salgrade.grade"],
                                   metrics=[{"metric": "count(emp.*)", "alias": "n"}])
        with pytest.raises(UnresolvableDimensionRelationshipError) as refused:
            await eng.execute(query)
    assert "grade_floor" in str(refused.value), str(refused.value)
