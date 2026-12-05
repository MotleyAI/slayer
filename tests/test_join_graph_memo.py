"""The query-scoped join-graph memo: each node's incident edges, the universe's detached datasets and the route
search's hop lists are built once per statement, never served stale or outside a scope."""

from __future__ import annotations

from collections import Counter
from contextvars import ContextVar
from typing import Any

import pytest

from slayer.core import relationship_walker as rw
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.relationship_search import _Graph, count_routes, routes, shortest_route
from slayer.core.time_spine import spine_dataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2212_fixtures import q, seed_engine

BuildKey = tuple[int, tuple[tuple[str, int], ...]]


def _universe() -> dict[str, SlayerDataset]:
    orders = SlayerDataset(
        name="orders", sql_table="orders", data_source="ds", default_time_dimension="ordered_at",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="ordered_at", datatype=DataType.DATETIME)],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)],
    )
    customers = SlayerDataset(
        name="customers", sql_table="customers", data_source="ds",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="region", datatype=DataType.STRING)],
    )
    notes = SlayerDataset(
        name="notes", sql_table="notes", data_source="ds",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)],
    )
    return {d.name: d for d in (orders, customers, notes, spine_dataset(data_source="ds"))}


def _key(dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> BuildKey:
    return id(dataset), tuple((n, id(m)) for n, m in datasets_by_name.items())


@pytest.fixture
def builds(monkeypatch: pytest.MonkeyPatch) -> Counter[BuildKey]:
    """Counts ``_build_neighbors`` calls by (dataset, universe) identity."""
    out: Counter[BuildKey] = Counter()
    original = rw._build_neighbors

    def counting(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> Any:
        out[_key(dataset, datasets_by_name)] += 1
        return original(dataset=dataset, datasets_by_name=datasets_by_name)

    monkeypatch.setattr(rw, "_build_neighbors", counting)
    return out


def _neighbors(name: str, universe: dict[str, SlayerDataset]) -> list[rw.OrientedRelationship]:
    return rw.neighbors(dataset=universe[name], datasets_by_name=universe)


def test_incident_edges_built_once_per_scope(builds: Counter[BuildKey]) -> None:
    u = _universe()
    with rw.relationship_graph_memo():
        for _ in range(3):
            for name in u:
                _neighbors(name, u)
        shortest_route(root=u["orders"], target="customers", datasets_by_name=u)
        count_routes(root=u["orders"], target="customers", datasets_by_name=u)
        routes(root=u["customers"], target="orders", datasets_by_name=u)
    assert builds
    assert set(builds.values()) == {1}


def test_no_memo_outside_a_scope(builds: Counter[BuildKey]) -> None:
    u = _universe()
    _neighbors("orders", u)
    _neighbors("orders", u)
    assert builds[_key(u["orders"], u)] == 2


def test_scope_closes(builds: Counter[BuildKey]) -> None:
    u = _universe()
    with rw.relationship_graph_memo():
        _neighbors("orders", u)
    with rw.relationship_graph_memo():
        _neighbors("orders", u)
    _neighbors("orders", u)
    assert builds[_key(u["orders"], u)] == 3


def test_copied_dataset_misses(builds: Counter[BuildKey]) -> None:
    u = _universe()
    copied = u["orders"].model_copy(update={"relationships": []})
    u2 = {**u, "orders": copied}
    with rw.relationship_graph_memo():
        before = _neighbors("orders", u)
        after = _neighbors("orders", u2)
    assert len(builds) == 2
    assert [e.to for e in before] != [e.to for e in after]


def test_reordered_universe_misses(builds: Counter[BuildKey]) -> None:
    u = _universe()
    reordered = dict(reversed(list(u.items())))
    with rw.relationship_graph_memo():
        forward = _neighbors("time_spine", u)
        backward = _neighbors("time_spine", reordered)
    assert len(builds) == 2
    assert [e.to for e in forward] == [e.to for e in rw.neighbors(dataset=u["time_spine"], datasets_by_name=u)]
    assert [e.to for e in backward] == [e.to for e in rw.neighbors(dataset=u["time_spine"],
                                                                   datasets_by_name=reordered)]


def test_hit_returns_fresh_list_of_shared_edges() -> None:
    u = _universe()
    with rw.relationship_graph_memo():
        first = _neighbors("customers", u)
        expected = list(first)
        first.clear()
        second = _neighbors("customers", u)
        third = _neighbors("customers", u)
    assert second is not third
    assert second == expected
    assert all(a is b for a, b in zip(second, third, strict=True))


def test_detached_names_shared_in_scope() -> None:
    u = _universe()
    with rw.relationship_graph_memo():
        first = rw._detached_names(u)
        assert first == {"customers", "notes"}
        assert rw._detached_names(u) is first


def test_route_search_hops_shared_in_scope() -> None:
    u = _universe()
    with rw.relationship_graph_memo():
        first = _Graph(u).incident("orders")
        second = _Graph(u).incident("orders")
    assert first
    assert all(a is b for a, b in zip(first, second, strict=True))


def _baseline(name: str, u: dict[str, SlayerDataset]) -> dict[str, bool]:
    with rw.observe_traversals() as sink:
        _neighbors(name, u)
    return dict(sink)


def test_hit_records_traversals_like_a_build() -> None:
    u = _universe()
    expected = _baseline("orders", u)
    assert expected
    with rw.relationship_graph_memo():
        _neighbors("orders", u)  # built with no sink open
        with rw.observe_traversals() as outer:
            _neighbors("orders", u)
            with rw.observe_traversals() as inner:
                _neighbors("orders", u)
        with rw.observe_traversals() as later:
            _neighbors("orders", u)
    assert dict(outer) == dict(inner) == dict(later) == expected


def test_strict_records_survive_hits() -> None:
    u = _universe()
    with rw.observe_traversals() as plain:
        rw.resolve_hop(current=u["orders"], token="customers", datasets_by_name=u)
        _neighbors("orders", u)
    with rw.relationship_graph_memo():
        _neighbors("orders", u)
        with rw.observe_traversals() as memoised:
            rw.resolve_hop(current=u["orders"], token="customers", datasets_by_name=u)
            _neighbors("orders", u)
    assert dict(memoised) == dict(plain)
    assert memoised["customers"] is True


async def test_statement_builds_each_node_once(builds: Counter[BuildKey], monkeypatch: pytest.MonkeyPatch) -> None:
    planning: ContextVar[bool] = ContextVar("planning", default=False)
    inside: Counter[BuildKey] = Counter()
    original_plan = SlayerQueryEngine._plan_and_render_statement
    original_build = rw._build_neighbors

    async def plan(self: SlayerQueryEngine, **kwargs: Any) -> Any:
        token = planning.set(True)
        try:
            return await original_plan(self, **kwargs)
        finally:
            planning.reset(token)

    def counting(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> Any:
        if planning.get():
            inside[_key(dataset, datasets_by_name)] += 1
        return original_build(dataset=dataset, datasets_by_name=datasets_by_name)

    monkeypatch.setattr(SlayerQueryEngine, "_plan_and_render_statement", plan)
    monkeypatch.setattr(rw, "_build_neighbors", counting)
    async with seed_engine("duckdb") as engine:
        resp = await engine.execute(q(
            dimensions=["customers.region", "orders.status"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "rev"}, {"metric": "sum(returns.amount)", "alias": "ret"},
                     {"metric": "count(visits.*)", "alias": "vis"}],
        ))
    assert resp.data
    assert inside
    assert {k: n for k, n in inside.items() if n > 1} == {}
