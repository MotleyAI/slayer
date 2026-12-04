"""``matching_edges`` computes each edge's spellings once per call."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core import relationship_walker as rw
from slayer.core.enums import JoinType, RelationshipCardinality


def _edge(to: str, *, name: str | None = None, aliases: tuple[str, ...] = ()) -> rw.OrientedRelationship:
    return rw.OrientedRelationship(
        source_dataset="orders", to=to, column_pairs=[("k", "k")], join_type=JoinType.LEFT,
        cardinality=RelationshipCardinality.MANY_TO_ONE, name=name, declaring_dataset="orders", aliases=aliases,
    )


@pytest.fixture
def spellings(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    calls: list[Any] = []
    original = rw._spellings

    def counting(edge: rw.OrientedRelationship) -> tuple[tuple[str, ...], ...]:
        calls.append(edge)
        return original(edge)

    monkeypatch.setattr(rw, "_spellings", counting)
    return calls


def test_once_per_edge_on_a_miss(spellings: list[Any]) -> None:
    edges = [_edge("customers"), _edge("stores", name="shop"), _edge("regions", aliases=("area",))]
    assert rw.matching_edges(edges, "nothing_matches") == []
    assert len(spellings) <= len(edges)


def test_once_per_edge_on_a_late_hit(spellings: list[Any]) -> None:
    edges = [_edge("customers"), _edge("stores", name="shop"), _edge("regions", aliases=("area",))]
    assert rw.matching_edges(edges, "AREA") == [edges[2]]
    assert len(spellings) <= len(edges)
