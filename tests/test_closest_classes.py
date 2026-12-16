"""The closest-candidate helper: candidates every candidate they determine determines back, grouped into twin classes
(spec: queries/population › Dimension-determined default; queries/semantics › An aggregation binds from its own
anchor)."""

from __future__ import annotations

from collections.abc import Callable

from slayer.engine.population.anchors import closest_classes


def _relation(*pairs: tuple[str, str]) -> Callable[[str, str], bool]:
    edges = set(pairs)
    return lambda c, d: c == d or (c, d) in edges


def _classes(candidates: list[str], *pairs: tuple[str, str]) -> list[list[str]]:
    return sorted(sorted(c) for c in closest_classes(candidates, determines=_relation(*pairs)))


def test_a_comparable_chain_has_one_closest() -> None:
    chain = [("orders", "customers"), ("orders", "regions"), ("customers", "regions")]
    assert _classes(["orders", "customers", "regions"], *chain) == [["regions"]]


def test_non_comparable_candidates_are_each_closest() -> None:
    assert _classes(["a", "b"]) == [["a"], ["b"]]


def test_one_to_one_twins_are_one_class() -> None:
    assert _classes(["u", "v"], ("u", "v"), ("v", "u")) == [["u", "v"]]


def test_a_directed_cycle_is_one_class() -> None:
    cycle = [(c, d) for c in "xyz" for d in "xyz" if c != d]
    assert _classes(["x", "y", "z"], *cycle) == [["x", "y", "z"]]


def test_twins_below_a_finer_candidate() -> None:
    pairs = [("orders", "u"), ("orders", "v"), ("u", "v"), ("v", "u")]
    assert _classes(["orders", "u", "v"], *pairs) == [["u", "v"]]
