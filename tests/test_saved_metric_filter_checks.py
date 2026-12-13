"""Saved-metric dependency checks walk a ``FILTER``-ed term and a window like any other metric context."""

from __future__ import annotations

import pytest

from slayer.core.syntax import metric_dependency_problems

FIELDS = frozenset({"amount", "status"})


@pytest.mark.parametrize("expression", [
    "a FILTER (WHERE status = 'paid')",
    "AGG(a) FILTER (WHERE status = 'paid')",
    "(a + 1) FILTER (WHERE status = 'paid')",
], ids=["bare", "agg", "parenthesised"])
def test_a_filtered_self_reference_is_a_cycle(expression: str) -> None:
    (problem,) = metric_dependency_problems([("a", expression)])
    assert problem == "saved metric 'a' has a cyclic reference: a → a"


def test_a_filtered_two_metric_cycle_is_reported() -> None:
    problems = metric_dependency_problems([("a", "b FILTER (WHERE status = 'paid')"), ("b", "a * 2")])
    assert all(p is not None and "cyclic" in p for p in problems)


def test_a_filtered_unknown_metric_is_reported() -> None:
    (problem,) = metric_dependency_problems([("a", "x FILTER (WHERE status = 'paid')")])
    assert problem is not None
    assert "'x' is not a saved metric" in problem


def test_a_filtered_peer_resolves() -> None:
    assert metric_dependency_problems([("r", "sum(amount)"), ("paid", "r FILTER (WHERE status = 'paid')")],
                                      fields=FIELDS) == [None, None]


@pytest.mark.parametrize(("expression", "name"), [
    ("r FILTER (WHERE nope = 1)", "nope"),
    ("AGG(r) FILTER (WHERE nope = 1)", "nope"),
    ("sum(amount) FILTER (WHERE nope = 1)", "nope"),
], ids=["metric", "agg", "written_out"])
def test_a_filter_condition_reading_a_non_field_is_reported(expression: str, name: str) -> None:
    problems = metric_dependency_problems([("r", "sum(amount)"), ("m", expression)], fields=FIELDS)
    assert problems[0] is None
    assert problems[1] is not None
    assert f"'{name}'" in problems[1]


def test_a_filter_condition_is_unchecked_without_fields() -> None:
    assert metric_dependency_problems([("r", "sum(amount)"), ("m", "r FILTER (WHERE nope = 1)")]) == [None, None]


@pytest.mark.parametrize(("expression", "ok"), [
    ("SUM(x) OVER ()", False), ("SUM(amount) OVER ()", True), ("SUM(SUM(x)) OVER ()", False),
    ("SUM(SUM(amount)) OVER (PARTITION BY status)", True),
])
def test_a_window_functions_input_is_checked_like_an_aggregations(expression: str, ok: bool) -> None:
    (problem,) = metric_dependency_problems([("m", expression)], fields=FIELDS)
    if ok:
        assert problem is None
    else:
        assert problem is not None
        assert "'x'" in problem
