"""``metric_text_at_path`` re-roots every reference and ``*`` at any depth, keeping each segment's quoting."""

from __future__ import annotations

import pytest

from slayer.core.syntax import (
    canonical_metric_text,
    legacy_spans,
    metric_text_at_path,
    onto_path,
    parse_expr,
    walk_references,
)

AT = ("customers",)


@pytest.mark.parametrize(("text", "expected"), [
    ("(count(*)) FILTER (WHERE status = 'paid')", "(count(customers.*)) FILTER (WHERE customers.status = 'paid')"),
    ("count(*) FILTER (WHERE status = 'paid')", "count(customers.*) FILTER (WHERE customers.status = 'paid')"),
    ("cumsum(sum(amount))", "cumsum(sum(customers.amount))"),
    ("SUM(SUM(amount)) OVER ()", "SUM(SUM(customers.amount)) OVER ()"),
    ("count(*) + sum(amount)", "count(customers.*) + sum(customers.amount)"),
    ("(sum(amount) / count(*)) FILTER (WHERE status = 'paid')",
     "(sum(customers.amount) / count(customers.*)) FILTER (WHERE customers.status = 'paid')"),
    ("sum(amount, partition_by=status)", "sum(customers.amount, partition_by=customers.status)"),
], ids=["parenthesised_filtered", "filtered", "transform", "window", "arithmetic", "filtered_ratio", "partition_key"])
def test_every_reference_and_star_is_read_under_the_path(text: str, expected: str) -> None:
    assert metric_text_at_path(text, path=AT) == expected


@pytest.mark.parametrize(("text", "expected"), [
    ("amount", "customers.amount"),
    ("count(*)", "count(customers.*)"),
    ("orders.amount", "customers.orders.amount"),
    ('"Amt" + 1', 'customers."Amt" + 1'),
    ('sum("Amt") FILTER (WHERE "S" = 1)', 'sum(customers."Amt") FILTER (WHERE customers."S" = 1)'),
])
def test_quoting_and_qualified_references_are_kept(text: str, expected: str) -> None:
    assert metric_text_at_path(text, path=AT) == expected


def test_an_upper_case_partition_key_is_rerooted() -> None:
    assert metric_text_at_path("rank(sum(amount), PARTITION_BY=[status])", path=AT) == (
        "rank(sum(customers.amount), PARTITION_BY=[customers.status])")


def test_an_upper_case_partition_key_is_a_reference() -> None:
    names = {ref.name for ref, _ in walk_references(parse_expr("rank(sum(amount), PARTITION_BY=[status])"))}
    assert names == {"amount", "status"}


def test_onto_path_reroots_a_star() -> None:
    assert canonical_metric_text(onto_path(parse_expr("count(*) FILTER (WHERE s = 1)"), AT)) == (
        "count(customers.*) FILTER (WHERE customers.s = 1)")


def test_the_method_call_twin_reroots_its_source() -> None:
    assert canonical_metric_text(parse_expr("customers.count(*)")) == "count(customers.*)"
    assert [s.twin for s in legacy_spans("customers.count(*)")] == ["count(customers.*)"]
