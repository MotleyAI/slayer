"""The Ossie-side readings of a model-scoped metric hold each FILTER where it is written.

Spec: queries/model-scoped-metrics; queries/ossie-l3-binding › Model-scoped metrics are judged by their components.
"""

from __future__ import annotations

import pytest
from sqlglot import exp

from slayer.core.errors import OssieErrorCode
from slayer.core.ossie_validity import parse_ossie_sql, parse_slayer_reading
from slayer.storage.model_metric_rules import metric_references
from slayer.storage.semantic_models import analyse_model_scoped

OSSIE_SQL = "OSSIE_SQL_2026"
AMBIGUOUS = OssieErrorCode.E_AMBIGUOUS_MEASURE_GRAIN
EAST = "customers.region = 'EAST'"


def _tree(text: str) -> exp.Expr:
    tree, problem = parse_slayer_reading(text, OSSIE_SQL)
    assert tree is not None, problem
    return tree


@pytest.mark.parametrize("text", [
    "SUM(orders.amount) FILTER (WHERE orders.status = 'x')",
    "AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)",
    f"COALESCE(AGG(orders.total_revenue), 0) FILTER (WHERE {EAST})",
    "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY orders.amount)",
    "SUM(orders.amount) OVER (PARTITION BY orders.status)",
    "CASE WHEN SUM(orders.amount) > 0 THEN 1 ELSE 0 END",
])
def test_a_text_sqlglot_reads_keeps_its_tree(text: str) -> None:
    assert parse_slayer_reading(text, OSSIE_SQL) == parse_ossie_sql(text, OSSIE_SQL)


def test_a_filter_on_a_metric_name_holds_the_name() -> None:
    [clause] = _tree(f"revenue_per_customer FILTER (WHERE {EAST})").find_all(exp.Filter)
    assert isinstance(clause.this, exp.Column)
    assert clause.this.name == "revenue_per_customer"


def test_a_filter_on_a_parenthesised_term_keeps_its_condition() -> None:
    [clause] = _tree("(AGG(orders.total_revenue)) FILTER (WHERE orders.amount > AVG(orders.amount))").find_all(exp.Filter)
    assert clause.expression.find(exp.Avg) is not None


def test_nested_filters_are_each_kept() -> None:
    tree = _tree(f"(SUM(orders.amount) FILTER (WHERE orders.amount > 1)) FILTER (WHERE {EAST})")
    assert len(list(tree.find_all(exp.Filter))) == 2


@pytest.mark.parametrize("text", [
    f"(SUM(orders.amount)) FILTER (WHERE {EAST})",
    f"COALESCE(AGG(orders.total_revenue), 0) FILTER (WHERE {EAST})",
    f"(SUM(orders.amount) FILTER (WHERE orders.amount > 1)) FILTER (WHERE {EAST})",
    f"(SUM(orders.amount) FILTER (WHERE {EAST})) FILTER (WHERE orders.amount > 1)",
], ids=["parenthesised", "scalar_over_agg", "outer_reads_another", "inner_reads_another"])
def test_an_enclosing_filter_reading_another_dataset_is_ambiguous(text: str) -> None:
    analysis = analyse_model_scoped(text, metric_names=set())
    assert analysis.homes == ["orders"]
    assert [(p.code, p.evaluable) for p in analysis.problems] == [(AMBIGUOUS, True)]


def test_a_filtered_metric_name_is_a_metric_reference_with_its_condition_datasets() -> None:
    analysis = analyse_model_scoped(f"revenue_per_customer FILTER (WHERE {EAST})",
                                    metric_names={"revenue_per_customer"})
    assert (analysis.metrics, analysis.problems) == (["revenue_per_customer"], [])
    assert [(f.name, f.datasets) for f in analysis.filtered] == [("revenue_per_customer", ["customers"])]


@pytest.mark.parametrize("text", [
    f"(revenue_per_customer) FILTER (WHERE {EAST})", f"revenue_per_customer FILTER (WHERE {EAST})"])
def test_a_filters_condition_is_a_reference(text: str) -> None:
    assert metric_references(text) == ({"customers"}, {"revenue_per_customer"})
