"""Spec: lang/printer › the canonical form, printed with no catalog: ``AGG`` around each outermost aggregation, a
one-reference metric bare, placeholders in strings as parameters, every fill, and no deprecated setting."""

from __future__ import annotations

import re
from typing import Any

import pytest
from pydantic import ValidationError

from slayer.core.query import SlayerQuery
from slayer.core.syntax import SqlQuery, parse_statement
from slayer.storage.yaml_storage import YAMLStorage
from tests._slayer_sql_fixtures import seal_database
from tests._slayer_sql_printing import (
    AGGREGATIONS, PLACEHOLDERS, SETTING, SHARED_COLUMN_NAME, SHOP_JOIN, SPEC_GOLDENS, STAGE_READING_A_LATER_STAGE,
    holds, printed, spacing,
)

SINGLETON = {"name": "s", "population": "emp", "metrics": [{"metric": "emp.avg_sal", "alias": "v"}]}
GROUPED_STAGE = {"name": "s", "population": "orders", "dimensions": ["orders.status"],
                 "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}


@pytest.mark.parametrize("name", sorted(SPEC_GOLDENS))
def test_a_scenario_prints_its_statement(name: str) -> None:
    query, want = SPEC_GOLDENS[name]
    assert spacing(printed(query)) == spacing(want)


def _queries(statement: Any) -> list[SqlQuery]:
    """A statement's CTE queries, then the statement."""
    return [*(cte.query for cte in statement.ctes), statement]


def test_a_stage_reading_a_later_stage_prints_after_it_and_no_query_carries_a_setting() -> None:
    statement = parse_statement(printed(STAGE_READING_A_LATER_STAGE))
    assert isinstance(statement, SqlQuery)
    assert [cte.name.name for cte in statement.ctes] == ["b", "a"]
    assert [q.settings for q in _queries(statement)] == [None, None, None]


def test_stage_items_sharing_a_column_name_print_unaliased() -> None:
    text = printed(SHARED_COLUMN_NAME)
    assert holds(text, "orders.id, customers.id")
    assert "orders.status AS" not in text  # no other item shares its column name


def test_a_final_querys_items_get_no_added_alias() -> None:
    text = printed({"population": "orders", "dimensions": ["orders.id", "customers.id"]})
    assert holds(text, "SELECT DISTINCT orders.id, customers.id FROM orders")


# --------------------------------------------------------------------------- #
# AGG around each outermost aggregation
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(AGGREGATIONS))
def test_an_outermost_aggregation_prints_inside_agg(name: str) -> None:
    query, fragments = AGGREGATIONS[name]
    text = printed(query)
    for fragment in fragments:
        assert holds(text, fragment), text
    assert "AGG(AGG(" not in spacing(text)
    assert not re.search(r"AGG\((sum|avg|count|first)\([^)]*AGG\(", spacing(text)), text  # the inner one stays bare


def test_a_dimension_is_copied_as_written() -> None:
    """Only a metric, a filter and an order entry print ``AGG``; a dimension-only query has no ``GROUP BY``."""
    field = "rank(sum(orders.amount, partition_by=orders.status), direction='desc')"
    text = printed({"population": "orders", "dimensions": [{"field": field, "alias": "r"}],
                    "order": [{"field": "orders.id"}]})
    assert holds(text, f"SELECT DISTINCT {field} AS r FROM orders ORDER BY orders.id ASC NULLS DEFAULT")
    assert "GROUP BY" not in text


# --------------------------------------------------------------------------- #
# A metric that is one reference
# --------------------------------------------------------------------------- #
#: Name → (query or stage list, the reference, the ordinals its statement groups by).
ONE_REFERENCE: dict[str, tuple[Any, str, int]] = {
    "a dataset metric": ({"population": "orders", "metrics": ["orders.revenue"]}, "orders.revenue", 0),
    "a dataset metric by a dimension": (
        {"population": "orders", "dimensions": ["orders.status"], "metrics": ["orders.revenue"]}, "orders.revenue", 1),
    "a dataset metric by two keys": (
        {"population": "orders", "dimensions": ["orders.status"], "metrics": ["orders.revenue"],
         "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}]}, "orders.revenue", 2),
    "a stage column": ([GROUPED_STAGE, {"population": "s", "metrics": ["s.total"],
                                        "dimensions": ["s.status", {"field": "s.total", "alias": "t"}]}], "s.total", 2),
    "a singleton's field": ([SINGLETON, {"population": "emp", "metrics": ["s.v"]}], "s.v", 0),
    "a singleton's field by a dimension": (
        [SINGLETON, {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["s.v"]}], "s.v", 1),
    "a composite's metric": ({"population": "order_desk", "metrics": ["order_desk.total"]}, "order_desk.total", 0),
    "a composite's metric by a dimension": (
        {"population": "order_desk", "dimensions": ["order_desk.customers.tier"], "metrics": ["order_desk.total"]},
        "order_desk.total", 1),
    "a model-scoped metric": ({"population": "orders", "metrics": ["revenue_per_customer"]}, "revenue_per_customer", 0),
    "a model-scoped metric by a dimension": (
        {"population": "orders", "dimensions": ["orders.status"], "metrics": ["revenue_per_customer"]},
        "revenue_per_customer", 1),
    "over a joined population": ({"population": SHOP_JOIN, "dimensions": ["c.region"], "metrics": ["o.revenue"]},
                                 "o.revenue", 1),
}


def _final_select(text: str) -> str:
    """The final query's select list and what follows it."""
    return spacing(text).rsplit("SELECT ", 1)[1]


@pytest.mark.parametrize("name", sorted(ONE_REFERENCE))
def test_a_one_reference_metric_prints_bare(name: str) -> None:
    query, reference, keys = ONE_REFERENCE[name]
    final = _final_select(printed(query))
    items = re.split(r" (?:FROM|GROUP BY) ", final, maxsplit=1)[0]
    assert items.split(",")[-1] == reference
    grouping = "GROUP BY " + ",".join(str(i) for i in range(1, keys + 1)) if keys else "GROUP BY()"
    assert final.endswith(grouping), final


# --------------------------------------------------------------------------- #
# Placeholders in strings
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(PLACEHOLDERS))
def test_a_placeholder_in_a_string_prints_as_a_parameter(name: str) -> None:
    query, fragment = PLACEHOLDERS[name]
    assert holds(printed(query), fragment)


# --------------------------------------------------------------------------- #
# A fill whose values are no field
# --------------------------------------------------------------------------- #
#: Fill values → what the statement groups by.
UNFIELDED_FILLS = {
    "[10, 20]": "GROUP BY emp.deptno WITH FILL FROM ([10, 20])",
    "dept.deptno + 1": "GROUP BY emp.deptno WITH FILL FROM dept.deptno + 1",
    "order": "GROUP BY emp.deptno WITH FILL FROM (order)",
    "select.x": "GROUP BY emp.deptno WITH FILL FROM select.x",
}


@pytest.mark.parametrize("values", sorted(UNFIELDED_FILLS))
def test_a_fill_of_written_values_is_refused(monkeypatch: pytest.MonkeyPatch, values: str) -> None:
    """It prints, reading nothing, a statement that parses (refused when converted: test_slayer_sql_group_fill)."""
    seal_database(monkeypatch)

    def _read(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("storage was read")

    for method in ("get_dataset", "list_datasets", "list_datasources", "list_semantic_models"):
        monkeypatch.setattr(YAMLStorage, method, _read)
    text = printed({"population": "emp", "dimensions": [f"fill(emp.deptno, {values})"], "metrics": ["count(*)"]})
    assert holds(text, UNFIELDED_FILLS[values]), text
    assert isinstance(parse_statement(text), SqlQuery)


#: A bare name a statement would read as a query, per position → (query fields, what the statement holds).
QUERY_WORD_NAMES: dict[str, tuple[dict[str, Any], str]] = {
    "a dimension": ({"dimensions": ["select"]}, 'SELECT "select"'),
    "an operand": ({"dimensions": ["SELECT + 1"]}, 'SELECT "SELECT" + 1'),
    "a fill's values": ({"dimensions": ["fill(emp.deptno, with)"]}, 'WITH FILL FROM "with"'),
    "a filter": ({"dimensions": ["emp.deptno"], "filters": ["select = 1"]}, 'WHERE "select" = 1'),
    "an order key": ({"dimensions": ["emp.deptno"], "order": [{"field": "with", "direction": "desc"}]},
                     'ORDER BY "with" DESC'),
    "a metric argument": ({"metrics": ["sum(select)"]}, 'sum("select")'),
}


@pytest.mark.parametrize("name", sorted(QUERY_WORD_NAMES))
def test_a_name_spelled_like_a_query_start_prints_quoted(name: str) -> None:
    fields, held = QUERY_WORD_NAMES[name]
    text = printed({"population": "emp", "metrics": ["count(*)"], **fields})
    assert holds(text, held), text
    assert isinstance(parse_statement(text), SqlQuery)


def test_a_fills_values_print_without_their_comments() -> None:
    text = printed({"population": "emp", "dimensions": ["fill(emp.deptno, dept.deptno /* c */)"],
                    "metrics": ["count(*)"]})
    assert holds(text, "GROUP BY emp.deptno WITH FILL FROM dept.deptno"), text
    assert "/*" not in text


def test_a_fill_whose_values_open_a_query_never_reaches_the_printer() -> None:
    with pytest.raises(ValidationError):
        SlayerQuery.model_validate({"population": "emp", "dimensions": ["fill(emp.deptno, (SELECT 1))"],
                                    "metrics": ["count(*)"]})


# --------------------------------------------------------------------------- #
# The deprecated setting
# --------------------------------------------------------------------------- #
#: Queries the printer set the deprecated setting on.
ONCE_FLAGGED: dict[str, Any] = {
    "a bare name": {"population": "t", "dimensions": [{"field": "t.a + with", "alias": "x"}]},
    "an order entry naming no expression": {
        "population": "emp", "dimensions": ["emp.deptno"], "metrics": ["count(emp.*)"],
        "order": [{"field": "emp.sal_sum", "direction": "desc"}]},
    "an aggregate holding an aggregate": {"population": "emp", "dimensions": ["emp.deptno"],
                                          "metrics": ["avg(sum(emp.sal))"]},
    "a placeholder outside a string": {"population": "emp", "metrics": ["count(emp.*)"], "filters": ["emp.sal > {m}"],
                                       "variables": {"m": 10}},
    "a model-scoped metric": {"population": "orders", "metrics": ["revenue_per_customer"]},
    "a concept query": {"ontology": "Flights", "population": "Carrier", "dimensions": ["Carrier.name"],
                        "metrics": [{"metric": "count(Flight.*)", "alias": "n"}]},
    "a stage reading a later stage": STAGE_READING_A_LATER_STAGE,
    "stage items sharing a column name": SHARED_COLUMN_NAME,
    **{f"scenario: {name}": query for name, (query, _) in SPEC_GOLDENS.items()},
    **{f"aggregation: {name}": query for name, (query, _) in AGGREGATIONS.items()},
    **{f"placeholder: {name}": query for name, (query, _) in PLACEHOLDERS.items()},
    **{f"one reference: {name}": query for name, (query, _, _) in ONE_REFERENCE.items()},
}


@pytest.mark.parametrize("name", sorted(ONCE_FLAGGED))
def test_no_statement_holds_the_deprecated_setting(name: str) -> None:
    assert SETTING not in printed(ONCE_FLAGGED[name])


def test_a_concept_query_keeps_its_ontology_alone() -> None:
    assert spacing(printed(ONCE_FLAGGED["a concept query"])).endswith(spacing("WITH (ontology = 'Flights')"))


def test_an_interval_count_inside_a_quoted_identifier_prints_as_written() -> None:
    field = "orders.\"INTERVAL '{n}' day\""
    text = printed({"population": "orders", "dimensions": [{"field": field, "alias": "x"}], "variables": {"n": 3}})
    assert holds(text, f"SELECT DISTINCT {field} AS x FROM orders")
