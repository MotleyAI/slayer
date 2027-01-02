"""Spec: lang/printer › every native query prints as one statement, in one canonical form."""

from __future__ import annotations

import re
from typing import Any

import pytest
from pydantic import ValidationError

from slayer.core.errors import UnsupportedSlayerSqlError
from slayer.core.query import SlayerQuery
from slayer.core.syntax import SqlQuery, parse_statement
from slayer.storage.yaml_storage import YAMLStorage
from tests._slayer_sql_fixtures import seal_database
from tests._slayer_sql_roundtrip import to_slayer_sql


def _canonical_spacing(text: str) -> str:
    """``text`` up to whitespace: runs collapsed, none beside parentheses, brackets or commas."""
    return re.sub(r"\s*([(),\[\]])\s*", r"\1", " ".join(text.split()))


def assert_prints(query: Any, want: str) -> None:
    assert _canonical_spacing(to_slayer_sql(query)) == _canonical_spacing(want)


#: The spec's scenarios and one golden per row of the canonical form: name → (query, statement).
GOLDENS: dict[str, tuple[Any, str]] = {
    "a grouped query": (
        {"population": "emp", "dimensions": ["emp.deptno"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "year", "alias": "y", "date_range": ["1981", "1982"]}],
         "metrics": [{"metric": "emp.sum_sal", "alias": "s", "label": "Payroll"}, "count(emp.*)"],
         "filter": ["emp.job <> 'PRESIDENT'", "sum(emp.sal) > 1000"], "order": [{"field": "s", "direction": "desc"}],
         "limit": 5, "time_zone": "UTC"},
        "SELECT emp.deptno, date_trunc('year', emp.hiredate) AS y WITH (date_range = ['1981', '1982']), "
        "emp.sum_sal AS s WITH (label = 'Payroll'), AGG(count(emp.*)) FROM emp WHERE emp.job <> 'PRESIDENT' "
        "GROUP BY 1, 2 HAVING AGG(sum(emp.sal)) > 1000 ORDER BY s DESC NULLS DEFAULT LIMIT 5 "
        "WITH (time_zone = 'UTC')"),
    "dimension-only, distinct": ({"population": "emp", "dimensions": ["emp.job"]}, "SELECT DISTINCT emp.job FROM emp"),
    "dimension-only, not distinct": ({"population": "emp", "dimensions": ["emp.job"], "distinct_dimension_values": False},
                                     "SELECT emp.job FROM emp"),
    "stages and extensions": (
        [{"name": "s", "population": "emp",
          "extensions": [{"dataset": "emp", "metrics": [{"name": "top_sal", "expression": "max(sal)"}]}],
          "dimensions": ["emp.deptno"], "metrics": ["emp.top_sal"]},
         {"population": "s", "metrics": [{"metric": "min(s.top_sal)", "alias": "m"}]}],
        "WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, emp.top_sal FROM emp "
        "GROUP BY 1) SELECT AGG(min(s.top_sal)) AS m FROM s"),
    "a root-less query": ({"dimensions": ["emp.deptno"], "metrics": ["count(dept.*)"]},
                          "SELECT emp.deptno, AGG(count(dept.*)) GROUP BY 1"),
    "version is not printed": ({"version": SlayerQuery.model_fields["version"].default, "population": "emp",
                                "dimensions": ["emp.job"]}, "SELECT DISTINCT emp.job FROM emp"),
    "a population that is no plain identifier": ({"population": "my data", "metrics": ["count(*)"]},
                                                  'SELECT AGG(count(*)) FROM "my data"'),
    "the final name": ({"name": "q", "population": "emp", "metrics": ["count(emp.*)"]},
                       "SELECT AGG(count(emp.*)) FROM emp WITH (name = 'q')"),
    "a relationship extension and an object-form metric": (
        {"population": "emp", "extensions": [{"dataset": "emp", "relationships": [
            {"name": "home", "to": "dept", "from_columns": ["deptno"], "to_columns": ["deptno"]}],
            "metrics": [{"name": "m", "expression": {"sql": "max(sal)"}, "label": "Top"}]}],
         "dimensions": ["emp.home.dname"]},
        "WITH EXTEND emp (METRIC m WITH (expression = (sql = 'max(sal)'), label = 'Top'), "
        "RELATIONSHIP home TO dept ON (deptno) = (deptno)) SELECT DISTINCT emp.home.dname FROM emp"),
    "filters split by syntax": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["cumsum(sum(emp.sal))"],
         "filter": ["cumsum(sum(emp.sal)) > 0", "emp.sal > 0", "AGG(emp.sum_sal) > 0"]},
        "SELECT emp.deptno, cumsum(AGG(sum(emp.sal))) FROM emp WHERE emp.sal > 0 GROUP BY 1 "
        "HAVING cumsum(AGG(sum(emp.sal))) > 0 AND AGG(emp.sum_sal) > 0"),
    "order, limit and offset": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["count(emp.*)"],
         "order": [{"field": "emp.deptno", "direction": "asc", "nulls": "first"},
                   {"field": "count(emp.*)", "direction": "desc", "nulls": "last"}], "limit": 5, "offset": 2},
        "SELECT emp.deptno, AGG(count(emp.*)) FROM emp GROUP BY 1 ORDER BY emp.deptno ASC NULLS FIRST, "
        "AGG(count(emp.*)) DESC NULLS LAST LIMIT 5 OFFSET 2"),
    "every other setting, in order": (
        {"population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "month"}],
         "metrics": ["count(emp.*)"], "population_inferred": True, "variables": {"d": [1, 2], "s": "x"},
         "time_zone": "UTC", "to_many_handling": "error", "whole_periods_only": True,
         "main_time_dimension": "emp.hiredate"},
        "SELECT date_trunc('month', emp.hiredate), AGG(count(emp.*)) FROM emp GROUP BY 1 WITH (main_time_dimension = "
        "'emp.hiredate', whole_periods_only = TRUE, to_many_handling = 'error', time_zone = 'UTC', "
        "variables = (d = [1, 2], s = 'x'), population_inferred = TRUE)"),
    "item metadata of every kind": (
        {"population": "emp", "dimensions": [{"field": "emp.job", "label": "Job"}],
         "metrics": [{"metric": "count(emp.*)", "alias": "n", "label": "N", "description": "Staff",
                      "datatype": "Integer", "meta": {"unit": "people", "tags": ["a", "b"]}}]},
        "SELECT emp.job WITH (label = 'Job'), AGG(count(emp.*)) AS n WITH (label = 'N', description = 'Staff', "
        "type = 'Integer', meta = (tags = ['a', 'b'], unit = 'people')) FROM emp GROUP BY 1"),
    "a bare with is parenthesised": ({"population": "t", "dimensions": [{"field": "t.a + with", "alias": "x"}]},
                                     "SELECT DISTINCT (t.a + with) AS x FROM t"),
    "an order field naming no expression": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["count(emp.*)"],
         "order": [{"field": "emp.sal_sum", "direction": "desc"}]},
        "SELECT emp.deptno, AGG(count(emp.*)) FROM emp GROUP BY 1 ORDER BY emp.sal_sum DESC NULLS DEFAULT"),
    "a literal metric": ({"population": "emp", "metrics": [{"metric": "1", "alias": "one"}]},
                         "SELECT 1 AS one FROM emp GROUP BY ()"),
    "an escaped brace in a string": (
        {"population": "emp", "metrics": ["count(emp.*)"], "filter": ["emp.ename = '{{x}}'"]},
        "SELECT AGG(count(emp.*)) FROM emp WHERE emp.ename = '{x}'"),
    "an aggregate-looking dimension": (
        {"population": "emp", "dimensions": [{"field": "rank(sum(emp.sal, partition_by=emp.deptno))", "alias": "r"}],
         "order": [{"field": "emp.ename"}]},
        "SELECT DISTINCT rank(sum(emp.sal, partition_by=emp.deptno)) AS r FROM emp "
        "ORDER BY emp.ename ASC NULLS DEFAULT"),
    # Grouping lists every dimension and time dimension, in select-list order.
    "a metric with one time dimension": (
        {"population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "year"}],
         "metrics": ["count(emp.*)"]},
        "SELECT date_trunc('year', emp.hiredate), AGG(count(emp.*)) FROM emp GROUP BY 1"),
    "mixed dimensions and time dimensions": (
        {"population": "emp", "dimensions": ["emp.deptno", "emp.job"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "month"}], "metrics": ["count(emp.*)"]},
        "SELECT emp.deptno, emp.job, date_trunc('month', emp.hiredate), AGG(count(emp.*)) FROM emp GROUP BY 1, 2, 3"),
    "a custom granularity": (
        {"population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "fortnight"}],
         "metrics": ["count(emp.*)"]},
        "SELECT date_trunc('fortnight', emp.hiredate), AGG(count(emp.*)) FROM emp GROUP BY 1"),
    "several time dimensions": (
        {"population": "emp", "dimensions": ["emp.deptno"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "year"},
                             {"field": "emp.hiredate", "granularity": "month", "alias": "m"}],
         "metrics": ["count(emp.*)"]},
        "SELECT emp.deptno, date_trunc('year', emp.hiredate), date_trunc('month', emp.hiredate) AS m, "
        "AGG(count(emp.*)) FROM emp GROUP BY 1, 2, 3"),
}


@pytest.mark.parametrize("name", sorted(GOLDENS))
def test_golden(name: str) -> None:
    query, want = GOLDENS[name]
    assert_prints(query, want)


@pytest.mark.parametrize("name", sorted(GOLDENS))
def test_a_query_and_its_dict_form_print_the_same(name: str) -> None:
    query, _ = GOLDENS[name]
    stages = query if isinstance(query, list) else [query]
    models = [SlayerQuery.model_validate(s) for s in stages]
    built = models if isinstance(query, list) else models[0]
    dumped = [m.model_dump() for m in models] if isinstance(query, list) else models[0].model_dump()
    assert to_slayer_sql(built) == to_slayer_sql(dumped) == to_slayer_sql(query)


def test_mixed_stage_forms_print_the_same() -> None:
    query, _ = GOLDENS["stages and extensions"]
    assert to_slayer_sql([SlayerQuery.model_validate(query[0]), query[1]]) == to_slayer_sql(query)


def test_printing_is_deterministic() -> None:
    query, _ = GOLDENS["a grouped query"]
    assert len({to_slayer_sql(query) for _ in range(3)}) == 1


def test_equal_maps_print_alike() -> None:
    query = {"population": "emp", "metrics": [{"metric": "count(emp.*)", "meta": {"a": 1, "b": {"c": 2, "d": 3}}}],
             "variables": {"x": 1, "y": 2}}
    reordered = {**query, "metrics": [{"metric": "count(emp.*)", "meta": {"b": {"d": 3, "c": 2}, "a": 1}}],
                 "variables": {"y": 2, "x": 1}}
    assert to_slayer_sql(reordered) == to_slayer_sql(query)


def test_no_catalog_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)

    def _read(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("storage was read")

    for method in ("get_dataset", "list_datasets", "list_datasources", "list_semantic_models"):
        monkeypatch.setattr(YAMLStorage, method, _read)
    assert_prints({"population": "nowhere", "dimensions": ["nowhere.x"], "metrics": ["sum(elsewhere.y)"]},
                  "SELECT nowhere.x, AGG(sum(elsewhere.y)) FROM nowhere GROUP BY 1")


def test_a_date_trunc_dimension_prints_as_a_dimension() -> None:
    assert_prints({"population": "emp", "dimensions": [{"field": "date_trunc('quarter', emp.hiredate)", "alias": "q"}],
                   "metrics": ["count(emp.*)"]},
                  "SELECT date_trunc('quarter', emp.hiredate) AS q WITH (dimension = TRUE), AGG(count(emp.*)) FROM emp "
                  "GROUP BY 1")


def test_a_stage_prints_after_the_stage_it_reads() -> None:
    assert_prints([{"name": "a", "population": "b", "metrics": ["avg(b.amount_sum)"]},
                  {"name": "b", "population": "orders", "dimensions": ["orders.customer_id"],
                   "metrics": ["sum(orders.amount)"]},
                  {"population": "a", "metrics": ["max(a.amount_sum_avg)"]}],
                  "WITH b AS (SELECT orders.customer_id, AGG(sum(orders.amount)) FROM orders GROUP BY 1), "
                  "a AS (SELECT AGG(avg(b.amount_sum)) FROM b) SELECT AGG(max(a.amount_sum_avg)) FROM a")


def test_an_empty_extension_is_not_printed() -> None:
    assert_prints({"population": "emp", "extensions": [{"dataset": "emp"}], "dimensions": ["emp.job"]},
                  "SELECT DISTINCT emp.job FROM emp")


def test_a_line_comment_ends_its_line() -> None:
    printed = to_slayer_sql({"population": "emp", "metrics": [{"metric": "sum(emp.sal) --pay", "alias": "v"}]})
    statement = parse_statement(printed)
    assert isinstance(statement, SqlQuery)
    [item] = statement.body.items
    assert item.alias is not None
    assert item.alias.name == "v"


def test_a_set_query_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    stages = [{"name": "a", "population": "emp", "dimensions": ["emp.job"]},
              {"name": "b", "population": "emp", "dimensions": ["emp.job"]},
              {"operation": "union", "inputs": ["a", "b"]}]
    with pytest.raises(UnsupportedSlayerSqlError, match="UNION"):
        to_slayer_sql(stages)


def _validate_each(stages: Any) -> None:
    for stage in stages if isinstance(stages, list) else [stages]:
        SlayerQuery.model_validate(stage)


@pytest.mark.parametrize("bad", [
    {"population": "emp", "nosuch": 1},
    {"population": "emp", "dimensions": ["emp.job"], "metrics": ["count(emp.*)"], "distinct_dimension_values": False},
    [{"population": "emp", "dimensions": ["emp.job"]}, {"population": "emp", "limit": "many"}],
], ids=["unknown key", "invalid setting", "invalid stage"])
def test_invalid_input_fails_with_the_querys_own_error(bad: Any) -> None:
    with pytest.raises(ValidationError) as want:
        _validate_each(bad)
    with pytest.raises(ValidationError) as got:
        to_slayer_sql(bad)
    assert got.value.errors(include_context=False) == want.value.errors(include_context=False)


JOINED = {"dataset": "orders", "alias": "o",
          "joins": [{"type": "inner", "dataset": "customers", "alias": "c", "on": "c.id = o.customer_id"}]}


@pytest.mark.parametrize(("metric", "agg"), [
    ("sum(o.amount) filter (where o.discount > 1)", "AGG(sum(o.amount) filter (where o.discount > 1))"),
    ("sum(o.amount)   FILTER(WHERE o.discount > 1) + 1", "AGG(sum(o.amount)   FILTER(WHERE o.discount > 1)) + 1"),
    ("sum(o.amount) FILTER (WHERE o.status = 'filter (x')", "AGG(sum(o.amount) FILTER (WHERE o.status = 'filter (x'))"),
], ids=["lower case", "no space before the parenthesis", "a parenthesis in a string"])
def test_agg_encloses_the_filter_clause_as_written(metric: str, agg: str) -> None:
    assert f"SELECT {agg} AS x FROM" in to_slayer_sql({"population": JOINED, "metrics": [{"metric": metric, "alias": "x"}]})
