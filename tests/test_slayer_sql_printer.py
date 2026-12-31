"""Spec: lang/printer › a native query or stage list prints as one statement, in one canonical form."""

from __future__ import annotations

import re
from typing import Any, Optional

import pytest
from pydantic import BaseModel, ValidationError

from slayer.core.query import SetQuery, SlayerQuery
from slayer.core.syntax import SqlQuery, parse_statement, render_statement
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
        "AGG(emp.sum_sal) AS s WITH (label = 'Payroll'), count(emp.*) FROM emp WHERE emp.job <> 'PRESIDENT' "
        "GROUP BY 1, 2 HAVING sum(emp.sal) > 1000 ORDER BY s DESC NULLS DEFAULT LIMIT 5 "
        "WITH (time_zone = 'UTC', native_names = TRUE)"),
    "dimension-only, distinct": ({"population": "emp", "dimensions": ["emp.job"]}, "SELECT DISTINCT emp.job FROM emp"),
    "dimension-only, not distinct": ({"population": "emp", "dimensions": ["emp.job"], "distinct_dimension_values": False},
                                     "SELECT emp.job FROM emp"),
    "stages and extensions": (
        [{"name": "s", "population": "emp",
          "extensions": [{"dataset": "emp", "metrics": [{"name": "top_sal", "expression": "max(sal)"}]}],
          "dimensions": ["emp.deptno"], "metrics": ["emp.top_sal"]},
         {"population": "s", "metrics": [{"metric": "min(s.top_sal)", "alias": "m"}]}],
        "WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, AGG(emp.top_sal) FROM emp "
        "GROUP BY 1 WITH (native_names = TRUE)) SELECT min(s.top_sal) AS m FROM s WITH (native_names = TRUE)"),
    "a root-less query": ({"dimensions": ["emp.deptno"], "metrics": ["count(dept.*)"]},
                          "SELECT emp.deptno, count(dept.*) GROUP BY 1"),
    "version is not printed": ({"version": SlayerQuery.model_fields["version"].default, "population": "emp",
                                "dimensions": ["emp.job"]}, "SELECT DISTINCT emp.job FROM emp"),
    "a population that is no plain identifier": ({"population": "my data", "metrics": ["count(*)"]},
                                                  'SELECT count(*) FROM "my data"'),
    "the final name": ({"name": "q", "population": "emp", "metrics": ["count(emp.*)"]},
                       "SELECT count(emp.*) FROM emp WITH (name = 'q')"),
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
        "SELECT emp.deptno, cumsum(sum(emp.sal)) FROM emp WHERE emp.sal > 0 GROUP BY 1 "
        "HAVING cumsum(sum(emp.sal)) > 0 AND AGG(emp.sum_sal) > 0"),
    "order, limit and offset": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["count(emp.*)"],
         "order": [{"field": "emp.deptno", "direction": "asc", "nulls": "first"},
                   {"field": "count(emp.*)", "direction": "desc", "nulls": "last"}], "limit": 5, "offset": 2},
        "SELECT emp.deptno, count(emp.*) FROM emp GROUP BY 1 ORDER BY emp.deptno ASC NULLS FIRST, "
        "count(emp.*) DESC NULLS LAST LIMIT 5 OFFSET 2"),
    "every other setting, in order": (
        {"population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "month"}],
         "metrics": ["count(emp.*)"], "population_inferred": True, "variables": {"d": [1, 2], "s": "x"},
         "time_zone": "UTC", "to_many_handling": "error", "whole_periods_only": True,
         "main_time_dimension": "emp.hiredate"},
        "SELECT date_trunc('month', emp.hiredate), count(emp.*) FROM emp GROUP BY 1 WITH (main_time_dimension = "
        "'emp.hiredate', whole_periods_only = TRUE, to_many_handling = 'error', time_zone = 'UTC', "
        "variables = (d = [1, 2], s = 'x'), population_inferred = TRUE)"),
    "item metadata of every kind": (
        {"population": "emp", "dimensions": [{"field": "emp.job", "label": "Job"}],
         "metrics": [{"metric": "count(emp.*)", "alias": "n", "label": "N", "description": "Staff",
                      "datatype": "Integer", "meta": {"unit": "people", "tags": ["a", "b"]}}]},
        "SELECT emp.job WITH (label = 'Job'), count(emp.*) AS n WITH (label = 'N', description = 'Staff', "
        "type = 'Integer', meta = (tags = ['a', 'b'], unit = 'people')) FROM emp GROUP BY 1"),
    "a bare with is parenthesised": ({"population": "t", "dimensions": [{"field": "t.a + with", "alias": "x"}]},
                                     "SELECT DISTINCT (t.a + with) AS x FROM t WITH (native_names = TRUE)"),
    "an order field naming no expression": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["count(emp.*)"],
         "order": [{"field": "emp.sal_sum", "direction": "desc"}]},
        "SELECT emp.deptno, count(emp.*) FROM emp GROUP BY 1 ORDER BY emp.sal_sum DESC NULLS DEFAULT "
        "WITH (native_names = TRUE)"),
    "a literal metric": ({"population": "emp", "metrics": [{"metric": "1", "alias": "one"}]},
                         "SELECT 1 AS one FROM emp GROUP BY ()"),
    "an escaped brace in a string": (
        {"population": "emp", "metrics": ["count(emp.*)"], "filter": ["emp.ename = '{{x}}'"]},
        "SELECT count(emp.*) FROM emp WHERE emp.ename = '{{x}}' WITH (native_names = TRUE)"),
    "an aggregate-looking dimension under native_names": (
        {"population": "emp", "dimensions": [{"field": "rank(sum(emp.sal, partition_by=emp.deptno))", "alias": "r"}],
         "order": [{"field": "emp.ename"}]},
        "SELECT DISTINCT rank(sum(emp.sal, partition_by=emp.deptno)) AS r FROM emp GROUP BY 1 "
        "ORDER BY emp.ename ASC NULLS DEFAULT WITH (native_names = TRUE)"),
    # Grouping lists every dimension and time dimension, in select-list order.
    "a metric with one time dimension": (
        {"population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "year"}],
         "metrics": ["count(emp.*)"]},
        "SELECT date_trunc('year', emp.hiredate), count(emp.*) FROM emp GROUP BY 1"),
    "mixed dimensions and time dimensions": (
        {"population": "emp", "dimensions": ["emp.deptno", "emp.job"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "month"}], "metrics": ["count(emp.*)"]},
        "SELECT emp.deptno, emp.job, date_trunc('month', emp.hiredate), count(emp.*) FROM emp GROUP BY 1, 2, 3"),
    "a custom granularity": (
        {"population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "fortnight"}],
         "metrics": ["count(emp.*)"]},
        "SELECT date_trunc('fortnight', emp.hiredate), count(emp.*) FROM emp GROUP BY 1"),
    "several time dimensions": (
        {"population": "emp", "dimensions": ["emp.deptno"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "year"},
                             {"field": "emp.hiredate", "granularity": "month", "alias": "m"}],
         "metrics": ["count(emp.*)"]},
        "SELECT emp.deptno, date_trunc('year', emp.hiredate), date_trunc('month', emp.hiredate) AS m, count(emp.*) "
        "FROM emp GROUP BY 1, 2, 3"),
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
                  "SELECT nowhere.x, sum(elsewhere.y) FROM nowhere GROUP BY 1")


def test_a_date_trunc_dimension_prints_as_a_dimension() -> None:
    assert_prints({"population": "emp", "dimensions": [{"field": "date_trunc('quarter', emp.hiredate)", "alias": "q"}],
                   "metrics": ["count(emp.*)"]},
                  "SELECT date_trunc('quarter', emp.hiredate) AS q WITH (dimension = TRUE), count(emp.*) FROM emp "
                  "GROUP BY 1")


def test_a_stage_prints_after_the_stage_it_reads() -> None:
    assert_prints([{"name": "a", "population": "b", "metrics": ["avg(b.amount_sum)"]},
                  {"name": "b", "population": "orders", "dimensions": ["orders.customer_id"],
                   "metrics": ["sum(orders.amount)"]},
                  {"population": "a", "metrics": ["max(a.amount_sum_avg)"]}],
                  "WITH b AS (SELECT orders.customer_id, sum(orders.amount) FROM orders GROUP BY 1 "
                  "WITH (native_names = TRUE)), a AS (SELECT avg(b.amount_sum) FROM b WITH (native_names = TRUE)) "
                  "SELECT max(a.amount_sum_avg) FROM a WITH (native_names = TRUE)")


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


# --------------------------------------------------------------------------- #
# Set queries
# --------------------------------------------------------------------------- #
def stage(name: str, job: str, *, alias: str = "deptno") -> dict[str, Any]:
    """A query stage returning the departments employing ``job``, under ``alias``."""
    return {"name": name, "population": "emp", "dimensions": [{"field": "emp.deptno", "alias": alias}],
            "filters": [f"emp.job = '{job}'"]}


A, B, C = stage("a", "CLERK"), stage("b", "ANALYST"), stage("c", "PRESIDENT")


def set_query(operation: str, *inputs: str, **extra: Any) -> dict[str, Any]:
    return {"operation": operation, "inputs": list(inputs), **extra}


class Printed(BaseModel):
    """A printed statement read back: its CTE names in order, each CTE's body, and the text after the CTE list."""

    ctes: list[str]
    bodies: dict[str, str]
    rest: str


def printed(stages: Any) -> Printed:
    statement = parse_statement(to_slayer_sql(stages))
    assert isinstance(statement, SqlQuery)
    return Printed(ctes=[c.name.name for c in statement.ctes],
                   bodies={c.name.name: _canonical_spacing(render_statement(c.query)) for c in statement.ctes},
                   rest=_canonical_spacing(render_statement(statement.model_copy(update={"ctes": ()}))))


class SetGolden(BaseModel):
    """A stage list holding set queries; its CTE names in order, the bodies pinned, and the text after the CTEs."""

    stages: list[dict[str, Any]]
    ctes: list[str]
    bodies: dict[str, str] = {}
    rest: Optional[str] = None


_OPERATIONS = [(op, all_rows) for op in ("union", "intersect", "except") for all_rows in (False, True)]

SET_GOLDENS: dict[str, SetGolden] = {
    "a final set query": SetGolden(
        stages=[A, B, set_query("union", "a", "b", name="u", all=True, order=[{"field": "deptno", "direction": "desc"}],
                                limit=5, offset=0)],
        ctes=["a", "b"],
        rest="SELECT * FROM a UNION ALL SELECT * FROM b ORDER BY deptno DESC NULLS DEFAULT LIMIT 5 OFFSET 0 "
             "WITH (name = 'u')"),
    **{f"{op}{' all' if all_rows else ''}": SetGolden(
        stages=[A, B, set_query(op, "a", "b", all=all_rows)], ctes=["a", "b"],
        rest=f"SELECT * FROM a {op.upper()}{' ALL' if all_rows else ''} SELECT * FROM b")
       for op, all_rows in _OPERATIONS},
    "three inputs": SetGolden(stages=[A, B, C, set_query("except", "a", "c", "b")], ctes=["a", "b", "c"],
                              rest="SELECT * FROM a EXCEPT SELECT * FROM c EXCEPT SELECT * FROM b"),
    "a set query stage read as a population": SetGolden(
        stages=[A, B, set_query("union", "a", "b", name="u", all=True),
                {"population": "u", "metrics": [{"metric": "count(*)", "alias": "n"}]}],
        ctes=["a", "b", "u"], bodies={"u": "SELECT * FROM a UNION ALL SELECT * FROM b"}),
    "a set query declared before its inputs": SetGolden(
        stages=[set_query("except", "y", "c", name="x"), set_query("union", "a", "b", name="y"), A, B, C,
                {"population": "x", "dimensions": ["x.deptno"]}],
        ctes=["a", "b", "y", "c", "x"],
        bodies={"y": "SELECT * FROM a UNION SELECT * FROM b", "x": "SELECT * FROM y EXCEPT SELECT * FROM c"}),
    "names that are no plain identifiers": SetGolden(
        stages=[stage("first stage", "CLERK", alias="Dept No"), stage("b", "ANALYST", alias="Dept No"),
                set_query("union", "first stage", "b", order=[{"field": '"Dept No"'}])],
        ctes=["first stage", "b"],
        rest='SELECT * FROM "first stage" UNION SELECT * FROM b ORDER BY "Dept No" ASC NULLS DEFAULT'),
    "reserved names": SetGolden(
        stages=[stage("select", "CLERK", alias="order"), stage("b", "ANALYST", alias="order"),
                set_query("except", "select", "b", order=[{"field": '"order"', "direction": "desc"}])],
        ctes=["select", "b"],
        rest='SELECT * FROM "select" EXCEPT SELECT * FROM b ORDER BY "order" DESC NULLS DEFAULT'),
    "nulls first and last": SetGolden(
        stages=[A, B, set_query("union", "a", "b", order=[{"field": "deptno", "nulls": "first"},
                                                          {"field": "deptno", "direction": "desc", "nulls": "last"}])],
        ctes=["a", "b"],
        rest="SELECT * FROM a UNION SELECT * FROM b ORDER BY deptno ASC NULLS FIRST, deptno DESC NULLS LAST"),
    "a limit of zero": SetGolden(stages=[A, B, set_query("intersect", "a", "b", limit=0)], ctes=["a", "b"],
                                 rest="SELECT * FROM a INTERSECT SELECT * FROM b LIMIT 0"),
    "an unnamed set query stage": SetGolden(
        stages=[A, B, set_query("union", "a", "b"), {"population": "emp", "dimensions": ["emp.job"]}],
        ctes=["a", "b", "stage_3"], bodies={"stage_3": "SELECT * FROM a UNION SELECT * FROM b"}),
}


@pytest.mark.parametrize("name", sorted(SET_GOLDENS))
def test_a_set_query_golden(name: str) -> None:
    golden = SET_GOLDENS[name]
    got = printed(golden.stages)
    assert got.ctes == golden.ctes
    assert {n: got.bodies[n] for n in golden.bodies} == {n: _canonical_spacing(b) for n, b in golden.bodies.items()}
    if golden.rest is not None:
        assert got.rest == _canonical_spacing(golden.rest)


def test_a_set_query_prints(monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)

    def _read(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("storage was read")

    for method in ("get_dataset", "list_datasets", "list_datasources", "list_semantic_models"):
        monkeypatch.setattr(YAMLStorage, method, _read)
    assert printed([A, B, set_query("union", "a", "b")]).rest == "SELECT * FROM a UNION SELECT * FROM b"


def test_a_set_query_stage_reads_its_population_from_its_cte() -> None:
    rest = printed(SET_GOLDENS["a set query stage read as a population"].stages).rest
    assert re.search(r"\bFROM u\b", rest), rest


@pytest.mark.parametrize("name", sorted(SET_GOLDENS))
def test_a_set_query_and_its_dict_form_print_the_same(name: str) -> None:
    stages = SET_GOLDENS[name].stages
    models = [SetQuery.model_validate(s) if "operation" in s else SlayerQuery.model_validate(s) for s in stages]
    assert to_slayer_sql(models) == to_slayer_sql([m.model_dump() for m in models]) == to_slayer_sql(stages)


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
