"""Spec: compatibility/ossie-compliance › Generated queries match the reference strategy, on SQLite and DuckDB.

The reference strategy runs on DuckDB; the server engines run the generated queries in
``tests/integration/test_integration_ossie_gate.py``.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Sequence
from typing import Any

import pytest

import tests._ossie_gate_suite as suite
from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_gate import TIER1, declaration_problems, mark_cell, multiset_problem
from tests._ossie_gate_fixtures import Table
from tests._ossie_l2_differential import (
    CONSTRUCTS, FAMILIES, SCOTT, Construct, Filter, GeneratedQuery, GroupField, Join, Occurrence, Output, QuerySpec, RefModel, check_closure,
    check_construct, check_generated, domain_sql, generated_queries, generated_state, is_approximate, layer2_text, read_model,
    reference_rows, reference_sql,
)
from tests._slayer_sql_fixtures import CONFORMANCES, MODULE_LOOP, Backend, assert_rows, run, scott_fixtures

backend, scott = scott_fixtures()

QUERIES = generated_queries()
JOINED = ("inner", "left", "right", "full", "cross", "self", "range", "fan-out")
#: Scott fields holding NULL.
NULL_BEARING = {("emp", "mgr"), ("emp", "comm"), ("pet", "empno")}
_AGG = re.compile(r"AGG\((?:\w+\.)?(\w+)\)")

E = Occurrence(alias="e", dataset="emp")
M = Occurrence(alias="m", dataset="emp")


def _metrics(spec: QuerySpec) -> set[str]:
    return {name for output in spec.outputs for name in _AGG.findall(output.expression)}


def _datasets(spec: QuerySpec) -> dict[str, str]:
    """Alias → dataset of every occurrence."""
    return {o.alias: o.dataset for o in (spec.relation, *(j.occurrence for j in spec.joins))}


def _measure_aliases(spec: QuerySpec) -> set[str]:
    return {m for output in spec.outputs for m in re.findall(r"AGG\((\w+)\.", output.expression)}


def _out(*names: str, alias: str = "e") -> tuple[Output, ...]:
    return tuple(Output(name=n, expression=f"AGG({alias}.{n})") for n in names)


def _reference(spec: QuerySpec, *, model: RefModel = SCOTT,
               tables: Sequence[Table] | None = None) -> list[tuple[Any, ...]]:
    """``spec``'s reference rows on DuckDB over ``tables`` (scott's when None)."""
    return reference_rows(reference_sql(spec, model=model), tables=tables)


def _same(got: list[tuple[Any, ...]], want: list[tuple[Any, ...]]) -> None:
    problem = multiset_problem(got, want, engine="duckdb")
    assert problem is None, problem


# --------------------------------------------------------------------------- #
# Specs used by the self-tests and the scenarios
# --------------------------------------------------------------------------- #
EMPTY_TOTAL = QuerySpec(relation=E, where=Filter(sql="e.deptno = 99", occurrence="e", empty=True),
                        outputs=_out("emp_count", "sum_sal", "avg_sal"))
NULL_ARGUMENTS = QuerySpec(relation=E, where=Filter(sql="e.deptno = 10", occurrence="e"),
                           outputs=_out("comm_count", "sum_comm", "avg_comm"))
BONUS = QuerySpec(relation=Occurrence(alias="b", dataset="bonus"),
                  group_by=(GroupField(occurrence="b", field="ename", name="ename"),),
                  outputs=_out("bonus_count", "sum_bonus", alias="b"))
SELF_JOIN = QuerySpec(relation=E, joins=(Join(kind="inner", occurrence=M, on="e.mgr = m.empno"),),
                      outputs=(Output(name="emps", expression="AGG(e.emp_count)"),
                               Output(name="emp_sal", expression="AGG(e.sum_sal)"),
                               Output(name="mgrs", expression="AGG(m.emp_count)"),
                               Output(name="mgr_sal", expression="AGG(m.sum_sal)")))
TWO_NULL_GROUPS = QuerySpec(relation=E, group_by=(GroupField(occurrence="e", field="mgr", name="mgr"),
                                                  GroupField(occurrence="e", field="comm", name="comm")),
                            outputs=_out("emp_count", "sum_sal"))
#: KING has no manager: his row's ``m`` side is padding.
PADDED_SELF = QuerySpec(relation=E, joins=(Join(kind="left", occurrence=M, on="e.mgr = m.empno"),),
                        group_by=(GroupField(occurrence="e", field="deptno", name="deptno"),
                                  GroupField(occurrence="m", field="ename", name="manager")),
                        outputs=(Output(name="emps", expression="AGG(e.emp_count)"),
                                 Output(name="mgrs", expression="AGG(m.emp_count)")))
PADDED_SELF_ROWS = [(10, "KING", 1, 1), (10, None, 1, 0), (10, "CLARK", 1, 1), (20, "FORD", 1, 1), (20, "KING", 1, 1),
                    (20, "JONES", 2, 1), (20, "SCOTT", 1, 1), (30, "BLAKE", 5, 1), (30, "KING", 1, 1)]
FAN_OUT = QuerySpec(relation=E, joins=(Join(kind="inner", occurrence=Occurrence(alias="p", dataset="pet"),
                                            on="e.empno = p.empno"),),
                    group_by=(GroupField(occurrence="e", field="deptno", name="deptno"),),
                    outputs=_out("sum_sal"))
#: JONES (2975) owns three pets, ADAMS, SCOTT and FORD one each; ALLEN (1600) one.
FAN_OUT_ROWS = [(20, 2975 + 1100 + 3000 + 3000), (30, 1600)]
SAL_OVER_1000 = Filter(sql="e.sal > 1000", occurrence="e")
BY_MGR = (GroupField(occurrence="e", field="mgr", name="mgr"),)
#: ``mgr`` of every employee earning over 1000; KING has none.
MGR_DOMAIN = [(7566,), (7698,), (7782,), (7788,), (7839,), (None,)]
CLOSURE = [QuerySpec(relation=E, where=SAL_OVER_1000, group_by=BY_MGR, outputs=outputs)
           for outputs in ((), _out("emp_count"), _out("emp_count", "sum_sal"))]

#: A key column holding NULL: a key-nullness test would drop rows 1 and 3.
KEYED = Table(schema_name="t", name="k", columns=(("a", "INT"), ("b", "INT"), ("v", "INT")),
              rows=((1, None, 10), (1, 2, 20), (2, None, 5)))
KEYED_MODEL = read_model(document_text(name="k_model", datasets=[dataset(
    "k", source="t.k", primary_key=["a", "b"],
    fields=[field("a", datatype="Integer"), field("b", datatype="Integer"), field("v", datatype="Integer")],
    metrics=[metric("row_count", "COUNT(*)"), metric("sum_v", "SUM(v)")])]))


# --------------------------------------------------------------------------- #
# The reference strategy, on DuckDB
# --------------------------------------------------------------------------- #
def test_an_empty_grand_total_is_one_row_of_empty_input_values() -> None:
    _same(_reference(EMPTY_TOTAL), [(0, None, None)])


def test_null_arguments_take_the_aggregates_values() -> None:
    """Department 10 has no commission."""
    _same(_reference(NULL_ARGUMENTS), [(0, None, None)])


def test_bonus_rows_differing_in_one_key_column_count_apart() -> None:
    """JONES's two bonuses are equal but for ``comm``."""
    _same(_reference(BONUS), [("JONES", 2, 500), ("KING", 1, 1000)])


def test_a_null_key_column_keeps_its_rows() -> None:
    spec = QuerySpec(relation=Occurrence(alias="k", dataset="k"),
                     group_by=(GroupField(occurrence="k", field="a", name="a"),), outputs=_out("row_count", "sum_v",
                                                                                               alias="k"))
    _same(_reference(spec, model=KEYED_MODEL, tables=[KEYED]), [(1, 2, 30), (2, 1, 5)])


def test_the_sides_of_a_self_join_keep_their_own_rows() -> None:
    """13 employees have a manager; the 6 managers earn 19275."""
    _same(_reference(SELF_JOIN), [(13, 29025 - 5000, 6, 19275)])


def test_padding_derives_from_no_row() -> None:
    _same(_reference(PADDED_SELF), PADDED_SELF_ROWS)


def test_two_null_bearing_grouping_fields() -> None:
    _same(_reference(TWO_NULL_GROUPS), [
        (7902, None, 1, 800), (7698, 300, 1, 1600), (7698, 500, 1, 1250), (7839, None, 3, 8275),
        (7698, 1400, 1, 1250), (7566, None, 2, 6000), (None, None, 1, 5000), (7698, 0, 1, 1500),
        (7788, None, 1, 1100), (7698, None, 1, 950), (7782, None, 1, 1300)])


def test_a_fan_out_join_counts_each_source_row_once() -> None:
    _same(_reference(FAN_OUT), FAN_OUT_ROWS)


def test_the_closure_domain_is_a_field_only_grouped_query() -> None:
    for spec in CLOSURE:
        _same(reference_rows(domain_sql(spec)), MGR_DOMAIN)
    _same(reference_rows(domain_sql(PADDED_SELF)), [row[:2] for row in PADDED_SELF_ROWS])


@pytest.mark.parametrize(("expression", "approximate"), [
    ("AGG(e.avg_sal)", True),
    ("AGG(e.sum_sal) / AGG(e.emp_count)", True),
    ("AGG(e.sum_sal) + AGG(e.avg_comm)", True),
    ("AGG(e.sum_sal) + AGG(e.sum_comm)", False),
    ("AGG(e.emp_count)", False),
], ids=["a renamed average", "a division", "a mixed expression", "exact sum", "count"])
def test_an_output_is_approximate_over_an_average_or_a_division(expression: str, approximate: bool) -> None:
    spec = QuerySpec(relation=E, outputs=(Output(name="pay", expression=expression),))
    assert is_approximate(expression, spec) is approximate


def test_the_model_is_read_from_the_scott_document() -> None:
    assert SCOTT.datasets["emp"].primary_key == ["empno"]
    assert SCOTT.datasets["bonus"].primary_key == ["ename", "job", "sal", "comm"]
    assert SCOTT.datasets["emp"].metrics["avg_sal"] == "AVG(CAST(sal AS DOUBLE))"


# --------------------------------------------------------------------------- #
# The generated set
# --------------------------------------------------------------------------- #
def test_the_set_is_deterministic() -> None:
    assert [q.model_dump() for q in generated_queries()] == [q.model_dump() for q in QUERIES]
    assert len({q.id for q in QUERIES}) == len(QUERIES)


def test_the_families() -> None:
    assert FAMILIES == ("single", *JOINED)
    assert {q.family for q in QUERIES} == set(FAMILIES)


def test_single_relation_shapes() -> None:
    single = [q.spec for q in QUERIES if q.family == "single"]
    assert {len(s.group_by) for s in single} == {0, 1, 2}
    assert any((s.relation.dataset, g.field) in NULL_BEARING for s in single for g in s.group_by)
    assert {"none", "row", "empty"} <= {"none" if s.where is None else "empty" if s.where.empty else "row"
                                         for s in single}
    assert {len(s.outputs) for s in single} >= {1, 2}
    assert any(not s.outputs and s.group_by for s in single)
    assert any(s.cte and s.where is not None for s in single)
    assert {"emp", "bonus"} <= {s.relation.dataset for s in single if s.outputs}


def test_joined_shapes_take_measures_groups_and_filters_from_either_side() -> None:
    joined = [q.spec for q in QUERIES if q.family != "single"]
    assert all(s.joins for s in joined)
    first = {s.relation.alias for s in joined}
    assert any(_measure_aliases(s) - first for s in joined)
    assert any(_measure_aliases(s) & first for s in joined)
    assert any(g.occurrence != s.relation.alias for s in joined for g in s.group_by)
    assert any(g.occurrence == s.relation.alias for s in joined for g in s.group_by)
    assert any(s.where and s.where.occurrence != s.relation.alias for s in joined)
    assert any(s.where and s.where.occurrence == s.relation.alias for s in joined)


def _sides(spec: QuerySpec) -> set[str]:
    return {g.occurrence for g in spec.group_by}


@pytest.mark.parametrize("family", JOINED)
def test_each_join_family_has_its_edge_cases(family: str) -> None:
    """A grand total; groups from both sides; filters on either side; measures of either side."""
    specs = [q.spec for q in QUERIES if q.family == family]
    first = specs[0].relation.alias
    assert any(not s.group_by and s.outputs for s in specs)
    assert any(len(s.group_by) == 2 and len(_sides(s)) == 2 for s in specs)
    assert any(s.where and s.where.occurrence == first for s in specs)
    assert any(s.where and s.where.occurrence != first for s in specs)
    assert any(_measure_aliases(s) == {first} for s in specs)
    assert any(_measure_aliases(s) - {first} for s in specs)


def test_each_join_family_has_its_shape() -> None:
    def specs(family: str) -> list[QuerySpec]:
        return [q.spec for q in QUERIES if q.family == family]

    for family in ("inner", "left", "right", "full", "cross"):
        assert all(s.joins[0].kind == family for s in specs(family)), family
    assert all(len(set(_datasets(s).values())) < len(_datasets(s)) for s in specs("self"))
    assert all(" BETWEEN " in (s.joins[0].on or "") for s in specs("range"))
    assert any(_datasets(s) == {"e": "emp", "p": "pet"} for s in specs("fan-out"))


def test_closure_groups_vary_only_in_their_measures() -> None:
    groups: dict[str, list[GeneratedQuery]] = {}
    for q in QUERIES:
        groups.setdefault(q.closure_group, []).append(q)
    for name, members in groups.items():
        shapes = {m.spec.model_copy(update={"outputs": ()}).model_dump_json() for m in members}
        assert len(shapes) == 1, name
        # A query with no grouping and no measure selects nothing.
        assert {len(m.spec.outputs) for m in members} == ({0, 1, 2} if members[0].spec.group_by else {1, 2}), name


def test_every_column_carries_its_approximate_flag() -> None:
    for q in QUERIES:
        names = [g.name for g in q.spec.group_by] + [o.name for o in q.spec.outputs]
        assert [c.name for c in q.columns] == names
        flags = {c.name: c.approximate for c in q.columns}
        assert not any(flags[g.name] for g in q.spec.group_by)
        assert all(flags[o.name] == is_approximate(o.expression, q.spec) for o in q.spec.outputs)


def test_the_text_and_reference_are_the_specs() -> None:
    for q in QUERIES:
        assert q.text == layer2_text(q.spec)
        assert q.reference == reference_sql(q.spec)
        assert q.domain == domain_sql(q.spec)
        assert ("WITH " in q.text) == q.spec.cte


@pytest.mark.parametrize("query", QUERIES, ids=lambda q: q.id)
def test_each_reference_returns_its_domain(query: GeneratedQuery) -> None:
    """The reference's grouping tuples are the closure domain."""
    width = len(query.spec.group_by)
    groups = [row[:width] for row in reference_rows(query.reference)]
    _same(groups, reference_rows(query.domain) if width else [()])


# --------------------------------------------------------------------------- #
# Declarations
# --------------------------------------------------------------------------- #
def test_every_family_is_declared() -> None:
    assert declaration_problems(suite.GENERATED_FAMILY_STATES, FAMILIES) == []


def test_single_relation_queries_pass_and_joined_ones_wait_for_joined_relations() -> None:
    for q in QUERIES:
        for engine in TIER1:
            state = generated_state(q, engine)
            if q.family == "single":
                assert state.state == "pass"
            else:
                assert (state.state, state.issue, state.error) == ("gap", suite.JOINED_RELATIONS, SlayerError)


# --------------------------------------------------------------------------- #
# Scenarios, on SQLite and DuckDB
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_empty_grand_total_returns_one_row(scott: SlayerQueryEngine, backend: Backend,
                                                    conformance: str) -> None:
    empty_totals = [q.spec for q in QUERIES if q.family == "single" and not q.spec.group_by and q.spec.where
                    and q.spec.where.empty]
    assert {"emp_count", "sum_sal", "avg_sal"} <= {m for s in empty_totals for m in _metrics(s)}
    spec = EMPTY_TOTAL.model_copy(update={"outputs": _out("emp_count", "sum_sal")})
    response = await run(scott, layer2_text(spec), conformance=conformance)
    assert_rows(response, [(0, None)], backend=backend)
    response = await run(scott, layer2_text(EMPTY_TOTAL), conformance=conformance)
    assert_rows(response, [(0, None, None)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_composite_key_keeps_rows_that_differ_in_one_key_column(scott: SlayerQueryEngine, backend: Backend,
                                                                       conformance: str) -> None:
    assert any(q.family == "single" and q.spec.relation.dataset == "bonus" and q.spec.outputs for q in QUERIES)
    response = await run(scott, layer2_text(BONUS), conformance=conformance)
    assert_rows(response, [("JONES", 2, 500), ("KING", 1, 1000)], backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.xfail(strict=True, raises=SlayerError, reason=suite.JOINED_RELATIONS)
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_fan_out_join_counts_each_salary_once(scott: SlayerQueryEngine, backend: Backend,
                                                      conformance: str) -> None:
    response = await run(scott, layer2_text(FAN_OUT), conformance=conformance)
    assert_rows(response, FAN_OUT_ROWS, backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.xfail(strict=True, raises=SlayerError, reason=suite.JOINED_RELATIONS)
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_sides_of_a_self_join_keep_their_own_employees(scott: SlayerQueryEngine, backend: Backend,
                                                                 conformance: str) -> None:
    response = await run(scott, layer2_text(SELF_JOIN), conformance=conformance)
    assert_rows(response, [(13, 24025, 6, 19275)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_closure_across_measures(scott: SlayerQueryEngine, backend: Backend, conformance: str) -> None:
    for spec in CLOSURE:
        response = await run(scott, layer2_text(spec), conformance=conformance)
        got = [(row["mgr"],) for row in response.data]
        problem = multiset_problem(got, MGR_DOMAIN, engine=backend)
        assert problem is None, f"{problem}\n{response.sql}"


# --------------------------------------------------------------------------- #
# The run
# --------------------------------------------------------------------------- #
def test_the_run_is_small() -> None:
    assert Counter(q.family for q in QUERIES)["single"] >= 20
    assert len(QUERIES) <= 200


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("query", QUERIES, ids=lambda q: q.id)
async def test_generated_query(request: pytest.FixtureRequest, scott: SlayerQueryEngine, backend: Backend,
                               query: GeneratedQuery, conformance: str) -> None:
    mark_cell(request, generated_state(query, backend))
    await check_generated(scott, query, conformance=conformance, engine_name=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("query", QUERIES, ids=lambda q: q.id)
async def test_generated_query_closure(request: pytest.FixtureRequest, scott: SlayerQueryEngine, backend: Backend,
                                       query: GeneratedQuery, conformance: str) -> None:
    mark_cell(request, generated_state(query, backend))
    await check_closure(scott, query, conformance=conformance, engine_name=backend)


# --------------------------------------------------------------------------- #
# Relational constructs, with and without measures
# --------------------------------------------------------------------------- #
def test_every_construct_runs_with_and_without_measures() -> None:
    kinds: dict[str, set[str]] = {}
    for c in CONSTRUCTS:
        name, kind = c.name.rsplit("/", 1)
        kinds.setdefault(name, set()).add(kind)
    assert all(k == {"plain", "measures"} for k in kinds.values()), kinds
    assert len({c.name for c in CONSTRUCTS}) == len(CONSTRUCTS)


@pytest.mark.parametrize("construct", CONSTRUCTS, ids=lambda c: c.name)
def test_the_construct_reference_runs_on_duckdb(construct: Construct) -> None:
    rows = reference_rows(construct.reference)
    assert bool(rows) != construct.empty, rows


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("construct", CONSTRUCTS, ids=lambda c: c.name)
async def test_construct(scott: SlayerQueryEngine, backend: Backend, construct: Construct, conformance: str) -> None:
    await check_construct(scott, construct, conformance=conformance, engine_name=backend)
