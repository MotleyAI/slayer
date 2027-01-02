"""Spec: lang/relations › A relation's columns are its fields and its measures (the stage-naming scenarios);
lang/set-operations › A set operation's columns are positional and typed once (a set operation read in ``FROM``)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import stored_queries
from tests._slayer_sql_fixtures import MODULE_LOOP, run, scott_fixtures
from tests._slayer_sql_operands import OPERANDS, UNION, joined, plain_rows, stages_of
from tests._slayer_sql_roundtrip import round_trip_problem

backend, scott = scott_fixtures()

GOLDEN = Path(__file__).parent / "fixtures" / "stage_column_names_rows.json"
READ = "SELECT {key}, e.job, sum(e.sal) AS x FROM {source} GROUP BY 1, 2 ORDER BY 1, 2"


def _over(operand: str, select: str, *, by: int = 2) -> str:
    """``select`` (after ``d.dname``) grouped by its first ``by`` items, over ``dept d`` joined to ``operand``."""
    keys = ", ".join(str(n) for n in range(1, by + 1))
    return f"SELECT d.dname, {select} FROM {joined(operand)} GROUP BY {keys} ORDER BY {keys}"


# --------------------------------------------------------------------------- #
# Every operand shape
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("name", OPERANDS)
async def test_an_operands_stage_names_each_column_as_the_statement_does(scott: SlayerQueryEngine, name: str) -> None:
    operand = OPERANDS[name]
    stages = await stages_of(scott, operand.text(READ))
    assert stages.read_as("e") == list(operand.columns)
    for other in ("f", "g"):
        if f" {other} ON" in operand.source:
            assert stages.read_as(other) == ["deptno", "job", "sal"]


@MODULE_LOOP
async def test_a_joined_subquerys_condition_reads_the_written_names(scott: SlayerQueryEngine) -> None:
    stages = await stages_of(scott, OPERANDS["a subquery joined ON"].text(READ))
    assert stages.condition("e") == "e.deptno = d.deptno"


# --------------------------------------------------------------------------- #
# Names a stage keeps
# --------------------------------------------------------------------------- #
class Named(BaseModel):
    """A statement and the columns of the stage it reads as ``alias``; ``first`` when the stage may hold more."""

    text: str
    columns: tuple[str, ...]
    alias: str = "e"
    first: bool = False


SPACE = 'SELECT deptno, sal, job AS "My Job" FROM scott_model.emp'
GENERATED_LIKE = ("SELECT d.dname, e.{0}, e.{1}, sum(e.{2}) AS x, AGG(e.sum_sal) AS s FROM scott_model.dept d JOIN "
                  "(SELECT deptno AS {0}, job AS {1}, sal AS {2}, sum_sal FROM scott_model.emp) e ON e.{0} = d.deptno "
                  "GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
HELD = _over("(SELECT deptno, job, METRIC(SUM(sal)) AS rev FROM scott_model.emp)", "AGG(e.rev) AS s", by=1)
HELD_BESIDE_ITS_NAME = _over("(SELECT deptno, ename AS sal, METRIC(SUM(sal)) AS rev FROM scott_model.emp)",
                             "AGG(e.rev) AS s", by=1)
UNION_READ = "SELECT u.deptno, u.job, sum(u.sal) AS x FROM {} GROUP BY 1, 2 ORDER BY 1, 2"

NAMED = {
    "renamed and computed columns": Named(
        text=_over("(SELECT deptno, upper(job) AS j, sal * 2 AS s FROM scott_model.emp)", "e.j, sum(e.s) AS x"),
        columns=("deptno", "j", "s")),
    "a name over a dataset's own field": Named(
        text=_over("(SELECT deptno, sal, ename AS j, job AS ename FROM scott_model.emp)",
                   "e.ename, e.j, sum(e.sal) AS x", by=3),
        columns=("deptno", "sal", "j", "ename")),
    "a quoted name with a space, a subquery": Named(
        text=_over(f"({SPACE})", 'e."My Job", sum(e.sal) AS x'), columns=("deptno", "sal", "My Job")),
    "a quoted name with a space, a joined CTE": Named(
        text=f'WITH e AS ({SPACE}) SELECT d.dname, e."My Job", sum(e.sal) AS x FROM scott_model.dept d '
             "JOIN e ON e.deptno = d.deptno GROUP BY 1, 2 ORDER BY 1, 2",
        columns=("deptno", "sal", "My Job")),
    "a quoted name with a space, a CTE alone": Named(
        text=f'WITH e AS ({SPACE}) SELECT e."My Job", sum(e.sal) AS x FROM e GROUP BY 1 ORDER BY 1',
        columns=("deptno", "sal", "My Job")),
    "columns named like generated names": Named(text=GENERATED_LIKE.format("_1", "_2", "_3"),
                                                columns=("_1", "_2", "_3"), first=True),
    "a field a carried measure reads": Named(text=HELD, columns=("deptno", "job", "sal")),
    "a set operation alone": Named(text=UNION_READ.format(f"{UNION} u"), columns=("deptno", "job", "sal"), alias="u"),
    "a set operation joined": Named(
        text=UNION_READ.format(f"scott_model.dept d JOIN {UNION} u ON u.deptno = d.deptno"),
        columns=("deptno", "job", "sal"), alias="u"),
    "a set operation as a CTE": Named(text=f"WITH u AS {UNION} " + UNION_READ.format("u"),
                                      columns=("deptno", "job", "sal"), alias="u"),
    "a set operation whose inputs differ in names": Named(
        text="SELECT u.k, u.j, count(*) AS n FROM (SELECT deptno AS k, job AS j FROM scott_model.emp UNION ALL "
             "SELECT deptno, dname FROM scott_model.dept) u GROUP BY 1, 2 ORDER BY 1, 2",
        columns=("k", "j"), alias="u"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", NAMED)
async def test_a_stage_keeps_the_names_the_statement_wrote(scott: SlayerQueryEngine, name: str) -> None:
    case = NAMED[name]
    columns = (await stages_of(scott, case.text)).read_as(case.alias)
    assert columns[:len(case.columns)] == list(case.columns)
    assert case.first or len(columns) == len(case.columns)
    assert len({c.casefold() for c in columns}) == len(columns)


# --------------------------------------------------------------------------- #
# Names that cannot both be stage columns
# --------------------------------------------------------------------------- #
class Clash(BaseModel):
    """A statement whose operand has ``count`` columns: ``kept`` keep their names, at most one of ``pair`` does, and
    none of ``dotted`` does."""

    text: str
    count: int
    kept: tuple[str, ...] = ("deptno", "sal")
    pair: tuple[str, ...] = ()
    dotted: tuple[str, ...] = ()


CLASHES = {
    "one name in two cases": Clash(
        text=_over('(SELECT deptno, sal, job, ename AS "JOB" FROM scott_model.emp)',
                   'e.job, e."JOB", sum(e.sal) AS x', by=3), count=4, pair=("job", "JOB")),
    "a dotted name and its flattened twin": Clash(
        text=_over('(SELECT deptno, sal, job AS "a.b", ename AS a__b FROM scott_model.emp)',
                   'e."a.b", e.a__b, sum(e.sal) AS x', by=3), count=4, pair=("a.b", "a__b"), dotted=("a.b",)),
    "a dotted name": Clash(
        text=_over('(SELECT deptno, sal, job AS "a.b" FROM scott_model.emp)', 'e."a.b", sum(e.sal) AS x'),
        count=3, dotted=("a.b",)),
    "a held field beside a column of its name": Clash(text=HELD_BESIDE_ITS_NAME, count=3),
}


def _flattened(name: str) -> str:
    return name.casefold().replace(".", "__")


@MODULE_LOOP
@pytest.mark.parametrize("name", CLASHES)
async def test_a_clashing_or_dotted_name_takes_a_generated_one(scott: SlayerQueryEngine, name: str) -> None:
    case = CLASHES[name]
    columns = (await stages_of(scott, case.text)).read_as("e")
    assert len(columns) == case.count
    assert set(case.kept) <= set(columns)
    assert sum(c in case.pair for c in columns) <= 1
    assert not set(case.dotted) & set(columns)
    assert len({_flattened(c) for c in columns}) == len(columns)


@MODULE_LOOP
async def test_a_held_field_beside_a_column_of_its_name_is_read_from_its_own_column(scott: SlayerQueryEngine) -> None:
    stages = await stages_of(scott, HELD_BESIDE_ITS_NAME)
    stage = next(q for q in stages.queries if q.get("name") in stages.columns and q.get("population") == "emp")
    alias = {d["field"]: d["alias"] for d in stage["dimensions"]}
    assert alias["emp.ename"] == "sal"
    assert alias["emp.sal"] not in {"sal", "deptno", "rev"}
    final = json.dumps(stages.queries[-1])
    assert f"e.{alias['emp.sal']}" in final, final
    assert "e.sal)" not in final, final


# --------------------------------------------------------------------------- #
# Invariants: rows, result names and the printer's round trip
# --------------------------------------------------------------------------- #
STATEMENTS = {
    **{name: operand.text(READ) for name, operand in OPERANDS.items()},
    **{name: case.text for name, case in NAMED.items()},
    **{name: case.text for name, case in CLASHES.items()},
}


def _golden() -> dict[str, Any]:
    return json.loads(GOLDEN.read_text(encoding="utf-8"))


@MODULE_LOOP
@pytest.mark.parametrize("name", STATEMENTS)
async def test_a_statement_returns_the_rows_and_names_it_returned(scott: SlayerQueryEngine, name: str) -> None:
    response = await run(scott, STATEMENTS[name])
    got = {"columns": list(response.columns), "rows": plain_rows(response)}
    assert got == _golden()[name]


@MODULE_LOOP
async def test_columns_named_like_generated_names_read_as_any_other(scott: SlayerQueryEngine) -> None:
    got = plain_rows(await run(scott, GENERATED_LIKE.format("_1", "_2", "_3")))
    assert got == plain_rows(await run(scott, GENERATED_LIKE.format("a", "b", "c")))


#: An operand ordered and limited by a column whose name ``{0}`` is no regular identifier.
ORDERED = ("SELECT e.j, e.{0} FROM (SELECT job AS j, sum(sal) AS {0} FROM scott_model.emp GROUP BY 1 "
           "ORDER BY {0} DESC LIMIT 2) e ORDER BY 2 DESC")


@MODULE_LOOP
@pytest.mark.parametrize("name", ['"My Job"', '"$__alias__0"'])
async def test_an_operand_ordered_by_a_quoted_name_reads_as_any_other(scott: SlayerQueryEngine, name: str) -> None:
    assert plain_rows(await run(scott, ORDERED.format(name))) == plain_rows(await run(scott, ORDERED.format("s")))


#: A stage column's alias ``{0}`` read again: by its own select, by ``WHERE``, by ``HAVING``, inside a joined subquery.
ALIAS_READ = {
    "in its select": ("WITH c AS (SELECT sal AS {0}, {0} + 1 AS adjusted FROM scott_model.emp) "
                      "SELECT c.adjusted FROM c ORDER BY 1"),
    "in WHERE": "WITH c AS (SELECT empno, sal AS {0} FROM scott_model.emp WHERE {0} > 2900) SELECT c.empno FROM c ORDER BY 1",
    "in HAVING": ("WITH c AS (SELECT job, sum(sal) AS {0} FROM scott_model.emp GROUP BY 1 HAVING {0} > 6000) "
                  "SELECT c.job FROM c ORDER BY 1"),
    "a joined subquery": ("SELECT d.dname, e.{0} FROM scott_model.dept d JOIN (SELECT deptno, sal AS {0} "
                          "FROM scott_model.emp WHERE {0} > 2900) e ON e.deptno = d.deptno ORDER BY 1, 2"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", ALIAS_READ)
async def test_an_alias_with_a_space_is_read_as_any_other(scott: SlayerQueryEngine, name: str) -> None:
    got = plain_rows(await run(scott, ALIAS_READ[name].format('"base pay"')))
    assert got == plain_rows(await run(scott, ALIAS_READ[name].format("base_pay")))


#: A select whose alias ``{0}`` stands beside ``a__b``, which ``"a.b"`` flattens onto.
TWINS = {
    "no join": "SELECT e.job AS {0}, e.ename AS a__b, sum(e.sal) AS x FROM scott_model.emp e GROUP BY 1, 2 ORDER BY 1, 2",
    "a join": ("SELECT e.job AS {0}, e.ename AS a__b FROM scott_model.dept d "
               "JOIN scott_model.emp e ON e.deptno = d.deptno ORDER BY 1, 2"),
    "a plain aggregate over a join": ("SELECT e.job AS {0}, e.ename AS a__b, sum(e.sal) AS x FROM scott_model.dept d "
                                      "JOIN scott_model.emp e ON e.deptno = d.deptno GROUP BY 1, 2 ORDER BY 1, 2"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", TWINS)
async def test_aliases_that_flatten_onto_each_other_keep_their_names(scott: SlayerQueryEngine, name: str) -> None:
    response = await run(scott, TWINS[name].format('"a.b"'))
    assert list(response.columns)[:2] == ["a.b", "a__b"]
    assert plain_rows(response) == plain_rows(await run(scott, TWINS[name].format("j")))


@MODULE_LOOP
@pytest.mark.parametrize("held",[HELD, HELD_BESIDE_ITS_NAME], ids=["alone", "beside a column of its name"])
async def test_a_carried_measure_counts_its_rows(scott: SlayerQueryEngine, held: str) -> None:
    assert plain_rows(await run(scott, held)) == [["ACCOUNTING", 8750.0], ["RESEARCH", 10875.0], ["SALES", 9400.0]]


#: One statement of each naming category; a set operation is not printed until DEV-2570.
ROUND_TRIPS = ("a subquery joined ON", "a quoted name with a space, a subquery", "one name in two cases",
               "a dotted name", "columns named like generated names", "a field a carried measure reads")
#: A stored query written before stage columns took the statement's names.
STORED = [
    {"population": "emp", "name": "sql_stage_1", "distinct_dimension_values": False, "dimensions": [
        {"field": "emp.deptno", "alias": "_4"}, {"field": "emp.job", "alias": "_5"},
        {"field": "emp.sal", "alias": "_6"}]},
    {"population": {"dataset": "dept", "alias": "d", "joins": [
        {"type": "inner", "dataset": "sql_stage_1", "alias": "e", "on": "e._4 = d.deptno"}]},
     "dimensions": [{"field": "d.dname"}, {"field": "e._5"}], "metrics": [{"metric": "max(e._6)", "alias": "x"}]},
]


@MODULE_LOOP
@pytest.mark.parametrize("name", ROUND_TRIPS)
async def test_the_converted_queries_round_trip_through_the_printer(scott: SlayerQueryEngine, name: str) -> None:
    stages = await stages_of(scott, STATEMENTS[name])
    assert await round_trip_problem(scott, list(stages.queries)) is None


@MODULE_LOOP
async def test_a_stored_query_with_numbered_stage_columns_round_trips(scott: SlayerQueryEngine) -> None:
    assert await round_trip_problem(scott, list(STORED)) is None


def test_a_copy_marked_as_a_statements_query_keeps_its_written_names() -> None:
    source = SlayerQuery.model_validate(STORED[0])
    source.written_names.update({"a_b_1": "a.b"})
    copy = SlayerQuery.model_validate(STORED[0]).with_statement_marks(source)
    assert copy.written_names == {"a_b_1": "a.b"}


#: Every key path a stored statement's queries hold.
STORED_PATHS = {
    "[].dimensions[].alias", "[].dimensions[].field", "[].distinct_dimension_values", "[].metrics[].alias",
    "[].metrics[].metric", "[].name", "[].population", "[].population.alias", "[].population.dataset",
    "[].population.joins[].alias", "[].population.joins[].dataset", "[].population.joins[].on",
    "[].population.joins[].type", "[].order[].direction", "[].order[].field", "[].order[].nulls",
}


def _paths(value: Any, path: str = "") -> set[str]:
    if isinstance(value, dict):
        return {p for key, item in value.items() for p in _paths(item, f"{path}.{key}")}
    if isinstance(value, list):
        return {p for item in value for p in _paths(item, f"{path}[]")}
    return {path}


@MODULE_LOOP
async def test_a_stored_statement_holds_no_written_name_of_a_generated_column(scott: SlayerQueryEngine) -> None:
    stored = await stored_queries(scott, CLASHES["a dotted name"].text)
    assert _paths(stored.queries) == STORED_PATHS
