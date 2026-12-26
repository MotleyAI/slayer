"""Spec: lang/statements › the statement grammar, contextual keywords, and forms refused until a later change."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.core.errors import SlayerSqlSyntaxError
from slayer.core.query import SlayerQuery
from slayer.core.syntax import AggCall, Ref, SqlExpr, parse_expr
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_case_scripts import QUERY, read_query_cases
from tests._ossie_gate_fixtures import Table
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, SYNTAX_ERROR, UNSUPPORTED_ERROR, assert_rows, error, parse_statement, refused,
    run,
    scott_engine, scott_fixtures,
)

backend, scott = scott_fixtures()

EVERY_CLAUSE = ("WITH s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') "
                "SELECT DISTINCT deptno, AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 "
                "ORDER BY p DESC NULLS LAST LIMIT 5 OFFSET 0")
#: Nested aggregates → the construct their ossie refusal names.
NESTED = {
    "SELECT AVG(AGG(sum_sal)) FROM scott_model.emp GROUP BY deptno": "AVG",
    "SELECT SUM(COUNT(*)) FROM scott_model.emp GROUP BY deptno": "SUM",
}
#: Forms this change lowers: each runs under every conformance.
LOWERED = (
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY ROLLUP (deptno)",
    "SELECT deptno, job, AGG(emp_count) FROM scott_model.emp GROUP BY CUBE (deptno, job)",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY GROUPING SETS ((deptno), ())",
    "SELECT deptno FROM scott_model.emp UNION ALL SELECT deptno FROM scott_model.dept",
    "SELECT deptno FROM scott_model.emp UNION SELECT deptno FROM scott_model.dept",
    "SELECT deptno FROM scott_model.dept INTERSECT SELECT deptno FROM scott_model.emp",
    "SELECT deptno FROM scott_model.dept EXCEPT SELECT deptno FROM scott_model.emp",
    "SELECT ename FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)",
    "SELECT ename FROM scott_model.emp WHERE deptno IN (SELECT deptno FROM scott_model.dept)",
    "SELECT dname FROM scott_model.dept d WHERE EXISTS (SELECT 1 FROM scott_model.emp e WHERE e.deptno = d.deptno)",
    "SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp) AS n FROM scott_model.emp",
    "SELECT deptno FROM scott_model.emp ORDER BY (SELECT MAX(deptno) FROM scott_model.emp)",
)
GROUPING_ELEMENTS = ("SELECT deptno FROM scott_model.emp "
                     "GROUP BY deptno, ROLLUP ((deptno, job), mgr), CUBE (job), GROUPING SETS ((deptno), ())")
NEW_FORMS = (
    GROUPING_ELEMENTS,
    "(SELECT deptno FROM scott_model.emp ORDER BY deptno LIMIT 2) INTERSECT ALL SELECT deptno FROM scott_model.dept",
    "SELECT ename FROM scott_model.emp WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30)",
    "SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp",
)


# --------------------------------------------------------------------------- #
# One statement grammar is read whole
# --------------------------------------------------------------------------- #
def test_every_clause_is_read() -> None:
    assert parse_statement(EVERY_CLAUSE) is not None


@pytest.mark.parametrize("text", [
    EVERY_CLAUSE.lower().replace("'clerk'", "'CLERK'"),
    "select DeptNo From scott_model.emp Where job = 'CLERK' Order By deptno Limit All",
    'SELECT e."deptno" FROM "scott_model"."emp" AS e',
    "SELECT emp.* FROM scott_model.emp",
    "SELECT * FROM (SELECT * FROM scott_model.emp) AS t",
    "SELECT deptno, SUM(sal) TO MEASURE AS payroll FROM scott_model.emp",
    "SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp",
    "SELECT AGG(emp_count) FROM scott_model.emp GROUP BY ()",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY ALL",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY 1 ORDER BY 2 ASC NULLS FIRST, 1",
    "WITH a AS (SELECT deptno FROM scott_model.emp), b AS (SELECT deptno FROM a) SELECT deptno FROM b",
    "SELECT ename FROM scott_model.emp /* every employee */ -- and a line comment\n WHERE sal > 1000",
], ids=["lower case", "mixed case", "quoted", "relation star", "nested star", "to measure", "metric", "empty grouping",
        "group by all", "ordinals", "two ctes", "comments"])
def test_a_statement_form_is_read(text: str) -> None:
    assert parse_statement(text) is not None


@pytest.mark.parametrize("text", sorted(NESTED))
def test_nested_aggregates_are_read(text: str) -> None:
    assert parse_statement(text) is not None


@pytest.mark.parametrize("text", [*NEW_FORMS, *LOWERED,
    "SELECT deptno, METRIC(SUM(sal)) payroll FROM scott_model.emp",
    "SELECT deptno FROM scott_model.emp EXCEPT ALL SELECT deptno FROM scott_model.dept",
    "SELECT deptno FROM scott_model.emp UNION DISTINCT SELECT deptno FROM scott_model.dept",
    "SELECT ename FROM scott_model.emp WHERE job = ANY (SELECT job FROM scott_model.emp WHERE deptno = 10)",
    "SELECT ename FROM scott_model.emp WHERE job <> SOME (SELECT job FROM scott_model.emp WHERE deptno = 10)",
    "SELECT deptno FROM scott_model.emp GROUP BY CUBE ((deptno, job), ROLLUP (mgr))",
])
def test_grouping_elements_set_operators_and_subqueries_are_read(text: str) -> None:
    assert parse_statement(text) is not None


def _texts(node: Any) -> list[str]:
    """Every expression text under ``node``, in order."""
    if isinstance(node, SqlExpr):
        return [node.text]
    if isinstance(node, BaseModel):
        return [t for name in type(node).model_fields for t in _texts(getattr(node, name))]
    if isinstance(node, (tuple, list)):
        return [t for item in node for t in _texts(item)]
    return []


def _words(node: Any) -> list[str]:
    """Every string field under ``node`` (expression texts excluded), upper-cased, in order."""
    if isinstance(node, str):
        return [node.upper()]
    if isinstance(node, SqlExpr):
        return []
    if isinstance(node, BaseModel):
        return [w for name in type(node).model_fields for w in _words(getattr(node, name))]
    if isinstance(node, (tuple, list)):
        return [w for item in node for w in _words(item)]
    return []


def _nodes(tree: Any) -> list[Any]:
    found = [tree]
    if isinstance(tree, BaseModel):
        for name in type(tree).model_fields:
            found += _nodes(getattr(tree, name))
    elif isinstance(tree, (tuple, list)):
        for item in tree:
            found += _nodes(item)
    return found


def test_grouping_elements_keep_their_members() -> None:
    group_by = parse_statement(GROUPING_ELEMENTS).body.group_by
    assert _texts(group_by) == ["deptno", "deptno", "job", "mgr", "job", "deptno"]
    assert [w for w in _words(group_by) if w in {"ROLLUP", "CUBE", "GROUPING SETS"}] == [
        "ROLLUP", "CUBE", "GROUPING SETS"]


def test_intersect_binds_tighter_than_union() -> None:
    body = parse_statement("SELECT deptno FROM scott_model.dept UNION SELECT deptno FROM scott_model.emp "
                           "INTERSECT SELECT deptno FROM scott_model.emp").body
    assert body.op.upper() == "UNION"
    assert body.right.op.upper() == "INTERSECT"


def test_union_and_except_associate_to_the_left() -> None:
    body = parse_statement("SELECT deptno FROM scott_model.dept EXCEPT SELECT deptno FROM scott_model.emp "
                           "UNION SELECT deptno FROM scott_model.emp").body
    assert body.op.upper() == "UNION"
    assert body.left.op.upper() == "EXCEPT"


def test_a_parenthesised_body_keeps_its_own_order_and_limit() -> None:
    parsed = parse_statement(NEW_FORMS[1])
    assert parsed.body.op.upper() == "INTERSECT"
    assert parsed.body.all
    assert parsed.body.left.limit == 2
    assert [o.expr.text for o in parsed.body.left.order_by] == ["deptno"]
    assert parsed.limit is None


@pytest.mark.parametrize(("text", "quantifier"), [
    ("SELECT ename FROM scott_model.emp WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30)", "ALL"),
    ("SELECT ename FROM scott_model.emp WHERE job = ANY (SELECT job FROM scott_model.emp)", "ANY"),
    ("SELECT ename FROM scott_model.emp WHERE job <> SOME (SELECT job FROM scott_model.emp)", "SOME"),
])
def test_a_quantified_comparison_is_not_a_call(text: str, quantifier: str) -> None:
    where = parse_statement(text).body.where
    assert len(where.subqueries) == 1
    assert not [n for n in _nodes(where.tree) if isinstance(n, AggCall) and n.agg.upper() in {"ALL", "ANY", "SOME"}]
    words = _words(where.tree)
    assert quantifier in words or (quantifier == "SOME" and "ANY" in words)


@pytest.mark.parametrize(("text", "at"), [
    ("SELECT deptno FROM", "FROM"),
    ("SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp", ";"),
    ("SELECT FROM scott_model.emp", "FROM"),
    ("SELECT deptno FROM scott_model.emp WHERE", "WHERE"),
    ("SELECT deptno FROM scott_model.emp GROUP deptno", "GROUP"),
    ("UPDATE scott_model.emp SET sal = 0", "UPDATE"),
    ("", ""),
    ("SELECT 1 FROM scott_model.emp e JOIN scott_model.dept d", "JOIN"),
    ("SELECT 1 FROM scott_model.emp e NATURAL JOIN scott_model.dept d ON e.deptno = d.deptno", "ON"),
    ("SELECT 1 FROM scott_model.emp e CROSS JOIN scott_model.dept d ON e.deptno = d.deptno", "ON"),
], ids=["no relation", "two statements", "no select item", "no predicate", "group without by", "not a select",
        "empty", "a join without a condition", "natural with on", "cross with on"])
def test_text_that_is_not_a_statement_is_a_syntax_error(text: str, at: str) -> None:
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(text)
    position = getattr(raised.value, "position")
    assert isinstance(position, int)
    assert position >= text.index(at)


@MODULE_LOOP
async def test_a_syntax_error_reaches_the_caller_before_any_database_is_read(scott: SlayerQueryEngine) -> None:
    text = "SELECT deptno FROM"
    assert (await refused(scott, text, SYNTAX_ERROR)).position >= text.index("FROM")


JOIN_FORMS = (
    "SELECT e.ename FROM scott_model.emp e LEFT JOIN scott_model.dept d ON e.deptno = d.deptno",
    "SELECT dname FROM scott_model.emp JOIN scott_model.dept USING (deptno)",
    "SELECT b.sal FROM scott_model.emp e NATURAL JOIN (SELECT 2 AS sal) b",
    "SELECT e.ename FROM scott_model.emp e CROSS JOIN scott_model.emp m",
    "SELECT e.ename FROM scott_model.emp e RIGHT OUTER JOIN scott_model.dept d ON e.deptno = d.deptno",
    "SELECT e.ename FROM scott_model.emp e FULL JOIN scott_model.dept d ON e.deptno = d.deptno",
    "SELECT e.ename FROM scott_model.emp e LEFT JOIN (scott_model.pet p JOIN scott_model.emp o "
    "ON p.empno = o.empno) ON e.empno = o.empno",
)


@pytest.mark.parametrize("text", JOIN_FORMS, ids=["left on", "using", "natural", "cross", "right outer", "full",
                                                  "parenthesised"])
def test_every_join_form_is_read(text: str) -> None:
    assert parse_statement(text) is not None


def test_metric_is_read() -> None:
    assert parse_statement("WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp) "
                           "SELECT deptno, AGG(payroll) AS p FROM v GROUP BY deptno") is not None


# --------------------------------------------------------------------------- #
# Statement keywords reserve no identifier in an expression
# --------------------------------------------------------------------------- #
KEYWORDS = ("select", "from", "union", "limit", "all", "measure", "to", "agg")
KW = Table(name="kw", columns=tuple((f"c_{k}", "INT") for k in KEYWORDS), rows=((1, 2, 3, 4, 5, 6, 7, 8),))
KW_MODEL = document_text(name="kw_model", datasets=[dataset(
    "kw", primary_key=["select"], fields=[field(k, f"c_{k}", datatype="Integer") for k in KEYWORDS],
    metrics=[metric("kw_count", "COUNT(*)")])])
#: Every statement keyword, as the grammar of ``lang/statements`` lists them.
STATEMENT_WORDS = ("with", "select", "distinct", "as", "to", "measure", "from", "inner", "left", "right", "full",
                   "outer", "cross", "natural", "join", "on", "using", "where", "group", "by", "all", "grouping",
                   "sets", "cube", "rollup", "having", "order", "asc", "desc", "nulls", "first", "last", "limit",
                   "offset", "union", "intersect", "except", "agg", "metric", "any", "some")
#: Words the new constructs call or quantify with, read bare as fields where no call or clause form applies.
CALL_WORDS = ("metric", "any", "some", "grouping", "rollup", "cube")
KW2 = Table(name="kw2", columns=tuple((f"c_{k}", "INT") for k in CALL_WORDS), rows=((1, 2, 3, 4, 5, 6),))
KW2_MODEL = document_text(name="kw2_model", datasets=[dataset(
    "kw2", primary_key=["metric"], fields=[field(k, f"c_{k}", datatype="Integer") for k in CALL_WORDS])])


def _reads_as_a_field(word: str) -> bool:
    try:
        return isinstance(parse_expr(word), Ref)
    except ValueError:
        return False


#: The statement keywords a native expression reads as a bare field today; each must stay one.
FIELD_WORDS = tuple(w for w in STATEMENT_WORDS if _reads_as_a_field(w))


def test_the_spec_named_keywords_are_fields_in_an_expression() -> None:
    assert set(KEYWORDS) <= set(FIELD_WORDS)


@pytest.mark.parametrize("word", FIELD_WORDS)
def test_a_native_expression_still_reads_a_keyword_named_field(word: str) -> None:
    parsed = parse_expr(word)
    assert isinstance(parsed, Ref)
    assert parsed.name == word
    query = SlayerQuery.model_validate({"population": "kw", "dimensions": [f"kw.{word}"], "filters": [f"kw.{word} > 0"]})
    assert [d.field for d in query.dimensions or []] == [f"kw.{word}"]


async def test_a_native_query_still_reads_keyword_named_fields(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[KW], documents=[KW_MODEL]) as engine:
        response = await engine.execute({"population": "kw", "dimensions": [f"kw.{k}" for k in KEYWORDS[:7]],
                                         "filter": ["kw.select = 1 AND kw.from < kw.limit"]})
        assert_rows(response, [(1, 2, 3, 4, 5, 6, 7)], backend=backend)


async def test_keyword_named_fields_inside_a_statement(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[KW], documents=[KW_MODEL]) as engine:
        quoted = await run(engine, 'SELECT "select", "from", "limit" FROM kw_model.kw WHERE "from" = 2 ORDER BY "limit"')
        assert quoted.columns == ["select", "from", "limit"]
        assert_rows(quoted, [(1, 2, 4)], backend=backend)
        bare = await run(engine, "SELECT measure, agg FROM kw_model.kw")
        assert bare.columns == ["measure", "agg"]
        assert_rows(bare, [(6, 8)], backend=backend)
        qualified = await run(engine, "SELECT k.limit, k.from FROM kw_model.kw AS k ORDER BY k.union")
        assert qualified.columns == ["limit", "from"]
        assert_rows(qualified, [(4, 2)], backend=backend)


async def test_call_and_quantifier_words_are_bare_fields_inside_a_statement(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[KW, KW2], documents=[KW_MODEL, KW2_MODEL]) as engine:
        response = await run(engine, "SELECT metric, any, some, grouping, rollup, cube FROM kw2_model.kw2 "
                                     "WHERE some = 3 AND any < grouping ORDER BY cube, metric")
        assert response.columns == list(CALL_WORDS)
        assert_rows(response, [(1, 2, 3, 4, 5, 6)], backend=backend)
        bare_all = await run(engine, "SELECT measure, all FROM kw_model.kw WHERE all = 5")
        assert bare_all.columns == ["measure", "all"]
        assert_rows(bare_all, [(6, 5)], backend=backend)


@MODULE_LOOP
async def test_call_and_quantifier_words_as_aliases(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT ename AS metric, sal AS grouping, job AS rollup, mgr AS cube, deptno AS any, "
                                "comm AS some, empno AS all FROM scott_model.emp WHERE deptno = 10 AND job <> 'CLERK' "
                                "ORDER BY metric")
    assert response.columns == ["metric", "grouping", "rollup", "cube", "any", "some", "all"]
    assert_rows(response, [("CLARK", 2450, "MANAGER", 7839, 10, None, 7782),
                           ("KING", 5000, "PRESIDENT", None, 10, None, 7839)], backend=backend)


def test_an_alias_named_metric_in_a12() -> None:
    (case,) = read_query_cases(QUERY / "a12_aggregate_over_agg_values.ost")
    parsed = parse_statement(case.query)
    first = parsed.body.left
    assert first.items[0].alias.name == "metric"
    assert [o.expr.tree for o in parsed.order_by] == [Ref(name="metric")]


async def test_a_keyword_named_alias_and_relation_in_quotes(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[KW], documents=[KW_MODEL]) as engine:
        response = await run(engine, 'SELECT "order"."union" AS "group" FROM kw_model.kw AS "order" ORDER BY "group"')
        assert response.columns == ["group"]
        assert_rows(response, [(3,)], backend=backend)


@pytest.mark.parametrize("text", [
    "SELECT EXTRACT(YEAR FROM hiredate) AS y FROM scott_model.emp",
    "SELECT SUBSTRING(ename FROM 1 FOR 2) AS s FROM scott_model.emp",
    "SELECT CAST(sal AS DOUBLE) AS s FROM scott_model.emp",
    "SELECT COUNT(DISTINCT job) AS n FROM scott_model.emp",
    "SELECT ename FROM scott_model.emp WHERE job IN ('CLERK', 'ANALYST') AND sal BETWEEN 1000 AND 3000",
    "SELECT ename, RANK() OVER (PARTITION BY deptno ORDER BY sal DESC NULLS LAST) AS r FROM scott_model.emp",
    "SELECT CASE WHEN sal > 2000 THEN 'high' ELSE 'low' END AS band FROM scott_model.emp",
    "SELECT ename FROM scott_model.emp WHERE comm IS NOT DISTINCT FROM NULL",
    "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY sal) AS p FROM scott_model.emp GROUP BY deptno",
    "SELECT e.order, e.group FROM scott_model.emp AS e",
], ids=["extract from", "substring from", "cast as", "count distinct", "in and between", "window order by", "case",
        "is distinct from", "within group", "keyword after a dot"])
def test_a_clause_keyword_inside_an_expression_does_not_end_it(text: str) -> None:
    assert parse_statement(text) is not None


def test_group_by_after_a_field_named_within_still_ends_the_expression() -> None:
    parsed = parse_statement("SELECT deptno FROM scott_model.emp WHERE deptno > within GROUP BY deptno")
    assert parsed.body.where.text == "deptno > within"
    assert parsed.body.group_by is not None


@MODULE_LOOP
async def test_an_ordered_set_aggregate_runs(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY sal) AS p "
                                "FROM scott_model.emp GROUP BY deptno ORDER BY deptno")
    assert_rows(response, [(10, 2450), (20, 2975), (30, 1375)], backend=backend)


# --------------------------------------------------------------------------- #
# A form lowered by a later change is refused by name
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_join_is_not_refused(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d "
                                "ON e.deptno = d.deptno GROUP BY d.dname", conformance=conformance)
    assert_rows(response, [("ACCOUNTING", 8750), ("RESEARCH", 10875), ("SALES", 9400)], backend=backend,
                ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("text", sorted(NESTED))
async def test_a_nested_aggregate_runs_under_slayer_and_is_refused_under_ossie(scott: SlayerQueryEngine,
                                                                              text: str) -> None:
    assert (await run(scott, text)).data
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)
    assert NESTED[text] in refusal.construct.upper()


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", LOWERED)
async def test_a_form_this_change_lowers_runs(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    assert (await run(scott, text, conformance=conformance)).data


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_select_without_from_reading_no_dataset_is_one_row(scott: SlayerQueryEngine, backend: str,
                                                                  conformance: str) -> None:
    response = await run(scott, "SELECT 1 AS n", conformance=conformance)
    assert_rows(response, [(1,)], backend=backend)


@pytest.mark.parametrize("word", ["select", "with"])
def test_a_keyword_heading_a_dotted_name_in_a_call_is_no_subquery(word: str) -> None:
    [item] = parse_statement(f'SELECT count({word}.*) FROM "{word}"').body.items
    assert item.expr is not None
    assert not item.expr.subqueries


# --------------------------------------------------------------------------- #
# The extensions in the grammar (lang/extensions)
# --------------------------------------------------------------------------- #
EVERY_CLAUSE_EXTENDED = (
    "WITH EXTEND emp (METRIC top_sal AS max(sal)), s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp "
    "WHERE job = 'CLERK') SELECT DISTINCT deptno WITH (label = 'Dept'), AGG(payroll) AS p FROM s GROUP BY deptno "
    "HAVING AGG(payroll) > 0 ORDER BY p DESC NULLS DEFAULT LIMIT 5 OFFSET 0 WITH (time_zone = 'UTC')")


def test_every_clause_with_the_extensions_is_read() -> None:
    assert parse_statement(EVERY_CLAUSE_EXTENDED) is not None


@pytest.mark.parametrize(("text", "last"), [
    ("WITH (time_zone = 'UTC') SELECT deptno FROM scott_model.emp", False),
    ("SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WHERE deptno = 10", False),
    ("SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WITH (name = 'q')", True),
    ("SELECT * WITH (label = 'x') FROM scott_model.emp", False),
], ids=["before select", "between clauses", "twice", "after a star"])
def test_a_misplaced_with_is_a_syntax_error(text: str, last: bool) -> None:
    with pytest.raises(SlayerSqlSyntaxError) as raised:
        parse_statement(text)
    assert raised.value.position == (text.rindex("WITH") if last else text.index("WITH"))


EXTENSION_WORDS = ("with", "extend", "metric", "relationship", "variables")


EXT = Table(name="ext", columns=tuple((f"c_{k}", "INT") for k in EXTENSION_WORDS), rows=((1, 2, 3, 4, 5),))


EXT_MODEL = document_text(name="ext_model", datasets=[dataset(
    "ext", primary_key=["extend"], fields=[field(k, f"c_{k}", datatype="Integer") for k in EXTENSION_WORDS],
    metrics=[metric("ext_count", "COUNT(*)")])])


@pytest.mark.parametrize("word", EXTENSION_WORDS)
def test_a_native_expression_still_reads_an_extension_word_as_a_field(word: str) -> None:
    parsed = parse_expr(word)
    assert isinstance(parsed, Ref)
    assert parsed.name == word
    query = SlayerQuery.model_validate({"population": "ext", "dimensions": [f"ext.{word}"]})
    assert [d.field for d in query.dimensions or []] == [f"ext.{word}"]


async def test_extension_words_inside_a_statement(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[EXT], documents=[EXT_MODEL]) as engine:
        bare = await run(engine, "SELECT extend, metric, relationship, variables FROM ext_model.ext")
        assert bare.columns == ["extend", "metric", "relationship", "variables"]
        assert_rows(bare, [(2, 3, 4, 5)], backend=backend)
        quoted = await run(engine, 'SELECT "with" FROM ext_model.ext WHERE "with" > 0 AND extend + 1 > 0')
        assert quoted.columns == ["with"]
        assert_rows(quoted, [(1,)], backend=backend)
    with pytest.raises(error(SYNTAX_ERROR)):
        parse_statement('SELECT "with" FROM ext_model.ext WHERE with > 0 AND extend + 1 > 0')


@MODULE_LOOP
async def test_no_from(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT AGG(emp.emp_count) AS n"
    refusal = await refused(scott, text, UNSUPPORTED_ERROR, conformance=OSSIE)
    assert "FROM" in refusal.construct.upper()
    assert_rows(await run(scott, text), [(14,)], backend=backend)


# --------------------------------------------------------------------------- #
# QUALIFY, PER, WITH FILL, EXCLUDING and UNNEST in the grammar
# --------------------------------------------------------------------------- #
EVERY_CLAUSE_QUALIFIED = EVERY_CLAUSE_EXTENDED.replace(
    "HAVING AGG(payroll) > 0 ", "HAVING AGG(payroll) > 0 QUALIFY RANK() OVER (ORDER BY AGG(payroll)) > 0 ")
UNNEST_FORMS = (
    "SELECT u.tag FROM customers c CROSS JOIN UNNEST(c.tags) AS u(tag)",
    "SELECT o.id FROM customers c LEFT JOIN UNNEST(c.orders) o ON TRUE",
    "SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.orders) AS o)",
)
READ_THEN_REFUSED = (
    "SELECT n FROM customers c CROSS JOIN UNNEST(c.tags) WITH ORDINALITY AS u(tag, n)",
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(c.tags, c.codes) AS u",
    "SELECT AVG(SUM(sal) PER (job, deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept))) AS a, "
    "SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING job) AS t FROM scott_model.emp GROUP BY deptno, job",
)


def test_every_clause_with_qualify_is_read() -> None:
    assert parse_statement(EVERY_CLAUSE_QUALIFIED) is not None


@pytest.mark.parametrize("text", UNNEST_FORMS, ids=["cross with columns", "left on true", "a subquery's from"])
def test_every_unnest_form_is_read(text: str) -> None:
    assert parse_statement(text) is not None


@pytest.mark.parametrize("text", READ_THEN_REFUSED, ids=["with ordinality", "two arguments", "per, fill, excluding"])
def test_forms_lowered_later_or_refused_are_read(text: str) -> None:
    assert parse_statement(text) is not None


@pytest.mark.parametrize(("text", "at"), [
    ("SELECT deptno FROM scott_model.emp QUALIFY", "QUALIFY"),
    ("SELECT AVG(SUM(sal) PER ()) FROM scott_model.emp", "PER"),
], ids=["qualify without a predicate", "per without keys"])
def test_a_malformed_new_form_is_a_syntax_error(text: str, at: str) -> None:
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(text)
    assert getattr(raised.value, "position") >= text.index(at)


NEW_WORDS = ("per", "fill", "excluding", "unnest")
KW3 = Table(name="kw3", columns=tuple((f"c_{k}", "INT") for k in NEW_WORDS), rows=((1, 2, 3, 4),))
KW3_MODEL = document_text(name="kw3_model", datasets=[dataset(
    "kw3", primary_key=["unnest"], fields=[field(k, f"c_{k}", datatype="Integer") for k in NEW_WORDS])])


@pytest.mark.parametrize("word", [*NEW_WORDS, "qualify", "ordinality"])
def test_a_native_expression_still_reads_a_new_word_as_a_field(word: str) -> None:
    parsed = parse_expr(word)
    assert isinstance(parsed, Ref)
    assert parsed.name == word
    query = SlayerQuery.model_validate({"population": "kw", "dimensions": [f"kw.{word}"], "filters": [f"kw.{word} > 0"]})
    assert [d.field for d in query.dimensions or []] == [f"kw.{word}"]


async def test_new_words_are_bare_fields_inside_a_statement(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[KW3], documents=[KW3_MODEL]) as engine:
        bare = await run(engine, "SELECT per, fill, excluding, unnest FROM kw3_model.kw3 WHERE per = 1 AND fill < unnest")
        assert bare.columns == list(NEW_WORDS)
        assert_rows(bare, [(1, 2, 3, 4)], backend=backend)
        summed = await run(engine, "SELECT SUM(per) AS s, SUM(excluding) AS e FROM kw3_model.kw3")
        assert_rows(summed, [(1, 3)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT sal AS qualify FROM scott_model.emp WHERE qualify > 0",
                                  'SELECT sal "qualify" FROM scott_model.emp'], ids=["as", "quoted"])
async def test_an_alias_named_qualify(scott: SlayerQueryEngine, text: str) -> None:
    response = await run(scott, text)
    assert response.columns == ["qualify"]
    assert len(response.data) == 14


def test_a_bare_implicit_alias_named_qualify_is_a_syntax_error() -> None:
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement("SELECT sal qualify FROM scott_model.emp")
    assert "QUALIFY" in str(raised.value).upper()
