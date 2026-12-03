"""Spec: lang/statements › the statement grammar, contextual keywords, and forms refused until a later change."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.errors import SlayerSqlSyntaxError
from slayer.core.query import SlayerQuery
from slayer.core.syntax import Ref, parse_expr
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_gate_fixtures import Table
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MODULE_LOOP, OSSIE_L2, SYNTAX_ERROR, UNSUPPORTED_ERROR, assert_rows, error, parse_statement, refused, run,
    scott_engine, scott_fixtures,
)

backend, scott = scott_fixtures()

EVERY_CLAUSE = ("WITH s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') "
                "SELECT DISTINCT deptno, AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 "
                "ORDER BY p DESC NULLS LAST LIMIT 5 OFFSET 0")
#: Forms a later change lowers → the construct their refusal names.
LATER = {
    "SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno "
    "GROUP BY d.dname": "JOIN",
    "SELECT e.ename FROM scott_model.emp e LEFT JOIN scott_model.dept d ON e.deptno = d.deptno": "JOIN",
    "SELECT e.ename FROM scott_model.emp e RIGHT OUTER JOIN scott_model.dept d ON e.deptno = d.deptno": "JOIN",
    "SELECT e.ename FROM scott_model.emp e FULL JOIN scott_model.dept d ON e.deptno = d.deptno": "JOIN",
    "SELECT e.ename FROM scott_model.emp e INNER JOIN scott_model.dept d ON e.deptno = d.deptno": "JOIN",
    "SELECT e.ename FROM scott_model.emp e CROSS JOIN scott_model.dept d": "JOIN",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY ROLLUP (deptno)": "ROLLUP",
    "SELECT deptno, job, AGG(emp_count) FROM scott_model.emp GROUP BY CUBE (deptno, job)": "CUBE",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY GROUPING SETS ((deptno), ())": "GROUPING SETS",
    "SELECT deptno FROM scott_model.emp UNION ALL SELECT deptno FROM scott_model.dept": "UNION",
    "SELECT deptno FROM scott_model.emp UNION SELECT deptno FROM scott_model.dept": "UNION",
    "SELECT deptno FROM scott_model.dept INTERSECT SELECT deptno FROM scott_model.emp": "INTERSECT",
    "SELECT deptno FROM scott_model.dept EXCEPT SELECT deptno FROM scott_model.emp": "EXCEPT",
    "SELECT ename FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)": "SELECT",
    "SELECT ename FROM scott_model.emp WHERE deptno IN (SELECT deptno FROM scott_model.dept)": "SELECT",
    "SELECT dname FROM scott_model.dept d WHERE EXISTS (SELECT 1 FROM scott_model.emp e WHERE e.deptno = d.deptno)":
        "SELECT",
    "SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp) AS n FROM scott_model.emp": "SELECT",
    "SELECT AVG(AGG(sum_sal)) FROM scott_model.emp GROUP BY deptno": "AVG",
    "SELECT SUM(COUNT(*)) FROM scott_model.emp GROUP BY deptno": "SUM",
    "SELECT deptno FROM scott_model.emp ORDER BY (SELECT MAX(deptno) FROM scott_model.emp)": "ORDER BY",
}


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
    "SELECT AGG(emp_count) FROM scott_model.emp GROUP BY ()",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY ALL",
    "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY 1 ORDER BY 2 ASC NULLS FIRST, 1",
    "WITH a AS (SELECT deptno FROM scott_model.emp), b AS (SELECT deptno FROM a) SELECT deptno FROM b",
    "SELECT ename FROM scott_model.emp /* every employee */ -- and a line comment\n WHERE sal > 1000",
], ids=["lower case", "mixed case", "quoted", "relation star", "nested star", "to measure", "empty grouping",
        "group by all", "ordinals", "two ctes", "comments"])
def test_a_statement_form_is_read(text: str) -> None:
    assert parse_statement(text) is not None


@pytest.mark.parametrize("text", sorted(LATER))
def test_forms_lowered_later_are_still_read(text: str) -> None:
    assert parse_statement(text) is not None


@pytest.mark.parametrize(("text", "at"), [
    ("SELECT deptno FROM", "FROM"),
    ("SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp", ";"),
    ("SELECT FROM scott_model.emp", "FROM"),
    ("SELECT deptno FROM scott_model.emp WHERE", "WHERE"),
    ("SELECT deptno FROM scott_model.emp GROUP deptno", "GROUP"),
    ("UPDATE scott_model.emp SET sal = 0", "UPDATE"),
    ("", ""),
    ("SELECT 1 FROM scott_model.emp WITH (variables = (v = 1e309))", "1e309"),
    ("SELECT 1 FROM scott_model.emp WITH (variables = (v = -1e309))", "-1e309"),
], ids=["no relation", "two statements", "no select item", "no predicate", "group without by", "not a select",
        "empty", "a number too large", "a negative number too large"])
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
                   "outer", "cross", "join", "on", "where", "group", "by", "all", "grouping", "sets", "cube",
                   "rollup", "having", "order", "asc", "desc", "nulls", "first", "last", "limit", "offset", "union",
                   "intersect", "except", "agg")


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
    query = SlayerQuery.model_validate({"population": "kw", "dimensions": [f"kw.{word}"], "filter": [f"kw.{word} > 0"]})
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
@pytest.mark.parametrize("text", sorted(LATER))
async def test_a_form_lowered_later_is_refused_by_name(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    refusal = await refused(scott, text, UNSUPPORTED_ERROR, conformance=conformance)
    assert LATER[text] in refusal.construct.upper()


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
    refusal = await refused(scott, text, UNSUPPORTED_ERROR, conformance=OSSIE_L2)
    assert "FROM" in refusal.construct.upper()
    assert_rows(await run(scott, text), [(14,)], backend=backend)
