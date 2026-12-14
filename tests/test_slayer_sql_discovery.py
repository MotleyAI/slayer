"""Spec: lang/discovery › ``DESCRIBE <relation>``, and a statement's typed output columns without a database."""

from __future__ import annotations

import asyncio
import datetime
import inspect
from collections.abc import AsyncGenerator
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

import tests._ossie_gate_suite as suite
from slayer.core import syntax
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import QUERY_DS, Table
from tests._slayer_sql_fixtures import (
    CARDINALITY_ERROR, CONFORMANCES, MEASURE_ERROR, MODULE_LOOP, OSSIE_L2, OSSIE_L2_ERROR, RELATION_ERROR,
    SYNTAX_ERROR, Backend, error, parse_statement, refused, result_rows, run, scott_engine, seal_database,
)

DESCRIBE_COLUMNS = ["column_name", "data_type", "comment"]
INTEGER, DECIMAL, FLOAT, STRING = DataType.INTEGER, DataType.DECIMAL, DataType.FLOAT, DataType.STRING

#: A model with a two-column relationship, a described measure and a model-scoped metric.
LINK_TABLES = [Table(name=name, columns=(("k1", "INT"), ("k2", "INT")), rows=((1, 2),)) for name in ("link_a", "link_b")]
LINK_MODEL = document_text(name="l_model", datasets=[
    dataset("link_a", primary_key=["k1", "k2"], fields=[field("k1", datatype="Integer"), field("k2", datatype="Integer")],
            metrics=[metric("n", "COUNT(*)", datatype="Integer", description="Rows")]),
    dataset("link_b", primary_key=["k1", "k2"], fields=[field("k1", datatype="Integer"), field("k2", datatype="Integer")])],
    relationships=[relationship("a_to_b", src="link_a", to="link_b", from_columns=["k1", "k2"], to_columns=["k1", "k2"])],
    metrics=[metric("twice", "AGG(link_a.n) * 2")])
#: A dataset backed by a query: a text key and an aggregate.
BY_JOB = {"name": "by_job", "data_source": QUERY_DS,
          "source_queries": [{"population": "emp", "dimensions": ["emp.job"],
                              "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}]}]}


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def _backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="scott")
async def _scott(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """Scott, the models upstream's query cases define inline, the link model and the query-backed dataset."""
    documents = [*suite.inline_query_models(), LINK_MODEL]
    async with scott_engine(backend, tmp_path_factory.mktemp(f"discovery_{backend}"), tables=LINK_TABLES,
                            documents=documents) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(BY_JOB))
        yield engine


async def stored_rows(engine: SlayerQueryEngine, name: str, *, model: str = "scott_model") -> list[tuple[Any, ...]]:
    """The rows ``DESCRIBE`` owes for stored dataset ``name``: fields, measures, then relationships."""
    stored = await engine.storage.get_dataset(name, data_source=QUERY_DS)
    assert stored is not None
    rows: list[tuple[Any, ...]] = [(f.name, DataType(f.datatype).value.upper(), f.description)
                                   for f in stored.fields]
    rows += [(m.name, f"{DataType(m.datatype).value.upper()} MEASURE", m.description) for m in stored.metrics or []]
    for edge in stored.relationships or []:
        cardinality = (edge.cardinality or RelationshipCardinality.MANY_TO_ONE).value.upper()
        pairs = " AND ".join(f"{a} = {b}" for a, b in zip(edge.from_columns, edge.to_columns))
        rows.append((edge.name, f"{cardinality} RELATIONSHIP TO {model}.{edge.to} ON {pairs}", edge.description))
    return rows


async def described(engine: SlayerQueryEngine, text: str, **kwargs: Any) -> list[tuple[str, DataType, bool]]:
    """``describe_slayer_sql``'s columns as (name, datatype, measure)."""
    columns = await getattr(engine, "describe_slayer_sql")(text, **kwargs)
    return [(c.name, DataType(c.datatype), bool(c.measure)) for c in columns]


def type_problem(value: Any, datatype: DataType, *, backend: str) -> str | None:
    """Why ``value`` is no ``datatype`` as ``backend`` returns one, else None; NULL is of every type."""
    if value is None:
        return None
    lenient = backend == "sqlite"  # no boolean or temporal storage classes

    def iso(parse: Any) -> bool:
        try:
            parse(value)
        except (TypeError, ValueError):
            return False
        return True

    number = isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
    checks = {
        DataType.INTEGER: isinstance(value, int) and not isinstance(value, bool),
        DataType.DECIMAL: number,
        DataType.FLOAT: number,
        DataType.STRING: isinstance(value, str),
        DataType.BOOLEAN: isinstance(value, bool) or (lenient and value in (0, 1)),
        DataType.DATE: isinstance(value, datetime.date) or (lenient and iso(datetime.date.fromisoformat)),
        DataType.TIME: isinstance(value, datetime.time) or (lenient and iso(datetime.time.fromisoformat)),
        DataType.DATETIME: isinstance(value, datetime.datetime) or (lenient and iso(datetime.datetime.fromisoformat)),
        DataType.DATETIME_TZ: isinstance(value, datetime.datetime)
        or (lenient and iso(datetime.datetime.fromisoformat)),
    }
    if datatype not in checks:
        return f"{value!r} has the untyped column type {datatype.value}"
    return None if checks[datatype] else f"{value!r} is no {datatype.value}"


async def assert_types_hold(engine: SlayerQueryEngine, text: str, *, backend: str, conformance: str) -> None:
    """Each value ``text`` returns has the type its column is described with."""
    columns = await described(engine, text, conformance=conformance)
    response = await run(engine, text, conformance=conformance)
    assert [name for name, _, _ in columns] == response.columns
    problems = {f"{name}: {problem}" for row in result_rows(response)
                for (name, datatype, _), value in zip(columns, row)
                if (problem := type_problem(value, datatype, backend=backend)) is not None}
    assert not problems, f"{sorted(problems)}\n{response.sql}"


# --------------------------------------------------------------------------- #
# DESCRIBE
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_describe_lists_fields_measures_and_relationships(scott: SlayerQueryEngine, conformance: str) -> None:
    response = await run(scott, "DESCRIBE scott_model.emp", conformance=conformance)
    assert response.columns == DESCRIBE_COLUMNS
    rows = result_rows(response)
    assert rows == await stored_rows(scott, "emp")
    assert [r[0] for r in rows] == ["empno", "ename", "job", "mgr", "hiredate", "sal", "comm", "deptno", "sum_sal",
                                    "avg_sal", "emp_count", "comm_count", "sum_comm", "avg_comm", "emp_to_dept",
                                    "emp_to_manager"]
    by_name = {name: (data_type, comment) for name, data_type, comment in rows}
    assert by_name["deptno"] == ("INTEGER", None)
    assert by_name["hiredate"] == ("DATE", None)
    assert by_name["sum_sal"] == ("DECIMAL MEASURE", "Total salary")
    assert by_name["emp_count"] == ("INTEGER MEASURE", "Number of employees")
    assert by_name["emp_to_dept"] == ("MANY_TO_ONE RELATIONSHIP TO scott_model.dept ON deptno = deptno", None)
    assert by_name["emp_to_manager"] == ("MANY_TO_ONE RELATIONSHIP TO scott_model.emp ON mgr = empno", None)


@MODULE_LOOP
async def test_a_relationship_is_listed_on_its_source_only(scott: SlayerQueryEngine) -> None:
    rows = result_rows(await run(scott, "DESCRIBE scott_model.dept"))
    assert rows == await stored_rows(scott, "dept")
    assert [r[0] for r in rows] == ["deptno", "dname", "loc", "dept_count"]


@MODULE_LOOP
@pytest.mark.parametrize("text", ["DESCRIBE emp", "describe scott_model.emp", 'DESCRIBE "scott_model"."emp"',
                                  "DESCRIBE scott_model.emp -- the employees"])
async def test_describe_resolves_its_name_as_from_does(scott: SlayerQueryEngine, text: str) -> None:
    assert result_rows(await run(scott, text)) == await stored_rows(scott, "emp")


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_describe_of_an_unknown_relation(scott: SlayerQueryEngine, conformance: str) -> None:
    assert parse_statement("DESCRIBE scott_model.nope") is not None
    refusal = await refused(scott, "DESCRIBE scott_model.nope", RELATION_ERROR, conformance=conformance)
    assert "nope" in refusal.name


@pytest.mark.parametrize("text", [
    "WITH s AS (SELECT 1 AS n) DESCRIBE s",
    "DESCRIBE (SELECT deptno FROM scott_model.emp)",
    "DESCRIBE scott_model.emp WHERE deptno = 10",
    "DESCRIBE scott_model.emp; DESCRIBE scott_model.dept",
    "DESCRIBE",
])
def test_describe_takes_one_relation_name(text: str) -> None:
    assert parse_statement("DESCRIBE scott_model.emp") is not None
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(text)
    assert getattr(raised.value, "position") is not None


def test_describe_is_written_back_by_the_printer() -> None:
    tree = parse_statement('describe  "scott_model".emp')
    text = getattr(syntax, "render_statement")(tree)
    assert text.upper().startswith("DESCRIBE ")
    assert parse_statement(text) == tree


@MODULE_LOOP
async def test_describe_reads_no_database(scott: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    want = await stored_rows(scott, "emp")
    seal_database(monkeypatch)
    assert result_rows(await run(scott, "DESCRIBE scott_model.emp")) == want
    twin = getattr(scott, "execute_slayer_sql_sync")
    assert result_rows(await asyncio.to_thread(twin, "DESCRIBE scott_model.emp")) == want


@MODULE_LOOP
async def test_describe_lists_no_model_scoped_metric(scott: SlayerQueryEngine) -> None:
    rows = result_rows(await run(scott, "DESCRIBE l_model.link_a"))
    assert rows == [("k1", "INTEGER", None), ("k2", "INTEGER", None), ("n", "INTEGER MEASURE", "Rows"),
                    ("a_to_b", "MANY_TO_ONE RELATIONSHIP TO l_model.link_b ON k1 = k1 AND k2 = k2", None)]


async def test_describe_shows_a_stored_cardinality(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=LINK_TABLES, documents=[LINK_MODEL]) as engine:
        stored = await engine.storage.get_dataset("link_a", data_source=QUERY_DS)
        assert stored is not None
        assert stored.relationships
        edges = [e.model_copy(update={"cardinality": RelationshipCardinality.ONE_TO_ONE})
                 for e in stored.relationships]
        await engine.save_dataset(stored.model_copy(update={"relationships": edges}))
        rows = result_rows(await run(engine, "DESCRIBE l_model.link_a"))
    assert rows[-1] == ("a_to_b", "ONE_TO_ONE RELATIONSHIP TO l_model.link_b ON k1 = k1 AND k2 = k2", None)


async def test_describe_lists_no_hidden_field(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=LINK_TABLES, documents=[LINK_MODEL]) as engine:
        stored = await engine.storage.get_dataset("link_b", data_source=QUERY_DS)
        assert stored is not None
        fields = [f.model_copy(update={"hidden": f.name == "k2"}) for f in stored.fields]
        await engine.save_dataset(stored.model_copy(update={"fields": fields}))
        selected = result_rows(await run(engine, "SELECT k2 FROM l_model.link_b"))
        rows = result_rows(await run(engine, "DESCRIBE l_model.link_b"))
    assert selected == [(2,)]
    assert rows == [("k1", "INTEGER", None)]


async def test_describe_lists_no_relationship_to_a_hidden_dataset(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=LINK_TABLES, documents=[LINK_MODEL]) as engine:
        target = await engine.storage.get_dataset("link_b", data_source=QUERY_DS)
        assert target is not None
        await engine.save_dataset(target.model_copy(update={"hidden": True}))
        rows = result_rows(await run(engine, "DESCRIBE l_model.link_a"))
        followed = result_rows(await run(engine, "SELECT a_to_b.k1 FROM l_model.link_a"))
    assert [name for name, _, _ in rows] == ["k1", "k2", "n"]
    assert followed == [(1,)]


async def test_describe_names_an_unnamed_relationship_by_its_target(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=LINK_TABLES, documents=[LINK_MODEL]) as engine:
        stored = await engine.storage.get_dataset("link_a", data_source=QUERY_DS)
        assert stored is not None
        edges = [e.model_copy(update={"name": None}) for e in stored.relationships]
        await engine.save_dataset(stored.model_copy(update={"relationships": edges}))
        rows = result_rows(await run(engine, "DESCRIBE l_model.link_a"))
    assert rows[-1][0] == "link_b"


@MODULE_LOOP
async def test_describe_of_a_query_backed_dataset_lists_its_final_stage(scott: SlayerQueryEngine) -> None:
    rows = result_rows(await run(scott, "DESCRIBE by_job"))
    assert [(name, comment) for name, _, comment in rows] == [("job", None), ("total", None)]
    assert rows[0][1] == "STRING"
    assert rows[1][1] in ("DECIMAL", "FLOAT")


# --------------------------------------------------------------------------- #
# A statement's typed output columns
# --------------------------------------------------------------------------- #
def test_the_describe_signature() -> None:
    for name in ("describe_slayer_sql", "describe_slayer_sql_sync"):
        parameters = inspect.signature(getattr(SlayerQueryEngine, name)).parameters
        assert list(parameters) == ["self", "text", "data_source", "conformance"]
        assert {p: parameters[p].default for p in list(parameters)[2:]} == {"data_source": None,
                                                                           "conformance": "slayer"}
        assert all(parameters[p].kind is inspect.Parameter.KEYWORD_ONLY for p in list(parameters)[2:])


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_columns_of_a_grouped_statement(scott: SlayerQueryEngine, conformance: str) -> None:
    text = "SELECT deptno, AGG(sum_sal) AS s, COUNT(*) FROM scott_model.emp GROUP BY deptno"
    assert await described(scott, text, conformance=conformance) == [
        ("deptno", INTEGER, False), ("s", DECIMAL, True), ("COUNT(*)", INTEGER, False)]


@MODULE_LOOP
async def test_the_synchronous_twin_describes(scott: SlayerQueryEngine) -> None:
    twin = getattr(scott, "describe_slayer_sql_sync")
    columns = await asyncio.to_thread(twin, "SELECT job FROM emp", data_source=QUERY_DS)
    assert [(c.name, DataType(c.datatype), bool(c.measure)) for c in columns] == [("job", STRING, False)]


@MODULE_LOOP
async def test_a_bare_measure_is_a_measure_column(scott: SlayerQueryEngine) -> None:
    text = "SELECT deptno, sum_sal, emp_count AS n FROM scott_model.emp GROUP BY deptno"
    assert await described(scott, text) == [("deptno", INTEGER, False), ("sum_sal", DECIMAL, True),
                                            ("n", INTEGER, True)]


@MODULE_LOOP
async def test_a_set_operation_column_has_the_common_type(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT deptno FROM scott_model.emp UNION ALL SELECT sal FROM scott_model.emp"
    assert await described(scott, text) == [("deptno", DECIMAL, False)]
    await assert_types_hold(scott, text, backend=backend, conformance="slayer")


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name", "conformance"), [
    ("SELECT AGG(sal) FROM scott_model.emp", MEASURE_ERROR, "slayer"),
    ("SELECT x FROM scott_model.nope", RELATION_ERROR, "slayer"),
    ("SELECT deptno FROM", SYNTAX_ERROR, "slayer"),
    ("SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno", OSSIE_L2_ERROR, OSSIE_L2),
])
async def test_a_refused_statement_is_refused_by_describe(scott: SlayerQueryEngine, text: str, name: str,
                                                          conformance: str,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    refusal = await refused(scott, text, name, conformance=conformance)
    seal_database(monkeypatch)
    with pytest.raises(error(name)) as raised:
        await described(scott, text, conformance=conformance)
    assert str(raised.value) == str(refusal)


@MODULE_LOOP
@pytest.mark.parametrize("value", ["ossie-l3", "ossie"])
async def test_describe_refuses_an_unknown_conformance(scott: SlayerQueryEngine, value: str) -> None:
    describe = getattr(scott, "describe_slayer_sql")
    with pytest.raises(SlayerError) as raised:
        await describe("not a statement", conformance=value)
    assert "'slayer'" in str(raised.value)
    assert "'ossie-l2'" in str(raised.value)


@MODULE_LOOP
async def test_describe_reads_no_database_and_runs_no_guard(scott: SlayerQueryEngine) -> None:
    text = "SELECT ename, (SELECT dname FROM scott_model.dept) AS d FROM scott_model.emp"
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        assert await described(scott, text) == [("ename", STRING, False), ("d", STRING, False)]
        grouped = "SELECT deptno, AGG(sum_sal) AS s, hiredate FROM scott_model.emp GROUP BY deptno, hiredate"
        assert await described(scott, grouped) == [("deptno", INTEGER, False), ("s", DECIMAL, True),
                                                   ("hiredate", DataType.DATE, False)]
    with pytest.raises(error(CARDINALITY_ERROR)):
        await run(scott, text)


#: Statement form → (statement, its columns' datatypes).
FORMS: dict[str, tuple[str, list[DataType]]] = {
    "a join": ("SELECT e.ename, d.dname, e.sal FROM scott_model.emp e JOIN scott_model.dept d "
               "ON e.deptno = d.deptno", [STRING, STRING, DECIMAL]),
    "a left join": ("SELECT d.dname, e.hiredate FROM scott_model.dept d LEFT JOIN scott_model.emp e "
                    "ON e.deptno = d.deptno", [STRING, DataType.DATE]),
    "a rollup": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno)",
                 [INTEGER, INTEGER]),
    "a window": ("SELECT deptno, RANK() OVER (ORDER BY SUM(sal) DESC) AS r FROM scott_model.emp GROUP BY deptno",
                 [INTEGER, INTEGER]),
    "arithmetic over aggregates": ("SELECT deptno, AGG(sum_sal) + AGG(sum_comm) AS total, COUNT(*) * 2 AS twice "
                                   "FROM scott_model.emp GROUP BY deptno", [INTEGER, DECIMAL, INTEGER]),
    "a staged cte": ("WITH s AS (SELECT deptno, AGG(sum_sal) AS p FROM scott_model.emp GROUP BY deptno) "
                     "SELECT deptno, p FROM s", [INTEGER, DECIMAL]),
    "a subquery in from": ("SELECT job, n FROM (SELECT job, COUNT(*) AS n FROM scott_model.emp GROUP BY job) t",
                           [STRING, INTEGER]),
    "a scalar subquery": ("SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp) AS n FROM scott_model.emp",
                          [STRING, INTEGER]),
    "casts": ("SELECT CAST(deptno AS VARCHAR) AS d, CAST(sal AS DOUBLE) AS f, CAST(hiredate AS TIMESTAMP) AS t, "
              "CAST(sal AS INTEGER) AS i FROM scott_model.emp", [STRING, FLOAT, DataType.DATETIME, INTEGER]),
    "expressions": ("SELECT sal > 2000 AS high, upper(ename) AS name, sal * 2 AS dbl, hiredate "
                    "FROM scott_model.emp", [DataType.BOOLEAN, STRING, DECIMAL, DataType.DATE]),
    "a star": ("SELECT * FROM scott_model.dept", [INTEGER, STRING, STRING, INTEGER]),
    "a query-backed dataset": ("SELECT job, total FROM by_job", [STRING, DECIMAL]),
}


@MODULE_LOOP
@pytest.mark.parametrize("form", list(FORMS))
async def test_every_statement_form_is_typed(scott: SlayerQueryEngine, backend: str, form: str) -> None:
    text, datatypes = FORMS[form]
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        assert [datatype for _, datatype, _ in await described(scott, text)] == datatypes
    await assert_types_hold(scott, text, backend=backend, conformance="slayer")


@MODULE_LOOP
async def test_a_statement_with_unbound_placeholders_is_described(scott: SlayerQueryEngine,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    for text in ("SELECT ename, sal FROM scott_model.emp WHERE deptno = $1 AND hiredate > $2 LIMIT $3",
                 "SELECT ename, sal FROM scott_model.emp WHERE deptno = ? AND hiredate > ?"):
        assert await described(scott, text) == [("ename", STRING, False), ("sal", DECIMAL, False)]


@MODULE_LOOP
@pytest.mark.parametrize("case", [c for c in suite.query_cases() if c.error is None], ids=lambda c: c.name)
async def test_types_hold_when_run(scott: SlayerQueryEngine, backend: str, case: suite.QueryCase) -> None:
    await assert_types_hold(scott, case.query, backend=backend, conformance=OSSIE_L2)
