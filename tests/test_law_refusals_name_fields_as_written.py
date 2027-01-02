"""Law (system principle 17): a refusal names each field as the query wrote it, never by a name SLayer generated.

Over joined populations: no line of a refusal holds a column name of the joined relation, nor its generated name;
every field and row identity of a joined population, bound as ``alias.field``, is shown as ``alias.field``.
Over a subquery, a CTE or a set operation in ``FROM``: no refusal or warning holds a stage column name the statement
did not write.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel

from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.engine import joined as joined_module
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2501_fixtures import join, joined
from tests._repeated_rows import assert_one, warning_text
from tests._slayer_sql_fixtures import MODULE_LOOP, run, scott_fixtures, seal_database
from tests._slayer_sql_operands import DEPT, OPERANDS, shows, stages_of
from tests._slayer_sql_operands import joined as dept_joined
from tests._slayer_sql_unnest_fixtures import unnest_engine

backend, scott = scott_fixtures()

DEPT_EMP = joined("dept", "d", join("inner", "emp", "e", on="e.deptno = d.deptno"))
SELF = joined("emp", "e", join("inner", "emp", "m", on="e.mgr = m.empno"))
UNNEST = joined("emp", "e", {"type": "cross", "unnest": "e.emp_to_dept", "alias": "u"})
STAGE_W = {"name": "w", "population": "emp", "dimensions": ["emp.deptno", "emp.job"],
           "metrics": [{"metric": "sum(emp.sal)", "alias": "tot"}]}
DEPT_W = joined("dept", "d", join("inner", "w", "w", on="w.deptno = d.deptno"))
CTE = "WITH c AS (SELECT deptno, job, sal, hiredate, ename FROM scott_model.emp WHERE sal > 0) "
FROM_C = " FROM scott_model.dept d JOIN c ON c.deptno = d.deptno GROUP BY "


class Refused(BaseModel):
    """A refused query over a joined population, a name its refusal shows as written, and the name it wrote."""

    query: Any
    error: str
    written: str
    #: A generated-looking name the query itself wrote, which its refusal may echo.
    wrote: str | None = None
    #: The refusal comes after the joined relation is built.
    built: bool = True


def _q(*metrics: str, dims: tuple[str, ...] = ("d.dname",), population: Any = None, **rest: Any) -> dict[str, Any]:
    return {"population": population or DEPT_EMP, "dimensions": list(dims), "metrics": list(metrics), **rest}


MATRIX = {
    # PartitionKeyError: a field, a bucket, a row identity, a cast; each kind of operand.
    "a partition field": Refused(error="PartitionKeyError", query=_q("sum(e.sal, partition_by=e.job)"), written="e.job"),
    "a partition bucket": Refused(error="PartitionKeyError", query=_q("sum(e.sal, partition_by=date_trunc('year', e.hiredate))"),
                                  written="date_trunc('year', e.hiredate)"),
    "a partition identity": Refused(error="PartitionKeyError", query=_q("sum(e.sal, partition_by=e._id)"), written="e._id"),
    "a partition cast": Refused(error="PartitionKeyError", query=_q("sum(e.sal, partition_by=CAST(e.empno AS TEXT))"),
                                written="CAST(e.empno AS TEXT)"),
    "a self-join": Refused(error="PartitionKeyError", query=_q("sum(e.sal, partition_by=m.job)", dims=("e.ename",), population=SELF),
                           written="m.job"),
    "an unnest operand": Refused(error="PartitionKeyError", query=_q("sum(e.sal, partition_by=u.loc)", dims=("e.ename",), population=UNNEST),
                                 written="u.loc"),
    "a stage operand": Refused(error="PartitionKeyError", query=[STAGE_W, _q("sum(w.tot, partition_by=w.job)", population=DEPT_W)],
                               written="w.job"),
    # The other families.
    "a row-level field beside an aggregate": Refused(error="PositionTypingError", query=_q("sum(e.sal) + e.sal"), written="e.sal"),
    "a transform over a row-level field": Refused(error="TransformInputError", 
        query=_q("cumsum(e.sal)", time_dimensions=[{"field": "e.hiredate", "granularity": "year"}]), written="e.sal"),
    "an aggregation not allowed": Refused(error="AggregationNotAllowedError", query=_q("sum(e.ename)"), written="e.ename"),
    "an unknown field": Refused(error="UnknownReferenceError", query=_q("count(*)", dims=("e.jobb",)), written="e.jobb"),
    "an unknown alias": Refused(error="UnknownReferenceError", query=_q("count(*)", dims=("zz.job",)), written="zz.job"),
    "a flattened name": Refused(error="UnknownMetricError", query=_q("count(*)", dims=("e__job",)), written="e__job", wrote="e__job"),
    # SLayer SQL: a dataset, a CTE, a self-join and an unnest operand.
    "a statement's partition field": Refused(error="PartitionKeyError", 
        query=CTE + "SELECT d.dname, sum(c.sal, partition_by=c.job) AS x" + FROM_C + "1", written="c.job"),
    "a statement's partition bucket": Refused(error="PartitionKeyError", 
        query=CTE + "SELECT d.dname, sum(c.sal, partition_by=date_trunc('year', c.hiredate)) AS x" + FROM_C + "1",
        written="date_trunc('year', c.hiredate)"),
    "a statement's row-level field": Refused(error="PositionTypingError", query=CTE + "SELECT d.dname, SUM(c.sal) + c.sal AS x" + FROM_C + "1",
                                             written="c.sal"),
    "a statement's transform": Refused(error="TransformInputError", 
        query=CTE + "SELECT d.dname, date_trunc('year', c.hiredate) AS y, cumsum(c.sal) AS x" + FROM_C + "1, 2",
        written="c.sal"),
    "a statement's aggregation not allowed": Refused(error="AggregationNotAllowedError", query=CTE + "SELECT d.dname, sum(c.ename) AS x" + FROM_C + "1",
                                                     written="c.ename"),
    "a statement over datasets": Refused(error="PartitionKeyError", 
        query="SELECT d.dname, sum(e.sal, partition_by=e.job) AS x FROM scott_model.dept d "
              "JOIN scott_model.emp e ON e.deptno = d.deptno GROUP BY 1", written="e.job"),
    "a statement's self-join": Refused(error="PartitionKeyError", 
        query="SELECT e.ename, sum(e.sal, partition_by=m.job) AS x FROM scott_model.emp e "
              "JOIN scott_model.emp m ON e.mgr = m.empno GROUP BY 1", written="m.job"),
    "a statement's unnest operand": Refused(error="PartitionKeyError", 
        query="SELECT e.ename, sum(e.sal, partition_by=u.loc) AS x FROM scott_model.emp e "
              "CROSS JOIN UNNEST(e.emp_to_dept) u GROUP BY 1", written="u.loc"),
    "a statement's unknown column": Refused(error="SlayerSqlColumnError", 
        query="SELECT d.dname, c.jobb FROM scott_model.dept d JOIN scott_model.emp c ON c.deptno = d.deptno",
        written="c.jobb", built=False),
}


class _Hosts:
    """Every joined relation's host dataset built while a query runs."""

    def __init__(self) -> None:
        self.found: list[SlayerDataset] = []

    def generated(self, *, wrote: str | None) -> set[str]:
        """Each host's generated name and its column names, but the one the query wrote."""
        names = set()
        for host in self.found:
            names.add(host.name)
            for columns in host.joined_columns.values():
                names.update(columns.fields.values())
                names.add(columns.identity)
        return names - {wrote}


@pytest.fixture
def hosts(monkeypatch: pytest.MonkeyPatch) -> _Hosts:
    seen = _Hosts()
    build = joined_module._host_dataset

    def recorded(**kwargs: Any) -> SlayerDataset:
        host = build(**kwargs)
        seen.found.append(host)
        return host

    monkeypatch.setattr(joined_module, "_host_dataset", recorded)
    return seen


async def _refused(engine: SlayerQueryEngine, query: Any) -> SlayerError:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        pending = run(engine, query) if isinstance(query, str) else engine.execute(query)
        with pytest.raises(SlayerError) as raised:
            await pending
    return raised.value


async def _refusal(engine: SlayerQueryEngine, query: Any) -> str:
    return str(await _refused(engine, query))


def _token(name: str) -> re.Pattern[str]:
    return re.compile(rf"(?<![\w]){re.escape(name)}(?![\w])")


def assert_as_written(text: str, *, written: str, generated: set[str]) -> None:
    assert written in text, (written, text)
    for line in text.splitlines():
        for name in generated:
            assert _token(name).search(line) is None, (name, line)


@MODULE_LOOP
@pytest.mark.parametrize("name", MATRIX)
async def test_a_refusal_over_a_joined_population_names_no_generated_name(scott: SlayerQueryEngine, hosts: _Hosts,
                                                                         name: str) -> None:
    case = MATRIX[name]
    refused = await _refused(scott, case.query)
    assert type(refused).__name__ == case.error, refused
    text = str(refused)
    assert bool(hosts.found) is case.built, hosts.found
    assert_as_written(text, written=case.written, generated=hosts.generated(wrote=case.wrote))


# --------------------------------------------------------------------------- #
# Every field and row identity of a joined population, alone and inside an expression
# --------------------------------------------------------------------------- #
async def _fields(engine: SlayerQueryEngine, name: str) -> list[str]:
    dataset = await engine.storage.get_dataset(name)
    assert dataset is not None, name
    return [f.name for f in dataset.fields]


def _partitioned(expression: str) -> dict[str, Any]:
    """A query partitioning ``count(*)`` by ``expression``, which no dimension holds."""
    return {"population": DEPT_EMP, "metrics": [f"count(*, partition_by={expression})"]}


@MODULE_LOOP
async def test_every_field_of_a_joined_population_is_shown_as_written(scott: SlayerQueryEngine,
                                                                     hosts: _Hosts) -> None:
    shown = []
    for alias, dataset in (("d", "dept"), ("e", "emp")):
        for field in [*await _fields(scott, dataset), "_id"]:
            for written in (f"{alias}.{field}", f"CAST({alias}.{field} AS TEXT)"):
                shown.append((written, await _refusal(scott, _partitioned(written))))
    shown.append(("date_trunc('year', e.hiredate)", await _refusal(scott, _partitioned(
        "date_trunc('year', e.hiredate)"))))
    for written, text in shown:
        assert f"'{written}'" in text.splitlines()[0], (written, text)
        assert_as_written(text, written=written, generated=hosts.generated(wrote=None))


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def shop_fixture(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with unnest_engine("duckdb", tmp_path_factory.mktemp("as_written_shop")) as engine:
        yield engine


LIST_READ = {"population": joined("customers", "c", join("inner", "orders", "o", on="o.customer_id = c.id")),
             "dimensions": ["o.status"], "metrics": ["sum(o.amount, partition_by=c.tags)"]}


@MODULE_LOOP
async def test_a_list_read_of_a_joined_population_is_shown_as_written(shop: SlayerQueryEngine, hosts: _Hosts) -> None:
    text = await _refusal(shop, LIST_READ)
    assert "'c.tags'" in text.splitlines()[0], text
    assert_as_written(text, written="o.status", generated=hosts.generated(wrote=None))


TWO_CUSTOMERS = joined("customers", "c", join("inner", "customers", "d", on="c.id < d.id"))
#: Refusals over ``shop``: the query, and each name its refusal shows as written.
PATHS = {
    "a dimension several aliases reach": (
        {"population": TWO_CUSTOMERS, "dimensions": ["orders.amount"], "metrics": ["count(*)"]},
        ("c.orders.amount", "d.orders.amount")),
    "an aggregation's source several aliases reach": (
        {"population": TWO_CUSTOMERS, "dimensions": ["c.region"], "metrics": ["sum(orders.amount)"]},
        ("c.orders.amount", "d.orders.amount")),
    "a naked aggregate over a to-many path": (
        "SELECT u AS tag, SUM(c.orders.amount) AS s FROM customers c CROSS JOIN UNNEST(c.tags) AS u GROUP BY 1",
        ("SUM(c.orders.amount)", "c.orders")),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", PATHS)
async def test_a_refusal_of_a_path_beyond_an_alias_names_no_generated_name(shop: SlayerQueryEngine, hosts: _Hosts,
                                                                          name: str) -> None:
    query, shown = PATHS[name]
    text = str(await _refused(shop, query))
    # A statement's plain aggregate over a path is refused before any joined relation is built.
    assert hosts.found or isinstance(query, str)
    for written in shown:
        assert_as_written(text, written=written, generated=hosts.generated(wrote=None))


# --------------------------------------------------------------------------- #
# A subquery, a CTE or a set operation in FROM, read as ``e``
# --------------------------------------------------------------------------- #
class Family(BaseModel):
    """A statement template refused with one error, the column of ``e`` it names, and the patterns (``{name}``: the
    column as shown) its summary, reason and fix hold."""

    template: str
    column: str
    holds: tuple[str, ...]


FAMILIES = {
    "PartitionKeyError": Family(
        template="SELECT {key}, sum(e.sal, partition_by=e.job) AS x FROM {source} GROUP BY 1", column="job",
        holds=(r"^PartitionKeyError: The partition_by field '{name}' is not", r"suggestion: Add {name} to GROUP BY")),
    "PositionTypingError": Family(
        template="SELECT {key}, SUM(e.sal) + e.sal AS x FROM {source} GROUP BY 1", column="sal",
        holds=(r"^PositionTypingError: This metric references row-level {name},",
               r"suggestion: Add {name} to GROUP BY")),
    "AggregationNotAllowedError": Family(
        template="SELECT {key}, sum(e.job) AS x FROM {source} GROUP BY 1", column="job",
        holds=(r"^AggregationNotAllowedError: Aggregation 'sum' is not allowed on field '{name}'",
               r"reason: .*String field '{name}'", r"reason: .*TRY_CAST\({name} AS DOUBLE\)")),
    "DateOperandTypeError": Family(
        template="SELECT {key}, count(*) AS n FROM {source} WHERE date_trunc('year', e.job) = '2020-01-01' GROUP BY 1",
        column="job", holds=(r"^DateOperandTypeError: .*`{name}` is not one",)),
}


async def assert_no_unwritten_stage_column(engine: SlayerQueryEngine, statement: str, *, text: str) -> None:
    """``text``, a message on ``statement``, holds no stage column name the statement did not write."""
    for name in (await stages_of(engine, statement)).unwritten(statement):
        assert not shows(text, name), (name, text)


@MODULE_LOOP
@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize("operand", OPERANDS)
async def test_a_refusal_over_an_operand_in_from_names_its_columns_as_written(scott: SlayerQueryEngine, operand: str,
                                                                             family: str) -> None:
    case, read = FAMILIES[family], OPERANDS[operand]
    statement = read.text(case.template)
    refused = await _refused(scott, statement)
    assert type(refused).__name__ == family, refused
    text = str(refused)
    for pattern in case.holds:
        assert re.search(pattern.format(name=read.shown(case.column)), text, re.MULTILINE), (pattern, text)
    await assert_no_unwritten_stage_column(scott, statement, text=text)


PARTITIONED = "SELECT d.dname, sum(e.{}, partition_by=e.{}) AS x FROM {} GROUP BY 1"
DOTTED = '(SELECT deptno, sal, job AS "a.b" FROM scott_model.emp)'
DOTTED_UNION = ('(SELECT deptno, sal, job AS "a.b" FROM scott_model.emp '
                'UNION ALL SELECT deptno, sal, job FROM scott_model.emp)')
#: A statement refused with ``PartitionKeyError``, and a pattern for the partition key as shown.
RENAMED = {
    "a renamed column": (
        PARTITIONED.format("s", "j", dept_joined("(SELECT deptno, job AS j, sal AS s FROM scott_model.emp)")),
        r"e\.j"),
    "a column with a generated name, joined": (
        PARTITIONED.format("sal", '"a.b"', dept_joined(DOTTED)), r'e\."?a\.b"?'),
    "a column with a generated name, a CTE alone": (
        f'WITH e AS {DOTTED} SELECT e.deptno, sum(e.sal, partition_by=e."a.b") AS x FROM e GROUP BY 1',
        r'(?:e\.)?"?a\.b"?'),
    "a column with a generated name, a set operation joined": (
        PARTITIONED.format("sal", '"a.b"', dept_joined(DOTTED_UNION)), r'e\."?a\.b"?'),
    "a column with a generated name, a set operation alone": (
        f'SELECT e.deptno, sum(e.sal, partition_by=e."a.b") AS x FROM {DOTTED_UNION} e GROUP BY 1',
        r'(?:e\.)?"?a\.b"?'),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", RENAMED)
async def test_a_partition_key_of_an_operand_is_named_as_written(scott: SlayerQueryEngine, name: str) -> None:
    statement, shown = RENAMED[name]
    refused = await _refused(scott, statement)
    assert type(refused).__name__ == "PartitionKeyError", refused
    text = str(refused)
    assert re.search(rf"^PartitionKeyError: The partition_by field '{shown}' is not", text), text
    assert re.search(rf"suggestion: Add {shown} to GROUP BY", text), text
    await assert_no_unwritten_stage_column(scott, statement, text=text)


REPEATING = "SELECT e.{0}, sum(d.deptno) AS x FROM (SELECT deptno, job{1}, sal FROM scott_model.emp) e JOIN " + DEPT + (
    " ON e.deptno = d.deptno GROUP BY 1")


#: Two joined subqueries: a sum over ``e`` that the join to ``f`` repeats.
OVER_TWO = ("SELECT d.dname, sum(e.{0}) AS x FROM " + dept_joined("(SELECT deptno, sal{1} FROM scott_model.emp)")
            + " JOIN (SELECT deptno, job, sal FROM scott_model.emp) f ON f.deptno = d.deptno GROUP BY 1")
#: A statement warned of repeated rows, its warning's condition and aggregation.
REPEATS = {
    "a kept name": (REPEATING.format("job", ""), "ON e.deptno = d.deptno", "sum(d.deptno)"),
    "a generated name": (REPEATING.format('"a.b"', ' AS "a.b"'), "ON e.deptno = d.deptno", "sum(d.deptno)"),
    "an operand's column, kept": (OVER_TWO.format("sal", ""), "ON f.deptno = d.deptno", "sum(e.sal)"),
    "an operand's column, generated": (OVER_TWO.format('"a.b"', ' AS "a.b"'), "ON f.deptno = d.deptno",
                                       'sum(e."a.b")'),
    "a generated join key": (
        'SELECT e.job, sum(d.deptno) AS x FROM (SELECT deptno AS "k.k", job, sal FROM scott_model.emp) e JOIN '
        + DEPT + ' ON e."k.k" = d.deptno GROUP BY 1', 'ON e."k.k" = d.deptno', "sum(d.deptno)"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", REPEATS)
async def test_a_repeated_rows_warning_reads_its_condition_and_aggregation_as_written(scott: SlayerQueryEngine,
                                                                                     name: str) -> None:
    statement, condition, aggregation = REPEATS[name]
    warning = assert_one((await run(scott, statement)).warnings)
    assert (warning.condition, warning.aggregation) == (condition, aggregation)
    await assert_no_unwritten_stage_column(scott, statement, text=warning_text(warning))


# --------------------------------------------------------------------------- #
# Columns the statement does not name
# --------------------------------------------------------------------------- #
PER_DEPT = "FROM scott_model.emp e WHERE e.deptno = d.deptno"
OVER_DEPT = "count(*, partition_by=d.loc) AS x FROM scott_model.dept d"
#: Statements whose stages hold columns they do not name, each refused with ``PartitionKeyError``.
UNNAMED = {
    "a correlated subquery": f"SELECT d.dname, (SELECT max(e.sal) {PER_DEPT}) AS m, {OVER_DEPT} GROUP BY 1, 2",
    "a correlated EXISTS": f"SELECT d.dname, {OVER_DEPT} WHERE EXISTS (SELECT 1 {PER_DEPT}) GROUP BY 1",
    "a scalar subquery": "SELECT deptno, sum(sal, partition_by=job) AS x FROM scott_model.emp "
                         "WHERE sal > (SELECT avg(sal) FROM scott_model.emp) GROUP BY 1",
    "an IN subquery": "SELECT deptno, sum(sal, partition_by=job) AS x FROM scott_model.emp "
                      "WHERE deptno IN (SELECT deptno FROM scott_model.dept WHERE loc <> 'X') GROUP BY 1",
    "a correlated IN subquery": f"SELECT d.dname, {OVER_DEPT} WHERE d.deptno IN "
                                "(SELECT e.deptno FROM scott_model.emp e WHERE e.sal > d.deptno) GROUP BY 1",
    "a LIMIT per key": f"SELECT d.dname, (SELECT e.ename {PER_DEPT} ORDER BY e.sal DESC, e.ename LIMIT 1) AS top, "
                       f"{OVER_DEPT} GROUP BY 1, 2",
    "a sort key outside the select list": "SELECT deptno, sum(sal, partition_by=job) AS x FROM scott_model.emp "
                                          "GROUP BY 1 ORDER BY max(sal)",
}


@MODULE_LOOP
@pytest.mark.parametrize("name", UNNAMED)
async def test_a_refusal_shows_no_column_the_statement_does_not_name(scott: SlayerQueryEngine, name: str) -> None:
    statement = UNNAMED[name]
    refused = await _refused(scott, statement)
    assert type(refused).__name__ == "PartitionKeyError", refused
    await assert_no_unwritten_stage_column(scott, statement, text=str(refused))
