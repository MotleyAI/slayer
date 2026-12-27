"""Spec: queries/type-errors › An error names fields as the query wrote them — each scenario's text, on SQLite and
DuckDB."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2501_fixtures import join, joined
from tests._ossie_gate import IN_PROCESS
from tests._slayer_sql_fixtures import MODULE_LOOP, QUERY_DS, Backend, run, scott_engine, seal_database

GOLDEN = Path(__file__).parent / "fixtures" / "joined_refusal_wording_accepted.json"

DEPT_EMP = joined("dept", "d", join("inner", "emp", "e", on="e.deptno = d.deptno"))
SELF = joined("emp", "e", join("inner", "emp", "m", on="e.mgr = m.empno"))
YEAR_HIRED = {"field": "e.hiredate", "granularity": "year"}
CTE = "WITH c AS (SELECT deptno, job, sal, hiredate FROM scott_model.emp WHERE sal > 0) "
FROM_C = " FROM scott_model.dept d JOIN c ON c.deptno = d.deptno GROUP BY "


def _field(name: str, datatype: DataType, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def _emp_like(name: str, *extra: DatasetField) -> SlayerDataset:
    return SlayerDataset(name=name, source="scott_model.emp", data_source=QUERY_DS, primary_key=["empno"], fields=[
        _field("empno", DataType.INTEGER), _field("deptno", DataType.INTEGER), _field("sal", DataType.FLOAT), *extra])


#: ``emp`` with a derived field ``dbl`` and a field ``m__sal`` (spelt like ``e__m``'s column of ``sal``).
EMP_DERIVED = _emp_like("emp_derived", _field("dbl", DataType.FLOAT, expression="sal * 2"),
                        _field("m__sal", DataType.FLOAT, expression="sal"))
EMP_PLAIN = _emp_like("emp_plain")


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="scott")
async def scott_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine(backend, tmp_path_factory.mktemp(f"wording_{backend}"),
                            datasets=[EMP_DERIVED, EMP_PLAIN]) as engine:
        yield engine


def _q(*metrics: Any, dims: tuple[Any, ...] = ("d.dname",), population: Any = None, **rest: Any) -> dict[str, Any]:
    return {"population": population or DEPT_EMP, "dimensions": list(dims), "metrics": list(metrics), **rest}


async def _refusal(engine: SlayerQueryEngine, query: Any) -> str:
    """``query``'s refusal text: a native query object (or stage list), or a statement's text."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        pending = run(engine, query) if isinstance(query, str) else engine.execute(query)
        with pytest.raises(SlayerError) as raised:
            await pending
    return str(raised.value)


def _line(text: str, prefix: str) -> str | None:
    return next((line.removeprefix(prefix) for line in text.splitlines() if line.startswith(prefix)), None)


def _fix(text: str) -> str | None:
    return _line(text, "  suggestion: ")


def _summary(text: str) -> str:
    return text.splitlines()[0]


# --------------------------------------------------------------------------- #
# Exact texts
# --------------------------------------------------------------------------- #
PK_FIX = "Add it to dimensions/time_dimensions, or choose one of: {}."
EXACT = {
    "a partition key, native": (
        _q({"metric": "sum(e.sal, partition_by=e.job)", "alias": "x"}),
        "PartitionKeyError: The partition_by field 'e.job' is not a query dimension.\n  at metric 'x'\n"
        "  suggestion: " + PK_FIX.format("d.dname")),
    "a partition key, in a statement": (
        CTE + "SELECT d.dname, sum(c.sal, partition_by=c.job) AS x" + FROM_C + "1",
        "PartitionKeyError: The partition_by field 'c.job' is not a query dimension.\n  at x\n"
        "  suggestion: Add c.job to GROUP BY, or partition by one of: d.dname."),
    "a single-dataset refusal": (
        {"population": "emp", "dimensions": ["emp.deptno"],
         "metrics": [{"metric": "sum(emp.sal, partition_by=emp.job)", "alias": "x"}]},
        "PartitionKeyError: The partition_by field 'job' is not a query dimension.\n  at metric 'x'\n"
        "  suggestion: " + PK_FIX.format("deptno")),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", EXACT)
async def test_the_refusal_text(scott: SlayerQueryEngine, name: str) -> None:
    query, text = EXACT[name]
    assert await _refusal(scott, query) == text


# --------------------------------------------------------------------------- #
# Every family and operand, each text in full
# --------------------------------------------------------------------------- #
FIELD = "PartitionKeyError: The partition_by field '{}' is not a query dimension."
AGGREGATIONS = ("['array_agg', 'collect', 'count', 'count_distinct', 'count_distinct_approx', 'first', 'last', 'max', "
                "'min', 'percentile_disc']")
TRANSFORM = ("TransformInputError: The transform cannot consume the row-level (non-aggregate) leaf '{0}', which "
             "refines the query grain: it would inflate the base grain to one row per (bucket, {0}-value).")
BUCKET = "PartitionKeyError: The partition_by bucket '{}' is not one of the query's time dimensions."
STATEMENT = CTE + "SELECT d.dname, {}" + FROM_C

WORDINGS = {
    "a row-level field beside an aggregate": (
        _q("sum(e.sal) + e.sal"),
        "PositionTypingError: This metric references row-level e.sal, not available at the query grain (not among "
        "the query dimensions).\n  at metric 'e.sal_sum_sal'\n  suggestion: Add the row-level reference to the query "
        "dimensions, or aggregate it."),
    "a transform over a row-level field, native": (
        _q("cumsum(e.sal)", time_dimensions=[YEAR_HIRED]),
        TRANSFORM.format("e.sal") + "\n  at transform 'cumsum'\n  suggestion: Aggregate the leaf — e.g. "
        "cumsum(sum(e.sal)) — project 'e.sal' as a query dimension, or compute it in an earlier stage of a "
        "multi-stage `source_queries` dataset."),
    "a transform over a row-level field, in a statement": (
        STATEMENT.format("date_trunc('year', c.hiredate) AS y, cumsum(c.sal) AS x") + "1, 2",
        TRANSFORM.format("c.sal") + "\n  at x\n  suggestion: Aggregate the leaf — e.g. cumsum(SUM(c.sal)) — add "
        "c.sal to GROUP BY, or compute it in an earlier CTE or subquery."),
    "a partition bucket, native": (
        _q("sum(e.sal, partition_by=date_trunc('year', e.hiredate))"),
        BUCKET.format("date_trunc('year', e.hiredate)") + "\n  at aggregation 'sum'\n  suggestion: Add it to "
        "time_dimensions, or choose one of: d.dname."),
    "a partition bucket, in a statement": (
        STATEMENT.format("sum(c.sal, partition_by=date_trunc('year', c.hiredate)) AS x") + "1",
        BUCKET.format("date_trunc('year', c.hiredate)") + "\n  at x\n  suggestion: Group by the bucket "
        "date_trunc('year', c.hiredate) as a date_trunc('<unit>', <date>) item in GROUP BY, or partition by one of: "
        "d.dname."),
    "an error outside the type-error family": (
        _q("sum(e.ename)"),
        "AggregationNotAllowedError: Aggregation 'sum' is not allowed on field 'e.ename'.\n  reason: aggregation "
        f"'sum' is not applicable to String field 'e.ename'; default aggregations are {AGGREGATIONS}. For numbers "
        "stored as text, convert them: sum(TRY_CAST(e.ename AS DOUBLE))."),
    "an alias's row identity": (
        _q("sum(e.sal, partition_by=e._id)"),
        FIELD.format("e._id") + "\n  at metric 'e.sal_sum_partition_by__id'\n  suggestion: " + PK_FIX.format("d.dname")),
    "a self-join": (
        _q("sum(e.sal, partition_by=m.job)", dims=("e.ename",), population=SELF),
        FIELD.format("m.job") + "\n  at metric 'e_sal_sum_partition_by_m_job'\n  suggestion: "
        + PK_FIX.format("e.ename")),
    "a derived field of an operand": (
        _q("sum(e.sal, partition_by=e.dbl)",
           population=joined("dept", "d", join("inner", "emp_derived", "e", on="e.deptno = d.deptno"))),
        FIELD.format("e.dbl") + "\n  at metric 'e.sal_sum_partition_by_dbl'\n  suggestion: " + PK_FIX.format("d.dname")),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", WORDINGS)
async def test_the_refusal_names_fields_as_written(scott: SlayerQueryEngine, name: str) -> None:
    query, text = WORDINGS[name]
    assert await _refusal(scott, query) == text


# --------------------------------------------------------------------------- #
# Two stages whose joined relations hold one column name
# --------------------------------------------------------------------------- #
def _with_derived(alias: str) -> dict[str, Any]:
    return joined("dept", "d", join("inner", "emp_derived", alias, on=f"{alias}.deptno = d.deptno"))


def _with_plain(alias: str) -> dict[str, Any]:
    return joined("dept", "d", join("inner", "emp_plain", alias, on=f"{alias}.deptno = d.deptno"))


COLLIDING = {
    "the first stage": (
        [{"name": "a", **_q("sum(e.sal, partition_by=e.m__sal)", population=_with_derived("e"))},
         _q("sum(e__m.sal)", population=_with_plain("e__m"))], "e.m__sal"),
    "the second stage": (
        [{"name": "a", **_q("sum(e.m__sal)", population=_with_derived("e"))},
         _q("sum(e__m.sal, partition_by=e__m.sal)", population=_with_plain("e__m"))], "e__m.sal"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", COLLIDING)
async def test_two_stages_holding_one_column_name_each_name_their_own_field(scott: SlayerQueryEngine,
                                                                            name: str) -> None:
    stages, written = COLLIDING[name]
    text = await _refusal(scott, stages)
    assert _summary(text) == FIELD.format(written), text
    assert "e__m__sal" not in text, text


# --------------------------------------------------------------------------- #
# A flattened name written by the query
# --------------------------------------------------------------------------- #
QUALIFIER = re.compile(r"'([^'.\s]+)\.")


@MODULE_LOOP
async def test_a_flattened_name_written_by_the_query_names_no_dataset_it_did_not(scott: SlayerQueryEngine) -> None:
    query = _q("count(*)", dims=("e__job",))
    with pytest.raises(SlayerError) as raised:
        await scott.execute(query)
    assert type(raised.value).__name__ == "UnknownMetricError"
    text = str(raised.value)
    assert "__slayer_joined" not in text, text
    assert set(QUALIFIER.findall(text)) <= {"d", "e", "dept", "emp"}, text


# --------------------------------------------------------------------------- #
# The dimension list of a fix
# --------------------------------------------------------------------------- #
PLAIN_TIME = {"field": "emp.hiredate", "granularity": "year"}
LISTS = {
    "a plain population": (
        {"population": "emp", "dimensions": ["emp.deptno", "emp.dept.dname"], "time_dimensions": [PLAIN_TIME],
         "metrics": ["sum(emp.sal, partition_by=emp.job)"]}, "deptno, emp_to_dept.dname, hiredate"),
    "a plain population, aliased": (
        {"population": "emp", "dimensions": ["emp.deptno", {"field": "emp.dept.dname", "alias": "nm"}],
         "time_dimensions": [PLAIN_TIME], "metrics": ["sum(emp.sal, partition_by=emp.job)"]}, "deptno, nm, hiredate"),
    "a joined population": (
        _q("sum(e.sal, partition_by=e.job)", dims=("d.dname", {"field": "e.ename", "alias": "who"}, "e.dept.loc"),
           time_dimensions=[YEAR_HIRED]), "d.dname, who, e.emp_to_dept.loc, e.hiredate"),
    "one field at two granularities": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["sum(emp.sal, partition_by=emp.job)"],
         "time_dimensions": [PLAIN_TIME, {"field": "emp.hiredate", "granularity": "month"}]},
        "deptno, hiredate.year, hiredate.month"),
    "one joined field at two granularities": (
        _q("sum(e.sal, partition_by=e.job)", time_dimensions=[YEAR_HIRED, {"field": "e.hiredate", "granularity": "month"}]),
        "d.dname, e.hiredate.year, e.hiredate.month"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", LISTS)
async def test_a_fix_lists_dimensions_as_the_summary_names_fields(scott: SlayerQueryEngine, name: str) -> None:
    query, listed = LISTS[name]
    assert _fix(await _refusal(scott, query)) == PK_FIX.format(listed)


# --------------------------------------------------------------------------- #
# A stage reading a raw-row stage over a joined population (kept behaviour)
# --------------------------------------------------------------------------- #
RAW = {"name": "t", "population": DEPT_EMP, "dimensions": ["d.dname", "e.job", "e.sal"],
       "distinct_dimension_values": False}
OVER_RAW = {
    "its own column": ("sum(t.sal, partition_by=t.job)", "job"),
    "a carried alias's field": ("sum(t.e.sal, partition_by=t.e.job)", "e.job"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", OVER_RAW)
async def test_a_query_over_a_raw_row_stage_names_its_columns_as_written(scott: SlayerQueryEngine,
                                                                         name: str) -> None:
    metric, written = OVER_RAW[name]
    text = await _refusal(scott, [RAW, {"population": "t", "dimensions": ["t.dname"], "metrics": [metric]}])
    assert _summary(text) == FIELD.format(written), text
    assert _fix(text) == PK_FIX.format("dname")


# --------------------------------------------------------------------------- #
# Accepted queries are unchanged
# --------------------------------------------------------------------------- #
ACCEPTED = _q({"metric": "sum(e.sal)", "alias": "x"}, dims=("d.dname", "e.dept.loc"), time_dimensions=[YEAR_HIRED])


def response_shape(response: SlayerResponse) -> dict[str, Any]:
    """Everything a response carries but its rows, as JSON."""
    return {**response.model_dump(mode="json", exclude={"data", "rows"}),
            "column_types": {name: str(t.value) for name, t in response.column_types.items()},
            "measure_columns": list(response.measure_columns)}


@MODULE_LOOP
async def test_an_accepted_joined_query_is_unchanged(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute(ACCEPTED)
    assert response.columns == ["d.dname", "e.emp_to_dept.loc", "e.hiredate", "x"]
    assert response.data
    assert all(list(row) == response.columns for row in response.data)
    assert response_shape(response) == json.loads(GOLDEN.read_text(encoding="utf-8"))[backend]
