"""Spec: queries/positions › Declared measures type at query grain — a field the query grain determines."""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.errors import PositionTypingError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._ossie_gate_fixtures import QUERY_DS, Table
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, scott_engine, scott_fixtures

backend, scott = scott_fixtures()

SHARE = "emp.sum_sal / length(emp.emp_to_dept.dname)"
#: ``SHARE`` per department: salary sum over the length of ACCOUNTING, RESEARCH, SALES.
DEPT_SHARE = {10: 875.0, 20: 1359.375, 30: 1880.0}
DEPT_SUM = {10: 8750.0, 20: 10875.0, 30: 9400.0}
BY_DEPT: dict[str, Any] = {"population": "emp", "dimensions": ["emp.deptno"], "order": [{"field": "emp.deptno"}]}
TO_EMP = [{"dataset": "dept", "relationships": [
    {"to": "emp", "from_columns": ["deptno"], "to_columns": ["deptno"], "cardinality": "one_to_many"}]}]

#: A declared primary key the data breaks; the database enforces none.
DIRTY = Table(name="t", columns=(("k", "INT"), ("name", "TEXT")), rows=((1, "a"), (1, "bb"), (2, "ccc")))
#: The same rows behind a dataset filter that keeps one name per key.
KEPT = Table(name="t2", columns=(("k", "INT"), ("name", "TEXT"), ("keep", "INT")),
             rows=((1, "a", 1), (1, "bb", 0), (2, "ccc", 1)))
#: Clean rows under a key the database enforces.
ENFORCED = Table(name="t3", columns=(("k", "INT"), ("name", "TEXT")), rows=((1, "a"), (2, "ccc")))
#: A broken key whose rows reach a singleton through a keyed hop: key 1 matches it once and misses it once.
KEYED = Table(name="u", columns=(("k", "INT"), ("fk", "INT")), rows=((1, 1), (1, 2), (2, 1)))
#: ``u``'s one-row stage, joined back to ``u`` on ``fk``.
TO_TOP = [{"name": "top", "population": "u", "metrics": [{"metric": "max(u.fk)", "alias": "d"}]}]
TOP_EXTENSION = [{"dataset": "u", "relationships": [
    {"to": "top", "from_columns": ["fk"], "to_columns": ["d"], "cardinality": "many_to_one"}]}]
#: The clerks' salaries ranked highest first.
CLERK_RANKS = [(7369, 4), (7876, 2), (7900, 3), (7934, 1)]
#: The determined read's check that a key's tuple holds one value.
SINGLE_VALUE = "COUNT(*) = 1"


def _dirty_datasets() -> list[SlayerDataset]:
    fields = [DatasetField(name="k", datatype=DataType.INTEGER), DatasetField(name="name", datatype=DataType.STRING)]
    return [SlayerDataset(name="t", source="t", data_source=QUERY_DS, primary_key=["k"], fields=fields),
            SlayerDataset(name="t2", source="t2", data_source=QUERY_DS, primary_key=["k"], filters=["keep = 1"],
                          fields=[*fields, DatasetField(name="keep", datatype=DataType.INTEGER)]),
            SlayerDataset(name="t3", source="t3", data_source=QUERY_DS, primary_key=["k"], enforced_keys=[["k"]],
                          fields=fields),
            SlayerDataset(name="u", source="u", data_source=QUERY_DS, primary_key=["k"],
                          fields=[DatasetField(name="k", datatype=DataType.INTEGER),
                                  DatasetField(name="fk", datatype=DataType.INTEGER)])]


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def dirty(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine(backend, tmp_path_factory.mktemp(f"dirty_{backend}"), tables=[DIRTY, KEPT, ENFORCED, KEYED],
                            datasets=_dirty_datasets()) as engine:
        yield engine


def _num(v: Any) -> Any:
    return round(float(v), 4) if isinstance(v, (int, float, Decimal)) and not isinstance(v, bool) else v


def _rows(response: SlayerResponse, *keys: str) -> list[tuple[Any, ...]]:
    return [tuple(_num(r[k]) for k in keys) for r in response.data]


def _blockers(raised: pytest.ExceptionInfo[PositionTypingError]) -> str:
    """The row-level references the typing error names."""
    found = re.search(r"row-level (.+?), not available at the query grain", str(raised.value))
    assert found, str(raised.value)
    return found.group(1)


def _share(**extra: Any) -> dict[str, Any]:
    return {**BY_DEPT, "metrics": [{"metric": SHARE, "alias": "m"}], **extra}


# --------------------------------------------------------------------------- #
# Typing
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_field_its_rows_primary_key_pins_is_legal_beside_an_aggregate(scott: SlayerQueryEngine) -> None:
    people = await scott.execute({"population": "emp", "distinct_dimension_values": False,
                                  "dimensions": ["emp.empno", "emp.ename", "emp.sal"]})
    want = {r["emp.empno"]: _num(float(r["emp.sal"]) / len(r["emp.ename"])) for r in people.data}
    response = await scott.execute({"population": "emp", "dimensions": ["emp.empno"],
                                    "metrics": [{"metric": "emp.sum_sal / length(emp.ename)", "alias": "m"}]})
    got = dict(_rows(response, "emp.empno", "m"))
    assert len(response.data) == 14
    assert got == want
    assert got[7839] == 1250


@MODULE_LOOP
async def test_a_field_a_grouping_key_pins_over_a_to_one_hop_is_legal(scott: SlayerQueryEngine) -> None:
    assert _rows(await scott.execute(_share()), "emp.deptno", "m") == list(DEPT_SHARE.items())


@MODULE_LOOP
async def test_a_field_the_grain_does_not_pin_still_fails_beside_a_determined_one(scott: SlayerQueryEngine) -> None:
    with pytest.raises(PositionTypingError) as raised:
        await scott.execute({**BY_DEPT, "metrics": [{"metric": f"{SHARE} + emp.sal", "alias": "m"}]})
    named = _blockers(raised)
    assert "sal" in named
    assert "dname" not in named


@MODULE_LOOP
@pytest.mark.parametrize(("query", "field"), [
    ({"population": "emp", "dimensions": ["emp.ename"], "metrics": [{"metric": "emp.sum_sal / emp.sal", "alias": "m"}]},
     "sal"),
    ({"population": "dept", "dimensions": ["dept.deptno"], "extensions": TO_EMP,
      "metrics": [{"metric": "dept.dept_count * length(emp.ename)", "alias": "m"}]}, "ename"),
], ids=["a nullable unique key", "a hop not provably to-one"])
async def test_a_key_that_is_not_a_cell_key_pins_nothing(scott: SlayerQueryEngine, query: dict[str, Any],
                                                        field: str) -> None:
    with pytest.raises(PositionTypingError) as raised:
        await scott.execute(query)
    assert field in _blockers(raised)


# --------------------------------------------------------------------------- #
# Every measure position reads the same value
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_measure_filter_and_order_agree_on_a_determined_expression(scott: SlayerQueryEngine) -> None:
    measured = await scott.execute(_share())
    filtered = await scott.execute({**BY_DEPT, "metrics": ["emp.emp_count"], "filters": [f"{SHARE} > 1000"]})
    ordered = await scott.execute({"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["emp.emp_count"],
                                   "order": [{"field": SHARE, "direction": "desc"}]})
    assert _rows(measured, "emp.deptno", "m") == list(DEPT_SHARE.items())
    assert [r["emp.deptno"] for r in filtered.data] == [20, 30]
    assert [r["emp.deptno"] for r in ordered.data] == [30, 20, 10]


@MODULE_LOOP
async def test_a_field_filter_changes_the_aggregate_never_the_determined_read(scott: SlayerQueryEngine) -> None:
    response = await scott.execute(_share(filters=["emp.job = 'CLERK'"]))
    assert _rows(response, "emp.deptno", "m") == [(10, 130.0), (20, 237.5), (30, 190.0)]


@MODULE_LOOP
async def test_a_determined_read_alone_supplies_no_rows(scott: SlayerQueryEngine) -> None:
    plain = await scott.execute({"population": "emp", "dimensions": ["emp.empno", "emp.ename"],
                                 "order": [{"field": "emp.empno"}]})
    response = await scott.execute({"population": "emp", "dimensions": ["emp.empno"],
                                    "metrics": [{"metric": "length(emp.ename)", "alias": "n"}],
                                    "order": [{"field": "emp.empno"}]})
    assert _rows(response, "emp.empno", "n") == [(r["emp.empno"], len(r["emp.ename"])) for r in plain.data]
    assert len(response.data) == 14


@MODULE_LOOP
async def test_a_determined_read_supplies_no_rows_to_an_inferred_query(scott: SlayerQueryEngine) -> None:
    response = await scott.execute({"dimensions": ["dept.deptno"], "metrics": [
        "emp.emp_count", {"metric": "length(dept.dname)", "alias": "n"}], "order": [{"field": "dept.deptno"}]})
    assert _rows(response, "dept.deptno", "emp.emp_count", "n") == [(10, 3, 10), (20, 5, 8), (30, 6, 5)]


@MODULE_LOOP
async def test_a_determined_read_under_a_product_population(scott: SlayerQueryEngine) -> None:
    response = await scott.execute({"dimensions": ["emp.deptno", "salgrade.grade"],
                                    "metrics": [{"metric": SHARE, "alias": "m"}],
                                    "order": [{"field": "emp.deptno"}, {"field": "salgrade.grade"}]})
    assert _rows(response, "emp.deptno", "salgrade.grade", "m") == [
        (d, g, v) for d, v in DEPT_SHARE.items() for g in range(1, 6)]


@MODULE_LOOP
async def test_a_measure_filter_over_a_determined_field_leaves_a_coarser_sibling_unchanged(
        scott: SlayerQueryEngine) -> None:
    response = await scott.execute({
        "population": "emp", "dimensions": ["emp.deptno", "emp.job"],
        "metrics": ["emp.sum_sal", {"metric": "sum(emp.sal, partition_by=emp.deptno)", "alias": "dept_total"}],
        "filters": ["emp.sum_sal > length(emp.emp_to_dept.dname) * 250"],
        "order": [{"field": "emp.deptno"}, {"field": "emp.job"}]})
    assert [(r["emp.deptno"], r["emp.job"]) for r in response.data] == [
        (10, "PRESIDENT"), (20, "ANALYST"), (20, "MANAGER"), (30, "MANAGER"), (30, "SALESMAN")]
    assert {(r["emp.deptno"], _num(r["dept_total"])) for r in response.data} == set(DEPT_SUM.items())


# --------------------------------------------------------------------------- #
# Transforms, windows and time buckets
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_determined_field_inside_a_rank_and_a_measure_window(scott: SlayerQueryEngine) -> None:
    response = await scott.execute({**BY_DEPT, "metrics": [
        {"metric": f"rank({SHARE}, direction='desc')", "alias": "r"},
        {"metric": f"SUM({SHARE}) OVER ()", "alias": "w"}]})
    assert _rows(response, "emp.deptno", "r", "w") == [(10, 3, 4114.375), (20, 2, 4114.375), (30, 1, 4114.375)]


@MODULE_LOOP
async def test_a_determined_field_inside_lag(scott: SlayerQueryEngine) -> None:
    yearly = {"population": "emp", "dimensions": ["emp.deptno"],
              "time_dimensions": [{"field": "emp.hiredate", "granularity": "year"}],
              "order": [{"field": "emp.deptno"}, {"field": "emp.hiredate"}]}
    response = await scott.execute({**yearly, "metrics": [{"metric": SHARE, "alias": "m"},
                                                          {"metric": f"lag({SHARE})", "alias": "l"}]})
    rows = _rows(response, "emp.deptno", "m", "l")
    assert [m for _, m, _ in rows] == [745.0, 130.0, 100.0, 746.875, 512.5, 1880.0]
    previous = [None if i == 0 or rows[i - 1][0] != d else rows[i - 1][1] for i, (d, _, _) in enumerate(rows)]
    assert [lag for _, _, lag in rows] == previous


@MODULE_LOOP
async def test_a_coarser_time_bucket_of_a_member_bucket_is_determined(scott: SlayerQueryEngine) -> None:
    response = await scott.execute({
        "population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "month"}],
        "metrics": [{"metric": "iif(emp.emp_count > 0, date_trunc('year', emp.hiredate), NULL)", "alias": "y"}],
        "order": [{"field": "emp.hiredate"}]})
    assert len(response.data) == 10
    for row in response.data:
        assert str(row["y"])[:10] == f"{str(row['emp.hiredate'])[:4]}-01-01", row


@MODULE_LOOP
@pytest.mark.parametrize("population", [{"population": "emp"}, {}], ids=["explicit", "inferred"])
async def test_a_transform_over_a_determined_field_ranks_the_filtered_cells_only(
        scott: SlayerQueryEngine, population: dict[str, Any]) -> None:
    response = await scott.execute({**population, "dimensions": ["emp.empno"], "filters": ["emp.job = 'CLERK'"],
                                    "order": [{"field": "emp.empno"}],
                                    "metrics": [{"metric": "rank(emp.sal, direction='desc')", "alias": "r"}]})
    assert _rows(response, "emp.empno", "r") == CLERK_RANKS


# --------------------------------------------------------------------------- #
# An untrusted pin
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_declared_key_the_data_breaks_reads_null_never_a_repeated_row(dirty: SlayerQueryEngine) -> None:
    response = await dirty.execute({"dimensions": ["t.k"], "order": [{"field": "t.k"}],
                                    "metrics": [{"metric": "length(t.name) * count(t.*)", "alias": "m"}]})
    assert _rows(response, "t.k", "m") == [(1, None), (2, 3)]
    assert SINGLE_VALUE in (response.sql or "")


@MODULE_LOOP
async def test_a_trusted_pin_reads_its_value_directly(dirty: SlayerQueryEngine) -> None:
    response = await dirty.execute({"dimensions": ["t3.k"], "order": [{"field": "t3.k"}],
                                    "metrics": [{"metric": "length(t3.name) * count(t3.*)", "alias": "m"}]})
    assert _rows(response, "t3.k", "m") == [(1, 1), (2, 3)]
    assert SINGLE_VALUE not in (response.sql or "")


@MODULE_LOOP
async def test_a_determined_read_keeps_the_datasets_own_filters(dirty: SlayerQueryEngine) -> None:
    response = await dirty.execute({"dimensions": ["t2.k"], "order": [{"field": "t2.k"}],
                                    "metrics": [{"metric": "length(t2.name) * count(t2.*)", "alias": "m"}]})
    assert _rows(response, "t2.k", "m") == [(1, 1), (2, 3)]


@MODULE_LOOP
async def test_a_query_field_filter_leaves_a_determined_read_unfiltered(dirty: SlayerQueryEngine) -> None:
    response = await dirty.execute({"dimensions": ["t.k"], "order": [{"field": "t.k"}], "filters": ["t.name = 'a'"],
                                    "metrics": [{"metric": "length(t.name) * count(t.*)", "alias": "m"}]})
    assert _rows(response, "t.k", "m") == [(1, None)]


@MODULE_LOOP
async def test_a_singleton_reached_by_a_keyed_hop_reads_null_never_a_repeated_row(dirty: SlayerQueryEngine) -> None:
    response = await dirty.execute(query=[*TO_TOP, {
        "population": "u", "dimensions": ["u.k"], "order": [{"field": "u.k"}], "extensions": TOP_EXTENSION,
        "metrics": [{"metric": "top.d * count(u.*)", "alias": "m"}]}])
    assert _rows(response, "u.k", "m") == [(1, None), (2, None)]
