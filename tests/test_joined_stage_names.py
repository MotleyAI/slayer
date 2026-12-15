"""Spec: queries/references and lang/query-results › a stage or CTE over a joined relation is read by its columns'
names without the alias, on SQLite and DuckDB."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import NameCollisionError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.population.stage_reading import stage_names
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2501_fixtures import join, joined
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, converted, run, scott_fixtures

backend, scott = scott_fixtures()

EMP_DEPT = joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno"))
_CTE = ("WITH x AS (SELECT e.ename, d.dname FROM scott_model.emp e JOIN scott_model.dept d "
        "ON e.deptno = d.deptno) ")


async def _datasets(engine: SlayerQueryEngine, *names: str) -> dict[str, SlayerDataset]:
    found = {name: await engine.storage.get_dataset(name) for name in names}
    assert all(found.values()), found
    return {name: dataset for name, dataset in found.items() if dataset is not None}


# --------------------------------------------------------------------------- #
# lang/query-results: a CTE over a join is the relation its statement returns
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_cte_over_a_join_read_through_its_name(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, _CTE + "SELECT x.dname FROM x WHERE x.ename = 'KING'")
    assert_rows(response, [("ACCOUNTING",)], backend=backend)


@MODULE_LOOP
async def test_a_cte_over_a_join_read_through_an_alias(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, _CTE + "SELECT y.ename, y.dname FROM x y WHERE y.dname = 'ACCOUNTING' ORDER BY y.ename")
    assert_rows(response, [("CLARK", "ACCOUNTING"), ("KING", "ACCOUNTING"), ("MILLER", "ACCOUNTING")],
                backend=backend)


@MODULE_LOOP
async def test_a_cte_over_a_join_read_bare(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, _CTE + "SELECT dname FROM x WHERE ename = 'SMITH'")
    assert_rows(response, [("RESEARCH",)], backend=backend)


@MODULE_LOOP
async def test_a_grouped_cte_over_a_join(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH x AS (SELECT d.dname, COUNT(*) AS n FROM scott_model.emp e JOIN scott_model.dept d "
                                "ON e.deptno = d.deptno GROUP BY d.dname) SELECT x.dname, x.n FROM x ORDER BY x.dname")
    assert_rows(response, [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6)], backend=backend)


@MODULE_LOOP
async def test_two_aliases_same_named_field_in_a_cte(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH x AS (SELECT e.deptno, d.deptno FROM scott_model.emp e JOIN scott_model.dept d "
                                "ON e.deptno = d.deptno) SELECT * FROM x ORDER BY 1 LIMIT 1")
    assert response.columns == ["deptno", "deptno_1"]
    assert_rows(response, [(10, 10)], backend=backend)


@MODULE_LOOP
async def test_the_cte_lowers_to_a_read_of_its_stage_columns(scott: SlayerQueryEngine) -> None:
    *_, final = await converted(scott, _CTE + "SELECT x.dname FROM x WHERE x.ename = 'KING'")
    assert final["dimensions"] == ["x.dname"]
    assert final["filters"] == ["x.ename = 'KING'"]


# --------------------------------------------------------------------------- #
# queries/references: a joined stage's columns drop their alias
# --------------------------------------------------------------------------- #
_S = {"name": "s", "population": EMP_DEPT, "dimensions": ["e.ename", "d.dname", "upper(d.dname)"],
      "time_dimensions": [{"field": "e.hiredate", "granularity": "month"}], "metrics": ["sum(e.sal)"]}


@MODULE_LOOP
async def test_a_joined_stages_columns_drop_their_alias(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([_S, {"population": "s", "dimensions": [
        "s.ename", "s.dname", "s.upper_dname", "s.sal_sum", "s.hiredate"], "filters": ["s.ename = 'KING'"]}])
    (row,) = response.data
    assert [row[c] for c in ("s.ename", "s.dname", "s.upper_dname")] == ["KING", "ACCOUNTING", "ACCOUNTING"]
    assert float(row["s.sal_sum"]) == 5000
    assert str(row["s.hiredate"]).startswith("1981-11")
    names = stage_names(SlayerQuery.model_validate(_S), among=(), datasets=await _datasets(scott, "emp", "dept"),
                        data_source=None).outputs
    assert set(names) == {"ename", "dname", "upper_dname", "hiredate", "sal_sum"}


@MODULE_LOOP
async def test_an_alias_spelled_in_another_case(scott: SlayerQueryEngine) -> None:
    stage = {"name": "s", "population": joined("emp", "E", join("inner", "dept", "d", on="E.deptno = d.deptno")),
             "dimensions": ["e.ename", "D.dname"]}
    response = await scott.execute([stage, {"population": "s", "dimensions": ["s.ename", "s.dname"],
                                            "filters": ["s.ename = 'KING'"]}])
    assert [(row["s.ename"], row["s.dname"]) for row in response.data] == [("KING", "ACCOUNTING")]
    names = stage_names(SlayerQuery.model_validate(stage), among=(), datasets=await _datasets(scott, "emp", "dept"),
                        data_source=None).outputs
    assert set(names) == {"ename", "dname"}


@MODULE_LOOP
async def test_two_aliases_same_field_are_refused_in_a_stage_read_by_name(scott: SlayerQueryEngine) -> None:
    stage = {"name": "s", "population": EMP_DEPT, "dimensions": ["e.deptno", "d.deptno"]}
    with pytest.raises(NameCollisionError) as raised:
        await scott.execute([stage, {"population": "s", "dimensions": ["s.deptno"]}])
    message = str(raised.value)
    assert "e.deptno" in message
    assert "d.deptno" in message
    assert "alias" in message


@MODULE_LOOP
async def test_a_saved_query_backed_dataset_over_a_joined_relation(scott: SlayerQueryEngine, backend: str) -> None:
    dataset = await scott.create_dataset_from_query(
        {"population": EMP_DEPT, "dimensions": ["e.ename", "d.dname"]}, name="joined_qb")
    assert {f.name for f in dataset.fields} == {"ename", "dname"}
    assert_rows(await run(scott, "SELECT dname FROM joined_qb WHERE ename = 'KING'"), [("ACCOUNTING",)],
                backend=backend)


@MODULE_LOOP
async def test_a_saved_query_backed_dataset_whose_final_stage_joins_an_earlier_stage(
        scott: SlayerQueryEngine) -> None:
    stages: list[dict[str, Any]] = [
        {"name": "t", "population": "dept", "dimensions": ["dept.deptno", "dept.dname"]},
        {"population": joined("emp", "e", join("inner", "t", "t", on="e.deptno = t.deptno")),
         "dimensions": ["e.ename", "t.dname"]}]
    dataset = await scott.create_dataset_from_query(stages, name="joined_stage_qb")
    assert {f.name for f in dataset.fields} == {"ename", "dname"}
