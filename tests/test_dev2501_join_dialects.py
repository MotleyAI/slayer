"""Spec: queries/joined-relations › joined relations run on every Tier-1 database: each join type compiles on each
Tier-1 dialect, and a join a database lacks is emulated (a dry run per dialect, no server)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import get_dialect
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import store_document
from tests._dev2501_fixtures import KINDS, join, joined, self_join
from tests._ossie_case_scripts import QUERY
from tests._ossie_gate import TIER1
from tests._ossie_gate_fixtures import QUERY_DS, QUERY_MODELS, Placement, placed_model

#: The datasource type each Tier-1 engine is configured as.
DS_TYPE = {"tsql": "mssql"}
#: Dialects with no ``FULL JOIN`` at all, and those with none over a predicate holding no equality.
NO_FULL = {"mysql"}
NO_FULL_WITHOUT_EQUALITY = {"bigquery"}


async def _engine(engine: str, base: Path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(base))
    await storage.save_datasource(DatasourceConfig(name=QUERY_DS, type=DS_TYPE.get(engine, engine), host="h",
                                                   database="d"))
    text = (QUERY / QUERY_MODELS["scott"]).read_text(encoding="utf-8")
    await store_document(storage, placed_model(text, Placement(engine=engine, token="t")), data_source=QUERY_DS)
    return SlayerQueryEngine(storage=storage)


async def _sql(engine: str, base: Path, query: dict[str, Any]) -> exp.Expr:
    sql = (await (await _engine(engine, base)).execute(query, dry_run=True)).sql
    assert sql, query
    return sqlglot.parse_one(sql, dialect=get_dialect(engine).sqlglot_name)


def _sides(tree: exp.Expr) -> set[str]:
    return {(j.side or j.kind or "inner").lower() for j in tree.find_all(exp.Join)}


METRICS = ["e.emp_count", "e.sum_sal", "m.emp_count", "m.sum_sal"]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("engine", TIER1)
async def test_each_join_type_compiles_on_each_dialect(tmp_path: Path, engine: str, kind: str) -> None:
    tree = await _sql(engine, tmp_path, {"population": self_join(kind), "metrics": METRICS})
    if kind == "full" and engine in NO_FULL:
        assert "full" not in _sides(tree), tree.sql()


@pytest.mark.parametrize("engine", TIER1)
async def test_raw_rows_of_a_full_join_compile_on_each_dialect(tmp_path: Path, engine: str) -> None:
    tree = await _sql(engine, tmp_path, {"population": self_join("full"), "dimensions": ["e.ename", "m.ename"],
                                         "distinct_dimension_values": False})
    if engine in NO_FULL:
        assert "full" not in _sides(tree), tree.sql()


@pytest.mark.parametrize("engine", TIER1)
async def test_a_full_join_without_an_equality_compiles_on_each_dialect(tmp_path: Path, engine: str) -> None:
    population = joined("emp", "e", join("full", "salgrade", "s", on="e.sal BETWEEN s.losal AND s.hisal"))
    tree = await _sql(engine, tmp_path, {"population": population, "metrics": ["e.emp_count", "s.grade_count"]})
    if engine in NO_FULL | NO_FULL_WITHOUT_EQUALITY:
        assert "full" not in _sides(tree), tree.sql()


@pytest.mark.parametrize("engine", TIER1)
async def test_using_and_natural_compile_on_each_dialect(tmp_path: Path, engine: str) -> None:
    for index, population in enumerate((joined("emp", "e", join("left", "dept", "d", using=["deptno"])),
                                        joined("emp", "e", join("full", "dept", "d", natural=True)))):
        await _sql(engine, tmp_path / str(index), {
            "population": population, "dimensions": ["d.dname"], "metrics": ["e.emp_count"]})
