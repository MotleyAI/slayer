"""Cube ``ARRAY_AGG`` measures import as the SQL aggregate, never ``collect``.

Spec: importers/meaning-preservation › DISTINCT and percentile aggregates import with their meaning.
"""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any

import duckdb
import pytest

from slayer.cube.converter import CubeToSlayerConverter
from slayer.cube.models import CubeProject
from slayer.cube.report import CubeConversionIssue, CubeConversionResult
from tests._array_agg_fixtures import as_list, multiset, seed_orders_duckdb
from tests._dev2171_fixtures import DS, datasets_of, has_metric, import_cube, rows

NAME = "statuses"
ID = {"name": "id", "sql": "{CUBE}.id", "type": "number", "primary_key": True}
REGION = {"name": "region", "sql": "{CUBE}.region", "type": "string"}
#: Declares ``status``'s type: offline, an aggregated operand needs one.
STATUS = {"name": "status", "sql": "{CUBE}.status", "type": "string"}


def _cube(sql: str) -> dict[str, Any]:
    return {"name": "orders", "sql_table": "orders", "dimensions": [ID, REGION, STATUS],
            "measures": [{"name": NAME, "type": "string", "sql": sql}]}


def _db(tmp_path: Path) -> Path:
    path = tmp_path / "orders.duckdb"
    seed_orders_duckdb(str(path))
    return path


def _source_by_region(db: Path, cube_sql: str) -> dict[str, Any]:
    """The source SQL's value per region, run directly on the seeded DuckDB."""
    sql = cube_sql.replace("{CUBE}.", "")
    with contextlib.closing(duckdb.connect(str(db), read_only=True)) as con:
        return dict(con.execute(f"SELECT region, {sql} FROM orders GROUP BY region").fetchall())


async def _imported_by_region(result: CubeConversionResult, db: Path) -> dict[str, Any]:
    out = await rows(datasets=result.datasets, db=db, payload={
        "population": "orders", "dimensions": ["orders.region"], "metrics": [{"metric": NAME, "alias": "v"}]})
    return {r["orders.region"]: r["v"] for r in out}


def _issues(result: CubeConversionResult) -> list[CubeConversionIssue]:
    return [i for i in result.report.issues if i.member == NAME]


def _assert_dropped(result: CubeConversionResult, *, sql: str, constructs: tuple[str, ...]) -> None:
    """Dropped, with a report on the measure naming each construct outside its echoed ``sql``."""
    assert not has_metric(result, "orders", NAME), datasets_of(result)["orders"].get_metric(NAME)
    reasons = [i.message.replace(sql, "").upper() for i in _issues(result)]
    assert [r for r in reasons if all(c.upper() in r for c in constructs)], [i.message for i in _issues(result)]


#: (Cube SQL, ordered); unordered values compare as multisets.
IMPORTS: list[Any] = [
    pytest.param("ARRAY_AGG({CUBE}.status)", False, id="plain"),
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status)", False, id="distinct"),
    pytest.param("array_agg(distinct {CUBE}.status)", False, id="distinct-lowercase"),
    pytest.param("ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.placed DESC)", True, id="order-by-another-key-desc"),
    pytest.param("ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.status DESC NULLS LAST)", True, id="desc-nulls-last"),
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status ORDER BY {CUBE}.status NULLS FIRST)", True,
                 id="distinct-nulls-first"),
    pytest.param("ARRAY_AGG({CUBE}.status) FILTER (WHERE {CUBE}.amount >= 30)", False, id="filter"),
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status) FILTER (WHERE {CUBE}.amount >= 20)", False,
                 id="distinct-filter"),
    pytest.param("ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.placed) FILTER (WHERE {CUBE}.amount > 45)", True,
                 id="filter-no-rows"),
]


@pytest.mark.parametrize(("sql", "ordered"), IMPORTS)
async def test_array_agg_imports_as_itself(tmp_path: Path, sql: str, ordered: bool) -> None:
    """Spec: ARRAY_AGG imports as itself."""
    db = _db(tmp_path)
    result = import_cube([_cube(sql)], db=db)
    found = datasets_of(result)["orders"].get_metric(NAME)
    assert found is not None, [i.message for i in _issues(result)]
    text = found.text.lower()
    assert "array_agg(" in text, found.text
    assert "collect" not in text, found.text
    for construct in ("distinct", "order by", "filter"):
        assert (construct in text) == (construct in sql.lower()), found.text

    source = _source_by_region(db, sql)
    if "> 45" in sql:
        assert source["N"] is None  # no input rows: NULL, never []
    else:
        assert None in source["N"]  # a NULL input is an element
    read = as_list if ordered else multiset
    imported = await _imported_by_region(result, db)
    assert {r: read(v) for r, v in imported.items()} == {r: read(v) for r, v in source.items()}


@pytest.mark.parametrize(("sql", "construct"), [
    pytest.param("ARRAY_AGG({CUBE}.status IGNORE NULLS)", "IGNORE NULLS", id="ignore-nulls"),
    pytest.param("ARRAY_AGG({CUBE}.status LIMIT 2)", "LIMIT", id="limit"),
    pytest.param("ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.placed LIMIT 2)", "LIMIT", id="ordered-limit"),
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status ORDER BY {CUBE}.placed)", "ORDER BY", id="distinct-foreign-key"),
    # sqlglot parses this as ARRAY_AGG(status), dropping the second operand.
    pytest.param("ARRAY_AGG({CUBE}.status, {CUBE}.region)", "ARRAY_AGG", id="several-operands"),
])
def test_unsupported_array_agg_is_dropped(tmp_path: Path, sql: str, construct: str) -> None:
    """Spec: Unsupported ARRAY_AGG is dropped."""
    _assert_dropped(import_cube([_cube(sql)], db=_db(tmp_path)), sql=sql, constructs=(construct,))


@pytest.mark.parametrize("target", ["clickhouse", "bigquery"])
@pytest.mark.parametrize("sql", [
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status)", id="distinct"),
    pytest.param("ARRAY_AGG({CUBE}.status)", id="plain"),
    pytest.param("ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.placed DESC)", id="ordered"),
    pytest.param("ARRAY_AGG({CUBE}.status) FILTER (WHERE {CUBE}.amount >= 30)", id="filter"),
])
def test_array_agg_on_a_refusing_datasource_is_dropped(target: str, sql: str) -> None:
    """Spec: Unsupported ARRAY_AGG is dropped."""
    project = CubeProject.model_validate({"cubes": [_cube(sql)]})
    result = CubeToSlayerConverter(project=project, data_source=DS, target_dialect=target).convert()
    _assert_dropped(result, sql=sql, constructs=("ARRAY_AGG", target))


@pytest.mark.parametrize("sql", [
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status)", id="distinct"),
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status) WITHIN GROUP (ORDER BY {CUBE}.status)", id="distinct-ascending"),
])
def test_snowflake_distinct_imports_as_collect(sql: str) -> None:
    """Spec: Snowflake's NULL-dropping ARRAY_AGG keeps its meaning."""
    project = CubeProject.model_validate({"cubes": [_cube(sql)]})
    result = CubeToSlayerConverter(project=project, data_source=DS, target_dialect="snowflake").convert()
    found = datasets_of(result)["orders"].get_metric(NAME)
    assert found is not None, [i.message for i in _issues(result)]
    assert found.text.replace(" ", "").lower() == "collect(status)", found.text


@pytest.mark.parametrize("sql", [
    pytest.param("ARRAY_AGG({CUBE}.status)", id="plain"),
    pytest.param("ARRAY_AGG({CUBE}.status) WITHIN GROUP (ORDER BY {CUBE}.placed)", id="ordered"),
    pytest.param("ARRAY_AGG(DISTINCT {CUBE}.status) WITHIN GROUP (ORDER BY {CUBE}.status DESC)",
                 id="distinct-descending"),
])
def test_snowflake_other_forms_are_dropped(sql: str) -> None:
    """Spec: Snowflake's NULL-dropping ARRAY_AGG keeps its meaning."""
    project = CubeProject.model_validate({"cubes": [_cube(sql)]})
    result = CubeToSlayerConverter(project=project, data_source=DS, target_dialect="snowflake").convert()
    _assert_dropped(result, sql=sql, constructs=("ARRAY_AGG", "snowflake", "NULL"))


@pytest.mark.parametrize("target", ["spark", "databricks"])
def test_spark_family_distinct_imports_as_collect(target: str) -> None:
    """The Spark family's ``array_agg`` drops NULL inputs, as Snowflake's does."""
    project = CubeProject.model_validate({"cubes": [_cube("ARRAY_AGG(DISTINCT {CUBE}.status)")]})
    result = CubeToSlayerConverter(project=project, data_source=DS, target_dialect=target).convert()
    found = datasets_of(result)["orders"].get_metric(NAME)
    assert found is not None, [i.message for i in _issues(result)]
    assert found.text.replace(" ", "").lower() == "collect(status)", found.text


@pytest.mark.parametrize("target", ["spark", "databricks"])
def test_spark_family_plain_array_agg_is_dropped(target: str) -> None:
    sql = "ARRAY_AGG({CUBE}.status)"
    project = CubeProject.model_validate({"cubes": [_cube(sql)]})
    result = CubeToSlayerConverter(project=project, data_source=DS, target_dialect=target).convert()
    _assert_dropped(result, sql=sql, constructs=("ARRAY_AGG", target, "NULL"))


async def test_imported_order_by_keeps_the_source_null_placement(tmp_path: Path) -> None:
    """Spec: Imported ORDER BY keeps the source's NULL placement."""
    sql = "ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.status DESC)"
    db = _db(tmp_path)
    result = import_cube([_cube(sql)], db=db)
    found = datasets_of(result)["orders"].get_metric(NAME)
    assert found is not None, [i.message for i in _issues(result)]
    assert "nulls last" in found.text.lower(), found.text
    source = _source_by_region(db, sql)
    assert as_list(source["N"]) == ["paid", "paid", "open", None]
    imported = await _imported_by_region(result, db)
    assert {r: as_list(v) for r, v in imported.items()} == {r: as_list(v) for r, v in source.items()}
