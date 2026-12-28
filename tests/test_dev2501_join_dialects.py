"""Spec: queries/joined-relations › joined relations run on every Tier-1 database: each join type compiles on each
Tier-1 dialect, and a join a database lacks is emulated (a dry run per dialect, no server)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import store_document
from tests._dev2501_fixtures import KINDS, join, joined, self_join
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name
from tests._ossie_gate_fixtures import QUERY_DS, Placement, model_text, placed_model
from tests._to_many_restrictions import outer_reads

#: The datasource type each Tier-1 engine is configured as.
DS_TYPE = {"tsql": "mssql"}
#: Where each engine's datasource points; Presto names a catalog and schema, Oracle a service, Spark a schema, not a
#: database.
DS_PLACE = {"presto": {"catalog": "memory", "schema_name": "gate", "username": "u"},
            "redshift": {"database": "d", "username": "u", "password": "p"},
            "oracle": {"username": "u", "password": "p", "service_name": "s"},
            "spark": {"schema_name": "gate", "username": "u"}}
#: Dialects with no ``FULL JOIN`` at all, and those with none over a predicate holding no equality.
NO_FULL = {"mysql", "mariadb"}
NO_FULL_WITHOUT_EQUALITY = {"bigquery"}


async def _engine(engine: str, base: Path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(base))
    await storage.save_datasource(DatasourceConfig.model_validate(
        {"name": QUERY_DS, "type": DS_TYPE.get(engine, engine), "host": "h", **DS_PLACE.get(engine, {"database": "d"})}))
    text = model_text("scott_model")
    await store_document(storage, placed_model(text, Placement(engine=engine, token="t")), data_source=QUERY_DS)
    return SlayerQueryEngine(storage=storage)


async def _sql(engine: str, base: Path, query: Any) -> exp.Expr:
    sql = (await (await _engine(engine, base)).execute(query, dry_run=True)).sql
    assert sql, query
    return sqlglot.parse_one(sql, dialect=sqlglot_name(engine))


def _sides(tree: exp.Expr) -> set[str]:
    return {(j.side or j.kind or "inner").lower() for j in tree.find_all(exp.Join)}


METRICS = ["e.emp_count", "e.sum_sal", "m.emp_count", "m.sum_sal"]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_each_join_type_compiles_on_each_dialect(tmp_path: Path, engine: str, kind: str) -> None:
    tree = await _sql(engine, tmp_path, {"population": self_join(kind), "metrics": METRICS})
    if kind == "full" and engine in NO_FULL:
        assert "full" not in _sides(tree), tree.sql()


@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_raw_rows_of_a_full_join_compile_on_each_dialect(tmp_path: Path, engine: str) -> None:
    tree = await _sql(engine, tmp_path, {"population": self_join("full"), "dimensions": ["e.ename", "m.ename"],
                                         "distinct_dimension_values": False})
    if engine in NO_FULL:
        assert "full" not in _sides(tree), tree.sql()


@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_a_full_join_without_an_equality_compiles_on_each_dialect(tmp_path: Path, engine: str) -> None:
    population = joined("emp", "e", join("full", "salgrade", "s", on="e.sal BETWEEN s.losal AND s.hisal"))
    tree = await _sql(engine, tmp_path, {"population": population, "metrics": ["e.emp_count", "s.grade_count"]})
    if engine in NO_FULL | NO_FULL_WITHOUT_EQUALITY:
        assert "full" not in _sides(tree), tree.sql()


@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_using_and_natural_compile_on_each_dialect(tmp_path: Path, engine: str) -> None:
    for index, population in enumerate((joined("emp", "e", join("left", "dept", "d", using=["deptno"])),
                                        joined("emp", "e", join("full", "dept", "d", natural=True)))):
        await _sql(engine, tmp_path / str(index), {
            "population": population, "dimensions": ["d.dname"], "metrics": ["e.emp_count"]})


#: A filter on one alias a measure of another reads, holding where that alias is NULL-padded.
_ACROSS_ALIASES = {"population": joined("emp", "e", join("left", "dept", "d", on="e.deptno = d.deptno")),
                   "metrics": ["e.emp_count"], "filter": ["d.loc = 'NEW YORK' OR d.loc IS NULL"]}


async def test_a_null_safe_join_key_is_clickhouses_join_key(tmp_path: Path) -> None:
    population = joined("emp", "e", join("left", "emp", "m", on="m.mgr IS NOT DISTINCT FROM e.mgr"))
    query = {"population": population, "metrics": ["e.emp_count", "m.emp_count"]}
    sql = (await (await _engine("clickhouse", tmp_path)).execute(query, dry_run=True)).sql
    assert sql is not None
    assert '"m__mgr" IS NOT DISTINCT FROM' in sql, sql


@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_a_filter_across_aliases_reads_each_alias_row_once(tmp_path: Path, engine: str) -> None:
    """Every row of an alias is in its joined relation: the semi-join back to it is never NULL-extended."""
    tree = await _sql(engine, tmp_path, _ACROSS_ALIASES)
    assert "__slayer_spine" not in tree.sql(dialect=sqlglot_name(engine))


async def test_a_filter_across_aliases_is_uncorrelated_on_clickhouse(tmp_path: Path) -> None:
    tree = await _sql("clickhouse", tmp_path, _ACROSS_ALIASES)
    assert not list(tree.find_all(exp.Exists)), tree.sql()
    assert not outer_reads(tree.sql(dialect="clickhouse"), read="clickhouse"), tree.sql()


async def test_clickhouse_pads_a_compound_operand_field_unwrapped(tmp_path: Path) -> None:
    """ClickHouse has no Nullable Array, Map or Tuple: those fields are read as they are, every other one Nullable."""
    engine = await _engine("clickhouse", tmp_path)
    await engine.storage.save_dataset(SlayerDataset(
        name="things", data_source=QUERY_DS, source="things", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING),
            DatasetField(name="attrs", datatype=DataType.OPAQUE, db_type="Map(String, Int32)"),
            DatasetField(name="pair", datatype=DataType.OPAQUE, db_type="Tuple(Int32, String)"),
        ], primary_key=['id']), _validate=False)
    population = joined("emp", "e", join("left", "things", "t", on="e.empno = t.id"))
    sql = (await engine.execute({"population": population, "metrics": ["e.emp_count"]}, dry_run=True)).sql
    assert sql is not None
    nullable = {c.this.this for c in sqlglot.parse_one(sql, dialect="clickhouse").find_all(exp.Column)
                if isinstance(c.parent, exp.Anonymous) and str(c.parent.this).lower() == "tonullable"}
    assert "id" in nullable, sql
    assert not nullable & {"tags", "attrs", "pair"}, sql


def _misspelled_reads(tree: exp.Expr) -> list[str]:
    """Each read of a CTE's column spelled otherwise than the CTE declares it (quoted or not)."""
    declared: dict[str, dict[str, bool]] = {}
    for cte in tree.find_all(exp.CTE):
        body = cte.this
        if isinstance(body, exp.Select):
            declared[cte.alias] = {s.alias: bool(s.args["alias"].quoted) for s in body.expressions
                                   if isinstance(s, exp.Alias)}
    readers = {t.alias_or_name: t.name for t in tree.find_all(exp.Table) if t.name in declared}
    out = []
    for column in tree.find_all(exp.Column):
        columns = declared.get(readers.get(column.table, ""), {})
        if column.name in columns and bool(column.this.quoted) != columns[column.name]:
            out.append(column.sql())
    return out


STAGE_K = {"name": "s", "population": "emp", "dimensions": [{"field": "emp.deptno", "alias": "k"}],
           "metrics": ["emp.sum_sal"]}


@pytest.mark.parametrize("query", [
    [STAGE_K, {"population": "s", "dimensions": ["s.k"], "metrics": ["sum(s.sum_sal)"]}],
    {"population": self_join("left"), "dimensions": ["m.ename"], "metrics": ["e.emp_count", "m.sum_sal"]},
    [{"name": "r", "population": self_join("inner"), "dimensions": ["e.ename"], "distinct_dimension_values": False},
     {"population": "r", "metrics": ["r.m.sum_sal"]}],
], ids=["a stage", "a joined relation", "a raw-row stage over a joined relation"])
@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_a_column_of_slayers_own_relation_is_read_as_declared(tmp_path: Path, engine: str, query: Any) -> None:
    """Snowflake folds an unquoted name and not a quoted one: a read must spell a column exactly as declared."""
    tree = await _sql(engine, tmp_path, query)
    assert not _misspelled_reads(tree), tree.sql(dialect=sqlglot_name(engine))


async def test_a_raw_row_stage_reads_its_aliases_identities_from_the_joined_relation(tmp_path: Path) -> None:
    """Never joined back through each alias's rows: Trino plans every reference to a CTE again."""
    query = [{"name": "r", "population": self_join("inner"), "dimensions": ["e.ename"],
              "distinct_dimension_values": False}, {"population": "r", "metrics": ["r.e.emp_count", "r.m.sum_sal"]}]
    tree = await _sql("duckdb", tmp_path, query)
    stage = next(c for c in tree.find_all(exp.CTE) if c.alias == "__slayer_stage_r")
    read = {t.name for t in stage.find_all(exp.Table)}
    assert read == {"__slayer_joined_0"}, stage.sql()


@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_a_measure_through_an_alias_reads_its_column_not_a_string(tmp_path: Path, engine: str) -> None:
    """MySQL reads a double-quoted name as a string: an alias's column is never written as SQL text."""
    tree = await _sql(engine, tmp_path, {"population": self_join("left"), "metrics": ["m.sum_sal"]})
    names = {"sal", "m__sal"}
    assert not [s for s in tree.find_all(exp.Literal) if s.is_string and s.this in names], tree.sql()
    sums = [*tree.find_all(exp.Sum), *(f for f in tree.find_all(exp.Anonymous) if f.name.upper() == "SLAYER_DEC_SUM")]
    assert any(c.name == "sal" for s in sums for c in s.find_all(exp.Column)), tree.sql()
