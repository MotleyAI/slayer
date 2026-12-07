"""Spec: lang/relations › how a statement names a relation, its columns, and how names resolve."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog, convert
from slayer.lang import CatalogModel
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_gate_fixtures import QUERY_DS, Placement, Table
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR, CONFORMANCES, MODULE_LOOP, OSSIE_L2, RELATION_ERROR, UNSUPPORTED_ERROR, Backend, assert_rows, refused, run,
    scott_engine, scott_fixtures,
)

backend, scott = scott_fixtures()
SCOTT = ("emp", "dept", "salgrade", "pet", "bonus")
DEPTNOS = [(10,)] * 3 + [(20,)] * 5 + [(30,)] * 6


# --------------------------------------------------------------------------- #
# A relation is a dataset named through its semantic model
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("relation", ["scott_model.emp", "emp", '"scott_model"."emp"', 'scott_model."emp"'],
                         ids=["two-part", "bare", "quoted", "quoted dataset"])
async def test_a_relation_name(scott: SlayerQueryEngine, backend: str, relation: str, conformance: str) -> None:
    response = await run(scott, f"SELECT AGG(emp_count) AS n FROM {relation}", conformance=conformance)
    assert_rows(response, [(14,)], backend=backend)


@MODULE_LOOP
async def test_an_unknown_dataset_lists_the_models_datasets(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT 1 AS x FROM scott_model.nosuch", RELATION_ERROR)
    assert refusal.name == "scott_model.nosuch"
    assert set(SCOTT) <= {c.split(".")[-1] for c in refusal.candidates}


@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT 1 AS x FROM other_model.emp", "SELECT 1 AS x FROM nosuch"],
                         ids=["wrong model", "unknown bare name"])
async def test_an_unknown_relation_is_refused(scott: SlayerQueryEngine, text: str) -> None:
    refusal = await refused(scott, text, RELATION_ERROR)
    assert refusal.name == text.rsplit(" ", 1)[-1]


@MODULE_LOOP
async def test_a_model_name_is_never_a_relationship_path(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT 1 AS x FROM emp.dept", RELATION_ERROR)
    assert refusal.name == "emp.dept"


@pytest_asyncio.fixture(loop_scope="function")
async def two_datasources(backend: Backend, tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """The scott engine plus a second datasource holding a dataset ``dept`` over the same table."""
    async with scott_engine(backend, tmp_path) as engine:
        here = await engine.storage.get_datasource(QUERY_DS)
        assert here is not None
        await engine.storage.save_datasource(DatasourceConfig.model_validate({**here.model_dump(), "name": "other"}))
        await engine.storage.save_dataset(SlayerDataset(
            name="dept", data_source="other", sql_table=Placement(engine=backend).source("scott", "dept"),
            fields=[DatasetField(name="deptno", datatype=DataType.INTEGER, primary_key=True)]), _validate=False)
        yield engine


async def test_a_bare_name_of_datasets_in_several_models_is_refused(two_datasources: SlayerQueryEngine) -> None:
    refusal = await refused(two_datasources, "SELECT deptno FROM dept", RELATION_ERROR)
    assert refusal.name == "dept"
    assert len(refusal.candidates) == 2


async def test_a_statement_over_two_datasources_is_refused(two_datasources: SlayerQueryEngine) -> None:
    refusal = await refused(two_datasources, "SELECT deptno FROM scott_model.dept UNION ALL SELECT deptno FROM other.dept",
                            UNSUPPORTED_ERROR)
    assert QUERY_DS in str(refusal)
    assert "'other'" in str(refusal)


async def test_data_source_chooses_among_several_models(two_datasources: SlayerQueryEngine, backend: str) -> None:
    response = await run(two_datasources, "SELECT deptno FROM dept ORDER BY deptno", data_source="other")
    assert_rows(response, [(10,), (20,), (30,), (40,)], backend=backend)


def _standalone(name: str, *, data_source: str, backend: str) -> SlayerDataset:
    return SlayerDataset(name=name, data_source=data_source, sql_table=Placement(engine=backend).source("scott", "dept"),
                         fields=[DatasetField(name="deptno", datatype=DataType.INTEGER, primary_key=True)])


@pytest.mark.parametrize("name", ["dept", "Dept"], ids=["lower", "mixed case"])
async def test_a_dataset_no_document_declares_is_in_its_datasources_model(backend: Backend, tmp_path: Path,
                                                                          name: str) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        here = await engine.storage.get_datasource(QUERY_DS)
        assert here is not None
        await engine.storage.save_datasource(DatasourceConfig.model_validate({**here.model_dump(), "name": "other"}))
        await engine.storage.save_dataset(_standalone(name, data_source="other", backend=backend), _validate=False)
        response = await run(engine, f'SELECT deptno FROM other."{name}" ORDER BY deptno')
    assert_rows(response, [(10,), (20,), (30,), (40,)], backend=backend)


async def test_a_document_named_like_its_datasource_hides_the_datasources_model(backend: Backend,
                                                                                tmp_path: Path) -> None:
    named_like = document_text(name=QUERY_DS, datasets=[dataset(
        "orders", primary_key=["id"], fields=[field("id", datatype="Integer"), field("quantity", datatype="Integer")],
        metrics=[metric("total_quantity", "SUM(quantity)")])])
    async with scott_engine(backend, tmp_path, tables=[ORDERS], documents=[named_like],
                            datasets=[_standalone("solo", data_source=QUERY_DS, backend=backend)]) as engine:
        assert_rows(await run(engine, f"SELECT AGG(total_quantity) AS q FROM {QUERY_DS}.orders"), [(5,)],
                    backend=backend)
        refusal = await refused(engine, "SELECT deptno FROM solo", RELATION_ERROR)
    assert refusal.name == "solo"


async def test_a_mixed_case_document_dataset_is_in_its_document(backend: Backend, tmp_path: Path) -> None:
    mixed = document_text(name="mixed_model", datasets=[dataset(
        "Orders", source="orders", primary_key=["id"],
        fields=[field("id", datatype="Integer"), field("quantity", datatype="Integer")],
        metrics=[metric("total_quantity", "SUM(quantity)")])])
    async with scott_engine(backend, tmp_path, tables=[ORDERS], documents=[mixed]) as engine:
        response = await run(engine, 'SELECT AGG(total_quantity) AS q FROM mixed_model."Orders"')
        refusal = await refused(engine, f'SELECT id FROM {QUERY_DS}."Orders"', RELATION_ERROR)
    assert_rows(response, [(5,)], backend=backend)
    assert refusal.name == f'{QUERY_DS}.Orders'


async def test_an_unreadable_document_of_an_unregistered_datasource_breaks_no_catalog(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_semantic_model_text(data_source="ghost", name="ghost_model", text=document_text(
        name="ghost_model", datasets=[dataset("t", fields=[field("id", datatype="Integer")])]))
    (stored,) = tmp_path.rglob("ghost_model.yaml")
    stored.write_text("name: [unclosed\n", encoding="utf-8")
    assert await StorageCatalog(storage).models() == [CatalogModel(name="ghost_model", data_source="ghost", datasets=[])]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_cte_shadows_a_dataset(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "WITH emp AS (SELECT deptno FROM scott_model.dept) SELECT deptno FROM emp",
                         conformance=conformance)
    assert_rows(response, [(10,), (20,), (30,), (40,)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A relation's columns are its fields and its measures
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_metric_is_a_measure_column(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno",
                         conformance=conformance)
    assert_rows(response, [(10, 8750), (20, 10875), (30, 9400)], backend=backend, ordered=False)


@MODULE_LOOP
async def test_an_unknown_column_lists_the_relations_columns(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT nosuch FROM scott_model.emp", COLUMN_ERROR)
    assert refusal.name == "nosuch"
    assert {"empno", "ename", "deptno", "sum_sal", "emp_count"} <= set(refusal.candidates)


@MODULE_LOOP
async def test_two_subquery_columns_of_one_name_make_a_reference_ambiguous(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT deptno FROM (SELECT deptno, mgr AS deptno FROM scott_model.emp) t",
                            COLUMN_ERROR)
    assert refusal.name == "deptno"


ORDERS = Table(name="orders", columns=(("id", "INT"), ("quantity", "INT")), rows=((1, 2), (2, 3)))
ORDERS_MODEL = document_text(name="a1_model", datasets=[dataset(
    "orders", primary_key=["id"], fields=[field("id", datatype="Integer"), field("quantity", datatype="Integer")],
    metrics=[metric("total_quantity", "SUM(quantity)")])],
    metrics=[metric("total_twice", "AGG(orders.total_quantity) * 2")])


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_model_scoped_metric_is_no_column(backend: Backend, tmp_path: Path, conformance: str) -> None:
    async with scott_engine(backend, tmp_path, tables=[ORDERS], documents=[ORDERS_MODEL]) as engine:
        refusal = await refused(engine, "SELECT AGG(orders.total_twice) FROM a1_model.orders", COLUMN_ERROR,
                                conformance=conformance)
        assert refusal.name == "orders.total_twice"
        assert "total_twice" not in refusal.candidates


CLERKS_VIEW = {
    "name": "clerks", "data_source": QUERY_DS,
    "source_queries": [{"population": "emp", "dimensions": ["emp.empno", "emp.deptno", "emp.sal"],
                        "filter": ["emp.job = 'CLERK'"], "distinct_dimension_values": False}],
    "metrics": [{"name": "clerk_sal", "expression": "SUM(sal)"}]}


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_views_measure_column(backend: Backend, tmp_path: Path, conformance: str) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(CLERKS_VIEW))
        response = await run(engine, "SELECT deptno, AGG(clerk_sal) AS s FROM clerks GROUP BY deptno "
                                      "ORDER BY deptno", conformance=conformance)
        assert_rows(response, [(10, 1300), (20, 1900), (30, 950)], backend=backend)


# --------------------------------------------------------------------------- #
# Names in an expression resolve by one order
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    "SELECT e.deptno FROM scott_model.emp e",
    "SELECT emp.deptno FROM scott_model.emp",
    "SELECT scott_model.emp.deptno FROM scott_model.emp",
], ids=["alias", "relation name", "model-qualified"])
async def test_a_qualified_column(scott: SlayerQueryEngine, backend: str, text: str, conformance: str) -> None:
    response = await run(scott, text, conformance=conformance)
    assert response.columns == ["deptno"]
    assert_rows(response, DEPTNOS, backend=backend, ordered=False)


@MODULE_LOOP
async def test_an_alias_hides_the_relation_name(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT emp.deptno FROM scott_model.emp e", COLUMN_ERROR, conformance=OSSIE_L2)
    assert refusal.name in ("emp", "emp.deptno")


@MODULE_LOOP
async def test_an_alias_hides_the_relation_name_in_a_row_reference(scott: SlayerQueryEngine, backend: str) -> None:
    refusal = await refused(scott, "SELECT count(emp.*) FROM scott_model.emp e", COLUMN_ERROR)
    assert refusal.name == "emp.*"
    assert_rows(await run(scott, "SELECT count(e.*), count(dept.*) FROM scott_model.emp e"), [(14, 4)],
                backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_ordinals_and_aliases_as_keys(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT EXTRACT(YEAR FROM hiredate) AS hire_year, AGG(emp_count) AS emp_count "
                                "FROM scott_model.emp GROUP BY 1 ORDER BY hire_year", conformance=conformance)
    assert_rows(response, [(1980, 1), (1981, 10), (1982, 1), (1987, 2)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT deptno FROM scott_model.emp ORDER BY 3",
                                  "SELECT deptno, AGG(emp_count) FROM scott_model.emp GROUP BY 0"],
                         ids=["order by", "group by"])
async def test_an_ordinal_outside_the_select_list(scott: SlayerQueryEngine, text: str) -> None:
    refusal = await refused(scott, text, COLUMN_ERROR)
    assert refusal.name == text.rsplit(" ", 1)[-1]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_select_alias_equal_to_a_field_name(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT sal * 2 AS sal FROM scott_model.emp WHERE sal > 2900 ORDER BY sal",
                         conformance=conformance)
    assert_rows(response, [(5950,), (6000,), (6000,), (10000,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_order_by_reads_a_select_alias_before_a_column(scott: SlayerQueryEngine, backend: str,
                                                             conformance: str) -> None:
    """Ordered by the alias ``-sal``, KING comes first; by the field, JONES would."""
    response = await run(scott, "SELECT ename, -sal AS sal FROM scott_model.emp WHERE sal > 2900 ORDER BY sal, ename",
                         conformance=conformance)
    assert_rows(response, [("KING", -5000), ("FORD", -3000), ("SCOTT", -3000), ("JONES", -2975)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_group_by_reads_a_column_before_a_select_alias(scott: SlayerQueryEngine, backend: str,
                                                             conformance: str) -> None:
    """``GROUP BY job`` is the field (largest group SALESMAN in 30: 4), not the alias (department 30: 6)."""
    response = await run(scott, "SELECT deptno AS job, AGG(emp_count) AS n FROM scott_model.emp GROUP BY job, deptno "
                                "ORDER BY n DESC, job LIMIT 1", conformance=conformance)
    assert_rows(response, [(30, 4)], backend=backend)


# --------------------------------------------------------------------------- #
# Names no SQL scope resolves read as a native query reads them
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_native_named_cte_column(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1 "
                                "WITH (native_names = TRUE)) SELECT s.deptno, s.sal_sum FROM s ORDER BY 1")
    assert_rows(response, [(10, 8750), (20, 10875), (30, 9400)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("clause", ["HAVING", "WHERE"])
async def test_a_select_alias_in_having_and_where(scott: SlayerQueryEngine, backend: str, clause: str) -> None:
    condition = f"{clause} total > 9000"
    where, having = ("", condition) if clause == "HAVING" else (condition, "")
    response = await run(scott, f"SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp {where} GROUP BY 1 "
                                f"{having} ORDER BY 1")
    assert_rows(response, [(20, 10875), (30, 9400)], backend=backend)


@MODULE_LOOP
async def test_a_row_count_and_a_reached_dataset(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT dept.dname, count(emp.*) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1")
    assert_rows(response, [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6)], backend=backend)


@MODULE_LOOP
async def test_a_row_count_in_arithmetic(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT emp.deptno, sum(emp.sal) / count(emp.*) AS a FROM scott_model.emp "
                                "GROUP BY 1 ORDER BY 1")
    assert_rows(response, [(10, 8750 / 3), (20, 2175), (30, 9400 / 6)], backend=backend)



async def test_a_query_backed_dataset_as_the_relation(backend: Backend, tmp_path: Path) -> None:
    by_dept = SlayerDataset(name="by_dept", data_source=QUERY_DS, source_queries=[SlayerQuery.model_validate(
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}]})])
    async with scott_engine(backend, tmp_path, datasets=[by_dept]) as engine:
        response = await run(engine, "SELECT by_dept.deptno, by_dept.total FROM by_dept ORDER BY 1")
        assert_rows(response, [(10, 8750), (20, 10875), (30, 9400)], backend=backend)


@MODULE_LOOP
async def test_the_time_spine_is_reached_from_a_dataset(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT date_trunc('year', time_spine.timestamp) AS y WITH (date_range = "
                                "['1981-01-01', '1982-12-31']), count(emp.*) AS n FROM scott_model.emp GROUP BY 1")
    native = await scott.execute({"population": "emp", "time_dimensions": [
        {"field": "time_spine.timestamp", "granularity": "year", "alias": "y", "date_range": ["1981-01-01", "1982-12-31"]}],
        "metrics": [{"metric": "count(emp.*)", "alias": "n"}]})
    assert_rows(response, [tuple(row.values()) for row in native.data], backend=backend)


@MODULE_LOOP
async def test_the_time_spine_as_the_relation(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT date_trunc('year', time_spine.timestamp) AS y WITH (date_range = "
                                "['1981-01-01', '1982-12-31']), count(emp.*) AS n FROM time_spine GROUP BY 1")
    native = await scott.execute({"population": "time_spine", "time_dimensions": [
        {"field": "time_spine.timestamp", "granularity": "year", "alias": "y", "date_range": ["1981-01-01", "1982-12-31"]}],
        "metrics": [{"metric": "count(emp.*)", "alias": "n"}]})
    assert_rows(response, [tuple(row.values()) for row in native.data], backend=backend)


def _orders(data_source: str) -> SlayerDataset:
    return SlayerDataset(name="orders", sql_table="orders_t", data_source=data_source, fields=[
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
        DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)])


@pytest.mark.parametrize(("priority", "chosen"), [(["db_b", "db_a"], "db_b"), (["db_a", "db_b"], "db_a")])
async def test_a_bare_name_of_several_datasources_follows_the_priority(tmp_path: Path, priority: list[str],
                                                                       chosen: str) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    for name in ("db_a", "db_b"):
        await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=":memory:"))
        await storage.save_dataset(_orders(name))
    await storage.set_datasource_priority(priority)
    conversion = await convert(SlayerQueryEngine(storage=storage), "SELECT sum(orders.amount) AS s FROM orders",
                               conformance="slayer", data_source=None)
    assert conversion.data_source == chosen
