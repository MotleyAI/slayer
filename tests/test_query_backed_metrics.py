"""Spec: queries/query-backed-inline › a query-backed dataset declares metrics over its final stage's rows."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import SlayerError
from slayer.core.models import Aggregation, DatasetMetric, SlayerDataset
from slayer.engine.slayer_sql import StorageCatalog
from slayer.lang import CatalogModel
from tests._ossie_gate_fixtures import QUERY_DS
from tests._slayer_sql_fixtures import Backend, CONFORMANCES, assert_rows, run, scott_engine, scott_fixtures

backend, scott = scott_fixtures()
CLERK_ROWS = {"population": "emp", "dimensions": ["emp.empno", "emp.deptno", "emp.sal"],
              "filter": ["emp.job = 'CLERK'"], "distinct_dimension_values": False}
CLERK_SAL = [(10, 1300), (20, 1900), (30, 950)]


def view(name: str, stages: list[dict[str, Any]], **metrics: str) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": name, "data_source": QUERY_DS, "source_queries": stages,
        "metrics": [DatasetMetric(name=n, expression=e) for n, e in metrics.items()]})


def by_dept(dataset: str, metric: str, **extra: Any) -> dict[str, Any]:
    return {"population": dataset, "dimensions": [f"{dataset}.deptno"],
            "metrics": [{"metric": f"{dataset}.{metric}", "alias": "s"}],
            "order": [{"field": f"{dataset}.deptno"}], **extra}


async def test_a_view_metric_equals_the_extension_declared_metric(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(view("clerks", [CLERK_ROWS], clerk_sal="SUM(sal)"))
        await engine.save_dataset(view("plain_clerks", [CLERK_ROWS]))
        declared = await engine.execute(by_dept("clerks", "clerk_sal"))
        extended = await engine.execute(by_dept("plain_clerks", "clerk_sal", extensions=[
            {"dataset": "plain_clerks", "metrics": [{"name": "clerk_sal", "expression": "SUM(sal)"}]}]))
        assert_rows(declared, CLERK_SAL, backend=backend)
        assert_rows(extended, CLERK_SAL, backend=backend)


async def test_a_view_metric_calling_the_views_own_aggregation(backend: Backend, tmp_path: Path) -> None:
    dataset = view("clerks", [CLERK_ROWS], twice_sal="twice_sum(sal)").model_copy(
        update={"aggregations": [Aggregation(name="twice_sum", expression="SUM({value}) * 2")]})
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(dataset)
        response = await engine.execute(by_dept("clerks", "twice_sal"))
        assert_rows(response, [(d, 2 * s) for d, s in CLERK_SAL], backend=backend)


async def test_a_view_over_a_limited_final_stage(backend: Backend, tmp_path: Path) -> None:
    top = {"population": "emp", "dimensions": ["emp.empno", "emp.sal"], "distinct_dimension_values": False,
           "filter": ["emp.job IN ('CLERK', 'SALESMAN')"],
           "order": [{"field": "emp.sal", "direction": "desc"}, {"field": "emp.empno"}], "limit": 5}
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(view("top_paid", [top], n="COUNT(*)", paid="SUM(sal)"))
        response = await engine.execute({"population": "top_paid", "metrics": [
            {"metric": "top_paid.n", "alias": "n"}, {"metric": "top_paid.paid", "alias": "paid"}]})
        assert_rows(response, [(5, 6900)], backend=backend)


async def test_a_view_over_a_view(backend: Backend, tmp_path: Path) -> None:
    payroll = {"population": "clerks", "dimensions": ["clerks.deptno"],
               "metrics": [{"metric": "clerks.clerk_sal", "alias": "payroll"}]}
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(view("clerks", [CLERK_ROWS], clerk_sal="SUM(sal)"))
        await engine.save_dataset(view("clerk_payrolls", [payroll], top_payroll="MAX(payroll)"))
        response = await engine.execute({"population": "clerk_payrolls",
                                         "metrics": [{"metric": "clerk_payrolls.top_payroll", "alias": "t"}]})
        assert_rows(response, [(1900,)], backend=backend)


async def test_a_metric_reading_what_the_stage_does_not_output_is_refused_at_save(backend: Backend,
                                                                                   tmp_path: Path) -> None:
    dataset = view("clerks", [CLERK_ROWS], clerk_comm="SUM(comm)")
    async with scott_engine(backend, tmp_path) as engine:
        with pytest.raises(SlayerError) as raised:
            await engine.save_dataset(dataset)
        assert "clerk_comm" in str(raised.value)
        assert "comm" in str(raised.value).replace("clerk_comm", "")
        assert await engine.storage.get_dataset("clerks", data_source=QUERY_DS) is None


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_views_measure_column_in_slayer_sql(backend: Backend, tmp_path: Path, conformance: str) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(view("clerks", [CLERK_ROWS], clerk_sal="SUM(sal)"))
        response = await run(engine, "SELECT deptno, AGG(clerk_sal) AS s FROM clerks GROUP BY deptno ORDER BY deptno",
                             conformance=conformance)
        assert_rows(response, CLERK_SAL, backend=backend)


async def test_the_catalog_lists_a_view_metric_as_a_measure_column(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(view("clerks", [CLERK_ROWS], clerk_sal="SUM(sal)"))
        catalog = StorageCatalog(engine.storage)
        entry = await catalog.dataset(model=CatalogModel(name=QUERY_DS, data_source=QUERY_DS, datasets=["clerks"]),
                                      name="clerks")
        assert [m.name for m in entry.measures] == ["clerk_sal"]
        assert "clerk_sal" not in entry.fields


async def test_the_catalog_lists_a_views_declared_field(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate({
            "name": "clerks", "data_source": QUERY_DS, "source_queries": [CLERK_ROWS],
            "fields": [{"name": "double_sal", "expression": "sal * 2"}]}))
        catalog = StorageCatalog(engine.storage)
        entry = await catalog.dataset(model=CatalogModel(name=QUERY_DS, data_source=QUERY_DS, datasets=["clerks"]),
                                      name="clerks")
        assert list(entry.fields) == ["empno", "deptno", "sal", "double_sal"]
