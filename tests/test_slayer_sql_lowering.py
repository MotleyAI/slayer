"""``slayer.lang`` over a stub catalog: the lowering's refusals and result names, no engine or database."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

import pytest

from slayer.core.enums import SqlConformance
from slayer.core.query import SlayerQuery
from slayer.core.syntax import parse_statement
from slayer.lang import CatalogDataset, CatalogMeasure, CatalogModel, convert_statement
from slayer.engine.extensions import stage_output_names
from slayer.lang.names import result_names

EMP = CatalogDataset(model="m", name="emp", data_source="ds", fields=["deptno", "sal"],
                     measures=[CatalogMeasure(name="total", expression="SUM(sal)"),
                               CatalogMeasure(name="native_only", expression=None)])


class _Catalog:
    async def models(self) -> List[CatalogModel]:
        return [CatalogModel(name="m", data_source="ds", datasets=["emp"])]

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:
        return EMP

    async def extended(self, *, dataset: CatalogDataset, extension: Dict[str, Any]) -> CatalogDataset:
        return dataset

    def stage_columns(self, query: Dict[str, Any]) -> List[str]:
        return stage_output_names(SlayerQuery.model_validate(query))

    async def bare_data_source(self, name: str) -> Optional[str]:
        return None

    async def listed(self, dataset: CatalogDataset) -> CatalogDataset:
        return dataset


async def _convert(text: str):
    return await convert_statement(parse_statement(text), resolver=_Catalog(), conformance=SqlConformance.SLAYER)


@pytest.mark.parametrize("measure", ["total", "native_only"])
async def test_a_row_limited_measure_is_carried_by_the_stage(measure: str) -> None:
    """The reading query names the stage's carried metric; nothing is re-defined over the stage's columns."""
    conversion = await _convert(f"SELECT AGG({measure}) AS t FROM (SELECT * FROM m.emp LIMIT 2) x")
    stage, final = conversion.queries
    assert stage["limit"] == 2
    (metric,) = [m["metric"] for m in final["metrics"]]
    assert f"{stage['name']}.{measure}" in metric
    assert "SUM(" not in metric.upper()


class _TwoSources(_Catalog):
    """Two datasources each holding a model named ``sales``; only the second holds ``emp``."""

    async def models(self) -> List[CatalogModel]:
        return [CatalogModel(name="sales", data_source="a", datasets=["other"]),
                CatalogModel(name="sales", data_source="b", datasets=["emp", "dept"])]

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:
        return EMP.model_copy(update={"model": "sales", "data_source": model.data_source})


async def test_siblings_come_from_the_relations_own_datasource() -> None:
    conversion = await convert_statement(parse_statement("SELECT count(dept.*) FROM sales.emp"),
                                         resolver=_TwoSources(), conformance=SqlConformance.SLAYER)
    [query] = conversion.queries
    assert query["metrics"] == [{"metric": "count(dept.*)"}]
    assert conversion.data_source == "b"


@pytest.mark.parametrize(("names", "want"), [
    (["a", "a", "A"], ["a", "a_1", "A_2"]),
    (["a_1", "a", "a"], ["a_1", "a", "a_2"]),
    (["a", "a", "a_1"], ["a", "a_2", "a_1"]),
], ids=["case-blind", "taken suffix", "a later name keeps its own"])
def test_a_repeated_name_takes_the_first_free_suffix(names: List[str], want: List[str]) -> None:
    assert result_names(names) == want
