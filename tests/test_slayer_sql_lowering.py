"""``slayer.lang`` over a stub catalog: the lowering's refusals and result names, no engine or database."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

import pytest

import slayer.lang.lower as lower_module
from slayer.core.enums import Conformance
from slayer.core.query import SlayerQuery
from slayer.core.syntax import parse_statement
from slayer.lang import CatalogDataset, CatalogMeasure, CatalogModel, convert_statement
from slayer.engine.population.stage_reading import stage_names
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

    def stage_columns(self, query: Dict[str, Any], *, stages: List[Dict[str, Any]]) -> List[str]:
        return list(stage_names(SlayerQuery.model_validate(query), among=(), datasets={}, data_source="ds").outputs)

    async def bare_data_source(self, name: str) -> Optional[str]:
        return None

    async def listed(self, dataset: CatalogDataset) -> CatalogDataset:
        return dataset

    async def unlisted(self, model: CatalogModel) -> List[str]:
        return []

    async def check_call(self, name: str, *, data_source: Optional[str]) -> None:
        return None

    async def granularities(self, data_source: str) -> List[str]:
        return []


async def _convert(text: str):
    return await convert_statement(parse_statement(text), resolver=_Catalog(), conformance=Conformance.SLAYER)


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
                                         resolver=_TwoSources(), conformance=Conformance.SLAYER)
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


class _Recording(_Catalog):
    """Records each ``stage_columns`` call's query and the stages it was handed."""

    def __init__(self) -> None:
        self.calls: List[tuple[Dict[str, Any], List[Dict[str, Any]]]] = []

    def stage_columns(self, query: Dict[str, Any], *, stages: List[Dict[str, Any]]) -> List[str]:
        self.calls.append((query, list(stages)))
        return super().stage_columns(query, stages=stages)


async def test_a_stage_over_an_earlier_stage_is_read_among_the_emitted_stages() -> None:
    """Both reads of a subquery's columns (alias settling, the emitted stage) receive the stage it reads."""
    catalog = _Recording()
    conversion = await convert_statement(parse_statement(
        "SELECT x.deptno, x.s FROM (SELECT y.deptno, sum(y.sal) AS s "
        "FROM (SELECT deptno, sal FROM m.emp LIMIT 2) y GROUP BY y.deptno) x"),
        resolver=catalog, conformance=Conformance.SLAYER)
    emitted = {q["name"] for q in conversion.queries if "name" in q}
    over = [(query, stages) for query, stages in catalog.calls if query["population"] in emitted]
    assert {"name" in query for query, _ in over} == {True, False}
    for query, stages in over:
        assert query["population"] in {s.get("name") for s in stages}


class _Chained(_Catalog):
    """``emp`` with metrics ``m0 = sal``, ``m1 = sal * 2`` and each later one the sum of the two before it."""

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:
        formulas = ["sal", "sal * 2", *(f"m{i - 1} + m{i - 2}" for i in range(2, CHAIN))]
        return EMP.model_copy(update={"measures": [CatalogMeasure(name=f"m{i}", expression=e)
                                                   for i, e in enumerate(formulas)]})


CHAIN = 16


async def test_shared_metric_dependencies_are_classified_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each metric's formula is parsed once per relation, not once per path that reads it."""
    parsed: List[str] = []
    real = lower_module.parse_expr
    monkeypatch.setattr(lower_module, "parse_expr", lambda text, *a, **k: (parsed.append(text), real(text, *a, **k))[1])
    await convert_statement(parse_statement("SELECT deptno FROM m.emp"), resolver=_Chained(),
                            conformance=Conformance.SLAYER)
    assert len([t for t in parsed if t.startswith("m") and "+" in t]) == CHAIN - 2
