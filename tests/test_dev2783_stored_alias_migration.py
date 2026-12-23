"""Stored content keeps its meaning: an alias equal to its reference's parts joined by ``_`` stored before it named a
column reads as the unaliased reference.

Spec: ``queries/computed-dimensions`` › A named computed dimension keys by its name (Stored content keeps its meaning).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.memories.models import Memory
from slayer.storage.engine_view import EngineStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1739_fixtures import make_exec_engine
from tests._stored_format_fixtures import hand_edit_stage, messages, recorded

ORDERS_ID = {"field": "orders.id", "alias": "orders_id"}
ORDER_IDS = [1, 2, 3, 4, 5, 6, 7]
#: SlayerQuery version stored with each SlayerModel version: 36/25 before this change, 32/20 before derived names.
QUERY_AT = {36: 25, 32: 20}


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_engine(request):
    async for engine in make_exec_engine(request):
        yield engine


def _stage(version: int | None) -> dict[str, Any]:
    return {**({} if version is None else {"version": version}),
            "name": "s", "population": "orders", "dimensions": [ORDERS_ID]}


def _outer(version: int | None) -> dict[str, Any]:
    return {**({} if version is None else {"version": version}), "population": "s", "dimensions": ["s.id"]}


def _single(version: int | None) -> dict[str, Any]:
    return {**({} if version is None else {"version": version}), "population": "orders", "dimensions": [ORDERS_ID]}


def _base_dir(engine: SlayerQueryEngine) -> Path:
    assert isinstance(engine.storage, EngineStorage)
    inner = engine.storage.inner
    assert isinstance(inner, YAMLStorage)
    return Path(inner.base_dir)


def _stored_text(engine: SlayerQueryEngine) -> str:
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(_base_dir(engine).rglob("*.yaml")))


def _ids(resp: Any, key: str) -> list[int]:
    assert resp.columns == [key]
    assert not resp.warnings
    return sorted(r[key] for r in resp.data)


class TestASavedQuery:
    async def test_runs_keyed_as_before(self, exec_engine: SlayerQueryEngine) -> None:
        with recorded() as record:
            resp = await exec_engine.execute([_stage(25), _outer(25)])
        assert messages(record) == []
        assert _ids(resp, "s.id") == ORDER_IDS

    async def test_a_single_stage_keys_by_the_reference(self, exec_engine: SlayerQueryEngine) -> None:
        assert _ids(await exec_engine.execute(_single(25)), "orders.id") == ORDER_IDS

    def test_dumps_without_the_alias(self) -> None:
        with recorded() as record:
            query = SlayerQuery.model_validate(_stage(25))
        assert messages(record) == []
        assert query.model_dump(mode="json", exclude_none=True)["dimensions"] == ["orders.id"]


class TestAQueryBackedDataset:
    @pytest.mark.parametrize("version", sorted(QUERY_AT))
    async def test_loads_runs_and_saves_without_the_alias(self, exec_engine: SlayerQueryEngine, version: int) -> None:
        stages = [_stage(QUERY_AT[version]), _outer(QUERY_AT[version])]
        with recorded() as record:
            dataset = SlayerDataset.model_validate(
                {"version": version, "name": "qb", "data_source": "test", "source_queries": stages})
        assert messages(record) == []
        assert dataset.model_dump(mode="json", exclude_none=True)["source_queries"][0]["dimensions"] == ["orders.id"]
        await exec_engine.storage.save_dataset(dataset)
        assert "orders_id" not in _stored_text(exec_engine)
        assert _ids(await exec_engine.execute({"population": "qb", "dimensions": ["qb.id"]}), "qb.id") == ORDER_IDS


class TestARespelledField:
    def test_a_no_op_alias_stays_one(self) -> None:
        # ``sum_amount_1_2`` is s1's old derived name; the derived-names step respells it ``amount_1_sum_2``.
        s1 = {"version": 20, "name": "s1", "population": "orders", "dimensions": ["orders.region"],
              "metrics": ["sum(orders.amount - 1) * 2"]}
        s2 = {"version": 20, "name": "s2", "population": "s1",
              "dimensions": ["s1.region", {"field": "s1.sum_amount_1_2", "alias": "s1_sum_amount_1_2"}]}
        with recorded() as record:
            dataset = SlayerDataset.model_validate(
                {"version": 32, "name": "qb", "data_source": "test", "source_queries": [s1, s2]})
        assert messages(record) == []
        dims = dataset.model_dump(mode="json", exclude_none=True)["source_queries"][1]["dimensions"]
        assert dims == ["s1.region", "s1.amount_1_sum_2"]


class TestAMemorysQuery:
    @pytest.mark.parametrize("query_version", [25, None], ids=["versioned", "versionless"])
    async def test_loads_and_runs_without_the_alias(self, exec_engine: SlayerQueryEngine,
                                                    query_version: int | None) -> None:
        with recorded() as record:
            memory = Memory.model_validate(
                {"version": 19, "id": "m1", "learning": "ids", "query": _single(query_version)})
        assert messages(record) == []
        assert memory.query is not None
        assert memory.query.model_dump(mode="json", exclude_none=True)["dimensions"] == ["orders.id"]
        assert _ids(await exec_engine.execute(memory.query), "orders.id") == ORDER_IDS


class TestAnOssieDocumentsSourceQueries:
    async def test_loads_runs_and_saves_without_the_alias(self, exec_engine: SlayerQueryEngine) -> None:
        await exec_engine.save_dataset(SlayerDataset.model_validate({
            "name": "qb", "data_source": "test",
            "source_queries": [{**_stage(None), "dimensions": ["orders.id"]}, _outer(None)]}))
        datasource = await exec_engine.storage.get_datasource("test")
        assert datasource is not None
        hand_edit_stage(str(_base_dir(exec_engine)), "qb", {"version": 25, "dimensions": [ORDERS_ID]},
                        reader=str(datasource.type))
        assert "orders_id" in _stored_text(exec_engine)
        with recorded() as record:
            dataset = await exec_engine.storage.get_dataset("qb")
        assert messages(record) == []
        assert dataset is not None
        assert _ids(await exec_engine.execute({"population": "qb", "dimensions": ["qb.id"]}), "qb.id") == ORDER_IDS
        await exec_engine.storage.save_dataset(dataset)
        assert "orders_id" not in _stored_text(exec_engine)

    async def test_a_fresh_round_trip_keeps_the_alias(self, exec_engine: SlayerQueryEngine) -> None:
        await exec_engine.save_dataset(SlayerDataset.model_validate(
            {"name": "qb", "data_source": "test", "source_queries": [_stage(None), {
                **_outer(None), "dimensions": ["s.orders_id"]}]}))
        dataset = await exec_engine.storage.get_dataset("qb")
        assert dataset is not None
        stage = (dataset.source_queries or [])[0]
        assert isinstance(stage, SlayerQuery)
        assert [d.alias for d in stage.dimensions or []] == ["orders_id"]
        resp = await exec_engine.execute({"population": "qb", "dimensions": ["qb.orders_id"]})
        assert _ids(resp, "qb.orders_id") == ORDER_IDS


JOINED = {"dataset": "orders", "alias": "o",
          "joins": [{"type": "left", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}
O_ID = {"field": "o.id", "alias": "o_id"}


def _over_joined(dimension: Any) -> dict[str, Any]:
    return {"version": 25, "population": JOINED, "dimensions": [dimension], "metrics": ["count(*)"]}


class TestAStoredAliasUnderAJoinedPopulation:
    @pytest.mark.parametrize(("dimension", "key"), [(O_ID, "o_id"), ("o.id", "o.id")], ids=["aliased", "unaliased"])
    async def test_loads_and_runs_keyed_as_before(self, exec_engine: SlayerQueryEngine, dimension: Any,
                                                  key: str) -> None:
        with recorded() as record:
            resp = await exec_engine.execute(_over_joined(dimension))
        assert messages(record) == []
        assert not resp.warnings
        assert resp.columns == [key, "_count"]
        assert sorted(r[key] for r in resp.data) == ORDER_IDS

    def test_dumps_with_the_alias(self) -> None:
        query = SlayerQuery.model_validate(_over_joined(O_ID))
        assert query.model_dump(mode="json", exclude_none=True)["dimensions"] == [O_ID]


class TestFreshInput:
    def test_a_versionless_query_keeps_the_alias(self) -> None:
        query = SlayerQuery.model_validate(_stage(None))
        assert query.model_dump(mode="json", exclude_none=True)["dimensions"] == [ORDERS_ID]

    def test_a_versionless_dataset_keeps_the_alias(self) -> None:
        dataset = SlayerDataset.model_validate(
            {"name": "qb", "data_source": "test", "source_queries": [_stage(None), _outer(None)]})
        assert dataset.model_dump(mode="json", exclude_none=True)["source_queries"][0]["dimensions"] == [ORDERS_ID]
