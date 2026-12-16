"""Stored ``ARRAY_AGG(DISTINCT x)`` keeps collect's meaning: native datasets, saved queries and memories
(spec: models/stored-upgrade › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning).

orders (id, region, status): 1 N paid | 2 N paid | 3 NULL NULL | 4 S open
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.engine.query_engine import SlayerResponse
from slayer.memories.models import Memory
from slayer.storage.base import StorageBackend
from slayer.storage.migrations import CURRENT_VERSIONS
from tests import _granularity_rename_fixtures as gran
from tests._array_agg_fixtures import UPGRADE_ORDERS, multiset
from tests._dev1737_fixtures import seed_backend
from tests._engine_helpers import owned_query_engine
from tests._storage_upgrade_cli import raw, store_path, upgrade
from tests._stored_format_fixtures import recorded, upgrade_warning_names
from tests._stored_upgrade_fixtures import run

DS = "shop"
BACKENDS = ("yaml", "sqlite")
#: Versions stored before ``ARRAY_AGG`` took SQL's meaning.
MODEL_V, QUERY_V, MEMORY_V, DATASOURCE_V = 34, 23, 17, 5

#: collect(status): sorted, no NULL; ``[]`` for the NULL-region group.
COLLECT_ALL = ["open", "paid"]
COLLECT_BY_REGION = {"N": ["paid"], None: [], "S": ["open"]}

_FIELDS = [{"name": "id", "datatype": "Integer", "primary_key": True}, {"name": "region"}, {"name": "status"}]


def _orders(*, version: int = MODEL_V, **extra: Any) -> dict[str, Any]:
    """``orders`` stored standalone at ``version``."""
    return {"version": version, "name": "orders", "sql_table": "orders", "data_source": DS, "fields": _FIELDS,
            **extra}


def _status_q(*, version: int = MODEL_V, stage_version: int = QUERY_V) -> dict[str, Any]:
    """A saved query whose second stage measures ``ARRAY_AGG(DISTINCT status)`` over the first."""
    return {"version": version, "name": "status_q", "data_source": DS, "source_queries": [
        {"version": stage_version, "name": "by_status", "population": "orders",
         "dimensions": ["orders.status", "orders.region"]},
        {"version": stage_version, "population": "by_status",
         "metrics": [{"metric": "ARRAY_AGG(DISTINCT by_status.status)", "alias": "statuses"}]},
    ]}


def _memory(*, version: int = MEMORY_V, query_version: int = QUERY_V) -> dict[str, Any]:
    return {"version": version, "id": "m_statuses", "learning": "statuses", "entities": [],
            "query": {"version": query_version, "population": "orders",
                      "metrics": [{"metric": "ARRAY_AGG(DISTINCT orders.status)", "alias": "statuses"}]}}


def _store(tmp: Path, *, backend: str, datasets: list[dict[str, Any]],
           memories: list[dict[str, Any]] | None = None) -> StorageBackend:
    db = tmp / "seed.duckdb"
    seed_backend("duckdb", str(db), [UPGRADE_ORDERS])
    config = {"version": DATASOURCE_V, "name": DS, "type": "duckdb", "database": str(db)}
    return asyncio.run(gran.write_raw_store(backend=backend, base=str(tmp / "store"), datasources=[config],
                                            datasets=datasets, memories=memories or []))


def _only_value(resp: SlayerResponse) -> Any:
    assert len(resp.data) == 1, resp.data
    (value,) = resp.data[0].values()
    return value


def _by_region(resp: SlayerResponse) -> dict[Any, Any]:
    return {r["r"]: r["v"] for r in resp.data}


async def _metric(storage: StorageBackend, metric: str, *, grouped: bool = False) -> Any:
    query = {"population": "orders", "metrics": [{"metric": metric, "alias": "v"}],
             **({"dimensions": [{"field": "orders.region", "alias": "r"}]} if grouped else {})}
    resp = await run(storage, query)
    return _by_region(resp) if grouped else _only_value(resp)


async def _saved(storage: StorageBackend, name: str) -> Any:
    async with owned_query_engine(storage=storage) as engine:
        return _only_value(await engine.execute(name))


async def _memory_value(storage: StorageBackend, memory_id: str) -> Any:
    mem = await storage.get_memory(memory_id)
    assert mem.query is not None
    return _only_value(await run(storage, mem.query))


def _stored_text(tmp: Path, *, backend: str) -> str:
    return "\n".join(raw(backend=backend, base=str(tmp / "store")).values())


def _reopen(tmp: Path, *, backend: str) -> StorageBackend:
    return gran.reopen(backend=backend, base=str(tmp / "store"))


# --------------------------------------------------------------------------- #
# The rewrite of stored text
# --------------------------------------------------------------------------- #
#: (stored text, the text it loads as).
REWRITES = [
    pytest.param("array_agg(distinct status)", "collect(status)", id="lower"),
    pytest.param("ARRAY_AGG(DISTINCT status)", "collect(status)", id="upper"),
    pytest.param("Array_Agg(Distinct status)", "collect(status)", id="mixed-case"),
    pytest.param("length(array_agg(distinct status))", "length(collect(status))", id="nested"),
    pytest.param("length(ARRAY_AGG(DISTINCT coalesce(status, 'none'))) + 1",
                 "length(collect(coalesce(status, 'none'))) + 1", id="nested-argument"),
    pytest.param("contains(array_agg(distinct orders.status), 'paid')", "contains(collect(orders.status), 'paid')",
                 id="qualified"),
    pytest.param("ARRAY_AGG(/* legacy */ DISTINCT status)", "collect(status)", id="block-comment"),
    pytest.param("ARRAY_AGG( -- legacy\n DISTINCT status)", "collect(status)", id="line-comment"),
]
#: Stored text that is no ``ARRAY_AGG(DISTINCT x)``.
LEFT_ALONE = [
    pytest.param("array_agg(status)", id="plain"),
    pytest.param("count(DISTINCT status)", id="other-distinct"),
    pytest.param("max(status) || 'array_agg(distinct status)'", id="inside-a-string"),
]
OLD, NEW = "ARRAY_AGG(DISTINCT status)", "collect(status)"
#: A custom aggregation: SQL the database runs as written, never rewritten.
BAG = {"name": "bag", "expression": "ARRAY_AGG(DISTINCT {value})", "datatype": "Array"}


def _metric_texts(doc: dict[str, Any]) -> list[str]:
    return [m.text for m in SlayerDataset.model_validate(doc).metrics]


class TestRewrite:
    @pytest.mark.parametrize(("stored", "loaded"), REWRITES)
    def test_any_case_and_depth(self, stored: str, loaded: str) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        assert _metric_texts(_orders(metrics=[{"name": "x", "expression": stored}])) == [loaded]

    @pytest.mark.parametrize("stored", LEFT_ALONE)
    def test_other_text_is_left_alone(self, stored: str) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        assert _metric_texts(_orders(metrics=[{"name": "x", "expression": stored}])) == [stored]

    def test_dataset_field_filter_and_metric(self) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        model = SlayerDataset.model_validate(_orders(
            fields=[*_FIELDS, {"name": "status_list", "expression": OLD}],
            metrics=[{"name": "statuses", "expression": OLD}], filters=[f"length({OLD}) > 0"]))
        assert [f.expression for f in model.fields if f.name == "status_list"] == [NEW]
        assert [m.expression for m in model.metrics] == [NEW]
        assert model.filters == [f"length({NEW}) > 0"]

    def test_every_stage_of_a_saved_query(self) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        doc = _status_q()
        doc["source_queries"][0]["filters"] = ["contains(array_agg(distinct orders.status), 'paid')"]
        first, second = query_stages(SlayerDataset.model_validate(doc).source_queries)
        assert first.filters == ["contains(collect(orders.status), 'paid')"]
        assert [m.metric for m in second.metrics or []] == ["collect(by_status.status)"]

    def test_a_saved_query(self) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        query = SlayerQuery.model_validate({"version": QUERY_V, "name": "q", "population": "orders",
                                            "metrics": [{"metric": "array_agg(distinct orders.status)"}],
                                            "filters": ["length(ARRAY_AGG(DISTINCT orders.status)) > 1"]})
        assert [m.metric for m in query.metrics or []] == ["collect(orders.status)"]
        assert query.filters == ["length(collect(orders.status)) > 1"]

    def test_a_memory_query(self) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        mem = Memory.model_validate(_memory())
        assert mem.query is not None
        assert [m.metric for m in mem.query.metrics or []] == ["collect(orders.status)"]

    def test_a_custom_aggregation_formula_is_left_alone(self) -> None:
        model = SlayerDataset.model_validate(_orders(aggregations=[BAG]))
        assert [a.expression for a in model.aggregations] == [BAG["expression"]]

    def test_current_versions_are_left_alone(self) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        doc = _orders(version=CURRENT_VERSIONS["SlayerModel"], metrics=[{"name": "x", "expression": OLD}])
        assert _metric_texts(doc) == [OLD]
        query = SlayerQuery.model_validate({"version": CURRENT_VERSIONS["SlayerQuery"], "population": "orders",
                                            "metrics": [OLD]})
        assert [m.metric for m in query.metrics or []] == [OLD]
        mem = Memory.model_validate(_memory(version=CURRENT_VERSIONS["Memory"],
                                            query_version=CURRENT_VERSIONS["SlayerQuery"]))
        assert mem.query is not None
        assert [m.metric for m in mem.query.metrics or []] == ["ARRAY_AGG(DISTINCT orders.status)"]

    def test_fresh_input_is_left_alone(self) -> None:
        """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
        doc = {k: v for k, v in _orders(metrics=[{"name": "x", "expression": OLD}]).items() if k != "version"}
        assert _metric_texts(doc) == [OLD]
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [OLD], "filters": [f"length({OLD}) > 1"]})
        assert [m.metric for m in query.metrics or []] == [OLD]
        assert query.filters == [f"length({OLD}) > 1"]
        mem = Memory.model_validate({k: v for k, v in _memory().items() if k != "version"}
                                    | {"query": {"population": "orders", "metrics": [OLD]}})
        assert mem.query is not None
        assert [m.metric for m in mem.query.metrics or []] == [OLD]


# --------------------------------------------------------------------------- #
# Stores
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
def test_a_stored_dataset_metric_keeps_its_value(tmp_path: Path, backend: str) -> None:
    """Spec: A stored dataset metric keeps its value."""
    storage = _store(tmp_path, backend=backend,
                     datasets=[_orders(metrics=[{"name": "statuses", "expression": "array_agg(distinct status)"}])])
    with recorded() as record:
        assert asyncio.run(_metric(storage, "orders.statuses")) == COLLECT_ALL
    assert "orders" in upgrade_warning_names(record)
    assert asyncio.run(_metric(storage, "orders.statuses", grouped=True)) == COLLECT_BY_REGION
    assert upgrade(store_path(storage)).code == 0
    fresh = _reopen(tmp_path, backend=backend)
    with recorded() as record:
        assert asyncio.run(_metric(fresh, "orders.statuses")) == COLLECT_ALL
    assert upgrade_warning_names(record) == []
    assert asyncio.run(_metric(fresh, "orders.statuses", grouped=True)) == COLLECT_BY_REGION
    stored = _stored_text(tmp_path, backend=backend)
    assert "collect(status)" in stored
    assert "array_agg" not in stored.casefold()


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_custom_aggregation_keeps_its_value_and_text(tmp_path: Path, backend: str) -> None:
    storage = _store(tmp_path, backend=backend, datasets=[_orders(aggregations=[BAG])])
    sql_value = ["open", "paid", None]
    assert multiset(asyncio.run(_metric(storage, "bag(orders.status)"))) == sql_value
    assert upgrade(store_path(storage)).code == 0
    fresh = _reopen(tmp_path, backend=backend)
    assert multiset(asyncio.run(_metric(fresh, "bag(orders.status)"))) == sql_value
    stored = _stored_text(tmp_path, backend=backend)
    assert BAG["expression"] in stored
    assert "collect" not in stored


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_nested_stage_and_a_memory_keep_their_values(tmp_path: Path, backend: str) -> None:
    """Spec: A nested stage and a memory keep their values."""
    storage = _store(tmp_path, backend=backend, datasets=[_orders(), _status_q()], memories=[_memory()])
    with recorded() as record:
        assert asyncio.run(_saved(storage, "status_q")) == COLLECT_ALL
        assert asyncio.run(_memory_value(storage, "m_statuses")) == COLLECT_ALL
    assert {"status_q", "m_statuses"} <= set(upgrade_warning_names(record))
    assert upgrade(store_path(storage)).code == 0
    fresh = _reopen(tmp_path, backend=backend)
    with recorded() as record:
        assert asyncio.run(_saved(fresh, "status_q")) == COLLECT_ALL
        assert asyncio.run(_memory_value(fresh, "m_statuses")) == COLLECT_ALL
    assert upgrade_warning_names(record) == []
    stored = _stored_text(tmp_path, backend=backend)
    assert "collect(by_status.status)" in stored
    assert "collect(orders.status)" in stored
    assert "array_agg" not in stored.casefold()


@pytest.mark.parametrize("backend", BACKENDS)
def test_an_unchanged_resave_after_the_upgrade_is_byte_identical(tmp_path: Path, backend: str) -> None:
    """Spec: A quiet, byte-stable upgraded store."""
    storage = _store(tmp_path, backend=backend, datasets=[
        _orders(metrics=[{"name": "statuses", "expression": "ARRAY_AGG(DISTINCT status)"}]), _status_q()],
        memories=[_memory()])
    assert upgrade(store_path(storage)).code == 0
    assert "array_agg" not in _stored_text(tmp_path, backend=backend).casefold()
    before = raw(backend=backend, base=str(tmp_path / "store"))
    fresh = _reopen(tmp_path, backend=backend)

    async def resave() -> None:
        datasets, failures = await fresh.load_datasets(data_source=DS)
        assert failures == []
        for dataset in datasets:
            await fresh.save_dataset(dataset)

    with recorded() as record:
        asyncio.run(resave())
    assert upgrade_warning_names(record) == []
    assert raw(backend=backend, base=str(tmp_path / "store")) == before
