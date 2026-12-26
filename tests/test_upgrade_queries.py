"""``upgrade_queries`` upgrades stored queries a host keeps outside a store, as a memory's load does.

Spec: models/stored-upgrade › Queries SLayer does not store upgrade through a public entry point.
"""

from __future__ import annotations

import logging
import warnings
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import DatasourceNotFoundError, StoredDocumentLoadError
from slayer.core.warnings import SlayerExtensionFieldInlinedWarning, SlayerStoredUpgradeNeededWarning
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend, _memory_in_datasource, without_none
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.upgrade import UpgradedQueries, upgrade_queries, upgrade_store
from tests import _upgrade_queries_fixtures as uq
from tests._engine_helpers import owned_query_engine
from tests._stored_upgrade_fixtures import BACKENDS, run

CURRENT = CURRENT_VERSIONS["SlayerQuery"]

CHART = {"version": 6, "source_model": "orders", "measures": ["amount:sum"], "dimensions": ["status"],
         "filters": ["created_at <= '2024-12-31'"]}
PLAIN = {"version": 6, "source_model": "orders", "measures": ["amount:sum"]}
REGION = {"version": 6, "source_model": "orders", "measures": ["amount:sum"], "dimensions": ["customers.region"]}
EXTENDED = {"version": 6, "source_model": {"source_name": "orders", "columns": [
    {"name": "tier_label", "sql": "upper(tier)", "type": "TEXT"}]}, "dimensions": ["tier_label"]}
RATIO = {"version": 6, "source_model": "orders", "measures": [{"formula": "sum(amount) / count(customers.*)"}]}
BUCKETED = {"version": 6, "source_model": "orders", "measures": ["amount:sum"],
            "time_dimensions": [{"dimension": "created_at", "granularity": "left"}],
            "filters": ["created_at:mid_month >= '2025-02-01'"]}
S1 = {"version": 6, "name": "s1", "source_model": "orders", "dimensions": ["status"],
      "measures": [{"formula": "sum(amount)", "name": "rev"}]}
S2 = {"version": 6, "source_model": "s1", "measures": ["rev:sum"], "filters": ["rev > 25"]}


def query_of(result: UpgradedQueries, key: str) -> dict[str, Any]:
    value = result.queries[key]
    assert isinstance(value, dict)
    return value


def stages_of(result: UpgradedQueries, key: str) -> list[dict[str, Any]]:
    value = result.queries[key]
    assert isinstance(value, list)
    return value


async def _store(tmp_path: Path, **kwargs: Any) -> StorageBackend:
    return await uq.shop_store(str(tmp_path), **kwargs)


async def _upgraded(storage: StorageBackend, queries: dict[str, Any], *,
                    data_source: str | None = None) -> UpgradedQueries:
    return await upgrade_queries(queries=queries, storage=storage, data_source=data_source)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_1x_query_upgrades_with_its_stored_meaning(tmp_path: Path, backend: str) -> None:
    storage = await _store(tmp_path, backend=backend)
    before = uq.stored_documents(backend=backend, base=str(tmp_path))
    result = await _upgraded(storage, {"chart-1": CHART})
    assert uq.stored_documents(backend=backend, base=str(tmp_path)) == before
    assert result.refused == []
    query = query_of(result, "chart-1")
    assert query["population"] == "orders"
    assert query["metrics"] == ["sum(orders.amount)"]
    assert query["dimensions"] == ["orders.status"]
    assert query["filters"] == ["orders.created_at < '2025-01-01'"]
    assert query["version"] == CURRENT
    rows = (await run(storage, query)).data
    assert [list(r.values()) for r in rows] == [["paid", 10.0]]  # order 1, at 10:00 on 2024-12-31


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("query", [CHART, EXTENDED, RATIO, BUCKETED], ids=["chart", "extended", "ratio", "bucketed"])
async def test_the_result_equals_a_memorys_load(tmp_path: Path, backend: str, query: dict[str, Any]) -> None:
    storage = await _store(tmp_path, backend=backend, memories=[uq.memory_doc(memory_id="q", query=query)])
    with uq.quiet():
        memory = await storage.get_memory("q")
        result = await _upgraded(storage, {"q": query})
    assert memory.query is not None
    assert result.queries == {"q": without_none(memory.query.model_dump(mode="json"))}


async def test_a_stored_extension_field_is_inlined(tmp_path: Path) -> None:
    storage = await _store(tmp_path)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = await _upgraded(storage, {"ext-1": EXTENDED})
    query = query_of(result, "ext-1")
    assert query["dimensions"] == [{"field": "upper(orders.tier)", "alias": "tier_label"}]
    assert not any("columns" in e or "fields" in e for e in query.get("extensions") or [])
    inlined = [str(w.message) for w in caught if isinstance(w.message, SlayerExtensionFieldInlinedWarning)]
    assert inlined
    assert all("ext-1" in m for m in inlined), inlined
    rows = (await run(storage, query)).data
    assert sorted(r["tier_label"] for r in rows) == ["BASIC", "GOLD"]


async def test_an_unaliased_entry_keeps_its_old_column_name(tmp_path: Path) -> None:
    result = await _upgraded(await _store(tmp_path), {"ratio": RATIO})
    assert query_of(result, "ratio")["metrics"] == [
        {"metric": "sum(orders.amount) / count(customers.*)", "alias": "amount_sum_customers_count"}]


async def test_one_unconvertible_query_is_refused_alone(tmp_path: Path) -> None:
    storage = await _store(tmp_path, datasets=[uq.orders_doc(parallel=True), uq.customers_doc()],
                           memories=[uq.memory_doc(memory_id="region", query=REGION)])
    with pytest.raises(StoredDocumentLoadError) as failed:
        await storage.get_memory("region")
    result = await _upgraded(storage, {"plain": PLAIN, "region": REGION, "chart": CHART})
    assert sorted(result.queries) == ["chart", "plain"]
    [refusal] = result.refused
    assert refusal.name == "region"
    assert refusal.reason == failed.value.cause_text


UNCONVERTIBLE = {
    "inline-dataset": {"version": 6, "source_model": {"name": "adhoc", "sql_table": "orders", "data_source": uq.DS,
                                                      "columns": [{"name": "amount", "type": "DOUBLE"}]},
                       "measures": ["amount:sum"]},
    "invalid": {**PLAIN, "wibble": 1},
}


@pytest.mark.parametrize("case", sorted(UNCONVERTIBLE))
async def test_each_failing_query_is_refused_with_its_memorys_reason(tmp_path: Path, case: str) -> None:
    storage = await _store(tmp_path, memories=[uq.memory_doc(memory_id=case, query=UNCONVERTIBLE[case])])
    with pytest.raises(StoredDocumentLoadError) as failed:
        await storage.get_memory(case)
    result = await _upgraded(storage, {"plain": PLAIN, case: UNCONVERTIBLE[case], "chart": CHART})
    assert sorted(result.queries) == ["chart", "plain"]
    assert [(r.name, r.reason) for r in result.refused] == [(case, failed.value.cause_text)]


async def test_an_untypable_date_only_comparison_is_logged_naming_the_id(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    untypable = {**PLAIN, "filters": ["upper(status) <= '2024-12-31'"]}
    with caplog.at_level(logging.WARNING):
        result = await _upgraded(await _store(tmp_path), {"chart-7": untypable})
    assert query_of(result, "chart-7")["filters"] == ["upper(orders.status) <= '2024-12-31'"]
    assert any("'chart-7'" in r.getMessage() and "could not be typed" in r.getMessage() for r in caplog.records)


async def test_a_stored_broadcast_setting_is_dropped(tmp_path: Path) -> None:
    result = await _upgraded(await _store(tmp_path), {"q": {**REGION, "to_many_handling": "broadcast"}})
    assert result.refused == []
    assert "to_many_handling" not in query_of(result, "q")


async def test_a_version_less_query_is_read_as_version_1(tmp_path: Path) -> None:
    unversioned = {k: v for k, v in CHART.items() if k != "version"}
    result = await _upgraded(await _store(tmp_path), {"none": unversioned, "one": {**unversioned, "version": 1}})
    assert query_of(result, "none") == query_of(result, "one")
    assert query_of(result, "none")["filters"] == ["orders.created_at < '2025-01-01'"]
    assert query_of(result, "none")["version"] == CURRENT


async def test_a_result_upgrades_to_itself(tmp_path: Path) -> None:
    storage = await _store(tmp_path)
    first = await _upgraded(storage, {"chart": CHART, "ext": EXTENDED, "ratio": RATIO, "bucketed": BUCKETED,
                                      "stages": [S1, S2]})
    assert first.refused == []
    again = await _upgraded(storage, first.queries)
    assert again.refused == []
    assert again.queries == first.queries


async def test_a_store_that_refuses_writes(tmp_path: Path) -> None:
    snapshot = await uq.snapshot_of(await _store(tmp_path))
    result = await _upgraded(snapshot, {"chart": CHART, "ext": EXTENDED, "stages": [S1, S2]})
    assert result.refused == []
    assert sorted(result.queries) == ["chart", "ext", "stages"]
    assert snapshot.writes == []


async def test_an_inaccessible_dataset_reads_as_missing(tmp_path: Path) -> None:
    storage = await _store(tmp_path, datasets=[uq.orders_doc(), uq.customers_doc(access_tags=["hr"])])
    view = AccessFilteredStorage(storage, tags=set(), bypass=False)
    result = await _upgraded(view, {"region": REGION, "plain": PLAIN})
    assert query_of(result, "plain")["metrics"] == ["sum(orders.amount)"]
    [refusal] = result.refused
    assert refusal.name == "region"
    assert "customers" in refusal.reason


@pytest.mark.parametrize("hidden", [False, True], ids=["no-datasets", "all-hidden"])
async def test_an_explicit_datasource_without_datasets_raises(tmp_path: Path, hidden: bool) -> None:
    db_path = str(tmp_path / "live.db")
    uq.seed(db_path)
    datasets = [uq.orders_doc(), uq.customers_doc()]
    if hidden:
        datasets.append(uq.customers_doc(name="clients", data_source=uq.DS2, access_tags=["hr"]))
    storage: StorageBackend = await _store(
        tmp_path, datasets=datasets,
        datasources=[uq.datasource_doc(db_path=db_path), uq.datasource_doc(db_path=db_path, name=uq.DS2,
                                                                            granularities=())])
    if hidden:
        storage = AccessFilteredStorage(storage, tags=set(), bypass=False)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(DatasourceNotFoundError) as raised:
            await _upgraded(storage, {"plain": PLAIN, "ext": EXTENDED}, data_source=uq.DS2)
    assert not any(isinstance(w.message, SlayerExtensionFieldInlinedWarning) for w in caught)  # raised before upgrading
    assert raised.value.data_source == uq.DS2
    assert uq.DS2 in str(raised.value)


@pytest.mark.parametrize("filtered", [False, True], ids=["store", "access-filtered"])
async def test_the_call_is_quiet(tmp_path: Path, filtered: bool) -> None:
    storage = await _store(tmp_path)
    if filtered:  # its first read loads the stored datasets, the datasource check included
        storage = AccessFilteredStorage(storage, tags=set(), bypass=False)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = await _upgraded(storage, {"chart": CHART, "region": REGION, "stages": [S1, S2]},
                                 data_source=uq.DS if filtered else None)
    assert result.refused == []
    loud = [w for w in caught if issubclass(w.category, (FutureWarning, SlayerStoredUpgradeNeededWarning))]
    assert loud == [], [str(w.message) for w in loud]


async def test_datasource_granularities_apply(tmp_path: Path) -> None:
    query = query_of(await _upgraded(await _store(tmp_path), {"bucketed": BUCKETED}), "bucketed")
    assert query["time_dimensions"] == [{"field": "orders.created_at", "granularity": "left_granularity"}]
    assert query["filters"] == ["date_trunc('mid_month', orders.created_at) >= '2025-02-01'"]


@pytest.mark.parametrize(("version", "expected"), [
    (10, "date_trunc('mid_month', orders.created_at) >= '2025-02-01'"),
    (11, "mid_month(orders.created_at) >= '2025-02-01'"),
])
async def test_custom_bucket_calls_are_rewritten_below_version_11(tmp_path: Path, version: int, expected: str) -> None:
    stage = {"version": version, "source_model": "orders", "measures": [{"formula": "sum(amount)", "name": "s"}],
             "filters": ["mid_month(created_at) >= '2025-02-01'"]}
    query = query_of(await _upgraded(await _store(tmp_path), {"q": stage}), "q")
    assert query["filters"] == [expected]


async def test_stages_of_one_list_at_different_versions(tmp_path: Path) -> None:
    latest = uq.current({"population": "orders", "metrics": ["count(orders.*)"]})
    result = await _upgraded(await _store(tmp_path), {"stages": [S1, latest]})
    first, second = stages_of(result, "stages")
    assert first["metrics"] == [{"metric": "sum(orders.amount)", "alias": "rev"}]
    assert first["version"] == CURRENT
    assert second == latest


async def test_a_later_stage_reads_an_earlier_stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _store(tmp_path)
    looked_up: list[str] = []
    get_dataset, load_raw = storage.get_dataset, storage._load_raw_dataset_dict

    async def spied_get(name: str, data_source: str | None = None) -> Any:
        looked_up.append(name)
        return await get_dataset(name, data_source=data_source)

    async def spied_raw(*, name: str, data_source: str) -> Any:
        looked_up.append(name)
        return await load_raw(name=name, data_source=data_source)

    monkeypatch.setattr(storage, "get_dataset", spied_get)
    monkeypatch.setattr(storage, "_load_raw_dataset_dict", spied_raw)
    result = await _upgraded(storage, {"stages": [S1, S2]})
    _, second = stages_of(result, "stages")
    assert second["population"] == "s1"
    assert second["metrics"] == ["sum(s1.rev)"]
    assert second["filters"] == ["s1.rev > 25"]
    assert "s1" not in looked_up
    rows = (await run_stages(storage, stages_of(result, "stages"))).data
    assert [list(r.values()) for r in rows] == [[40.0]]  # paid's 40; open's 20 is filtered out


async def run_stages(storage: StorageBackend, stages: list[dict[str, Any]]) -> Any:
    async with owned_query_engine(storage=storage) as engine:
        return await engine.execute([*stages])


async def test_without_a_datasource_name_each_query_reads_its_populations_datasource(tmp_path: Path) -> None:
    db_path = str(tmp_path / "live.db")
    uq.seed(db_path)
    storage = await _store(
        tmp_path, datasets=[uq.orders_doc(joined=False), uq.customers_doc(data_source=uq.DS2)],
        datasources=[uq.datasource_doc(db_path=db_path), uq.datasource_doc(db_path=db_path, name=uq.DS2,
                                                                            granularities=())])
    customers = {"version": 6, "source_model": "customers", "measures": ["*:count"], "dimensions": ["region"]}
    result = await _upgraded(storage, {"orders": PLAIN, "customers": customers})
    assert result.refused == []
    assert query_of(result, "orders")["metrics"] == ["sum(orders.amount)"]
    assert query_of(result, "customers")["metrics"] == ["count(customers.*)"]
    assert query_of(result, "customers")["dimensions"] == ["customers.region"]


async def test_without_a_datasource_name_an_unknown_population_is_refused(tmp_path: Path) -> None:
    unknown = {"version": 6, "source_model": "ordrs", "measures": ["amount:sum"]}
    result = await _upgraded(await _store(tmp_path), {"unknown": unknown, "plain": PLAIN})
    assert sorted(result.queries) == ["plain"]
    [refusal] = result.refused
    assert refusal.name == "unknown"
    assert "ordrs" in refusal.reason


LEFT_BUCKETED = {"version": 6, "source_model": "orders", "measures": ["amount:sum"],
                 "time_dimensions": [{"dimension": "created_at", "granularity": "left"}]}


async def _shared_orders_store(tmp_path: Path, *, backend: str, priority: Sequence[str] = (uq.DS, uq.DS2),
                               entities: Sequence[str] = ()) -> StorageBackend:
    """``orders`` in ``shop`` (defining ``left``) and ``shop2`` under ``priority``; memory ``q`` holds
    ``LEFT_BUCKETED`` with ``entities``."""
    db_path = str(tmp_path / "live.db")
    uq.seed(db_path)
    storage = await _store(
        tmp_path, backend=backend,
        datasets=[uq.orders_doc(joined=False), uq.orders_doc(joined=False, data_source=uq.DS2)],
        datasources=[uq.datasource_doc(db_path=db_path, granularities=("left",)),
                     uq.datasource_doc(db_path=db_path, name=uq.DS2, granularities=())],
        memories=[{**uq.memory_doc(memory_id="q", query=LEFT_BUCKETED), "entities": list(entities)}])
    await storage.set_datasource_priority(list(priority))
    return storage


async def test_without_a_datasource_name_or_priority_a_shared_population_is_refused(tmp_path: Path) -> None:
    storage = await _shared_orders_store(tmp_path, backend="yaml", priority=())
    result = await _upgraded(storage, {"q": LEFT_BUCKETED})
    assert result.queries == {}
    [reason] = [r.reason for r in result.refused if r.name == "q"]
    assert uq.DS in reason
    assert uq.DS2 in reason


async def test_a_shared_population_in_another_case_reads_its_datasources_renames(tmp_path: Path) -> None:
    storage = await _shared_orders_store(tmp_path, backend="yaml")
    result = await _upgraded(storage, {"q": {**LEFT_BUCKETED, "source_model": "ORDERS"}})
    assert result.refused == []
    assert [t["granularity"] for t in query_of(result, "q")["time_dimensions"]] == ["left_granularity"]


async def test_a_field_level_entity_pins_a_shared_populations_datasource(tmp_path: Path) -> None:
    storage = await _shared_orders_store(tmp_path, backend="yaml", priority=(uq.DS2, uq.DS),
                                         entities=[f"{uq.DS}.orders.amount"])
    with uq.quiet():
        memory = await storage.get_memory("q")
    assert memory.query is not None
    assert [t.granularity for t in memory.query.time_dimensions or []] == ["left_granularity"]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_without_a_datasource_name_the_priority_picks_a_shared_populations_renames(
    tmp_path: Path, backend: str,
) -> None:
    storage = await _shared_orders_store(tmp_path, backend=backend)
    expected = [{"field": "orders.created_at", "granularity": "left_granularity"}]
    with uq.quiet():
        memory = await storage.get_memory("q")
        result = await _upgraded(storage, {"q": LEFT_BUCKETED})
    assert result.refused == []
    assert query_of(result, "q")["time_dimensions"] == expected
    assert memory.query is not None
    assert without_none(memory.query.model_dump(mode="json"))["time_dimensions"] == expected


@pytest.mark.parametrize(("data_source", "in_scope"), [(uq.DS, True), (uq.DS2, False)])
async def test_a_scoped_store_upgrade_reads_a_shared_population_by_the_priority(
    tmp_path: Path, data_source: str, in_scope: bool,
) -> None:
    storage = await _shared_orders_store(tmp_path, backend="yaml")
    report = await upgrade_store(storage, data_source=data_source, dry_run=True)
    assert any(o.kind == "memory" and o.name == "q" for o in report.outcomes) is in_scope


@pytest.mark.parametrize("data_source", [None, uq.DS], ids=["unnamed", "named"])
async def test_names_in_another_case_reach_their_dataset_and_stage(tmp_path: Path, data_source: str | None) -> None:
    upper = uq.current({"population": "ORDERS", "metrics": ["count(*)"]})
    stages = [uq.current({"name": "s1", "population": "orders",
                          "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}]}),
              uq.current({"population": "S1", "metrics": ["sum(S1.rev)"]})]
    result = await _upgraded(await _store(tmp_path), {"upper": upper, "stages": stages}, data_source=data_source)
    assert result.refused == []
    assert sorted(result.queries) == ["stages", "upper"]


async def test_a_stage_reading_a_later_stage_is_refused(tmp_path: Path) -> None:
    stages = [uq.current({"name": "s1", "population": "s2", "metrics": ["count(*)"]}),
              uq.current({"name": "s2", "population": "orders", "metrics": ["count(*)"]})]
    result = await _upgraded(await _store(tmp_path), {"forward": stages})
    [refusal] = result.refused
    assert refusal.name == "forward"
    assert "s2" in refusal.reason


@pytest.mark.parametrize(("data_source", "selected"), [(uq.DS, False), (uq.DS2, True)])
def test_several_entity_pins_leave_a_shared_population_to_the_priority(data_source: str, selected: bool) -> None:
    memory = {"entities": [f"{uq.DS}.orders", f"{uq.DS2}.orders.amount"], "query": LEFT_BUCKETED}
    identities = [(uq.DS, "orders"), (uq.DS2, "orders")]
    assert _memory_in_datasource(memory, data_source=data_source, identities=identities,
                                 priority=[uq.DS2, uq.DS]) is selected


@pytest.mark.parametrize("data_source", [None, uq.DS], ids=["unnamed", "named"])
async def test_a_current_query_on_an_unknown_population_is_refused(tmp_path: Path, data_source: str | None) -> None:
    unknown = uq.current({"population": "ordrs", "metrics": ["count(ordrs.*)"]})
    result = await _upgraded(await _store(tmp_path), {"unknown": unknown, "plain": PLAIN}, data_source=data_source)
    assert sorted(result.queries) == ["plain"]
    [refusal] = result.refused
    assert refusal.name == "unknown"
    assert "ordrs" in refusal.reason


async def test_a_datasource_name_reads_only_that_datasource(tmp_path: Path) -> None:
    db_path = str(tmp_path / "live.db")
    uq.seed(db_path)
    storage = await _store(
        tmp_path, datasets=[uq.orders_doc(), uq.customers_doc(), uq.orders_doc(joined=False, data_source=uq.DS2)],
        datasources=[uq.datasource_doc(db_path=db_path), uq.datasource_doc(db_path=db_path, name=uq.DS2,
                                                                            granularities=())])
    in_shop = await _upgraded(storage, {"region": REGION}, data_source=uq.DS)
    assert in_shop.refused == []
    assert query_of(in_shop, "region")["dimensions"] == ["customers.region"]
    in_shop2 = await _upgraded(storage, {"region": REGION, "plain": PLAIN}, data_source=uq.DS2)
    assert query_of(in_shop2, "plain")["metrics"] == ["sum(orders.amount)"]
    [refusal] = in_shop2.refused
    assert refusal.name == "region"
    assert "customers" in refusal.reason
