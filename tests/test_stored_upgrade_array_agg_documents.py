"""Stored documents keep ``ARRAY_AGG(DISTINCT x)``'s collect reading in their ``SLAYER`` entries, gated on the
datasource's stored version (spec: models/stored-upgrade › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning;
models/semantic-model-documents › ARRAY_AGG DISTINCT follows collect's NULL conventions).

orders (id, region, status): 1 N paid | 2 N paid | 3 NULL NULL | 4 S open
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.models import DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.osi.importer import import_osi
from slayer.sql.ossie_dialects import source_digest
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests._array_agg_fixtures import UPGRADE_ORDERS, multiset
from tests._dev1737_fixtures import seed_backend
from tests._dev2243_fixtures import dataset, document_text, field, store_document
from tests._engine_helpers import owned_query_engine
from tests._storage_upgrade_cli import store_path, upgrade
from tests._stored_format_fixtures import (
    DS, STORAGES, folder, model_documents, parse, recorded, reopen, slayer_entry, sqlite_path, stored_dataset, texts,
    upgrade_warning_names,
)
from tests._stored_upgrade_fixtures import run

#: The datasource version stored before ``ARRAY_AGG`` took SQL's meaning, and the one its upgrade stamps.
STORED_DATASOURCE_V, UPGRADED_DATASOURCE_V = 5, 6
MODEL = "sales"

COLLECT_ALL = ["open", "paid"]
COLLECT_BY_REGION = {"N": ["paid"], None: [], "S": ["open"]}
SQL_ALL = ["open", "paid", None]
SQL_BY_REGION = {"N": ["paid"], None: [None], "S": ["open"]}

#: Each core expression holding ``ARRAY_AGG(DISTINCT x)``, distinct texts so one can be edited alone.
STATUSES = {"sql": "ARRAY_AGG(DISTINCT status)"}
OSSIE_STATUSES = {"nonportable_dialects": [{"dialect": "OSSIE_SQL_2026", "expression": "Array_Agg(distinct status)"}]}
ANSI_STATUSES = {"nonportable_dialects": [{"dialect": "ANSI_SQL", "expression": "array_agg(DISTINCT status)"}]}
LINE_STATUSES = {"sql": "ARRAY_AGG(distinct status)"}
ALL_STATUSES = {"sql": "ARRAY_AGG(DISTINCT orders.status)"}
STATUS_LIST = {"sql": "ARRAY_AGG(DISTINCT status) OVER (PARTITION BY region)"}

#: (metric reference, population) of every metric reading collect before the upgrade.
METRICS = [("orders.statuses", "orders"), ("orders.ossie_statuses", "orders"), ("orders.ansi_statuses", "orders"),
           ("lines.line_statuses", "lines"), ("all_statuses", "orders")]
METRIC_IDS = [m for m, _ in METRICS]


def _fields() -> list[dict[str, Any]]:
    return [field("id", datatype="Integer"), field("region"), field("status")]


SALES = document_text(name=MODEL, datasets=[
    dataset("orders", primary_key=["id"], fields=_fields(), metrics=[
        {"name": "statuses", "expression": STATUSES}, {"name": "ossie_statuses", "expression": OSSIE_STATUSES},
        {"name": "ansi_statuses", "expression": ANSI_STATUSES}]),
    dataset("lines", source="orders", primary_key=["id"], fields=_fields(),
            metrics=[{"name": "line_statuses", "expression": LINE_STATUSES}]),
], metrics=[{"name": "all_statuses", "expression": ALL_STATUSES}])

#: A dataset field holding ``ARRAY_AGG(DISTINCT x)``: an Ossie field admits it only windowed.
WINDOWED = document_text(name="windowed", datasets=[
    dataset("windowed", source="orders", primary_key=["id"],
            fields=[*_fields(), {"name": "status_list", "expression": STATUS_LIST}]),
])


# --------------------------------------------------------------------------- #
# Stores
# --------------------------------------------------------------------------- #
def _put_config(kind: str, tmp: Path, config: dict[str, Any]) -> None:
    if kind == "yaml":
        (tmp / "store" / "datasources" / f"{DS}.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
        return
    with transaction(str(sqlite_path(tmp))) as conn:
        conn.execute("INSERT OR REPLACE INTO datasources (name, data) VALUES (?, ?)", (DS, json.dumps(config)))


def _write_config(kind: str, tmp: Path, *, version: int) -> None:
    """The ``shop`` config as stored at ``version``."""
    _put_config(kind, tmp, {"version": version, "name": DS, "type": "duckdb", "database": str(tmp / "seed.duckdb")})


def _config(kind: str, tmp: Path) -> dict[str, Any]:
    if kind == "yaml":
        return yaml.safe_load((tmp / "store" / "datasources" / f"{DS}.yaml").read_text(encoding="utf-8"))
    with transaction(str(sqlite_path(tmp))) as conn:
        (data,) = conn.execute("SELECT data FROM datasources WHERE name = ?", (DS,)).fetchone()
    return json.loads(data)


def _config_version(kind: str, tmp: Path) -> int:
    return int(_config(kind, tmp)["version"])


async def _new_store(kind: str, tmp: Path) -> StorageBackend:
    seed_backend("duckdb", str(tmp / "seed.duckdb"), [UPGRADE_ORDERS])
    storage = reopen(kind, tmp)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp / "seed.duckdb")))
    return storage


def _store(kind: str, tmp: Path, *documents: str, version: int = STORED_DATASOURCE_V) -> StorageBackend:
    """``documents`` in a datasource whose config is stored at ``version``."""

    async def build() -> None:
        storage = await _new_store(kind, tmp)
        for text in documents or (SALES,):
            await store_document(storage, text)

    asyncio.run(build())
    _write_config(kind, tmp, version=version)
    return reopen(kind, tmp)


def _upgrade(kind: str, tmp: Path) -> StorageBackend:
    """``slayer storage upgrade`` on the store, which stamps the datasource."""
    result = upgrade(store_path(reopen(kind, tmp)))
    assert result.code == 0, result
    assert _config_version(kind, tmp) == UPGRADED_DATASOURCE_V
    return reopen(kind, tmp)


def _upgraded(kind: str, tmp: Path, *documents: str) -> StorageBackend:
    _store(kind, tmp, *documents)
    return _upgrade(kind, tmp)


def _write_text(kind: str, tmp: Path, *, file: str, text: str) -> None:
    if kind == "yaml":
        (folder(tmp) / file).write_text(text, encoding="utf-8")
        return
    with transaction(str(sqlite_path(tmp))) as conn:
        conn.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?", (text, DS, file))


def _edit_elsewhere(kind: str, tmp: Path, *, old: str, new: str) -> None:
    """Replace the one stored occurrence of ``old``, as another tool editing the core text would."""
    hits = [(f, t) for f, t in texts(kind, tmp).items() if old in t]
    assert len(hits) == 1, hits
    assert hits[0][1].count(old) == 1, hits
    _write_text(kind, tmp, file=hits[0][0], text=hits[0][1].replace(old, new))


# --------------------------------------------------------------------------- #
# Readers
# --------------------------------------------------------------------------- #
async def _read(storage: StorageBackend, metric_ref: str, *, population: str = "orders", grouped: bool = False) -> Any:
    query = {"population": population, "metrics": [{"metric": metric_ref, "alias": "v"}],
             **({"dimensions": [{"field": f"{population}.region", "alias": "r"}]} if grouped else {})}
    resp = await run(storage, query)
    if grouped:
        return {r["r"]: r["v"] for r in resp.data}
    assert len(resp.data) == 1, resp.data
    return resp.data[0]["v"]


def _values(storage: StorageBackend, metric_ref: str, *, population: str = "orders") -> tuple[Any, Any]:
    """(whole table, by region)."""
    return (asyncio.run(_read(storage, metric_ref, population=population)),
            asyncio.run(_read(storage, metric_ref, population=population, grouped=True)))


def _sql_values(storage: StorageBackend, metric_ref: str, *, population: str = "orders") -> tuple[Any, Any]:
    whole, by_region = _values(storage, metric_ref, population=population)
    return multiset(whole), {k: multiset(v) for k, v in by_region.items()}


def _load_warnings(kind: str, tmp: Path) -> list[str]:
    with recorded() as record:
        asyncio.run(reopen(kind, tmp).load_datasets(data_source=DS))
    return upgrade_warning_names(record)


def _named(entries: list[dict[str, Any]], name: str) -> dict[str, Any]:
    (hit,) = [e for e in entries if e["name"] == name]
    return hit


def _entities(kind: str, tmp: Path) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    """Each stored entity holding ``ARRAY_AGG`` in its core → (entity, its expression as first written)."""
    orders, lines = stored_dataset(kind, tmp, "orders"), stored_dataset(kind, tmp, "lines")
    model = model_documents(kind, tmp)[MODEL]
    return {
        "orders.statuses": (_named(orders["metrics"], "statuses"), STATUSES),
        "orders.ossie_statuses": (_named(orders["metrics"], "ossie_statuses"), OSSIE_STATUSES),
        "orders.ansi_statuses": (_named(orders["metrics"], "ansi_statuses"), ANSI_STATUSES),
        "lines.line_statuses": (_named(lines["metrics"], "line_statuses"), LINE_STATUSES),
        "all_statuses": (_named(model["metrics"], "all_statuses"), ALL_STATUSES),
    }


def _holds_collect(entity: dict[str, Any]) -> bool:
    payload = slayer_entry(entity)
    return payload is not None and "fingerprint" in payload and "collect(" in json.dumps(payload)


def _no_collect_anywhere(kind: str, tmp: Path) -> bool:
    return not [f for f, t in texts(kind, tmp).items() if "collect(" in t]


# --------------------------------------------------------------------------- #
# Scenarios
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
def test_array_agg_distinct_follows_collects_null_conventions(tmp_path: Path, kind: str) -> None:
    """Spec: ARRAY_AGG DISTINCT follows collect's NULL conventions."""
    storage = _store(kind, tmp_path)
    assert _values(storage, "orders.statuses") == (COLLECT_ALL, COLLECT_BY_REGION)
    assert upgrade(store_path(storage)).code == 0
    assert _values(reopen(kind, tmp_path), "orders.statuses") == (COLLECT_ALL, COLLECT_BY_REGION)


@pytest.mark.parametrize("kind", STORAGES)
def test_a_load_before_the_upgrade_warns(tmp_path: Path, kind: str) -> None:
    """Spec: A stored document keeps its core text."""
    _store(kind, tmp_path)
    before = texts(kind, tmp_path)
    assert {MODEL, "orders", "lines"} & set(_load_warnings(kind, tmp_path))
    assert texts(kind, tmp_path) == before
    assert _config_version(kind, tmp_path) == STORED_DATASOURCE_V


@pytest.mark.parametrize(("metric_ref", "population"), METRICS, ids=METRIC_IDS)
@pytest.mark.parametrize("kind", STORAGES)
def test_a_stored_document_keeps_its_core_text(tmp_path: Path, kind: str, metric_ref: str, population: str) -> None:
    """Spec: A stored document keeps its core text."""
    storage = _store(kind, tmp_path)
    assert _values(storage, metric_ref, population=population) == (COLLECT_ALL, COLLECT_BY_REGION)
    stored = _upgrade(kind, tmp_path)
    assert _values(stored, metric_ref, population=population) == (COLLECT_ALL, COLLECT_BY_REGION)
    entity, written = _entities(kind, tmp_path)[metric_ref]
    assert entity["expression"] == written
    assert _holds_collect(entity), entity
    assert _load_warnings(kind, tmp_path) == []


@pytest.mark.parametrize("kind", STORAGES)
def test_the_core_text_stays_byte_for_byte(tmp_path: Path, kind: str) -> None:
    """Spec: A stored document keeps its core text."""
    _upgraded(kind, tmp_path)
    stored = "\n".join(texts(kind, tmp_path).values())
    for line in ("sql: ARRAY_AGG(DISTINCT status)\n", "expression: Array_Agg(distinct status)\n",
                 "expression: array_agg(DISTINCT status)\n", "sql: ARRAY_AGG(distinct status)\n",
                 "sql: ARRAY_AGG(DISTINCT orders.status)\n"):
        assert stored.count(line) == 1, line
    assert all(_holds_collect(e) for e, _ in _entities(kind, tmp_path).values())


@pytest.mark.parametrize("kind", STORAGES)
def test_a_dataset_fields_core_text_is_kept_and_its_slayer_entry_holds_collect(tmp_path: Path, kind: str) -> None:
    """Spec: A stored document keeps its core text."""
    _upgraded(kind, tmp_path, WINDOWED)
    status_list = _named(stored_dataset(kind, tmp_path, "windowed")["fields"], "status_list")
    assert status_list["expression"] == STATUS_LIST
    assert _holds_collect(status_list), status_list
    assert _load_warnings(kind, tmp_path) == []


@pytest.mark.parametrize("kind", STORAGES)
def test_a_quiet_byte_stable_upgraded_store(tmp_path: Path, kind: str) -> None:
    """Spec: A quiet, byte-stable upgraded store."""
    storage = _upgraded(kind, tmp_path)
    assert all(_holds_collect(e) for e, _ in _entities(kind, tmp_path).values())
    before = texts(kind, tmp_path)

    async def resave() -> None:
        datasets, failures = await storage.load_datasets(data_source=DS)
        assert failures == []
        for d in datasets:
            await storage.save_dataset(d)

    with recorded() as record:
        asyncio.run(resave())
    assert upgrade_warning_names(record) == []
    assert texts(kind, tmp_path) == before
    assert _config_version(kind, tmp_path) == UPGRADED_DATASOURCE_V


async def _edit_lines(storage: StorageBackend) -> None:
    lines = await storage.get_dataset("lines", data_source=DS)
    assert lines is not None
    await storage.save_dataset(lines.model_copy(update={"description": "edited"}))


@pytest.mark.parametrize("stored_version", [4, STORED_DATASOURCE_V])
@pytest.mark.parametrize("kind", STORAGES)
def test_the_first_document_write_persists_every_override(tmp_path: Path, kind: str, stored_version: int) -> None:
    """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
    storage = _store(kind, tmp_path, version=stored_version)
    asyncio.run(_edit_lines(storage))
    assert _config_version(kind, tmp_path) == UPGRADED_DATASOURCE_V
    assert [m for m, (e, _) in _entities(kind, tmp_path).items() if not _holds_collect(e)] == []
    fresh = reopen(kind, tmp_path)
    for metric_ref, population in METRICS:
        assert _values(fresh, metric_ref, population=population) == (COLLECT_ALL, COLLECT_BY_REGION), metric_ref
    assert _load_warnings(kind, tmp_path) == []


#: A document first imported after ``ARRAY_AGG`` took SQL's meaning.
FRESH = document_text(name="fresh", datasets=[
    dataset("fresh_orders", source="orders", primary_key=["id"], fields=_fields(),
            metrics=[{"name": "statuses", "expression": STATUSES}]),
])


def _fresh_native() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "native_orders", "sql_table": "orders", "data_source": DS,
        "fields": [{"name": "id", "datatype": "Integer", "primary_key": True}, {"name": "region"}, {"name": "status"}],
        "metrics": [{"name": "statuses", "expression": "ARRAY_AGG(DISTINCT status)"}]})


@pytest.mark.parametrize("kind", STORAGES)
def test_fresh_input_before_the_upgrade_keeps_sqls_meaning(tmp_path: Path, kind: str) -> None:
    """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning (fresh input keeps SQL's meaning)."""
    storage = _store(kind, tmp_path)
    path = tmp_path / "incoming" / "fresh.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(FRESH, encoding="utf-8")
    assert asyncio.run(import_osi(storage=storage, path=path, data_source=DS)).stored == ["fresh"]
    asyncio.run(reopen(kind, tmp_path).save_dataset(_fresh_native()))
    for stored in (reopen(kind, tmp_path), _upgrade(kind, tmp_path)):
        for population in ("fresh_orders", "native_orders"):
            assert _sql_values(stored, f"{population}.statuses", population=population) == (SQL_ALL, SQL_BY_REGION)
        assert _values(stored, "orders.statuses") == (COLLECT_ALL, COLLECT_BY_REGION)


@pytest.mark.parametrize("kind", STORAGES)
def test_a_datasource_config_save_keeps_the_hold(tmp_path: Path, kind: str) -> None:
    """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning (a datasource config save stamps nothing)."""
    storage = _store(kind, tmp_path)
    config = asyncio.run(storage.get_datasource(DS))
    assert config is not None
    asyncio.run(storage.save_datasource(config.model_copy(update={"description": "edited"})))
    assert _config_version(kind, tmp_path) == STORED_DATASOURCE_V
    assert _values(reopen(kind, tmp_path), "orders.statuses") == (COLLECT_ALL, COLLECT_BY_REGION)


@pytest.mark.parametrize("kind", STORAGES)
def test_the_stamp_keeps_a_config_edit_committed_before_the_write(tmp_path: Path, kind: str) -> None:
    """The stamped config is the one stored when the write commits, never one read before it."""
    storage = _store(kind, tmp_path)
    write_folder = storage._write_folder

    async def racing(data_source: str, plan: Any, **kwargs: Any) -> None:
        _put_config(kind, tmp_path, {**_config(kind, tmp_path), "description": "edited meanwhile"})
        await write_folder(data_source, plan, **kwargs)

    setattr(storage, "_write_folder", racing)
    asyncio.run(_edit_lines(storage))
    assert {k: _config(kind, tmp_path).get(k) for k in ("description", "version")} == {
        "description": "edited meanwhile", "version": UPGRADED_DATASOURCE_V}


@pytest.mark.parametrize("kind", STORAGES)
def test_an_ordinary_save_after_the_upgrade_keeps_every_override(tmp_path: Path, kind: str) -> None:
    """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
    asyncio.run(_edit_lines(_upgraded(kind, tmp_path)))
    entities = _entities(kind, tmp_path)
    assert [m for m, (e, _) in entities.items() if not _holds_collect(e)] == []
    fresh = reopen(kind, tmp_path)
    for metric_ref, population in METRICS:
        assert _values(fresh, metric_ref, population=population) == (COLLECT_ALL, COLLECT_BY_REGION), metric_ref


def _place_file(tmp: Path, text: str) -> Path:
    path = tmp / "incoming" / f"{MODEL}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.mark.parametrize("kind", STORAGES)
def test_a_re_import_takes_sqls_meaning(tmp_path: Path, kind: str) -> None:
    """Spec: A re-import takes SQL's meaning."""
    _upgraded(kind, tmp_path)
    result = asyncio.run(import_osi(storage=reopen(kind, tmp_path), path=_place_file(tmp_path, SALES), data_source=DS))
    assert result.stored == [MODEL]
    assert _no_collect_anywhere(kind, tmp_path)
    assert _sql_values(reopen(kind, tmp_path), "orders.statuses") == (SQL_ALL, SQL_BY_REGION)


@pytest.mark.parametrize("kind", STORAGES)
def test_a_core_text_edited_elsewhere_drops_the_override(tmp_path: Path, kind: str) -> None:
    """Spec: A core text edited elsewhere drops the override."""
    _upgraded(kind, tmp_path)
    _edit_elsewhere(kind, tmp_path, old="sql: ARRAY_AGG(DISTINCT status)\n", new="sql: ARRAY_AGG(DISTINCT region)\n")
    value = asyncio.run(_read(reopen(kind, tmp_path), "orders.statuses"))
    assert multiset(value) == ["N", "S", None]
    assert _values(reopen(kind, tmp_path), "all_statuses") == (COLLECT_ALL, COLLECT_BY_REGION)


#: ``SALES`` with a dataset metric named with the internal prefix.
ODD_NAME = document_text(name=MODEL, datasets=[
    dataset("orders", primary_key=["id"], fields=_fields(), metrics=[
        {"name": "statuses", "expression": STATUSES}, {"name": "__slayer_statuses", "expression": STATUSES}]),
])


@pytest.mark.parametrize("kind", STORAGES)
def test_a_metric_named_with_the_internal_prefix_upgrades_like_any_other(tmp_path: Path, kind: str) -> None:
    storage = _store(kind, tmp_path, ODD_NAME)
    assert _values(storage, "orders.__slayer_statuses") == _values(storage, "orders.statuses")
    upgraded = _upgrade(kind, tmp_path)
    assert _values(upgraded, "orders.__slayer_statuses") == _values(upgraded, "orders.statuses")
    metrics = stored_dataset(kind, tmp_path, "orders")["metrics"]
    assert _named(metrics, "__slayer_statuses")["expression"] == _named(metrics, "statuses")["expression"]


# --------------------------------------------------------------------------- #
# Text a SLAYER entry holds
# --------------------------------------------------------------------------- #
def _restamped(kind: str, tmp: Path, *, name: str, edit: Callable[[dict[str, Any]], None]) -> None:
    """Edit dataset ``name``'s stored ``SLAYER`` entry and re-stamp its fingerprint, as SLayer itself would write it."""
    (file,) = [f for f, t in texts(kind, tmp).items() if (d := parse(t)).get("dataset", {}).get("name") == name]
    doc = parse(texts(kind, tmp)[file])
    entry = next(e for e in doc["dataset"]["nonportable_extensions"] if e["vendor_name"] == "SLAYER")
    edit(entry["data"])
    entry["data"]["fingerprint"] = ext.fingerprint(ext.decode(entry["data"]),
                                                   ossie=source_digest(doc["dataset"]["source"], reader="duckdb"))
    _write_text(kind, tmp, file=file, text=yaml.safe_dump(doc, sort_keys=False))


def _slayer_held_store(kind: str, tmp: Path) -> StorageBackend:
    """``orders`` and ``status_q`` as SLayer wrote them, their ``SLAYER`` entries holding ``ARRAY_AGG(DISTINCT x)``."""

    async def build() -> None:
        storage = await _new_store(kind, tmp)
        orders = SlayerDataset.model_validate({
            "name": "orders", "sql_table": "orders", "data_source": DS,
            "fields": [{"name": "id", "datatype": "Integer", "primary_key": True}, {"name": "region"},
                       {"name": "status"}]})
        await storage.save_dataset(orders.model_copy(update={
            "metrics": [DatasetMetric(name="statuses", expression="collect(status)")]}))
        await storage.save_dataset(SlayerDataset.model_validate({
            "name": "status_q", "data_source": DS,
            "source_queries": [{"population": "orders", "metrics": [{"metric": "collect(orders.status)",
                                                                     "alias": "statuses"}]}]}))

    asyncio.run(build())

    def held_metric(data: dict[str, Any]) -> None:
        (m,) = data["metrics"]
        m["expression"] = "array_agg(distinct status)"

    def held_stage(data: dict[str, Any]) -> None:
        (stage,) = data["source"]["source_queries"]
        stage["metrics"][0]["metric"] = "ARRAY_AGG(DISTINCT orders.status)"

    _restamped(kind, tmp, name="orders", edit=held_metric)
    _restamped(kind, tmp, name="status_q", edit=held_stage)
    _write_config(kind, tmp, version=STORED_DATASOURCE_V)
    return reopen(kind, tmp)


async def _saved_query(storage: StorageBackend) -> Any:
    async with owned_query_engine(storage=storage) as engine:
        (row,) = (await engine.execute("status_q")).data
        (value,) = row.values()
        return value


@pytest.mark.parametrize("kind", STORAGES)
def test_text_a_slayer_entry_holds_is_rewritten_in_place(tmp_path: Path, kind: str) -> None:
    """Spec: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning."""
    storage = _slayer_held_store(kind, tmp_path)
    assert _values(storage, "orders.statuses") == (COLLECT_ALL, COLLECT_BY_REGION)
    assert asyncio.run(_saved_query(storage)) == COLLECT_ALL
    assert {"orders", "status_q", DS} & set(_load_warnings(kind, tmp_path))
    assert upgrade(store_path(storage)).code == 0
    fresh = reopen(kind, tmp_path)
    assert _values(fresh, "orders.statuses") == (COLLECT_ALL, COLLECT_BY_REGION)
    assert asyncio.run(_saved_query(fresh)) == COLLECT_ALL
    orders, status_q = (slayer_entry(stored_dataset(kind, tmp_path, n)) or {} for n in ("orders", "status_q"))
    assert [m["expression"] for m in orders["metrics"]] == ["collect(status)"]
    assert [m["metric"] for m in status_q["source"]["source_queries"][0]["metrics"]] == ["collect(orders.status)"]
    assert _load_warnings(kind, tmp_path) == []
