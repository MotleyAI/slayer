"""A dataset declares a document index in its SLAYER payload, checked when saved, exposed on no surface.

Spec: models/document-indexes › The declaration round-trips; › No index, no change; › A missing field is refused;
› The id defaults to a single-field primary key; › No usable primary key; › Removing an indexed field is refused;
› An indexed dataset looks unchanged to agents. "No index, no change" over the corpus is
tests/test_format_freeze_corpus.py::test_the_corpus_is_current.
"""

from __future__ import annotations

import asyncio
import difflib
import os
import re
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import ValidationError

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core import errors as core_errors
from slayer.core import models as core_models
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.database import client as sql_client
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._help_fixtures import mcp_call
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_file, parse, reopen, slayer_entry, store_with_datasource, stored_dataset, texts,
)

NAME = "playbooks"
FIELDS = ("page_id", "page_text", "page_title", "page_url", "region")
INDEX = {"content": "page_text", "title": "page_title", "url": "page_url", "id": "page_id"}
NO_ID = {k: v for k, v in INDEX.items() if k != "id"}
QUESTION = "billing escalation playbook page"


def _declared() -> None:
    assert "document_index" in SlayerDataset.model_fields, "SlayerDataset declares no document_index"


def plain(*, primary_key: list[str] | None = None, fields: tuple[str, ...] = FIELDS) -> dict[str, Any]:
    return {"name": NAME, "data_source": DS, "source": NAME, "fields": [{"name": f} for f in fields],
            "primary_key": ["page_id"] if primary_key is None else primary_key}


def indexed(index: dict[str, str], **kwargs: Any) -> SlayerDataset:
    _declared()
    return SlayerDataset.model_validate({**plain(**kwargs), "document_index": index})


async def loaded(storage: StorageBackend) -> SlayerDataset:
    dataset = await storage.get_dataset(NAME, data_source=DS)
    assert dataset is not None
    return dataset


def index_of(dataset: SlayerDataset) -> dict[str, Any] | None:
    index = getattr(dataset, "document_index", None)
    return None if index is None else index.model_dump()


def is_document_index_error(exc: BaseException) -> bool:
    """``exc`` is a ``DocumentIndexError``, or a validation error raised by one."""
    typed = getattr(core_errors, "DocumentIndexError")
    if isinstance(exc, typed):
        return True
    return isinstance(exc, ValidationError) and any(
        isinstance((e.get("ctx") or {}).get("error"), typed) for e in exc.errors())


async def refusal(save: Callable[[SlayerDataset], Awaitable[Any]], index: dict[str, str], **kwargs: Any) -> str:
    """The message of the typed error refusing ``save`` of the indexed dataset, at construction or at the save."""
    _declared()
    try:
        await save(indexed(index, **kwargs))
    except ValueError as exc:
        assert is_document_index_error(exc), repr(exc)
        return str(exc)
    raise AssertionError("the save was not refused")


def names_id(message: str) -> bool:
    return re.search(r"\bid\b", message) is not None


# --------------------------------------------------------------------------- #
# Stored
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_the_declaration_round_trips(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(indexed(INDEX))
    reread = await loaded(reopen(kind, tmp_path))
    assert index_of(reread) == INDEX
    assert (slayer_entry(stored_dataset(kind, tmp_path, NAME)) or {}).get("document_index") == INDEX
    await reopen(kind, tmp_path).save_dataset(reread)
    assert index_of(await loaded(reopen(kind, tmp_path))) == INDEX


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_index_only_adds_lines(tmp_path: Path, kind: str) -> None:
    without, with_index = tmp_path / "plain", tmp_path / "indexed"
    without.mkdir()
    with_index.mkdir()
    await (await store_with_datasource(kind, without)).save_dataset(SlayerDataset.model_validate(plain()))
    await (await store_with_datasource(kind, with_index)).save_dataset(indexed(INDEX))
    before = texts(kind, without)[dataset_file(kind, without, NAME)].splitlines()
    after = texts(kind, with_index)[dataset_file(kind, with_index, NAME)].splitlines()
    diff = [line for line in difflib.ndiff(before, after) if line[:2] in ("- ", "+ ")]
    assert [line for line in diff if line.startswith("- ")] == []
    assert any("document_index" in line for line in diff)
    assert {f: t for f, t in texts(kind, without).items() if f != dataset_file(kind, without, NAME)} == {
        f: t for f, t in texts(kind, with_index).items() if f != dataset_file(kind, with_index, NAME)}


@pytest.mark.parametrize("kind", STORAGES)
async def test_no_index_stores_nothing(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(SlayerDataset.model_validate(plain()))
    assert all("document_index" not in t for t in texts(kind, tmp_path).values())
    assert index_of(await loaded(reopen(kind, tmp_path))) is None


# --------------------------------------------------------------------------- #
# Checked at save
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_missing_field_is_refused(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    before = texts(kind, tmp_path)
    message = await refusal(storage.save_dataset, {**INDEX, "content": "body"})
    assert NAME in message
    assert "body" in message
    assert texts(kind, tmp_path) == before


@pytest.mark.parametrize("role", ["title", "url", "id"])
async def test_every_named_field_is_checked(tmp_path: Path, role: str) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    message = await refusal(storage.save_dataset, {**INDEX, role: "nowhere"})
    assert NAME in message
    assert "nowhere" in message
    assert await storage.get_dataset(NAME, data_source=DS) is None


async def test_the_bulk_save_checks_it(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)

    async def bulk(dataset: SlayerDataset) -> None:
        for failure in await storage.save_datasets([dataset]):
            raise failure.error

    message = await refusal(bulk, {**INDEX, "content": "body"})
    assert NAME in message
    assert "body" in message
    assert await storage.get_dataset(NAME, data_source=DS) is None


async def test_the_engine_save_checks_it(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    engine = SlayerQueryEngine(storage)
    try:
        message = await refusal(engine.save_dataset, {**INDEX, "content": "body"})
    finally:
        await engine.aclose()
    assert NAME in message
    assert "body" in message
    assert await storage.get_dataset(NAME, data_source=DS) is None


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_id_defaults_to_a_single_field_primary_key(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(indexed(NO_ID))
    index = index_of(await loaded(reopen(kind, tmp_path)))
    assert index is not None
    assert index["id"] == "page_id"


@pytest.mark.parametrize("primary_key", [["region", "page_id"], []], ids=["composite", "empty"])
async def test_no_usable_primary_key(tmp_path: Path, primary_key: list[str]) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    message = await refusal(storage.save_dataset, NO_ID, primary_key=primary_key)
    assert NAME in message
    assert names_id(message), message
    assert await storage.get_dataset(NAME, data_source=DS) is None


async def test_removing_an_indexed_field_is_refused(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(indexed(INDEX))
    reply = await mcp_call(storage, "edit_dataset", dataset_name=NAME, data_source=DS, remove={"fields": ["page_url"]})
    assert NAME in reply
    assert "page_url" in reply
    after = await loaded(reopen("yaml", tmp_path))
    assert "page_url" in [f.name for f in after.fields]
    assert index_of(after) == INDEX


async def test_the_engine_removal_is_refused(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(indexed(INDEX))
    engine = SlayerQueryEngine(storage)
    try:
        with pytest.raises(ValueError) as caught:
            await engine.edit_dataset_remove(dataset_name=NAME, data_source=DS, remove_fields=["page_url"])
    finally:
        await engine.aclose()
    assert is_document_index_error(caught.value), repr(caught.value)
    assert NAME in str(caught.value)
    assert "page_url" in str(caught.value)
    assert index_of(await loaded(reopen("yaml", tmp_path))) == INDEX


async def test_a_direct_save_dropping_an_indexed_field_is_refused(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(indexed(INDEX))
    stored = await loaded(storage)
    dropped = stored.model_copy(update={"fields": [f for f in stored.fields if f.name != "page_url"]})
    rebuilt = SlayerDataset.model_validate(dropped.model_dump())
    with pytest.raises(ValueError) as caught:
        await storage.save_dataset(rebuilt)
    assert is_document_index_error(caught.value), repr(caught.value)
    assert NAME in str(caught.value)
    assert "page_url" in str(caught.value)
    assert "page_url" in [f.name for f in (await loaded(reopen("yaml", tmp_path))).fields]


async def _document_without_url(tmp_path: Path) -> dict[str, Any]:
    """A flat model document holding ``playbooks`` with its index, as stored, and its ``page_url`` field removed."""
    base = tmp_path / "source"
    base.mkdir()
    await (await store_with_datasource("yaml", base)).save_dataset(indexed(INDEX))
    entry = stored_dataset("yaml", base, NAME)
    entry["fields"] = [f for f in entry["fields"] if f["name"] != "page_url"]
    version = parse(texts("yaml", base)[dataset_file("yaml", base, NAME)])["version"]
    return {"version": version, "name": "kb", "datasets": [entry]}


async def test_a_document_save_checks_it(tmp_path: Path) -> None:
    _declared()
    doc = await _document_without_url(tmp_path)
    storage = await store_with_datasource("yaml", tmp_path)
    text = yaml.safe_dump(doc, sort_keys=False)
    with pytest.raises(ValueError) as caught:
        await storage.save_semantic_model_text(data_source=DS, name="kb", text=text)
    assert is_document_index_error(caught.value), repr(caught.value)
    assert NAME in str(caught.value)
    assert "page_url" in str(caught.value)
    assert await storage.get_dataset(NAME, data_source=DS) is None


async def test_an_import_checks_it(tmp_path: Path) -> None:
    _declared()
    doc = await _document_without_url(tmp_path)
    path = tmp_path / "kb.yaml"
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    storage = await store_with_datasource("yaml", tmp_path)
    result = await import_osi(storage=storage, path=path, data_source=DS)
    report = result.render_report()
    assert result.refused, report
    assert NAME in report
    assert "page_url" in report
    assert await storage.get_dataset(NAME, data_source=DS) is None


async def test_an_ingest_refresh_keeps_the_index_valid(tmp_path: Path) -> None:
    _declared()
    database = str(tmp_path / "live.db")
    with transaction(database) as cur:
        cur.execute("CREATE TABLE playbooks (page_id TEXT PRIMARY KEY, page_text TEXT, page_title TEXT, "
                    "page_url TEXT, region TEXT)")
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    datasource = DatasourceConfig(name=DS, type="sqlite", database=database)
    await storage.save_datasource(datasource)
    engine = SlayerQueryEngine(storage)
    try:
        await engine.ingest_idempotent(datasource)
        ingested = await loaded(storage)
        index = getattr(core_models, "DatasetDocumentIndex").model_validate(INDEX)
        await storage.save_dataset(ingested.model_copy(update={"document_index": index}))
        with transaction(database) as cur:
            cur.execute("ALTER TABLE playbooks DROP COLUMN page_url")
            cur.execute("ALTER TABLE playbooks ADD COLUMN extra TEXT")
        await engine.ingest_idempotent(datasource)
    finally:
        await engine.aclose()
    after = await loaded(reopen("yaml", tmp_path))
    assert index_of(after) == INDEX
    assert set(INDEX.values()) <= {f.name for f in after.fields}


# --------------------------------------------------------------------------- #
# Shown nowhere
# --------------------------------------------------------------------------- #
def _agent_store(base: Path, *, database: str, index: dict[str, str] | None) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(base))

    async def seed() -> None:
        await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=database))
        await storage.save_dataset(SlayerDataset.model_validate(plain()) if index is None else indexed(index))

    asyncio.run(seed())
    return storage


def _database(base: Path) -> str:
    path = str(base / "docs.db")
    with transaction(path) as cur:
        cur.execute("CREATE TABLE playbooks (page_id TEXT, page_text TEXT, page_title TEXT, page_url TEXT, "
                    "region TEXT)")
        cur.execute("INSERT INTO playbooks VALUES ('p1', 'Escalate billing tickets to tier 2.', 'Billing', "
                    "'https://kb.example/p1', 'eu')")
    return path


def _record_sql(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    reads: list[str] = []
    execute, execute_sync = sql_client.SlayerSQLClient.execute, sql_client.SlayerSQLClient.execute_sync

    async def recorded(self: sql_client.SlayerSQLClient, sql: str, *args: Any, **kwargs: Any) -> Any:
        reads.append(sql)
        return await execute(self, sql, *args, **kwargs)

    def recorded_sync(self: sql_client.SlayerSQLClient, sql: str, *args: Any, **kwargs: Any) -> Any:
        reads.append(sql)
        return execute_sync(self, sql, *args, **kwargs)

    monkeypatch.setattr(sql_client.SlayerSQLClient, "execute", recorded)
    monkeypatch.setattr(sql_client.SlayerSQLClient, "execute_sync", recorded_sync)
    return reads


def _agent_views(storage: YAMLStorage) -> list[str]:
    """Every agent-facing reading of the dataset: full inspect, summary and search, on MCP and REST."""
    inspect: dict[str, Any] = {"reference": NAME, "entity_type": "dataset", "compact": False}
    calls: list[tuple[str, dict[str, Any]]] = [
        ("inspect", inspect), ("inspect", {**inspect, "format": "json"}),
        ("datasets_summary", {"datasource_name": DS, "compact": False}),
        ("datasets_summary", {"datasource_name": DS, "format": "json"}),
        ("search", {"question": QUESTION, "compact": False})]
    mcp = [asyncio.run(mcp_call(storage, tool, **args)) for tool, args in calls]
    with TestClient(create_app(storage=storage)) as client:
        rest = [client.get(f"/datasets/{NAME}").text, client.post("/inspect", json=inspect).text,
                client.post("/inspect", json={**inspect, "format": "json"}).text,
                client.post("/inspect", json={"reference": DS, "entity_type": "datasource", "compact": False}).text,
                client.post("/search", json={"question": QUESTION, "compact": False}).text]
    return [*mcp, *rest]


def test_an_indexed_dataset_looks_unchanged_to_agents(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    database = _database(tmp_path)
    reads = _record_sql(monkeypatch)
    expected = _agent_views(_agent_store(tmp_path / "plain", database=database, index=None))
    plain_reads = list(reads)
    reads.clear()
    views = _agent_views(_agent_store(tmp_path / "indexed", database=database, index=INDEX))
    for view in views:
        assert "document_index" not in view
        assert "document index" not in view.lower()
    assert views == expected
    assert reads == plain_reads


# --------------------------------------------------------------------------- #
# Accepted nowhere
# --------------------------------------------------------------------------- #
async def test_mcp_takes_no_document_index(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    with pytest.raises(ToolError, match="document_index"):
        await mcp_call(storage, "create_dataset", name=NAME, source=NAME, data_source=DS,
                       fields=[{"name": f} for f in FIELDS], document_index=INDEX)
    assert await storage.get_dataset(NAME, data_source=DS) is None
    await storage.save_dataset(SlayerDataset.model_validate(plain()))
    with pytest.raises(ToolError, match="document_index"):
        await mcp_call(storage, "edit_dataset", dataset_name=NAME, data_source=DS, document_index=INDEX)
    assert index_of(await loaded(storage)) is None


def test_rest_takes_no_document_index(tmp_path: Path) -> None:
    storage = asyncio.run(store_with_datasource("yaml", tmp_path))
    body = {**plain(), "document_index": INDEX}
    with TestClient(create_app(storage=storage)) as client:
        created = client.post("/datasets", json=body)
        assert created.status_code in (400, 422), created.text
        assert asyncio.run(storage.get_dataset(NAME, data_source=DS)) is None
        asyncio.run(storage.save_dataset(SlayerDataset.model_validate(plain())))
        updated = client.put(f"/datasets/{NAME}", json=body)
        assert updated.status_code in (400, 422), updated.text
    assert index_of(asyncio.run(loaded(storage))) is None


async def test_the_client_takes_no_document_index(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    client, body = SlayerClient(storage=storage), {**plain(), "document_index": INDEX}
    with pytest.raises(ValueError, match="document_index"):
        await client.create_dataset(body)
    assert await storage.get_dataset(NAME, data_source=DS) is None


def test_the_cli_takes_no_document_index(tmp_path: Path) -> None:
    storage = asyncio.run(store_with_datasource("yaml", tmp_path))
    source = tmp_path / "playbooks.yaml"
    source.write_text(yaml.safe_dump({**plain(), "document_index": INDEX}), encoding="utf-8")
    created = run_cli_in_process(["datasets", "create", str(source)],
                                 env={**os.environ, "SLAYER_STORAGE": str(tmp_path / "store")})
    assert created.returncode != 0, created.stdout
    assert "document_index" in created.stderr
    assert asyncio.run(reopen("yaml", tmp_path).get_dataset(NAME, data_source=DS)) is None
    assert asyncio.run(storage.get_dataset(NAME, data_source=DS)) is None


# --------------------------------------------------------------------------- #
# Review fixes
# --------------------------------------------------------------------------- #
async def _exported_entity(base: Path, *, datasets: list[str] | None = None,
                           extra: tuple[SlayerDataset, ...] = (), dataset: SlayerDataset | None = None,
                           ) -> tuple[dict[str, Any], str]:
    """``dataset`` (default: the indexed playbooks) saved with ``extra`` and exported with extensions: its exported
    entity and the export's report."""
    storage = await store_with_datasource("yaml", base)
    for other in extra:
        await storage.save_dataset(other)
    await storage.save_dataset(dataset or indexed(INDEX))
    engine = SlayerQueryEngine(storage)
    try:
        result = await export_osi(engine=engine, datasource=DS, datasets=datasets, extensions=True)
    finally:
        await engine.aclose()
    [entity] = [d for d in result.document["datasets"] if d["name"] == NAME]
    return {**entity, "data_source": DS}, result.render_report()


def _entry_mcp_args(entity: dict[str, Any]) -> dict[str, Any]:
    return {"name": NAME, "source": entity["source"], "data_source": DS, "fields": entity["fields"],
            "nonportable_extensions": entity["nonportable_extensions"]}


async def test_no_surface_takes_an_index_in_a_slayer_entry(tmp_path: Path) -> None:
    entity, _ = await _exported_entity(tmp_path / "source")
    assert "document_index" in yaml.safe_dump(entity["nonportable_extensions"])
    storage = await store_with_datasource("yaml", tmp_path / "target")
    with TestClient(create_app(storage=storage)) as client:
        created = client.post("/datasets", json=entity)
    assert created.status_code in (400, 422), created.text
    assert "document_index" in created.text
    reply = await mcp_call(storage, "create_dataset", **_entry_mcp_args(entity))
    assert "document_index" in reply, reply
    client = SlayerClient(storage=storage)
    with pytest.raises(ValueError, match="document_index"):
        await client.create_dataset(entity)
    assert await storage.get_dataset(NAME, data_source=DS) is None


async def test_an_extension_save_checks_the_index(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(indexed(INDEX))
    index = getattr(core_models, "DatasetDocumentIndex").model_validate({**INDEX, "url": "nowhere"})
    broken = (await loaded(storage)).model_copy(update={"document_index": index})
    with pytest.raises(ValueError) as caught:
        await storage.save_dataset_extensions(broken)
    assert is_document_index_error(caught.value), repr(caught.value)
    assert index_of(await loaded(reopen("yaml", tmp_path))) == INDEX


async def test_a_failed_lookup_refuses_a_save_that_omits_the_index(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(indexed(INDEX))
    lookup = storage.get_dataset
    calls: list[str] = []

    async def failing_once(name: str, data_source: str | None = None) -> SlayerDataset | None:
        calls.append(name)
        if len(calls) == 1:
            raise RuntimeError("lookup failed")
        return await lookup(name, data_source=data_source)

    edited = SlayerDataset.model_validate({**plain(), "description": "edited"})
    monkeypatch.setattr(storage, "get_dataset", failing_once)
    with pytest.raises(RuntimeError, match="lookup failed"):
        await storage.save_dataset(edited)
    monkeypatch.undo()
    after = await loaded(reopen("yaml", tmp_path))
    assert (index_of(after), after.description) == (INDEX, None)


async def test_a_subset_export_drops_an_index_naming_a_field_it_leaves_out(tmp_path: Path) -> None:
    regions = SlayerDataset.model_validate({"name": "regions", "data_source": DS, "source": "regions",
                                            "fields": [{"name": "region_id"}, {"name": "home_url"}],
                                            "primary_key": ["region_id"]})
    joined = SlayerDataset.model_validate({
        **plain(fields=tuple(f for f in FIELDS if f != "page_url")), "document_index": INDEX,
        "fields": [*({"name": f} for f in FIELDS if f != "page_url"),
                   {"name": "page_url", "expression": {"sql": "regions.home_url"}}],
        "relationships": [{"name": "playbooks_to_regions", "to": "regions", "from_columns": ["region"],
                           "to_columns": ["region_id"], "cardinality": "many_to_one"}]})
    entity, report = await _exported_entity(tmp_path, datasets=[NAME], extra=(regions,), dataset=joined)
    assert "page_url" not in [f["name"] for f in entity.get("fields") or []]
    assert "document_index" not in yaml.safe_dump(entity)
    assert "document index" in report, report
