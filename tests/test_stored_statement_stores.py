"""Frozen stores load as written: one from before statement texts were stored, one from the release that stores them.

Spec: lang/stored-statements › An entity stored without a text reads as before; › The text follows its query › A store
written by the release that introduces the text. The stores are written by ``tests/fixtures/stored_statements/build.py``.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import DatasourceConfig
from slayer.engine.slayer_sql import printed_statement
from slayer.storage.upgrade import WOULD_UPGRADE, upgrade_store
from slayer.storage.yaml_storage import YAMLStorage
from tests._mcp_flavours import call, flavoured_server, rows, statement_fences
from tests._slayer_sql_surfaces import SCOTT_DS, scott_store

FIXTURES = Path(__file__).parent / "fixtures" / "stored_statements"


def frozen(tmp_path: Path, name: str) -> Path:
    source = FIXTURES / name
    assert source.is_dir(), f"{source} is written by tests/fixtures/stored_statements/build.py {name}"
    target = tmp_path / name
    shutil.copytree(source, target)
    return target


def documents(root: Path) -> dict[str, bytes]:
    """Every stored document under ``root`` with its bytes (no index or lock files)."""
    return {str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.suffix in (".yaml", ".md")}


def store(root: Path) -> YAMLStorage:
    return YAMLStorage(base_dir=str(root))


async def with_database(root: Path, scratch: Path) -> None:
    """Point the frozen store's datasource at a freshly seeded scott database."""
    await scott_store(scratch)
    config = await store(root).get_datasource(SCOTT_DS)
    assert config is not None
    database = next(scratch.glob("db/*.duckdb"))
    await store(root).save_datasource(DatasourceConfig.model_validate({**config.model_dump(), "database": str(database)}))


async def run_each(root: Path) -> None:
    """Every query dataset and memory query of the store returns rows."""
    server = flavoured_server(store(root))
    try:
        for name in await query_datasets(root):
            dataset = await store(root).get_dataset(name)
            assert dataset is not None
            read = {"population": name, "dimensions": [f"{name}.{dataset.fields[0].name}"]}
            assert await rows(server, query=read), name
        for memory_id in await memory_ids(root):
            row = await store(root).get_memory_row(memory_id)
            assert row is not None
            assert row.query is not None
            assert await rows(server, query=row.query.model_dump(mode="json", exclude_none=True)), memory_id
    finally:
        await getattr(server, "_slayer_engine").aclose()


async def on_mcp(root: Path, flavour: str, tool: str, **arguments: Any) -> str:
    server = flavoured_server(store(root), flavor=flavour)
    try:
        return await call(server, tool, **arguments)
    finally:
        await getattr(server, "_slayer_engine").aclose()


def statement_warnings(warnings: Any) -> list[str]:
    return [w for w in warnings or [] if "convert" in str(w).lower()]


async def datasets(root: Path) -> list[Any]:
    storage = store(root)
    return [d for name in sorted(await storage.list_datasets()) if (d := await storage.get_dataset(name)) is not None]


async def query_datasets(root: Path) -> list[str]:
    return [d.name for d in await datasets(root) if d.source_queries]


async def memory_ids(root: Path) -> list[str]:
    return sorted(m.id for m in await store(root).list_memories() if m.query is not None)


async def replies(root: Path) -> list[Any]:
    """Every inspect of the store's query datasets and memories on both flavours, and a memory search."""
    out: list[Any] = []
    for flavour in ("json", "sql"):
        for name in await query_datasets(root):
            out.append(await on_mcp(root, flavour, "inspect", reference=name, entity_type="dataset", compact=False,
                                    format="json"))
        for memory_id in await memory_ids(root):
            out.append(await on_mcp(root, flavour, "inspect", reference=f"memory:{memory_id}", entity_type="memory",
                                    compact=False))
        out.append(await on_mcp(root, flavour, "search", question="Example", kinds=["memory"]))
    return out


async def would_upgrade(root: Path) -> list[str]:
    report = await upgrade_store(store(root), dry_run=True)
    return [o.line() for o in report.outcomes if o.status == WOULD_UPGRADE]


# --------------------------------------------------------------------------- #
# A store written before this change
# --------------------------------------------------------------------------- #
async def test_a_store_written_before_texts_reads_and_saves_as_before(tmp_path: Path) -> None:
    root = frozen(tmp_path, "before")
    await with_database(root, tmp_path / "scott")
    await run_each(root)
    assert await query_datasets(root)
    assert await memory_ids(root)
    assert await would_upgrade(root) == []
    await replies(root)  # writes the sampled values
    files = documents(root)
    first = await replies(root)
    storage = store(root)
    for name in await query_datasets(root):
        dataset = await storage.get_dataset(name)
        assert dataset is not None
        assert getattr(dataset, "source_statement", None) is None
        markdown = await on_mcp(root, "sql", "inspect", reference=name, entity_type="dataset", compact=False)
        printed = printed_statement(dataset.source_queries)
        assert statement_fences(markdown) == ([printed] if printed is not None else [])
        await storage.save_dataset(dataset, _validate=False)
    for memory_id in await memory_ids(root):
        row = await storage.get_memory_row(memory_id)
        assert row is not None
        assert getattr(row, "query_statement", None) is None
        await storage.save_memory(learning=row.learning, entities=row.entities, query=row.query, id=row.id,
                                  description=row.description)
    assert documents(root) == files
    assert await replies(root) == first
    await run_each(root)
    with TestClient(create_app(storage=store(root))) as client:
        for name in await query_datasets(root):
            assert "source_statement" not in client.get(f"/datasets/{name}").json()


# --------------------------------------------------------------------------- #
# A store written by the release that introduces the text
# --------------------------------------------------------------------------- #
async def _texts(root: Path) -> dict[str, str]:
    storage = store(root)
    held = {f"dataset {d.name}": d.source_statement for d in await datasets(root)
            if getattr(d, "source_statement", None)}
    held |= {f"memory {m.id}": m.query_statement for m in await storage.list_memories()
             if getattr(m, "query_statement", None)}
    return held


async def _shown_without_warning(root: Path, texts: dict[str, str]) -> None:
    for key, text in texts.items():
        kind, name = key.split(" ", 1)
        if kind == "dataset":
            payload = json.loads(await on_mcp(root, "sql", "inspect", reference=name, entity_type="dataset",
                                              compact=False, format="json"))
            assert payload["backing_query"]["sql"] == text, key
        else:
            payload = json.loads(await on_mcp(root, "sql", "inspect", reference=f"memory:{name}",
                                              entity_type="memory", compact=False, format="json"))
            assert payload["query"] == text, key
        assert statement_warnings(payload["warnings"]) == [], key


async def test_a_store_written_with_texts_shows_each_text_with_no_warning(tmp_path: Path) -> None:
    root = frozen(tmp_path, "with_text")
    texts = await _texts(root)
    assert sum(k.startswith("dataset ") for k in texts) >= 8, texts
    assert sum(k.startswith("memory ") for k in texts) >= 6, texts
    await _shown_without_warning(root, texts)


@pytest.mark.parametrize("dry_run", [True, False])
async def test_a_store_upgrade_keeps_each_text_true(tmp_path: Path, dry_run: bool) -> None:
    root = frozen(tmp_path, "with_text")
    texts = await _texts(root)
    await upgrade_store(store(root), dry_run=dry_run)
    assert await _texts(root) == texts
    await _shown_without_warning(root, texts)
