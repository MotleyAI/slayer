"""``--read-only-storage`` on ``slayer serve`` / ``slayer mcp``: the flag, its env var, the refused combinations and
the read-only open of the store."""

from __future__ import annotations

import json
import os
import sys
import types
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer import cli
from slayer.core.errors import ReadOnlyStorageError
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._fake_uvicorn import fake_uvicorn
from tests._read_only_storage_fixtures import (
    DS,
    MEMORY_ID,
    changed,
    read_only,
    seed_store,
    snapshot,
    store_root,
)

_FLAG = "--read-only-storage"
_UPGRADE = "slayer storage upgrade"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("SLAYER_READ_ONLY_STORAGE", "SLAYER_INGEST_ON_STARTUP", "SLAYER_STORAGE",
                 "SLAYER_MCP_ALWAYS_LOAD_QUERY"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def started(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The kwargs of every ``create_app`` / ``create_mcp_server`` call, tagged by surface; no server runs."""
    calls: list[dict[str, Any]] = []

    def create_app(**kwargs: Any) -> str:
        calls.append({"surface": "rest", **kwargs})
        return "APP"

    class _Server:
        def run(self) -> None:
            return None

    def create_mcp_server(**kwargs: Any) -> _Server:
        calls.append({"surface": "mcp", **kwargs})
        return _Server()

    api = types.ModuleType("slayer.api.server")
    api.create_app = create_app  # type: ignore[attr-defined]
    mcp = types.ModuleType("slayer.mcp.server")
    mcp.create_mcp_server = create_mcp_server  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "slayer.api.server", api)
    monkeypatch.setitem(sys.modules, "slayer.mcp.server", mcp)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn())
    return calls


def _run(*args: str) -> CliResult:
    return run_cli_in_process(list(args), uncaught_exit=True)


def _one_error_line(result: CliResult) -> str:
    lines = [line for line in result.stderr.splitlines() if line.strip()]
    assert len(lines) == 1, result.stderr
    return lines[0]


async def _refuses_writes(storage: StorageBackend) -> None:
    with pytest.raises(ReadOnlyStorageError):
        await storage.set_datasource_priority([DS])


# --------------------------------------------------------------------------- #
# The flag and the environment variable
# --------------------------------------------------------------------------- #
class TestFlag:
    @pytest.mark.parametrize("command,surface", [("serve", "rest"), ("mcp", "mcp")])
    async def test_flag_starts_a_read_only_server(self, tmp_path: Path, started: list[dict[str, Any]],
                                                  command: str, surface: str) -> None:
        path = await seed_store("yaml", tmp_path)
        result = _run(command, _FLAG, "--storage", str(path))
        assert result.returncode == 0, result.stderr
        (call,) = started
        assert call["surface"] == surface
        assert call["read_only_storage"] is True
        await _refuses_writes(call["storage"])

    @pytest.mark.parametrize("command", ["serve", "mcp"])
    async def test_without_the_flag_the_server_writes(self, tmp_path: Path, started: list[dict[str, Any]],
                                                      command: str) -> None:
        path = await seed_store("yaml", tmp_path)
        assert _run(command, "--storage", str(path)).returncode == 0
        (call,) = started
        assert call["read_only_storage"] is False
        await call["storage"].set_datasource_priority([DS])

    @pytest.mark.parametrize("value", ["1", "true", "True", "YES", " yes "])
    @pytest.mark.parametrize("command", ["serve", "mcp"])
    async def test_env_var_starts_a_read_only_server(self, tmp_path: Path, started: list[dict[str, Any]],
                                                     monkeypatch: pytest.MonkeyPatch, command: str,
                                                     value: str) -> None:
        path = await seed_store("yaml", tmp_path)
        monkeypatch.setenv("SLAYER_READ_ONLY_STORAGE", value)
        assert _run(command, "--storage", str(path)).returncode == 0
        (call,) = started
        assert call["read_only_storage"] is True
        await _refuses_writes(call["storage"])

    @pytest.mark.parametrize("value", ["0", "false", "", "no"])
    async def test_falsy_env_var_leaves_the_server_writable(self, tmp_path: Path, started: list[dict[str, Any]],
                                                            monkeypatch: pytest.MonkeyPatch, value: str) -> None:
        path = await seed_store("yaml", tmp_path)
        monkeypatch.setenv("SLAYER_READ_ONLY_STORAGE", value)
        assert _run("mcp", "--storage", str(path)).returncode == 0
        (call,) = started
        assert call["read_only_storage"] is False

    async def test_sqlite_store_opens_read_only(self, tmp_path: Path, started: list[dict[str, Any]]) -> None:
        path = await seed_store("sqlite", tmp_path)
        assert _run("serve", _FLAG, "--storage", str(path)).returncode == 0
        (call,) = started
        await _refuses_writes(call["storage"])

    @pytest.mark.parametrize("command", ["pg-serve", "flight-serve"])
    def test_bi_protocol_servers_do_not_take_the_flag(self, command: str) -> None:
        result = _run(command, _FLAG)
        assert result.returncode == 2
        assert "unrecognized arguments" in result.stderr
        assert _FLAG in result.stderr

    @pytest.mark.parametrize("command", ["serve", "mcp"])
    def test_help_entry_names_the_store_not_the_databases(self, command: str) -> None:
        parser = cli._build_parser()
        sub = next(a for a in parser._actions if isinstance(a, cli.argparse._SubParsersAction)).choices[command]
        (action,) = [a for a in sub._actions if _FLAG in a.option_strings]
        text = " ".join((action.help or "").split())
        assert "--storage" in text
        assert "database" in text.lower()


# --------------------------------------------------------------------------- #
# Startup writes are refused before any storage opens
# --------------------------------------------------------------------------- #
class TestRefusedCombinations:
    @pytest.mark.parametrize("command", ["serve", "mcp"])
    @pytest.mark.parametrize("option", ["--demo", "--ingest-on-startup"])
    def test_refused_on_an_absent_store(self, tmp_path: Path, started: list[dict[str, Any]], command: str,
                                        option: str) -> None:
        absent = tmp_path / "absent"
        result = _run(command, option, _FLAG, "--storage", str(absent))
        assert result.returncode == 1
        line = _one_error_line(result)
        assert _FLAG in line
        assert option in line
        assert not absent.exists()
        assert started == []

    @pytest.mark.parametrize("command", ["serve", "mcp"])
    async def test_ingest_from_the_env_is_refused(self, tmp_path: Path, started: list[dict[str, Any]],
                                                  monkeypatch: pytest.MonkeyPatch, command: str) -> None:
        path = await seed_store("yaml", tmp_path)
        before = snapshot(store_root("yaml", tmp_path))
        monkeypatch.setenv("SLAYER_INGEST_ON_STARTUP", "1")
        result = _run(command, _FLAG, "--storage", str(path))
        assert result.returncode == 1
        line = _one_error_line(result)
        assert _FLAG in line
        assert "--ingest-on-startup" in line
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []
        assert started == []

    async def test_demo_with_the_env_var_is_refused(self, tmp_path: Path, started: list[dict[str, Any]],
                                                    monkeypatch: pytest.MonkeyPatch) -> None:
        path = await seed_store("sqlite", tmp_path)
        before = snapshot(store_root("sqlite", tmp_path))
        monkeypatch.setenv("SLAYER_READ_ONLY_STORAGE", "1")
        result = _run("mcp", "--demo", "--storage", str(path))
        assert result.returncode == 1
        line = _one_error_line(result)
        assert _FLAG in line
        assert "--demo" in line
        assert changed(before, snapshot(store_root("sqlite", tmp_path))) == []


# --------------------------------------------------------------------------- #
# Opening the store read-only
# --------------------------------------------------------------------------- #
def _flat_yaml_store(base: Path) -> Path:
    """A YAML store in the pre-v4 flat layout, which a writable open migrates."""
    store = base / "store"
    (store / "datasources").mkdir(parents=True)
    (store / "models").mkdir()
    (store / "datasources" / "warehouse.yaml").write_text(yaml.safe_dump(
        {"name": "warehouse", "type": "sqlite", "database": str(base / "live.db"), "version": 1}))
    (store / "models" / "orders.yaml").write_text(yaml.safe_dump({
        "version": 3, "name": "orders", "sql_table": "orders", "data_source": "warehouse",
        "columns": [{"name": "id", "type": "number", "primary_key": True}],
    }))
    return store


def _v3_sqlite_store(base: Path) -> Path:
    """A SQLite store with the v3 single-key ``models`` table, which a writable open migrates."""
    path = base / "store" / "slayer.db"
    path.parent.mkdir(parents=True)
    with transaction(str(path)) as conn:
        conn.execute("CREATE TABLE models (name TEXT PRIMARY KEY, data TEXT NOT NULL)")
        conn.execute("CREATE TABLE datasources (name TEXT PRIMARY KEY, data TEXT NOT NULL)")
        conn.execute("INSERT INTO models (name, data) VALUES (?, ?)", ("orders", json.dumps(
            {"version": 3, "name": "orders", "sql_table": "orders", "data_source": "warehouse"})))
    return path


class TestReadOnlyOpen:
    @pytest.mark.parametrize("command", ["serve", "mcp"])
    @pytest.mark.parametrize("name", ["absent", "absent.db"])
    def test_missing_store_is_refused(self, tmp_path: Path, started: list[dict[str, Any]], command: str,
                                      name: str) -> None:
        absent = tmp_path / name
        result = _run(command, _FLAG, "--storage", str(absent))
        assert result.returncode == 1
        assert str(absent) in _one_error_line(result)
        assert not absent.exists()
        assert started == []

    def test_pre_v4_yaml_layout_is_refused(self, tmp_path: Path, started: list[dict[str, Any]]) -> None:
        store = _flat_yaml_store(tmp_path)
        before = snapshot(store)
        result = _run("mcp", _FLAG, "--storage", str(store))
        assert result.returncode == 1
        assert _UPGRADE in _one_error_line(result)
        assert changed(before, snapshot(store)) == []
        assert started == []

    def test_sqlite_store_needing_a_schema_migration_is_refused(self, tmp_path: Path,
                                                                started: list[dict[str, Any]]) -> None:
        path = _v3_sqlite_store(tmp_path)
        before = snapshot(path.parent)
        result = _run("serve", _FLAG, "--storage", str(path))
        assert result.returncode == 1
        assert _UPGRADE in _one_error_line(result)
        assert changed(before, snapshot(path.parent)) == []
        assert started == []

    def test_legacy_flat_memories_file_is_refused(self, tmp_path: Path, started: list[dict[str, Any]]) -> None:
        store = tmp_path / "store"
        (store / "datasources").mkdir(parents=True)
        (store / "memories.yaml").write_text(yaml.safe_dump([{"id": 1, "learning": "old", "entities": []}]))
        before = snapshot(store)
        result = _run("serve", _FLAG, "--storage", str(store))
        assert result.returncode == 1
        assert _UPGRADE in _one_error_line(result)
        assert changed(before, snapshot(store)) == []

    async def test_current_store_opens_without_creating_anything(self, tmp_path: Path) -> None:
        """A current YAML store missing the directories a writable open creates still opens, untouched."""
        store = tmp_path / "store"
        (store / "datasources").mkdir(parents=True)
        before = snapshot(store)
        storage = read_only("yaml", store)
        assert await storage.list_datasources() == []
        assert await storage.list_memories() == []
        assert changed(before, snapshot(store)) == []

    @pytest.mark.parametrize("kind", ["yaml", "sqlite"])
    async def test_seeded_store_reads_as_written(self, tmp_path: Path, kind: str) -> None:
        path = await seed_store(kind, tmp_path)
        before = snapshot(store_root(kind, tmp_path))
        storage = read_only(kind, path)
        assert await storage.list_datasources() == [DS]
        assert set(await storage.list_datasets(DS)) >= {"orders", "customers", "customer_totals", "products"}
        assert (await storage.get_memory(MEMORY_ID)).learning == "orders.amount is in USD"
        assert await storage.get_datasource_priority() == [DS]
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    async def test_yaml_store_without_embeddings_file(self, tmp_path: Path) -> None:
        path = await seed_store("yaml", tmp_path)
        os.remove(path / "embeddings.db")
        before = snapshot(path)
        storage = read_only("yaml", path)
        assert await storage.list_embeddings(embedding_model_name="any-model") == []
        assert await storage.get_embedding(canonical_id=f"{DS}.orders", embedding_model_name="any-model") is None
        assert not (path / "embeddings.db").exists()
        assert changed(before, snapshot(path)) == []
