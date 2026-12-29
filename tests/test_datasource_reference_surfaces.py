"""Surfaces keep a datasource's ``${NAME}`` references on save, and report an unset one where they connect.

Spec: storage/datasource-references › Saving stores every value as given; An unset variable fails where a connection
is made.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import open_connection, transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._compile_fixtures import compile_cli, error_lines, one_error_line

DS = "warehouse"
PW_VALUE = "pw-value-never-stored-7f3a"
SCHEMA_DESCRIPTION = "Orders placed in the shop."
StoreKind = Literal["yaml", "sqlite"]
_SHOP = """\
version: 0.3.0.dev0
name: shop
datasets:
  - name: orders
    source: shop.orders
    primary_key: [order_id]
    fields:
      - {name: order_id, datatype: Integer, expression: {sql: order_id}}
      - {name: amount, datatype: Float, expression: {sql: amount}}
    metrics:
      - {name: revenue, expression: {sql: SUM(amount)}}
"""


class _Store:
    """A storage backend, its location for ``--storage``, and its raw stored content."""

    def __init__(self, *, kind: StoreKind, root: Path) -> None:
        self.kind = kind
        self.root = root
        self.location = str(root) if kind == "yaml" else str(root / "slayer.db")
        self.backend: StorageBackend = (
            YAMLStorage(base_dir=self.location) if kind == "yaml" else SQLiteStorage(db_path=self.location)
        )

    def document(self, name: str) -> dict[str, Any]:
        """The datasource as stored, read past the backend."""
        if self.kind == "yaml":
            return yaml.safe_load((self.root / "datasources" / f"{name}.yaml").read_text(encoding="utf-8"))
        with open_connection(self.location, read_only=True) as conn:
            row = conn.execute("SELECT data FROM datasources WHERE name = ?", (name,)).fetchone()
        return json.loads(row[0])

    def raw_bytes(self) -> bytes:
        """Every stored file's bytes."""
        return b"".join(p.read_bytes() for p in sorted(self.root.rglob("*")) if p.is_file())


def _make_store(*, kind: StoreKind, tmp_path: Path) -> _Store:
    root = tmp_path / "store"
    root.mkdir()
    return _Store(kind=kind, root=root)


@pytest.fixture(params=["yaml", "sqlite"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> _Store:
    return _make_store(kind=request.param, tmp_path=tmp_path)


@pytest.fixture
def yaml_store(tmp_path: Path) -> _Store:
    return _make_store(kind="yaml", tmp_path=tmp_path)


@pytest.fixture
def shop_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A SQLite database with one table; ``DB_PATH`` names it and ``PW`` is set."""
    path = tmp_path / "shop.db"
    with transaction(str(path)) as conn:
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount REAL)")
        conn.execute("INSERT INTO orders VALUES (1, 9.5)")
    monkeypatch.setenv("DB_PATH", str(path))
    monkeypatch.setenv("PW", PW_VALUE)
    return path


@pytest.fixture
def described_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every schema reads with ``SCHEMA_DESCRIPTION``."""

    async def schema_description(  # NOSONAR(S7503) — replaces a coroutine method
        self: SlayerSQLClient, schema: str | None, configured_schema: str | None,
    ) -> str | None:
        del self, schema, configured_schema
        return SCHEMA_DESCRIPTION

    monkeypatch.setattr(SlayerSQLClient, "schema_description", schema_description)


@pytest.fixture
def unset_pw(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("UNSET_PW", raising=False)


def _referenced(**extra: Any) -> DatasourceConfig:
    return DatasourceConfig.model_validate(
        {"name": DS, "type": "sqlite", "database": "${DB_PATH}", "password": "${PW}", **extra},
    )


async def _call(mcp: Any, *, name: str, arguments: dict[str, Any]) -> str:
    return (await mcp.call_tool(name=name, arguments=arguments)).content[0].text


def _assert_filled_with_references(store: _Store, *, references: dict[str, str]) -> None:
    stored = store.document(DS)
    assert stored.get("description") == SCHEMA_DESCRIPTION, stored
    for field, reference in references.items():
        assert stored.get(field) == reference, (field, stored)
    assert PW_VALUE.encode() not in store.raw_bytes()


# --------------------------------------------------------------------------- #
# Saving stores every value as given
# --------------------------------------------------------------------------- #
async def test_a_description_edit_keeps_the_password_reference(store: _Store, shop_db: Path) -> None:
    del shop_db
    await store.backend.save_datasource(_referenced(description="old"))
    mcp = create_mcp_server(storage=store.backend)
    reply = await _call(mcp, name="edit_datasource", arguments={"name": DS, "description": "new description"})
    assert "updated" in reply.lower(), reply
    stored = store.document(DS)
    assert stored.get("description") == "new description", stored
    assert stored.get("password") == "${PW}", stored
    assert stored.get("database") == "${DB_PATH}", stored
    assert PW_VALUE.encode() not in store.raw_bytes()


async def test_an_ingestions_description_keeps_the_references_cli_ingest(
    store: _Store, shop_db: Path, described_schema: None,
) -> None:
    del shop_db, described_schema
    await store.backend.save_datasource(_referenced())
    result = run_cli_in_process(["ingest", "--datasource", DS, "--storage", store.location])
    assert result.returncode == 0, (result.stdout, result.stderr)
    _assert_filled_with_references(store, references={"password": "${PW}", "database": "${DB_PATH}"})


def test_an_ingestions_description_keeps_the_references_cli_datasources_create(
    store: _Store, shop_db: Path, described_schema: None,
) -> None:
    del shop_db, described_schema
    result = run_cli_in_process(
        ["datasources", "--storage", store.location, "create", "sqlite:///${DB_PATH}", "--name", DS,
         "--ingest", "--yes"],
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    stored = store.document(DS)
    assert stored.get("description") == SCHEMA_DESCRIPTION, stored
    assert stored.get("connection_string") == "sqlite:///${DB_PATH}", stored


async def test_an_ingestions_description_keeps_the_references_rest_ingest(
    store: _Store, shop_db: Path, described_schema: None,
) -> None:
    del shop_db, described_schema
    await store.backend.save_datasource(_referenced())
    resp = TestClient(create_app(storage=store.backend)).post("/ingest", json={"datasource": DS})
    assert resp.status_code == 200, resp.text
    _assert_filled_with_references(store, references={"password": "${PW}", "database": "${DB_PATH}"})


async def test_an_ingestions_description_keeps_the_references_mcp_ingest_datasource(
    store: _Store, shop_db: Path, described_schema: None,
) -> None:
    del shop_db, described_schema
    await store.backend.save_datasource(_referenced())
    mcp = create_mcp_server(storage=store.backend)
    await _call(mcp, name="ingest_datasource", arguments={"datasource_name": DS})
    _assert_filled_with_references(store, references={"password": "${PW}", "database": "${DB_PATH}"})


async def test_an_ingestions_description_keeps_the_references_mcp_create_datasource(
    store: _Store, shop_db: Path, described_schema: None,
) -> None:
    del shop_db, described_schema
    mcp = create_mcp_server(storage=store.backend)
    reply = await _call(mcp, name="create_datasource", arguments={
        "name": DS, "type": "sqlite", "database": "${DB_PATH}", "password": "${PW}",
    })
    assert "connection test failed" not in reply, reply
    _assert_filled_with_references(store, references={"password": "${PW}", "database": "${DB_PATH}"})


# --------------------------------------------------------------------------- #
# An unset variable fails where a connection is made
# --------------------------------------------------------------------------- #
async def test_describe_reports_a_failed_connection(yaml_store: _Store, shop_db: Path, unset_pw: None) -> None:
    del unset_pw
    await yaml_store.backend.save_datasource(DatasourceConfig(
        name=DS, type="sqlite", database=str(shop_db), password="${UNSET_PW}",
    ))
    mcp = create_mcp_server(storage=yaml_store.backend)
    reply = await _call(mcp, name="describe_datasource", arguments={"name": DS})
    assert f"Datasource: {DS}" in reply, reply
    assert "Type: sqlite" in reply, reply
    assert f"Database: {shop_db}" in reply, reply
    _, sep, failure = reply.partition("Connection: FAILED")
    assert sep, reply
    assert DS in failure, reply
    assert "UNSET_PW" in failure, reply


async def test_ingest_over_rest_through_sqlite_storage(tmp_path: Path, shop_db: Path, unset_pw: None) -> None:
    del unset_pw
    store = _make_store(kind="sqlite", tmp_path=tmp_path)
    await store.backend.save_datasource(DatasourceConfig(
        name=DS, type="sqlite", database=str(shop_db), password="${UNSET_PW}",
    ))
    resp = TestClient(create_app(storage=store.backend)).post("/ingest", json={"datasource": DS})
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert DS in detail, detail
    assert "UNSET_PW" in detail, detail


async def test_datasources_test_reports_an_unset_variable_as_failed(
    yaml_store: _Store, shop_db: Path, unset_pw: None,
) -> None:
    del unset_pw
    await yaml_store.backend.save_datasource(DatasourceConfig(
        name=DS, type="sqlite", database=str(shop_db), password="${UNSET_PW}",
    ))
    result = run_cli_in_process(["datasources", "--storage", yaml_store.location, "test", DS])
    assert result.returncode != 0, (result.stdout, result.stderr)
    assert "FAILED" in result.stderr, result.stderr
    assert DS in result.stderr, result.stderr
    assert "UNSET_PW" in result.stderr, result.stderr


def test_compile_connect_names_the_file_and_every_unset_variable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("UNSET_HOST", raising=False)
    monkeypatch.delenv("UNSET_PW", raising=False)
    (tmp_path / "warehouse.yaml").write_text(
        "type: postgres\nhost: ${UNSET_HOST}\ndatabase: shop\nusername: u\npassword: ${UNSET_PW}\n", encoding="utf-8",
    )
    model = tmp_path / "shop.ossie.yaml"
    model.write_text(_SHOP, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    result = compile_cli("--model", str(model), "--datasource", "warehouse.yaml", "--connect",
                         "--json", json.dumps({"metrics": ["orders.revenue"]}))
    line = one_error_line(result)
    assert "--datasource warehouse.yaml" in line, line
    assert "UNSET_HOST" in line, line
    assert "UNSET_PW" in line, line
    assert error_lines(result) == [line]

