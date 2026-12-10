"""One schema identity: a schema travels as its catalog and name, never as text joining them; every schema
spelling a user types or SLayer prints is read and written by SLayer's identifier rule.

Behavioural half: a dotted schema round-trips through the CLI, MCP, REST and a persisted ``schema_name`` on DuckDB
and Postgres — ingest, the printed hint, paste it back, then drift reports and deletes nothing. Source half: the
token joiners and splitters are gone.
"""

from __future__ import annotations

import ast
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient

from slayer.api.server import create_app
from slayer.core.models import DatasourceConfig
from slayer.live_schema.schema_drift import WholeDatasetDelete
from slayer.live_schema.schema_scope import SchemaRef
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._dotted_schema import QUOTED, dotted_orders, seed_statements
from tests._dotted_schema_local import duck_datasource
from tests._engine_helpers import owned_query_engine
from tests._pg_helpers import pg_database

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

REPO = Path(__file__).resolve().parent.parent
#: Names of the retired joiners / splitters of schema text.
BANNED = frozenset({"schema_token", "schema_ref_from_token", "_ref_from_token"})
SURFACES = ["cli", "mcp", "rest"]


@contextmanager
def _postgres(proc: Any) -> Generator[DatasourceConfig]:
    with pg_database(proc, statements=["CREATE TABLE public.in_main (x INTEGER)", *seed_statements()],
                     name="ds") as ds:
        yield ds


@pytest.fixture(params=["duckdb", "postgres"])
def dotted_ds(request: pytest.FixtureRequest, tmp_path: Path) -> Generator[DatasourceConfig]:
    """A datasource on each backend whose default schema sits beside the seeded ``sales.v1``."""
    if request.param == "duckdb":
        yield duck_datasource(tmp_path / "db")
        return
    with _postgres(request.getfixturevalue("pg_proc")) as ds:
        yield ds


async def _rest_ingest(storage: YAMLStorage, body: dict[str, Any]) -> dict[str, Any]:
    app = create_app(storage=storage)
    async with app.router.lifespan_context(app), AsyncClient(transport=ASGITransport(app=app),
                                                             base_url="http://t") as http:
        response = await http.post("/ingest", json=body)
    assert response.status_code == 200, response.text
    return response.json()


async def _printed_hint(ds: DatasourceConfig, storage: YAMLStorage) -> str:
    """The other-schemas hint a default-scope ingest prints."""
    hint = (await _rest_ingest(storage, {"datasource": ds.name})).get("schema_hint")
    assert hint is not None
    return hint


async def _paste(surface: str, *, ds: DatasourceConfig, storage: YAMLStorage, store: str, spelling: str) -> None:
    if surface == "cli":
        result = run_cli_in_process(["ingest", "--datasource", ds.name, "--schema", spelling, "--storage", store])
        assert result.returncode == 0, result.stdout + result.stderr
    elif surface == "mcp":
        server = create_mcp_server(storage=storage)
        engine = getattr(server, "_slayer_engine")
        try:
            await server.call_tool(name="ingest_datasource", arguments={"datasource_name": ds.name, "schemas": spelling})
        finally:
            await engine.aclose()
            engine.close()
    else:
        await _rest_ingest(storage, {"datasource": ds.name, "schemas": [spelling]})


async def _no_drift(ds: DatasourceConfig, storage: YAMLStorage, store: str) -> None:
    async with owned_query_engine(storage=storage) as engine:
        entries = await engine.validate_datasets(data_source=ds.name)
    assert not [e for e in entries if isinstance(e, WholeDatasetDelete)], entries
    result = run_cli_in_process(["validate-datasets", "--datasource", ds.name, "--force-clean", "--yes",
                                 "--storage", store])
    assert result.returncode == 0, result.stdout + result.stderr
    await dotted_orders(storage, ds=ds)


@pytest.mark.parametrize("surface", SURFACES)
async def test_a_printed_spelling_round_trips(dotted_ds: DatasourceConfig, surface: str, tmp_path: Path) -> None:
    store = str(tmp_path / "store")
    storage = YAMLStorage(base_dir=store)
    await storage.save_datasource(dotted_ds)
    hint = await _printed_hint(dotted_ds, storage)
    assert QUOTED in hint, hint
    await _paste(surface, ds=dotted_ds, storage=storage, store=store, spelling=QUOTED)
    await dotted_orders(storage, ds=dotted_ds)
    await _no_drift(dotted_ds, storage, store)


async def test_a_persisted_spelling_round_trips(dotted_ds: DatasourceConfig, tmp_path: Path) -> None:
    ds = DatasourceConfig.model_validate({**dotted_ds.model_dump(), "schema_name": QUOTED})
    store = str(tmp_path / "store")
    storage = YAMLStorage(base_dir=store)
    await storage.save_datasource(ds)
    result = run_cli_in_process(["ingest", "--datasource", ds.name, "--storage", store])
    assert result.returncode == 0, result.stdout + result.stderr
    stored = await storage.get_datasource(ds.name)
    assert stored is not None
    assert stored.schema_name == QUOTED
    await dotted_orders(storage, ds=ds)
    await _no_drift(ds, storage, store)


def _named(tree: ast.AST) -> Generator[tuple[int, str]]:
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in BANNED:
            yield node.lineno, node.name
        elif isinstance(node, ast.Name) and node.id in BANNED:
            yield node.lineno, node.id
        elif isinstance(node, ast.Attribute) and node.attr in BANNED:
            yield node.lineno, node.attr
        elif isinstance(node, ast.alias) and node.name in BANNED:
            yield getattr(node, "lineno", 0), node.name


def test_no_code_joins_or_splits_schema_text() -> None:
    found = [f"{path.relative_to(REPO).as_posix()}:{line} {name}"
             for path in sorted((REPO / "slayer").rglob("*.py"))
             for line, name in _named(ast.parse(path.read_text(encoding="utf-8")))]
    assert found == []


def test_a_schema_ref_has_no_joined_token() -> None:
    assert not hasattr(SchemaRef, "token")
