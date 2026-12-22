"""``slayer compile`` test helpers: CLI runners, a store dry-run reference with an unreachable database, models."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
import sqlite3
from collections.abc import Callable, Generator, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, cast
from unittest import mock

import duckdb
import yaml
from pydantic import BaseModel

import slayer.cli
from slayer.core.models import DatasourceConfig
from slayer.database.client import SqlClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.importer import import_osi
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._ossie_case_scripts import QUERY, WIDE_TABLE
from tests._ossie_gate import TIER1

RETAIL = WIDE_TABLE / "retail" / "retail_model.ossie.yaml"
SCOTT = QUERY / "scott" / "scott_model.ossie.yaml"
#: The datasource type of each Tier-1 gate engine, in gate order.
GATE_DS_TYPE = {"tsql": "mssql"}
TIER1_TYPES = tuple(GATE_DS_TYPE.get(e, e) for e in TIER1)
REFERENCE_DS = "reference"
#: Connection fields each reference datasource needs to pass its type's save check.
_PLACEHOLDERS: dict[str, dict[str, Any]] = {
    "presto": {"host": "h", "username": "u"},
    "spark": {"host": "h", "username": "u"},
    "oracle": {"host": "h", "username": "u", "password": "p", "service_name": "s"},
    "redshift": {"host": "h", "database": "d", "username": "u", "password": "p"},
    "motherduck": {"region": "us-east-1", "password": "p", "database": "d"},
}
_DEFAULT_PLACEHOLDERS = {"host": "h", "database": "d"}
WARNING_PREFIX = "warning: "

# A model whose ``label`` and ``note`` declare no datatype; ``placed_at`` is a DateTime.
SHOP_MODEL = """\
version: 0.3.0.dev0
name: shop
datasets:
  - name: orders
    source: shop.orders
    primary_key: [id]
    fields:
      - name: id
        datatype: Integer
        expression: {sql: id}
      - name: placed_at
        datatype: DateTime
        expression: {sql: placed_at}
      - name: label
        expression: {sql: label}
      - name: note
        expression: {sql: note}
    metrics:
      - name: order_count
        datatype: Integer
        expression: {sql: COUNT(*)}
"""
TYPED_SHOP_MODEL = SHOP_MODEL.replace(
    "      - name: label\n        expression", "      - name: label\n        datatype: String\n        expression",
).replace("      - name: note\n        expression", "      - name: note\n        datatype: String\n        expression")
SHOP_LABELS = {"dimensions": ["orders.label"], "metrics": ["orders.order_count"]}
SHOP_TYPED_ONLY = {"dimensions": ["orders.id"], "metrics": ["orders.order_count"]}


def compile_cli(*args: str, stdin: str = "", env: dict[str, str] | None = None) -> CliResult:
    return run_cli_in_process(["compile", *args], stdin=stdin, env=env)


def error_lines(result: CliResult) -> list[str]:
    """stderr without its advisory lines."""
    return [line for line in result.stderr.splitlines() if line.strip() and not line.startswith(WARNING_PREFIX)]


def warning_lines(result: CliResult) -> list[str]:
    return [line for line in result.stderr.splitlines() if line.startswith(WARNING_PREFIX)]


def one_error_line(result: CliResult, *, code: int = 1) -> str:
    assert result.returncode == code, (result.returncode, result.stdout, result.stderr)
    lines = error_lines(result)
    assert len(lines) == 1, result.stderr
    return lines[0]


def sql_of(result: CliResult) -> str:
    """The SQL a successful compile printed."""
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip(), result.stderr
    assert not error_lines(result), result.stderr
    return result.stdout


def _error_head(line: str) -> str:
    """``OssieQueryError: <code>`` or ``Error: <class>``: the part of an error line no datasource name reaches."""
    return ": ".join(line.split(": ")[:2])


def outcome_problem(compiled: CliResult, reference: CliResult) -> str | None:
    """Why ``compiled`` is not ``reference``'s outcome: the same exit, stdout and error lines; a reference line naming
    its datasource is compared by its head, since compile names its scratch datasource itself."""
    got_lines, want_lines = error_lines(compiled), error_lines(reference)
    if len(got_lines) == len(want_lines):
        pairs = [(_error_head(g), _error_head(w)) if REFERENCE_DS in w else (g, w)
                 for g, w in zip(got_lines, want_lines)]
        got_lines, want_lines = [g for g, _ in pairs], [w for _, w in pairs]
    got = (compiled.returncode, compiled.stdout, got_lines)
    want = (reference.returncode, reference.stdout, want_lines)
    return None if got == want else f"compile gave {got}, the store dry run {want}"


class Reaches(BaseModel):
    """What an offline run reached that it must not: connection URLs, sockets, database files."""

    calls: list[str] = []


@contextlib.contextmanager
def no_connection() -> Generator[Reaches]:
    """Every connection URL, socket, DNS lookup and SQLite / DuckDB open recorded and refused."""
    reaches = Reaches()

    def refuse(label: str) -> Callable[..., Any]:
        def refused(*_args: Any, **_kwargs: Any) -> Any:
            reaches.calls.append(label)
            raise ConnectionRefusedError(f"an offline compile reached {label}")

        return refused

    with contextlib.ExitStack() as stack:
        for target, attribute in ((DatasourceConfig, "get_connection_string"), (socket.socket, "connect"),
                                  (socket.socket, "connect_ex"), (socket, "create_connection"),
                                  (socket, "getaddrinfo"), (sqlite3, "connect"), (duckdb, "connect")):
            stack.enter_context(mock.patch.object(target, attribute, refuse(f"{target.__name__}.{attribute}")))
        yield reaches


def tree(path: Path) -> dict[str, bytes]:
    """Every file under ``path`` and its bytes."""
    return {str(p.relative_to(path)): p.read_bytes() for p in sorted(path.rglob("*")) if p.is_file()}


def storage_env(storage: Path) -> dict[str, str]:
    """This process's environment with ``storage`` as the configured storage and usage reporting off."""
    return {**os.environ, "SLAYER_STORAGE": str(storage), "SLAYER_USAGE_REPORTING": "off", "DO_NOT_TRACK": "1"}


def write_model(directory: Path, text: str, *, name: str = "shop") -> Path:
    path = directory / f"{name}.ossie.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def write_datasource(directory: Path, fields: Mapping[str, Any], *, name: str = "target",
                     form: Literal["json", "yaml"] = "json") -> Path:
    path = directory / f"{name}.datasource.{form}"
    text = json.dumps(dict(fields)) if form == "json" else yaml.safe_dump(dict(fields), sort_keys=False)
    path.write_text(text, encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# The reference: a store dry run whose database cannot be reached
# --------------------------------------------------------------------------- #
class UnreachableClient:
    """Every call refuses as an unreachable database does; releasing and closing are no-ops."""

    def __getattr__(self, name: str) -> Callable[..., Any]:
        def refuse(*args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            raise ConnectionError(f"unreachable database ({name})")

        return refuse

    def close(self) -> None:
        return None

    async def aclose(self) -> None:
        return None

    async def release_local_connections(self) -> None:
        return None


def unreachable(datasource: DatasourceConfig) -> SqlClient:
    del datasource
    return cast(SqlClient, UnreachableClient())


class UnreachableEngine(SlayerQueryEngine):
    """A store engine whose every client is unreachable."""

    def __init__(self, storage: Any, **kwargs: Any) -> None:
        kwargs.pop("client_factory", None)
        super().__init__(storage, client_factory=unreachable, **kwargs)


def reference_datasource(ds_type: str, settings: Mapping[str, Any] | None = None) -> DatasourceConfig:
    return DatasourceConfig.model_validate({"name": REFERENCE_DS, "type": ds_type,
                                            **_PLACEHOLDERS.get(ds_type, _DEFAULT_PLACEHOLDERS), **(settings or {})})


async def _fill(base: Path, *, datasource: DatasourceConfig, models: Sequence[Path], reachable: bool = False) -> None:
    storage = YAMLStorage(base_dir=str(base))
    await storage.save_datasource(datasource)
    engine = SlayerQueryEngine(storage) if reachable else UnreachableEngine(storage)
    try:
        for model in models:
            result = await import_osi(storage=engine.storage, path=model, data_source=datasource.name, engine=engine)
            assert result.stored, result.render_report()
            assert not result.refused, result.render_report()
    finally:
        await engine.aclose()


def reference_store(base: Path, *, ds_type: str, models: Sequence[Path],
                    settings: Mapping[str, Any] | None = None) -> Path:
    """A YAML store under ``base``: one datasource of ``ds_type`` holding ``models``, imported as compile imports."""
    asyncio.run(_fill(base, datasource=reference_datasource(ds_type, settings), models=models))
    return base


def connected_store(base: Path, *, datasource: DatasourceConfig, models: Sequence[Path]) -> Path:
    """A YAML store under ``base`` holding ``datasource`` and ``models``, imported over its live database."""
    asyncio.run(_fill(base, datasource=datasource, models=models, reachable=True))
    return base


@contextlib.contextmanager
def unreachable_cli() -> Generator[None]:
    with mock.patch.object(slayer.cli, "SlayerQueryEngine", UnreachableEngine):
        yield


def store_dry_run(store: Path, *args: str, stdin: str = "", reachable: bool = False) -> CliResult:
    """``slayer query --dry-run`` over ``store``, its database unreachable unless ``reachable``."""
    argv = ["query", *args, "--storage", str(store), "--dry-run"]
    if reachable:
        return run_cli_in_process(argv, stdin=stdin)
    with unreachable_cli():
        return run_cli_in_process(argv, stdin=stdin)
