"""Spec: mcp/response-row-cap › A response is capped at 20,000 characters; › Truncation notice content and rendering
(a size cut states the total)."""

from __future__ import annotations

import csv
import io
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.warnings import ResponseTruncationWarning
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.mcp.server import create_mcp_server
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._list_fix_fixtures import list_engine

CEILING = 20_000
WIDE_ROWS = 1000
FORMATS = ("markdown", "csv", "json")
STATEMENT = f"SELECT id, txt FROM wide ORDER BY id LIMIT {WIDE_ROWS}"
NATIVE = {"population": "wide", "dimensions": ["wide.id", "wide.txt"], "limit": WIDE_ROWS}
LONG_SQL = "SELECT '" + "x" * 25_000 + "' AS pad"
#: The engine method each flavour's ``query`` tool runs.
ENGINE_METHOD = {"json": "execute", "sql": "execute_slayer_sql"}
#: Each flavour's query, with its own limit and with none.
LIMITED = {"json": {"query": NATIVE}, "sql": {"sql": STATEMENT}}
UNLIMITED = {"json": {"query": {"population": "wide", "dimensions": ["wide.id", "wide.txt"]}},
             "sql": {"sql": "SELECT id, txt FROM wide ORDER BY id"}}
#: On the list fixture (DuckDB): a query whose plan prints more than 20,000 characters.
BIG_PLAN = {"json": {"query": {"population": "customers", "dimensions": ["customers.tags.value"],
                               "metrics": [{"metric": "count(customers.*)", "alias": "n"}]}},
            "sql": {"sql": "SELECT customers.tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1"}}


def _text(i: int, width: int) -> str:
    return f"{i:05d}-" + "w" * width


async def _storage(base: Path) -> YAMLStorage:
    """``wide``: 1000 rows of about 50 characters; ``huge``: 30 rows of about 1500."""
    db = base / "live.db"
    with transaction(db) as conn:
        for table, rows, width in (("wide", WIDE_ROWS, 40), ("huge", 30, 1500)):
            conn.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, txt TEXT)")
            conn.executemany(f"INSERT INTO {table} (id, txt) VALUES (?, ?)",
                             [(i, _text(i, width)) for i in range(1, rows + 1)])
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name="lite", type="sqlite", database=str(db)))
    for table in ("wide", "huge"):
        await storage.save_dataset(SlayerDataset(
            name=table, data_source="lite", source=table, primary_key=["id"],
            fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                    DatasetField(name="txt", datatype=DataType.STRING)]))
    return storage


@pytest_asyncio.fixture
async def servers(tmp_path: Path) -> AsyncIterator[dict[str, Any]]:
    storage = await _storage(tmp_path)
    built = {flavor: create_mcp_server(storage=storage, flavor=flavor) for flavor in ("json", "sql")}
    yield built
    for server in built.values():
        await getattr(server, "_slayer_engine").aclose()


async def _call(server: Any, **arguments: Any) -> str:
    return (await server.call_tool(name="query", arguments=arguments)).content[0].text


def _canned(rows: int, *, sql: str = "SELECT 1", width: int = 40) -> SlayerResponse:
    return SlayerResponse(data=[{"wide.id": i, "wide.txt": _text(i, width)} for i in range(1, rows + 1)],
                          columns=["wide.id", "wide.txt"], sql=sql)


def _patch_execute(monkeypatch: pytest.MonkeyPatch, response: SlayerResponse, *, method: str = "execute") -> None:
    async def fake_execute(self: Any, *args: Any, **kwargs: Any) -> SlayerResponse:
        return response.model_copy(deep=True)

    monkeypatch.setattr(SlayerQueryEngine, method, fake_execute)


class Reply:
    """One formatted reply: its rows' first cells and its warning texts, in order."""

    def __init__(self, text: str, fmt: str, *, after: str | None = None) -> None:
        self.text = text
        body = text.split(after, 1)[1] if after is not None else text
        if fmt == "json":
            payload = json.loads(body)
            data = payload if isinstance(payload, list) else payload["data"]
            self.ids = [next(iter(row.values())) for row in data]
            self.warnings = [json.dumps(w) for w in ([] if isinstance(payload, list) else payload.get("warnings", []))]
            self.truncations = [w for w in ([] if isinstance(payload, list) else payload.get("warnings", []))
                                if w["kind"] == "truncated"]
        elif fmt == "csv":
            lines = body.splitlines()
            data = [ln for ln in lines if not ln.startswith("#")]
            parsed = list(csv.reader(io.StringIO("\n".join(data))))[1:]
            self.ids = [int(r[0]) for r in parsed]
            self.warnings = [ln for ln in lines if ln.startswith("#")]
            assert len({len(r) for r in parsed}) <= 1
        else:
            table = [ln for ln in body.splitlines() if ln.startswith("|")][2:]
            self.ids = [int(ln.strip("|").split("|")[0].strip()) for ln in table]
            self.warnings = body.split("Warnings:", 1)[1].strip().splitlines() if "Warnings:" in body else []

    @property
    def notice(self) -> str:
        assert self.warnings, self.text[-500:]
        return self.warnings[-1]


def _assert_size_cut(reply: Reply, *, page: str, total: int | None = WIDE_ROWS) -> None:
    assert len(reply.text) <= CEILING, len(reply.text)
    assert reply.ids, "no row kept"
    assert reply.ids == list(range(1, len(reply.ids) + 1)), reply.ids[:5]
    notice = reply.notice
    assert str(len(reply.ids)) in notice, notice
    if total is not None:
        assert str(total) in notice, notice
    assert "20,000" in notice or "20000" in notice, notice
    assert page in notice, notice
    assert sum("20,000" in w or "20000" in w for w in reply.warnings) == 1, reply.warnings


@pytest.mark.parametrize("fmt", FORMATS)
async def test_an_explicit_limit_over_the_ceiling(servers: dict[str, Any], fmt: str) -> None:
    text = await _call(servers["sql"], sql=STATEMENT, format=fmt)
    reply = Reply(text, fmt)
    _assert_size_cut(reply, page="OFFSET")
    assert len(reply.ids) < WIDE_ROWS


@pytest.mark.parametrize("fmt", FORMATS)
async def test_a_native_query_over_the_ceiling(servers: dict[str, Any], fmt: str) -> None:
    reply = Reply(await _call(servers["json"], query=NATIVE, format=fmt), fmt)
    _assert_size_cut(reply, page="offset")
    assert "OFFSET" not in reply.notice, reply.notice


async def test_a_size_cut_carries_one_notice_with_its_total(servers: dict[str, Any]) -> None:
    reply = Reply(await _call(servers["sql"], sql=STATEMENT, format="json"), "json")
    (cut,) = reply.truncations
    assert cut["returned_rows"] == len(reply.ids)
    assert cut["total_rows"] == WIDE_ROWS


async def test_a_reply_within_the_ceiling(servers: dict[str, Any]) -> None:
    text = await _call(servers["sql"], sql="SELECT id, txt FROM wide ORDER BY id LIMIT 10", format="json")
    assert json.loads(text) == [{"id": i, "txt": _text(i, 40)} for i in range(1, 11)]


async def test_both_caps(servers: dict[str, Any]) -> None:
    text = await _call(servers["sql"], sql="SELECT id, txt FROM huge ORDER BY id", format="json")
    reply = Reply(text, "json")
    assert len(text) <= CEILING, len(text)
    assert 0 < len(reply.ids) < 20, reply.ids
    (cut,) = reply.truncations
    assert cut["returned_rows"] == len(reply.ids)
    assert cut.get("total_rows") is None


@pytest.mark.parametrize("fmt", FORMATS)
async def test_both_caps_in_every_format(servers: dict[str, Any], fmt: str) -> None:
    text = await _call(servers["sql"], sql="SELECT id, txt FROM huge ORDER BY id", format=fmt)
    reply = Reply(text, fmt)
    assert len(text) <= CEILING, len(text)
    assert 0 < len(reply.ids) < 20
    assert "showing first 20 rows" not in text


@pytest.mark.parametrize("fmt", FORMATS)
async def test_fixed_content_over_the_ceiling(servers: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
                                              fmt: str) -> None:
    _patch_execute(monkeypatch, _canned(5, sql=LONG_SQL))
    text = await _call(servers["json"], query={**NATIVE, "limit": 5}, format=fmt, show_sql=True)
    reply = Reply(text, fmt, after=f"{LONG_SQL}\n\n")
    assert reply.ids == []
    assert "20,000" in reply.notice or "20000" in reply.notice, reply.notice
    if fmt == "json":
        assert len(reply.truncations) == 1


async def test_a_dry_run_is_never_cut(servers: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_execute(monkeypatch, SlayerResponse(data=[], columns=[], sql=LONG_SQL))
    text = await _call(servers["json"], query=NATIVE, dry_run=True)
    assert LONG_SQL in text
    assert "truncated" not in text
    assert "Warnings:" not in text


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("flavour", ["json", "sql"])
async def test_a_dry_run_is_never_cut_in_any_format(servers: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
                                                    flavour: str, fmt: str) -> None:
    _patch_execute(monkeypatch, SlayerResponse(data=[], columns=[], sql=LONG_SQL), method=ENGINE_METHOD[flavour])
    text = await _call(servers[flavour], dry_run=True, format=fmt, **UNLIMITED[flavour])
    assert LONG_SQL.replace('"', '\\"') in text or LONG_SQL in text
    assert "truncated" not in text
    assert "20,000" not in text


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("canned", [_canned(WIDE_ROWS), _canned(5, sql=LONG_SQL)], ids=["long plan", "long sql"])
@pytest.mark.parametrize("asked", [LIMITED, UNLIMITED], ids=["limit", "no limit"])
@pytest.mark.parametrize("flavour", ["json", "sql"])
async def test_an_explain_reply_is_never_cut(servers: dict[str, Any], monkeypatch: pytest.MonkeyPatch, flavour: str,
                                             asked: dict[str, dict[str, Any]], canned: SlayerResponse,
                                             fmt: str) -> None:
    _patch_execute(monkeypatch, canned, method=ENGINE_METHOD[flavour])
    text = await _call(servers[flavour], explain=True, format=fmt, **asked[flavour])
    reply = Reply(text, fmt, after="Query Plan:\n")
    assert len(text) > CEILING
    assert reply.ids == list(range(1, len(canned.data) + 1))
    assert reply.warnings == []


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("flavour", ["json", "sql"])
async def test_a_real_plan_over_the_ceiling_is_whole(tmp_path: Path, flavour: str, fmt: str) -> None:
    async with list_engine(tmp_path) as engine:
        server = create_mcp_server(storage=engine.storage, flavor=flavour)
        try:
            text = await _call(server, explain=True, format=fmt, **BIG_PLAN[flavour])
        finally:
            await getattr(server, "_slayer_engine").aclose()
    assert len(text) > CEILING
    assert "truncated" not in text
    assert [ln for ln in text.splitlines() if "20,000" in ln or "20000" in ln] == []


def test_total_rows_round_trips_through_the_union() -> None:
    response = SlayerResponse(data=[], warnings=[ResponseTruncationWarning(returned_rows=7, hint="h", total_rows=1000)])
    (warning,) = SlayerResponse.model_validate_json(response.model_dump_json()).warnings
    assert isinstance(warning, ResponseTruncationWarning)
    assert (warning.returned_rows, warning.total_rows) == (7, 1000)
    assert "1000" in warning.human_message()
    assert ResponseTruncationWarning(returned_rows=7, hint="h").total_rows is None
