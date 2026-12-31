"""MCP query-tool response row cap: default 20-row cap, LIMIT push-down,
truncation notice via the warnings channel (spec: mcp/response-row-cap).

The single polymorphic ``query`` tool carries the cap for all
three input forms: a dataset name (run-by-name, capped response-side), a single
query object, and a multi-stage list (capped on the root/last stage)."""

from __future__ import annotations

import copy
import csv
import io
import json
import re
from pathlib import Path
from typing import Any

from slayer.core.enums import DataType
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.warnings import NormalizationWarning, ResponseTruncationWarning
from slayer.engine.query_engine import (
    FieldMetadata,
    ResponseAttributes,
    SlayerQueryEngine,
    SlayerResponse,
)
from slayer.mcp.server import create_mcp_server
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
import pytest

CAP = 20
NOTICE = f"showing first {CAP} rows — more rows exist"


def _make_db(workspace: Path, *, rows: int = 30) -> Path:
    db = workspace / "live.db"
    with transaction(db) as conn:
        conn.execute("CREATE TABLE nums (id INTEGER PRIMARY KEY, v INTEGER)")
        conn.executemany(
            "INSERT INTO nums (id, v) VALUES (?, ?)",
            [(i, i * 10) for i in range(1, rows + 1)],
        )
    return db


async def _seed_storage(workspace: Path) -> YAMLStorage:
    """A ``lite`` sqlite datasource with a 30-row ``nums`` dataset plus two
    stored query-backed datasets returning 25 (``qb_over``) and 20 (``qb_at_cap``) rows."""
    db = _make_db(workspace)
    storage = YAMLStorage(base_dir=str(workspace / "store"))
    await storage.save_datasource(DatasourceConfig(name="lite", type="sqlite", database=str(db)))
    await storage.save_dataset(SlayerDataset(
        name="nums", data_source="lite", source="nums",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="v", expression="v", datatype=DataType.INTEGER),
        ], primary_key=['id'],
    ))
    await storage.save_dataset(SlayerDataset(
        name="qb_over", data_source="lite",
        source_queries=[SlayerQuery(
            population="nums", dimensions=["nums.id"], filters=["nums.id <= 25"],
        )],
    ))
    await storage.save_dataset(SlayerDataset(
        name="qb_at_cap", data_source="lite",
        source_queries=[SlayerQuery(
            population="nums", dimensions=["nums.id"], filters=["nums.id <= 20"],
        )],
    ))
    return storage


async def _make_server(tmp_path: Path):
    storage = await _seed_storage(tmp_path)
    return create_mcp_server(storage=storage)


async def _call(server, *, name: str, arguments: dict[str, Any] | None = None) -> str:
    content_blocks = (await server.call_tool(name=name, arguments=arguments or {})).content
    return content_blocks[0].text


def _json_payload(text: str) -> Any:
    """Strict-decode the whole JSON output.

    Attributes ride inside the payload, so json output is a single
    ``json.loads``-able value with no trailing prose — this asserts that.
    """
    return json.loads(text)


def _json_after_plan(text: str) -> Any:
    return _json_payload(text.split("Query Plan:\n", 1)[1])


def _canned_response(n: int, *, warnings: list | None = None) -> SlayerResponse:
    return SlayerResponse(
        data=[{"nums.id": i} for i in range(1, n + 1)],
        columns=["nums.id"],
        sql="SELECT 1",
        warnings=warnings or [],
    )


def _patch_execute(monkeypatch: pytest.MonkeyPatch, *, make_response) -> None:
    """Replace engine execution with a canned-response factory."""
    async def fake_execute(self, *args: Any, **kwargs: Any) -> SlayerResponse:
        return make_response()

    monkeypatch.setattr(SlayerQueryEngine, "execute", fake_execute)


def _assert_truncated(payload: Any, *, rows: int = CAP) -> dict:
    """Payload is {"data", "warnings"} with ``rows`` rows and a last
    truncation warning; returns that warning entry."""
    assert isinstance(payload, dict), f"expected truncated shape, got {type(payload)}"
    assert len(payload["data"]) == rows
    warning = payload["warnings"][-1]
    assert warning["kind"] == "truncated"
    assert warning["returned_rows"] == rows
    return warning


def _assert_untruncated(payload: Any, *, rows: int) -> None:
    assert isinstance(payload, list), f"expected bare array, got {type(payload)}"
    assert len(payload) == rows


class TestDefaultCap:
    """Requirement: default row cap on MCP query responses."""

    async def test_uncapped_query_over_large_result(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "format": "json",
        })
        _assert_truncated(_json_payload(result))

    async def test_result_exactly_at_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "filters": ["nums.id <= 20"]},
            "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=20)

    async def test_result_one_past_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "filters": ["nums.id <= 21"]},
            "format": "json",
        })
        _assert_truncated(_json_payload(result))


class TestExplicitLimitTrusted:
    """Requirement: an explicit ``limit`` is trusted verbatim — no slice, no notice."""

    async def test_explicit_limit_honored(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "limit": 25},
            "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=25)

    async def test_explicit_small_limit(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "limit": 5},
            "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=5)

    async def test_rows_exceeding_explicit_limit_not_sliced(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The cap decision keys on caller args, never on the executed row count."""
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=lambda: _canned_response(30))
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "limit": 5},
            "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=30)

    async def test_explain_with_explicit_limit_untouched(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=lambda: _canned_response(25))
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "limit": 5},
            "explain": True, "format": "json",
        })
        _assert_untruncated(_json_after_plan(result), rows=25)


class TestPushDown:
    """Requirement: cap push-down into the generated query (cap + 1)."""

    async def test_dry_run_sql_carries_limit_21(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "dry_run": True,
        })
        assert "LIMIT 21" in result
        assert "LIMIT 20" not in result

    async def test_show_sql_carries_limit_21(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]},
            "show_sql": True, "format": "json",
        })
        assert "LIMIT 21" in result
        assert "LIMIT 20" not in result

    async def test_run_by_name_stored_sql_untouched(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": "qb_over", "dry_run": True,
        })
        assert "SQL:" in result
        assert "LIMIT" not in result.upper()


class TestRunByNameCap:
    """Requirement: run-by-name responses are capped response-side."""

    async def test_stored_query_above_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": "qb_over", "format": "json",
        })
        warning = _assert_truncated(_json_payload(result))
        # Uniform hint even though passing `limit` switches execution paths.
        assert "limit" in warning["hint"]

    async def test_stored_query_at_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": "qb_at_cap", "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=20)

    async def test_refined_query_above_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": "qb_over",
            "refine": {"filters": ["nums.id >= 2"], "order": [{"field": "nums.id", "direction": "asc"}]},
            "format": "json",
        })
        payload = _json_payload(result)
        _assert_truncated(payload)
        assert [row["nums.id"] for row in payload["data"]] == list(range(2, 22))

    async def test_refined_query_under_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": "qb_over", "refine": {"filters": ["nums.id >= 10"]}, "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=16)

    async def test_refined_sql_gets_no_pushed_limit(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": "qb_over", "refine": {"filters": ["nums.id >= 2"]}, "dry_run": True,
        })
        assert "SQL:" in result
        assert ">= 2" in result
        assert "LIMIT" not in result.upper()


class TestMultiStageCap:
    """Requirement: the multi-stage list form is capped by the root stage's limit only."""

    async def test_root_without_limit_capped(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": [{"population": "nums", "dimensions": ["nums.id"]}],
            "format": "json",
        })
        warning = _assert_truncated(_json_payload(result))
        assert "root" in warning["hint"]
        assert "limit" in warning["hint"]

    async def test_non_root_limit_does_not_lift_cap(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": [
                {"name": "base", "population": "nums",
                 "dimensions": ["nums.id"], "limit": 30},
                {"population": "base", "dimensions": ["base.id"]},
            ],
            "format": "json",
        })
        _assert_truncated(_json_payload(result))

    @pytest.mark.parametrize(("limit", "rows"), [(None, CAP), (25, 25)])
    async def test_a_set_query_root(self, tmp_path: Path, limit: int | None, rows: int) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": [
                {"name": "low", "population": "nums", "dimensions": ["nums.id"], "filters": ["nums.id <= 15"]},
                {"name": "high", "population": "nums", "dimensions": ["nums.id"], "filters": ["nums.id > 15"]},
                {"operation": "union", "inputs": ["low", "high"], **({"limit": limit} if limit else {})},
            ],
            "format": "json",
        })
        payload = _json_payload(result)
        if limit is None:
            _assert_truncated(payload, rows=rows)
        else:
            _assert_untruncated(payload, rows=rows)

    async def test_root_limit_trusted(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": [
                {"population": "nums", "dimensions": ["nums.id"], "limit": 25},
            ],
            "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=25)

    async def test_rows_exceeding_root_limit_not_sliced(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=lambda: _canned_response(30))
        result = await _call(server, name="query", arguments={
            "query": [
                {"population": "nums", "dimensions": ["nums.id"], "limit": 5},
            ],
            "format": "json",
        })
        _assert_untruncated(_json_payload(result), rows=30)

    async def test_root_dry_run_sql_carries_limit_21(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": [{"population": "nums", "dimensions": ["nums.id"]}],
            "dry_run": True,
        })
        assert "LIMIT 21" in result
        assert "LIMIT 20" not in result

    async def test_caller_dicts_not_mutated(self, tmp_path: Path) -> None:
        """Push-down must copy the root dict, not add ``limit`` to caller input."""
        server = await _make_server(tmp_path)
        # Direct closure call: the wire path would copy the dicts anyway.
        fn = server._tool_manager.get_tool("query").fn
        stages = [{"population": "nums", "dimensions": ["nums.id"]}]
        snapshot = copy.deepcopy(stages)
        await fn(query=stages, format="json")
        assert stages == snapshot


class TestNoticeRendering:
    """Requirement: truncation notice content and rendering in all formats."""

    async def test_markdown_notice(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]},
        })
        assert "Warnings:" in result
        assert NOTICE in result
        assert "limit" in result.split("Warnings:", 1)[1]
        # The Warnings block ends the output, notice last.
        assert NOTICE in result.rstrip().splitlines()[-1]
        assert result.index("Warnings:") > result.index("| ")
        table_lines = [ln for ln in result.splitlines() if ln.startswith("|")]
        assert len(table_lines) == 2 + CAP  # header + separator + rows

    async def test_csv_notice(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id", "nums.v"]}, "format": "csv",
        })
        lines = result.splitlines()
        assert lines[0].startswith("#")
        assert NOTICE in lines[0]
        data_lines = [ln for ln in lines if not ln.startswith("#")]
        rows = list(csv.reader(io.StringIO("\n".join(data_lines))))
        assert len(rows) == 1 + CAP  # header + rows
        assert all(len(r) == 2 for r in rows)

    async def test_json_notice(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "format": "json",
        })
        warning = _assert_truncated(_json_payload(result))
        assert "limit" in warning["hint"]

    async def test_coexists_with_other_warnings(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await _make_server(tmp_path)
        norm = NormalizationWarning(
            rule_id="R1", original="a", normalized="b", location="filter[0]",
        )
        _patch_execute(
            monkeypatch,
            make_response=lambda: _canned_response(25, warnings=[norm]),
        )
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "format": "json",
        })
        payload = _json_payload(result)
        _assert_truncated(payload)
        kinds = [w["kind"] for w in payload["warnings"]]
        assert kinds == ["normalization", "truncated"]

        md = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]},
        })
        assert "[R1]" in md
        assert NOTICE in md
        assert md.index("[R1]") < md.index(NOTICE)

        csv_out = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "format": "csv",
        })
        comment_lines = [ln for ln in csv_out.splitlines() if ln.startswith("#")]
        assert len(comment_lines) == 2
        assert "[R1]" in comment_lines[0]
        assert NOTICE in comment_lines[1]

    async def test_markdown_notice_trails_attributes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Field attributes render before the trailing Warnings block, so the
        notice stays last even when the response carries metadata."""
        server = await _make_server(tmp_path)
        attrs = ResponseAttributes(dimensions={"nums.id": FieldMetadata(label="ID")})
        _patch_execute(
            monkeypatch,
            make_response=lambda: SlayerResponse(
                data=[{"nums.id": i} for i in range(1, 25)],
                columns=["nums.id"], sql="SELECT 1", attributes=attrs,
            ),
        )
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]},
        })
        assert "Dimension attributes:" in result
        assert result.index("Dimension attributes:") < result.index("Warnings:")
        assert NOTICE in result.rstrip().splitlines()[-1]

    def test_union_round_trip(self) -> None:
        resp = SlayerResponse(
            data=[],
            warnings=[ResponseTruncationWarning(
                returned_rows=CAP, hint="pass a higher 'limit'",
            )],
        )
        parsed = SlayerResponse.model_validate_json(resp.model_dump_json())
        warning = parsed.warnings[0]
        assert isinstance(warning, ResponseTruncationWarning)
        assert warning.kind == "truncated"
        assert warning.returned_rows == CAP
        assert warning.hint == "pass a higher 'limit'"


class TestAttributesMachineSafe:
    """Requirement: field attributes never break machine formats —
    embedded in the json payload, leading `#` comment lines for csv (never
    trailing prose that would fail ``json.loads`` or skew the CSV column count)."""

    @staticmethod
    def _with_attributes() -> SlayerResponse:
        attrs = ResponseAttributes(
            dimensions={"nums.id": FieldMetadata(label="ID")},
            metrics={"nums._count": FieldMetadata(
                label="Count", format=NumberFormat(type=NumberFormatType.INTEGER),
            )},
        )
        return SlayerResponse(
            data=[{"nums.id": i, "nums._count": 1} for i in range(1, 4)],
            columns=["nums.id", "nums._count"], sql="SELECT 1", attributes=attrs,
        )

    async def test_json_payload_strict_parseable_with_attributes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=self._with_attributes)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "format": "json",
        })
        payload = json.loads(result)  # strict: raises if attributes trail the payload
        assert isinstance(payload, dict)
        assert len(payload["data"]) == 3
        assert payload["attributes"]["dimensions"]["nums.id"]["label"] == "ID"
        assert payload["attributes"]["metrics"]["nums._count"]["label"] == "Count"

    async def test_csv_attributes_are_leading_comments(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=self._with_attributes)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "format": "csv",
        })
        lines = result.splitlines()
        comment_lines = [ln for ln in lines if ln.startswith("#")]
        assert any("Dimension attributes:" in ln for ln in comment_lines)
        assert any("Metric attributes:" in ln for ln in comment_lines)
        data_lines = [ln for ln in lines if not ln.startswith("#")]
        rows = list(csv.reader(io.StringIO("\n".join(data_lines))))
        assert len(rows) == 1 + 3  # header + rows, uniform column count
        assert all(len(r) == 2 for r in rows)

    @classmethod
    def _dry_run_response(cls) -> SlayerResponse:
        return cls._with_attributes().model_copy(update={
            "data": [], "population": "nums", "population_inferred": True,
            "warnings": [ResponseTruncationWarning(returned_rows=CAP, hint="h")],
        })

    async def _dry_run(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str) -> str:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=self._dry_run_response)
        return await _call(server, name="query", arguments={
            "query": {"dimensions": ["nums.id"]}, "dry_run": True, "format": fmt,
        })

    async def test_dry_run_json_carries_attributes_and_population(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        payload = json.loads(await self._dry_run(tmp_path, monkeypatch, "json"))
        assert payload["sql"] == "SELECT 1"
        assert payload["attributes"]["metrics"]["nums._count"]["label"] == "Count"
        assert payload["population"] == "nums"
        assert payload["population_inferred"] is True

    async def test_dry_run_csv_carries_attributes_and_population_as_leading_comments(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        head, sql = (await self._dry_run(tmp_path, monkeypatch, "csv")).split("SQL:\n")
        comments = head.splitlines()
        assert sql == "SELECT 1"
        assert all(ln.startswith("#") for ln in comments)
        assert "# population: nums (inferred)" in comments
        assert "# Metric attributes:" in comments

    async def test_dry_run_markdown_carries_attributes_and_population_after_the_sql(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        text = await self._dry_run(tmp_path, monkeypatch, "markdown")
        assert text.startswith("SQL:\nSELECT 1\n\n")
        body, _, warnings_block = text.partition("\n\nWarnings:\n")
        assert "Metric attributes:" in body
        assert "Population: nums (inferred)" in body
        assert NOTICE in warnings_block

    async def test_json_bare_array_without_attributes_or_warnings(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """No attributes and no warnings still yields a bare array (back-compat)."""
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=lambda: _canned_response(3))
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"], "limit": 5},
            "format": "json",
        })
        assert isinstance(json.loads(result), list)


class TestExplainDryRun:
    """Requirement: an explain plan and a dry run are never cut."""

    async def test_large_explain_plan_returned_whole(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=lambda: _canned_response(25))
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]},
            "explain": True, "format": "json",
        })
        _assert_untruncated(_json_after_plan(result), rows=25)

    @pytest.mark.parametrize("fmt", ["markdown", "csv"])
    async def test_large_explain_plan_whole_as_text(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str,
    ) -> None:
        server = await _make_server(tmp_path)
        _patch_execute(monkeypatch, make_response=lambda: _canned_response(25))
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]},
            "explain": True, "format": fmt,
        })
        plan = result.split("Query Plan:\n", 1)[1]
        assert [n for n in range(1, 26) if not re.search(rf"\b{n}\b", plan)] == []
        assert NOTICE not in result
        assert "Warnings:" not in result
        assert "# warning" not in result

    async def test_dry_run_never_truncates(self, tmp_path: Path) -> None:
        server = await _make_server(tmp_path)
        result = await _call(server, name="query", arguments={
            "query": {"population": "nums", "dimensions": ["nums.id"]}, "dry_run": True,
        })
        assert "SQL:" in result
        assert "truncated" not in result
        assert "Warnings:" not in result
