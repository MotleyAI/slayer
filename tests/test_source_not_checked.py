"""A source that cannot be bound is a report-only ``source_not_checked`` finding, never drift (spec: models/schema-drift
› A source that cannot be bound is reported as not checked)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.live_schema.schema_drift import REPORT_ONLY_FINDINGS, SourceNotCheckedFinding
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._parameterized_source_fixtures import DS, FX, deletes, fx_dataset, fx_engine, not_checked, report

STRING = "SELECT * FROM fx WHERE currency = '{currency}'"
BARE = "SELECT * FROM fx WHERE rate > {min_rate}"
SOURCES = [pytest.param(STRING, "currency", id="string-literal"), pytest.param(BARE, "min_rate", id="bare")]
KEYS = {"finding", "dataset_name", "data_source", "detail", "summary"}


def test_the_finding_is_report_only() -> None:
    assert SourceNotCheckedFinding in REPORT_ONLY_FINDINGS


@pytest.mark.parametrize(("source", "variable"), SOURCES)
async def test_an_undefaulted_variable_is_not_checked(tmp_path: Path, source: str, variable: str) -> None:
    async with fx_engine(tmp_path, fx_dataset(source)) as (engine, _):
        entries = await report(engine)
    (finding,) = not_checked(entries)
    assert set(finding) == KEYS, finding
    assert (finding["dataset_name"], finding["data_source"]) == (FX, DS)
    assert variable in finding["detail"]
    assert finding["summary"]
    assert deletes(entries) == []


async def test_a_source_that_binds_is_not_listed(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset(STRING, query_variables={"currency": "EUR"})) as (engine, _):
        assert not_checked(await report(engine)) == []


async def test_mcp_and_rest_return_the_finding_as_json(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset(BARE)) as (engine, _):
        mcp = json.loads(await mcp_text(engine.storage, "validate_datasets", data_source=DS))
        rest = TestClient(create_app(storage=engine.storage)).post("/validate-datasets", json={"data_source": DS})
    assert rest.status_code == 200, rest.text
    for entries in (mcp, rest.json()):
        (finding,) = not_checked(entries)
        assert set(finding) == KEYS, finding
        assert "min_rate" in finding["detail"]


def _cli(tmp_path: Path, *args: str) -> Any:
    return run_cli_in_process(["validate-datasets", "--datasource", DS, *args, "--storage", str(tmp_path / "store")])


async def test_the_cli_lists_the_finding(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset(BARE)):
        pass
    text = _cli(tmp_path)
    assert text.returncode == 0, text.stderr
    lines = [line for line in text.stdout.splitlines() if FX in line and "min_rate" in line]
    assert len(lines) == 1, text.stdout
    assert "not checked" in lines[0].lower(), text.stdout
    as_json = _cli(tmp_path, "--format", "json")
    assert as_json.returncode == 0, as_json.stderr
    (finding,) = not_checked(json.loads(as_json.stdout)["drift"])
    assert set(finding) == KEYS, finding


async def test_force_clean_leaves_the_dataset(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset(BARE)) as (engine, _):
        before = await engine.storage.get_dataset(FX, data_source=DS)
    result = _cli(tmp_path, "--force-clean", "--yes")
    assert result.returncode == 0, result.stderr
    assert "min_rate" in result.stdout
    after = await YAMLStorage(base_dir=str(tmp_path / "store")).get_dataset(FX, data_source=DS)
    assert before is not None
    assert after is not None
    assert after.model_dump() == before.model_dump()


async def test_re_ingest_skips_a_source_that_cannot_be_bound(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset(BARE)) as (engine, ds):
        before = await engine.storage.get_dataset(FX, data_source=DS)
        result = await engine.ingest_idempotent(ds, include_tables=["fx"])
        after = await engine.storage.get_dataset(FX, data_source=DS)
    assert [e for e in result.errors if e.dataset_name == FX] == []
    assert before is not None
    assert after is not None
    assert after.model_dump() == before.model_dump()
