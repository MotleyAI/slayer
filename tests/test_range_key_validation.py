"""``validate_datasets`` reports range-key violations, report-only, on every surface (spec: models/range-keys ›
validate_datasets reports range-key violations)."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Optional

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.engine import query_engine as query_engine_module
from slayer.engine.query_engine import SlayerQueryEngine
from tests._cli_inprocess import run_cli_in_process
from tests._conditioned_fixtures import (
    BACKENDS,
    CHANGE_ROWS,
    DS,
    TIED_CHANGE_ROWS,
    TIER_ROWS,
    _f,
    dataset,
    engine,
    range_key,
    tier_changes_dataset,
    tier_history_dataset,
)
from tests._conditioned_surface_fixtures import declared_key, flat, kinds, range_key_findings
from tests._dataset_access_fixtures import mcp_text

#: Customer 7's versions ``[2023-01-01, 2025-06-01)`` and ``[2025-01-01, NULL)`` overlap.
OVERLAP = [(7, "silver", "2023-01-01", "2025-06-01"), (7, "gold", "2025-01-01", None),
           (8, "bronze", "2024-06-01", None)]
#: Customer 7's versions ``[2023-01-01, 2024-01-01)`` and ``[2024-03-01, NULL)`` leave a gap.
GAP = [(7, "silver", "2023-01-01", "2024-01-01"), (7, "gold", "2024-03-01", None),
       (8, "bronze", "2024-06-01", None)]
#: Customer 7's second version starts with its first.
DUPLICATE_START = [(7, "silver", "2023-01-01", "2024-01-01"), (7, "gold", "2023-01-01", None),
                   (8, "bronze", "2024-06-01", None)]
#: Customer 7's version ends before it starts; customer 8's ends where it starts.
INVERTED = [(7, "silver", "2024-01-01", "2023-01-01"), (8, "bronze", "2024-06-01", "2024-06-01")]
CUSTOMER_KEY = (("customer_id",), "valid_from", "valid_to")


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@asynccontextmanager
async def histories(backend: str, *, tier_rows: list[tuple] = TIER_ROWS, change_rows: list[tuple] = CHANGE_ROWS,
                    tier_keys: Optional[list[dict[str, Any]]] = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine whose stored datasets are ``tier_history`` (with ``tier_keys``) and ``tier_changes``."""
    datasets = [tier_history_dataset(range_keys=tier_keys, relationships=[]), tier_changes_dataset()]
    async with engine(backend, datasets, tier_rows=tier_rows, change_rows=change_rows) as eng:
        yield eng


async def findings(eng: SlayerQueryEngine) -> list[dict[str, Any]]:
    return range_key_findings(await eng.validate_datasets(data_source=DS))


def only(found: list[dict[str, Any]], *, dataset: str, kind: str) -> dict[str, Any]:
    [hit] = [f for f in found if f["dataset_name"] == dataset and f["kind"] == kind]
    return hit


# --------------------------------------------------------------------------- #
# Each kind of violation
# --------------------------------------------------------------------------- #
async def test_overlapping_versions_are_reported(backend: str) -> None:
    async with histories(backend, tier_rows=OVERLAP) as eng:
        found = await findings(eng)
    hit = only(found, dataset="tier_history", kind="overlap")
    assert declared_key(hit) == CUSTOMER_KEY
    assert hit["violations"] == 2
    assert 7 in flat(hit["samples"])
    assert 8 not in flat(hit["samples"])
    assert kinds(found, dataset="tier_history") == {"overlap"}


async def test_a_gap_is_reported_only_on_a_contiguous_key(backend: str) -> None:
    async with histories(backend, tier_rows=GAP, tier_keys=[range_key(["customer_id"], contiguous=True)]) as eng:
        contiguous = await findings(eng)
    hit = only(contiguous, dataset="tier_history", kind="gap")
    assert hit["violations"] == 1
    assert 7 in flat(hit["samples"])
    async with histories(backend, tier_rows=GAP) as eng:
        assert kinds(await findings(eng), dataset="tier_history") == set()


async def test_a_duplicate_start_is_reported(backend: str) -> None:
    async with histories(backend, tier_rows=DUPLICATE_START) as eng:
        found = await findings(eng)
    hit = only(found, dataset="tier_history", kind="duplicate_start")
    assert hit["violations"] == 2
    assert 7 in flat(hit["samples"])


async def test_an_inverted_range_is_reported(backend: str) -> None:
    async with histories(backend, tier_rows=INVERTED) as eng:
        found = await findings(eng)
    hit = only(found, dataset="tier_history", kind="inverted")
    assert hit["violations"] == 2
    assert {7, 8} <= set(flat(hit["samples"]))


async def test_an_empty_range_is_not_inverted_when_the_end_is_inclusive(backend: str) -> None:
    rows = [(8, "bronze", "2024-06-01", "2024-06-01")]
    async with histories(backend, tier_rows=rows, tier_keys=[range_key(["customer_id"], end_inclusive=True)]) as eng:
        assert kinds(await findings(eng), dataset="tier_history") == set()


async def test_an_empty_range_is_inverted_but_overlaps_nothing(backend: str) -> None:
    rows = [(7, "silver", "2023-01-01", "2025-01-01"), (7, "gold", "2024-01-01", "2024-01-01")]
    async with histories(backend, tier_rows=rows) as eng:
        found = await findings(eng)
    assert kinds(found, dataset="tier_history") == {"inverted"}
    assert only(found, dataset="tier_history", kind="inverted")["violations"] == 1


async def test_field_names_with_dots_and_spaces_are_checked(backend: str) -> None:
    history = dataset("tier_history", [
        _f("customer id", DataType.INTEGER, "customer_id"), _f("tier"), _f("valid.from", DataType.DATE, "valid_from"),
        _f("valid to", DataType.DATE, "valid_to")],
        range_keys=[range_key(["customer id"], start="valid.from", end="valid to")])
    async with engine(backend, [history, tier_changes_dataset()], tier_rows=OVERLAP) as eng:
        found = await findings(eng)
    assert only(found, dataset="tier_history", kind="overlap")["violations"] == 2, found


async def test_an_unchecked_range_key_names_an_exception_with_no_message(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(**_: Any) -> None:
        raise TimeoutError()

    monkeypatch.setattr(query_engine_module, "range_key_check", refuse)
    async with histories("duckdb") as eng:
        hit = only(await findings(eng), dataset="tier_history", kind="not_checked")
    assert hit["detail"] == "TimeoutError"


async def test_an_as_of_key_is_checked_for_duplicate_starts_only(backend: str) -> None:
    async with histories(backend, change_rows=TIED_CHANGE_ROWS) as eng:
        found = await findings(eng)
    hit = only(found, dataset="tier_changes", kind="duplicate_start")
    assert declared_key(hit) == (("customer_id",), "changed_at", "valid_to")
    assert hit["violations"] == 2
    assert 7 in flat(hit["samples"])
    assert kinds(found, dataset="tier_changes") == {"duplicate_start"}


async def test_clean_data_gives_no_finding(backend: str) -> None:
    async with histories(backend) as eng:
        assert await findings(eng) == []


async def test_a_finding_summary_names_the_dataset_key_and_kind() -> None:
    async with histories("duckdb", tier_rows=OVERLAP) as eng:
        hit = only(await findings(eng), dataset="tier_history", kind="overlap")
    assert all(s in hit["summary"] for s in ("tier_history", "overlap", "valid_from", "valid_to", "2")), hit


# --------------------------------------------------------------------------- #
# Every surface, report-only
# --------------------------------------------------------------------------- #
async def test_mcp_returns_the_finding_as_json() -> None:
    async with histories("duckdb", tier_rows=OVERLAP) as eng:
        entries = json.loads(await mcp_text(eng.storage, "validate_datasets", data_source=DS))
    assert only(range_key_findings(entries), dataset="tier_history", kind="overlap")["violations"] == 2


async def test_rest_returns_the_finding_as_json() -> None:
    async with histories("duckdb", tier_rows=OVERLAP) as eng:
        response = TestClient(create_app(storage=eng.storage)).post("/validate-datasets", json={"data_source": DS})
    assert response.status_code == 200, response.text
    assert only(range_key_findings(response.json()), dataset="tier_history", kind="overlap")["violations"] == 2


def _cli(eng: SlayerQueryEngine, *args: str) -> Any:
    store = getattr(eng.storage, "base_dir")
    return run_cli_in_process(["validate-datasets", "--datasource", DS, *args, "--storage", str(store)],
                              env={**os.environ})


async def test_the_cli_prints_the_finding() -> None:
    async with histories("duckdb", tier_rows=OVERLAP) as eng:
        text = _cli(eng)
        as_json = _cli(eng, "--format", "json")
    assert text.returncode == 0, text.stderr
    assert "tier_history" in text.stdout, text.stdout
    assert "overlap" in text.stdout, text.stdout
    assert as_json.returncode == 0, as_json.stderr
    found = range_key_findings(json.loads(as_json.stdout)["drift"])
    assert only(found, dataset="tier_history", kind="overlap")["violations"] == 2


async def test_force_clean_changes_nothing_for_a_range_key_finding() -> None:
    async with histories("duckdb", tier_rows=OVERLAP) as eng:
        before = await eng.storage.get_dataset("tier_history", data_source=DS)
        result = _cli(eng, "--force-clean", "--yes")
        after = await eng.storage.get_dataset("tier_history", data_source=DS)
    assert result.returncode == 0, result.stderr
    assert "overlap" in result.stdout
    assert before is not None
    assert after is not None
    assert after.model_dump() == before.model_dump()
