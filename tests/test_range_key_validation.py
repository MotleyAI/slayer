"""``validate_datasets`` reports range-key violations, report-only, on every surface (spec: models/range-keys ›
validate_datasets reports range-key violations)."""

from __future__ import annotations

import json
import os
import re
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Optional

import pytest
from fastapi.testclient import TestClient
from sqlglot import exp

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.engine import query_engine as query_engine_module
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.range_key_check import range_key_check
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
from tests._dev1737_fixtures import TableSpec, exec_engine
from tests._point_fixtures import LEVEL_ROWS, SPAN_COLUMNS, point_engine, spans_dataset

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
# Bounds of several fields are compared as points (seed: ``tests/_point_fixtures.py``)
# --------------------------------------------------------------------------- #
POINT_KEY_OF_SPANS = (("k",), ["d", "s"], ["e", "es"])
#: Three ranges of one key, two of them starting on one date, each ending where the next starts.
SHARED_DATE = [(1, "2026-03-01", 1, "2026-03-01", 2), (1, "2026-03-01", 2, "2026-03-05", 1),
               (1, "2026-03-05", 1, None, None)]
#: ``[(03-01, 1), (03-01, 5))`` and ``[(03-01, 3), (03-05, 1))`` overlap by their second field; key 2 is clean.
POINT_OVERLAP = [(1, "2026-03-01", 1, "2026-03-01", 5), (1, "2026-03-01", 3, "2026-03-05", 1),
                 (2, "2026-03-01", 1, None, None)]
POINT_DUPLICATE_START = [(1, "2026-03-01", 2, "2026-03-02", 1), (1, "2026-03-01", 2, "2026-03-03", 1)]
POINT_GAP = [(1, "2026-03-01", 1, "2026-03-01", 2), (1, "2026-03-01", 3, None, None)]
#: A row ending ``(03-05, NULL)`` beside an open row its range would overlap.
PARTIAL_END = [(1, "2026-03-01", 1, "2026-03-05", None), (1, "2026-03-02", 1, None, None)]


@asynccontextmanager
async def spans(backend: str, rows: list[tuple], **flags: Any) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine whose one stored dataset is ``spans`` over ``rows``."""
    table = TableSpec(name="spans", columns=SPAN_COLUMNS, rows=rows)
    async with exec_engine(backend, tables=[table], datasets=[spans_dataset(**flags)]) as eng:
        yield eng


async def test_rows_sharing_a_date_do_not_overlap(backend: str) -> None:
    async with spans(backend, SHARED_DATE, contiguous=True) as eng:
        assert await findings(eng) == []


async def test_an_overlap_decided_by_the_second_field_is_reported(backend: str) -> None:
    async with spans(backend, POINT_OVERLAP) as eng:
        found = await findings(eng)
    hit = only(found, dataset="spans", kind="overlap")
    assert declared_key(hit) == POINT_KEY_OF_SPANS
    assert hit["violations"] == 2
    assert flat(hit["samples"]) == [1]
    assert kinds(found, dataset="spans") == {"overlap"}


async def test_a_point_range_key_with_no_key_fields_samples_its_start_points(backend: str) -> None:
    async with spans(backend, POINT_OVERLAP[:2], key=[]) as eng:
        hit = only(await findings(eng), dataset="spans", kind="overlap")
    assert hit["violations"] == 2
    assert [[str(day), seq] for day, seq in hit["samples"]] == [["2026-03-01", 1], ["2026-03-01", 3]]


async def test_a_duplicate_start_on_a_point_is_reported(backend: str) -> None:
    async with spans(backend, POINT_DUPLICATE_START) as eng:
        hit = only(await findings(eng), dataset="spans", kind="duplicate_start")
    assert hit["violations"] == 2
    async with spans(backend, SHARED_DATE[:2]) as eng:
        assert "duplicate_start" not in kinds(await findings(eng), dataset="spans")


@pytest.mark.parametrize(("row", "inclusive", "expected"), [
    ((1, "2026-03-01", 4, "2026-03-01", 2), False, {"inverted"}),
    ((1, "2026-03-01", 4, "2026-03-01", 4), False, {"inverted"}),
    ((1, "2026-03-01", 4, "2026-03-01", 4), True, set()),
    ((1, "2026-03-01", 4, "2026-03-02", 1), False, set()),
], ids=["ends before it starts", "ends where it starts", "ends where it starts, inclusive",
        "a lesser second field on a later date"])
async def test_a_range_inverted_by_its_second_field_is_reported(backend: str, row: tuple, inclusive: bool,
                                                               expected: set[str]) -> None:
    async with spans(backend, [row], end_inclusive=inclusive) as eng:
        found = await findings(eng)
    assert kinds(found, dataset="spans") == expected
    assert [f["violations"] for f in found] == [1] * len(expected)


async def test_a_gap_on_a_contiguous_point_key_is_reported(backend: str) -> None:
    async with spans(backend, POINT_GAP, contiguous=True) as eng:
        found = await findings(eng)
    assert only(found, dataset="spans", kind="gap")["violations"] == 1
    assert kinds(found, dataset="spans") == {"gap"}
    async with spans(backend, POINT_GAP) as eng:
        assert await findings(eng) == []


async def test_a_partly_null_end_is_reported_and_counted_under_no_other_kind(backend: str) -> None:
    async with spans(backend, PARTIAL_END) as eng:
        found = await findings(eng)
    hit = only(found, dataset="spans", kind="partial_end")
    assert declared_key(hit) == POINT_KEY_OF_SPANS
    assert hit["violations"] == 1
    assert kinds(found, dataset="spans") == {"partial_end"}


async def test_a_partly_null_end_is_reported_whatever_its_start_holds(backend: str) -> None:
    async with spans(backend, [(1, "2026-03-01", None, "2026-03-05", None)]) as eng:
        found = await findings(eng)
    assert only(found, dataset="spans", kind="partial_end")["violations"] == 1
    assert kinds(found, dataset="spans") == {"partial_end"}


async def test_an_end_whose_first_field_is_null_is_open(backend: str) -> None:
    rows = [(1, "2026-03-01", 1, "2026-03-05", 1), (1, "2026-03-05", 1, None, 3)]
    async with spans(backend, rows, contiguous=True) as eng:
        assert await findings(eng) == []


async def test_an_as_of_key_on_a_point_is_checked_for_duplicate_starts_only(backend: str) -> None:
    tied = [*LEVEL_ROWS, ("A", 1, "2026-03-01", 2, "P", "platinum")]
    async with point_engine(backend, level_rows=tied) as eng:
        found = await findings(eng)
    hit = only(found, dataset="levels", kind="duplicate_start")
    assert declared_key(hit) == (("account", "line"), ["date", "seq"], ["next_date", "next_seq"])
    assert hit["violations"] == 2
    assert kinds(found, dataset="levels") == {"duplicate_start"}
    async with point_engine(backend) as eng:
        assert await findings(eng) == []


async def test_a_point_finding_summary_names_every_bound_field() -> None:
    async with spans("duckdb", POINT_OVERLAP) as eng:
        hit = only(await findings(eng), dataset="spans", kind="overlap")
    assert all(re.search(rf"\b{name}\b", hit["summary"]) for name in ("spans", "overlap", "d", "s", "e", "es")), hit


def test_a_range_key_of_single_fields_is_checked_without_ranking() -> None:
    (entry,) = tier_history_dataset(relationships=[]).range_keys
    rows = exp.select("*").from_("t")
    check = range_key_check(rows=rows, entry=entry, as_of_key=False)
    assert "DENSE_RANK" not in check.counts.sql().upper()


# --------------------------------------------------------------------------- #
# Every surface, report-only
# --------------------------------------------------------------------------- #
async def test_every_surface_reports_a_partly_null_end() -> None:
    async with spans("duckdb", PARTIAL_END) as eng:
        over_mcp = json.loads(await mcp_text(eng.storage, "validate_datasets", data_source=DS))
        over_rest = TestClient(create_app(storage=eng.storage)).post("/validate-datasets", json={"data_source": DS})
        text = _cli(eng)
        as_json = _cli(eng, "--format", "json")
    assert over_rest.status_code == 200, over_rest.text
    assert text.returncode == 0, text.stderr
    assert "partial_end" in text.stdout, text.stdout
    for entries in (over_mcp, over_rest.json(), json.loads(as_json.stdout)["drift"]):
        assert only(range_key_findings(entries), dataset="spans", kind="partial_end")["violations"] == 1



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
