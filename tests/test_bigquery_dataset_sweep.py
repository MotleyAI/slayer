"""The BigQuery integration module's leftover-dataset sweep selects only stale test datasets."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tests.integration._bigquery_sweep import stale_test_datasets

_NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)


def test_only_prefixed_datasets_older_than_six_hours_are_selected() -> None:
    datasets = [
        ("slayer_test_old", _NOW - timedelta(hours=6, minutes=1)),
        ("slayer_test_ancient", _NOW - timedelta(days=30)),
        ("slayer_test_young", _NOW - timedelta(hours=5, minutes=59)),
        ("slayer_test_fresh", _NOW),
        ("analytics", _NOW - timedelta(days=30)),
        ("my_slayer_test_x", _NOW - timedelta(days=30)),
        ("slayer_test_unknown", None),
    ]
    assert sorted(stale_test_datasets(datasets, now=_NOW)) == ["slayer_test_ancient", "slayer_test_old"]


def test_nothing_is_selected_from_an_empty_project() -> None:
    assert stale_test_datasets([], now=_NOW) == []
