"""Which ``slayer_test_*`` BigQuery datasets are leftovers of killed integration runs."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta

TEST_DATASET_PREFIX = "slayer_test_"
STALE_AFTER = timedelta(hours=6)


def stale_test_datasets(datasets: Iterable[tuple[str, datetime | None]], *, now: datetime) -> list[str]:
    """Ids of prefixed datasets created more than ``STALE_AFTER`` before ``now``; an unknown creation time is kept."""
    return [
        dataset_id for dataset_id, created in datasets
        if dataset_id.startswith(TEST_DATASET_PREFIX) and created is not None and now - created > STALE_AFTER
    ]
