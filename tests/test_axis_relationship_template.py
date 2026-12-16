"""The spine axis edge is validated once per axis name; each call returns its own containers."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from slayer.core import time_spine
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.spine_names import TIME_SPINE_DATASET, TIME_SPINE_FIELD


def _dataset(axis: str) -> SlayerDataset:
    return SlayerDataset(
        name="events", sql_table="events", data_source="ds", default_time_dimension=axis,
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name=axis, datatype=DataType.DATETIME)],
    )


def test_validated_once_per_axis_name(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[Any] = []

    def counting(**kwargs: Any) -> DatasetRelationship:
        built.append(kwargs)
        return DatasetRelationship(**kwargs)

    monkeypatch.setattr(time_spine, "DatasetRelationship", counting)
    dataset = _dataset(f"at_{uuid.uuid4().hex}")  # never cached before
    assert all(time_spine.axis_relationship(dataset) is not None for _ in range(5))
    assert len(built) == 1


def test_equal_per_axis_name() -> None:
    first = time_spine.axis_relationship(_dataset("created_at"))
    second = time_spine.axis_relationship(_dataset("created_at"))
    other = time_spine.axis_relationship(_dataset("shipped_at"))
    assert first is not None
    assert second is not None
    assert other is not None
    assert first == second
    assert first.to == TIME_SPINE_DATASET
    assert first.from_columns == ["created_at"]
    assert first.to_columns == [TIME_SPINE_FIELD]
    assert other.from_columns == ["shipped_at"]


def test_results_do_not_share_containers() -> None:
    first = time_spine.axis_relationship(_dataset("created_at"))
    assert first is not None
    first.from_columns.append("x")
    first.to_columns.append("y")
    second = time_spine.axis_relationship(_dataset("created_at"))
    assert second is not None
    assert second.from_columns == ["created_at"]
    assert second.to_columns == [TIME_SPINE_FIELD]
