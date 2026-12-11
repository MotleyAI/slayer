"""Ranking-key resolution for ``first`` / ``last``: WHAT a ranked aggregate's
``ROW_NUMBER`` orders by, settled at plan time — the explicit ranking key, else the
first DATE/TIMESTAMP row-level dimension, else the first time dimension's untruncated
source (never the bucket, which ties every row), else the dataset default.
A target-rooted producer passes its already-re-rooted aggregate, so it resolves
host-style on its own root."""

from __future__ import annotations

from typing import Optional, Sequence

from slayer.core.keys import (
    explicit_ranking_key,
    AggregateKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    temporal_type,
    walk_value_keys,
)
from slayer.core.relationship_walker import dataset_field_type
from slayer.core.models import SlayerDataset
from slayer.engine.reference_closure import field_default_key
from slayer.ir.source_bundle import ResolvedSourceBundle

__all__ = [
    "explicit_ranking_key",
    "resolve_ranking_time_key",
    "temporal_row_dimension_key",
]


def temporal_row_dimension_key(
    *,
    row_keys: Sequence[ValueKey],
    source_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
) -> Optional[ValueKey]:
    """The first row-level dimension typed DATE / TIMESTAMP — never a bucket, which ties a cell's rows."""
    field_type = dataset_field_type(dataset=source_dataset, datasets_by_name=bundle.datasets_by_name)
    for key in row_keys:
        if isinstance(key, TimeTruncKey) or any(
            isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(key)
        ):
            continue
        if temporal_type(key, field_type=field_type) is not None:
            return key
    return None


def _time_dimension_raw_field(
    *, row_keys: Sequence[ValueKey],
) -> Optional[ValueKey]:
    """The first time dimension's untruncated source."""
    for key in row_keys:
        if isinstance(key, TimeTruncKey):
            return key.source
    return None


def resolve_ranking_time_key(
    *,
    key: AggregateKey,
    root_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    row_keys: Sequence[ValueKey] = (),
) -> ValueKey:
    """What a ranked aggregate's ``ROW_NUMBER`` orders by, in the producer's root
    coordinates: the explicit ranking key, else the first temporal row-level dimension,
    else the first time dimension's untruncated source, else the dataset ``default_time_dimension``
    (typed via ``field_default_key`` so a derived default's crossings close). A
    target-rooted producer passes its already-re-rooted aggregate, so this is host-style."""
    arg = explicit_ranking_key(key)
    if arg is not None:
        return arg
    # A candidate holding the aggregation itself would rank it by its own value.
    row_keys = [c for c in row_keys if not any(k == key for k in walk_value_keys(c))]
    temporal = temporal_row_dimension_key(
        row_keys=row_keys, source_dataset=root_dataset, bundle=bundle,
    )
    if temporal is not None:
        return temporal
    raw = _time_dimension_raw_field(row_keys=row_keys)
    if raw is not None:
        return raw
    default = root_dataset.effective_default_time_dimension
    if default:
        return field_default_key(path=(), leaf=default, base=root_dataset)
    raise ValueError(
        "first/last aggregation requires a ranking time field "
        "(a time_dimension, a DATE/TIMESTAMP dimension, or the "
        "dataset's default_time_dimension); none is resolvable for "
        f"dataset {root_dataset.name!r}."
    )

