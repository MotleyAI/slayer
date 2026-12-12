"""The aggregations a dataset offers with no argument from the caller are exactly ones the engine binds."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.async_utils import run_sync
from slayer.core.aggregation_eligibility import AggregationEligibility, offered_aggregations
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, AggregationParam, DatasetField
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop_duckdb, orders_dataset


def _with_custom_aggregations(tmp_path: Path) -> YAMLStorage:
    """The shop scenario on DuckDB with custom aggregations, an allowed list, a field with no type and a set built-in."""
    storage = build_shop_duckdb(tmp_path)
    orders = orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields,
                   DatasetField(name="note", expression="status"),
                   DatasetField(name="capped", datatype=DataType.DECIMAL, expression="amount",
                                allowed_aggregations=["sum", "geomean"])],
        "aggregations": [
            Aggregation(name="geomean", expression="EXP(AVG(LN({value})))"),
            Aggregation(name="trimmed", expression="AVG({value}) * {p}", params=[AggregationParam(name="p", sql="1")]),
            Aggregation(name="weighted_avg", params=[AggregationParam(name="weight", sql="amount")]),
        ],
        "default_time_dimension": "ordered_at",
    })
    run_sync(storage.save_dataset(orders))
    return storage


def _pairs(storage: StorageBackend) -> list[tuple[str, str, str]]:
    datasets, _ = run_sync(storage.load_datasets())
    return [(d.name, agg, field) for d in datasets for field, aggs in offered_aggregations(d).items() for agg in aggs]


@pytest.mark.parametrize("source", ["demo", "custom"])
def test_every_offered_pair_binds(source: str, doc_demo_storage: YAMLStorage, tmp_path: Path) -> None:
    storage = doc_demo_storage if source == "demo" else _with_custom_aggregations(tmp_path)
    engine = SlayerQueryEngine(storage=storage)
    pairs = _pairs(storage)
    assert pairs
    for dataset, agg, field in pairs:
        response = run_sync(engine.execute(
            {"population": dataset, "metrics": [f"{agg}({dataset}.{field})"]}, dry_run=True))
        assert response.sql, (dataset, agg, field)


def test_custom_aggregations_follow_the_gates(tmp_path: Path) -> None:
    datasets, _ = run_sync(_with_custom_aggregations(tmp_path).load_datasets(data_source="shop"))
    offered = offered_aggregations(next(d for d in datasets if d.name == "orders"))
    assert offered["capped"] == ["sum", "geomean"]
    assert {"geomean", "trimmed", "weighted_avg"} <= set(offered["amount"])
    assert offered["id"] == ["collect", "count_distinct", "count_distinct_approx", "max", "min"]
    assert {"first", "last"} <= set(offered["note"])
    assert "count" not in {agg for aggs in offered.values() for agg in aggs}
    assert not {"percentile", "corr", "covar_samp", "covar_pop"} & set(offered["amount"])


def test_the_lookup_reads_the_fields_once() -> None:
    eligibility = AggregationEligibility.of(orders_dataset())
    assert eligibility.refusal(field="amount", agg="sum") is None
    assert "restricted to" in (eligibility.refusal(field="id", agg="sum") or "")
    assert "not applicable" in (eligibility.refusal(field="status", agg="sum") or "")
