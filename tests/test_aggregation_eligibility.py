"""The aggregations a dataset offers are exactly ones the engine binds, given a value for each required parameter."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from slayer.async_utils import run_sync
from slayer.core.aggregation_eligibility import (
    AggregationEligibility,
    aggregation_parameters,
    custom_aggregations,
    offered_aggregations,
    parameter_fields,
)
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, AggregationParam, DatasetField, SlayerDataset
from slayer.engine.param_binding import aggregation_parameter_names
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_shop_duckdb, orders_dataset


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


def _call(dataset: SlayerDataset, *, agg: str, field: str, data_source_type: str | None) -> str | None:
    """``agg`` of ``field`` with a value for each parameter the dataset gives no default; ``None`` when a required
    field parameter has no field to take."""
    names = aggregation_parameter_names(dataset, agg=agg, data_source_type=data_source_type)
    given = ""
    for p in aggregation_parameters(dataset, agg=agg, names=names):
        if not p.required:
            continue
        if p.kind == "number":
            given += f", {p.name}=0.5"
            continue
        fields = parameter_fields(dataset, kind=p.kind)
        if not fields:
            return None
        given += f", {p.name}={dataset.name}.{fields[0]}"
    return f"{agg}({dataset.name}.{field}{given})"


def _pairs(storage: StorageBackend) -> list[tuple[str, str]]:
    datasets, _ = run_sync(storage.load_datasets())
    sources = {name: run_sync(storage.get_datasource(name)) for name in run_sync(storage.list_datasources())}
    types = {name: source.type if source else None for name, source in sources.items()}
    calls = [(d.name, _call(d, agg=agg, field=field, data_source_type=types.get(d.data_source or "")))
             for d in datasets for field, aggs in offered_aggregations(d).items() for agg in aggs]
    return [(dataset, call) for dataset, call in calls if call is not None]


@pytest.mark.parametrize("source", ["demo", "custom"])
def test_every_offered_pair_binds(source: str, doc_demo_storage: YAMLStorage, tmp_path: Path) -> None:
    storage = doc_demo_storage if source == "demo" else _with_custom_aggregations(tmp_path)
    engine = SlayerQueryEngine(storage=storage)
    pairs = _pairs(storage)
    assert pairs
    for dataset, call in pairs:
        response = run_sync(engine.execute({"population": dataset, "metrics": [call]}, dry_run=True))
        assert response.sql, (dataset, call)


def test_custom_aggregations_follow_the_gates(tmp_path: Path) -> None:
    datasets, _ = run_sync(_with_custom_aggregations(tmp_path).load_datasets(data_source="shop"))
    offered = offered_aggregations(next(d for d in datasets if d.name == "orders"))
    assert offered["capped"] == ["sum", "geomean"]
    assert {"geomean", "trimmed", "weighted_avg"} <= set(offered["amount"])
    assert offered["id"] == ["array_agg", "collect", "count_distinct", "count_distinct_approx", "max", "min"]
    assert {"first", "last"} <= set(offered["note"])
    assert "count" not in {agg for aggs in offered.values() for agg in aggs}
    assert {"percentile", "corr", "covar_samp", "covar_pop"} <= set(offered["amount"])


def test_a_field_allows_an_aggregation_its_dataset_declares(tmp_path: Path) -> None:
    storage = _with_custom_aggregations(tmp_path)
    datasets, errors = run_sync(storage.load_datasets(data_source="shop"))
    assert errors == []
    assert offered_aggregations(next(d for d in datasets if d.name == "orders"))["capped"] == ["sum", "geomean"]
    query = {"population": "orders", "metrics": ["geomean(orders.capped)"]}
    assert run_sync(SlayerQueryEngine(storage=storage).execute(query, dry_run=True)).sql


def test_an_invalid_loaded_form_fails_to_load(tmp_path: Path) -> None:
    storage = _with_custom_aggregations(tmp_path)
    path = tmp_path / "store" / "semantic_models" / "shop" / "orders.dataset.yaml"
    doc = yaml.safe_load(path.read_text())
    [entry] = [e for e in doc["dataset"]["nonportable_extensions"] if e["vendor_name"] == "SLAYER"]
    entry["data"]["aggregations"] = [a for a in entry["data"]["aggregations"] if a["name"] != "geomean"]
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    datasets, errors = run_sync(storage.load_datasets(data_source="shop"))
    assert [d.name for d in datasets] == ["customers"]
    [error] = errors
    assert (error.kind, error.name) == ("dataset", "orders")
    assert "capped" in error.cause_text
    assert "geomean" in error.cause_text


def test_the_lookup_is_built_once_per_bind(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[str] = []
    of = AggregationEligibility.of

    def counted(dataset: SlayerDataset) -> AggregationEligibility:
        built.append(dataset.name)
        return of(dataset)

    storage = build_shop(tmp_path)
    run_sync(storage.load_datasets())  # the store's own save- and load-time binds are not this query's
    monkeypatch.setattr(AggregationEligibility, "of", staticmethod(counted))
    engine = SlayerQueryEngine(storage=storage)
    query = {"population": "orders", "metrics": ["sum(orders.amount)", "max(orders.amount)", "min(orders.id)",
                                                 "count_distinct(orders.status)"]}
    assert run_sync(engine.execute(query, dry_run=True)).sql
    assert built == ["orders"]


def test_the_gates_read_each_field() -> None:
    eligibility = AggregationEligibility.of(orders_dataset())
    assert eligibility.refusal(field="amount", agg="sum") is None
    assert "restricted to" in (eligibility.refusal(field="id", agg="sum") or "")
    assert "not applicable" in (eligibility.refusal(field="status", agg="sum") or "")


def test_a_builtin_name_in_another_case_is_not_custom() -> None:
    dataset = orders_dataset().model_copy(update={"aggregations": [
        Aggregation(name="Sum", expression="SUM({value}) * 2"), Aggregation(name="geomean", expression="EXP(AVG(LN({value})))")]})
    assert AggregationEligibility.of(dataset).custom == frozenset({"geomean"})
    assert custom_aggregations(dataset) == ["geomean"]
