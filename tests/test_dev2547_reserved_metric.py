"""``metric`` is a reserved function name: never a call or a custom aggregation or granularity, always a legal name
of a field, measure or model-scoped metric.

Spec: models/aggregation-names › metric is reserved for metric definition;
queries/model-scoped-metrics › Model-scoped metric names and definitions are checked at save.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import ReservedFunctionNameError, SlayerError
from slayer.core.field_expression import ExpressionObject
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2215_fixtures import BACKENDS, dev2215_engine, m, num, orders_dataset, q, single
from tests._dev2243_fixtures import DS, SALES, document_engine, metric, store_document
from tests._dev2394_fixtures import mcp_reply

#: ``sum(orders.amount)`` over the Appendix B seed.
REVENUE = 650.0


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with dev2215_engine(request.param) as eng:
        yield eng


def assert_metric_reserved(error: BaseException) -> None:
    """``error`` states that ``METRIC`` is reserved for metric definition."""
    text = str(error)
    assert "METRIC" in text, text
    assert "reserved" in text, text
    assert "metric definition" in text, text


# --------------------------------------------------------------------------- #
# The error names the right reserved function
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", ["metric", "Metric", "METRIC"])
def test_the_error_for_metric_names_metric_definition(name: str) -> None:
    assert_metric_reserved(ReservedFunctionNameError(name=name, where="Dataset 'orders', aggregation"))


@pytest.mark.parametrize("name", ["agg", "Agg", "AGG"])
def test_the_error_for_agg_still_names_agg(name: str) -> None:
    text = str(ReservedFunctionNameError(name=name, where="Dataset 'orders', aggregation"))
    assert "AGG" in text
    assert "METRIC" not in text


# --------------------------------------------------------------------------- #
# A call is refused
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("query", [
    {"metrics": [{"metric": "METRIC(SUM(amount))", "alias": "v"}]},
    {"metrics": [{"metric": "Metric(orders.amount) + 1", "alias": "v"}]},
    {"metrics": [{"metric": "count(orders.*)", "alias": "n"}], "filter": ["metric(orders.amount) > 1"]},
    {"dimensions": [{"field": "metric(orders.amount, partition_by=orders.status)", "alias": "a"}],
     "metrics": [{"metric": "count(orders.*)", "alias": "n"}]},
], ids=["measure", "arithmetic", "filter", "dimension"])
async def test_a_metric_call_in_a_query_is_refused(engine: SlayerQueryEngine, query: dict[str, Any]) -> None:
    """Spec scenario: A call is refused (the query measure, and every other position)."""
    built = q(**query)
    with pytest.raises(ReservedFunctionNameError) as info:
        await engine.execute(built)
    assert_metric_reserved(info.value)


@pytest.mark.parametrize("expression", ["metric(sum(amount))", "METRIC(SUM(amount))", "Metric(sum(amount)) / 2"])
async def test_a_metric_call_in_a_saved_dataset_metric_is_refused(engine: SlayerQueryEngine, expression: str) -> None:
    """Spec scenario: A call is refused (the saved dataset metric)."""
    model = orders_dataset().model_copy(update={"metrics": [DatasetMetric(name="wrapped", expression=expression)]})
    with pytest.raises(ReservedFunctionNameError) as info:
        await engine.storage.save_dataset(model)
    assert_metric_reserved(info.value)


# --------------------------------------------------------------------------- #
# A new aggregation is refused
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", ["Metric", "metric", "METRIC"])
async def test_a_new_aggregation_named_metric_is_refused(tmp_path, name: str) -> None:
    """Spec scenario: A new aggregation is refused."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(DatasourceConfig(name="test", type="sqlite", database=":memory:"))
    model = orders_dataset(aggregations=[Aggregation(name=name, expression="SUM({value})")])
    with pytest.raises(SlayerError) as info:
        await storage.save_dataset(model)
    assert "metric" in str(info.value)
    assert "reserved" in str(info.value)
    assert await storage.get_dataset("orders", data_source="test") is None


# --------------------------------------------------------------------------- #
# A field or measure named metric is legal
# --------------------------------------------------------------------------- #
async def test_a_column_or_measure_named_metric_is_legal() -> None:
    """Spec scenario: A field or measure named metric is legal."""
    with_column = orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="metric", expression="amount", datatype=DataType.FLOAT)]})
    with_measure = SlayerDataset(name="totals", sql_table="orders", data_source="test",
                                 fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                                         DatasetField(name="amount", datatype=DataType.FLOAT)],
                                 metrics=[DatasetMetric(name="metric", expression="sum(amount)")])
    async with dev2215_engine("sqlite", datasets=[with_column, with_measure]) as eng:
        await eng.storage.save_dataset(with_column)
        await eng.storage.save_dataset(with_measure)
        column = await eng.execute(q(metrics=[m("sum(orders.metric)")]))
        measure = await eng.execute(q(population="totals", metrics=["totals.metric"]))
    assert num(single(column)) == 160.0
    assert num(measure.data[0]["totals.metric"]) == 160.0


# --------------------------------------------------------------------------- #
# A dialect entry is not judged
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dialect_entry_calling_metric_reaches_the_database_as_written(backend: str) -> None:
    """Spec scenario: A dialect entry is not judged."""
    native = ExpressionObject.model_validate(
        {"nonportable_dialects": [{"dialect": backend.upper(), "expression": "METRIC(amount)"}]})
    model = orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="m_amount", expression=native, datatype=DataType.FLOAT)]})
    async with dev2215_engine(backend) as eng:
        await eng.storage.save_dataset(model)
        response = await eng.execute(q(dimensions=["orders.m_amount"]), dry_run=True)
    assert response.sql is not None
    assert re.search(r"METRIC\((orders\.)?amount\)", response.sql), response.sql


# --------------------------------------------------------------------------- #
# A reserved function name is a legal model-scoped metric name
# --------------------------------------------------------------------------- #
async def test_model_scoped_metrics_named_agg_and_metric_save_and_answer() -> None:
    """Spec scenario: A reserved function name is a legal metric name."""
    async with document_engine(documents=()) as eng:
        await store_document(eng.storage, SALES)
        reply = await mcp_reply(eng.storage, "edit_semantic_model", name="sales", data_source=DS,
                                metrics=[metric("agg", "SUM(orders.amount)"), metric("metric", "SUM(orders.amount)")])
        assert "Error" not in reply, reply
        response = await eng.execute({"metrics": ["agg", "metric"]})
    assert response.columns == ["agg", "metric"]
    assert [(float(r["agg"]), float(r["metric"])) for r in response.data] == [(REVENUE, REVENUE)]


@pytest.mark.parametrize("name", ["agg", "AGG", "metric", "Metric"])
async def test_a_model_scoped_metric_named_like_a_reserved_function_saves(name: str) -> None:
    async with document_engine(documents=()) as eng:
        await store_document(eng.storage, SALES)
        reply = await mcp_reply(eng.storage, "edit_semantic_model", name="sales", data_source=DS,
                                metrics=[metric(name, "SUM(orders.amount)")])
        assert "Error" not in reply, reply
        response = await eng.execute({"metrics": [name]})
    assert [float(r[name]) for r in response.data] == [REVENUE]


# --------------------------------------------------------------------------- #
# A custom granularity keeps refusing reserved names
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", ["metric", "Metric", "METRIC", "agg"])
async def test_a_granularity_named_like_a_reserved_function_is_refused(tmp_path: Path, name: str) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    config = DatasourceConfig.model_validate(
        {"name": "gds", "type": "sqlite", "granularities": [{"name": name, "base": "day"}]})
    with pytest.raises(SlayerError) as info:
        await storage.save_datasource(config)
    assert name in str(info.value)
    assert "reserved function" in str(info.value).lower()
    assert await storage.get_datasource("gds") is None
