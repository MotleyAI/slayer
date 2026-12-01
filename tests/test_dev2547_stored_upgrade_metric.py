"""A store written by 2.1.0 may name a custom aggregation or granularity ``metric``, now a reserved function name.

Specs: models/stored-upgrade › Stored metric aggregations are renamed; › Stored granularities colliding with a library
name are renamed.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.errors import ReservedFunctionNameError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from tests import _dev2547_stored_upgrade as fx
from tests._deprecated_input_helpers import recorded
from tests._engine_helpers import owned_query_engine

STORES = pytest.mark.parametrize("backend", fx.BACKENDS)
RENAMED = "metric_aggregation"
#: ``agg.orders`` as 2.1.0 stored it.
STORED_ORDERS = fx.CORPUS.root / "yaml_store" / "models" / "agg" / "orders.yaml"


def _stage(dataset: SlayerDataset | None) -> SlayerQuery:
    assert dataset is not None
    [stage] = dataset.source_queries or []
    assert isinstance(stage, SlayerQuery)
    return stage


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


def _names_the_rename(text: str) -> bool:
    """The text names the model and both aggregation names."""
    return "orders" in text and RENAMED in text and "metric" in text.replace(RENAMED, "")


# --------------------------------------------------------------------------- #
# Stored metric aggregations are renamed
# --------------------------------------------------------------------------- #
@STORES
async def test_aggregation_named_metric(tmp_path: Path, backend: str, caplog: pytest.LogCaptureFixture) -> None:
    """Spec scenario: Aggregation named metric."""
    async with fx.store(tmp_path, backend=backend) as storage:
        with caplog.at_level(logging.WARNING):
            model = await storage.get_dataset("orders", data_source="agg")
            saved = await storage.get_dataset("doubled_by_status", data_source="agg")
        assert model is not None
        assert [(a.name, a.expression) for a in model.aggregations] == [(RENAMED, "SUM({value}) * 2")]
        assert [m.metric for m in _stage(saved).metrics or []] == [f"{RENAMED}(orders.amount)"]
        assert any(_names_the_rename(t) for t in _warnings(caplog)), _warnings(caplog)
        rows = await fx.recorded_rows(storage, "metric_aggregation_saved_query")
        assert rows == fx.released_rows("metric_aggregation_saved_query")
        assert {r["status"]: float(r["m"]) for r in rows} == {
            r["status"]: 2 * float(r["s"]) for r in fx.released_rows("sum_by_status")}


@STORES
async def test_the_models_own_calls_are_rewritten(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        model = await storage.get_dataset("orders", data_source="agg")
        assert model is not None
        assert [m.expression for m in model.metrics] == [f"{RENAMED}(amount)"]
        key = "metric_aggregation_dataset_metric"
        assert await fx.recorded_rows(storage, key) == fx.released_rows(key)


@STORES
async def test_a_memorys_call_is_rewritten(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        memory = await storage.get_memory("m_double")
        assert memory.query is not None
        assert [m.metric for m in memory.query.metrics or []] == [f"{RENAMED}(orders.amount)"]
        assert await fx.recorded_rows(storage, "memory:m_double") == fx.released_rows("memory:m_double")


def test_the_name_and_its_calls_are_renamed_in_any_case() -> None:
    doc: dict[str, Any] = yaml.safe_load(STORED_ORDERS.read_text(encoding="utf-8"))
    assert [a["name"] for a in doc["aggregations"]] == ["metric"]
    doc["aggregations"][0]["name"] = "METRIC"
    doc["metrics"][0]["expression"] = "Metric(amount)"
    model = SlayerDataset.model_validate(doc)
    assert [a.name for a in model.aggregations] == [RENAMED]
    assert [m.expression for m in model.metrics] == [f"{RENAMED}(amount)"]


@STORES
async def test_the_new_name_is_taken(tmp_path: Path, backend: str, caplog: pytest.LogCaptureFixture) -> None:
    """Spec scenario: The new name is taken."""
    async with fx.store(tmp_path, backend=backend) as storage:
        with caplog.at_level(logging.WARNING):
            model = await storage.get_dataset("orders", data_source="agg_taken")
        assert model is not None
        assert [a.name for a in model.aggregations] == ["metric", RENAMED]
        assert any(_names_the_rename(t) for t in _warnings(caplog)), _warnings(caplog)
        async with owned_query_engine(storage=storage) as engine:
            with pytest.raises(ReservedFunctionNameError, match="METRIC"):
                await engine.execute({"population": "orders", "metrics": ["metric(orders.amount)"]},
                                     data_source="agg_taken")


@STORES
async def test_the_upgrade_stores_the_rename(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        result = await fx.run_upgrade(storage, data_source="agg")
        assert result.code == 0, result
        orders = fx.dataset_document(tmp_path, backend=backend, data_source="agg", name="orders")["dataset"]
        assert [a["name"] for a in fx.slayer_data(orders)["aggregations"]] == [RENAMED]
        assert [m["expression"]["sql"] for m in orders["metrics"]] == [f"{RENAMED}(amount)"]
        saved = fx.dataset_document(tmp_path, backend=backend, data_source="agg", name="doubled_by_status")["dataset"]
        [query] = fx.slayer_data(saved)["source"]["source_queries"]
        assert [m["metric"] for m in query["metrics"]] == [f"{RENAMED}(orders.amount)"]
        reopened = fx.reopen(tmp_path, backend=backend)
        with recorded() as caught:
            assert set(await fx.load(reopened, data_source="agg")) == {"orders", "doubled_by_status"}
        assert fx.upgrade_warnings(caught, data_source="agg") == []


# --------------------------------------------------------------------------- #
# A stored custom granularity named metric
# --------------------------------------------------------------------------- #
@STORES
async def test_a_stored_granularity_named_metric_is_renamed_on_load(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.dataset_text(tmp_path, backend=backend, data_source="gran", name="bucketed")
        assert "granularity: metric" in before or '"granularity": "metric"' in before
        datasource = await storage.get_datasource("gran")
        assert datasource is not None
        assert [g.name for g in datasource.granularities] == ["metric_granularity"]
        stage = _stage(await storage.get_dataset("bucketed", data_source="gran"))
        assert [str(t.granularity) for t in stage.time_dimensions or []] == ["metric_granularity"]
        key = "metric_granularity_bucket"
        assert await fx.recorded_rows(storage, key) == fx.released_rows(key)
        assert fx.dataset_text(tmp_path, backend=backend, data_source="gran", name="bucketed") == before
