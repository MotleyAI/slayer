"""Metric dependency analysis matches names as references do.

Spec: queries/identifier-case › Metric dependencies match names as references do. Data: ``tests/_dev2696_fixtures.py``.
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import MetricCycleError
from slayer.core.models import DatasetMetric
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import DS
from tests._dev2696_fixtures import BACKENDS, names_engine, ordered_rows


async def _with_metrics(engine: SlayerQueryEngine, *metrics: DatasetMetric) -> None:
    orders = await engine.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    await engine.save_dataset(orders.model_copy(update={"metrics": [*orders.metrics, *metrics]}))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_one_metric_in_two_cases_is_no_cycle(backend: str) -> None:
    """Spec scenario: One metric in two cases is no cycle."""
    async with names_engine(backend) as eng:
        response = await eng.execute({"dimensions": [{"field": "orders.customer_id", "alias": "c"}],
                                      "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"},
                                                  {"metric": "rev * 2", "alias": "a"},
                                                  {"metric": "REV * 3", "alias": "b"}],
                                      "order": [{"field": "c", "direction": "asc"}]})
    got = ordered_rows(response)
    assert [r[1] for r in got] == [300.0, 50.0, 300.0]
    assert all((a, b) == (2 * rev, 3 * rev) for _, rev, a, b in got)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_quoted_exact_name_is_its_own_metric(backend: str) -> None:
    """Spec scenario: A quoted exact name is its own metric."""
    async with names_engine(backend) as eng:
        await _with_metrics(eng, DatasetMetric(name="Rev", expression="SUM(amount)"),
                            DatasetMetric(name="Twice", expression='"Rev" * 2'))
        response = await eng.execute({"metrics": [{"metric": 'orders."Rev"', "alias": "r"},
                                                  {"metric": 'orders."Twice"', "alias": "d"}]})
    assert ordered_rows(response) == [(650.0, 1300.0)]


async def test_a_real_cycle_is_still_refused() -> None:
    """Spec scenario: A real cycle is still refused."""
    async with names_engine() as eng:
        cycle = (DatasetMetric(name="a", expression="B + 1"), DatasetMetric(name="b", expression="A + 1"))
        with pytest.raises(MetricCycleError) as raised:
            await _with_metrics(eng, *cycle)
        stored = await eng.storage.get_dataset("orders", data_source=DS)
    assert {"a", "b"} <= {n.lower() for n in raised.value.chain}
    assert stored is not None
    assert not {"a", "b"} & {m.name for m in stored.metrics}


async def test_a_quoted_non_regular_cycle_is_refused() -> None:
    async with names_engine() as eng:
        cycle = (DatasetMetric(name="Net Rev", expression='"Gross Rev" - 1'),
                 DatasetMetric(name="Gross Rev", expression='"Net Rev" + 1'))
        with pytest.raises(MetricCycleError):
            await _with_metrics(eng, *cycle)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_model_metric_reads_a_dataset_metric_in_two_spellings(backend: str) -> None:
    async with names_engine(backend) as eng:
        await _with_metrics(eng, DatasetMetric(name="total", expression="SUM(amount)"))
        await eng.storage.edit_semantic_model("sales", data_source=DS, metrics=[
            {"name": "Both", "expression": 'AGG(orders.TOTAL) + AGG(orders."total")'}])
        response = await eng.execute({"metrics": ['"Both"']})
    assert ordered_rows(response) == [(1300.0,)]


async def test_a_model_metric_cycle_in_two_cases_is_refused() -> None:
    async with names_engine() as eng:
        with pytest.raises(MetricCycleError):
            await eng.storage.edit_semantic_model("sales", data_source=DS, metrics=[
                {"name": "p", "expression": "Q + 1"}, {"name": "q", "expression": "P + 1"}])


async def _delete_outcome(reader_expression: str) -> tuple[frozenset[str], bool]:
    """Removing ``base`` while ``twice`` reads it as ``reader_expression``: the metrics left, and whether the reply
    names ``twice``."""
    async with names_engine() as eng:
        await _with_metrics(eng, DatasetMetric(name="base", expression="SUM(amount)"),
                            DatasetMetric(name="twice", expression=reader_expression))
        reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                               remove={"metrics": ["base"]})
        stored = await eng.storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    return frozenset({m.name for m in stored.metrics} & {"base", "twice"}), "twice" in reply


@pytest.mark.parametrize("spelling", ["BASE * 2", "Base * 2", '"base" * 2'])
async def test_deleting_a_metric_read_in_another_spelling_is_checked_alike(spelling: str) -> None:
    assert await _delete_outcome(spelling) == await _delete_outcome("base * 2")


async def _rename_outcome(engine_reader: str) -> Any:
    async with names_engine() as eng:
        await _with_metrics(eng, DatasetMetric(name="base", expression="SUM(amount)"),
                            DatasetMetric(name="twice", expression=engine_reader))
        orders = await eng.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        renamed = [m.model_copy(update={"name": "base2"}) if m.name == "base" else m for m in orders.metrics]
        try:
            await eng.save_dataset(orders.model_copy(update={"metrics": renamed}))
        except Exception as exc:  # noqa: BLE001 — the outcome is what is compared
            return type(exc)
        return "saved"


@pytest.mark.parametrize("spelling", ["BASE * 2", '"base" * 2'])
async def test_renaming_a_metric_read_in_another_spelling_is_checked_alike(spelling: str) -> None:
    assert await _rename_outcome(spelling) == await _rename_outcome("base * 2")
