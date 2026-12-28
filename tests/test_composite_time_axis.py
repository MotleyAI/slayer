"""Spec: queries/time-spine › A composite assigns its members' axes."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import (
    SHOP_DS, Backend, edited, member, sales_def, shop_composites, shop_engine, shop_fixtures,
)
from tests._dev2015_fixtures import by_bucket, m, spine_td
from tests._query_input_fixtures import refusal
from tests._slayer_sql_fixtures import MODULE_LOOP

backend, _shop = shop_fixtures()

JAN_MAY = ["2025-01-01", "2025-05-31"]
JAN_JUN = ["2025-01-01", "2025-06-30"]
#: A second ``shared`` composite binding ``returns`` on ``return_date``.
RETURNED: dict[str, Any] = {
    "name": "returned", "data_source": SHOP_DS,
    "composite": {"shared": [{"name": "date", "time": True}],
                  "members": [{"dataset": "returns", "on": {"date": "return_date"}}]}}
THROUGH_SALES = m("sum(sales.returns.amount)", "through")
#: Return 20 processed in February, return 21 in April.
PROCESSED = {"2025-01": (None,), "2025-02": (30.0,), "2025-03": (None,), "2025-04": (10.0,), "2025-05": (None,)}


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="axes")
async def _axes(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop's three composites and ``returned``."""
    async with shop_engine(backend, tmp_path_factory.mktemp(f"axes_{backend}"),
                           composites=[*shop_composites(), RETURNED]) as engine:
        yield engine


def _by_month(*metrics: dict[str, str], date_range: list[str] = JAN_MAY, **extra: Any) -> dict[str, Any]:
    return {"metrics": list(metrics), "time_dimensions": [spine_td(date_range=date_range)], **extra}


@MODULE_LOOP
async def test_a_member_is_placed_by_its_bound_field(axes: SlayerQueryEngine) -> None:
    response = await axes.execute(_by_month(THROUGH_SALES))
    assert by_bucket(response, ["through"]) == PROCESSED


@MODULE_LOOP
async def test_the_same_dataset_read_directly_keeps_its_own_axis(axes: SlayerQueryEngine) -> None:
    response = await axes.execute(_by_month(THROUGH_SALES, m("sum(returns.amount)", "direct")))
    assert by_bucket(response, ["through", "direct"]) == {
        "2025-01": (None, 30.0), "2025-02": (30.0, None), "2025-03": (None, None), "2025-04": (10.0, 10.0),
        "2025-05": (None, None)}


@MODULE_LOOP
async def test_gaps_are_filled_through_the_composite(axes: SlayerQueryEngine) -> None:
    response = await axes.execute(_by_month(m("count(sales.*)", "n"), date_range=JAN_JUN, population="sales"))
    assert len(response.data) == 6
    assert by_bucket(response, ["n"]) == {"2025-01": (2.0,), "2025-02": (3.0,), "2025-03": (1.0,),
                                          "2025-04": (1.0,), "2025-05": (1.0,), "2025-06": (0.0,)}


@MODULE_LOOP
async def test_two_composites_bind_one_dataset_on_two_axes(axes: SlayerQueryEngine) -> None:
    response = await axes.execute(_by_month(THROUGH_SALES, m("sum(returned.returns.amount)", "returned")))
    assert by_bucket(response, ["through", "returned"]) == {
        "2025-01": (None, 30.0), "2025-02": (30.0, None), "2025-03": (None, None), "2025-04": (10.0, 10.0),
        "2025-05": (None, None)}


async def test_a_time_binding_written_as_a_list_reads_as_its_one_field(backend: Backend, tmp_path: Path) -> None:
    sql: dict[str, str | None] = {}
    for form, binding in (("plain", "processed_at"), ("listed", ["processed_at"])):
        definition = edited(sales_def())
        member(definition, "returns")["on"]["date"] = binding
        async with shop_engine(backend, tmp_path / form, composites=[definition]) as engine:
            response = await engine.execute(_by_month(THROUGH_SALES))
            sql[form] = response.sql
        assert by_bucket(response, ["through"]) == PROCESSED
    assert sql["listed"] == sql["plain"]


def test_an_axis_from_outside_is_refused() -> None:
    with pytest.raises(ValueError) as caught:
        SlayerQuery.model_validate({"population": "returns", "metrics": ["sum(returns.amount)"],
                                    "extensions": [{"dataset": "returns", "default_time_dimension": "processed_at"}]})
    err, _ = refusal(caught.value)
    assert err.key == "default_time_dimension"
