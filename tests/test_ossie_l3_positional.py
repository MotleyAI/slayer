"""Every admitted query, a saved query run by name included, is evaluated from its judged entries and answered by
position under the run's result binding.

Spec: queries/ossie-l3-binding › Saved queries run by name under the strict binding; Admitted queries return Ossie's
rows.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2217_fixtures import DS, fixture_engine, rows, strict, strict_error
from tests._ossie_l3_binding_fixtures import SQL_BINDING, positional

BY_REGION = {"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}
SIDE_BY_SIDE = {"dimensions": ["customers.region", {"field": "customers.region", "alias": "area"}],
                "metrics": ["orders.total_revenue", {"metric": "orders.total_revenue", "alias": "revenue"}]}


@pytest.fixture
async def engine(tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with fixture_engine(tmp_path, "retail") as engine:
        yield engine


async def _save(engine: SlayerQueryEngine, name: str, stage: dict[str, Any]) -> None:
    await engine.storage.save_dataset(SlayerDataset(name=name, data_source=DS,
                                                    source_queries=[SlayerQuery.model_validate(stage)]))


async def test_a_saved_ossie_shaped_query_runs_strictly(engine: SlayerQueryEngine) -> None:
    """A saved Ossie-shaped query runs strictly, alone and refined, under each result binding."""
    await _save(engine, "by_region", BY_REGION)
    alone = await strict(engine, "by_region")
    assert alone.columns == ["customers.region", "orders.total_revenue"]
    assert rows(alone) == [("EAST", 350.0), ("WEST", 300.0)]
    refine = {"metrics": ["returns.total_returns"]}
    refined = await strict(engine, "by_region", refine=refine)
    assert refined.columns == ["customers.region", "orders.total_revenue", "returns.total_returns"]
    assert rows(refined) == [("EAST", 350.0, 25.0), ("NORTH", None, 10.0), ("WEST", 300.0, None)]
    assert (await strict(engine, "by_region", result_binding=SQL_BINDING)).columns == ["region", "total_revenue"]
    sql_refined = await strict(engine, "by_region", refine=refine, result_binding=SQL_BINDING)
    assert sql_refined.columns == ["region", "total_revenue", "total_returns"]
    assert positional(sql_refined) == [("EAST", 350.0, 25.0), ("NORTH", None, 10.0), ("WEST", 300.0, None)]


async def test_a_saved_query_answers_as_the_same_query_inline(engine: SlayerQueryEngine) -> None:
    await _save(engine, "side", SIDE_BY_SIDE)
    for binding in ({}, {"result_binding": SQL_BINDING}):
        by_name = await strict(engine, "side", **binding)
        inline = await strict(engine, SIDE_BY_SIDE, **binding)
        assert by_name.columns == inline.columns
        assert [c.model_dump() for c in by_name.result_columns] == [c.model_dump() for c in inline.result_columns]
        assert (by_name.rows, by_name.data) == (inline.rows, inline.data)


async def test_a_saved_querys_aliases_name_its_columns(engine: SlayerQueryEngine) -> None:
    """A saved query's aliases name its columns."""
    await _save(engine, "aliased", {"metrics": [{"metric": "orders.total_revenue", "alias": "revenue"},
                                                {"metric": "returns.total_returns", "alias": "returned"}]})
    assert (await strict(engine, "aliased")).columns == ["revenue", "returned"]
    assert (await strict(engine, "aliased", result_binding=SQL_BINDING)).columns == ["revenue", "returned"]


async def test_a_saved_query_with_one_condition(engine: SlayerQueryEngine) -> None:
    await _save(engine, "east", {"metrics": ["orders.total_revenue"], "filters": ["customers.region = 'EAST'"]})
    assert (await strict(engine, "east")).data == [{"orders.total_revenue": 350}]


async def test_a_saved_query_with_two_conditions_is_deferred(engine: SlayerQueryEngine) -> None:
    """A saved query with two conditions is deferred."""
    await _save(engine, "two", {"metrics": ["orders.total_revenue"],
                                "filters": ["orders.amount > 100", "customers.region = 'EAST'"]})
    await strict_error(engine, "two", "E_DEFERRED_MULTIPLE_FILTERS")


async def test_a_refinement_adding_a_condition_is_deferred(engine: SlayerQueryEngine) -> None:
    await _save(engine, "east", {"metrics": ["orders.total_revenue"], "filters": ["customers.region = 'EAST'"]})
    await strict_error(engine, "east", "E_DEFERRED_MULTIPLE_FILTERS", refine={"filters": ["orders.amount > 100"]})


@pytest.mark.parametrize("binding", ["json", "sql"])
async def test_entries_of_one_field_and_one_metric_answer_side_by_side(engine: SlayerQueryEngine,
                                                                       binding: str) -> None:
    """Entries of one field and one metric answer side by side, each pair holding equal values."""
    response = await strict(engine, SIDE_BY_SIDE, result_binding=binding)
    if binding == SQL_BINDING:
        assert response.columns == ["region", "area", "total_revenue", "revenue"]
        got = positional(response)
    else:
        assert response.columns == ["customers.region", "area", "orders.total_revenue", "revenue"]
        got = rows(response)
    assert got == [("EAST", "EAST", 350.0, 350.0), ("WEST", "WEST", 300.0, 300.0)]


async def test_a_bare_and_an_aliased_entry_of_one_field(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"dimensions": ["orders.order_id", {"field": "orders.order_id", "alias": "o"}]},
                            result_binding=SQL_BINDING)
    assert response.columns == ["order_id", "o"]
    assert positional(response) == [("O1", "O1"), ("O2", "O2"), ("O3", "O3"), ("O4", "O4")]


async def test_a_quoted_alias_needs_no_native_spelling(engine: SlayerQueryEngine) -> None:
    """Two quoted aliases differing only in case answer side by side."""
    response = await strict(engine, {"metrics": [{"metric": "orders.total_revenue", "alias": '"Rev"'},
                                                 {"metric": "returns.total_returns", "alias": '"REV"'}]})
    assert response.columns == ["Rev", "REV"]
    assert response.data == [{"Rev": 650, "REV": 35}]


async def test_the_run_answers_the_entries_strict_judged(engine: SlayerQueryEngine,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    """The native run evaluates the judged entries, never a second read of the saved query."""
    await _save(engine, "by_region", BY_REGION)
    judged = engine.saved_query_stages

    async def judged_then_replaced(*args: Any, **kwargs: Any) -> Any:
        out = await judged(*args, **kwargs)
        await _save(engine, "by_region", {"metrics": ["orders.total_revenue"]})
        return out

    monkeypatch.setattr(engine, "saved_query_stages", judged_then_replaced)
    response = await strict(engine, "by_region", result_binding=SQL_BINDING)
    assert response.columns == ["region", "total_revenue"]
    assert positional(response) == [("EAST", 350.0), ("WEST", 300.0)]


@pytest.mark.parametrize(("binding", "name"), [("json", "tickets.ticket_count"), ("sql", "ticket_count")])
async def test_warnings_name_the_columns(engine: SlayerQueryEngine, binding: str, name: str) -> None:
    """A warning names a column by the run's binding, never by its native positional alias."""
    query = {"metrics": ["orders.total_revenue", "tickets.ticket_count"]}
    with pytest.warns(UserWarning) as emitted:
        response = await strict(engine, query, result_binding=binding)
    texts = [str(w.message) for w in emitted] + [w.model_dump_json() for w in response.warnings]
    assert any(name in t for t in texts), texts
    assert not any("ossie_column" in t for t in texts), texts
