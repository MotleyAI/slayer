"""Spec: lang/entry-point › A statement's warnings name a statement part."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.query import SlayerQuery
from slayer.core.warnings import NormalizationWarning
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from slayer.lang.lower import Lowering
from tests._slayer_sql_fixtures import MODULE_LOOP, run
from tests._statement_warning_fixtures import (
    STAGE_INDEX, kind_of, located_kinds, names_part, place_problems, restated, statement_fixture,
)

shop = statement_fixture("shop", granularity=False)

ASSOCIATED = "associated"
PUSHED = "semi_join_pushed"
#: The spec's spelling of the list's elements, and the dataset-qualified one.
ELEMENTS = ("tags.value", "customers.tags.value")
SPELLINGS = pytest.mark.parametrize("element", ELEMENTS, ids=["bare", "qualified"])
GROUPED = "SELECT {element} AS tag, COUNT(*) AS n FROM customers GROUP BY 1"
TWICE = "SELECT {element} AS tag, COUNT(*) AS n, COUNT(*) AS m FROM customers GROUP BY 1"
FILTERED = "SELECT name FROM customers WHERE {condition}"

#: kind → (statement, the statement parts its place may name).
LOCATED = {
    "broadcast": ("SELECT customers.tags.value AS tag, SUM(amount) AS total FROM orders GROUP BY 1 "
                  "WITH (to_many_handling = 'broadcast')", ["total"]),
    ASSOCIATED: ("SELECT customers.tags.value AS tag, SUM(amount) AS total FROM orders GROUP BY 1", ["total"]),
    "unrelated_dataset": ("SELECT customers.tier AS tier, SUM(amount) AS total, AGG(COUNT(products.id)) AS stocked "
                          "FROM orders GROUP BY 1", ["stocked"]),
    "degenerate_reaggregation": ("SELECT customer_id, MAX(SUM(amount)) AS top FROM orders GROUP BY 1", ["top"]),
    PUSHED: (FILTERED.format(condition="customers.tags.value = 'b'"), ["customers.tags.value = 'b'"]),
    "whole_periods_non_nesting": (
        "SELECT date_trunc('week', order_date) AS wk, date_trunc('month', order_date) AS mon, COUNT(*) AS n "
        "FROM orders GROUP BY 1, 2 WITH (whole_periods_only = TRUE)", ["wk", "mon"]),
    "absent_value": (FILTERED.format(condition="tier = 'platinum'"), ["tier = 'platinum'"]),
    "repeated_rows": ("SELECT c.tier, SUM(c.id) AS ids FROM customers c JOIN orders o ON o.customer_id = c.id "
                      "GROUP BY 1", ["ids"]),
}
#: Kinds no statement provokes: restated from a native query's warning.
RESTATED_ONLY = {"normalization"}


async def _warned(engine: SlayerQueryEngine, text: str, kind: str) -> list[Any]:
    """The ``kind`` warnings of statement ``text``; at least one."""
    response = await run(engine, text)
    found = [w for w in response.warnings if w.kind == kind]
    assert found, [w.human_message() for w in response.warnings]
    return found


async def _one(engine: SlayerQueryEngine, text: str, kind: str) -> Any:
    found = await _warned(engine, text, kind)
    assert len(found) == 1, [w.human_message() for w in found]
    return found[0]


@MODULE_LOOP
@SPELLINGS
async def test_an_associated_warning(shop: SlayerQueryEngine, element: str) -> None:
    warning = await _one(shop, GROUPED.format(element=element), ASSOCIATED)
    assert warning.metric == "n"
    assert names_part(warning.location, ["n"]), warning.location
    assert place_problems(warning, names=["n"]) == []


@MODULE_LOOP
@SPELLINGS
async def test_a_warning_inside_a_cte(shop: SlayerQueryEngine, element: str) -> None:
    text = f"WITH t AS ({GROUPED.format(element=element)}) SELECT tag, n FROM t"
    warning = await _one(shop, text, ASSOCIATED)
    assert warning.metric == "n"
    assert names_part(warning.location, ["t"]), warning.location
    assert place_problems(warning, names=["t"]) == []


@MODULE_LOOP
@SPELLINGS
async def test_a_warning_inside_a_subquery(shop: SlayerQueryEngine, element: str) -> None:
    text = f"SELECT x.tag, x.n FROM ({GROUPED.format(element=element)}) AS x"
    warning = await _one(shop, text, ASSOCIATED)
    assert names_part(warning.location, ["x"]), warning.location
    assert place_problems(warning, names=["x"]) == []


@MODULE_LOOP
@SPELLINGS
async def test_two_select_items_of_one_metric(shop: SlayerQueryEngine, element: str) -> None:
    for warning in await _warned(shop, TWICE.format(element=element), ASSOCIATED):
        assert "statement" in warning.location.lower(), warning.location
        assert not names_part(warning.location, ["n", "m"]), warning.location
        assert place_problems(warning, names=[]) == []


@MODULE_LOOP
@SPELLINGS
async def test_a_warning_with_no_metric(shop: SlayerQueryEngine, element: str) -> None:
    condition = f"{element} = 'b'"
    warning = await _one(shop, FILTERED.format(condition=condition), PUSHED)
    assert warning.metric is None
    assert warning.filter_text == condition
    assert condition in warning.human_message()
    assert STAGE_INDEX.search(warning.location) is None, warning.location
    assert place_problems(warning, names=[condition]) == []


@MODULE_LOOP
@pytest.mark.parametrize("kind", LOCATED)
async def test_every_located_kind(shop: SlayerQueryEngine, kind: str) -> None:
    text, names = LOCATED[kind]
    for warning in await _warned(shop, text, kind):
        assert place_problems(warning, names=names) == []


@MODULE_LOOP
async def test_a_normalization_warning_restated(shop: SlayerQueryEngine) -> None:
    text, names = LOCATED[ASSOCIATED]
    conversion = await convert(shop, text, conformance="slayer", data_source=None)
    native = NormalizationWarning(rule_id="MISPLACED_METRIC", original="total", normalized="total",
                                  location="metrics[0].metric")
    assert place_problems(restated(native, conversion), names=names) == []


def test_a_rolled_back_lowering_forgets_the_places_it_noted() -> None:
    lowering = Lowering(None, conformance="slayer", data_source=None)  # pyright: ignore[reportArgumentType]
    lowering.places["kept"] = "CTE kept"
    mark = lowering.mark()
    lowering.places["sql_stage_1"] = "subquery x"
    lowering.rollback(mark)
    assert lowering.places == {"kept": "CTE kept"}


def test_every_located_kind_has_a_case() -> None:
    assert {kind_of(cls) for cls in located_kinds()} == set(LOCATED) | RESTATED_ONLY


@MODULE_LOOP
@pytest.mark.parametrize(("text", "kind"), [
    (GROUPED.format(element=ELEMENTS[1]), ASSOCIATED),
    (FILTERED.format(condition=f"{ELEMENTS[1]} = 'b'"), PUSHED),
    (LOCATED["unrelated_dataset"][0], "unrelated_dataset"),
    (LOCATED["degenerate_reaggregation"][0], "degenerate_reaggregation"),
], ids=["associated", "pushed", "unrelated", "degenerate"])
async def test_a_native_querys_warning_is_unchanged(shop: SlayerQueryEngine, text: str, kind: str) -> None:
    conversion = await convert(shop, text, conformance="slayer", data_source=None)
    [query] = conversion.queries
    response = await shop.execute(SlayerQuery.model_validate(query))
    found = [w for w in response.warnings if w.kind == kind]
    assert found, [w.human_message() for w in response.warnings]
    for warning in found:
        assert getattr(warning, "location") == "stages[0]"
        assert "stages[0]" in warning.human_message()
