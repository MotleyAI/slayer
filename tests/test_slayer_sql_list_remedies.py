"""Spec: lang/entry-point › A statement's list refusal or warning reads the elements with UNNEST."""

from __future__ import annotations

import re

import pytest

from slayer.core import errors
from slayer.core.warnings import WholeListWarning
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, fix_text, list_fixture, list_refusal
from tests._slayer_sql_fixtures import MODULE_LOOP, run

lists = list_fixture()


def _assert_unnest_fix(error: errors.ListTypeError, *, field: str) -> None:
    fix = fix_text(error)
    assert f"CROSS JOIN UNNEST({field})" in fix, fix
    for text in (fix, str(error.summary), str(error.location or "")):
        assert ".value" not in text, text
        assert_no_minted_name(text)


@MODULE_LOOP
async def test_an_aggregate_over_a_list(lists: SlayerQueryEngine) -> None:
    refused = await list_refusal(lists, "SELECT category, AVG(ratings) AS r FROM products GROUP BY 1")
    _assert_unnest_fix(refused, field="ratings")
    assert "avg(" in fix_text(refused).lower(), fix_text(refused)


@MODULE_LOOP
async def test_a_qualified_field_in_a_cte(lists: SlayerQueryEngine) -> None:
    refused = await list_refusal(
        lists, "WITH t AS (SELECT p.category, MAX(p.ratings) AS m FROM products p GROUP BY 1) SELECT * FROM t")
    _assert_unnest_fix(refused, field="p.ratings")


@MODULE_LOOP
async def test_an_order_by_key_that_is_a_list(lists: SlayerQueryEngine) -> None:
    refused = await list_refusal(lists, "SELECT tags AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1")
    _assert_unnest_fix(refused, field="tags")
    assert "tags" in str(refused.summary), refused.summary


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT id FROM customers WHERE tags > 'a'",
    "SELECT id FROM customers WHERE tags IN ('a', 'b')",
    "SELECT upper(tags) AS u FROM customers",
], ids=["comparison", "in", "function"])
async def test_a_comparison_in_and_a_function_over_a_list(lists: SlayerQueryEngine, text: str) -> None:
    _assert_unnest_fix(await list_refusal(lists, text), field="tags")


@MODULE_LOOP
async def test_an_operand_that_is_no_field(lists: SlayerQueryEngine) -> None:
    refused = await list_refusal(lists, "SELECT MAX(coalesce(tags, tags)) AS m FROM customers")
    fix = fix_text(refused)
    assert "element" in fix.lower(), fix
    assert "UNNEST(" not in fix, fix
    assert ".value" not in fix, fix


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT id FROM customers WHERE COALESCE(tags, tags) = 'a'",
    "SELECT id FROM customers WHERE COALESCE(tags, tags) IN ('a', 'b')",
], ids=["membership", "in"])
async def test_a_no_field_operand_names_no_spelling(lists: SlayerQueryEngine, text: str) -> None:
    fix = fix_text(await list_refusal(lists, text))
    assert "coalesce" not in fix.lower(), fix


@MODULE_LOOP
async def test_the_element_alias_is_one_the_statement_does_not_use(lists: SlayerQueryEngine) -> None:
    fix = fix_text(await list_refusal(lists, "SELECT AVG(e.ratings) AS a FROM products e"))
    assert "UNNEST(e.ratings) AS e2" in fix, fix
    assert "AVG(e2)" in fix, fix


@MODULE_LOOP
@pytest.mark.parametrize(("text", "operation"), [
    ("SELECT tags AS tag, COUNT(*) AS n FROM customers GROUP BY 1", "group"),
    ("SELECT COUNT(DISTINCT tags) AS n FROM customers", "count_distinct"),
], ids=["group", "count_distinct"])
async def test_a_whole_list_warns_in_sql_terms(lists: SlayerQueryEngine, text: str, operation: str) -> None:
    response = await run(lists, text)
    assert response.data
    (warning,) = [w for w in response.warnings if isinstance(w, WholeListWarning)]
    assert warning.operation == operation
    message = warning.human_message()
    assert "CROSS JOIN UNNEST(tags)" in message, message
    assert "tags.value" not in message, message
    assert re.search(r"\([^()]*CROSS JOIN", message) is None, message


@MODULE_LOOP
async def test_a_native_query_keeps_the_element_spelling(lists: SlayerQueryEngine) -> None:
    with pytest.raises(errors.ListTypeError) as raised:
        await lists.execute({"population": "products", "dimensions": ["products.category"],
                             "metrics": ["avg(products.ratings)"]})
    fix = fix_text(raised.value)
    assert "ratings.value" in fix, fix
    assert "UNNEST" not in fix, fix
