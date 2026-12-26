"""Spec: lang/relations › UNNEST reads a list's elements or a relationship's rows as a joined operand."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import (
    BASE_ERROR, MODULE_LOOP, Backend, OSSIE, OSSIE_L2_ERROR, SYNTAX_ERROR, UNSUPPORTED_ERROR, assert_rows, error, refused,
    run,
)
from tests._slayer_sql_unnest_fixtures import lists_only, unnest_engine, unnest_fixtures

backend, shop = unnest_fixtures()
TAGS = ("SELECT tag, COUNT(*) AS n, AGG(c.customer_count) AS k FROM customers c {join} GROUP BY tag "
        "ORDER BY tag NULLS LAST")


@MODULE_LOOP
async def test_a_lists_elements(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    response = await run(shop, TAGS.format(join="CROSS JOIN UNNEST(c.tags) AS u(tag)"))
    assert_rows(response, [("a", 1, 1), ("b", 3, 2)], backend=backend)


@MODULE_LOOP
async def test_left_join_keeps_a_row_with_no_elements(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    response = await run(shop, TAGS.format(join="LEFT JOIN UNNEST(c.tags) AS u(tag) ON TRUE"))
    assert_rows(response, [("a", 1, 1), ("b", 3, 2), (None, 2, 2)], backend=backend)


@MODULE_LOOP
async def test_a_bare_list_name_and_no_column_alias(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    response = await run(shop, "SELECT COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS u WHERE u = 'b'")
    assert_rows(response, [(3,)], backend=backend)


@MODULE_LOOP
async def test_an_element_column_named_by_the_alias(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    response = await run(shop, "SELECT u, COUNT(*) AS n FROM customers c CROSS JOIN UNNEST(c.tags) u GROUP BY u "
                               "ORDER BY u")
    assert response.columns == ["u", "n"]
    assert_rows(response, [("a", 1), ("b", 3)], backend=backend)


@MODULE_LOOP
async def test_a_relationships_rows(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT c.region, COUNT(*) AS n, AGG(o.revenue) AS rev, AGG(c.customer_count) AS k "
                               "FROM customers c CROSS JOIN UNNEST(c.orders) AS o GROUP BY c.region ORDER BY c.region")
    assert_rows(response, [("APAC", 1, 210.0, 1), ("EU", 4, 247.5, 2), ("US", 2, 68.0, 1)], backend=backend)


@MODULE_LOOP
async def test_a_relationship_operands_columns_are_its_datasets(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT o.status, COUNT(*) AS n FROM customers c CROSS JOIN UNNEST(c.orders) AS o "
                               "WHERE c.region = 'EU' GROUP BY o.status ORDER BY o.status")
    assert_rows(response, [("paid", 3), ("void", 1)], backend=backend)


@MODULE_LOOP
async def test_in_a_correlated_subquery(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.orders) AS o "
                               "WHERE o.status = 'open') ORDER BY c.id")
    assert_rows(response, [(3,), (4,)], backend=backend)


@MODULE_LOOP
async def test_a_condition_on_the_operand(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT c.id, COUNT(*) AS n FROM customers c JOIN UNNEST(c.orders) AS o "
                               "ON o.status = 'paid' GROUP BY c.id ORDER BY c.id")
    assert_rows(response, [(1, 2), (2, 1), (3, 1)], backend=backend)


@MODULE_LOOP
async def test_left_join_on_true_keeps_a_customer_with_no_orders(shop: SlayerQueryEngine, backend: str) -> None:
    """Customer 4's only order is open."""
    response = await run(shop, "SELECT c.id, COUNT(o.id) AS n FROM customers c LEFT JOIN UNNEST(c.orders) AS o "
                               "ON o.status = 'paid' GROUP BY c.id ORDER BY c.id")
    assert_rows(response, [(1, 2), (2, 1), (3, 1), (4, 0)], backend=backend)


#: Statement → (typed error, the construct its message names).
REFUSALS = {
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(c.region) AS u": (BASE_ERROR, "region"),
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(x.tags) AS u": (BASE_ERROR, "x.tags"),
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(c.orders) AS o(a)": (BASE_ERROR, "UNNEST"),
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(c.tags) AS u(a, b)": (BASE_ERROR, "UNNEST"),
    "SELECT 1 AS x FROM customers c RIGHT JOIN UNNEST(c.tags) AS u ON TRUE": (BASE_ERROR, "RIGHT"),
    "SELECT 1 AS x FROM customers c FULL JOIN UNNEST(c.orders) AS o ON TRUE": (BASE_ERROR, "FULL"),
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(c.tags, c.tags) AS u": (UNSUPPORTED_ERROR, "UNNEST"),
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(c.tags) WITH ORDINALITY AS u(t, n)": (
        UNSUPPORTED_ERROR, "ORDINALITY"),
    "SELECT 1 AS x FROM customers c CROSS JOIN UNNEST(['a', 'b']) AS u": (UNSUPPORTED_ERROR, "UNNEST"),
}


@MODULE_LOOP
@pytest.mark.parametrize("text", sorted(REFUSALS))
async def test_a_refused_unnest(shop: SlayerQueryEngine, backend: str, text: str) -> None:
    name, construct = REFUSALS[text]
    if "tags" in text:
        lists_only(backend)
    refusal = await refused(shop, text, name)
    assert not isinstance(refusal, error(SYNTAX_ERROR)), refusal
    assert construct.upper() in str(refusal).upper()


@MODULE_LOOP
@pytest.mark.parametrize("operand", ["c.tags", "c.orders"], ids=["list", "relationship"])
async def test_refused_under_ossie(shop: SlayerQueryEngine, backend: str, operand: str) -> None:
    if operand == "c.tags":
        lists_only(backend)
    refusal = await refused(shop, f"SELECT COUNT(*) AS n FROM customers c CROSS JOIN UNNEST({operand}) AS u",
                            OSSIE_L2_ERROR, conformance=OSSIE)
    assert "UNNEST" in refusal.construct.upper()


LIST_IN_SUBQUERY = ("SELECT COUNT(*) AS n FROM customers c "
                    "WHERE EXISTS (SELECT 1 FROM UNNEST(c.tags) AS u(tag) WHERE tag = 'b')")


@MODULE_LOOP
async def test_a_list_of_an_enclosing_row_reads_a_hidden_key(shop: SlayerQueryEngine, backend: Backend,
                                                              tmp_path: Path) -> None:
    lists_only(backend)
    assert_rows(await run(shop, LIST_IN_SUBQUERY), [(2,)], backend=backend)
    async with unnest_engine(backend, tmp_path, hidden_key=True) as engine:
        assert_rows(await run(engine, LIST_IN_SUBQUERY), [(2,)], backend=backend)
