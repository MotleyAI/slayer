"""Spec: lang/relations › Names in an expression resolve by one order (capture); › A relation's columns are its
fields and its measures (a CTE column by its JSON name); › A list field's value member reads its elements (a plain
aggregate over the elements)."""

from __future__ import annotations

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._capture_fixtures import REFERENCES, assert_reads_as, capture_fixture, json_rows, refused_unread
from tests._list_fix_fixtures import fix_text, list_fixture, list_model_fixture
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR,
    CONFORMANCES,
    MODULE_LOOP,
    OSSIE,
    OSSIE_L2_ERROR,
    assert_rows,
    refused,
    result_rows,
    run,
    scott_fixtures,
)

backend, scott = scott_fixtures()
shop = capture_fixture()
model = list_model_fixture("model")
lists = list_fixture()

JOINED = "orders o JOIN customers c ON c.id = o.customer_id"
JOINED_POPULATION = {"dataset": "orders", "alias": "o", "joins": [
    {"type": "inner", "dataset": "customers", "alias": "c", "on": "c.id = o.customer_id"}]}
NAMES = [("Ann",), ("Bob",), ("Cy",)]


# --------------------------------------------------------------------------- #
# A captured head, and the rest read as a JSON query reads it
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_an_alias_captures_only_the_head(shop: SlayerQueryEngine) -> None:
    await assert_reads_as(
        shop, "SELECT o.status, sum(o.amount) FROM orders o WHERE o.amount_sum > 100 GROUP BY 1",
        {"population": {"dataset": "orders", "alias": "o"}, "dimensions": ["o.status"], "metrics": ["sum(o.amount)"],
         "filters": ["o.amount_sum > 100"]})


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_column_wins_over_a_name_the_query_declares(shop: SlayerQueryEngine, conformance: str) -> None:
    """Read as the alias, the condition would keep ``paid`` alone."""
    response = await run(shop, "SELECT status, sum(discount) AS amount FROM orders WHERE amount > 3 GROUP BY 1",
                         conformance=conformance)
    assert sorted(result_rows(response)) == [("open", None), ("paid", 18.0), ("void", None)]


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name"), [("SELECT status, nosuch.thing FROM orders", "nosuch.thing"),
                                            ("SELECT status FROM orders WHERE nope > 1", "nope")])
async def test_a_name_nothing_reads(shop: SlayerQueryEngine, text: str, name: str) -> None:
    refusal = await refused(shop, text, COLUMN_ERROR)
    assert refusal.name == name


# --------------------------------------------------------------------------- #
# A hidden relation name
# --------------------------------------------------------------------------- #
#: Statement → the relation its alias hides.
HIDDEN = {f"SELECT customers.name FROM {JOINED}": "customers", f"SELECT orders.amount FROM {JOINED}": "orders",
          "SELECT orders.amount FROM orders o": "orders"}


@MODULE_LOOP
@pytest.mark.parametrize("text", HIDDEN, ids=["the joined relation", "the first relation", "one relation"])
async def test_a_hidden_relation_name_is_refused_never_passed_on(model: SlayerQueryEngine, text: str) -> None:
    refusal = await refused(model, text, COLUMN_ERROR)
    assert HIDDEN[text] in refusal.name
    assert "alias" in str(refusal)


@MODULE_LOOP
async def test_the_json_query_reads_the_hidden_name_as_a_path(model: SlayerQueryEngine) -> None:
    rows = await json_rows(model, {"population": JOINED_POPULATION, "dimensions": ["customers.name"],
                                   "distinct_dimension_values": False})
    assert sorted(rows) == NAMES


@MODULE_LOOP
async def test_the_alias_reads_the_hidden_relation(model: SlayerQueryEngine) -> None:
    assert_rows(await run(model, f"SELECT c.name FROM {JOINED} ORDER BY 1"), NAMES, backend="duckdb")


# --------------------------------------------------------------------------- #
# A correlated name
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("relation", "head"), [("scott_model.dept d", "d"), ("scott_model.dept", "dept")],
                         ids=["an alias", "a name the subquery's relation also reaches"])
async def test_a_correlated_name_is_tried_before_it_is_passed_through(scott: SlayerQueryEngine, backend: str,
                                                                       relation: str, head: str) -> None:
    response = await run(scott, f"SELECT {head}.deptno, (SELECT COUNT(*) FROM scott_model.emp x "
                                f"WHERE x.deptno = {head}.deptno) AS n FROM {relation} ORDER BY 1")
    assert_rows(response, [(10, 3), (20, 5), (30, 6), (40, 0)], backend=backend)


@MODULE_LOOP
async def test_a_qualifier_the_subquery_captures_is_never_the_enclosing_querys(scott: SlayerQueryEngine) -> None:
    """``emp d`` hides the enclosing ``dept d``: ``emp`` has no ``loc``."""
    refusal = await refused(scott, "SELECT d.deptno FROM scott_model.dept d WHERE EXISTS "
                                   "(SELECT 1 FROM scott_model.emp d WHERE d.loc = 'DALLAS')", COLUMN_ERROR)
    assert refusal.name == "d.loc"


# --------------------------------------------------------------------------- #
# ossie reads captured names only
# --------------------------------------------------------------------------- #
#: ``AGG(<aggregate>)`` is refused under ossie for itself, with another error.
UNCAPTURED = sorted(kind for kind, reference in REFERENCES.items()
                    if not reference.captured and "AGG(" not in reference.statement)
TOTALS = "SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp {where} GROUP BY 1 {having} ORDER BY 1"


@MODULE_LOOP
@pytest.mark.parametrize("kind", UNCAPTURED)
async def test_ossie_refuses_a_name_from_does_not_capture(shop: SlayerQueryEngine, kind: str) -> None:
    await refused(shop, REFERENCES[kind].statement, OSSIE_L2_ERROR, conformance=OSSIE)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    TOTALS.format(where="", having="HAVING total > 9000"), TOTALS.format(where="WHERE total > 9000", having=""),
    "SELECT dept.dname, count(emp.*) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1",
], ids=["a select alias in having", "a select alias in where", "a reached dataset"])
async def test_ossie_refuses_the_uncaptured_names_of_the_scott_scenarios(scott: SlayerQueryEngine, text: str) -> None:
    await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)


# --------------------------------------------------------------------------- #
# A CTE column by the name a later stage of a JSON query reads it by
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_native_named_cte_column_with_no_setting(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1) "
                                "SELECT s.deptno, s.sal_sum FROM s ORDER BY 1")
    assert_rows(response, [(10, 8750), (20, 10875), (30, 9400)], backend=backend)


@MODULE_LOOP
async def test_unaliased_cte_items_sharing_a_column_name_are_named_as_the_json_stage_names_them(
    shop: SlayerQueryEngine,
) -> None:
    text = ("WITH s AS (SELECT orders.id, customers.id FROM orders GROUP BY 1, 2) "
            "SELECT s.id, s.customers__id FROM s ORDER BY 1")
    stages = [{"name": "s", "population": "orders", "dimensions": ["orders.id", "customers.id"]},
              {"population": "s", "dimensions": ["s.id", "s.customers__id"], "order": [{"field": "s.id"}]}]
    await assert_reads_as(shop, text, stages)


# --------------------------------------------------------------------------- #
# A name over a composed subquery, and a star over a reached dataset
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT orders.status FROM (SELECT id FROM orders) t",
                                  "SELECT orders.amount FROM (SELECT status FROM orders) t"],
                         ids=["beside the key", "beside a field"])
async def test_a_name_a_subquery_does_not_select_is_refused(shop: SlayerQueryEngine, text: str) -> None:
    await refused_unread(shop, text)


@MODULE_LOOP
async def test_a_star_over_a_reached_dataset_passes_through(shop: SlayerQueryEngine) -> None:
    await assert_reads_as(shop, "SELECT customers.*, COUNT(*) AS n FROM orders GROUP BY customers.*",
                          {"population": "orders", "dimensions": ["customers.*"],
                           "metrics": [{"metric": "count(orders.*)", "alias": "n"}]})


# --------------------------------------------------------------------------- #
# A plain aggregate over a list's elements
# --------------------------------------------------------------------------- #
COUNTED = "SELECT {call} AS n FROM customers"


@MODULE_LOOP
async def test_a_plain_aggregate_over_the_elements_is_refused(lists: SlayerQueryEngine) -> None:
    qualified = await refused_unread(lists, COUNTED.format(call="COUNT(customers.tags.value)"))
    short = await refused_unread(lists, COUNTED.format(call="COUNT(tags.value)"), type(qualified))
    assert "AGG(COUNT(tags.value))" in fix_text(short), short
    assert "CROSS JOIN UNNEST(tags)" in fix_text(short), short


@MODULE_LOOP
async def test_agg_over_the_elements_counts_them(lists: SlayerQueryEngine) -> None:
    assert result_rows(await run(lists, COUNTED.format(call="AGG(COUNT(tags.value))"))) == [(5,)]
