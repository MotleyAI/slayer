"""Spec: lang/relations › A dotted name headed by a field names the field's fix; › A list field read as a relation
names the UNNEST form."""

from __future__ import annotations

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, fix_text, list_fixture, refusal
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, RELATION_ERROR, error, run

lists = list_fixture()
GUESS = "Did you mean"


async def _column_refusal(engine: SlayerQueryEngine, text: str, *, name: str) -> str:
    """The column error's whole text; it names ``name`` and guesses nothing."""
    refused = await refusal(engine, text, error(COLUMN_ERROR))
    assert refused.name == name, refused.name
    shown = f"{refused} {fix_text(refused)}"
    assert GUESS not in shown, shown
    assert_no_minted_name(shown)
    return shown


@MODULE_LOOP
async def test_a_list_fields_element_spelling(lists: SlayerQueryEngine) -> None:
    response = await run(lists, "SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1")
    assert sorted((r["tag"], r["n"]) for r in response.data) == [("a", 1), ("b", 2), ("c", 1)]


@MODULE_LOOP
async def test_a_list_fields_other_member(lists: SlayerQueryEngine) -> None:
    shown = await _column_refusal(lists, "SELECT tags.item AS tag, COUNT(*) AS n FROM customers GROUP BY 1",
                                  name="tags.item")
    assert "list" in shown, shown
    assert "CROSS JOIN UNNEST(tags)" in shown, shown


@MODULE_LOOP
async def test_a_timestamp_fields_month(lists: SlayerQueryEngine) -> None:
    shown = await _column_refusal(lists, "SELECT order_date.month AS m, SUM(amount) AS s FROM orders GROUP BY 1",
                                  name="order_date.month")
    assert "date_trunc('month', order_date)" in shown, shown


#: (field, member) → its fix: ``order_date`` is a timestamp, ``shipped_on`` a date.
TRUNCATED = [("order_date", u) for u in ("year", "quarter", "month", "week", "day", "hour", "minute", "second")] + [
    ("shipped_on", u) for u in ("year", "quarter", "month", "week", "day")]
EXTRACTED = [("order_date", "dow"), ("order_date", "day_of_year"), ("order_date", "epoch"), ("shipped_on", "dow"),
             ("shipped_on", "day_of_year")]
NO_FIX = [("shipped_on", u) for u in ("hour", "minute", "second")]


@MODULE_LOOP
@pytest.mark.parametrize(("field", "member"), TRUNCATED, ids=[f"{f}.{m}" for f, m in TRUNCATED])
async def test_a_bucket_member(lists: SlayerQueryEngine, field: str, member: str) -> None:
    shown = await _column_refusal(lists, f"SELECT {field}.{member} AS b, COUNT(*) AS n FROM orders GROUP BY 1",
                                  name=f"{field}.{member}")
    assert f"date_trunc('{member}', {field})" in shown, shown


@MODULE_LOOP
@pytest.mark.parametrize(("field", "member"), EXTRACTED, ids=[f"{f}.{m}" for f, m in EXTRACTED])
async def test_another_date_part_member(lists: SlayerQueryEngine, field: str, member: str) -> None:
    shown = await _column_refusal(lists, f"SELECT {field}.{member} AS b FROM orders", name=f"{field}.{member}")
    assert f"date_part('{member}', {field})" in shown, shown
    assert "date_trunc" not in shown, shown


@MODULE_LOOP
async def test_a_qualified_fields_date_part(lists: SlayerQueryEngine) -> None:
    shown = await _column_refusal(lists, "SELECT o.order_date.dow AS d, COUNT(*) AS n FROM orders o GROUP BY 1",
                                  name="o.order_date.dow")
    assert "date_part('dow', o.order_date)" in shown, shown
    assert "date_trunc" not in shown, shown


@MODULE_LOOP
@pytest.mark.parametrize(("field", "member"), NO_FIX, ids=[f"{f}.{m}" for f, m in NO_FIX])
async def test_a_time_of_day_member_of_a_date(lists: SlayerQueryEngine, field: str, member: str) -> None:
    shown = await _column_refusal(lists, f"SELECT {field}.{member} AS h FROM orders", name=f"{field}.{member}")
    assert "date_trunc" not in shown, shown
    assert "date_part" not in shown, shown


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name"), [
    ("SELECT amount.total AS t FROM orders", "amount.total"),
    ("SELECT amount.id AS t FROM orders", "amount.id"),
], ids=["another member", "a member that is also a column"])
async def test_another_fields_member(lists: SlayerQueryEngine, text: str, name: str) -> None:
    shown = await _column_refusal(lists, text, name=name)
    assert "UNNEST" not in shown, shown
    assert "date_trunc" not in shown, shown
    assert "date_part" not in shown, shown


@MODULE_LOOP
async def test_a_joined_fields_month(lists: SlayerQueryEngine) -> None:
    shown = await _column_refusal(lists, "SELECT o.order_date.month AS m, COUNT(*) AS n FROM orders o JOIN customers c "
                                         "ON c.id = o.customer_id GROUP BY 1", name="o.order_date.month")
    assert "date_trunc('month', o.order_date)" in shown, shown


@MODULE_LOOP
async def test_a_joined_list_path_reads_as_before(lists: SlayerQueryEngine) -> None:
    response = await run(lists, "SELECT c.tags.value AS t, COUNT(*) AS n FROM orders o JOIN customers c "
                                "ON c.id = o.customer_id GROUP BY 1 ORDER BY 1")
    assert [r["t"] for r in response.data] == ["a", "b"]


@MODULE_LOOP
async def test_a_quoted_field_stays_quoted(lists: SlayerQueryEngine) -> None:
    shown = await _column_refusal(lists, 'SELECT "order_date".month AS m FROM orders', name="order_date.month")
    assert """date_trunc('month', "order_date")""" in shown, shown


@MODULE_LOOP
async def test_a_relation_alias_that_is_also_a_field_name(lists: SlayerQueryEngine) -> None:
    response = await run(lists, "SELECT c.name FROM orders JOIN customers c ON c.id = orders.customer_id "
                                "ORDER BY c.name")
    assert [r["name"] for r in response.data] == ["Ann", "Bob"]


@MODULE_LOOP
async def test_a_cte_column_as_the_head(lists: SlayerQueryEngine) -> None:
    shown = await _column_refusal(lists, "WITH t AS (SELECT order_date AS d FROM orders) SELECT d.month FROM t",
                                  name="d.month")
    assert "date_trunc('month', d)" in shown, shown


@MODULE_LOOP
async def test_an_unknown_head_gets_no_field_fix(lists: SlayerQueryEngine) -> None:
    refused = await refusal(lists, "SELECT ordr_date.month AS m FROM orders", error(COLUMN_ERROR))
    assert "date_trunc" not in f"{refused} {fix_text(refused)}"


@MODULE_LOOP
async def test_from_a_list_field(lists: SlayerQueryEngine) -> None:
    refused = await refusal(lists, "SELECT tier, COUNT(*) AS n FROM customers.tags GROUP BY 1", error(RELATION_ERROR))
    shown = f"{refused} {fix_text(refused)}"
    assert refused.name == "customers.tags", refused.name
    assert "list" in shown, shown
    assert "CROSS JOIN UNNEST(customers.tags)" in shown, shown
    assert GUESS not in shown, shown


@MODULE_LOOP
async def test_from_a_quoted_list_field(lists: SlayerQueryEngine) -> None:
    refused = await refusal(lists, 'SELECT tier FROM "customers".tags', error(RELATION_ERROR))
    assert 'CROSS JOIN UNNEST("customers".tags)' in fix_text(refused), fix_text(refused)
