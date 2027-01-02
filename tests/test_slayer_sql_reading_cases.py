"""Spec: lang/readings › A plain aggregate over a path is read as AGG; UNNEST written as a call is read as a joined
UNNEST; A value member read off a list element is read as the element; A path headed by a relationship name is read
from its relation."""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio

from slayer.core.models import Aggregation
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import fix_text
from tests._readings_fixtures import (
    BY_BUYER, BY_TIER, CALL, HEAD, TAG_COUNTS, TO_MANY, TO_MANY_READ, VALUE, assert_fails_alike, assert_read,
    assert_same_as, forgiving, reading_datasets, reading_engine, reading_fixture, readings,
)
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, error

model = reading_fixture()

SUM_PAIR = ("SUM(orders.amount)", "AGG(SUM(orders.amount))")
JOINED = "CROSS JOIN UNNEST(tags) AS e"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def declared_unnest(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The list model, ``orders`` declaring a custom aggregation named ``unnest``."""
    unnest = Aggregation(name="unnest", expression="SUM({value})")
    datasets = [d.model_copy(update={"aggregations": [unnest]}) if d.name == "orders" else d
                for d in reading_datasets()]
    async with reading_engine(tmp_path_factory.mktemp("declared_unnest"), datasets=datasets) as engine:
        yield engine


def _one_call(response_warnings: list[tuple[str, str]], *, written: str, joined: str) -> str:
    """The one reading of a call: ``written``, read as an alias and then ``joined``. Returns ``read_as``."""
    ((was, read_as),) = response_warnings
    assert was == written
    assert read_as.find(joined) > 0, read_as
    return read_as


# --------------------------------------------------------------------------- #
# A plain aggregate over a path is read as AGG
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_to_many_path(model: SlayerQueryEngine) -> None:
    """Spec scenario: A to-many path."""
    response = await assert_read(model, TO_MANY, BY_TIER, pairs=[SUM_PAIR])
    await assert_same_as(model, response, TO_MANY_READ)


@MODULE_LOOP
async def test_a_lists_elements(model: SlayerQueryEngine) -> None:
    """Spec scenario: A list's elements."""
    await assert_read(model, "SELECT COUNT(tags.value) AS n FROM customers", [(3,)],
                      pairs=[("COUNT(tags.value)", "AGG(COUNT(tags.value))")])


@MODULE_LOOP
async def test_a_to_one_path_past_a_joins_alias(model: SlayerQueryEngine) -> None:
    """Spec scenario: A to-one path past a join's alias."""
    await assert_read(model, "SELECT MAX(o.buyer.id) AS m FROM orders o CROSS JOIN products p", [(2,)],
                      pairs=[("MAX(o.buyer.id)", "AGG(MAX(o.buyer.id))")])


@MODULE_LOOP
async def test_two_aggregates_and_one_written_twice(model: SlayerQueryEngine) -> None:
    """Spec scenario: Two aggregates, and one written twice."""
    two = "SELECT tier, SUM(orders.amount) AS s, MAX(orders.amount) AS m FROM customers GROUP BY 1 ORDER BY 1"
    await assert_read(model, two, [("gold", 10.0, 10.0), ("silver", 20.0, 20.0)],
                      pairs=[SUM_PAIR, ("MAX(orders.amount)", "AGG(MAX(orders.amount))")])
    twice = "SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 HAVING SUM(orders.amount) > 15 ORDER BY 1"
    await assert_read(model, twice, [("silver", 20.0)], pairs=[SUM_PAIR])


@MODULE_LOOP
async def test_with_a_filter(model: SlayerQueryEngine) -> None:
    """Spec scenario: With a FILTER, in an expression and under a window (the FILTER)."""
    written = "SUM(orders.amount) FILTER (WHERE orders.amount > 5)"
    await assert_read(model, f"SELECT tier, {written} AS s FROM customers GROUP BY 1 ORDER BY 1", BY_TIER,
                      pairs=[(written, f"AGG({written})")])


@MODULE_LOOP
@pytest.mark.parametrize(("item", "rows"), [
    ("SUM(orders.amount) / COUNT(*) AS r", [("gold", 5.0), ("silver", 20.0)]),
    ("SUM(SUM(orders.amount)) OVER () AS s", [("gold", 30.0), ("silver", 30.0)]),
], ids=["expression", "window"])
async def test_in_an_expression_and_under_a_window(model: SlayerQueryEngine, item: str, rows: list[tuple]) -> None:
    """Spec scenario: With a FILTER, in an expression and under a window."""
    await assert_read(model, f"SELECT tier, {item} FROM customers GROUP BY 1 ORDER BY 1", rows, pairs=[SUM_PAIR])


@MODULE_LOOP
async def test_in_order_by(model: SlayerQueryEngine) -> None:
    await assert_read(model, "SELECT tier FROM customers GROUP BY 1 ORDER BY SUM(orders.amount) DESC",
                      [("silver",), ("gold",)], pairs=[SUM_PAIR])


@MODULE_LOOP
async def test_beside_a_call(model: SlayerQueryEngine) -> None:
    """Spec scenario: Beside a call."""
    text = "SELECT COUNT(tags.value) AS n, COUNT(UNNEST(tags)) AS m FROM customers"
    response = await assert_read(model, text, [(3, 3)], count=2)
    assert sorted(written for written, _ in readings(response.warnings)) == ["COUNT(tags.value)", "UNNEST(tags)"]


@MODULE_LOOP
async def test_an_aggregate_over_from_s_own_fields_is_not_read(model: SlayerQueryEngine) -> None:
    await assert_read(model, "SELECT tier, COUNT(*) AS n, MAX(id) AS m FROM customers GROUP BY 1 ORDER BY 1",
                      [("gold", 2, 3), ("silver", 1, 2)], pairs=[])


# --------------------------------------------------------------------------- #
# UNNEST written as a call is read as a joined UNNEST
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_call_in_the_select_list(model: SlayerQueryEngine) -> None:
    """Spec scenario: A call in the select list."""
    response = await assert_read(model, CALL, TAG_COUNTS, count=1)
    _one_call(readings(response.warnings), written="UNNEST(tags)", joined=JOINED)
    await assert_same_as(
        model, response, f"SELECT e AS t, COUNT(*) AS n FROM customers {JOINED} GROUP BY 1 ORDER BY 1")


@MODULE_LOOP
async def test_beside_other_columns(model: SlayerQueryEngine) -> None:
    """Spec scenario: Beside other columns, in a CTE and in a filter (other columns)."""
    response = await assert_read(model, "SELECT name, UNNEST(tags) AS tag FROM customers ORDER BY 1, 2",
                                 [("Ann", "a"), ("Ann", "b"), ("Bob", "b")], count=1)
    _one_call(readings(response.warnings), written="UNNEST(tags)", joined=JOINED)


@MODULE_LOOP
async def test_the_call_is_reported_as_written(model: SlayerQueryEngine) -> None:
    response = await assert_read(model, "SELECT name, unnest(tags) AS tag FROM customers ORDER BY 1, 2",
                                 [("Ann", "a"), ("Ann", "b"), ("Bob", "b")], count=1)
    _one_call(readings(response.warnings), written="unnest(tags)", joined=JOINED)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT UNNEST(tags) FILTER (WHERE FALSE) AS t FROM customers",
    "SELECT UNNEST(tags PER (tier)) AS t FROM customers",
], ids=["FILTER", "PER"])
async def test_a_call_writing_more_than_its_list_fails_as_without_forgiving(model: SlayerQueryEngine,
                                                                            text: str) -> None:
    await assert_fails_alike(model, text)


@MODULE_LOOP
async def test_in_a_cte(model: SlayerQueryEngine) -> None:
    """Spec scenario: Beside other columns, in a CTE and in a filter (the CTE)."""
    text = ("WITH t AS (SELECT c.name, UNNEST(c.tags) AS tag FROM customers c) "
            "SELECT tag, COUNT(*) AS n FROM t GROUP BY 1 ORDER BY 1")
    response = await assert_read(model, text, TAG_COUNTS, count=1)
    _one_call(readings(response.warnings), written="UNNEST(c.tags)", joined="CROSS JOIN UNNEST(c.tags) AS e")


@MODULE_LOOP
async def test_in_a_filter(model: SlayerQueryEngine) -> None:
    """Spec scenario: Beside other columns, in a CTE and in a filter (the filter)."""
    response = await assert_read(model, "SELECT name FROM customers WHERE UNNEST(tags) = 'a' ORDER BY 1",
                                 [("Ann",)], count=1)
    _one_call(readings(response.warnings), written="UNNEST(tags)", joined=JOINED)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "rows"), [
    ("SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY UNNEST(tags) ORDER BY 1", TAG_COUNTS),
    ("SELECT upper(UNNEST(tags)) AS u FROM customers ORDER BY 1", [("A",), ("B",), ("B",)]),
    ("SELECT COUNT(UNNEST(tags)) AS n FROM customers", [(3,)]),
], ids=["twice", "inside a call", "inside an aggregate"])
async def test_the_same_call_twice_inside_another_call_and_inside_an_aggregate(
        model: SlayerQueryEngine, text: str, rows: list[tuple]) -> None:
    """Spec scenario: The same call twice, inside another call and inside an aggregate."""
    response = await assert_read(model, text, rows, count=1)
    read_as = _one_call(readings(response.warnings), written="UNNEST(tags)", joined=JOINED)
    assert read_as.count("CROSS JOIN") == 1, read_as


@MODULE_LOOP
@pytest.mark.parametrize(("text", "rows", "written", "joined"), [
    ("SELECT name, UNNEST(tags) AS t FROM customers WHERE UNNEST(TAGS) <> 'a' ORDER BY 1, 2",
     [("Ann", "b"), ("Bob", "b")], "UNNEST(tags)", JOINED),
    ("SELECT name, UNNEST(tags) AS t FROM customers WHERE UNNEST(customers.tags) <> 'a' ORDER BY 1, 2",
     [("Ann", "b"), ("Bob", "b")], "UNNEST(tags)", JOINED),
    ("SELECT UNNEST(orders.buyer.tags) AS t FROM orders WHERE UNNEST(orders.BUYER.TAGS) <> 'a' ORDER BY 1",
     [("b",), ("b",)], "UNNEST(orders.buyer.tags)", "CROSS JOIN UNNEST(orders.buyer.tags) AS e"),
], ids=["case", "qualified", "a path"])
async def test_one_list_spelled_two_ways(model: SlayerQueryEngine, text: str, rows: list[tuple], written: str,
                                         joined: str) -> None:
    """Spec scenario: The same call twice (one list, two spellings)."""
    response = await assert_read(model, text, rows, count=1)
    read_as = _one_call(readings(response.warnings), written=written, joined=joined)
    assert read_as.count("CROSS JOIN") == 1, read_as


@MODULE_LOOP
async def test_a_call_in_the_select_list_and_in_the_filter(model: SlayerQueryEngine) -> None:
    """Spec scenario: A call in the select list and in the filter."""
    text = "SELECT name, UNNEST(tags) AS t FROM customers WHERE UNNEST(tags) <> 'a' ORDER BY 1, 2"
    response = await assert_read(model, text, [("Ann", "b"), ("Bob", "b")], count=1)
    read_as = _one_call(readings(response.warnings), written="UNNEST(tags)", joined=JOINED)
    assert read_as.count("CROSS JOIN") == 1, read_as
    await assert_same_as(
        model, response, f"SELECT name, e AS t FROM customers {JOINED} WHERE e <> 'a' ORDER BY 1, 2")


@MODULE_LOOP
async def test_the_alias_is_taken(model: SlayerQueryEngine) -> None:
    """Spec scenario: The alias is taken."""
    text = "SELECT UNNEST(tags) AS e, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1"
    response = await assert_read(model, text, TAG_COUNTS, count=1)
    assert response.columns == ["e", "n"]
    read_as = _one_call(readings(response.warnings), written="UNNEST(tags)",
                        joined="CROSS JOIN UNNEST(tags) AS e2")
    assert read_as.startswith("e2"), read_as


@MODULE_LOOP
async def test_beside_a_join(model: SlayerQueryEngine) -> None:
    """Spec scenario: Beside a join."""
    joined = "CROSS JOIN UNNEST(c.tags) AS e"
    text = ("SELECT UNNEST(c.tags) AS t, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id "
            "GROUP BY 1 ORDER BY 1")
    response = await assert_read(model, text, TAG_COUNTS, count=1)
    _one_call(readings(response.warnings), written="UNNEST(c.tags)", joined=joined)
    await assert_same_as(model, response, "SELECT e AS t, COUNT(*) AS n FROM orders o JOIN customers c "
                                          f"ON c.id = o.customer_id {joined} GROUP BY 1 ORDER BY 1")


@MODULE_LOOP
async def test_a_call_over_a_path_headed_by_a_relationship_name(model: SlayerQueryEngine) -> None:
    """Spec scenario: A call over a path headed by a relationship name."""
    text = "SELECT UNNEST(buyer.tags) AS t, COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY 1"
    response = await assert_read(model, text, TAG_COUNTS, count=2)
    made = dict(readings(response.warnings))
    assert made["buyer.tags"] == "orders.buyer.tags"
    assert "CROSS JOIN UNNEST(" in made["UNNEST(buyer.tags)"], made


@MODULE_LOOP
async def test_in_a_set_operations_input(model: SlayerQueryEngine) -> None:
    """Spec scenario: In a set operation's input."""
    text = "SELECT name FROM customers UNION ALL SELECT UNNEST(tags) FROM customers"
    rows = [("Ann",), ("Bob",), ("Cy",), ("a",), ("b",), ("b",)]
    response = await assert_read(model, text, rows, count=1, ordered=False)
    _one_call(readings(response.warnings), written="UNNEST(tags)", joined=JOINED)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT UNNEST(tags) AS t, UNNEST(ratings) AS r FROM customers CROSS JOIN products",
    "SELECT UNNEST(a.buyer.tags) AS t, UNNEST(b.buyer.tags) AS u FROM orders a JOIN orders b ON a.id = b.id",
    "SELECT UNNEST(name) AS t FROM customers",
    "SELECT o.id FROM orders o JOIN customers c ON UNNEST(c.tags) = 'a'",
    "SELECT UNNEST(tags) AS t",
    "SELECT UNNEST(o.buyer) AS b FROM orders o",
], ids=["two lists", "two relations' lists", "no list", "join condition", "no FROM", "a relationship's rows"])
async def test_a_call_with_no_reading_fails_as_without_forgiving(model: SlayerQueryEngine, text: str) -> None:
    """Spec scenario: Two lists, no list, a join condition and no FROM."""
    await assert_fails_alike(model, text)


@MODULE_LOOP
async def test_a_declared_unnest(declared_unnest: SlayerQueryEngine) -> None:
    """Spec scenario: A declared unnest."""
    await assert_read(declared_unnest, "SELECT unnest(amount) AS t FROM orders", [(30.0,)], pairs=[])


# --------------------------------------------------------------------------- #
# A value member read off a list element is read as the element
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_an_element_alias(model: SlayerQueryEngine) -> None:
    """Spec scenario: An element alias."""
    await assert_read(model, VALUE, TAG_COUNTS, pairs=[("e.value", "e")])


@MODULE_LOOP
@pytest.mark.parametrize(("text", "pair"), [
    ("SELECT u.value AS t FROM customers CROSS JOIN UNNEST(tags) AS u(tag) ORDER BY 1", ("u.value", "u.tag")),
    ('SELECT "El".value AS t FROM customers CROSS JOIN UNNEST(tags) AS "El" ORDER BY 1', ('"El".value', '"El"')),
], ids=["column list", "quoted alias"])
async def test_an_operand_with_a_column_list_and_a_quoted_alias(model: SlayerQueryEngine, text: str,
                                                                pair: tuple[str, str]) -> None:
    """Spec scenarios: An operand with a column list; A quoted alias."""
    await assert_read(model, text, [("a",), ("b",), ("b",)], pairs=[pair])


@MODULE_LOOP
async def test_in_a_correlated_subquery(model: SlayerQueryEngine) -> None:
    """Spec scenario: In a correlated subquery."""
    text = "SELECT c.name FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.tags) AS e WHERE e.value = 'a')"
    await assert_read(model, text, [("Ann",)], pairs=[("e.value", "e")])


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT e.item AS t FROM customers CROSS JOIN UNNEST(tags) AS e",
    "SELECT tag.value AS t FROM customers CROSS JOIN UNNEST(tags) AS u(tag)",
], ids=["another member", "off the column alias"])
async def test_another_member_and_a_member_off_the_column_alias(model: SlayerQueryEngine, text: str) -> None:
    """Spec scenario: Another member, and a member off the column alias."""
    refusal = await assert_fails_alike(model, text)
    assert getattr(refusal, "reading", None) is None


@MODULE_LOOP
async def test_a_relationship_operand(model: SlayerQueryEngine) -> None:
    """Spec scenario: A relationship operand."""
    refusal = await assert_fails_alike(model, "SELECT b.value FROM orders o CROSS JOIN UNNEST(o.buyer) AS b")
    assert isinstance(refusal, error(COLUMN_ERROR)), refusal
    assert getattr(refusal, "reading", None) is None


# --------------------------------------------------------------------------- #
# A path headed by a relationship name is read from its relation
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_relationship_head_beside_a_join(model: SlayerQueryEngine) -> None:
    """Spec scenario: Beside a join."""
    response = await assert_read(model, HEAD, BY_BUYER, pairs=[("buyer.name", "o.buyer.name")])
    await assert_same_as(model, response, HEAD.replace("buyer.name", "o.buyer.name"))


@MODULE_LOOP
async def test_a_relationship_head_in_an_unnest_path(model: SlayerQueryEngine) -> None:
    """Spec scenario: In an UNNEST path."""
    text = "SELECT e AS tag, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(buyer.tags) AS e GROUP BY 1 ORDER BY 1"
    await assert_read(model, text, TAG_COUNTS, pairs=[("buyer.tags", "orders.buyer.tags")])


@MODULE_LOOP
async def test_two_relations_have_the_relationship(model: SlayerQueryEngine) -> None:
    """Spec scenario: Two relations have the relationship."""
    refusal = await assert_fails_alike(model, "SELECT buyer.name FROM orders a JOIN orders b ON a.id = b.id")
    assert isinstance(refusal, error(COLUMN_ERROR)), refusal
    fix = fix_text(refusal)
    assert "a.buyer.name" in fix, fix
    assert "b.buyer.name" in fix, fix
    assert getattr(refusal, "reading", None) is None


@MODULE_LOOP
async def test_a_reading_needs_forgiving(model: SlayerQueryEngine) -> None:
    for text in (TO_MANY, CALL, VALUE, HEAD):
        with pytest.raises(ValueError):  # noqa: PT011 — every typed refusal is a ValueError
            await model.execute_slayer_sql(text)
    assert readings((await forgiving(model, VALUE)).warnings) == [("e.value", "e")]
