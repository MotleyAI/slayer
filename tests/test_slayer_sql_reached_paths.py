"""Spec: lang/relations › A path headed by a reached dataset is read from the one relation that reaches it; › UNNEST
reads a list's elements or a relationship's rows as a joined operand; › Names in an expression resolve by one order
(hidden names); › A name that names nothing suggests the closest visible name (dotted paths)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._deprecated_input_helpers import deprecated_in
from tests._list_fix_fixtures import assert_no_minted_name, fix_text, list_model_fixture, refusal
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR,
    MODULE_LOOP,
    OSSIE,
    OSSIE_L2_ERROR,
    RELATION_ERROR,
    assert_rows,
    error,
    result_rows,
    run,
)

#: ``orders``' relationship to ``customers``: unnamed, named ``buyer``, and declared twice.
model = list_model_fixture("model")
buyer = list_model_fixture("buyer", "buyer")
two_edges = list_model_fixture("two_edges", "buyer", "payer")
#: ``customers`` declares two relationships to ``orders``, which declares none.
two_inbound = list_model_fixture("two_inbound", inbound=("first", "last"))
#: Each of ``orders`` and ``customers`` declares one relationship to the other.
both_ways = list_model_fixture("both_ways", "buyer", inbound=("returned",))

GUESS = "Did you mean"
ORDERS_COLUMNS = ("customer_id", "order_date", "shipped_on", "amount")
CUSTOMERS_COLUMNS = ["id", "name", "tier", "tags"]


def _shown(refused: Any) -> str:
    return f"{refused} {fix_text(refused)}"


async def _column_refusal(engine: SlayerQueryEngine, text: str) -> Any:
    refused = await refusal(engine, text, error(COLUMN_ERROR))
    assert_no_minted_name(_shown(refused))
    return refused


async def _ambiguous(engine: SlayerQueryEngine, text: str, *, readings: Sequence[str]) -> None:
    refused = await _column_refusal(engine, text)
    assert refused.ambiguous, refused
    shown = _shown(refused)
    for reading in readings:
        assert reading in shown, shown
    assert GUESS not in shown, shown


async def _unguessed(engine: SlayerQueryEngine, text: str, *, name: str) -> str:
    """The column error's text: it names ``name`` and guesses nothing."""
    refused = await _column_refusal(engine, text)
    assert refused.name == name, refused
    assert not refused.ambiguous, refused
    shown = _shown(refused)
    assert GUESS not in shown, shown
    return shown


async def _rows(engine: SlayerQueryEngine, text: str, want: Sequence[Sequence[Any]]) -> None:
    assert_rows(await run(engine, text), want, backend="duckdb")


# --------------------------------------------------------------------------- #
# A path headed by a reached dataset
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_model_holds_three_orders(model: SlayerQueryEngine) -> None:
    await _rows(model, "SELECT COUNT(*) AS n FROM orders", [(3,)])


@MODULE_LOOP
async def test_a_reached_dataset_beside_an_unnest(model: SlayerQueryEngine) -> None:
    await _rows(model, "SELECT customers.name, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(customers.tags) AS e "
                       "GROUP BY 1 ORDER BY 1", [("Ann", 2), ("Bob", 1)])


@MODULE_LOOP
async def test_a_reached_dataset_beside_a_join(model: SlayerQueryEngine) -> None:
    want = [("Ann", 3), ("Bob", 3), ("Cy", 3)]
    for head in ("customers", "o.customers"):
        await _rows(model, f"SELECT {head}.name, COUNT(*) AS n FROM orders o CROSS JOIN products p "
                           "GROUP BY 1 ORDER BY 1", want)


@MODULE_LOOP
async def test_two_relations_reach_the_head(model: SlayerQueryEngine) -> None:
    await _ambiguous(model, "SELECT customers.name FROM orders a JOIN orders b ON a.id = b.id",
                     readings=("a.customers.name", "b.customers.name"))


@MODULE_LOOP
@pytest.mark.parametrize(("text", "readings"), [
    ("SELECT customers.name FROM orders o CROSS JOIN products p", ("o.buyer.name", "o.payer.name")),
    ("SELECT e FROM orders CROSS JOIN UNNEST(customers.tags) AS e", ("orders.buyer.tags", "orders.payer.tags")),
    ("SELECT e FROM orders o CROSS JOIN UNNEST(o.customers.tags) AS e", ("o.buyer.tags", "o.payer.tags")),
], ids=["expression", "unnest head", "unnest hop"])
async def test_two_relationships_reach_the_head(two_edges: SlayerQueryEngine, text: str,
                                                readings: tuple[str, ...]) -> None:
    await _ambiguous(two_edges, text, readings=readings)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "readings"), [
    ("SELECT customers.name FROM orders o CROSS JOIN products p", ("o.first.name", "o.last.name")),
    ("SELECT e FROM orders CROSS JOIN UNNEST(customers.tags) AS e", ("orders.first.tags", "orders.last.tags")),
    ("SELECT customers.name FROM orders o JOIN orders p ON o.id = p.id", ("o.first.name", "p.first.name")),
], ids=["expression", "unnest head", "two relations"])
async def test_two_relationships_declared_on_the_head(two_inbound: SlayerQueryEngine, text: str,
                                                      readings: tuple[str, ...]) -> None:
    await _ambiguous(two_inbound, text, readings=readings)


@MODULE_LOOP
async def test_a_relationship_declared_on_each_side(both_ways: SlayerQueryEngine) -> None:
    await _ambiguous(both_ways, "SELECT customers.name FROM orders o CROSS JOIN products p",
                     readings=("o.buyer.name", "o.returned.name"))


@MODULE_LOOP
@pytest.mark.parametrize(("text", "fix"), [
    ("SELECT buyer.name FROM orders o CROSS JOIN products p", "o.buyer.name"),
    ("SELECT e FROM orders CROSS JOIN UNNEST(buyer.tags) AS e", "orders.buyer.tags"),
], ids=["expression", "unnest"])
async def test_a_relationship_name_as_the_head(buyer: SlayerQueryEngine, text: str, fix: str) -> None:
    refused = await _column_refusal(buyer, text)
    assert not refused.ambiguous, refused
    assert fix in _shown(refused), _shown(refused)


@MODULE_LOOP
async def test_a_relationship_name_head_of_one_relation_still_runs(buyer: SlayerQueryEngine) -> None:
    response = await run(buyer, "SELECT buyer.name FROM orders ORDER BY 1")
    assert_rows(response, [("Ann",), ("Bob",), ("Cy",)], backend="duckdb")
    assert deprecated_in(response.warnings), response.warnings


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name", "dataset"), [
    ("SELECT products.category FROM orders o CROSS JOIN UNNEST(o.customers.tags) AS e", "products.category",
     "products"),
    ("SELECT time_spine.timestamp FROM orders o CROSS JOIN products p", "time_spine.timestamp", "time_spine"),
], ids=["dataset", "time spine"])
async def test_a_dataset_no_relation_reaches(model: SlayerQueryEngine, text: str, name: str, dataset: str) -> None:
    shown = await _unguessed(model, text, name=name)
    assert "relationship" in shown, shown
    assert dataset in shown.replace(name, ""), shown


@MODULE_LOOP
async def test_a_relation_name_its_alias_hides(model: SlayerQueryEngine) -> None:
    shown = await _unguessed(model, "SELECT e FROM orders o JOIN customers c ON c.id = o.customer_id "
                                    "CROSS JOIN UNNEST(customers.tags) AS e", name="customers.tags")
    assert "named by its alias" in shown, shown


async def _outcome(engine: SlayerQueryEngine, text: str) -> tuple[Any, Any]:
    """The statement's rows, or its error."""
    try:
        return result_rows(await run(engine, text)), None
    except Exception as raised:  # noqa: BLE001 — the two spellings are compared whatever they raise
        return None, raised


@MODULE_LOOP
async def test_a_relationship_declared_on_the_other_dataset(model: SlayerQueryEngine) -> None:
    text = "SELECT e, SUM({path}) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"
    rows, raised = await _outcome(model, text.format(path="orders.amount"))
    want_rows, want_raised = await _outcome(model, text.format(path="customers.orders.amount"))
    assert rows == want_rows, (rows, raised)
    assert type(raised) is type(want_raised), raised
    if raised is not None:
        assert getattr(raised, "name", None) != "orders.amount", raised
        assert "customers.orders.amount" in str(raised), raised


@MODULE_LOOP
async def test_under_the_ossie_conformance(model: SlayerQueryEngine) -> None:
    for head in ("customers", "o.customers"):
        with pytest.raises(error(OSSIE_L2_ERROR)) as raised:
            await run(model, f"SELECT {head}.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1",
                      conformance=OSSIE)
        assert "relationship path" in str(raised.value), raised.value


@MODULE_LOOP
async def test_one_relation_without_unnest_is_unchanged(model: SlayerQueryEngine) -> None:
    response = await run(model, "SELECT customers.name FROM orders ORDER BY 1")
    assert_rows(response, [("Ann",), ("Bob",), ("Cy",)], backend="duckdb")
    assert not deprecated_in(response.warnings), response.warnings


# --------------------------------------------------------------------------- #
# Hidden names
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_hidden_name_read_from_the_enclosing_query(model: SlayerQueryEngine) -> None:
    await _rows(model, "SELECT name FROM customers WHERE EXISTS (SELECT 1 FROM customers c2 "
                       "WHERE c2.id = customers.id AND c2.tier = 'gold') ORDER BY name", [("Ann",), ("Cy",)])


@MODULE_LOOP
async def test_a_hidden_name_no_enclosing_query_has(model: SlayerQueryEngine) -> None:
    refused = await _column_refusal(model, "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM customers c2 "
                                           "WHERE customers.id = orders.customer_id)")
    assert "customers" in refused.name, refused
    assert "named by its alias" in _shown(refused), _shown(refused)


# --------------------------------------------------------------------------- #
# UNNEST's path
# --------------------------------------------------------------------------- #
TAGGED = "SELECT e AS tag, COUNT(*) AS n, SUM(amount) AS s FROM orders {join} GROUP BY 1 ORDER BY 1 NULLS LAST"


@MODULE_LOOP
@pytest.mark.parametrize(("join", "want"), [
    ("CROSS JOIN UNNEST(customers.tags) AS e", [("a", 1, 10.0), ("b", 2, 30.0)]),
    ("CROSS JOIN UNNEST(orders.customers.tags) AS e", [("a", 1, 10.0), ("b", 2, 30.0)]),
    ("LEFT JOIN UNNEST(customers.tags) AS e ON TRUE", [("a", 1, 10.0), ("b", 2, 30.0), (None, 1, 5.0)]),
    ("JOIN UNNEST(customers.tags) AS e ON e = 'b'", [("b", 2, 30.0)]),
], ids=["cross join", "qualified", "left join", "condition"])
async def test_a_list_of_a_reached_dataset(model: SlayerQueryEngine, join: str, want: list[tuple[Any, ...]]) -> None:
    await _rows(model, TAGGED.format(join=join), want)


@MODULE_LOOP
async def test_a_reached_datasets_rows(model: SlayerQueryEngine) -> None:
    await _rows(model, "SELECT c2.name, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(customers) AS c2 "
                       "GROUP BY 1 ORDER BY 1", [("Ann", 1), ("Bob", 1), ("Cy", 1)])


@MODULE_LOOP
@pytest.mark.parametrize("hop", ["customers", "buyer"])
async def test_a_hop_spelled_by_the_dataset_it_reaches(buyer: SlayerQueryEngine, hop: str) -> None:
    await _rows(buyer, f"SELECT e AS tag, COUNT(*) AS n FROM orders o CROSS JOIN UNNEST(o.{hop}.tags) AS e "
                       "GROUP BY 1 ORDER BY 1", [("a", 1), ("b", 2)])


@MODULE_LOOP
@pytest.mark.parametrize(("text", "want"), [
    ("SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM UNNEST(customers.tags) AS e WHERE e = 'a') ORDER BY id",
     [(1,)]),
    ("SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM UNNEST(tags) AS e WHERE e = 'b') ORDER BY id",
     [(1,), (2,)]),
    ("SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM UNNEST(customers.tags) AS e WHERE e = 'b') ORDER BY id",
     [(1,), (2,)]),
], ids=["reached list", "bare list", "relation-named list"])
async def test_a_reached_list_in_a_subquery_without_aliases(model: SlayerQueryEngine, text: str,
                                                            want: list[tuple[Any, ...]]) -> None:
    await _rows(model, text, want)


def _no_orders_guess(refused: Any) -> None:
    suggestion = fix_text(refused)
    assert not any(column in suggestion for column in ORDERS_COLUMNS), suggestion


@MODULE_LOOP
@pytest.mark.parametrize("join", ["orders CROSS JOIN UNNEST(customers.tagz)", "orders o CROSS JOIN UNNEST(o.customers.tagz)"])
async def test_a_misspelled_list_field_is_guessed_in_its_dataset(model: SlayerQueryEngine, join: str) -> None:
    refused = await _column_refusal(model, f"SELECT e FROM {join} AS e")
    assert refused.candidates == CUSTOMERS_COLUMNS, refused.candidates
    assert fix_text(refused) == "Did you mean 'tags'?", fix_text(refused)


@MODULE_LOOP
@pytest.mark.parametrize(("join", "path"), [
    ("orders o CROSS JOIN UNNEST(o.custmers.tags)", "o.custmers.tags"),
    ("orders CROSS JOIN UNNEST(custmers.tags)", "custmers.tags"),
])
async def test_a_misspelled_hop_names_the_path(model: SlayerQueryEngine, join: str, path: str) -> None:
    refused = await _column_refusal(model, f"SELECT e FROM {join} AS e")
    assert refused.name == path, refused
    _no_orders_guess(refused)


@MODULE_LOOP
async def test_a_reached_field_that_is_no_list(model: SlayerQueryEngine) -> None:
    refused = await refusal(model, "SELECT e FROM orders CROSS JOIN UNNEST(customers.name) AS e",
                            error(RELATION_ERROR))
    assert "customers.name" in _shown(refused), _shown(refused)
    _no_orders_guess(refused)


@MODULE_LOOP
async def test_a_dotted_path_is_never_guessed_as_a_whole(model: SlayerQueryEngine) -> None:
    await _unguessed(model, "SELECT e FROM orders CROSS JOIN UNNEST(customer.tags) AS e", name="customer.tags")
