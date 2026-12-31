"""Spec: models/join-cardinality › Stage outputs carry their provable uniqueness (a raw-row stage's derived keys),
› Trusted hops (a derived key's trust), › A grain determines a dataset only through a cell key (a derived key);
queries/multi-stage › Inherited edges re-derive their cardinality from the stage grain (a derived key).

Seeds: ``tests/_raw_row_keys_fixtures.py``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.query import SlayerQuery
from tests._list_fix_fixtures import LIST_DS, list_engine
from tests._raw_row_keys_fixtures import (
    BACKENDS, FEB, JAN, ORDER_LINES, customers, keys_engine, keys_of, save_query, save_statement, warning_kinds, with_datasets,
)
from tests._slayer_sql_fixtures import assert_rows, run

TOTALS = "WITH t AS (SELECT s.month AS month, s.region AS region, SUM(s.amount) AS amount FROM sales s GROUP BY 1, 2) "
NO_KEY: tuple[list[str], set[frozenset[str]]] = ([], set())
WARNED = {"broadcast", "associated", "repeated_rows"}


def _key(*members: str) -> tuple[list[str], set[frozenset[str]]]:
    return [], {frozenset(members)}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _sales_onto(target: str, to_columns: list[str], dimension: str) -> dict[str, Any]:
    """``sum(sales.amount)`` by ``dimension``, ``sales`` joined to ``target`` on its month and region."""
    return {"population": "sales", "extensions": [{"dataset": "sales", "relationships": [{
        "to": target, "from_columns": ["month", "region"], "to_columns": to_columns}]}],
        "dimensions": [dimension], "metrics": [{"metric": "sum(sales.amount)", "alias": "total"}],
        "to_many_handling": "error"}


def _orders_onto_stage(stage: dict[str, Any], dimension: str, **rest: Any) -> list[SlayerQuery | dict]:
    """``stage`` (named ``c``), then ``sum(orders.amount)`` by ``dimension``, ``orders`` joined to ``c`` on
    ``customer_id → id``."""
    return [SlayerQuery.model_validate({"name": "c", **stage}), SlayerQuery.model_validate({
        "population": "orders", "extensions": [{"dataset": "orders", "relationships": [{
            "to": "c", "from_columns": ["customer_id"], "to_columns": ["id"]}]}],
        "dimensions": [dimension], "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}], **rest})]


def _raw(population: str, *dimensions: str) -> dict[str, Any]:
    return {"population": population, "dimensions": list(dimensions), "distinct_dimension_values": False}


# --------------------------------------------------------------------------- #
# Stage outputs carry their provable uniqueness
# --------------------------------------------------------------------------- #
async def test_a_projection_of_a_keyed_dataset_keeps_its_key(backend: str) -> None:
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "proj", "SELECT c.month AS m, c.region AS r, c.target AS target "
                                                     "FROM cells c")
        response = await engine.execute(_sales_onto("proj", ["m", "r"], "proj.target"))
    assert keys_of(model) == _key("m", "r")
    assert_rows(response, [(10.0, 12.0), (30.0, 1.0)], backend=backend, ordered=False)
    assert not warning_kinds(response) & WARNED


@pytest.mark.parametrize("statement", [
    "SELECT CAST(c.month AS DATE) AS m, c.region AS r, c.target AS target FROM cells c",
    "SELECT c.month AS m, c.target AS target FROM cells c",
], ids=["an expression", "a key field left out"])
async def test_a_key_field_read_through_an_expression_gives_no_key(backend: str, statement: str) -> None:
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "proj", statement)
    assert keys_of(model) == NO_KEY


@pytest.mark.parametrize(("join", "rows"), [("LEFT JOIN", 3), ("JOIN", 2)], ids=["left", "inner"])
async def test_a_to_one_join_keeps_the_populations_key(backend: str, join: str, rows: int) -> None:
    statement = (f"{TOTALS}SELECT c.month AS month, c.region AS region, t.amount AS amount FROM cells c "
                 f"{join} t ON t.month = c.month AND t.region = c.region")
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "joined", statement)
        response = await run(engine, "SELECT COUNT(*) AS n FROM joined")
    assert keys_of(model) == _key("month", "region")
    assert_rows(response, [(rows,)], backend=backend)


@pytest.mark.parametrize(("selected", "expected"), [
    ("o.id AS order_id, l.id AS line_id, l.qty AS qty", _key("order_id", "line_id")),
    ("o.id AS order_id, l.qty AS qty", NO_KEY),
], ids=["both keys", "one key"])
async def test_a_to_many_join_is_keyed_by_both_aliases(backend: str, selected: str,
                                                        expected: tuple[list[str], set[frozenset[str]]]) -> None:
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "ol", f"SELECT {selected} FROM orders o JOIN lines l "
                                                   "ON l.order_id = o.id")
    assert keys_of(model) == expected


async def test_a_null_padded_part_counts_as_one_value(backend: str) -> None:
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "ol", ORDER_LINES)
        response = await run(engine, "SELECT order_id, line_id FROM ol WHERE order_id = 4")
    assert keys_of(model) == _key("order_id", "line_id")
    assert_rows(response, [(4, None)], backend=backend)


@pytest.mark.parametrize("join", ["RIGHT JOIN", "FULL JOIN"], ids=["right", "full"])
async def test_a_join_that_keeps_unmatched_rows_of_the_other_side(backend: str, join: str) -> None:
    statement = f"SELECT o.id AS order_id, c.id AS customer_id FROM orders o {join} customers c ON o.customer_id = c.id"
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "oc", statement)
        response = await run(engine, "SELECT order_id, customer_id FROM oc WHERE order_id IS NULL")
    assert keys_of(model) == _key("order_id", "customer_id")
    assert_rows(response, [(None, 4), (None, 5)], backend=backend, ordered=False)


async def test_a_nested_join_tree_is_keyed_by_the_aliases_that_identify_it(backend: str) -> None:
    """``c`` is pinned by ``o``, which ``l`` does not pin: ``o`` and ``l`` identify the relation."""
    statement = ("SELECT o.id AS order_id, l.id AS line_id, c.tier AS tier FROM orders o "
                 "JOIN lines l ON l.order_id = o.id LEFT JOIN customers c ON c.id = o.customer_id")
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "olc", statement)
    assert keys_of(model) == _key("order_id", "line_id")


async def test_a_cross_join_is_keyed_by_both_sides(backend: str) -> None:
    statement = ("WITH ms AS (SELECT c.month AS month FROM cells c GROUP BY 1), "
                 "rs AS (SELECT c.region AS region FROM cells c GROUP BY 1) "
                 "SELECT ms.month AS month, rs.region AS region FROM ms CROSS JOIN rs")
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "grid", statement)
    assert keys_of(model) == _key("month", "region")


@pytest.mark.parametrize("tail", ["LIMIT 10", "ORDER BY b.month LIMIT 10 OFFSET 1"], ids=["limit", "offset"])
async def test_a_key_passes_down_a_chain_of_stages(backend: str, tail: str) -> None:
    statement = ("WITH base AS (SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c) "
                 "SELECT b.month AS month, b.region AS region, "
                 "lag(b.target) OVER (PARTITION BY b.region ORDER BY b.month) AS prev "
                 f"FROM base b WHERE b.target > 0 {tail}")
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "chain", statement)
    assert keys_of(model) == _key("month", "region")


@pytest.mark.parametrize("statement", [
    "SELECT n.body AS body FROM notes n",
    "WITH u AS (SELECT c.month AS month, c.region AS region FROM cells c UNION ALL "
    "SELECT c.month AS month, c.region AS region FROM cells c) SELECT u.month AS month, u.region AS region FROM u",
], ids=["a keyless table", "a union all"])
async def test_a_source_with_no_key_gives_none(backend: str, statement: str) -> None:
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "keyless", statement)
    assert keys_of(model) == NO_KEY


async def test_a_lists_elements_give_no_key(tmp_path: Path) -> None:
    """DuckDB only: SQLite holds no list."""
    async with list_engine(tmp_path) as engine:
        model = await save_statement(engine, "tagged", "SELECT c.id AS id, u.tag AS tag FROM customers c "
                                                       "CROSS JOIN UNNEST(c.tags) AS u(tag)", data_source=LIST_DS)
    assert keys_of(model) == NO_KEY


async def test_every_cell_key_is_carried(backend: str) -> None:
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "who", "SELECT p.id AS id, p.email AS email, p.phone AS phone "
                                                    "FROM people p")
    assert keys_of(model) == ([], {frozenset(["id"]), frozenset(["email"])})


@pytest.mark.parametrize(("query", "expected"), [
    ({**_raw("events", "events.ts", "events.kind"), "time_zone": "Europe/Oslo"}, NO_KEY),
    (_raw("events", "events.ts", "events.kind"), _key("ts")),
    ({**_raw("days", "days.day", "days.kind"), "time_zone": "Europe/Oslo"}, _key("day")),
], ids=["converted", "not converted", "a date"])
async def test_a_timestamp_converted_between_zones_gives_no_key(
        backend: str, query: dict[str, Any], expected: tuple[list[str], set[frozenset[str]]]) -> None:
    async with keys_engine(backend) as engine:
        model = await save_query(engine, "zoned", query)
    assert keys_of(model) == expected


@pytest.mark.parametrize(("join", "expected"), [
    ("LEFT JOIN t USING (month, region)", _key("month", "region")),
    ("FULL JOIN t USING (month, region)", NO_KEY),
    ("NATURAL LEFT JOIN t", _key("month", "region")),
    ("NATURAL FULL JOIN t", NO_KEY),
], ids=["using left", "using full", "natural left", "natural full"])
async def test_a_using_key_is_its_kept_sides_field(backend: str, join: str,
                                                    expected: tuple[list[str], set[frozenset[str]]]) -> None:
    statement = f"{TOTALS}SELECT month, region, t.amount AS amount FROM cells c {join}"
    async with keys_engine(backend) as engine:
        model = await save_statement(engine, "joined", statement)
    assert keys_of(model) == expected


async def test_a_raw_row_query_stage_keeps_its_populations_key(backend: str) -> None:
    async with keys_engine(backend) as engine:
        model = await save_query(engine, "flat", _raw("orders", "orders.id", "orders.customers.region"))
    assert keys_of(model) == _key("id")


async def test_a_join_onto_a_keyed_raw_row_sibling_stage_is_proven(backend: str) -> None:
    stages = _orders_onto_stage(_raw("customers", "customers.id", "customers.tier"), "c.tier",
                                to_many_handling="error")
    async with keys_engine(backend) as engine:
        response = await engine.execute(stages)
    assert_rows(response, [("gold", 35.0), ("silver", 30.0)], backend=backend, ordered=False)
    assert not warning_kinds(response) & WARNED


# --------------------------------------------------------------------------- #
# Trusted hops
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("enforced", "gold"), [(True, 65.0), (False, 35.0)], ids=["enforced", "declared"])
async def test_a_derived_key_over_an_enforced_key_is_trusted(backend: str, enforced: bool, gold: float) -> None:
    """Customer 1 is twice in the data: only a trusted hop joins its orders inline, once per copy."""
    stages = _orders_onto_stage(_raw("customers", "customers.id", "customers.tier"), "c.tier",
                                to_many_handling="error")
    datasets = with_datasets(customers(source="customers_dup", enforced=enforced))
    async with keys_engine(backend, datasets) as engine:
        response = await engine.execute(stages)
    assert_rows(response, [("gold", gold), ("silver", 30.0)], backend=backend, ordered=False)


@pytest.mark.parametrize("mode", ["error", "associate"])
async def test_a_derived_key_over_a_declared_key_is_not_trusted(backend: str, mode: str) -> None:
    """Customer 1 is in ``north`` and in ``south``: its orders count once in each."""
    stages = _orders_onto_stage(_raw("customers", "customers.id", "customers.region"), "c.region",
                                to_many_handling=mode)
    async with keys_engine(backend, with_datasets(customers(source="customers_dup"))) as engine:
        response = await engine.execute(stages)
    assert_rows(response, [("north", 35.0), ("south", 60.0)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A grain determines a dataset only through a cell key
# --------------------------------------------------------------------------- #
async def test_a_derived_key_determines_without_non_null_evidence(backend: str) -> None:
    query = {"population": "order_lines", "to_many_handling": "error",
             "dimensions": ["order_lines.order_id", "order_lines.line_id", "order_lines.qty"],
             "metrics": [{"metric": "sum(count(order_lines.*, partition_by=[order_lines.order_id, "
                                    "order_lines.line_id]))", "alias": "n"}]}
    async with keys_engine(backend) as engine:
        await save_statement(engine, "order_lines", ORDER_LINES)
        response = await engine.execute(query)
    assert_rows(response, [(1, 1, 2, 1), (1, 2, 3, 1), (2, 3, 1, 1), (3, 4, 4, 1), (4, None, None, 1)],
                backend=backend, ordered=False)
    assert "associated" not in warning_kinds(response)


# --------------------------------------------------------------------------- #
# queries/multi-stage › Inherited edges re-derive their cardinality from the stage grain
# --------------------------------------------------------------------------- #
async def test_a_raw_row_stage_showing_a_key_makes_the_edge_one_to_one(backend: str) -> None:
    stages: list[SlayerQuery | dict] = [
        {"name": "s", **_raw("profiles", "profiles.customer_id", "profiles.bio")},
        {"population": "customers", "dimensions": ["customers.id", "s.bio"],
         "metrics": [{"metric": "count(customers.*)", "alias": "n"}]}]
    async with keys_engine(backend) as engine:
        response = await engine.execute(stages)
    assert_rows(response, [(1, "a", 1), (2, "b", 1), (3, "c", 1), (4, None, 1), (5, None, 1)], backend=backend,
                ordered=False)
    assert not warning_kinds(response) & WARNED


async def test_any_key_of_the_stage_is_read(backend: str) -> None:
    """``email``, a unique key of ``people`` declared ``not_null``, is the inherited edge's key."""
    stages: list[SlayerQuery | dict] = [
        {"name": "s", **_raw("people", "people.id", "people.email")},
        {"population": "accounts", "dimensions": ["accounts.plan", "s.id"],
         "metrics": [{"metric": "count(accounts.*)", "alias": "n"}]}]
    async with keys_engine(backend) as engine:
        response = await engine.execute(stages)
    assert_rows(response, [("pro", 1, 1), ("free", 2, 1), ("pro", 3, 1)], backend=backend, ordered=False)
    assert not warning_kinds(response) & WARNED


async def test_a_union_all_of_keyed_stages_keeps_every_row(backend: str) -> None:
    statement = ("WITH u AS (SELECT c.month AS month, c.region AS region FROM cells c UNION ALL "
                 "SELECT c.month AS month, c.region AS region FROM cells c) "
                 "SELECT u.month AS month, u.region AS region, COUNT(*) AS n FROM u GROUP BY 1, 2")
    async with keys_engine(backend) as engine:
        response = await run(engine, statement)
    assert_rows(response, [(JAN, "north", 2), (JAN, "south", 2), (FEB, "north", 2)], backend=backend, ordered=False)
