"""The strict binding's JSON and SQL result bindings, and the ``result_binding`` selector, through the engine.

Spec: queries/ossie-l3-binding › The JSON result binding; The SQL result binding; Strict results carry their columns
in order; The conformance is chosen beside the query; Explain and dry runs judge first.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest

from slayer.core.format import NumberFormatType
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2217_fixtures import NATIVE, STRICT, fixture_engine, ossie_query_error, rows, sql_engine, strict, strict_error
from tests._ossie_l3_binding_fixtures import (
    FORMATTED, FORMATTED_SQL, QUOTED, QUOTED_SQL, SAME_NAME, SAME_NAME_ROWS, SQL_BINDING, TWO_AMOUNTS, described,
    keyed_by_columns, positional,
)

A28 = {"dimensions": [{"field": "customers.region", "alias": "area"}],
       "metrics": ["ORDERS.Total_Amount", {"metric": "returns.total_amount", "alias": "returned"},
                   "Revenue_Per_Customer"]}
E29 = {"dimensions": [{"field": "customers.region", "alias": "region"}],
       "metrics": ["orders.total_amount", {"metric": "returns.total_amount", "alias": "region"}]}
E30 = {"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "ORDERS.Total_Amount"]}
E31 = {"dimensions": ["customers.region"],
       "metrics": [{"metric": "orders.total_amount", "alias": "amount"},
                   {"metric": "returns.total_amount", "alias": "amount"}],
       "filters": ["orders.amount > 100 AND customers.region = 'EAST'"]}
A25 = {"dimensions": ["customers.customer_id", "orders.customer_id"],
       "metrics": [{"metric": "orders.total_revenue", "alias": "customer_id"}]}
A26 = {"dimensions": ["customers.region"],
       "metrics": ["returns.total_returns", {"metric": "orders.total_revenue", "alias": "total_returns"},
                   {"metric": "visits.visit_count", "alias": "total_returns"}]}
A09 = {"dimensions": ["customers.region", {"field": "customers.region", "alias": "area"}],
       "metrics": ["orders.total_revenue", {"metric": "orders.total_revenue", "alias": "revenue"},
                   "revenue_per_customer", {"metric": "revenue_per_customer", "alias": "per_customer"}]}


def _aliased(first: str, second: str) -> dict[str, Any]:
    return {"metrics": [{"metric": "orders.total_revenue", "alias": first},
                        {"metric": "returns.total_returns", "alias": second}]}


@pytest.fixture
async def engine(tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with fixture_engine(tmp_path, "retail") as engine:
        yield engine


# --------------------------------------------------------------------------- #
# The JSON result binding (the default)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("binding", [{}, {"result_binding": "json"}], ids=["default", "explicit"])
async def test_metrics_of_one_name_need_no_alias(engine: SlayerQueryEngine, binding: dict[str, str]) -> None:
    """Metrics of one name need no alias (upstream's ``a27_json_same_metric_name``)."""
    response = await strict(engine, SAME_NAME, **binding)
    assert response.columns == ["customers.region", "orders.total_amount", "returns.total_amount"]
    assert described(response) == [("customers.region", "customers.region", "region"),
                                   ("orders.total_amount", "orders.total_amount", "total_amount"),
                                   ("returns.total_amount", "returns.total_amount", "total_amount")]
    assert keyed_by_columns(response)
    assert rows(response) == SAME_NAME_ROWS


async def test_names_follow_the_models_spelling(engine: SlayerQueryEngine) -> None:
    """Names follow the model's spelling (upstream's ``a28_json_aliases``)."""
    response = await strict(engine, A28)
    assert response.columns == ["area", "orders.total_amount", "returned", "revenue_per_customer"]
    assert described(response) == [("area", "customers.region", "area"),
                                   ("orders.total_amount", "orders.total_amount", "total_amount"),
                                   ("returned", "returns.total_amount", "returned"),
                                   ("revenue_per_customer", "revenue_per_customer", "revenue_per_customer")]
    assert keyed_by_columns(response)
    assert rows(response) == [("EAST", 350.0, 25.0, 175.0), ("NORTH", None, 10.0, None),
                              ("WEST", 300.0, None, 300.0)]


async def test_a_name_that_is_not_a_regular_identifier_is_quoted(tmp_path: Path) -> None:
    query = {"dimensions": ['"Order Lines"."line id"'], "metrics": ['"Order Lines".total']}
    async with sql_engine(tmp_path, sql=QUOTED_SQL, documents=[QUOTED]) as engine:
        response = await strict(engine, query)
        sql = await strict(engine, query, result_binding=SQL_BINDING)
    assert described(response) == [('"Order Lines"."line id"', '"Order Lines"."line id"', "line id"),
                                   ('"Order Lines".total', '"Order Lines".total', "total")]
    assert rows(response) == [("L1", 10.0), ("L2", 20.0)]
    assert sql.columns == ["line id", "total"]


async def test_a_quoted_alias_loses_its_quotes(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"metrics": [{"metric": "orders.total_revenue", "alias": '"Revenue"'}]})
    assert described(response) == [("Revenue", "orders.total_revenue", "Revenue")]
    assert response.data == [{"Revenue": 650}]


async def test_columns_follow_the_entries_dimensions_first(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"metrics": ["returns.total_returns", "orders.total_revenue"],
                                     "dimensions": ["customers.region"]})
    assert response.columns == ["customers.region", "returns.total_returns", "orders.total_revenue"]
    assert keyed_by_columns(response)
    assert rows(response) == [("EAST", 25.0, 350.0), ("NORTH", 10.0, None), ("WEST", None, 300.0)]


@pytest.mark.parametrize("query", [
    pytest.param(E29, id="e29_json_name_collision"),
    pytest.param(E30, id="e30_json_repeated_entry"),
    pytest.param(_aliased("foo", '"FOO"'), id="foo-and-quoted-FOO"),
    pytest.param(_aliased("foo", '"foo"'), id="foo-and-quoted-foo"),
    pytest.param(_aliased("foo", "FOO"), id="foo-and-FOO"),
    pytest.param({"dimensions": ["customers.region", "customers.region"]}, id="one-reference-twice"),
])
async def test_equal_names_collide(engine: SlayerQueryEngine, query: dict[str, Any]) -> None:
    """Equal names collide under JSON and answer under SQL."""
    await strict_error(engine, query, "E_NAME_COLLISION")
    assert (await strict(engine, query, result_binding=SQL_BINDING)).rows


async def test_a_collision_names_the_columns_by_position(engine: SlayerQueryEngine) -> None:
    exc = await strict_error(engine, E29, "E_NAME_COLLISION")
    assert re.search(r"\b1\b.*\b3\b", str(exc).splitlines()[0]), exc
    assert "region" in str(exc)


async def test_distinct_references_ending_alike_never_collide(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"dimensions": ["orders.customer_id", "customers.customer_id"]})
    assert response.columns == ["orders.customer_id", "customers.customer_id"]


async def test_section_8_comes_before_the_binding(engine: SlayerQueryEngine) -> None:
    """Section 8 comes before the binding (upstream's ``e31_json_errors_of_section_8_first``)."""
    await strict_error(engine, E31, "E_CROSS_DATASET_FILTER")


@pytest.mark.parametrize("mode", ["dry_run", "explain"])
async def test_a_name_collision_is_raised_by_a_dry_run(engine: SlayerQueryEngine, mode: str) -> None:
    """A name collision is raised by a dry run (and by explain); the SQL binding returns the SQL."""
    await strict_error(engine, E29, "E_NAME_COLLISION", **{mode: True})
    assert (await strict(engine, E29, result_binding=SQL_BINDING, **{mode: True})).sql


async def test_dry_run_columns_carry_the_bindings_names(engine: SlayerQueryEngine) -> None:
    query = {"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}
    assert (await strict(engine, query, dry_run=True)).columns == ["customers.region", "orders.total_revenue"]
    assert (await strict(engine, query, dry_run=True, result_binding=SQL_BINDING)).columns == [
        "region", "total_revenue"]


# --------------------------------------------------------------------------- #
# The SQL result binding
# --------------------------------------------------------------------------- #
async def test_names_repeat_within_a_branch(engine: SlayerQueryEngine) -> None:
    """Names repeat within a branch (upstream's ``a25_duplicate_output_names``)."""
    response = await strict(engine, A25, result_binding=SQL_BINDING)
    assert response.columns == ["customer_id", "customer_id", "customer_id"]
    assert positional(response) == [("C1", "C1", 300.0), ("C2", "C2", 50.0), ("C3", "C3", 300.0)]
    assert response.data == []


async def test_names_repeat_across_branches(engine: SlayerQueryEngine) -> None:
    """Names repeat across branches (upstream's ``a26_duplicate_names_across_branches``)."""
    response = await strict(engine, A26, result_binding=SQL_BINDING)
    assert response.columns == ["region", "total_returns", "total_returns", "total_returns"]
    assert positional(response) == [("EAST", 25.0, 350.0, 0.0), ("NORTH", 10.0, None, 2.0),
                                    ("WEST", None, 300.0, 1.0)]
    assert response.data == []


async def test_default_names_and_aliases(engine: SlayerQueryEngine) -> None:
    """Default names and aliases (upstream's ``a09_aliases``)."""
    response = await strict(engine, A09, result_binding=SQL_BINDING)
    assert response.columns == ["region", "area", "total_revenue", "revenue", "revenue_per_customer", "per_customer"]
    assert positional(response) == [("EAST", "EAST", 350.0, 350.0, 175.0, 175.0),
                                    ("NORTH", "NORTH", None, None, None, None),
                                    ("WEST", "WEST", 300.0, 300.0, 300.0, 300.0)]


@pytest.mark.parametrize(("query", "names"), [
    pytest.param(_aliased("foo", '"foo"'), ["foo", "foo"], id="foo-and-quoted-foo"),
    pytest.param(_aliased("foo", "FOO"), ["foo", "FOO"], id="foo-and-FOO"),
    pytest.param(_aliased("Foo", '"FOO"'), ["Foo", "FOO"], id="Foo-and-quoted-FOO"),
    pytest.param({"metrics": ["ORDERS.Total_Amount"]}, ["total_amount"], id="the-declared-spelling"),
])
async def test_names_keep_their_spelling(engine: SlayerQueryEngine, query: dict[str, Any], names: list[str]) -> None:
    """Names keep their spelling: equal names are no error, and no column is renamed."""
    response = await strict(engine, query, result_binding=SQL_BINDING)
    assert response.columns == names
    assert len(response.rows) == 1
    assert len(response.rows[0]) == len(names)


async def test_sql_names_are_the_columns_sql_names(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, A28, result_binding=SQL_BINDING)
    assert response.columns == ["area", "total_amount", "returned", "revenue_per_customer"]
    assert described(response) == [("area", "customers.region", "area"),
                                   ("total_amount", "orders.total_amount", "total_amount"),
                                   ("returned", "returns.total_amount", "returned"),
                                   ("revenue_per_customer", "revenue_per_customer", "revenue_per_customer")]


async def test_the_sql_binding_answers_what_the_json_binding_answers(engine: SlayerQueryEngine) -> None:
    json_response = await strict(engine, SAME_NAME)
    sql_response = await strict(engine, SAME_NAME, result_binding=SQL_BINDING)
    assert sql_response.columns == ["region", "total_amount", "total_amount"]
    assert positional(sql_response) == rows(json_response) == SAME_NAME_ROWS


# --------------------------------------------------------------------------- #
# Per-column labels and formats, by position
# --------------------------------------------------------------------------- #
async def test_equal_names_keep_their_own_formats(tmp_path: Path) -> None:
    """Equal names keep their own formats, on the engine."""
    async with sql_engine(tmp_path, sql=FORMATTED_SQL, datasets=FORMATTED) as engine:
        response = await strict(engine, TWO_AMOUNTS, result_binding=SQL_BINDING)
    assert response.columns == ["region", "amount", "amount"]
    region, revenue, count = response.result_columns
    assert (region.label, revenue.label, count.label) == ("Region", "Revenue", "Orders")
    assert revenue.format is not None
    assert revenue.format.type is NumberFormatType.CURRENCY
    assert count.format is not None
    assert count.format.type is NumberFormatType.INTEGER
    assert positional(response) == [("EAST", 150.0, 2.0), ("WEST", 7.0, 1.0)]


async def test_strict_metadata_lives_only_in_the_result_columns(tmp_path: Path) -> None:
    query = {"dimensions": ["customers.region"], "metrics": ["orders.revenue"]}
    async with sql_engine(tmp_path, sql=FORMATTED_SQL, datasets=FORMATTED) as engine:
        native = await engine.execute(query)
        for binding in ({}, {"result_binding": SQL_BINDING}):
            response = await strict(engine, query, **binding)
            assert (response.attributes.dimensions, response.attributes.metrics) == ({}, {})
            assert [c.format for c in response.result_columns] == [
                native.attributes.dimensions["customers.region"].format,
                native.attributes.metrics["orders.revenue"].format]


# --------------------------------------------------------------------------- #
# The selector
# --------------------------------------------------------------------------- #
UNREADABLE = {"no_such_part": 1}


@pytest.mark.parametrize("binding", ["sql", "json"])
async def test_a_result_binding_needs_the_strict_conformance(engine: SlayerQueryEngine, binding: str) -> None:
    """A result binding needs the strict conformance; no query is read."""
    with pytest.raises(ValueError, match="ossie-l3") as raised:
        await engine.execute(UNREADABLE, result_binding=binding)
    assert not isinstance(raised.value, ossie_query_error())
    with pytest.raises(ValueError, match="ossie-l3"):
        await engine.execute(UNREADABLE, conformance=NATIVE, result_binding=binding)


async def test_an_unknown_result_binding_is_refused(engine: SlayerQueryEngine) -> None:
    with pytest.raises(ValueError, match="json") as raised:
        await engine.execute(UNREADABLE, conformance=STRICT, result_binding="xml")
    assert "sql" in str(raised.value)
    assert not isinstance(raised.value, ossie_query_error())
