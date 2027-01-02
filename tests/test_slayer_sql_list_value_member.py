"""Spec: lang/relations › A list field's value member reads its elements (customers' tags ``[a, b]``, ``[b]``,
``[c, c]``, ``[]`` and NULL, on DuckDB)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core import errors
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests._list_fix_fixtures import LIST_DS, assert_no_minted_name, fix_text, list_engine, list_fixture, refusal
from tests._slayer_sql_doors import DOORS, door_run
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, error, refused, result_rows, run
from tests._slayer_sql_surfaces import open_store
from tests._wire_fixtures import flight_rows, flight_run, pg_run

lists = list_fixture()
SHORT = "tags.value"
QUALIFIED = "customers.tags.value"
GROUPED = "SELECT {v} AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1"
BY_TAG = [("a", 1), ("b", 2), ("c", 1)]
ROW_LEVEL = "SELECT name, {v} AS tag FROM customers"
#: Keys only a query object spells.
QUERY_KEYS = [key for key in SlayerQuery.model_fields if "_" in key]


async def _read(engine: SlayerQueryEngine, template: str, *, qualified: str = QUALIFIED) -> list[tuple[Any, ...]]:
    """``template``'s rows with ``tags.value``: those of its qualified form, under the same warning kinds."""
    short = await run(engine, template.format(v=SHORT))
    full = await run(engine, template.format(v=qualified))
    assert sorted(result_rows(short), key=repr) == sorted(result_rows(full), key=repr)
    assert sorted(w.kind for w in short.warnings or []) == sorted(w.kind for w in full.warnings or [])
    return result_rows(short)


@MODULE_LOOP
async def test_grouped_by_the_element(lists: SlayerQueryEngine) -> None:
    assert await _read(lists, GROUPED) == BY_TAG


@MODULE_LOOP
async def test_the_unnest_form_counts_elements(lists: SlayerQueryEngine) -> None:
    response = await run(lists, "SELECT e AS tag, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e "
                                "GROUP BY 1 ORDER BY 1")
    assert result_rows(response) == [("a", 1), ("b", 2), ("c", 2)]


@MODULE_LOOP
async def test_in_where(lists: SlayerQueryEngine) -> None:
    assert await _read(lists, "SELECT name FROM customers WHERE {v} = 'b' ORDER BY 1") == [("Ann",), ("Bob",)]


@MODULE_LOOP
async def test_in_an_aggregate(lists: SlayerQueryEngine) -> None:
    plain = "SELECT COUNT({v}) AS n FROM customers"
    fix = fix_text(await refusal(lists, plain.format(v=SHORT), errors.DistinctDimensionValuesError))
    assert "AGG(COUNT(tags.value))" in fix, fix
    assert "CROSS JOIN UNNEST(tags)" in fix, fix
    await refusal(lists, plain.format(v=QUALIFIED), errors.DistinctDimensionValuesError)
    assert await _read(lists, "SELECT AGG(COUNT({v})) AS n FROM customers") == [(5,)]


#: Statement → its rows, one per clause the qualified path is read in.
CLAUSES = {
    "SELECT {v} AS tag, COUNT(*) AS n FROM customers GROUP BY {v} HAVING COUNT(*) > 1 ORDER BY {v}": [("b", 2)],
    "SELECT {v} AS tag, COUNT(*) AS n FROM customers GROUP BY 1 HAVING {v} <> 'a' ORDER BY 1": [("b", 2), ("c", 1)],
    "SELECT {v} AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY {v} DESC": BY_TAG[::-1],
    "SELECT tier, COUNT(*) AS n FROM customers WHERE {v} = 'b' GROUP BY 1 ORDER BY 1": [("gold", 1), ("silver", 1)],
    "SELECT name FROM customers WHERE {v} IN ('a', 'c') ORDER BY 1": [("Ann",), ("Cy",)],
    "SELECT name FROM customers WHERE {v} = 'b' AND tier = 'gold' ORDER BY 1": [("Ann",)],
    "SELECT AGG(COUNT(DISTINCT {v})) AS n FROM customers": [(3,)],
    "SELECT AGG(MAX({v})) AS m FROM customers": [("c",)],
    "SELECT upper({v}) AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1": [("A", 1), ("B", 2), ("C", 1)],
    "SELECT DISTINCT {v} AS tag FROM customers ORDER BY 1": [("a",), ("b",), ("c",)],
}
CLAUSE_IDS = ["group by and order by", "having", "order by", "where grouped", "in", "and", "count distinct", "max",
              "function", "distinct"]


@MODULE_LOOP
@pytest.mark.parametrize("template", CLAUSES, ids=CLAUSE_IDS)
async def test_in_every_clause_the_qualified_form_is_read(lists: SlayerQueryEngine, template: str) -> None:
    assert await _read(lists, template) == CLAUSES[template]


@MODULE_LOOP
async def test_a_joined_relations_list(lists: SlayerQueryEngine) -> None:
    rows = await _read(lists, "SELECT {v} AS t, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id "
                              "GROUP BY 1 ORDER BY 1", qualified="c.tags.value")
    assert rows == [("a", 1), ("b", 2)]


@MODULE_LOOP
async def test_a_row_level_read_is_refused_with_the_unnest_fix(lists: SlayerQueryEngine) -> None:
    kind = type(await refusal(lists, ROW_LEVEL.format(v=QUALIFIED), errors.SlayerError))
    refused_short = await refusal(lists, ROW_LEVEL.format(v=SHORT), kind)
    shown = f"{refused_short} {fix_text(refused_short)}"
    assert "CROSS JOIN UNNEST(tags)" in fix_text(refused_short), shown
    assert [key for key in QUERY_KEYS if key in shown] == []
    assert_no_minted_name(shown)


@MODULE_LOOP
async def test_beside_a_written_unnest_of_the_same_list(lists: SlayerQueryEngine) -> None:
    rows = await _read(lists, "SELECT {v} AS tag, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1")
    assert sorted(rows) == [("a", 2), ("b", 3), ("c", 2)]


@MODULE_LOOP
async def test_in_a_cte(lists: SlayerQueryEngine) -> None:
    rows = await _read(lists, "WITH t AS (SELECT {v} AS tag, COUNT(*) AS n FROM customers GROUP BY 1) "
                              "SELECT tag FROM t ORDER BY 1")
    assert rows == [("a",), ("b",), ("c",)]


@MODULE_LOOP
async def test_in_a_from_subquery(lists: SlayerQueryEngine) -> None:
    rows = await _read(lists, "SELECT tag, n FROM (SELECT {v} AS tag, COUNT(*) AS n FROM customers GROUP BY {v}) AS t "
                              "ORDER BY 1")
    assert rows == BY_TAG


@MODULE_LOOP
async def test_a_list_a_subquery_renames_is_the_one_read(lists: SlayerQueryEngine) -> None:
    response = await run(lists, "SELECT t.value AS tag, COUNT(*) AS n FROM (SELECT tags AS t FROM customers) AS s "
                                "GROUP BY 1 ORDER BY 1")
    assert result_rows(response) == BY_TAG


@MODULE_LOOP
async def test_in_a_where_subquery(lists: SlayerQueryEngine) -> None:
    rows = await _read(lists, "SELECT name FROM customers WHERE id IN (SELECT id FROM customers WHERE {v} = 'b') "
                              "ORDER BY 1")
    assert rows == [("Ann",), ("Bob",)]


@MODULE_LOOP
async def test_refused_under_ossie(lists: SlayerQueryEngine) -> None:
    full = await refused(lists, GROUPED.format(v=QUALIFIED), OSSIE_L2_ERROR, conformance=OSSIE)
    short = await refused(lists, GROUPED.format(v=SHORT), OSSIE_L2_ERROR, conformance=OSSIE)
    assert SHORT in str(short.construct), short
    assert short.clause == full.clause


# --------------------------------------------------------------------------- #
# A name that resolves first
# --------------------------------------------------------------------------- #
#: Statement → its rows: ``tags`` names a relation alias or a CTE.
RELATIONS = {
    "SELECT tags.name AS v FROM customers tags ORDER BY 1": [("Ann",), ("Bob",), ("Cy",), ("Dee",), ("Eve",)],
    "SELECT tags.tags.value AS v, COUNT(*) AS n FROM customers tags GROUP BY 1 ORDER BY 1": BY_TAG,
    "WITH tags AS (SELECT amount AS value FROM orders) SELECT tags.value FROM tags ORDER BY 1": [(10.0,), (20.0,)],
    "WITH tags AS (SELECT id AS value FROM customers) SELECT tags.value AS v FROM customers JOIN tags "
    "ON tags.value = customers.id ORDER BY 1": [(1,), (2,), (3,), (4,), (5,)],
}
#: ``tags`` names a relation alias or a select alias, and ``value`` no column of it.
NO_COLUMN = [
    "SELECT tags.value AS v FROM customers tags",
    "SELECT tags.value AS v FROM orders tags",
    "SELECT amount AS tags FROM orders ORDER BY tags.value",
    "SELECT name AS tags FROM customers ORDER BY tags.value",
]


@MODULE_LOOP
@pytest.mark.parametrize("text", RELATIONS, ids=["relation alias", "qualified by the alias", "cte", "cte beside"])
async def test_a_relation_named_like_the_list_resolves_first(lists: SlayerQueryEngine, text: str) -> None:
    assert result_rows(await run(lists, text)) == RELATIONS[text]


@MODULE_LOOP
@pytest.mark.parametrize("text", NO_COLUMN, ids=["its own alias", "another relation's alias", "select alias",
                                                 "select alias over the list"])
async def test_a_name_that_resolves_first_reads_no_elements(lists: SlayerQueryEngine, text: str) -> None:
    refused_name = await refusal(lists, text, error(COLUMN_ERROR))
    assert refused_name.name == SHORT, refused_name.name


# --------------------------------------------------------------------------- #
# Every SQL door
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def list_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("list_value_doors")

    async def build() -> None:
        async with list_engine(base):
            pass

    asyncio.run(build())
    return base


@pytest.fixture(scope="module")
def servers(list_base: Path) -> Iterator[Servers]:
    storage = open_store(list_base)
    datasource = asyncio.run(storage.get_datasource(LIST_DS))
    assert datasource is not None
    with serve(FacadeStore(storage=storage, datasource=datasource)) as running:
        yield running


@pytest.mark.parametrize("door", DOORS)
@pytest.mark.parametrize("path", [QUALIFIED, SHORT], ids=["qualified", "unqualified"])
async def test_every_door_reads_it_alike(list_base: Path, monkeypatch: pytest.MonkeyPatch, door: str,
                                         path: str) -> None:
    answer = await door_run(door, list_base, GROUPED.format(v=path), monkeypatch=monkeypatch)
    assert [(row["tag"], row["n"]) for row in answer.rows] == BY_TAG


@pytest.mark.parametrize("path", [QUALIFIED, SHORT], ids=["qualified", "unqualified"])
def test_both_wires_read_it_alike(servers: Servers, path: str) -> None:
    text = GROUPED.format(v=path)
    assert [tuple(row) for row in pg_run(servers.pg_port, text).rows] == BY_TAG
    assert flight_rows(flight_run(servers.flight_port, text)) == BY_TAG
