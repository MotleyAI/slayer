"""Law (system principle 13): a name ``FROM`` does not capture is read by the query's reader alone. For each kind of
reference a JSON query reads (``queries/references``), a statement over the query's population holding the same text
in the same position converts to a JSON query holding that text unchanged, and returns its rows."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._capture_fixtures import REFERENCES, assert_reads_as, capture_fixture, entry_texts, final_query, json_rows
from tests._slayer_sql_fixtures import MODULE_LOOP

shop = capture_fixture()

_PARTS = (("dimensions", "field"), ("time_dimensions", "field"), ("metrics", "metric"), ("order", "field"))


def _positions(query: Any, *, text: str) -> set[str]:
    """The query keys under which an entry holds ``text``; of a stage list, its final query's."""
    query = query[-1] if isinstance(query, list) else query
    found = {key for key, part in _PARTS for entry in query.get(key, [])
             if text in (entry if isinstance(entry, str) else entry[part])}
    filters = query.get("filters", [])
    if any(text in entry for entry in ([filters] if isinstance(filters, str) else filters)):
        found.add("filters")
    return found


@MODULE_LOOP
@pytest.mark.parametrize("kind", REFERENCES)
async def test_the_json_query_reads_the_reference(shop: SlayerQueryEngine, kind: str) -> None:
    assert await json_rows(shop, REFERENCES[kind].query)


@MODULE_LOOP
@pytest.mark.parametrize("kind", REFERENCES)
async def test_the_statement_converts_to_a_query_holding_the_text_unchanged(shop: SlayerQueryEngine,
                                                                           kind: str) -> None:
    reference = REFERENCES[kind]
    converted = await final_query(shop, reference.statement)
    wanted = _positions(reference.query, text=reference.text)
    assert wanted, reference.query
    assert wanted <= _positions(converted, text=reference.text), entry_texts(converted)


@MODULE_LOOP
@pytest.mark.parametrize("kind", REFERENCES)
async def test_the_statement_returns_the_json_querys_rows(shop: SlayerQueryEngine, kind: str) -> None:
    reference = REFERENCES[kind]
    await assert_reads_as(shop, reference.statement, reference.query)
