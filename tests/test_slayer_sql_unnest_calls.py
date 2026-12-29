"""Spec: lang/statements › An unknown function is refused at its call (``UNNEST`` called as a function)."""

from __future__ import annotations

import pytest

from slayer.core import errors
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import list_fixture, refusal
from tests._slayer_sql_fixtures import BASE_ERROR, MODULE_LOOP, error

lists = list_fixture()
#: A word only the known-function list spells.
KNOWN_LIST = "scalar functions ["

#: Statement → the clause its ``UNNEST`` call sits in.
CALLS = {
    "SELECT UNNEST(tags) AS tag, COUNT(*) AS n FROM customers GROUP BY 1": "SELECT",
    "SELECT id FROM customers WHERE UNNEST(tags) = 'a'": "WHERE",
    "SELECT COUNT(*) AS n FROM customers GROUP BY UNNEST(tags)": "GROUP BY",
    "SELECT tier FROM customers ORDER BY UNNEST(tags)": "ORDER BY",
    "SELECT upper(UNNEST(tags)) AS u FROM customers": "SELECT",
    "WITH t AS (SELECT UNNEST(tags) AS tag FROM customers) SELECT tag FROM t": "SELECT",
    "SELECT id FROM customers WHERE id IN (SELECT id FROM customers WHERE UNNEST(tags) = 'a')": "WHERE",
}
CALL_IDS = ["select", "where", "group by", "order by", "nested", "cte", "subquery"]


@MODULE_LOOP
@pytest.mark.parametrize("text", CALLS, ids=CALL_IDS)
async def test_unnest_called_as_a_function(lists: SlayerQueryEngine, text: str) -> None:
    refused = await refusal(lists, text, error(BASE_ERROR))
    assert not isinstance(refused, errors.UnknownFunctionError), refused
    assert "UNNEST" in str(getattr(refused, "construct", "")).upper(), refused
    assert getattr(refused, "clause", None) == CALLS[text], refused
    shown = str(refused)
    assert "CROSS JOIN UNNEST(tags)" in shown, shown
    assert "FROM" in shown, shown
    assert KNOWN_LIST not in shown, shown


@MODULE_LOOP
async def test_another_unknown_function_still_lists_the_known_ones(lists: SlayerQueryEngine) -> None:
    with pytest.raises(errors.UnknownFunctionError) as raised:
        await lists.execute_slayer_sql("SELECT XYZZY(amount) AS x FROM orders")
    shown = str(raised.value)
    assert "XYZZY" in shown
    assert KNOWN_LIST in shown, shown
    assert "Did you mean" not in shown, shown
