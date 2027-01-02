"""Spec: lang/statements › An UNNEST call's refusal names its argument as written."""

from __future__ import annotations

import pytest

from slayer.core.errors import MisplacedConstructError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, fix_text, refusal
from tests._readings_fixtures import reading_fixture
from tests._slayer_sql_fixtures import MODULE_LOOP

model = reading_fixture()

#: Statement → the argument its first ``UNNEST`` call names.
CALLS = {
    "SELECT UNNEST(tags) AS t FROM customers CROSS JOIN products": "tags",
    ("SELECT UNNEST(c.tags) AS t, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id "
     "GROUP BY 1"): "c.tags",
    "SELECT UNNEST(tags) AS t, UNNEST(ratings) AS r FROM customers CROSS JOIN products": "tags",
    "SELECT UNNEST(buyer.tags) AS t, COUNT(*) AS n FROM orders GROUP BY 1": "buyer.tags",
}
CALL_IDS = ["beside a join", "aliased beside a join", "two calls beside a join", "over a path"]


def _shown(error: MisplacedConstructError) -> str:
    return f"{error} {getattr(error, 'construct', '')} {fix_text(error)}"


@MODULE_LOOP
@pytest.mark.parametrize("text", CALLS, ids=CALL_IDS)
async def test_the_call_names_its_argument_as_written(model: SlayerQueryEngine, text: str) -> None:
    """Spec scenarios: A call beside a join; Two calls beside a join; A call over a path."""
    argument = CALLS[text]
    refused = await refusal(model, text, MisplacedConstructError)
    assert f"UNNEST({argument})" in str(getattr(refused, "construct", "")), refused
    assert f"CROSS JOIN UNNEST({argument})" in _shown(refused), refused
    assert_no_minted_name(_shown(refused))
    assert "_r1" not in _shown(refused), refused
    assert "AGG(" not in _shown(refused), refused
