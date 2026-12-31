"""A plain aggregate over a dataset no relationship reaches from ``FROM`` is refused, its fix naming ``AGG``; inside
``AGG`` it keeps its value (lang/measures › A plain aggregate over a path is refused)."""

from __future__ import annotations

import pytest

from slayer.core.errors import DistinctDimensionValuesError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, fix_text
from tests._slayer_sql_fixtures import MODULE_LOOP, result_rows, run, seal_database
from tests._statement_warning_fixtures import statement_fixture

shop = statement_fixture("shop", granularity=False)

STOCKED = "SELECT customers.tier AS tier, {call} AS stocked FROM orders GROUP BY 1 ORDER BY 1"


@MODULE_LOOP
async def test_a_plain_aggregate_over_an_unrelated_dataset_is_refused(shop: SlayerQueryEngine) -> None:
    text = STOCKED.format(call="COUNT(products.id)")
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(DistinctDimensionValuesError) as raised:
            await run(shop, text)
    refusal = raised.value
    assert "at stocked" in str(refusal), refusal
    assert "AGG(COUNT(products.id))" in fix_text(refusal), refusal
    assert "UNNEST" not in fix_text(refusal), refusal
    assert_no_minted_name(f"{refusal} {fix_text(refusal)}")


@MODULE_LOOP
async def test_agg_over_an_unrelated_dataset_keeps_its_value(shop: SlayerQueryEngine) -> None:
    rows = result_rows(await run(shop, STOCKED.format(call="AGG(COUNT(products.id))")))
    assert rows == [("gold", 3), ("silver", 3)]
