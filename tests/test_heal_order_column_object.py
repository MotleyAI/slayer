"""Order column objects carrying an expression; the advertised order schema (specs: queries/positions, mcp/tool-surface)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.core.errors import UnknownReferenceError
from slayer.core.query import QueryRefinement, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._query_heal_fixtures import BACKENDS, assert_equivalent, heal_engine, table
from tests._saved_query_refinement_fixtures import refine_engine

SUM_DESC_OBJECT = {"column": {"name": "sum(amount)"}, "direction": "desc"}
SUM_DESC_STRING = {"field": "sum(amount)", "direction": "desc"}
#: Column objects with keys beside ``name``: an exact field name, never healed into an expression.
OTHER_KEYS = [({"name": "sum(amount)", "dataset": "orders"}, 'orders."sum(amount)"'),
              ({"name": "sum(amount)", "label": "Total"}, '"sum(amount)"')]


@pytest.fixture(params=BACKENDS)
async def engine(request) -> AsyncIterator[SlayerQueryEngine]:
    async with heal_engine(request.param) as eng:
        yield eng


def by_region(order: list[dict[str, Any]]) -> dict[str, Any]:
    return {"population": "orders", "dimensions": ["orders.region"], "metrics": ["count(orders.*)"], "order": order}


class TestOrderItemCoercion:
    @pytest.mark.parametrize("expr", ["sum(amount)", "sum(amount) / count(*)", "rank(sum(amount), direction='desc')"])
    def test_object_equals_string_form(self, expr: str) -> None:
        healed = SlayerQuery.model_validate(by_region([{"column": {"name": expr}}]))
        canonical = SlayerQuery.model_validate(by_region([{"field": expr}]))
        assert healed.model_dump() == canonical.model_dump()

    def test_refinement_object_equals_string_form(self) -> None:
        healed = QueryRefinement.model_validate({"order": [SUM_DESC_OBJECT]})
        canonical = QueryRefinement.model_validate({"order": [SUM_DESC_STRING]})
        assert healed.model_dump() == canonical.model_dump()

    @pytest.mark.parametrize(("column", "reference"), OTHER_KEYS)
    def test_object_with_other_keys_names_a_field_exactly(self, column: dict[str, Any], reference: str) -> None:
        query = SlayerQuery.model_validate(by_region([{"column": column}]))
        assert [o.field for o in query.order or []] == [reference]


class TestExecuted:
    async def test_expression_in_object_form(self, engine: SlayerQueryEngine) -> None:
        canonical = by_region([{"field": "sum(orders.amount)", "direction": "desc"}])
        resp = await assert_equivalent(engine, by_region([SUM_DESC_OBJECT]), canonical, ordered=True,
                                       deprecated=True)
        assert [r["orders.region"] for r in resp.data] == ["EU", "US", None]

    @pytest.mark.parametrize("column", [c for c, _ in OTHER_KEYS])
    async def test_object_with_other_keys_is_an_unknown_reference(self, engine: SlayerQueryEngine,
                                                                  column: dict[str, Any]) -> None:
        query = by_region([{"column": column}])
        with pytest.raises(UnknownReferenceError):
            await engine.execute(query)

    async def test_stored_raw_formula_round_trips(self, engine: SlayerQueryEngine) -> None:
        stored = SlayerQuery.model_validate(by_region([SUM_DESC_STRING])).model_dump(mode="json")
        assert stored["order"][0]["raw_expression"] == "sum(amount)"
        reloaded = SlayerQuery.model_validate(stored)
        assert reloaded.model_dump(mode="json") == stored
        await assert_equivalent(engine, reloaded, by_region([SUM_DESC_STRING]), ordered=True)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_refinement_order_object(backend: str) -> None:
    async with refine_engine(backend) as (eng, _):
        healed = await eng.execute("monthly_revenue", refine={"order": [{"field": "sum(amount)"}]})
        expected = await eng.execute("monthly_revenue", refine={"order": [{"field": "sum(amount)"}]})
    assert healed.columns == expected.columns
    assert table(healed, ordered=True) == table(expected, ordered=True)
    assert healed.sql == expected.sql


class TestAdvertisedSchema:
    @pytest.fixture
    async def order_item_schema(self, tmp_path) -> dict[str, Any]:
        server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
        tools = {t.name: t for t in await server.list_tools()}
        return tools["query"].input_schema["$defs"]["OrderItem"]

    def test_field_is_advertised_as_text(self, order_item_schema: dict[str, Any]) -> None:
        field = order_item_schema["properties"]["field"]
        assert field.get("type") == "string", field
        assert "FieldRef" not in str(field), field

    def test_raw_formula_not_published(self, order_item_schema: dict[str, Any]) -> None:
        assert "raw_expression" not in order_item_schema["properties"]

    def test_raw_formula_still_accepted_on_input(self) -> None:
        query = SlayerQuery.model_validate(by_region([{"field": "sum(amount)", "raw_expression": "sum(amount)"}]))
        assert (query.order or [])[0].raw_expression == "sum(amount)"
