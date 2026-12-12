"""Parse-tree walks visit each node once: ``BETWEEN`` shares its left operand between two comparisons."""

from __future__ import annotations

from collections import Counter
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from slayer.core.syntax import (
    AggCall, Arith, Ref, filtered_spans, literal_comparisons, parse_expr, respell_references, walk_parsed,
    walk_parsed_refs,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.usage_reporting.features import query_features
from tests._dev2243_fixtures import DS, SALES, document_engine, metric, store_document
from tests._dev2394_fixtures import mcp_reply, stored_text
from tests._dev2420_fixtures import assert_same_outcome, by_key, outcome

BETWEEN_AGG = "sum(x) BETWEEN 1 AND 2"
PAID = "orders.status = 'completed'"
STORED = f"AGG(orders.total_revenue) FILTER (WHERE {PAID}) BETWEEN 100 AND 200"
WRITTEN_OUT = f"sum(orders.amount) FILTER (WHERE {PAID}) BETWEEN 100 AND 200"


@pytest.fixture
async def shop() -> AsyncGenerator[SlayerQueryEngine]:
    async with document_engine(documents=()) as engine:
        await store_document(engine.storage, SALES)
        yield engine


@pytest.mark.parametrize("text", [BETWEEN_AGG, "x NOT BETWEEN 1 AND 2", f"({BETWEEN_AGG}) OR y > 0"])
def test_walk_parsed_yields_each_node_once(text: str) -> None:
    ids = [id(n) for n in walk_parsed(parse_expr(text))]
    assert len(ids) == len(set(ids))


@pytest.mark.parametrize("conditions", [True, False])
def test_walk_parsed_refs_yields_a_shared_node_once(conditions: bool) -> None:
    found = list(walk_parsed_refs(parse_expr(BETWEEN_AGG), conditions=conditions))
    assert len(found) == 1
    assert isinstance(found[0], AggCall)


def test_walk_parsed_refs_keeps_a_filtered_terms_condition_out_on_request() -> None:
    parsed = parse_expr("r FILTER (WHERE status BETWEEN 'a' AND 'b') BETWEEN 1 AND 2")
    assert [n.name for n in walk_parsed_refs(parsed, conditions=False) if isinstance(n, Ref)] == ["r"]
    assert [n.name for n in walk_parsed_refs(parsed) if isinstance(n, Ref)] == ["r", "status"]


@pytest.mark.parametrize("text", [
    "m FILTER (WHERE orders.status = 'paid') BETWEEN 1 AND 2",
    "AGG(orders.total_revenue) FILTER (WHERE orders.status = 'paid') BETWEEN 1 AND 2",
    "(sum(orders.amount)) FILTER (WHERE orders.status = 'paid') BETWEEN 1 AND 2",
])
def test_filtered_spans_lists_a_term_under_between_once(text: str) -> None:
    (span,) = filtered_spans(text)
    assert span.whole[0] == 0


def test_respell_references_edits_a_between_operand_once() -> None:
    calls: list[str] = []

    def respell(node: Any) -> Any:
        if isinstance(node, Ref) and node.name == "x":
            calls.append(node.name)
            return Arith(op="+", left=node, right=parse_expr("1"))
        return None

    assert respell_references("x BETWEEN 1 AND 2", respell=respell) == "(x + 1) BETWEEN 1 AND 2"
    assert calls == ["x"]


@pytest.mark.parametrize(("text", "values"), [
    ("status BETWEEN 'a' AND 'b'", []),
    ("status = 'a' AND amount BETWEEN 1 AND 2", ["a"]),
    ("status NOT BETWEEN 'a' AND 'b' OR status = 'c'", ["c"]),
])
def test_literal_comparisons_beside_between_are_unchanged(text: str, values: list[str]) -> None:
    assert [c.value for c in literal_comparisons(text)] == values


def test_usage_features_count_an_aggregation_under_between_once() -> None:
    found = query_features({"population": "m", "metrics": ["count(m.*)"], "filter": ["sum(m.x) BETWEEN 1 AND 2"]})
    assert Counter(found.aggregations) == Counter({"count": 1, "sum": 1})


async def test_a_filtered_model_metric_under_between_saves_and_answers_its_written_out_form(
        shop: SlayerQueryEngine) -> None:
    reply = await mcp_reply(shop.storage, "edit_semantic_model", name="sales", data_source=DS,
                            metrics=[metric("banded", STORED)])
    assert "Error" not in reply, reply
    assert "banded" in await stored_text(shop)

    def query(term: str) -> dict[str, Any]:
        return {"dimensions": ["customers.region"], "metrics": [{"metric": term, "alias": "x"}]}

    name = await outcome(shop, query("banded"))
    assert_same_outcome(name, await outcome(shop, query(WRITTEN_OUT)), same_sql=False)
    assert by_key(name, "customers.region")[("EAST",)] == (True,)
