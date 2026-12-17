"""``ai_context`` in ``inspect`` and ``datasets_summary``: every part in full views, instructions in compact ones, a
model's instructions once per response.

Spec: ``search/agent-context`` › Full inspect shows every part at every level; › Compact views show instructions
beside each description; › A model's instructions reach the agent once per response.
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.collection_render import render_datasource_summary
from slayer.inspect.service import InspectService
from tests._dev2243_fixtures import DS, dataset, document_engine, document_text, field, metric, relationship
from tests._dev2698_fixtures import as_json, find_dicts, labelled, named, reply, row, section
from tests._stored_format_fixtures import table_dataset

ROOT = {"instructions": "all amounts are in cents", "synonyms": ["cents model"], "examples": ["Model example"]}
ORDERS = {"instructions": "exclude test accounts", "synonyms": ["purchases"], "examples": ["Show total sales last month"]}
AMOUNT = {"instructions": "gross order value", "synonyms": ["turnover"], "examples": ["Total turnover"]}
REVENUE = {"instructions": "net of refunds", "synonyms": ["takings"], "examples": ["Revenue last week"]}
LINK = {"instructions": "use for the billing customer only", "synonyms": ["buyer"]}
ARPU = {"instructions": "per paying customer", "synonyms": ["ARPU"], "examples": ["ARPU by month"]}
VIEW_DOC = document_text(
    description="Orders and customers.", ai_context=ROOT,
    datasets=[
        dataset("orders", primary_key=["order_id"], ai_context=ORDERS, fields=[
            field("order_id"), field("customer_id"), field("amount", datatype="Float", ai_context=AMOUNT),
            field("status")], metrics=[metric("revenue", "SUM(amount)", ai_context=REVENUE)]),
        dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
        dataset("returns", primary_key=["return_id"], fields=[field("return_id"), field("customer_id"),
                                                              field("amount", datatype="Float")]),
    ],
    relationships=[{**relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                   to_columns=["customer_id"]), "ai_context": LINK}],
    metrics=[metric("arpu", "AGG(orders.revenue) / COUNT(DISTINCT customers.customer_id)", ai_context=ARPU)],
)
FORMATS = ("markdown", "json")


@pytest.fixture
async def engine() -> AsyncGenerator[SlayerQueryEngine]:
    async with document_engine(documents=(VIEW_DOC,)) as eng:
        await eng.storage.save_dataset(table_dataset("stores", fields=["store_id", "customer_id"],
                                                     primary_key=["store_id"]))
        yield eng


async def _inspect(engine: SlayerQueryEngine, reference: str, entity_type: str, **kwargs: Any) -> str:
    return await InspectService(storage=engine.storage, engine=engine).inspect(
        reference=reference, entity_type=entity_type, **kwargs)


def _holders(payload: Any, text: str) -> list[dict[str, Any]]:
    """The mappings of ``payload`` holding ``text`` as a direct string value."""
    return find_dicts(payload, lambda d: any(isinstance(v, str) and text in v for v in d.values()))


def _shows_all(text: str, context: dict[str, Any]) -> bool:
    return (labelled(text, "Instructions", context["instructions"])
            and all(labelled(text, "Synonyms", s) for s in context.get("synonyms", []))
            and all(labelled(text, "Examples", e) for e in context.get("examples", [])))


# --------------------------------------------------------------------------- #
# Full inspect
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dataset_name", ["orders", "customers"])
async def test_a_relationships_ai_context_shows_when_inspecting_the_dataset(engine: SlayerQueryEngine,
                                                                             dataset_name: str) -> None:
    """Spec scenario: A relationship's ai_context shows when inspecting the dataset."""
    shown = await _inspect(engine, dataset_name, "dataset", compact=False, sections=["relationships"])
    payload = as_json(await _inspect(engine, dataset_name, "dataset", compact=False, format="json",
                                     sections=["relationships"]))
    line = row(section(shown, "Relationships"), "orders_to_customers")
    assert LINK["instructions"] in line
    assert "buyer" in line
    [rel] = [r for r in payload["relationships"] if r["name"] == "orders_to_customers"]
    assert rel["ai_context"] == LINK


async def test_an_inherited_relationship_row_shows_the_declared_ai_context(engine: SlayerQueryEngine) -> None:
    await engine.save_dataset(SlayerDataset(name="per_customer", data_source=DS, source_queries=[
        SlayerQuery.model_validate({"population": "orders", "dimensions": ["orders.customer_id"],
                                    "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}]})]))
    payload = as_json(await _inspect(engine, "per_customer", "dataset", compact=False, format="json",
                                     sections=["relationships"]))
    shown = await _inspect(engine, "per_customer", "dataset", compact=False, sections=["relationships"])
    inherited = [r for r in payload["relationships"] if r.get("inherited")]
    assert inherited, payload["relationships"]
    assert all(r["ai_context"] == LINK for r in inherited)
    assert LINK["instructions"] in section(shown, "Relationships")


@pytest.mark.parametrize(("reference", "entity_type", "context"), [
    pytest.param(f"{DS}.sales", "semantic_model", ROOT, id="model"),
    pytest.param("orders", "dataset", ORDERS, id="dataset"),
    pytest.param("orders.amount", "field", AMOUNT, id="field"),
    pytest.param("orders.revenue", "metric", REVENUE, id="metric"),
    pytest.param("arpu", "metric", ARPU, id="model-scoped-metric"),
])
async def test_every_level_shows_its_own_ai_context(engine: SlayerQueryEngine, reference: str, entity_type: str,
                                                   context: dict[str, Any]) -> None:
    """Spec scenario: Every level shows its own ai_context."""
    shown = await _inspect(engine, reference, entity_type, compact=False)
    payload = as_json(await _inspect(engine, reference, entity_type, compact=False, format="json"))
    assert _shows_all(shown, context), shown
    assert find_dicts(payload, lambda d: d.get("ai_context") == context), payload
    for text in (shown, json.dumps(payload)):
        assert "osi_ai_context" not in text


async def test_a_datasets_full_view_shows_each_rows_ai_context(engine: SlayerQueryEngine) -> None:
    shown = await _inspect(engine, "orders", "dataset", compact=False, sections=["fields", "metrics"])
    payload = as_json(await _inspect(engine, "orders", "dataset", compact=False, format="json",
                                     sections=["fields", "metrics"]))
    assert AMOUNT["instructions"] in row(section(shown, "Fields"), "amount")
    assert "turnover" in row(section(shown, "Fields"), "amount")
    assert REVENUE["instructions"] in row(section(shown, "Metrics"), "revenue")
    assert [f["ai_context"] for f in payload["fields"] if f["name"] == "amount"] == [AMOUNT]
    assert [m["ai_context"] for m in payload["metrics"] if m["name"] == "revenue"] == [REVENUE]


# --------------------------------------------------------------------------- #
# Compact views
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fmt", FORMATS)
async def test_compact_inspect_of_a_dataset_shows_its_instructions(engine: SlayerQueryEngine, fmt: str) -> None:
    """Spec scenario: Compact inspect of a dataset shows its instructions."""
    shown = await _inspect(engine, "orders", "dataset", format=fmt)
    assert ORDERS["instructions"] in shown
    assert "purchases" not in shown
    assert ORDERS["examples"][0] not in shown
    if fmt == "json":
        assert as_json(shown)["instructions"] == ORDERS["instructions"]
    else:
        assert labelled(shown, "Instructions", ORDERS["instructions"])


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize(("reference", "entity_type", "context"), [
    pytest.param(f"{DS}.sales", "semantic_model", ROOT, id="model"),
    pytest.param("orders.amount", "field", AMOUNT, id="field"),
    pytest.param("orders.revenue", "metric", REVENUE, id="metric"),
    pytest.param("arpu", "metric", ARPU, id="model-scoped-metric"),
])
async def test_compact_views_show_instructions_only(engine: SlayerQueryEngine, reference: str, entity_type: str,
                                                    context: dict[str, Any], fmt: str) -> None:
    shown = await _inspect(engine, reference, entity_type, compact=True, format=fmt)
    assert context["instructions"] in shown
    for hidden in (*context["synonyms"], *context.get("examples", [])):
        assert hidden not in shown, hidden
    if fmt == "json":
        holders = _holders(as_json(shown), context["instructions"])
        assert holders
        assert any(d.get("instructions") == context["instructions"] for d in holders)


async def test_an_entity_without_instructions_adds_nothing(engine: SlayerQueryEngine) -> None:
    shown = await _inspect(engine, "customers.region", "field")
    payload = as_json(await _inspect(engine, "customers.region", "field", format="json"))
    assert "Instructions" not in shown
    assert not find_dicts(payload, lambda d: d.get("instructions") is not None)


@pytest.mark.parametrize("fmt", FORMATS)
async def test_the_summary_shows_instructions_beside_descriptions(engine: SlayerQueryEngine, fmt: str) -> None:
    shown = await reply(engine.storage, "datasets_summary", datasource_name=DS, format=fmt)
    assert ORDERS["instructions"] in shown
    assert "purchases" not in shown
    if fmt == "json":
        [orders] = [d for d in as_json(shown)["datasets"] if d["name"] == "orders"]
        assert orders["instructions"] == ORDERS["instructions"]


@pytest.mark.parametrize("fmt", FORMATS)
async def test_the_summary_shows_instructions_and_cuts_them_like_descriptions(engine: SlayerQueryEngine,
                                                                              fmt: str) -> None:
    """Spec scenario: The summary shows instructions and cuts them like descriptions."""
    long = {name: f"{name} instructions that run well past twenty characters"
            for name in ("orders", "amount", "revenue", "arpu")}
    out = await reply(engine.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                      ai_context={"instructions": long["orders"]},
                      fields=[{"name": "amount", "ai_context": {"instructions": long["amount"]}}],
                      metrics=[{"name": "revenue", "ai_context": {"instructions": long["revenue"]}}])
    assert "Error" not in out, out
    out = await reply(engine.storage, "edit_semantic_model", name="sales", data_source=DS, metrics=[
        {"name": "arpu", "expression": "AGG(orders.revenue) / COUNT(DISTINCT customers.customer_id)",
         "ai_context": {"instructions": long["arpu"]}}])
    assert "Error" not in out, out
    shown = await reply(engine.storage, "datasets_summary", datasource_name=DS, format=fmt, compact=False,
                        descriptions_max_chars=20)
    for text in long.values():
        assert text[:20] in shown, text
        assert text not in shown, text
    if fmt == "json":
        payload = as_json(shown)
        cut = {name: [d["instructions"] for d in named(payload, name) if d.get("instructions")]
               for name in long}
        for name, values in cut.items():
            assert values, name
            assert all(v.startswith(long[name][:20]) and v != long[name] for v in values), (name, values)


_VALUE = "abcdef\nsecond line stays long"
_LITERAL = f"'x\nDescription: {_VALUE}\nInstructions: {_VALUE}'"


@pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
@pytest.mark.parametrize(("slot", "entry"), [
    pytest.param("fields", {"name": "note", "expression": f"status || {_LITERAL}"}, id="field"),
    pytest.param("metrics", {"name": "note", "expression": f"max(status || {_LITERAL})"}, id="metric"),
])
async def test_the_cut_leaves_an_expression_holding_the_same_text(engine: SlayerQueryEngine, slot: str,
                                                                  entry: dict[str, Any], compact: bool) -> None:
    out = await reply(engine.storage, "edit_dataset", dataset_name="orders", data_source=DS, **{
        slot: [{**entry, "description": _VALUE, "ai_context": {"instructions": _VALUE}}]})
    assert "Error" not in out, out
    shown = await _inspect(engine, "orders.note", "field" if slot == "fields" else "metric", compact=compact,
                           format="json", descriptions_max_chars=3)
    text = as_json(shown).get("text")
    if text is None:  # a compact field view carries no text
        return
    assert _LITERAL in text
    assert "\nDescription: abc ... [truncated]\n" in text
    assert "\nInstructions: abc ... [truncated]" in text


@pytest.mark.parametrize("fmt", FORMATS)
async def test_a_summary_without_datasets_still_lists_its_models(engine: SlayerQueryEngine, fmt: str) -> None:
    shown = await render_datasource_summary(storage=engine.storage, datasource_name=DS, datasets=[], fmt=fmt,
                                            compact=True)
    assert ROOT["instructions"] in shown
    assert "arpu" in shown


@pytest.mark.filterwarnings("ignore:Dataset 'hubs'")
async def test_unnamed_relationships_each_show_their_own_ai_context(engine: SlayerQueryEngine) -> None:
    narrow = DatasetRelationship(to="stores", from_columns=["customer_id"], to_columns=["customer_id"],
                                 ai_context="narrow link")
    wide = DatasetRelationship(to="stores", from_columns=["customer_id", "region"],
                               to_columns=["customer_id", "store_id"], ai_context="wide link")
    await engine.storage.save_dataset(table_dataset("hubs", fields=["hub_id", "customer_id", "region"],
                                                    primary_key=["hub_id"], relationships=[narrow, wide]))
    payload = as_json(await _inspect(engine, "hubs", "dataset", compact=False, format="json",
                                     sections=["relationships"]))
    assert sorted(r["ai_context"] for r in payload["relationships"] if r.get("ai_context")) == [
        "narrow link", "wide link"]


@pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
@pytest.mark.parametrize(("reference", "kind"), [("orders.revenue", "dataset"), ("arpu", "model")])
async def test_a_multiline_value_is_cut_whole(engine: SlayerQueryEngine, reference: str, kind: str,
                                              compact: bool) -> None:
    tail, description = "second line stays long", "abcdef\ndescription tail stays long"
    entry = {"ai_context": {"instructions": f"abcdef\n{tail}"}, "description": description}
    if kind == "dataset":
        out = await reply(engine.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                          metrics=[{"name": "revenue", **entry}])
    else:
        out = await reply(engine.storage, "edit_semantic_model", name="sales", data_source=DS, metrics=[
            {"name": "arpu", "expression": "AGG(orders.revenue) / COUNT(DISTINCT customers.customer_id)", **entry}])
    assert "Error" not in out, out
    shown = await _inspect(engine, reference, "metric", compact=compact, descriptions_max_chars=3)
    assert "abc" in shown
    assert tail not in shown
    assert "description tail" not in shown


# --------------------------------------------------------------------------- #
# A model's instructions once per response
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fmt", FORMATS)
async def test_the_summary_lists_each_model_once(engine: SlayerQueryEngine, fmt: str) -> None:
    """Spec scenario: The summary lists each model once."""
    shown = await reply(engine.storage, "datasets_summary", datasource_name=DS, format=fmt)
    assert shown.count(ROOT["instructions"]) == 1, shown
    if fmt == "json":
        models = {m["name"]: m for m in as_json(shown)["semantic_models"]}
        assert set(models) == {"sales", DS}
        assert models["sales"]["instructions"] == ROOT["instructions"]
        assert models["sales"]["description"] == "Orders and customers."
        assert not models[DS].get("instructions")
    else:
        models = section(shown, "Semantic models")
        assert ROOT["instructions"] in models
        assert "sales" in models
        assert DS in models


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
async def test_a_dataset_view_shows_its_models_instructions(engine: SlayerQueryEngine, compact: bool, fmt: str) -> None:
    """Spec scenario: A dataset view shows its model's instructions."""
    shown = await _inspect(engine, "orders", "dataset", compact=compact, format=fmt)
    assert shown.count(ROOT["instructions"]) == 1, shown
    if fmt == "json":
        [holder] = _holders(as_json(shown), ROOT["instructions"])
        assert "sales" in json.dumps(holder)
    else:
        [line] = [ln for ln in shown.splitlines() if ROOT["instructions"] in ln]
        assert "sales" in line
    for leaf_compact in (True, False):
        leaf = await _inspect(engine, "orders.amount", "field", compact=leaf_compact, format=fmt)
        assert ROOT["instructions"] not in leaf


async def test_a_standalone_datasets_view_shows_no_model_instructions(engine: SlayerQueryEngine) -> None:
    shown = await _inspect(engine, "stores", "dataset", compact=True)
    assert ROOT["instructions"] not in shown
