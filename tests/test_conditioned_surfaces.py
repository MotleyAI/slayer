"""Surfaces show and accept conditions and range keys: inspect, search text, the GraphQL catalogue and the dataset
tools of MCP, REST and the CLI (spec: models/relationship-conditions › Surfaces show and accept conditions;
models/range-keys › A dataset declares range keys)."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.range_keys import RangeKey
from slayer.graphql.catalog import BuiltSchema, Hop
from slayer.search.render import render_dataset_text
from slayer.storage.base import StorageBackend
from tests._cli_inprocess import run_cli_in_process
from tests._conditioned_fixtures import (
    DS,
    TIER_AT_SALE,
    engine,
    orders_dataset,
    rel,
    tier_at_sale,
    tier_history_dataset,
)
from tests._conditioned_surface_fixtures import tier_history_plain
from tests._dataset_access_fixtures import mcp_text
from tests._point_fixtures import POINT_KEY, levels_dataset, point_engine, spans_dataset

RANGE_KEY = {"key": ["customer_id"], "start": "valid_from", "end": "valid_to"}
#: The upper test at or before an exclusive end: no interval hop.
INCLUSIVE_UPPER = ("order_date >= tier_upto.valid_from and "
                   "(tier_upto.valid_to is null or order_date <= tier_upto.valid_to)")
HISTORY_FIELDS = [{"name": "customer_id", "datatype": "Integer"}, {"name": "tier", "datatype": "String"},
                  {"name": "valid_from", "datatype": "Date"}, {"name": "valid_to", "datatype": "Date"}]


def tier_upto() -> Any:
    return rel("tier_history", pairs=[("customer_id", "customer_id")], condition=INCLUSIVE_UPPER, name="tier_upto")


def stored_range_keys(dataset: Any) -> list[dict[str, Any]]:
    return [{k: key[k] for k in ("key", "start", "end")} for key in dataset.model_dump(mode="json").get("range_keys")
            or []]


def condition_of(dataset: Any, name: str) -> Any:
    [relationship] = [r for r in dataset.relationships if r.name == name]
    return getattr(relationship, "condition", None)


async def inspected(storage: StorageBackend, name: str, *, fmt: str = "markdown") -> str:
    return await mcp_text(storage, "inspect", reference=name, entity_type="dataset", compact=False, num_rows=0,
                          format=fmt)


# --------------------------------------------------------------------------- #
# inspect
# --------------------------------------------------------------------------- #
async def test_inspect_shows_the_condition() -> None:
    async with engine("duckdb", [tier_history_dataset(relationships=[]),
                                 orders_dataset(relationships=[tier_at_sale()])]) as eng:
        text = await inspected(eng.storage, "orders")
        as_json = json.loads(await inspected(eng.storage, "orders", fmt="json"))
    [row] = [line for line in text.splitlines() if "tier_at_sale" in line]
    assert "customer_id = customer_id" in row, row
    assert TIER_AT_SALE in row, row
    [relationship] = [r for r in as_json["relationships"] if r["name"] == "tier_at_sale"]
    assert relationship["condition"] == TIER_AT_SALE


async def test_inspect_shows_the_range_key() -> None:
    async with engine("duckdb", [tier_history_dataset(relationships=[])]) as eng:
        text = await inspected(eng.storage, "tier_history")
        as_json = json.loads(await inspected(eng.storage, "tier_history", fmt="json"))
    assert "range_keys" in text, text
    assert "valid_from" in text, text
    assert "valid_to" in text, text
    assert [{k: key[k] for k in ("key", "start", "end")} for key in as_json["range_keys"]] == [RANGE_KEY]


async def test_inspect_shows_both_bounds_of_a_point_range_key_as_lists() -> None:
    async with point_engine("duckdb") as eng:
        text = await inspected(eng.storage, "levels")
        as_json = json.loads(await inspected(eng.storage, "levels", fmt="json"))
    [row] = [line for line in text.splitlines() if "next_seq" in line and "range" in line.lower()]
    assert all(re.search(rf"\b{name}\b", row) for name in ("account", "line", "date", "seq", "next_date")), row
    assert [{k: key[k] for k in ("key", "start", "end")} for key in as_json["range_keys"]] == [POINT_KEY]


# --------------------------------------------------------------------------- #
# Search text
# --------------------------------------------------------------------------- #
def test_search_text_holds_every_field_of_a_point_range_key() -> None:
    [row] = [line for line in render_dataset_text(dataset=levels_dataset(relationships=[])).splitlines()
             if "range" in line.lower()]
    assert all(re.search(rf"\b{name}\b", row) for name in ("date", "seq", "next_date", "next_seq")), row



def test_search_text_holds_the_condition_and_the_range_key() -> None:
    orders = render_dataset_text(dataset=orders_dataset(relationships=[tier_at_sale()]))
    assert TIER_AT_SALE in orders, orders
    history = render_dataset_text(dataset=tier_history_dataset(relationships=[]))
    assert "valid_from" in history, history
    assert "valid_to" in history, history
    assert "range" in history.lower(), history


def test_search_text_holds_a_condition_written_for_one_database_only() -> None:
    dialect_only = {"nonportable_dialects": [{"dialect": "DUCKDB", "expression": TIER_AT_SALE}]}
    orders = render_dataset_text(dataset=orders_dataset(relationships=[tier_at_sale(condition=dialect_only)]))
    assert f"DUCKDB: {TIER_AT_SALE}" in orders, orders


def test_search_text_keeps_the_relationship_keys_without_a_range_key() -> None:
    orders = render_dataset_text(dataset=orders_dataset(relationships=[tier_at_sale()]))
    assert "Relationship keys to tier_history: customer_id=customer_id" in orders, orders


# --------------------------------------------------------------------------- #
# The GraphQL catalogue's to-one flag follows the proof
# --------------------------------------------------------------------------- #
def _hops(built: BuiltSchema, dataset: str) -> dict[str, Hop]:
    specs = [e.datasets[dataset] for namespace in built.entries.values() for e in namespace.values()
             if dataset in e.datasets]
    assert specs, built.entries
    return {hop.token: hop for hop in specs[0].hops.values()}


async def test_the_graphql_to_one_flag_follows_the_interval_proof() -> None:
    datasets = [tier_history_dataset(relationships=[]), orders_dataset(relationships=[tier_at_sale(), tier_upto()])]
    async with engine("duckdb", datasets) as eng:
        with TestClient(create_app(storage=eng.storage)) as client:
            app = client.app
            assert isinstance(app, FastAPI)
            assert client.portal is not None
            built = client.portal.call(app.state.graphql_schema.get)
    hops = _hops(built, "orders")
    assert hops["tier_at_sale"].to_one is True
    assert hops["tier_upto"].to_one is False


# --------------------------------------------------------------------------- #
# The dataset tools accept both on create and edit
# --------------------------------------------------------------------------- #
async def test_mcp_create_dataset_accepts_a_range_key() -> None:
    async with engine("duckdb", []) as eng:
        reply = await mcp_text(eng.storage, "create_dataset", name="tier_history", source="tier_history",
                               data_source=DS, fields=HISTORY_FIELDS, primary_key=["customer_id", "valid_from"],
                               range_keys=[RANGE_KEY])
        saved = await eng.storage.get_dataset("tier_history", data_source=DS)
    assert saved is not None, reply
    assert stored_range_keys(saved) == [RANGE_KEY]


SPAN_FIELDS = [{"name": "k", "datatype": "Integer"}, {"name": "d", "datatype": "Date"},
               {"name": "s", "datatype": "Integer"}, {"name": "e", "datatype": "Date"},
               {"name": "es", "datatype": "Integer"}]
SPAN_KEY = {"key": ["k"], "start": ["d", "s"], "end": ["e", "es"]}


async def test_mcp_create_and_edit_dataset_accept_list_bounds() -> None:
    async with engine("duckdb", []) as eng:
        created = await mcp_text(eng.storage, "create_dataset", name="spans", source="spans", data_source=DS,
                                 fields=SPAN_FIELDS, range_keys=[SPAN_KEY])
        saved = await eng.storage.get_dataset("spans", data_source=DS)
        edited = await mcp_text(eng.storage, "edit_dataset", dataset_name="spans", data_source=DS,
                                range_keys=[{**SPAN_KEY, "contiguous": True}])
        resaved = await eng.storage.get_dataset("spans", data_source=DS)
    assert saved is not None, created
    assert stored_range_keys(saved) == [SPAN_KEY], created
    assert resaved is not None, edited
    assert [(k.start, k.end, k.contiguous) for k in resaved.range_keys] == [(["d", "s"], ["e", "es"], True)], edited


async def test_rest_and_the_cli_accept_list_bounds(tmp_path: Path) -> None:
    body = _rest_body(spans_dataset())
    definition = tmp_path / "spans.yaml"
    definition.write_text(yaml.safe_dump(body), encoding="utf-8")
    async with engine("duckdb", []) as eng:
        created = TestClient(create_app(storage=eng.storage)).post("/datasets", json=body)
        over_rest = await eng.storage.get_dataset("spans", data_source=DS)
        recreated = _cli(eng, "datasets", "create", str(definition))
        shown = _cli(eng, "datasets", "show", "spans")
    assert created.status_code == 200, created.text
    assert over_rest is not None
    assert stored_range_keys(over_rest) == [SPAN_KEY]
    assert recreated.returncode == 0, recreated.stderr
    assert [{k: key[k] for k in ("key", "start", "end")}
            for key in yaml.safe_load(shown.stdout)["range_keys"]] == [SPAN_KEY]


def test_the_schema_of_a_bound_takes_a_name_or_a_list_of_names() -> None:
    schema = RangeKey.model_json_schema()["properties"]
    for bound in ("start", "end"):
        kinds = {alternative.get("type") for alternative in schema[bound]["anyOf"]}
        assert kinds == {"string", "array"}, schema[bound]


async def test_mcp_edit_dataset_sets_a_range_key() -> None:
    async with engine("duckdb", [tier_history_plain()]) as eng:
        reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="tier_history", data_source=DS,
                               range_keys=[RANGE_KEY])
        saved = await eng.storage.get_dataset("tier_history", data_source=DS)
    assert saved is not None, reply
    assert stored_range_keys(saved) == [RANGE_KEY], reply


async def test_mcp_edit_dataset_sets_a_condition_shown_by_inspect() -> None:
    plain = rel("tier_history", pairs=[("customer_id", "customer_id")], name="tier_at_sale")
    async with engine("duckdb", [tier_history_dataset(relationships=[]), orders_dataset(relationships=[plain])]) as eng:
        reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="orders", data_source=DS, relationships=[
            {"name": "tier_at_sale", "to": "tier_history", "condition": TIER_AT_SALE}])
        saved = await eng.storage.get_dataset("orders", data_source=DS)
        as_json = json.loads(await inspected(eng.storage, "orders", fmt="json"))
    assert saved is not None, reply
    assert condition_of(saved, "tier_at_sale") == TIER_AT_SALE, reply
    assert [r.get("condition") for r in as_json["relationships"] if r["name"] == "tier_at_sale"] == [TIER_AT_SALE]


def _rest_body(dataset: Any) -> dict[str, Any]:
    return dataset.model_dump(mode="json", exclude_none=True)


def _orders_body(condition: str) -> dict[str, Any]:
    body = _rest_body(orders_dataset(relationships=[]))
    body["relationships"] = [{"name": "tier_at_sale", "to": "tier_history", "from_columns": ["customer_id"],
                              "to_columns": ["customer_id"], "condition": condition}]
    return body


async def test_rest_creates_and_updates_both() -> None:
    history = {**_rest_body(tier_history_plain()), "range_keys": [RANGE_KEY]}
    async with engine("duckdb", []) as eng:
        client = TestClient(create_app(storage=eng.storage))
        created = client.post("/datasets", json=history)
        orders = client.post("/datasets", json=_orders_body("order_date >= tier_at_sale.valid_from"))
        updated = client.put("/datasets/orders", json=_orders_body(TIER_AT_SALE))
        saved_history = await eng.storage.get_dataset("tier_history", data_source=DS)
        saved_orders = await eng.storage.get_dataset("orders", data_source=DS)
    assert (created.status_code, orders.status_code, updated.status_code) == (200, 200, 200), (
        created.text, orders.text, updated.text)
    assert saved_history is not None
    assert stored_range_keys(saved_history) == [RANGE_KEY]
    assert saved_orders is not None
    assert condition_of(saved_orders, "tier_at_sale") == TIER_AT_SALE


async def test_rest_refuses_a_condition_reading_an_unknown_field() -> None:
    async with engine("duckdb", [tier_history_plain()]) as eng:
        response = TestClient(create_app(storage=eng.storage)).post(
            "/datasets", json=_orders_body("order_date >= tier_at_sale.valid_until"))
    assert response.status_code == 400, response.text
    assert "valid_until" in response.text, response.text
    assert "Unknown key" not in response.text, response.text


def _cli(eng: Any, *args: str) -> Any:
    return run_cli_in_process(list(args), env={**os.environ, "SLAYER_STORAGE": str(getattr(eng.storage, "base_dir"))})


async def test_the_cli_creates_and_recreates_both(tmp_path: Path) -> None:
    history = tmp_path / "tier_history.yaml"
    history.write_text(yaml.safe_dump({**_rest_body(tier_history_plain()), "range_keys": [RANGE_KEY]}),
                       encoding="utf-8")
    orders = tmp_path / "orders.yaml"
    async with engine("duckdb", []) as eng:
        created = [_cli(eng, "datasets", "create", str(history))]
        for condition in ("order_date >= tier_at_sale.valid_from", TIER_AT_SALE):
            orders.write_text(yaml.safe_dump(_orders_body(condition)), encoding="utf-8")
            created.append(_cli(eng, "datasets", "create", str(orders)))
        shown = _cli(eng, "datasets", "show", "orders")
        shown_history = _cli(eng, "datasets", "show", "tier_history")
    assert all(c.returncode == 0 for c in created), [c.stderr for c in created]
    assert shown.returncode == 0, shown.stderr
    [relationship] = yaml.safe_load(shown.stdout)["relationships"]
    assert relationship["condition"] == TIER_AT_SALE
    assert [{k: key[k] for k in ("key", "start", "end")}
            for key in yaml.safe_load(shown_history.stdout)["range_keys"]] == [RANGE_KEY]


async def test_the_cli_refuses_a_condition_reading_an_unknown_field(tmp_path: Path) -> None:
    orders = tmp_path / "orders.yaml"
    orders.write_text(yaml.safe_dump(_orders_body("order_date >= tier_at_sale.valid_until")), encoding="utf-8")
    async with engine("duckdb", [tier_history_plain()]) as eng:
        result = _cli(eng, "datasets", "create", str(orders))
    assert result.returncode != 0
    assert "valid_until" in result.stderr + result.stdout
    assert "Unknown key" not in result.stderr + result.stdout
