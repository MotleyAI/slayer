"""Spec: models/composite-datasets › A dataset has exactly one of three source modes, A composite by key, A composite by
shared relationships, A composite by base, A composite by joined relation, Members expose fields and metrics by
reference, A composite's keys come from its rows, A field that reads only a composite's rows is a column of them, A
composite's own fields bind variables as any field's."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

import slayer.core.composite as composite_core
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.engine.composite_queries import CompositeReadView
from slayer.engine.composite_reading import reduced
from slayer.engine.dataset_reads import datasets_read_by, stages_read_by
from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import (
    COPY_NAMESAKE, INVALID_ERROR, ORDERS, SHOP_DS, SOURCE_MODE_ERROR, Backend, composite, copy_namesake, customer_def,
    edited, member, order_desk_def, people_def, plain_datasets, plain_definitions, sales_def, shop_engine, shop_fixtures,
)
from tests._dataset_access_fixtures import mcp_text
from tests._dev2501_fixtures import JOINED_RELATION_ERROR, join, joined, raise_inside
from tests._ossie_gate_fixtures import QUERY_DS, Table
from tests._query_input_fixtures import refusal
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, scott_engine

backend, shop = shop_fixtures()

NEW_DESCRIPTION = "Order revenue, net of nothing"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _messages(exc: BaseException) -> str:
    """The validators' own messages in ``exc`` (no Pydantic input echo)."""
    if isinstance(exc, ValidationError):
        return "\n".join(str(e["msg"]) for e in exc.errors())
    return str(exc)


def _names_quoted(text: str, *names: str) -> None:
    for name in names:
        assert re.search(rf"[`'\"]{re.escape(name)}[`'\"]", text), f"{name!r} not named in: {text}"


def _names(text: str, *names: str) -> None:
    for name in names:
        assert re.search(rf"\b{re.escape(name)}\b", text), f"{name!r} not named in: {text}"


def _reasons(refused: BaseException) -> str:
    reasons = getattr(refused, "reasons", None)
    assert reasons, f"no reasons on {refused!r}"
    return "\n".join(str(r) for r in reasons)


async def _inspected(engine: SlayerQueryEngine, name: str, *, data_source: str = SHOP_DS) -> dict[str, Any]:
    """``inspect`` of dataset ``name`` in full, as JSON."""
    return json.loads(await mcp_text(engine.storage, "inspect", entity_type="dataset",
                                     reference=f"{data_source}.{name}", format="json", compact=False))


async def _stored_members(engine: SlayerQueryEngine, name: str, *,
                          data_source: str = SHOP_DS) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """The stored ``composite`` of ``name`` and its members by alias."""
    stored = await engine.storage.get_dataset(name, data_source=data_source)
    assert stored is not None, f"{name} was not stored"
    dump = stored.model_dump(mode="json", exclude_none=True, by_alias=True)["composite"]
    return dump, {m.get("alias", m.get("dataset")): m for m in dump["members"]}


def _base_alias(dump: dict[str, Any]) -> str:
    base = dump["base"]
    return base if isinstance(base, str) else base.get("alias", base["dataset"])


def _inspected_members(reply: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """``inspect``'s members of a composite, by alias."""
    members = reply.get("members")
    assert isinstance(members, list), f"inspect shows no members: {reply}"
    assert members, f"inspect shows no members: {reply}"
    return {m.get("alias") or m.get("name") or m["dataset"]: m for m in members}


def _to_many(entry: dict[str, Any]) -> bool:
    """Whether an inspected member reads as to-many (else to-one)."""
    text = json.dumps(entry).lower()
    if re.search(r"to[-_ ]many", text):
        return True
    assert re.search(r"to[-_ ]one", text), f"inspect shows neither to-one nor to-many: {entry}"
    return False


def _name_lists(node: Any) -> list[set[str]]:
    """Every list of names (strings, or objects with a ``name``) inside ``node``."""
    out: list[set[str]] = []
    if isinstance(node, dict):
        for value in node.values():
            out += _name_lists(value)
    elif isinstance(node, list):
        names = [x if isinstance(x, str) else x.get("name") if isinstance(x, dict) else None for x in node]
        if names and all(isinstance(n, str) for n in names):
            out.append({n for n in names if isinstance(n, str)})
        for value in node:
            out += _name_lists(value)
    return out


def _field_names(reply: dict[str, Any]) -> list[str]:
    return [f["name"] for f in reply["fields"]]


def _metric_names(reply: dict[str, Any]) -> list[str]:
    return [m["name"] for m in reply["metrics"]]


# --------------------------------------------------------------------------- #
# A dataset has exactly one of three source modes
# --------------------------------------------------------------------------- #
def test_a_composite_beside_a_table_source_is_refused_naming_both() -> None:
    payload = {**customer_def(), "source": "public.orders"}
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(payload)
    refused = raise_inside(raised.value, SOURCE_MODE_ERROR)
    _names(str(refused), "source", "composite")


def test_a_composite_beside_saved_stages_is_refused_naming_both() -> None:
    payload = {**customer_def(), "source_queries": [{"population": "orders"}]}
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(payload)
    refused = raise_inside(raised.value, SOURCE_MODE_ERROR)
    _names(str(refused), "source_queries", "composite")


def test_a_dataset_with_no_source_mode_is_refused_with_the_typed_error() -> None:
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate({"name": "nothing", "data_source": SHOP_DS})
    refused = raise_inside(raised.value, SOURCE_MODE_ERROR)
    _names(str(refused), "source", "source_queries", "composite")


@pytest.mark.parametrize("pair", [("key", "base"), ("shared", "relation"), ("key", "shared"), ("base", "relation")],
                         ids=lambda p: "+".join(p))
def test_two_row_definitions_are_refused_naming_both(pair: tuple[str, str]) -> None:
    rows = {"key": ["id"], "shared": [{"name": "date", "time": True}], "base": "profiles",
            "relation": joined("profiles", "p")}
    definition = customer_def()
    definition["composite"] = {"members": definition["composite"]["members"], **{k: rows[k] for k in pair}}
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(definition)
    _names_quoted(_messages(raised.value), *pair)


def test_a_composite_with_no_row_definition_is_refused_naming_the_four() -> None:
    definition = customer_def()
    del definition["composite"]["key"]
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(definition)
    _names_quoted(_messages(raised.value), "key", "shared", "base", "relation")


def test_a_composite_without_members_is_refused_naming_members() -> None:
    definition = customer_def()
    del definition["composite"]["members"]
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(definition)
    _names(_messages(raised.value), "members")


def test_an_unknown_composite_key_is_refused_naming_it() -> None:
    definition = customer_def()
    definition["composite"]["rows"] = "stacked"
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(definition)
    assert refusal(raised.value)[0].key == "rows"


def test_an_unknown_member_key_is_refused_naming_it() -> None:
    definition = customer_def()
    member(definition, "profiles")["rows"] = "stacked"
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(definition)
    assert refusal(raised.value)[0].key == "rows"


def test_a_composite_belongs_to_one_datasource() -> None:
    definition = customer_def()
    del definition["data_source"]
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(definition)
    _names(_messages(raised.value), "data_source")


def test_a_composite_constructs_and_round_trips_its_definition() -> None:
    dataset = composite(customer_def())
    dump = dataset.model_dump(mode="json", exclude_none=True, by_alias=True)
    assert dump["composite"]["key"] == ["id"]
    assert [m.get("alias", m.get("dataset")) for m in dump["composite"]["members"]] == [
        "profiles", "acquisition", "delivery"]
    assert dataset.source is None
    assert not dataset.source_queries


# --------------------------------------------------------------------------- #
# A composite by key
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_customer_entity_is_keyed_on_id_with_three_to_one_members(shop: SlayerQueryEngine) -> None:
    reply = await _inspected(shop, "customer")
    assert reply["primary_key"] == ["id"]
    assert {"id", "plan", "channel", "zone"} <= set(_field_names(reply))
    members = _inspected_members(reply)
    assert set(members) == {"profiles", "acquisition", "delivery"}
    assert [alias for alias, entry in members.items() if _to_many(entry)] == []


async def test_a_member_not_unique_on_the_key_is_to_many(backend: Backend, tmp_path: Path) -> None:
    definition = customer_def()
    definition["composite"]["members"].append({"dataset": "orders", "on": {"id": "customer_id"}})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        members = _inspected_members(await _inspected(engine, "customer"))
    assert _to_many(members["orders"])
    assert not any(_to_many(members[alias]) for alias in ("profiles", "acquisition", "delivery"))


# --------------------------------------------------------------------------- #
# A composite by shared relationships
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_sales_surface_shows_its_time_field_and_its_bindings(shop: SlayerQueryEngine) -> None:
    reply = await _inspected(shop, "sales")
    assert reply["default_time_dimension"] == "date"
    members = _inspected_members(reply)
    assert {alias: m["on"].get("date") for alias, m in members.items()} == {
        "orders": "order_date", "returns": "processed_at", "events": "event_date"}
    assert members["orders"]["on"].get("customer") == "customer_id"
    assert members["returns"]["on"].get("customer") == "customer_id"
    assert "customer" not in members["events"]["on"]


async def test_a_binding_by_relationship_name_reads_the_same_rows(backend: Backend, tmp_path: Path) -> None:
    orders = plain_definitions()["orders"]
    orders["relationships"][0]["name"] = "customers"
    by_name = edited(sales_def(), name="sales_by_name")
    member(by_name, "orders")["on"]["customer"] = {"relationship": "customers"}
    rows = [("gold", 150, 0), ("silver", 70, 0), (None, 5, 2)]
    async with shop_engine(backend, tmp_path, composites=[sales_def(), by_name],
                           datasets=plain_datasets(orders=orders)) as engine:
        for name in ("sales", "sales_by_name"):
            response = await engine.execute({"population": name, "dimensions": [f"{name}.customer.tier"],
                                             "metrics": [f"sum({name}.orders.amount)", f"count({name}.events.*)"]})
            assert_rows(response, rows, backend=backend, ordered=False)


async def test_one_dataset_under_two_aliases_saves_two_members(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "returns_by_date", "data_source": SHOP_DS,
                  "composite": {"shared": [{"name": "date", "time": True}], "members": [
                      {"dataset": "returns", "alias": "returned", "on": {"date": "return_date"}},
                      {"dataset": "returns", "alias": "processed", "on": {"date": "processed_at"}}]}}
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        _, members = await _stored_members(engine, "returns_by_date")
    assert set(members) == {"returned", "processed"}
    assert {m["dataset"] for m in members.values()} == {"returns"}


# --------------------------------------------------------------------------- #
# A composite by base
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_two_hop_tree_saves(shop: SlayerQueryEngine) -> None:
    dump, members = await _stored_members(shop, "order_desk")
    base = _base_alias(dump)
    assert base == "orders"
    assert members["customers"].get("from", base) == "orders"
    assert members["regions"]["from"] == "customers"


async def test_the_same_dataset_twice_saves_two_members(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "order_parties", "data_source": SHOP_DS,
                  "composite": {"base": "orders", "members": [
                      {"dataset": "customers", "alias": "buyer", "on": {"customer_id": "id"}},
                      {"dataset": "customers", "alias": "payer", "on": {"payer_id": "id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        _, members = await _stored_members(engine, "order_parties")
    assert {alias: m["dataset"] for alias, m in members.items() if alias != "orders"} == {
        "buyer": "customers", "payer": "customers"}


@MODULE_LOOP
async def test_the_stored_dataset_is_unchanged(shop: SlayerQueryEngine) -> None:
    assert await shop.storage.get_dataset("order_desk", data_source=SHOP_DS) is not None
    reply = await _inspected(shop, "orders")
    assert [(r["to"], r["from_columns"], r["to_columns"]) for r in reply["relationships"]] == [
        ("customers", ["customer_id"], ["id"])]
    stored = await shop.storage.get_dataset("orders", data_source=SHOP_DS)
    assert stored is not None
    assert [r.to for r in stored.relationships] == ["customers"]


# --------------------------------------------------------------------------- #
# A composite by joined relation
# --------------------------------------------------------------------------- #
def _graded(*joins: dict[str, Any]) -> dict[str, Any]:
    return {"name": "emp_grades", "data_source": QUERY_DS,
            "composite": {"relation": joined("emp", "e", *joins), "members": [{"alias": "e"}, {"alias": "s"}]}}


async def test_a_range_join_saves_with_members_e_and_s(backend: Backend, tmp_path: Path) -> None:
    definition = _graded(join("inner", "salgrade", "s", on="e.sal BETWEEN s.losal AND s.hisal"))
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(composite(definition))
        dump, members = await _stored_members(engine, "emp_grades", data_source=QUERY_DS)
    assert set(members) == {"e", "s"}
    assert dump["relation"]["joins"][0]["on"] == "e.sal BETWEEN s.losal AND s.hisal"


def test_a_malformed_join_is_refused_with_the_joined_relation_error() -> None:
    payload = _graded(join("inner", "salgrade", "s"))
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerDataset.model_validate(payload)
    _names(str(raise_inside(raised.value, JOINED_RELATION_ERROR)), "s")


# --------------------------------------------------------------------------- #
# Members expose fields and metrics by reference
# --------------------------------------------------------------------------- #
async def test_a_star_minus_one_lists_the_rest_under_the_member(backend: Backend, tmp_path: Path) -> None:
    definition = order_desk_def()
    member(definition, "customers")["fields"] = ["*", "!tier"]
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        members = _inspected_members(await _inspected(engine, "order_desk"))
    lists = _name_lists(members["customers"])
    assert {"id", "name", "region_id"} in lists, lists
    assert not any("tier" in names for names in lists), lists


async def test_flattened_with_a_prefix_names_the_metric_on_the_composite(backend: Backend, tmp_path: Path) -> None:
    definition = sales_def()
    member(definition, "orders").update({"metrics": ["revenue"], "flatten": {"prefix": "orders_"}})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        reply = await _inspected(engine, "sales")
        response = await engine.execute({"population": "sales", "metrics": ["sales.orders_revenue"]})
    assert "orders_revenue" in _metric_names(reply)
    assert_rows(response, [(225,)], backend=backend)


async def test_a_member_edit_is_seen_without_saving_the_composite(backend: Backend, tmp_path: Path) -> None:
    orders = plain_definitions()["orders"]
    orders["metrics"][0]["description"] = NEW_DESCRIPTION
    async with shop_engine(backend, tmp_path, composites=[sales_def()]) as engine:
        assert NEW_DESCRIPTION not in json.dumps(await _inspected(engine, "sales"))
        await engine.storage.save_dataset(SlayerDataset.model_validate(orders))
        reply = await _inspected(engine, "sales")
    assert NEW_DESCRIPTION in json.dumps(reply)


async def test_a_member_named_like_its_composite_reads_as_that_member(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A member named like its composite."""
    orders_view = {**plain_definitions()["orders"], "name": "orders_view", "source": "orders_view", "hidden": True,
                   "relationships": []}
    datasets = [d for d in plain_datasets() if d.name != "orders"] + [SlayerDataset.model_validate(orders_view)]
    table = Table(name="orders_view", columns=ORDERS.columns, rows=ORDERS.rows)
    definition = {"name": "orders", "data_source": SHOP_DS,
                  "composite": {"base": {"dataset": "orders_view", "alias": "orders"}, "members": [
                      {"dataset": "customers", "on": {"customer_id": "id"}}]},
                  "metrics": [{"name": "total", "expression": "sum(orders.amount)"}]}
    async with shop_engine(backend, tmp_path, composites=[definition], datasets=datasets, tables=[table]) as engine:
        response = await engine.execute({"population": "orders",
                                         "metrics": ["sum(orders.orders.amount)", "orders.total"]})
        by_tier = await engine.execute({"population": "orders", "dimensions": ["orders.customers.tier"],
                                        "metrics": ["sum(orders.orders.amount)"]})
    assert_rows(response, [(225, 225)], backend=backend)
    assert_rows(by_tier, [("gold", 150), ("silver", 70), (None, 5)], backend=backend, ordered=False)


async def test_a_filter_with_a_variable_takes_the_querys_value(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A filter with a variable."""
    definition = edited(order_desk_def(), filters=["customers.tier = '{tier}'"])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        gold = await engine.execute({"metrics": ["count(order_desk.*)"], "variables": {"tier": "gold"}})
        with pytest.raises(ValueError, match="Undefined variable 'tier'"):
            await engine.execute({"metrics": ["count(order_desk.*)"]})
    assert_rows(gold, [(2,)], backend=backend)


async def test_a_filter_with_a_variable_holding_a_time_point(backend: Backend, tmp_path: Path) -> None:
    # February: orders 11 and 12, and the return processed on 2025-02-02
    definition = edited(sales_def(), filters=["date = '{month}'"])
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(composite(definition))
        response = await engine.execute({"metrics": ["count(sales.*)"], "variables": {"month": "2025-02"}})
    assert_rows(response, [(3,)], backend=backend)


async def test_an_own_field_with_a_variable_defaults_to_the_composites_value(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), fields=[{"name": "scaled", "expression": "orders.amount * {k}"}],
                        query_variables={"k": 2})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        defaulted = await engine.execute({"metrics": ["sum(order_desk.scaled)"]})
        given = await engine.execute({"metrics": ["sum(order_desk.scaled)"], "variables": {"k": 3}})
    assert_rows(defaulted, [(440,)], backend=backend)
    assert_rows(given, [(660,)], backend=backend)


SCALED = {"fields": [{"name": "scaled", "expression": "orders.amount * {k}"}], "query_variables": {"k": 2}}
SCALED_STAGE = {"name": "s", "population": "order_desk", "dimensions": ["order_desk.orders.id"],
                "metrics": ["sum(order_desk.scaled)"]}


async def test_an_own_field_with_a_variable_in_a_sibling_stage(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[edited(order_desk_def(), **SCALED)]) as engine:
        defaulted = await engine.execute([SCALED_STAGE, {"population": "s", "metrics": ["sum(s.scaled_sum)"]}])
        given = await engine.execute([{**SCALED_STAGE, "variables": {"k": 3}},
                                      {"population": "s", "metrics": ["sum(s.scaled_sum)"]}])
    assert_rows(defaulted, [(440,)], backend=backend)
    assert_rows(given, [(660,)], backend=backend)


@pytest.mark.parametrize(("stored", "want"), [({}, 440), ({"k": 5}, 1100)])
async def test_an_own_field_with_a_variable_in_a_stored_dataset(backend: Backend, tmp_path: Path,
                                                                 stored: dict[str, Any], want: int) -> None:
    """A stored query-backed dataset's own variables win over the composite's default."""
    reader = {"name": "desk_rows", "data_source": SHOP_DS, "source_queries": [SCALED_STAGE], "query_variables": stored}
    async with shop_engine(backend, tmp_path, composites=[edited(order_desk_def(), **SCALED)]) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(reader))
        response = await engine.execute({"metrics": ["sum(desk_rows.scaled_sum)"]})
    assert_rows(response, [(want,)], backend=backend)


async def test_two_composites_defaulting_a_variable_differently_each_keep_their_own_default(backend: Backend,
                                                                                            tmp_path: Path) -> None:
    """Spec scenario: Two composites default one variable differently."""
    def tagged(name: str, tag: str) -> dict[str, Any]:
        return {**edited(customer_def(), fields=[{"name": "tagged", "expression": "profiles.plan || '{k}'"}],
                         query_variables={"k": tag}), "name": name}
    orders = plain_definitions()["orders"]
    orders["relationships"] = [*orders["relationships"], *(
        {"to": to, "from_columns": [column], "to_columns": ["id"], "cardinality": "many_to_one"}
        for to, column in (("payee", "customer_id"), ("payer", "payer_id")))]
    datasets = [d for d in plain_datasets() if d.name != "orders"] + [SlayerDataset.model_validate(orders)]
    query = {"population": "orders", "dimensions": ["orders.id", "orders.payee.tagged", "orders.payer.tagged"],
             "filters": ["orders.id = 10"]}
    async with shop_engine(backend, tmp_path, composites=[tagged("payee", "-a"), tagged("payer", "-b")],
                           datasets=datasets) as engine:
        defaulted = await engine.execute(query)
        given = await engine.execute({**query, "variables": {"k": "-z"}})
    assert_rows(defaulted, [(10, "pro-a", "free-b")], backend=backend)
    assert_rows(given, [(10, "pro-z", "free-z")], backend=backend)


@pytest.mark.parametrize("door", ["engine", "storage"])
async def test_an_own_field_with_a_variable_and_no_default_saves_and_fails_only_where_read(
        backend: Backend, tmp_path: Path, door: str) -> None:
    """Spec scenario: No default."""
    definition = edited(order_desk_def(), fields=[{"name": "scaled", "expression": "orders.amount * {k}"}])
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        save = engine.save_dataset if door == "engine" else engine.storage.save_dataset
        await save(composite(definition))
        assert await engine.storage.get_dataset("order_desk", data_source=SHOP_DS) is not None
        with pytest.raises(ValueError, match="Undefined variable 'k'"):
            await engine.execute({"metrics": ["sum(order_desk.scaled)"]})
        counted = await engine.execute({"metrics": ["count(order_desk.*)"]})
    assert_rows(counted, [(3,)], backend=backend)


async def test_an_own_metric_with_a_variable_defaults_to_the_composites_value(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), metrics=[{"name": "total_k", "expression": "sum(orders.amount) * {k}"}],
                        query_variables={"k": 2})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        defaulted = await engine.execute({"metrics": ["order_desk.total_k"]})
        given = await engine.execute({"metrics": ["order_desk.total_k"], "variables": {"k": 1}})
    assert_rows(defaulted, [(440,)], backend=backend)
    assert_rows(given, [(220,)], backend=backend)


async def test_an_own_metric_with_an_undefined_variable_fails_naming_it(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), metrics=[{"name": "total_k", "expression": "sum(orders.amount) * {k}"}])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        with pytest.raises(ValueError, match="Undefined variable 'k'"):
            await engine.execute({"metrics": ["order_desk.total_k"], "variables": {"other": 1}})


@pytest.mark.parametrize("part", ["fields", "metrics"])
async def test_a_dialect_definition_is_refused_naming_it(backend: Backend, tmp_path: Path, part: str) -> None:
    native = "upper(plan)" if part == "fields" else "count(*)"
    portable = "profiles.plan" if part == "fields" else "count(profiles.*)"
    entry = {"name": "loud_plan", "expression": {
        "sql": portable, "nonportable_dialects": [{"dialect": backend.upper(), "expression": native}]}}
    definition = customer_def()
    definition[part] = [*definition.get(part, []), entry]
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        dataset = composite(definition)
        with pytest.raises(Exception) as raised:  # noqa: B017 — the typed refusal is found below
            await engine.storage.save_dataset(dataset)
        assert await engine.storage.get_dataset("customer", data_source=SHOP_DS) is None
    _names(_reasons(raise_inside(raised.value, INVALID_ERROR)), "loud_plan")


# --------------------------------------------------------------------------- #
# A composite's keys come from its rows
# --------------------------------------------------------------------------- #
async def test_a_base_composites_declared_key_saves(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), fields=[{"name": "id", "expression": "orders.id"}], primary_key=["id"])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        reply = await _inspected(engine, "order_desk")
    assert reply["primary_key"] == ["id"]
    assert "id" in _field_names(reply)


async def test_a_key_the_rows_do_not_determine_is_refused_naming_it(backend: Backend, tmp_path: Path) -> None:
    definition = edited(sales_def(), primary_key=["date"])
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        dataset = composite(definition)
        with pytest.raises(Exception) as raised:  # noqa: B017 — the typed refusal is found below
            await engine.storage.save_dataset(dataset)
        assert await engine.storage.get_dataset("sales", data_source=SHOP_DS) is None
    _names(_reasons(raise_inside(raised.value, INVALID_ERROR)), "date")


# --------------------------------------------------------------------------- #
# A field that reads only a composite's rows is a column of them
# --------------------------------------------------------------------------- #
def _keyed_on(definition: dict[str, Any], *fields: tuple[str, str], to: str, name: str | None = None) -> dict[str, Any]:
    """``definition`` declaring ``fields`` and a relationship to ``to`` from the last of them."""
    relationship = {"to": to, "from_columns": [fields[-1][0]], "to_columns": ["id"], "cardinality": "many_to_one"}
    if name is not None:
        relationship["name"] = name
    return edited(definition, relationships=[relationship],
                  fields=[*definition.get("fields", []), *({"name": n, "expression": e} for n, e in fields)])


_PAID_BY = {
    "a_base_field": [("payer", "orders.payer_id")],
    "an_expression_over_a_base_field": [("payer_key", "orders.payer_id + 0")],
    "a_field_over_another_column_of_the_rows": [("payer", "orders.payer_id"), ("payer_again", "payer")],
}


@pytest.mark.parametrize("case", ["a_base_field", "an_expression_over_a_base_field"])
async def test_a_relationship_keyed_on_a_field_over_the_base_saves_and_reads(backend: Backend, tmp_path: Path,
                                                                             case: str) -> None:
    """Spec scenarios: A base field; An expression over a base field."""
    definition = _keyed_on(order_desk_def(), *_PAID_BY[case], to="customers", name="paid_by")
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "order_desk", "dimensions": ["order_desk.paid_by.name"],
                                         "metrics": ["sum(order_desk.orders.amount)"]})
    assert_rows(response, [("Ann", 50), ("Bob", 170)], backend=backend, ordered=False)


async def test_a_relationship_keyed_on_an_expression_over_a_key_part_saves_and_reads(backend: Backend,
                                                                                    tmp_path: Path) -> None:
    """Spec scenario: An expression over a key part."""
    definition = _keyed_on(customer_def(), ("id_copy", "id + 0"), to="regions")
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "customer", "dimensions": ["customer.regions.name"],
                                         "metrics": ["count(customer.*)"]})
    assert_rows(response, [("North", 1), ("South", 1), (None, 3)], backend=backend, ordered=False)


async def test_a_relationship_keyed_on_a_field_over_another_column_of_the_rows_saves_and_reads(
    backend: Backend, tmp_path: Path,
) -> None:
    """Spec scenario: A field over another column of the rows."""
    definition = _keyed_on(order_desk_def(), *_PAID_BY["a_field_over_another_column_of_the_rows"], to="customers",
                           name="paid_by")
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        stored = await engine.storage.get_dataset("order_desk", data_source=SHOP_DS)
        response = await engine.execute({"population": "order_desk", "dimensions": ["order_desk.paid_by.name"],
                                         "metrics": ["sum(order_desk.orders.amount)"]})
    assert stored is not None
    assert [(r.name, r.from_columns) for r in stored.relationships] == [("paid_by", ["payer_again"])]
    assert_rows(response, [("Ann", 50), ("Bob", 170)], backend=backend, ordered=False)


_CHAIN = [{"dataset": "regions", "alias": "reg", "from": "rcust", "on": {"region_id": "id"}},
          {"dataset": "customers", "alias": "rcust", "from": "rets", "on": {"customer_id": "id"}},
          {"dataset": "returns", "alias": "rets", "from": "custs", "on": {"id": "customer_id"},
           "cardinality": "one_to_many"},
          {"dataset": "customers", "alias": "custs", "on": {"customer_id": "id"}}]


@pytest.mark.parametrize("order", ["children_first", "parents_first"])
def test_to_many_is_inherited_whatever_the_member_order(order: str) -> None:
    members = _CHAIN if order == "children_first" else list(reversed(_CHAIN))
    desk = composite({"name": "desk", "data_source": SHOP_DS, "composite": {"base": "orders", "members": members},
                      "fields": [{"name": "rname", "expression": "reg.name"}]})
    peers = {d.name: d for d in plain_datasets()}
    resolution = composite_core.resolve(desk, peers={**peers, "desk": desk})
    assert {m.alias: m.to_one for m in resolution.members}["reg"] is False
    assert any("rname" in p for p in resolution.problems), resolution.problems


def test_nested_composites_resolve_each_member_once(monkeypatch: pytest.MonkeyPatch) -> None:
    peers: dict[str, SlayerDataset] = {d.name: d for d in plain_datasets()}
    inner = "profiles"
    for depth in range(1, 5):
        peers[f"k{depth}"] = composite({"name": f"k{depth}", "data_source": SHOP_DS,
                                        "composite": {"key": ["id"], "members": [{"dataset": inner, "on": {"id": "id"}}]}})
        inner = f"k{depth}"
    runs: list[str] = []
    run = composite_core._Resolver.run

    def counted(self: Any) -> Any:
        runs.append(self.dataset.name)
        return run(self)
    monkeypatch.setattr(composite_core._Resolver, "run", counted)
    assert not composite_core.resolve(peers["k4"], peers=peers).problems
    assert sorted(runs) == ["k1", "k2", "k3", "k4"], runs


def test_a_composites_stages_read_its_members_not_its_shared_targets() -> None:
    sales = composite(sales_def())
    datasets = [*plain_datasets(), sales]
    stages = {n for _, n in stages_read_by(sales, datasets=datasets)}
    reads = {n for _, n in datasets_read_by(sales, datasets=datasets)}
    assert (stages, reads - stages) == ({"orders", "returns", "events"}, {"customers"})


def test_a_composite_is_placed_after_its_own_datasources_member() -> None:
    def orders(data_source: str) -> SlayerDataset:
        return SlayerDataset(name="orders", source="orders", data_source=data_source)

    desk = composite({"name": "desk", "data_source": "a", "composite": {"base": "orders", "members": []}})
    placed = [(d.data_source, d.name) for d in composite_core.members_first([desk, orders("b"), orders("a")])]
    assert placed.index(("a", "orders")) < placed.index(("a", "desk")), placed


_GROUPINGS = {
    "one_column_in_another_case": (["orders.CUSTOMER_ID"], ["customer_id"]),
    "several_columns_one_unaliased": ([{"field": "orders.customer_id", "alias": "customer_id"}, "orders.payer_id + 0"],
                                      ["customer_id", "payer_id_0"]),
}


@pytest.mark.parametrize("case", sorted(_GROUPINGS))
async def test_a_grouped_datasets_grain_is_its_derived_key(backend: Backend, tmp_path: Path, case: str) -> None:
    dimensions, grain = _GROUPINGS[case]
    grouped = SlayerDataset.model_validate({"name": "g", "data_source": SHOP_DS, "source_queries": [{
        "population": "orders", "dimensions": dimensions,
        "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}]})
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(grouped)
        saved = await engine.storage.get_dataset("g", data_source=SHOP_DS)
    assert saved is not None
    assert composite_core.grain_key(saved) == grain
    assert composite_core.row_key(saved) == grain


def test_a_keyed_copys_added_stage_takes_no_stage_name_of_its_member() -> None:
    peers = {d.name: d for d in plain_datasets()}
    copy = composite_core.copy_name(composite="k", alias="m", taken=peers)
    member = SlayerDataset.model_validate({"name": "m", "data_source": SHOP_DS, "fields": [
        {"name": "customer_id", "datatype": "Integer"}], "source_queries": [
        {"name": f"{copy}__keyed", "population": "orders", "dimensions": ["orders.customer_id"]},
        {"population": f"{copy}__keyed", "dimensions": [f"{copy}__keyed.customer_id"]}]})
    keyed = composite({"name": "k", "data_source": SHOP_DS,
                       "composite": {"key": ["id"], "members": [{"dataset": "m", "on": {"id": "customer_id + 0"}}]}})
    peers |= {"m": member, "k": keyed}
    resolution = composite_core.resolve(keyed, peers=peers)
    assert resolution.problems == []
    read = next(d for d in reduced(resolution, peers=peers) if d.name == copy)
    names = [q.name for q in read.source_queries or []]
    assert len(names) == len(set(names)), names


def _twin_alias_desk() -> tuple[SlayerDataset, dict[str, SlayerDataset]]:
    """A composite with members ``x`` and ``x_1``, beside a stored dataset named as ``x``'s first copy name."""
    desk = composite({"name": "desk", "data_source": SHOP_DS, "composite": {"base": "customers", "members": [
        {"dataset": "regions", "alias": alias, "on": {"region_id": "id"}} for alias in ("x", "x_1")]}})
    peers = {d.name: d for d in plain_datasets()}
    namesake = composite_core.copy_name(composite="desk", alias="x", taken=())
    peers[namesake] = peers["regions"].model_copy(update={"name": namesake, "relationships": []})
    peers["desk"] = desk
    return desk, peers


def test_twin_aliased_members_read_through_their_own_copies() -> None:
    desk, peers = _twin_alias_desk()
    read = reduced(composite_core.resolve(desk, peers=peers), peers=peers)
    edges = {r.name: r.to for r in read[0].relationships if r.name in ("x", "x_1")}
    assert len(set(edges.values())) == 2, edges
    assert not set(edges.values()) & set(peers), edges


def test_twin_aliased_members_reach_their_own_boundaries() -> None:
    _, peers = _twin_alias_desk()
    routed = composite_core.as_routed_tables(list(peers.values()))
    desk = next(d for d in routed if d.name == "desk")
    edges = {r.name: r.to for r in desk.relationships if r.name in ("x", "x_1")}
    assert len(set(edges.values())) == 2, edges
    assert len({d.name for d in routed}) == len(routed)


def test_a_table_and_a_composite_over_one_have_no_nullable_key() -> None:
    peers = {d.name: d for d in plain_datasets()}
    people = composite(people_def())
    peers["people"] = people
    assert composite_core.nullable_key(peers["orders"], peers=peers) == set()
    assert composite_core.nullable_key(people, peers=peers) == set()


def test_a_dataset_whose_last_stage_does_not_group_has_no_grain() -> None:
    orders = next(d for d in plain_datasets() if d.name == "orders")
    totals = SlayerDataset.model_validate({"name": "t", "data_source": SHOP_DS, "primary_key": [],
                                           "source_queries": [{"population": "orders",
                                                               "metrics": ["sum(orders.amount)"]}]})
    assert composite_core.grain_key(orders) == []
    assert composite_core.grain_key(totals) == []


async def test_a_member_copy_carries_the_copy_marker_and_a_stored_namesake_does_not(backend: Backend,
                                                                                    tmp_path: Path) -> None:
    namesake = SlayerDataset.model_validate(copy_namesake())
    async with shop_engine(backend, tmp_path, composites=[order_desk_def()],
                           datasets=[*plain_datasets(), namesake]) as engine:
        stored = set(await engine.storage.list_datasets(SHOP_DS))
        view = CompositeReadView(engine.storage)
        loaded, _ = await view.load_datasets(data_source=SHOP_DS)
        found = await view.get_dataset(COPY_NAMESAKE, data_source=SHOP_DS)
    copies = [d for d in loaded if d.name not in stored]
    assert copies, sorted(d.name for d in loaded)
    assert all(composite_core.is_copy(d) for d in copies)
    assert not any(composite_core.is_copy(d) for d in loaded if d.name in stored)
    assert found is not None
    assert (found.source, composite_core.is_copy(found)) == ("customers", False)
    assert all(set(d.model_dump()) <= set(SlayerDataset.model_fields) for d in copies)


def test_a_member_resolved_under_another_stack_is_not_reused() -> None:
    def keyed(name: str, *members: str, **extra: Any) -> SlayerDataset:
        return composite({"name": name, "data_source": SHOP_DS, **extra, "composite": {
            "key": ["id"], "members": [{"dataset": m, "on": {"id": "id"}} for m in members]}})

    to_d = {"to": "d", "from_columns": ["id"], "to_columns": ["id"], "cardinality": "one_to_one"}
    peers = {d.name: d for d in [*plain_datasets(), keyed("c", "profiles", relationships=[to_d]), keyed("d", "c")]}
    peers["a"] = keyed("a", "c", "d")
    assert composite_core.resolve(peers["a"], peers=peers).problems == []
