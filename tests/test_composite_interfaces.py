"""Spec: models/composite-datasets › Every dataset interface takes and shows a composite."""

from __future__ import annotations

import copy
import json
import os
import re
import warnings
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog
from slayer.facade.catalog import read_store
from slayer.search.service import SearchService
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._composite_shop import (
    INVALID_ERROR, SHOP_DS, Backend, composite, customer_def, error, member, order_desk_def, shop_engine,
    shop_fixtures, shop_provider,
)
from tests._dataset_access_fixtures import mcp_text
from tests._graphql_fixtures import gql
from tests._slayer_sql_fixtures import MODULE_LOOP

backend, shop = shop_fixtures()

OWN_FIELDS = {"id": "Integer", "plan": "String", "channel": "String", "zone": "String"}
MEMBERS = {"profiles": {"id": "id"}, "acquisition": {"id": "customer_id"}, "delivery": {"id": "customer_id"}}
ONE: Backend = "sqlite"


def dumped(dataset: SlayerDataset | None) -> dict[str, Any]:
    assert dataset is not None
    return dataset.model_dump(mode="json", exclude_none=True, by_alias=True)


def bindings(shape: dict[str, Any]) -> dict[str, Any]:
    """Each member's ``on``, by alias."""
    return {m.get("alias", m.get("dataset")): m.get("on") for m in shape["members"]}


def strings(node: Any) -> Iterator[str]:
    """Every key and string value at any depth."""
    if isinstance(node, dict):
        for key, value in node.items():
            yield str(key)
            yield from strings(value)
    elif isinstance(node, list):
        for item in node:
            yield from strings(item)
    elif isinstance(node, str):
        yield node


def unbound() -> dict[str, Any]:
    """``customer`` with member ``delivery`` binding no key part."""
    out = copy.deepcopy(customer_def())
    member(out, "delivery")["on"] = {}
    return out


def detail_text(body: dict[str, Any]) -> str:
    """A REST refusal's messages, without the echoed input."""
    detail = body.get("detail")
    if isinstance(detail, list):
        return "\n".join(str(d.get("msg", "")) for d in detail)
    return str(detail)


def store_dir(base: Path) -> Path:
    """The YAML store of ``shop_engine(..., base)``."""
    return base / "engine" / "store"


async def stored_customer(base: Path) -> dict[str, Any]:
    return dumped(await YAMLStorage(base_dir=str(store_dir(base))).get_dataset("customer", data_source=SHOP_DS))


async def inspected(engine: SlayerQueryEngine, name: str) -> dict[str, Any]:
    text = await mcp_text(engine.storage, "inspect", reference=f"{SHOP_DS}.{name}", entity_type="dataset",
                          compact=False, format="json")
    return json.loads(text)

#: A path that reaches ``regions`` through ``order_desk``.
THROUGH_DESK_TO_REGIONS = re.compile(r"\border_desk(\.\w+)*\.regions\b")

# --------------------------------------------------------------------------- #
# Taking a composite
# --------------------------------------------------------------------------- #
async def test_created_over_mcp(tmp_path: Path) -> None:
    """Spec scenario: Created over MCP."""
    definition = customer_def()
    async with shop_engine(backend=ONE, base=tmp_path, composites=[]) as engine:
        reply = await mcp_text(engine.storage, "create_dataset", name="customer", data_source=SHOP_DS,
                               composite=definition["composite"], fields=definition["fields"])
        assert not reply.startswith("Error"), reply
        stored = dumped(await engine.storage.get_dataset("customer", data_source=SHOP_DS))
        assert stored["composite"]["key"] == ["id"]
        assert bindings(stored["composite"]) == MEMBERS
        shown = await inspected(engine, "customer")
    assert shown["primary_key"] == ["id"]
    assert {f["name"] for f in shown["fields"]} >= set(OWN_FIELDS)
    assert {"profiles", "acquisition", "delivery", "customer_id"} <= set(strings(shown))


async def test_edit_dataset_takes_a_composite_change(tmp_path: Path) -> None:
    changed = copy.deepcopy(customer_def()["composite"])
    member({"composite": changed}, "profiles")["complete"] = True
    async with shop_engine(backend=ONE, base=tmp_path, composites=[customer_def()]) as engine:
        reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="customer", data_source=SHOP_DS,
                               composite=changed)
        assert '"success": true' in reply, reply
        stored = dumped(await engine.storage.get_dataset("customer", data_source=SHOP_DS))
    assert member(stored, "profiles").get("complete") is True


async def test_created_over_rest_and_the_cli(tmp_path: Path) -> None:
    """Spec scenario: Created over REST and the CLI."""
    async with shop_engine(backend=ONE, base=tmp_path / "python", composites=[]) as engine:
        await engine.save_dataset(composite(customer_def()))
        expected = dumped(await engine.storage.get_dataset("customer", data_source=SHOP_DS))
        dataset = composite(unbound())
        with pytest.raises(error(INVALID_ERROR)) as refused:
            await engine.save_dataset(dataset)
    reasons = [str(r) for r in getattr(refused.value, "reasons")]
    assert [r for r in reasons if "delivery" in r and re.search(r"\bid\b", r)], reasons

    async with shop_engine(backend=ONE, base=tmp_path / "rest", composites=[]) as engine:
        client = TestClient(create_app(storage=engine.storage))
        bad = client.post("/datasets", json=unbound())
        assert bad.status_code in (400, 422), bad.text
        assert all(r in detail_text(bad.json()) for r in reasons), bad.text
        good = client.post("/datasets", json=customer_def())
        assert good.status_code == 200, good.text
    assert await stored_customer(tmp_path / "rest") == expected

    base = tmp_path / "cli"
    async with shop_engine(backend=ONE, base=base, composites=[]):
        env = {**os.environ, "SLAYER_STORAGE": str(store_dir(base))}
        for name, definition in (("bad", unbound()), ("good", customer_def())):
            (base / f"{name}.yaml").write_text(yaml.safe_dump(definition), encoding="utf-8")
        bad_cli = run_cli_in_process(["datasets", "create", str(base / "bad.yaml")], env=env)
        assert bad_cli.returncode != 0, bad_cli.stdout
        assert all(r in bad_cli.stdout + bad_cli.stderr for r in reasons), bad_cli.stderr
        good_cli = run_cli_in_process(["datasets", "create", str(base / "good.yaml")], env=env)
        assert good_cli.returncode == 0, good_cli.stderr
    assert await stored_customer(base) == expected


async def test_the_python_client_creates_a_composite(tmp_path: Path) -> None:
    async with shop_engine(backend=ONE, base=tmp_path, composites=[]) as engine:
        created = await SlayerClient(storage=engine.storage).create_dataset(customer_def())
        assert created["status"] == "created", created
        stored = dumped(await engine.storage.get_dataset("customer", data_source=SHOP_DS))
    assert bindings(stored["composite"]) == MEMBERS


# --------------------------------------------------------------------------- #
# Showing a composite
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_inspect_shows_a_key_composite(shop: SlayerQueryEngine) -> None:
    shown = await inspected(shop, "customer")
    types = {f["name"]: f.get("datatype") for f in shown["fields"]}
    assert {name: types.get(name) for name in OWN_FIELDS} == OWN_FIELDS, types
    held = set(strings(shown))
    assert {"key", "profiles", "acquisition", "delivery", "customer_id"} <= held, shown


@MODULE_LOOP
async def test_inspect_shows_a_base_composite_with_its_joins(shop: SlayerQueryEngine) -> None:
    held = set(strings(await inspected(shop, "order_desk")))
    assert {"base", "orders", "customers", "regions", "inner", "region_id"} <= held


@MODULE_LOOP
async def test_inspect_shows_a_composite_members_metrics(shop: SlayerQueryEngine) -> None:
    held = set(strings(await inspected(shop, "sales")))
    assert {"shared", "date", "revenue", "return_amount"} <= held


async def test_inspect_shows_an_unresolved_composite_with_its_problems(tmp_path: Path) -> None:
    provider = shop_provider(backend="duckdb", base=tmp_path)
    async with shop_engine(backend="duckdb", base=tmp_path, composites=[customer_def()], provider=provider) as engine:
        provider.run(["ALTER TABLE delivery DROP COLUMN customer_id"])
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            await engine.apply_drift_deletes(await engine.validate_datasets(SHOP_DS))
        text = await mcp_text(engine.storage, "inspect", reference=f"{SHOP_DS}.customer", entity_type="dataset",
                              compact=False)
    assert re.search(r"unresolved", text, re.IGNORECASE), text
    assert "customer_id" in text, text
    assert "delivery" in text, text


@MODULE_LOOP
async def test_datasets_summary_marks_a_composite(shop: SlayerQueryEngine) -> None:
    text = await mcp_text(shop.storage, "datasets_summary", datasource_name=SHOP_DS)
    sections = {s.split("`", 1)[0]: s for s in text.split("## `")[1:]}
    assert re.search(r"composite", sections["customer"], re.IGNORECASE), sections["customer"]
    assert not re.search(r"composite", sections["profiles"], re.IGNORECASE), sections["profiles"]


@MODULE_LOOP
async def test_search_indexes_a_composites_own_and_exposed_names(shop: SlayerQueryEngine) -> None:
    service = SearchService(storage=shop.storage)
    own = await service.search(question="plan channel zone", max_results=50)
    assert f"{SHOP_DS}.customer.zone" in {h.id for h in own.results}, [h.id for h in own.results]
    exposed = await service.search(question="customer_id", max_results=50)
    ids = [h.id for h in exposed.results]
    assert [i for i in ids if i.startswith(f"{SHOP_DS}.customer.") and i.endswith(".customer_id")], ids


@MODULE_LOOP
async def test_listed_as_a_table(shop: SlayerQueryEngine) -> None:
    """Spec scenario: Listed as a table."""
    catalog = StorageCatalog(shop.storage, engine=shop)
    [model] = [m for m in await catalog.models() if "customer" in m.datasets and not m.alias]
    entry = await catalog.dataset(model=model, name="customer")
    assert set(entry.fields) == set(OWN_FIELDS)


@MODULE_LOOP
async def test_the_bi_facade_lists_a_composite_as_a_table(shop: SlayerQueryEngine) -> None:
    reading = await read_store(shop.storage, engine=shop)
    [table] = [t for s in reading.catalog.schemas for t in s.tables if t.name == "customer"]
    assert {c.name for c in table.columns if not c.measure} == set(OWN_FIELDS)


_TYPE = ("query($name: String!) { __type(name: $name) { fields { name type { name kind "
         "ofType { name kind ofType { name kind ofType { name kind } } } } } } }")


def _fields(client: TestClient, name: str) -> dict[str, str]:
    """``{field: named type}`` of GraphQL type ``name``, lists and non-nulls unwrapped."""
    out = {}
    for entry in gql(client, _TYPE, {"name": name}).json()["data"]["__type"]["fields"]:
        ref = entry["type"]
        while ref["name"] is None:
            ref = ref["ofType"]
        out[entry["name"]] = ref["name"]
    return out


async def test_graphql_lists_a_composite_with_its_own_fields(tmp_path: Path) -> None:
    async with shop_engine(backend=ONE, base=tmp_path, composites=[customer_def()]):
        with TestClient(create_app(storage=YAMLStorage(base_dir=str(store_dir(tmp_path))))) as client:
            namespace = _fields(client, _fields(client, "Query")[SHOP_DS])
            assert "customer" in namespace, namespace
            row = _fields(client, namespace["customer"])
    assert set(OWN_FIELDS) <= set(row), row
    assert "customer_id" not in row, row


@MODULE_LOOP
async def test_recommend_population_treats_a_composite_as_a_dataset(shop: SlayerQueryEngine) -> None:
    recommendation = await shop.recommend_population(["customer.plan", "customer.zone"], data_source=SHOP_DS)
    assert (recommendation.population, recommendation.reachable) == ("customer", True), recommendation
    assert {p.input_item for p in recommendation.item_paths} == {"customer.plan", "customer.zone"}


@MODULE_LOOP
async def test_recommend_population_gives_a_member_field_its_path(shop: SlayerQueryEngine) -> None:
    recommendation = await shop.recommend_population(["order_desk.customers.name"], data_source=SHOP_DS)
    assert recommendation.population == "order_desk", recommendation
    [item] = recommendation.item_paths
    assert item.path, recommendation


async def test_no_suggestion_past_the_boundary(tmp_path: Path) -> None:
    """Spec scenario: No suggestion past the boundary."""
    desk = copy.deepcopy(order_desk_def())
    desk["composite"]["members"] = [m for m in desk["composite"]["members"] if m["dataset"] != "regions"]
    async with shop_engine(backend=ONE, base=tmp_path, composites=[desk]) as engine:
        recommendation = await engine.recommend_population(["order_desk.customers.name", "regions.name"],
                                                           data_source=SHOP_DS)
    root = recommendation.population or ""
    rooted = [p.path if p.path.startswith(f"{root}.") else f"{root}.{p.path}" for p in recommendation.item_paths]
    assert not [path for path in rooted if THROUGH_DESK_TO_REGIONS.search(path)], recommendation
    assert not [c for c in recommendation.coverage
                if c.dataset_name == "order_desk" and "regions.name" in c.reachable_items], recommendation
