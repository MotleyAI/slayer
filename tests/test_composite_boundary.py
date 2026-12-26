"""Spec: queries/composite-datasets › A composite is a boundary; models/composite-datasets › Every dataset interface
takes and shows a composite (no suggestion, search result or listing past the boundary)."""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog
from slayer.search.service import SearchService
from tests._composite_shop import (
    BOUNDARY_ERROR, SHOP_DS, Backend, asc, customer_def, error, member, order_desk_def, plain_datasets,
    plain_definitions, sales_def, shop_engine, shop_fixtures,
)
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, result_rows, run, seal_database

backend, shop = shop_fixtures()

#: Exposes only ``aov`` from ``orders``.
ORDER_KPIS: dict[str, Any] = {
    "name": "order_kpis", "data_source": SHOP_DS,
    "composite": {"key": ["id"], "members": [{"dataset": "orders", "on": {"id": "id"}, "fields": [],
                                             "metrics": ["aov"]}]}}
#: A path through ``order_desk`` past what it reaches.
THROUGH_DESK_TO_REGIONS = re.compile(r"\border_desk(\.\w+)*\.regions\b")


def _orders_with_aov() -> dict[str, Any]:
    definition = plain_definitions()["orders"]
    definition["metrics"] = [*definition["metrics"], {"name": "aov", "expression": "revenue / count(*)"}]
    return definition


def _customers_with_region_name() -> dict[str, Any]:
    definition = plain_definitions()["customers"]
    definition["fields"] = [*definition["fields"], {"name": "region_name", "expression": "regions.name"}]
    return definition


def _desk_without_regions() -> dict[str, Any]:
    definition = order_desk_def()
    definition["composite"]["members"] = [m for m in definition["composite"]["members"] if m["dataset"] != "regions"]
    return definition


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="bare_desk")
async def _bare_desk(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop with ``order_desk`` saved without ``regions``, ``orders.aov``, ``customers.region_name`` and
    ``order_kpis``."""
    async with shop_engine(backend, tmp_path_factory.mktemp(f"bare_desk_{backend}"),
                           composites=[customer_def(), sales_def(), _desk_without_regions(), ORDER_KPIS],
                           datasets=plain_datasets(orders=_orders_with_aov(),
                                                   customers=_customers_with_region_name())) as engine:
        yield engine


async def _refused(engine: SlayerQueryEngine, query: dict[str, Any], *, patch: pytest.MonkeyPatch) -> str:
    """``query`` fails with the boundary error before any database is read; returns its text."""
    expected = error(BOUNDARY_ERROR)
    seal_database(patch)
    with pytest.raises(expected) as caught:
        await engine.execute(query)
    return str(caught.value)


def _lists(text: str, *names: str) -> None:
    missing = [n for n in names if not re.search(rf"\b{re.escape(n)}\b", text)]
    assert not missing, f"{missing} not listed in: {text}"


# --------------------------------------------------------------------------- #
# The four scenarios
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_stored_relationship_the_composite_does_not_declare_is_refused(
        bare_desk: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    text = await _refused(bare_desk, {"population": "order_desk", "dimensions": ["order_desk.customers.regions.name"]},
                          patch=monkeypatch)
    _lists(text, "order_desk", "regions")
    _lists(text, "id", "name", "tier", "region_id")


@MODULE_LOOP
async def test_a_field_left_out_is_refused_and_stays_queryable_on_its_member(
        backend: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    desk = order_desk_def()
    member(desk, "customers")["fields"] = ["*", "!tier"]
    async with shop_engine(backend, tmp_path, composites=[desk]) as engine:
        direct = await engine.execute({"population": "customers", "dimensions": ["customers.id", "customers.tier"],
                                       "order": asc("customers.id")})
        assert_rows(direct, [(1, "gold"), (2, "silver"), (3, "gold")], backend=backend)
        text = await _refused(engine, {"population": "order_desk", "dimensions": ["order_desk.customers.tier"]},
                              patch=monkeypatch)
    _lists(text, "order_desk", "tier")
    _lists(text, "id", "name", "region_id")


@MODULE_LOOP
async def test_a_metric_built_on_what_is_not_exposed_evaluates_as_its_member_defines_it(
        bare_desk: SlayerQueryEngine, backend: Backend) -> None:
    response = await bare_desk.execute({"population": "order_kpis", "metrics": ["order_kpis.orders.aov"]})
    assert_rows(response, [(56.25,)], backend=backend)


@MODULE_LOOP
async def test_a_derived_field_crossing_its_members_own_relationship_evaluates(
        bare_desk: SlayerQueryEngine, backend: Backend) -> None:
    response = await bare_desk.execute({"population": "order_desk", "metrics": ["sum(order_desk.orders.amount)"],
                                        "dimensions": ["order_desk.customers.region_name"]})
    assert response.columns[0].endswith("region_name"), response.columns
    assert_rows(response, [("North", 150), ("South", 70)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A path stops at a member and at a shared relationship's target
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("reference", "segment"), [("sales.orders.customers.name", "customers"),
                                                    ("sales.customer.regions.name", "regions")],
                         ids=["past-a-member", "past-a-shared-target"])
async def test_a_path_stops_at_the_boundary(shop: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch,
                                            reference: str, segment: str) -> None:
    text = await _refused(shop, {"population": "sales", "dimensions": [reference]}, patch=monkeypatch)
    _lists(text, "sales", segment)


# --------------------------------------------------------------------------- #
# No leak through suggestions, search and the catalog
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_no_suggestion_past_the_boundary(bare_desk: SlayerQueryEngine) -> None:
    recommendation = await bare_desk.recommend_population(["order_desk.customers.name", "regions.name"],
                                                          data_source=SHOP_DS)
    root = recommendation.population
    for item in recommendation.item_paths:
        full = item.path if root is None or item.path.startswith(f"{root}.") else f"{root}.{item.path}"
        assert not (root == "order_desk" and "regions" in item.path), recommendation
        assert not THROUGH_DESK_TO_REGIONS.search(full), recommendation
    for candidate in recommendation.coverage:
        if candidate.dataset_name == "order_desk":
            assert "regions.name" not in candidate.reachable_items, recommendation


@MODULE_LOOP
async def test_no_search_hit_offers_a_path_past_the_boundary(bare_desk: SlayerQueryEngine) -> None:
    response = await SearchService(storage=bare_desk.storage, engine=bare_desk).search(
        question="order_desk customers regions name", datasource=SHOP_DS, max_results=100, compact=False)
    assert any(h.id.startswith(f"{SHOP_DS}.order_desk") for h in response.results), [h.id for h in response.results]
    leaks = [h.id for h in response.results if THROUGH_DESK_TO_REGIONS.search(f"{h.id}\n{h.text}")]
    assert not leaks


@MODULE_LOOP
async def test_the_catalog_lists_a_composites_own_fields_only(bare_desk: SlayerQueryEngine) -> None:
    catalog = StorageCatalog(bare_desk.storage, engine=bare_desk)
    [model] = [m for m in await catalog.models() if "customer" in m.datasets and not m.alias]
    listed = await catalog.dataset(model=model, name="customer")
    assert sorted(listed.fields) == ["channel", "id", "plan", "zone"]
    desk = await catalog.dataset(model=model, name="order_desk")
    assert not re.search(r"\bregions\b", desk.model_dump_json()), desk


@MODULE_LOOP
async def test_describe_offers_no_path_past_the_boundary(bare_desk: SlayerQueryEngine) -> None:
    rows = result_rows(await run(bare_desk, "DESCRIBE order_desk"))
    assert not [r for r in rows if any(re.search(r"\bregions\b", str(cell)) for cell in r)], rows


@pytest.mark.parametrize("path", ["outer.customer.zone", "outer.customer.delivery.zone"])
async def test_a_path_stops_at_a_composite_member(backend: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                  path: str) -> None:
    outer = {"name": "outer", "data_source": SHOP_DS, "composite": {"base": "orders", "members": [
        {"dataset": "customer", "on": {"customer_id": "id"}, "fields": ["plan"], "metrics": []}]}}
    async with shop_engine(backend, tmp_path, composites=[customer_def(), outer]) as engine:
        exposed = await engine.execute({"population": "outer", "dimensions": ["outer.customer.plan"],
                                        "metrics": ["count(outer.*)"]})
        text = await _refused(engine, {"population": "outer", "dimensions": [path], "metrics": ["count(outer.*)"]},
                              patch=monkeypatch)
    assert result_rows(exposed), exposed.sql
    _lists(text, "outer", "plan")
