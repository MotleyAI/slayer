"""Spec: models/composite-datasets › A composite is hidden with anything it reads."""

from __future__ import annotations

import re
import warnings
from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import DatasetNotFoundError
from slayer.core.policy import JoinFilterRuleset, SessionPolicy
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.dataset_render import load_visible_datasets
from slayer.inspect.service import InspectService
from tests._composite_shop import (
    SHOP_DS, TABLES, Backend, customer_def, edited, order_desk_def, plain_datasets, plain_definitions, sales_def,
    shop_engine, shop_fixtures,
)
from tests._dataset_access_fixtures import mcp_text
from tests._dev2277_fixtures import scoped
from tests._slayer_sql_fixtures import assert_rows

backend, shop = shop_fixtures()

OPS = "ops"
#: Every table but ``orders``, passed through unfiltered by the orders-only policy.
NOT_ORDERS = tuple(t.name for t in TABLES if t.name != "orders")


def _names(text: str, name: str) -> bool:
    return re.search(rf"\b{re.escape(name)}\b", text) is not None


def _tagged(name: str, *tags: str) -> dict[str, Any]:
    return {**plain_definitions()[name], "access_tags": list(tags)}


def _nested_sales() -> dict[str, Any]:
    """``sales`` with its ``customer`` shared relationship targeting the composite ``customer``."""
    out = edited(sales_def())
    out["composite"]["shared"] = [{"name": "date", "time": True}, {"name": "customer", "to": "customer"}]
    return out


async def _listed(engine: SlayerQueryEngine) -> set[str]:
    return set(await engine.storage.list_datasets(SHOP_DS))


async def _listings(engine: SlayerQueryEngine) -> list[str]:
    """Every listing a caller reads: names, loaded datasets, the inspect collection and ``datasets_summary``."""
    loaded, _ = await engine.storage.load_datasets(data_source=SHOP_DS)
    collection = await InspectService(storage=engine.storage, engine=engine).inspect(
        reference=None, entity_type="dataset")
    summary = await mcp_text(engine.storage, "datasets_summary", datasource_name=SHOP_DS)
    return [" ".join(sorted(await _listed(engine))), " ".join(sorted(d.name for d in loaded)), collection, summary]


async def _refusal(engine: SlayerQueryEngine, name: str) -> Exception:
    with pytest.raises(Exception) as info:  # noqa: PT011 — compared with an unknown dataset's refusal
        await engine.execute({"population": name, "metrics": [f"count({name}.*)"]})
    return info.value


# --------------------------------------------------------------------------- #
# A composite reading a hidden dataset reads as deleted
# --------------------------------------------------------------------------- #
async def test_a_hidden_member_hides_the_composite(backend: Backend, tmp_path: Path) -> None:
    datasets = plain_datasets(delivery=_tagged("delivery", OPS))
    async with shop_engine(backend, tmp_path, composites=[customer_def(), order_desk_def()],
                           datasets=datasets) as engine:
        async with scoped(engine, tags=frozenset({OPS})) as insider:
            assert {"customer", "order_desk"} <= await _listed(insider)
        async with scoped(engine) as caller:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                listed = await _listed(caller)
                listings = await _listings(caller)
                hidden = await _refusal(caller, "customer")
                unknown = await _refusal(caller, "ghost")
                sql = (await caller.execute({"population": "order_desk", "metrics": ["count(order_desk.*)"]},
                                            dry_run=True)).sql
            assert "customer" not in listed
            assert "order_desk" in listed
            assert await caller.storage.get_dataset("customer", data_source=SHOP_DS) is None
            assert type(hidden) is type(unknown)
            assert isinstance(hidden, DatasetNotFoundError)
            assert _names(str(hidden), "customer")
            for text in [*listings, str(hidden), sql or "", *(str(w.message) for w in caught)]:
                assert not _names(text, "delivery"), text
            for text in listings:
                assert not _names(text, "customer"), text


async def test_a_hidden_member_of_a_nested_composite_hides_the_outer_one(backend: Backend, tmp_path: Path) -> None:
    datasets = plain_datasets(delivery=_tagged("delivery", OPS))
    async with shop_engine(backend, tmp_path, composites=[customer_def(), _nested_sales(), order_desk_def()],
                           datasets=datasets) as engine:
        async with scoped(engine, tags=frozenset({OPS})) as insider:
            assert {"customer", "sales", "order_desk"} <= await _listed(insider)
        async with scoped(engine) as caller:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                listed = await _listed(caller)
                listings = await _listings(caller)
                hidden = await _refusal(caller, "sales")
            assert "sales" not in listed
            assert "customer" not in listed
            assert "order_desk" in listed
            assert isinstance(hidden, DatasetNotFoundError)
            for text in [*listings, str(hidden), *(str(w.message) for w in caught)]:
                assert not _names(text, "delivery"), text
                assert not _names(text, "customer"), text
            for text in listings:
                assert not _names(text, "sales"), text


# --------------------------------------------------------------------------- #
# The composite's own access_tags and hidden
# --------------------------------------------------------------------------- #
async def test_a_composite_s_own_access_tags_hide_it(backend: Backend, tmp_path: Path) -> None:
    tagged = {**customer_def(), "access_tags": [OPS]}
    async with shop_engine(backend, tmp_path, composites=[tagged]) as engine:
        async with scoped(engine, tags=frozenset({OPS})) as insider:
            assert "customer" in await _listed(insider)
            assert_rows(await insider.execute({"population": "customer", "metrics": ["count(customer.*)"]}),
                        [(5,)], backend=backend)
        async with scoped(engine) as caller:
            assert "customer" not in await _listed(caller)
            assert isinstance(await _refusal(caller, "customer"), DatasetNotFoundError)


async def test_a_hidden_composite_is_left_out_of_listings_and_still_reads(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[{**customer_def(), "hidden": True}]) as engine:
        visible = {d.name for d in await load_visible_datasets(engine.storage, SHOP_DS)}
        assert "customer" not in visible
        assert "profiles" in visible
        assert not _names(await mcp_text(engine.storage, "datasets_summary", datasource_name=SHOP_DS), "customer")
        assert_rows(await engine.execute({"population": "customer", "metrics": ["count(customer.*)"]}), [(5,)],
                    backend=backend)


# --------------------------------------------------------------------------- #
# Members' filters and the session's row policies apply through a composite
# --------------------------------------------------------------------------- #
async def test_a_row_policy_on_a_member_applies_through_the_composite(backend: Backend, tmp_path: Path) -> None:
    policy = SessionPolicy(ruleset=JoinFilterRuleset(table="orders", column="customer_id", value=1,
                                                     whitelist=NOT_ORDERS))
    async with shop_engine(backend, tmp_path, composites=[sales_def()], policy=policy) as engine:
        response = await engine.execute({"population": "sales", "metrics": ["count(sales.orders.*)"]})
    assert_rows(response, [(2,)], backend=backend)


async def test_a_member_s_dataset_filter_applies_through_the_composite(backend: Backend, tmp_path: Path) -> None:
    datasets = plain_datasets(orders={**plain_definitions()["orders"], "filters": ["amount > 60"]})
    async with shop_engine(backend, tmp_path, composites=[sales_def()], datasets=datasets) as engine:
        response = await engine.execute({"population": "sales", "metrics": ["count(sales.orders.*)"]})
    assert_rows(response, [(2,)], backend=backend)
