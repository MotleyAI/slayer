"""Save-time checks of relationship conditions and range keys, and their query-time backstop (spec:
models/relationship-conditions › A condition is checked when its dataset is saved, › A condition reads fields of its
two datasets, › A relationship may carry a condition; models/range-keys › A dataset declares range keys, › An end defined
as the next start makes an as-of key, › An interval hop is provably to-one)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField
from tests._conditioned_fixtures import (
    REVENUE,
    TIER_AT_SALE,
    emp_dataset,
    engine,
    interval_test,
    q,
    range_key,
    rel,
    tier_changes_dataset,
    tier_history_dataset,
)
from tests._conditioned_surface_fixtures import (
    orders_tier_at_sale,
    orders_with,
    refusal,
    refusal_text,
    storage,
    string_field,
    tier_history_plain,
)
from tests._dataset_access_fixtures import mcp_text

#: A String instant compared with ``tier_history``'s Date range.
ORDER_CODE = DatasetField(name="order_code", datatype=DataType.STRING, expression="'2024-06-01'")
DIALECT_ENTRY = {"sql": TIER_AT_SALE, "nonportable_dialects": [{"dialect": "POSTGRES", "expression": "{}"}]}


def postgres_entry(expression: str) -> dict[str, Any]:
    return {**DIALECT_ENTRY, "nonportable_dialects": [{"dialect": "POSTGRES", "expression": expression}]}


async def refused_orders(tmp_path: Path, build: Any, *, target: Any = tier_history_plain) -> str:
    """The refusal of saving ``build()`` after ``target()`` is saved."""
    store = storage(tmp_path)
    await store.save_dataset(target())

    async def save() -> None:
        await store.save_dataset(build())
    return await refusal(save)


# --------------------------------------------------------------------------- #
# A condition is checked when its dataset is saved
# --------------------------------------------------------------------------- #
async def test_an_unknown_target_field_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale(
        "order_date >= tier_at_sale.valid_until"))
    assert "tier_at_sale" in text, text
    assert "valid_until" in text, text


async def test_an_unknown_source_field_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale("ordered_on >= tier_at_sale.valid_from"))
    assert "tier_at_sale" in text, text
    assert "ordered_on" in text, text


async def test_a_non_boolean_condition_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale("order_date"))
    assert "tier_at_sale" in text, text
    assert "boolean" in text.lower(), text


async def test_an_unparseable_condition_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale("order_date >="))
    assert "tier_at_sale" in text, text


@pytest.mark.parametrize("where", ["field", "filter"])
async def test_as_of_outside_a_condition_is_refused(tmp_path: Path, where: str) -> None:
    extra: dict[str, Any] = (
        {"fields": [DatasetField(name="seen_at", datatype=DataType.DATE, expression="as_of()")]} if where == "field"
        else {"filters": ["order_date >= as_of()"]})
    text = await refused_orders(tmp_path, lambda: orders_with(**extra))
    assert "as_of" in text, text


def test_neither_pairs_nor_condition_is_refused_naming_the_relationship() -> None:
    with pytest.raises(ValueError) as raised:
        rel("tier_history", name="tier_at_sale")
    assert "tier_at_sale" in refusal_text(raised.value)


async def test_an_empty_condition_object_is_refused_naming_the_relationship(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale({}))
    assert "tier_at_sale" in text, text


# --------------------------------------------------------------------------- #
# A condition reads fields of its two datasets
# --------------------------------------------------------------------------- #
async def test_an_aggregate_in_a_condition_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale("sum(amount) > 100"))
    assert "tier_at_sale" in text, text
    assert "sum" in text.lower(), text


async def test_a_window_function_in_a_condition_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale(
        "row_number() over (order by order_date) = 1"))
    assert "tier_at_sale" in text, text
    assert "row_number" in text.lower(), text


async def test_a_path_beyond_the_target_is_refused(tmp_path: Path) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale("tier_at_sale.holder.name = 'Ann'"),
                                target=lambda: tier_history_dataset(with_range_key=False))
    assert "tier_at_sale.holder.name" in text, text


async def test_an_unnamed_self_relationship_with_a_condition_is_refused(tmp_path: Path) -> None:
    store = storage(tmp_path)

    async def save() -> None:
        await store.save_dataset(emp_dataset(relationships=[
            rel("emp", pairs=[("empno", "empno")], condition="sal > 0")]))
    text = await refusal(save)
    assert "emp" in text, text
    assert "relationship" in text.lower(), text
    assert "name" in text.lower(), text


@pytest.mark.parametrize("expression", ["SUM(amount) > 0", "order_date IN (SELECT valid_from FROM tier_history)"],
                         ids=["aggregate", "subquery"])
async def test_a_dialect_entry_with_an_aggregate_or_subquery_is_refused(tmp_path: Path, expression: str) -> None:
    text = await refused_orders(tmp_path, lambda: orders_tier_at_sale(postgres_entry(expression)))
    assert "tier_at_sale" in text, text
    assert "POSTGRES" in text.upper(), text


async def test_a_dialect_entry_is_not_checked_for_being_boolean(tmp_path: Path) -> None:
    store = storage(tmp_path)
    await store.save_dataset(tier_history_plain())
    await store.save_dataset(orders_tier_at_sale(postgres_entry("1")))
    saved = await store.get_dataset("orders", data_source="test")
    assert saved is not None


async def test_a_valid_condition_saves(tmp_path: Path) -> None:
    store = storage(tmp_path)
    await store.save_dataset(tier_history_plain())
    await store.save_dataset(orders_tier_at_sale())
    saved = await store.get_dataset("orders", data_source="test")
    assert saved is not None
    [relationship] = saved.relationships
    assert getattr(relationship, "condition", None) == TIER_AT_SALE


async def test_the_target_side_is_not_checked_while_the_target_is_absent(tmp_path: Path) -> None:
    store = storage(tmp_path)
    await store.save_dataset(orders_tier_at_sale("order_date >= tier_at_sale.valid_until"))
    assert await store.get_dataset("orders", data_source="test") is not None


# --------------------------------------------------------------------------- #
# Range-key refusals
# --------------------------------------------------------------------------- #
async def _refused_range_key(tmp_path: Path, build: Any) -> str:
    store = storage(tmp_path)

    async def save() -> None:
        await store.save_dataset(build())
    return await refusal(save)


async def test_a_range_key_naming_an_undeclared_field_is_refused(tmp_path: Path) -> None:
    text = await _refused_range_key(tmp_path, lambda: tier_history_dataset(
        range_keys=[range_key(["customer_id"], end="valid_until")], relationships=[]))
    assert "valid_until" in text, text


async def test_a_range_key_with_one_field_for_both_bounds_is_refused(tmp_path: Path) -> None:
    text = await _refused_range_key(tmp_path, lambda: tier_history_dataset(
        range_keys=[range_key(["customer_id"], end="valid_from")], relationships=[]))
    assert "valid_from" in text, text


async def test_mismatched_bound_types_are_refused_naming_both(tmp_path: Path) -> None:
    fields = [DatasetField(name="customer_id", datatype=DataType.INTEGER), string_field("tier"),
              DatasetField(name="valid_from", datatype=DataType.DATE), string_field("valid_to")]
    text = await _refused_range_key(tmp_path, lambda: tier_history_dataset(fields=fields, relationships=[]))
    assert all(s in text for s in ("valid_from", "valid_to", "Date", "String")), text


async def test_a_non_orderable_range_key_is_refused(tmp_path: Path) -> None:
    fields = [DatasetField(name="customer_id", datatype=DataType.INTEGER), string_field("tier"),
              DatasetField(name="valid_from", datatype=DataType.OPAQUE),
              DatasetField(name="valid_to", datatype=DataType.OPAQUE)]
    text = await _refused_range_key(tmp_path, lambda: tier_history_dataset(fields=fields, relationships=[]))
    assert "valid_from" in text, text
    assert "Opaque" in text, text


async def test_an_inclusive_as_of_key_is_refused(tmp_path: Path) -> None:
    text = await _refused_range_key(tmp_path, lambda: tier_changes_dataset(
        range_keys=[range_key(["customer_id"], start="changed_at", end_inclusive=True)]))
    assert "changed_at" in text, text
    assert "valid_to" in text, text


async def test_an_inclusive_ordinary_range_key_saves(tmp_path: Path) -> None:
    store = storage(tmp_path)
    await store.save_dataset(tier_history_dataset(range_keys=[range_key(["customer_id"], end_inclusive=True)],
                                                  relationships=[]))
    assert await store.get_dataset("tier_history", data_source="test") is not None


async def test_an_incomparable_instant_is_refused(tmp_path: Path) -> None:
    condition = interval_test("order_code", via="tier_at_sale")
    text = await refused_orders(
        tmp_path, lambda: orders_with(rel("tier_history", pairs=[("customer_id", "customer_id")], condition=condition,
                                          name="tier_at_sale"), fields=[ORDER_CODE]),
        target=lambda: tier_history_dataset(relationships=[]))
    assert all(s in text for s in ("tier_at_sale", "order_code", "valid_from")), text


# --------------------------------------------------------------------------- #
# edit_dataset runs the same checks
# --------------------------------------------------------------------------- #
async def test_edit_dataset_refuses_an_unknown_target_field() -> None:
    datasets = [tier_history_plain(), orders_with(rel("tier_history", pairs=[("customer_id", "customer_id")],
                                                      name="tier_at_sale"))]
    async with engine("duckdb", datasets) as eng:
        reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="orders", data_source="test", relationships=[
            {"name": "tier_at_sale", "to": "tier_history", "condition": "order_date >= tier_at_sale.valid_until"}])
        saved = await eng.storage.get_dataset("orders", data_source="test")
    assert "Unknown key" not in reply, reply
    assert "valid_until" in reply, reply
    assert saved is not None
    assert getattr(saved.relationships[0], "condition", None) is None


async def test_edit_dataset_refuses_a_range_key_naming_an_undeclared_field() -> None:
    async with engine("duckdb", [tier_history_plain()]) as eng:
        reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="tier_history", data_source="test",
                               range_keys=[range_key(["customer_id"], end="valid_until")])
        saved = await eng.storage.get_dataset("tier_history", data_source="test")
    assert "valid_until" in reply, reply
    assert saved is not None
    assert not getattr(saved, "range_keys", [])


# --------------------------------------------------------------------------- #
# The query-time backstop for a dataset stored without the checks
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("condition", "named"), [
    ("order_date >= tier_at_sale.valid_until", "valid_until"),
    ("tier_at_sale.tier", "boolean"),
], ids=["unknown target field", "not boolean"])
async def test_a_stored_condition_failing_the_checks_is_refused_at_query_time(condition: str, named: str) -> None:
    async with engine("duckdb", [tier_history_plain(), orders_tier_at_sale(condition)]) as eng:
        query = q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE])
        with pytest.raises(SlayerError) as raised:
            await eng.execute(query)
    text = str(raised.value)
    assert "tier_at_sale" in text, text
    assert named in text.lower(), text


async def test_a_stored_incomparable_instant_is_refused_at_query_time() -> None:
    condition = interval_test("order_code", via="tier_at_sale")
    orders = orders_with(rel("tier_history", pairs=[("customer_id", "customer_id")], condition=condition,
                             name="tier_at_sale"), fields=[ORDER_CODE])
    async with engine("duckdb", [tier_history_dataset(relationships=[]), orders]) as eng:
        query = q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE])
        with pytest.raises(SlayerError) as raised:
            await eng.execute(query)
    assert "order_code" in str(raised.value), str(raised.value)
    assert "valid_from" in str(raised.value), str(raised.value)
