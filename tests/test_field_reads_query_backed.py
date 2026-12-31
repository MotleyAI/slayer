"""Spec: queries/query-backed-inline › A field definition reading a query-backed dataset is a read of it."""

from __future__ import annotations

import copy
import re
from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import QueryBackedCycleError, UnknownReferenceError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import (
    Backend, asc, customers_to_qb, declared, plain_definitions, qb_def, save_all, shop_engine, shop_fixtures,
)
from tests._deprecated_input_helpers import errors_in
from tests._slayer_sql_fixtures import assert_rows

backend, _shop = shop_fixtures()

SPENT = declared("spent", "qb.amount_sum", datatype="Decimal")
SPENT_TWICE = declared("spent_twice", "customers.spent * 2", datatype="Decimal")
SPENT_ROWS = [(1, 150), (2, 70), (3, None)]
QB_DEFINED = re.compile(r'\bqb"?\s+AS\s*\(', re.IGNORECASE)


def _per_customer(*fields: str) -> dict[str, Any]:
    return {"population": "customers", "dimensions": ["customers.id", *fields], "order": asc("customers.id")}


NAMES = {"population": "customers", "dimensions": ["customers.name"], "order": asc("customers.name")}
NAME_ROWS = [("Ann",), ("Bob",), ("Cy",)]


def _orders(*fields: dict[str, Any], without: str | None = None) -> dict[str, Any]:
    """The shop's ``orders`` declaring ``fields``; ``without`` drops a field and the metrics."""
    out = plain_definitions()["orders"]
    out["fields"] = [*(f for f in out["fields"] if f["name"] != without), *fields]
    return {**out, "metrics": []} if without else out


async def _store(engine: SlayerQueryEngine, definition: dict[str, Any]) -> None:
    """``definition`` written to the store as it is, unchecked."""
    await engine.storage.save_dataset(SlayerDataset.model_validate(copy.deepcopy(definition)), _validate=False)


async def test_a_table_field_reads_a_query_backed_dataset(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A table field reads a query-backed dataset."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT))
        response = await engine.execute(_per_customer("customers.spent"))
    assert_rows(response, SPENT_ROWS, backend=backend)


async def test_a_query_not_reading_the_field_holds_nothing_of_the_dataset(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Not read, not spliced."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT))
        response = await engine.execute(NAMES)
    assert_rows(response, NAME_ROWS, backend=backend)
    assert response.sql is not None
    assert not re.search(r"\bqb\b", response.sql, re.IGNORECASE), response.sql


async def test_a_second_definition_on_the_dataset_reads_the_field(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Through a second definition (the same dataset)."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT, SPENT_TWICE))
        response = await engine.execute(_per_customer("customers.spent_twice"))
    assert_rows(response, [(1, 300), (2, 140), (3, None)], backend=backend)


async def test_a_definition_across_a_relationship_reads_the_field(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Through a second definition (another dataset)."""
    orders = _orders(declared("buyer_spent", "customers.spent", datatype="Decimal"))
    query = {"population": "orders", "dimensions": ["orders.id", "orders.buyer_spent"], "order": asc("orders.id")}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT, SPENT_TWICE), orders)
        response = await engine.execute(query)
    assert_rows(response, [(10, 150), (11, 150), (12, 70), (13, None)], backend=backend)


async def test_the_field_and_the_query_read_one_definition_of_the_dataset(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Read by the field and by the query."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT))
        response = await engine.execute(_per_customer("customers.spent", "qb.amount_sum"))
    assert_rows(response, [(1, 150, 150), (2, 70, 70), (3, None, None)], backend=backend)
    assert response.sql is not None
    assert len(QB_DEFINED.findall(response.sql)) == 1, response.sql


async def test_a_stored_dataset_loads_and_reads_the_field(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A stored dataset."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def())
        await _store(engine, customers_to_qb(SPENT))
        loaded = await engine.storage.get_dataset("customers")
        response = await engine.execute(_per_customer("customers.spent"))
    assert loaded is not None
    assert [f.expression for f in loaded.fields if f.name == "spent"] == ["qb.amount_sum"]
    assert_rows(response, SPENT_ROWS, backend=backend)


async def test_a_target_that_cannot_be_planned_fails_only_its_readers(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A target that cannot be planned."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT))
        await _store(engine, _orders(without="amount"))
        with pytest.raises(UnknownReferenceError, match=r"orders\.amount") as direct:
            await engine.execute({"population": "qb", "dimensions": ["qb.customer_id", "qb.amount_sum"]})
        unread = await engine.execute(NAMES)
        through = _per_customer("customers.spent")
        with pytest.raises(type(direct.value), match=r"orders\.amount") as through_field:
            await engine.execute(through)
    assert_rows(unread, NAME_ROWS, backend=backend)
    assert "not in source bundle" not in str(through_field.value)


async def test_a_cycle_through_a_definition_is_refused_naming_the_dataset(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A cycle through a definition."""
    reading_back = qb_def()
    reading_back["source_queries"] = [{"population": "customers", "dimensions": [
        {"field": "customers.id", "alias": "customer_id"}, {"field": "customers.spent", "alias": "amount_sum"}]}]
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def(), customers_to_qb(SPENT))
        with pytest.raises(Exception) as refused:  # noqa: PT011 — asserted typed below
            await save_all(engine, reading_back)
        stored = await engine.storage.get_dataset("qb")
    cycles = [e for e in errors_in(refused.value) if isinstance(e, QueryBackedCycleError)]
    assert cycles, repr(refused.value)
    assert "qb" in cycles[0].path
    assert stored is not None
    assert stored.source_queries == SlayerDataset.model_validate(qb_def()).source_queries
