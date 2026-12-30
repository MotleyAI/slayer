"""Spec: queries/variables › A field's portable expression binds variables."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import SlayerError
from slayer.core.query import extract_dataset_variables
from slayer.inspect.dataset_render import dataset_skeleton_fields
from tests._composite_shop import (
    Backend, asc, declared, plain_definitions, qb_def, save_all, shop_engine, shop_fixtures,
)
from tests._slayer_sql_fixtures import assert_rows

backend, _shop = shop_fixtures()

UNDEFINED_K = "Undefined variable 'k'"
SCALED = "sum(orders.scaled)"


def _number(name: str, expression: str) -> dict[str, Any]:
    return declared(name, expression, datatype="Decimal")


def _declaring(dataset: str, *fields: dict[str, Any], **attributes: Any) -> dict[str, Any]:
    """The shop's ``dataset`` declaring ``fields``, with ``attributes`` set."""
    out = plain_definitions()[dataset]
    out["fields"] = [*out["fields"], *fields]
    return {**out, **attributes}


def _orders(**attributes: Any) -> dict[str, Any]:
    return _declaring("orders", _number("scaled", "amount * {k}"), **attributes)


async def test_a_field_takes_its_datasets_default_and_the_querys_value(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A default and an override."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, _orders(query_variables={"k": 2}))
        defaulted = await engine.execute({"metrics": [SCALED]})
        given = await engine.execute({"metrics": [SCALED], "variables": {"k": 3}})
    assert_rows(defaulted, [(450,)], backend=backend)
    assert_rows(given, [(675,)], backend=backend)


@pytest.mark.parametrize("variables", [{}, {"other": 1}], ids=["no_variables", "another_variable"])
async def test_a_field_with_no_value_saves_and_fails_only_the_query_reading_it(
    backend: Backend, tmp_path: Path, variables: dict[str, Any],
) -> None:
    """Spec scenario: No value."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, _orders())
        with pytest.raises(ValueError, match=UNDEFINED_K):
            await engine.execute({"metrics": [SCALED], "variables": variables})
        unread = await engine.execute({"metrics": ["sum(orders.amount)"], "variables": variables})
    assert_rows(unread, [(225,)], backend=backend)


async def test_a_time_point_in_a_string_variable_saves_with_no_value(backend: Backend, tmp_path: Path) -> None:
    on_day = declared("on_day", "order_date in ('{day}')", datatype="Boolean")
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, _declaring("orders", on_day))
        response = await engine.execute({"metrics": ["count(orders.*)"], "filters": ["orders.on_day"],
                                         "variables": {"day": "2025-02-10"}})
    assert_rows(response, [(1,)], backend=backend)


async def test_a_string_variable_with_no_value_hides_no_other_problem(backend: Backend, tmp_path: Path) -> None:
    definition = qb_def(declared("named", "missing = '{st}'", datatype="Boolean"))
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        with pytest.raises(SlayerError, match="missing"):
            await save_all(engine, definition)


async def test_a_field_reads_through_a_relationship_named_like_its_dataset(backend: Backend, tmp_path: Path) -> None:
    orders = _declaring("orders", declared("buyer", "orders.orders.name"))
    orders["relationships"] = [{**orders["relationships"][0], "name": "orders"}]
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, orders)
        response = await engine.execute({"dimensions": ["orders.buyer"], "metrics": ["sum(orders.amount)"]})
    assert_rows(response, [("Ann", 150), ("Bob", 70), (None, 5)], backend=backend, ordered=False)


async def test_a_stage_supplies_the_value_its_sibling_takes_the_default(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A stage supplies the value."""
    stage = {"population": "orders", "dimensions": ["orders.id"], "metrics": [{"metric": SCALED, "alias": "v"}]}
    root = {"population": "a", "metrics": ["sum(a.v)", "sum(b.v)"], "extensions": [
        {"dataset": "a", "relationships": [{"to": "b", "from_columns": ["id"], "to_columns": ["id"]}]}]}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, _orders(query_variables={"k": 2}))
        response = await engine.execute([{**stage, "name": "a", "variables": {"k": 3}}, {**stage, "name": "b"}, root])
    assert_rows(response, [(675, 450)], backend=backend)


async def test_a_second_definition_reads_a_field_holding_a_variable(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Through a relationship and a second definition (the second definition)."""
    orders = _declaring("orders", _number("scaled", "amount * {k}"), _number("scaled_plus", "orders.scaled + 1"),
                        query_variables={"k": 2})
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, orders)
        response = await engine.execute({"metrics": ["sum(orders.scaled_plus)"]})
    assert_rows(response, [(454,)], backend=backend)


async def test_a_field_read_through_a_relationship_takes_its_own_datasets_default(backend: Backend,
                                                                                 tmp_path: Path) -> None:
    """Spec scenario: Through a relationship and a second definition (the relationship)."""
    customers = _declaring("customers", declared("id_m", "id * {m}", datatype="Integer"), query_variables={"m": 10})
    query = {"population": "returns", "dimensions": ["returns.id", "returns.customers.id_m"],
             "order": asc("returns.id")}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, customers)
        response = await engine.execute(query)
    assert_rows(response, [(20, 10), (21, 30)], backend=backend)


async def test_a_query_backed_datasets_declared_field_binds_a_variable(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: A query-backed dataset's declared field."""
    definition = qb_def(_number("scaled", "amount_sum * {k}"), query_variables={"k": 2})
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, definition)
        defaulted = await engine.execute({"metrics": ["sum(qb.scaled)"]})
        given = await engine.execute({"metrics": ["sum(qb.scaled)"], "variables": {"k": 3}})
    assert_rows(defaulted, [(450,)], backend=backend)
    assert_rows(given, [(675,)], backend=backend)


async def test_each_dataset_keeps_its_own_default(backend: Backend, tmp_path: Path) -> None:
    """Spec scenario: Another dataset's default."""
    returns = _declaring("returns", _number("scaled", "amount * {k}"), query_variables={"k": 10})
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, _orders(query_variables={"k": 2}), returns)
        response = await engine.execute({"metrics": [SCALED, "sum(returns.scaled)"]})
    assert_rows(response, [(450, 400)], backend=backend)


@pytest.mark.parametrize(("defaults", "required", "optional"), [({}, ["k"], []), ({"k": 2}, [], ["k"])],
                         ids=["no_default", "defaulted"])
async def test_inspection_lists_a_fields_variable_as_required_unless_defaulted(
    backend: Backend, tmp_path: Path, defaults: dict[str, Any], required: list[str], optional: list[str],
) -> None:
    """Spec scenario: Inspection lists a field's variables."""
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, _orders(query_variables=defaults))
        stored = await engine.storage.get_dataset("orders")
    assert stored is not None
    variables = extract_dataset_variables(stored)
    assert (variables.required, variables.optional) == (required, optional)
    assert dataset_skeleton_fields(dataset=stored)["variables"] == {"required": required, "optional": optional}
