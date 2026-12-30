"""A query window's column computed beneath its plan has one spelling where it is defined and wherever it is read.

Spec: queries/window-functions (the windows run on Snowflake). Executed: tests/integration/test_integration_snowflake.py.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.keys import WindowKey
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.spine_names import TIME_SPINE_FIELD
from slayer.core.time_spine import spine_dataset, spine_field
from slayer.ir.planned import PopulationWindow, PopulationWindows, window_field
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.naming import base_identifier
from slayer.sql.scope_check import assert_scope_closed
from tests._dev2101_fixtures import emit
from tests._dev2457_fixtures import raw, window_datasets
from tests._dev2530_fixtures import server_datasets

LAG = "LAG(orders.amount, 1, 0) OVER (ORDER BY orders.amount)"

#: A window per shape the layer computes: offset, orderless, value function, nested.
LAYER_SHAPES: dict[str, dict[str, Any]] = {
    "offset": raw("orders", LAG),
    "orderless": raw("orders", "RANK() OVER (PARTITION BY orders.region)"),
    "value_function": raw("ties", "NTH_VALUE(ties.id, 2) OVER (ORDER BY ties.a)"),
    "nested": raw("orders", f"SUM({LAG}) OVER (ORDER BY orders.id)"),
}

#: Every other reader of a layer's window column.
READER_SHAPES: dict[str, Any] = {
    "grouped_order": {
        "population": "orders",
        "dimensions": [{"field": "orders.region", "alias": "r"}],
        "metrics": [{"metric": "SUM(orders.amount)", "alias": "m"}],
        "order": [{"field": LAG, "direction": "asc"}],
    },
    "semi_join_exists": raw("customers", "RANK() OVER (ORDER BY customers.tier)", filter=["orders.amount > 30"]),
    "semi_join_keys": raw("orders", LAG, filter=["customers.tier = 'gold'"]),
    "window_in_inner_stage": [
        {"name": "s", **raw("orders", LAG)},
        {"population": "s", "dimensions": [{"field": "s.v0", "alias": "x"}],
         "metrics": [{"metric": "COUNT(s.*)", "alias": "n"}]},
    ],
    "stage_population_window": [
        {"name": "s", "population": "orders",
         "dimensions": [{"field": "orders.id", "alias": "id"}, {"field": "orders.amount", "alias": "a"}]},
        raw("s", "LAG(s.a, 1, 0) OVER (ORDER BY s.a)"),
    ],
}

DIALECTS = ["snowflake", "oracle", "postgres"]


def _query(body: Any) -> SlayerQuery | list[SlayerQuery | dict]:
    return [SlayerQuery.model_validate(b) for b in body] if isinstance(body, list) else SlayerQuery.model_validate(body)


async def _layer_sql(shape: str, dialect: str) -> str:
    return await emit(_query(LAYER_SHAPES[shape]), dialect=dialect, datasets=server_datasets(data_source="test"))


async def _reader_sql(shape: str) -> str:
    return await emit(_query(READER_SHAPES[shape]), dialect="snowflake", datasets=window_datasets())


def _assert_one_spelling(sql: str, *, dialect: str) -> None:
    """Every window column defined is read, and every ``__slayer_`` column read is spelled (name and quoting) exactly
    as its one definition."""
    tree = sqlglot.parse_one(sql, dialect=dialect)
    defined: dict[str, set[tuple[str, bool]]] = {}
    for alias in tree.find_all(exp.Alias):
        ident = alias.args["alias"]
        if ident.name.lower().startswith("__slayer_"):
            defined.setdefault(ident.name.lower(), set()).add((ident.name, bool(ident.quoted)))
    reads = [(c.this.name, bool(c.this.quoted)) for c in tree.find_all(exp.Column)
             if c.name.lower().startswith("__slayer_")]
    assert any(name.startswith("__slayer_w") for name in defined), sql
    unread = {n for n in defined if n.startswith("__slayer_w")} - {name.lower() for name, _ in reads}
    assert not unread, f"{unread} never read:\n{sql}"
    for name, quoted in reads:
        assert defined.get(name.lower()) == {(name, quoted)}, f"{name!r} (quoted={quoted}) vs {defined}:\n{sql}"


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("shape", list(LAYER_SHAPES))
async def test_a_layer_window_column_is_read_as_defined(shape: str, dialect: str) -> None:
    _assert_one_spelling(await _layer_sql(shape, dialect), dialect=dialect)


@pytest.mark.parametrize("shape", list(READER_SHAPES))
async def test_every_reader_of_a_window_column_reads_it_as_defined(shape: str) -> None:
    _assert_one_spelling(await _reader_sql(shape), dialect="snowflake")


@pytest.mark.parametrize("shape", list(LAYER_SHAPES))
async def test_a_layer_shape_is_scope_closed_on_snowflake(shape: str) -> None:
    assert_scope_closed(await _layer_sql(shape, "snowflake"), dialect="snowflake")


@pytest.mark.parametrize("shape", list(READER_SHAPES))
async def test_a_reader_shape_is_scope_closed_on_snowflake(shape: str) -> None:
    assert_scope_closed(await _reader_sql(shape), dialect="snowflake")


# --------------------------------------------------------------------------- #
# The window field carries its exact spelling
# --------------------------------------------------------------------------- #
WINDOW = WindowKey(function="row_number", order=(), descending=(), nulls_first=())
ORDERS = SlayerDataset(name="orders", data_source="test", source="orders",
                       fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'])
FIELD_CASES = [(DataType.INTEGER, None), (DataType.DATETIME_TZ, "Europe/Berlin"), (None, None)]


def _assert_exact(field: Optional[DatasetField]) -> None:
    assert field is not None
    assert field.physical_quoted is True
    ident = base_identifier(field, name=field.name, dialect=None)
    assert (ident.name, ident.quoted) == ("__slayer_w_0", True)


def _window_column(dataset: SlayerDataset) -> Optional[DatasetField]:
    return next((f for f in dataset.fields if f.name == "__slayer_w_0"), None)


def _extended(datatype: Optional[DataType], zone: Optional[str]) -> SlayerDataset:
    layer = PopulationWindows(windows=(PopulationWindow(key=WINDOW, column="__slayer_w_0", datatype=datatype),))
    return layer.extended(ORDERS, zone=zone)


@pytest.mark.parametrize(("datatype", "zone"), FIELD_CASES)
def test_a_window_field_is_exactly_spelled(datatype: Optional[DataType], zone: Optional[str]) -> None:
    field = window_field("__slayer_w_0", datatype=datatype, zone=zone)
    _assert_exact(field)
    _assert_exact(field.model_copy())


@pytest.mark.parametrize(("datatype", "zone"), FIELD_CASES)
def test_an_extended_population_keeps_the_exact_spelling(datatype: Optional[DataType], zone: Optional[str]) -> None:
    _assert_exact(_window_column(_extended(datatype, zone)))


@pytest.mark.parametrize(("datatype", "zone"), FIELD_CASES)
def test_a_rerooted_bundle_keeps_the_exact_spelling(datatype: Optional[DataType], zone: Optional[str]) -> None:
    population = _extended(datatype, zone)
    bundle = ResolvedSourceBundle(population=ORDERS, referenced_datasets=[ORDERS], dialect="snowflake")
    rerooted = bundle.rerooted(population, replacing=[population])
    assert rerooted.population is not None
    _assert_exact(_window_column(rerooted.population))
    _assert_exact(_window_column(rerooted.datasets_by_name["orders"]))


# --------------------------------------------------------------------------- #
# The time spine's field carries its exact spelling too
# --------------------------------------------------------------------------- #
def _assert_exact_spine(field: Optional[DatasetField]) -> None:
    assert field is not None
    assert field.physical_quoted is True
    ident = base_identifier(field, name=TIME_SPINE_FIELD, dialect=None)
    assert (ident.name, ident.quoted) == (TIME_SPINE_FIELD, True)


def test_the_spine_field_is_exactly_spelled() -> None:
    _assert_exact_spine(spine_field())


def test_the_spine_dataset_reads_its_exactly_spelled_field() -> None:
    _assert_exact_spine(spine_dataset(data_source="test").get_field(TIME_SPINE_FIELD))
