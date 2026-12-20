"""One call of a function under ``aggregate`` is a typed key from the selection walk to the output resolver."""

from __future__ import annotations

import importlib
import pkgutil
from typing import Any

import pytest
from graphql import FieldNode, GraphQLObjectType, OperationDefinitionNode, parse
from pydantic import ValidationError

import slayer.graphql
from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField
from slayer.graphql.catalog import Call, DatasetEntry, SchemaPath
from slayer.graphql.names import graphql_names
from slayer.graphql.selection import Fragments
from slayer.graphql.translate import QueryRefused, Selected, order_leaves, selected, shape, translate, wording
from slayer.graphql.types import build_schema
from tests._graphql_fixtures import parameter_customers, parameter_orders

HIGH = Call.of("trimmed_mean", arguments={"high": 100})
BAND = Call.of("trimmed_mean", arguments={"low": 15, "high": 100})
BARE = Call.of("trimmed_mean", arguments={})
SUM = Call.of("sum", arguments={})


async def _unused(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError


@pytest.fixture
def built() -> Any:
    datasets = {"shop": [parameter_orders(), parameter_customers()]}
    return build_schema(datasets_by_datasource=datasets, names=graphql_names(datasets), returned={}, granularities={},
                        failed=[], resolve=_unused)


@pytest.fixture
def entry(built: Any) -> DatasetEntry:
    return built.entries["shop"]["orders"]


def _orders_node(document: str) -> FieldNode:
    """The ``shop.orders`` field node of a one-operation ``document``."""
    [operation] = parse(document).definitions
    assert isinstance(operation, OperationDefinitionNode)
    [shop] = operation.selection_set.selections
    assert isinstance(shop, FieldNode)
    assert shop.selection_set is not None
    [orders] = shop.selection_set.selections
    assert isinstance(orders, FieldNode)
    return orders


# --- the key ---


def test_a_null_argument_is_no_argument() -> None:
    assert Call.of("trimmed_mean", arguments={"low": None}) == BARE
    assert BARE.arguments == ()


def test_a_number_is_read_as_a_float() -> None:
    call = Call.of("trimmed_mean", arguments={"high": 1})
    assert call == Call.of("trimmed_mean", arguments={"high": 1.0})
    assert call.arguments == (("high", 1.0),)
    assert isinstance(call.arguments[0][1], float)


def test_arguments_are_in_name_order() -> None:
    assert Call.of("trimmed_mean", arguments={"low": 15, "high": 100}) == Call.of(
        "trimmed_mean", arguments={"high": 100, "low": 15})
    assert BAND.arguments == (("high", 100.0), ("low", 15.0))


def test_distinct_arguments_give_distinct_calls() -> None:
    assert len({HIGH, BAND, BARE, Call.of("share_above", arguments={"high": 100})}) == 4


def test_a_call_is_a_frozen_dict_key() -> None:
    weighted = Call.of("weighted_avg", arguments={"weight": "quantity"})
    keys = {weighted: "field", HIGH: "number"}
    assert keys[Call.of("weighted_avg", arguments={"weight": "quantity"})] == "field"
    assert keys[Call.of("trimmed_mean", arguments={"high": 100.0})] == "number"
    with pytest.raises(ValidationError):
        weighted.function = "sum"  # type: ignore[misc]


def test_the_text_key_is_gone() -> None:
    for module in pkgutil.iter_modules(slayer.graphql.__path__):
        names = vars(importlib.import_module(f"slayer.graphql.{module.name}"))
        assert "call_segment" not in names, module.name
        assert "split_segment" not in names, module.name


# --- resolution ---


def test_resolution_reads_the_call(entry: DatasetEntry) -> None:
    resolved = entry.resolve(("aggregate", HIGH, "amount"))
    assert resolved is not None
    assert (resolved.call, resolved.field) == (HIGH, "amount")
    count = entry.resolve(("aggregate", "count"))
    assert count is not None
    assert count.call is None
    assert entry.resolve(("aggregate", Call.of("nope", arguments={}), "amount")) is None


def test_order_by_leaves_carry_the_call(entry: DatasetEntry) -> None:
    item = {"aggregate": {"trimmed_mean": {"high": 100, "amount": "desc"}, "sum": {"amount": "asc"}, "count": "asc"}}
    assert order_leaves(item, entry=entry) == [
        (("aggregate", HIGH, "amount"), "desc"), (("aggregate", SUM, "amount"), "asc"), (("aggregate", "count"), "asc")]


def test_wording_names_a_call_by_its_function() -> None:
    path: SchemaPath = ("aggregate", BAND, "amount")
    assert wording(path, grain=None) == "aggregate.trimmed_mean.amount"


def test_a_refused_path_names_the_call_by_its_function(entry: DatasetEntry) -> None:
    selection = Selected(leaves=[("aggregate", HIGH, "nope")], objects=[])
    with pytest.raises(QueryRefused, match=r"'aggregate\.trimmed_mean\.nope' is not a field of orders\."):
        translate(entry, selection=selection, where=None, order_by=None, limit=None, offset=None)


# --- one function under distinct arguments, end to end through the translator ---

_DOCUMENT = ("query($h: Float) { shop { orders { status aggregate { count a: trimmed_mean(high: 100) { amount } "
             "b: trimmed_mean(low: 15, high: $h) { amount } c: trimmed_mean { amount } sum { amount } } } } }")


def test_a_slot_meets_no_variable_of_a_later_dialect_entry() -> None:
    tagged = DatasetField(name="tagged", datatype=DataType.STRING, expression=ExpressionObject(nonportable_dialects=[
        DialectEntry(dialect="SQLITE", expression="status"),
        DialectEntry(dialect="DUCKDB", expression="status || '{__slayer_w0}'")]))
    orders = parameter_orders(fields=[*parameter_orders().fields, tagged])
    datasets = {"shop": [orders, parameter_customers()]}
    built = build_schema(datasets_by_datasource=datasets, names=graphql_names(datasets), returned={},
                         granularities={}, failed=[], resolve=_unused)
    selection = selected([_orders_node(_DOCUMENT)], fragments=Fragments({}), variables={"h": 100})
    translated = translate(built.entries["shop"]["orders"], selection=selection, where=None, order_by=None,
                           limit=None, offset=None)
    assert translated.variables
    assert "__slayer_w0" not in translated.variables


def test_one_function_under_distinct_arguments(entry: DatasetEntry) -> None:
    selection = selected([_orders_node(_DOCUMENT)], fragments=Fragments({}), variables={"h": 100})
    assert selection.leaves == [("status",), ("aggregate", "count"), ("aggregate", HIGH, "amount"),
                                ("aggregate", BAND, "amount"), ("aggregate", BARE, "amount"),
                                ("aggregate", SUM, "amount")]
    assert selection.objects == [("aggregate",), ("aggregate", HIGH), ("aggregate", BAND), ("aggregate", BARE),
                                 ("aggregate", SUM)]
    translated = translate(entry, selection=selection,
                           where={"aggregate": {"trimmed_mean": {"low": 10.0, "amount": {"gt": 5.0}}}},
                           order_by=[{"aggregate": {"trimmed_mean": {"high": 100.0, "amount": "desc"}}}],
                           limit=None, offset=None)
    query = translated.query
    assert query.metrics is not None
    assert [(m.metric, m.alias) for m in query.metrics] == [
        ("count(orders.*)", "_m0"), ("trimmed_mean(orders.amount, high={__slayer_w0})", "_m1"),
        ("trimmed_mean(orders.amount, low={__slayer_w1}, high={__slayer_w2})", "_m2"),
        ("trimmed_mean(orders.amount)", "_m3"), ("sum(orders.amount)", "_m4")]
    assert query.filters == ["trimmed_mean(orders.amount, low={__slayer_w3}) > {__slayer_w4}"]
    assert [(o.field, o.direction) for o in query.order or []] == [
        ("trimmed_mean(orders.amount, high={__slayer_w0})", "desc"), ("orders.status", "asc")]
    assert translated.variables == {"__slayer_w0": 100.0, "__slayer_w1": 15.0, "__slayer_w2": 100.0,
                                    "__slayer_w3": 10.0, "__slayer_w4": 5.0}
    assert translated.columns == {"_d0": ("status",), "_m0": ("aggregate", "count"),
                                  "_m1": ("aggregate", HIGH, "amount"), "_m2": ("aggregate", BAND, "amount"),
                                  "_m3": ("aggregate", BARE, "amount"), "_m4": ("aggregate", SUM, "amount")}
    names = translated.names
    assert [names[f"_m{i}"] for i in range(1, 4)] == ["aggregate.trimmed_mean.amount"] * 3
    assert names["_m4"] == "aggregate.sum.amount"
    assert [names[f"__slayer_w{i}"] for i in range(5)] == [
        "aggregate.trimmed_mean.high", "aggregate.trimmed_mean.low", "aggregate.trimmed_mean.high",
        "where.aggregate.trimmed_mean.low", "where.aggregate.trimmed_mean.amount.gt"]
    row = {"_d0": "paid", "_m0": 3, "_m1": 1.0, "_m2": 2.0, "_m3": 3.0, "_m4": 4.0}
    assert shape([row], columns=translated.columns, objects=selection.objects) == [{
        "status": "paid",
        "aggregate": {"count": 3, HIGH: {"amount": 1.0}, BAND: {"amount": 2.0}, BARE: {"amount": 3.0},
                      SUM: {"amount": 4.0}},
    }]


def test_every_output_function_field_resolves_by_its_call(built: Any) -> None:
    functions = built.graphql_schema.get_type("shop_orders_AggregateFunctions")
    assert isinstance(functions, GraphQLObjectType)
    called = {name: field for name, field in functions.fields.items() if name != "count"}
    assert {"trimmed_mean", "sum", "weighted_avg"} <= set(called)
    source: dict[Any, Any] = {Call.of(name, arguments={}): {"amount": float(i)} for i, name in enumerate(called)}
    for i, (name, field) in enumerate(called.items()):
        assert field.resolve is not None, name
        assert field.resolve(source, None) == {"amount": float(i)}, name
    trimmed = called["trimmed_mean"].resolve
    assert trimmed is not None
    assert trimmed({**source, HIGH: {"amount": -1.0}}, None, high=100) == {"amount": -1.0}
