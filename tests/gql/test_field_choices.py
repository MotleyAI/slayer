"""A field parameter's choices are derived once, carried on the offered function, and listed by its field enum."""

from __future__ import annotations

from typing import Any

from graphql import GraphQLEnumType

from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.graphql.names import graphql_names
from slayer.graphql.types import build_schema
from tests._graphql_fixtures import parameter_customers, parameter_orders


async def _unused(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError


def test_choices_are_carried_and_listed_by_the_field_enum() -> None:
    base = parameter_orders()
    reserved = DatasetField(name="aggregate", datatype=DataType.INTEGER, expression="quantity")
    datasets = {"shop": [parameter_orders(fields=[*base.fields, reserved]), parameter_customers()]}
    names = graphql_names(datasets)
    offered = names.offered(datasource="shop", dataset="orders")
    numeric = ["id", "amount", "quantity", "customer_id"]
    every = ["id", "status", "amount", "quantity", "ordered_at", "customer_id"]
    assert offered["weighted_avg"].choices == {"weight": numeric}
    assert offered["per_unit"].choices == {"by": every}
    assert offered["trimmed_mean"].choices == {}
    assert offered["sum"].choices == {}
    schema = build_schema(datasets_by_datasource=datasets, names=names, returned={}, granularities={}, failed=[],
                          resolve=_unused).graphql_schema
    for enum, choices in (("shop_orders_NumericField", numeric), ("shop_orders_Field", every)):
        found = schema.get_type(enum)
        assert isinstance(found, GraphQLEnumType)
        assert list(found.values) == choices
