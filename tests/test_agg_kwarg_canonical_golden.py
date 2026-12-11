"""Golden freeze of ``agg_kwarg_canonical_str``: an aggregation's scalar or field parameter as SQL text."""

from __future__ import annotations

from decimal import Decimal

import pytest

from slayer.core.keys import FieldKey, FieldSqlKey
from slayer.core.refs import agg_kwarg_canonical_str


def test_columnkey_local() -> None:
    assert agg_kwarg_canonical_str(FieldKey(leaf="net")) == "net"


def test_columnkey_joined() -> None:
    assert agg_kwarg_canonical_str(
        FieldKey(path=("customers",), leaf="net")) == "customers.net"


def test_columnkey_multi_hop() -> None:
    assert agg_kwarg_canonical_str(
        FieldKey(path=("customers", "regions"), leaf="net")
    ) == "customers.regions.net"


def test_columnsqlkey_local() -> None:
    assert agg_kwarg_canonical_str(
        FieldSqlKey(dataset="orders", field_name="net")) == "net"


def test_columnsqlkey_joined() -> None:
    assert agg_kwarg_canonical_str(
        FieldSqlKey(path=("customers",), dataset="customers", field_name="net")
    ) == "customers.net"


def test_decimal_plain_notation() -> None:
    assert agg_kwarg_canonical_str(Decimal("0.95")) == "0.95"


def test_int() -> None:
    assert agg_kwarg_canonical_str(3) == "3"


def test_str_passthrough() -> None:
    assert agg_kwarg_canonical_str("quantity") == "quantity"


def test_bool_raises() -> None:
    with pytest.raises(TypeError):
        agg_kwarg_canonical_str(True)


def test_none_raises() -> None:
    with pytest.raises(TypeError):
        agg_kwarg_canonical_str(None)
