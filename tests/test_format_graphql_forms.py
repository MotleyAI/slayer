"""The value forms GraphQL writes differently from the JSON form, in the one value codec (``core.format``)."""

from __future__ import annotations

import datetime as dt
import decimal
import math
from typing import Any

import pytest

from slayer.core.format import TemporalKind, finite_float, iso_temporal, json_value, positional_decimal


@pytest.mark.parametrize(("value", "text"), [
    (decimal.Decimal("12345678901234567.89"), "12345678901234567.89"),
    (1.2345678901234568e16, "12345678901234568"),
    (decimal.Decimal("1E+3"), "1000"),
    (0.1, "0.1"),
    (5, "5"),
    ("-2.50", "-2.50"),
])
def test_positional_decimal(value: Any, text: str) -> None:
    assert positional_decimal(value) == text


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, decimal.Decimal("NaN"), decimal.Decimal("-Infinity")])
def test_a_non_finite_decimal_is_none(value: Any) -> None:
    assert positional_decimal(value) is None


@pytest.mark.parametrize("value", [True, "x", [1], dt.date(2025, 1, 1)])
def test_positional_decimal_refuses_what_is_no_number(value: Any) -> None:
    with pytest.raises(ValueError):
        positional_decimal(value)


@pytest.mark.parametrize(("value", "kind", "text"), [
    ("2025-01-01 03:30:00", "datetime", "2025-01-01T03:30:00"),
    ("2025-01-01 03:30:00.120", "datetime", "2025-01-01T03:30:00.120"),
    ("2025-01-01", "datetime", "2025-01-01T00:00:00"),
    ("20111104T000523", "datetime", "2011-11-04T00:05:23"),
    (dt.datetime(2025, 1, 1, 3, 30), "datetime", "2025-01-01T03:30:00"),
    (dt.date(2024, 2, 29), "date", "2024-02-29"),
    ("2024-02-29", "date", "2024-02-29"),
    (dt.datetime(2024, 2, 29), "date", "2024-02-29"),
    ("2024-02-29 00:00:00", "date", "2024-02-29"),
    (dt.time(9, 5), "time", "09:05:00"),
    ("09:05:00", "time", "09:05:00"),
])
def test_iso_temporal(value: Any, kind: TemporalKind, text: str) -> None:
    assert iso_temporal(value, kind=kind) == text


@pytest.mark.parametrize(("value", "kind"), [
    ("today", "date"), (dt.datetime(2024, 2, 29, 10), "date"), ("2024-02-29 10:00:00", "date"),
    (3, "datetime"), (dt.date(2024, 1, 1), "datetime"), ("25:99", "time"),
    (dt.datetime(2024, 2, 29, tzinfo=dt.timezone.utc), "date"),
])
def test_iso_temporal_refuses_another_value(value: Any, kind: TemporalKind) -> None:
    with pytest.raises(ValueError):
        iso_temporal(value, kind=kind)


@pytest.mark.parametrize(("value", "written"), [
    (1.5, 1.5), (2, 2.0), (decimal.Decimal("2.5"), 2.5), (math.nan, None), (math.inf, None), (-math.inf, None),
])
def test_finite_float(value: Any, written: float | None) -> None:
    assert finite_float(value) == written


@pytest.mark.parametrize("value", [True, "1.5", None])
def test_finite_float_refuses_what_is_no_number(value: Any) -> None:
    with pytest.raises(ValueError):
        finite_float(value)


def test_json_value_is_the_json_form() -> None:
    zoned = dt.datetime(2025, 3, 10, 8, 30, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30)))
    assert json_value(zoned) == "2025-03-10T08:30:00+05:30"
    assert json_value(decimal.Decimal("1.10")) == 1.10
    assert json_value(math.nan) is None
    assert json_value(["a", math.inf]) == ["a", None]
    assert json_value("text") == "text"
