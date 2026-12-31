"""A dimension group imports as one time field, its extraction timeframes and duration intervals as fields
(spec: importers/lookml-import › A time dimension group imports as one time field)."""

from __future__ import annotations

import calendar
from pathlib import Path
from typing import Any

import pytest
from sqlglot import exp

from slayer.lookml.timeframes import duration
from tests._lookml_fixtures import ORDERS, import_shop, with_columns

ORDER_IDS = (10, 11, 12, 13)
#: Every extraction timeframe, with its value for orders 10 (Sunday 2025-01-05 10:00), 11 (Monday 2025-02-10 09:00),
#: 12 (Tuesday 2025-02-11 12:00) and 13 (Saturday 2025-03-01 08:00).
EXTRACTIONS: dict[str, tuple[Any, ...]] = {
    "day_of_week": ("Sunday", "Monday", "Tuesday", "Saturday"),
    "day_of_week_index": (6, 0, 1, 5),
    "day_of_month": (5, 10, 11, 1),
    "day_of_year": (5, 41, 42, 60),
    "week_of_year": (1, 7, 7, 9),
    "month_num": (1, 2, 2, 3),
    "month_name": ("January", "February", "February", "March"),
    "quarter_of_year": ("Q1", "Q1", "Q1", "Q1"),
    "hour_of_day": (10, 9, 12, 8),
    "time_of_day": ("10:00", "09:00", "12:00", "08:00"),
    "fiscal_month_num": (1, 2, 2, 3),
    "fiscal_quarter": ("2025-Q1", "2025-Q1", "2025-Q1", "2025-Q1"),
    "fiscal_quarter_of_year": ("Q1", "Q1", "Q1", "Q1"),
    "fiscal_year": ("FY2025", "FY2025", "FY2025", "FY2025"),
}


def _group(timeframes: str, name: str = "made", extra: str = "", sql: str = "${TABLE}.created_at") -> str:
    return f"dimension_group: {name} {{ type: time timeframes: [{timeframes}] sql: {sql} ;; {extra} }}"


def _orders(tmp_path: Path, *lines: str, model_head: str = "", **kwargs):
    files = {}
    if model_head:
        files["shop.model.lkml"] = (f'connection: "shop"\n{model_head}\n\ninclude: "/views/*.view"\n\n'
                                    "explore: orders {}\n")
    return import_shop(tmp_path, views={"orders": "\n  ".join(lines)}, files=files, **kwargs)


def _by_month(imported, metric: str, field: str = "orders_view.created", grain: str = "month") -> dict[str, Any]:
    response = imported.execute({"population": "orders_view", "metrics": [{"metric": metric, "alias": "v"}],
                                 "time_dimensions": [{"field": field, "granularity": grain, "alias": "t"}]})
    return {str(row["t"])[:{"month": 7, "day": 10}[grain]]: row["v"] for row in response.data}


def test_one_field_bucketed_by_the_query(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert _by_month(imported, "sum(orders_view.amount)") == {"2025-01": 100, "2025-02": 120, "2025-03": 5}
    names = imported.own("orders_view", "fields")
    assert "created" in names
    assert not {"created_month", "created_date", "created_raw"} & names
    assert imported.field("orders_view", "created")["datatype"] == "DateTime"


@pytest.mark.parametrize("timeframe", ["raw", "time", "date", "week", "month", "quarter", "year", "hour", "minute",
                                       "second"])
def test_a_truncating_timeframe_is_not_a_field(tmp_path: Path, timeframe: str) -> None:
    imported = _orders(tmp_path, _group(timeframe))
    assert f"made_{timeframe}" not in imported.own("orders_view", "fields")
    assert "made" in imported.own("orders_view", "fields")


def test_an_extraction_timeframe(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert imported.per_order("created_day_of_week") == {10: "Sunday", 11: "Monday", 12: "Tuesday", 13: "Saturday"}


def test_every_extraction_timeframe(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group(", ".join(EXTRACTIONS)))
    got = {name: tuple(imported.per_order(f"made_{name}")[i] for i in ORDER_IDS) for name in EXTRACTIONS}
    assert got == EXTRACTIONS
    assert not imported.marked("dropped")


def test_a_week_starting_on_sunday(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group("day_of_week_index"),
                       "dimension: first_week { type: yesno sql: CAST(${created_week} AS VARCHAR) = '2025-01-05' ;; }",
                       model_head="week_start_day: sunday")
    assert imported.per_order("made_day_of_week_index") == {10: 0, 11: 1, 12: 2, 13: 6}
    assert imported.per_order("first_week") == {10: True, 11: False, 12: False, 13: False}


def test_a_fiscal_year_starting_in_april(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group("fiscal_month_num, fiscal_quarter_of_year"),
                       model_head="fiscal_month_offset: 3")
    assert imported.per_order("made_fiscal_month_num") == {10: 10, 11: 11, 12: 11, 13: 12}
    assert set(imported.per_order("made_fiscal_quarter_of_year").values()) == {"Q4"}


def test_a_timeframe_with_no_form(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group("date, fortnight"))
    assert "made_fortnight" not in imported.own("orders_view", "fields")
    assert imported.entries("orders", "made", "fortnight", severity="dropped")
    assert "made" in imported.own("orders_view", "fields")


@pytest.mark.parametrize(("sql", "want"), [
    ("${created_month} = '2025-02'", {10: False, 11: True, 12: True, 13: False}),
    ("CAST(${created_date} AS VARCHAR) = '2025-02-10'", {10: False, 11: True, 12: False, 13: False}),
    ("CAST(${created_week} AS VARCHAR) = '2025-02-10'", {10: False, 11: True, 12: True, 13: False}),
    ("${created_quarter} = '2025-Q1'", {10: True, 11: True, 12: True, 13: True}),
    ("${created_year} = 2025", {10: True, 11: True, 12: True, 13: True}),
    ("${created_raw} >= TIMESTAMP '2025-02-11 00:00:00'", {10: False, 11: False, 12: True, 13: True}),
    ("${created_day_of_week} = 'Sunday'", {10: True, 11: False, 12: False, 13: False}),
], ids=["month", "date", "week", "quarter", "year", "raw", "day_of_week"])
def test_a_reference_to_a_timeframe(tmp_path: Path, sql: str, want: dict[int, bool]) -> None:
    imported = _orders(tmp_path, f"dimension: flag {{ type: yesno sql: {sql} ;; }}")
    assert imported.per_order("flag") == want


def test_the_name_mapping(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert imported.entries("orders.created_month", "orders_view.created", "month", severity="info")
    assert imported.entries("orders.created_date", "orders_view.created", "day", severity="info")
    assert imported.entries("orders.created_day_of_week", "orders_view.created_day_of_week", severity="info")


def _epoch(text_ts) -> int:
    return calendar.timegm(text_ts.timetuple())


@pytest.mark.parametrize("datatype", ["epoch", "yyyymmdd"])
def test_a_stored_number_reads_as_its_time(tmp_path: Path, datatype: str) -> None:
    stamps = [row[4] for row in ORDERS.rows]
    values = [(_epoch(s),) if datatype == "epoch" else (int(s.strftime("%Y%m%d")),) for s in stamps]
    imported = _orders(tmp_path, _group("date, month", extra=f"datatype: {datatype}", sql="${TABLE}.stored"),
                       tables=[with_columns(ORDERS, [("stored", "INT")], values)])
    assert _by_month(imported, "count(orders_view.*)", field="orders_view.made", grain="day") == {
        "2025-01-05": 1, "2025-02-10": 1, "2025-02-11": 1, "2025-03-01": 1}


def test_convert_tz_no_is_never_converted(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group("date", extra="convert_tz: no"))
    assert imported.field("orders_view", "made")["time_zone"] == "civil"
    assert "time_zone" not in imported.field("orders_view", "created")


def test_a_duration_group(tmp_path: Path) -> None:
    intervals = "second, minute, hour, day, week, month, quarter, year"
    imported = _orders(tmp_path, f"dimension_group: age {{ type: duration intervals: [{intervals}] "
                                 "sql_start: ${TABLE}.created_at ;; sql_end: TIMESTAMP '2025-03-03 08:00:00' ;; }")
    # whole days elapsed, floored: order 12 is 19 days and 20 hours old
    assert imported.per_order("days_age") == {10: 56, 11: 20, 12: 19, 13: 2}
    # order 10 is 56 days and 22 hours old, order 13 exactly two days
    got = {name: (imported.per_order(f"{name}s_age")[10], imported.per_order(f"{name}s_age")[13])
           for name in ("second", "minute", "hour", "week", "month", "quarter", "year")}
    assert got == {"second": (4917600, 172800), "minute": (81960, 2880), "hour": (1366, 48), "week": (8, 0),
                   "month": (1, 0), "quarter": (0, 0), "year": (0, 0)}
    assert "age" not in imported.own("orders_view", "fields")


@pytest.mark.parametrize(("dialect", "reached"), [
    ("duckdb", "CASE WHEN (s + INTERVAL ("), ("postgres", "CASE WHEN (s + (INTERVAL '1 MONTH' * ("),
])
def test_a_month_duration_parenthesises_the_date_it_reaches(dialect: str, reached: str) -> None:
    """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
    form = duration("month", exp.column("s"), exp.column("e"))
    assert form is not None
    assert reached in form.sql(dialect=dialect), form.sql(dialect=dialect)


def test_a_timestamp_diff_in_days_counts_whole_days(tmp_path: Path) -> None:
    """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
    imported = _orders(tmp_path, "dimension: days_old { type: number sql: TIMESTAMP_DIFF(TIMESTAMP '2025-03-03 08:00:00', "
                                 "${TABLE}.created_at, DAY) ;; }")
    response = imported.execute({"population": "orders_view", "dimensions": [
        {"field": "orders_view.id", "alias": "id"}, {"field": "orders_view.days_old", "alias": "v"}]})
    # BigQuery's DAY is 24 hours: order 12 is 19 days and 20 hours old, though 20 midnights lie between.
    assert "DATE_SUB('HOUR'" in response.sql, response.sql
    assert {row["id"]: row["v"] for row in response.data} == {10: 56, 11: 20, 12: 19, 13: 2}


def test_a_numeric_extraction_filters_as_a_number(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group("date, day_of_month"),
                       'measure: late { type: count filters: [made_day_of_month: ">10"] }')
    assert imported.value("orders_view.late", population="orders_view") == 1


@pytest.mark.parametrize(("head", "week"), [("", "2025-02-10"), ("week_start_day: sunday", "2025-02-09")],
                         ids=["monday", "sunday"])
def test_a_week_filter_matches_the_whole_week(tmp_path: Path, head: str, week: str) -> None:
    imported = _orders(tmp_path, _group("date, week"), f'measure: that_week {{ type: count filters: [made_week: "{week}"] }}',
                       model_head=head)
    assert imported.value("orders_view.that_week", population="orders_view") == 2


def test_a_week_filter_with_no_slayer_week_is_dropped(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _group("date, week"),
                       'measure: that_week { type: count filters: [made_week: "2025-02-11"] }',
                       model_head="week_start_day: tuesday")
    assert "that_week" not in imported.own("orders_view", "metrics")
    assert imported.entries("that_week", severity="dropped")
