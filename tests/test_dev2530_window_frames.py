"""Snowflake and BigQuery run or refuse every window shape they reject, by emission; DuckDB orderless peers executed.

Spec: queries/window-functions › Every database runs the required windows or refuses with a typed error; › NULL sorts
as the largest value in a window's ordering. Executed on the engines: tests/integration/test_integration_snowflake.py,
tests/integration/test_integration_bigquery.py.
"""

from __future__ import annotations

import re
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import WindowFunctionError
from slayer.core.field_expression import ExpressionObject
from slayer.core.models import DatasetField
from slayer.core.query import SlayerQuery
from tests._dev2101_fixtures import emit
from tests._dev2457_fixtures import customers_dataset, orders_dataset, raw, window_datasets, window_engine
from tests._dev2530_fixtures import check_measure_nth_value_over_ties, check_orderless_peers

AMOUNT = "orders.amount"
RUNNING_FRAMES = ["", " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " RANGE UNBOUNDED PRECEDING"]
RUNNING_IDS = ["default", "written", "single-bound"]
_WHOLE = ("UNBOUNDED", "PRECEDING", "UNBOUNDED", "FOLLOWING")
_RUNNING = ("UNBOUNDED", "PRECEDING", "CURRENT ROW", None)
_FRAMELESS = {"ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST", "NTILE", "LAG", "LEAD"}


async def _sql(dialect: str, body: dict[str, Any], *, datasets: Optional[list] = None) -> str:
    return await emit(SlayerQuery.model_validate(body), dialect=dialect, datasets=datasets or window_datasets())


async def _tree(dialect: str, body: dict[str, Any], **kw: Any) -> exp.Expr:
    return sqlglot.parse_one(await _sql(dialect, body, **kw), dialect=dialect)


async def _windows(dialect: str, expression: str, **extra: Any) -> list[exp.Window]:
    return list((await _tree(dialect, raw("orders", expression, **extra))).find_all(exp.Window))


def _frame(window: exp.Window) -> Optional[tuple]:
    spec = window.args.get("spec")
    if spec is None:
        return None
    a = spec.args
    bounds = (a.get("start"), a.get("start_side"), a.get("end"), a.get("end_side"))
    return a.get("kind"), tuple(b.sql() if isinstance(b, exp.Expr) else b for b in bounds)


def _texts(nodes: Any) -> list[str]:
    return [n.sql(dialect="snowflake") for n in nodes or []]


def _items(window: exp.Window) -> list[tuple[str, bool, bool]]:
    order = window.args.get("order")
    return [(o.this.sql(dialect="snowflake"), bool(o.args.get("desc")), bool(o.args.get("nulls_first")))
            for o in (order.expressions if order is not None else [])]


def _assert_peer_group_form(window: exp.Window, *, call: type, partition: list[str],
                            items: list[tuple[str, bool, bool]]) -> None:
    """``f(x) OVER (PARTITION BY P, K ORDER BY K ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)``."""
    assert isinstance(window.this, call), window.sql(dialect="snowflake")
    assert _texts(window.args.get("partition_by")) == [*partition, *(k for k, _, _ in items)], window.sql()
    assert _items(window) == items, window.sql()
    assert _frame(window) == ("ROWS", _WHOLE), window.sql()


def _refused_on_snowflake(window: exp.Window) -> bool:
    """A value-function window Snowflake rejects, or an ordered LAST/NTH_VALUE left on Snowflake's whole-partition
    default."""
    frame = _frame(window)
    ordered = window.args.get("order") is not None
    if isinstance(window.this, (exp.LastValue, exp.NthValue)) and ordered and frame is None:
        return True
    if frame is None or frame[0] != "RANGE":
        return False
    bounds = frame[1]
    if isinstance(window.this, exp.LastValue):
        return bounds == _RUNNING
    if isinstance(window.this, exp.FirstValue):
        return bounds == ("CURRENT ROW", None, "UNBOUNDED", "FOLLOWING")
    return isinstance(window.this, exp.NthValue) and bounds != _WHOLE


def _over_clauses(sql: str) -> list[tuple[str, str]]:
    """(function name, ``OVER (…)`` body) per window, read off the SQL text."""
    out = []
    for match in re.finditer(r"\bOVER\s*\(", sql):
        depth, end = 1, match.end()
        while depth:
            depth += {"(": 1, ")": -1}.get(sql[end], 0)
            end += 1
        call_end = sql[:match.start()].rstrip()
        depth, start = 0, len(call_end) - 1
        while True:
            depth += {")": 1, "(": -1}.get(call_end[start], 0)
            if depth == 0:
                break
            start -= 1
        name = re.search(r"(\w+)\s*$", call_end[:start])
        out.append(((name.group(1) if name else "").upper(), sql[match.end():end - 1]))
    return out


def _range_framed(name: str, body: str) -> bool:
    upper = body.upper()
    if "RANGE" in upper:
        return True
    return "ORDER BY" in upper and "ROWS" not in upper and name not in _FRAMELESS


def _assert_no_nulls_under_range(sql: str) -> None:
    clauses = _over_clauses(sql)
    assert clauses, sql
    for name, body in clauses:
        if _range_framed(name, body):
            assert "NULLS" not in body.upper(), f"{name} OVER ({body})"


def _null_key(item: exp.Ordered) -> bool:
    case = item.this
    return isinstance(case, exp.Case) and case.find(exp.Is) is not None


# --------------------------------------------------------------------------- #
# Snowflake
# --------------------------------------------------------------------------- #
class TestSnowflakeValueFunctions:
    @pytest.mark.parametrize("frame", RUNNING_FRAMES, ids=RUNNING_IDS)
    async def test_running_last_value_is_the_peer_group_form(self, frame: str) -> None:
        (window,) = await _windows("snowflake", f"LAST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT}{frame})")
        _assert_peer_group_form(window, call=exp.LastValue, partition=[], items=[(AMOUNT, False, False)])

    async def test_first_value_over_the_rest_of_the_partition_is_the_peer_group_form(self) -> None:
        (window,) = await _windows(
            "snowflake", f"FIRST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT} RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)")
        _assert_peer_group_form(window, call=exp.FirstValue, partition=[], items=[(AMOUNT, False, False)])

    async def test_nth_value_over_the_current_peers_is_the_peer_group_form(self) -> None:
        (window,) = await _windows(
            "snowflake", f"NTH_VALUE({AMOUNT}, 2) OVER (ORDER BY {AMOUNT} RANGE BETWEEN CURRENT ROW AND CURRENT ROW)")
        _assert_peer_group_form(window, call=exp.NthValue, partition=[], items=[(AMOUNT, False, False)])
        assert window.this.args["offset"].sql() == "2"

    async def test_peer_groups_over_several_stated_keys_within_a_partition(self) -> None:
        expression = (f"LAST_VALUE({AMOUNT}) OVER (PARTITION BY orders.region "
                      "ORDER BY orders.ordered_at DESC NULLS LAST, orders.customer_id NULLS FIRST)")
        (window,) = await _windows("snowflake", expression)
        _assert_peer_group_form(window, call=exp.LastValue, partition=["orders.region"],
                                items=[("orders.ordered_at", True, False), ("orders.customer_id", False, True)])

    async def test_a_descending_key_keeps_its_default_placement(self) -> None:
        (window,) = await _windows("snowflake", f"LAST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT} DESC)")
        _assert_peer_group_form(window, call=exp.LastValue, partition=[], items=[(AMOUNT, True, True)])

    @pytest.mark.parametrize("frame", RUNNING_FRAMES, ids=RUNNING_IDS)
    async def test_running_nth_value_is_a_count_guarded_whole_partition_nth_value(self, frame: str) -> None:
        expression = f"NTH_VALUE({AMOUNT}, 2) OVER (PARTITION BY orders.region ORDER BY {AMOUNT}{frame})"
        tree = await _tree("snowflake", raw("orders", expression))
        self._assert_guarded(tree, n="2", partition=["orders.region"], items=[(AMOUNT, False, False)])

    async def test_a_bound_position_is_reused_in_both_windows(self) -> None:
        tree = await _tree("snowflake", raw("orders", f"NTH_VALUE({AMOUNT}, {{n}}) OVER (ORDER BY {AMOUNT})",
                                            variables={"n": 3}))
        self._assert_guarded(tree, n="3", partition=[], items=[(AMOUNT, False, False)])

    @staticmethod
    def _assert_guarded(tree: exp.Expr, *, n: str, partition: list[str],
                        items: list[tuple[str, bool, bool]]) -> None:
        cases = [c for c in tree.find_all(exp.Case) if any(isinstance(w.this, exp.NthValue)
                                                          for w in c.find_all(exp.Window))]
        assert len(cases) == 1, tree.sql(dialect="snowflake")
        (branch,) = cases[0].args["ifs"]
        case = cases[0]
        guard, nth = branch.this, branch.args["true"]
        assert isinstance(guard, exp.GTE), case.sql()
        count = guard.this
        assert isinstance(count, exp.Window), case.sql()
        assert isinstance(count.this, exp.Count), case.sql()
        assert isinstance(count.this.this, exp.Star), case.sql()
        assert guard.expression.sql() == n, case.sql()
        assert _texts(count.args.get("partition_by")) == partition, case.sql()
        assert _items(count) == items, case.sql()
        assert _frame(count) == ("RANGE", _RUNNING), case.sql()
        assert isinstance(nth, exp.Window), case.sql()
        assert isinstance(nth.this, exp.NthValue), case.sql()
        assert nth.this.args["offset"].sql() == n, case.sql()
        assert _texts(nth.args.get("partition_by")) == partition, case.sql()
        assert _items(nth) == items, case.sql()
        assert _frame(nth) == ("ROWS", _WHOLE), case.sql()
        assert case.args.get("default") is None, case.sql()

    async def test_nth_value_over_the_whole_partition_stays_native(self) -> None:
        (window,) = await _windows("snowflake", f"NTH_VALUE({AMOUNT}, 2) OVER (ORDER BY {AMOUNT} "
                                                "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)")
        assert isinstance(window.this, exp.NthValue)
        assert _frame(window) == ("RANGE", _WHOLE)
        assert not window.args.get("partition_by")

    @pytest.mark.parametrize(("expression", "call", "frame"), [
        (f"LAST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
         exp.LastValue, ("ROWS", _RUNNING)),
        (f"FIRST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT})", exp.FirstValue, ("ROWS", _WHOLE)),
        (f"LAST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT} RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
         exp.LastValue, ("RANGE", ("CURRENT ROW", None, "UNBOUNDED", "FOLLOWING"))),
    ], ids=["rows-frame", "first-value-running", "last-value-rest"])
    async def test_a_frame_snowflake_runs_stays_native(self, expression: str, call: type, frame: Optional[tuple]) -> None:
        (window,) = await _windows("snowflake", expression)
        assert isinstance(window.this, call), window.sql()
        assert not window.args.get("partition_by"), window.sql()
        assert _items(window) == [(AMOUNT, False, False)], window.sql()
        assert _frame(window) == frame, window.sql()

    @pytest.mark.parametrize("frame", [
        "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
        "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING",
        "RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING",
    ], ids=["offset-running", "rest", "offset-ahead", "running-ahead"])
    async def test_nth_value_over_another_range_frame_is_refused(self, frame: str) -> None:
        with pytest.raises(WindowFunctionError, match=r"(?s)(?=.*RANGE)(?=.*Snowflake)(?=.*ROWS)"):
            await _windows("snowflake", f"NTH_VALUE({AMOUNT}, 2) OVER (ORDER BY {AMOUNT} {frame})")


class TestSnowflakeMeasureWindows:
    async def test_measure_level_value_functions_are_rewritten_flat(self) -> None:
        body = {"population": "orders",
                "dimensions": [{"field": "orders.region", "alias": "r"}, {"field": "orders.ordered_at", "alias": "d"}],
                "metrics": [
                    {"metric": "LAST_VALUE(SUM(orders.amount)) OVER (PARTITION BY orders.region "
                               "ORDER BY orders.ordered_at)", "alias": "last"},
                    {"metric": "NTH_VALUE(SUM(orders.amount), {n}) OVER (PARTITION BY orders.region "
                               "ORDER BY orders.ordered_at)", "alias": "nth"},
                ],
                "variables": {"n": 2}}
        tree = await _tree("snowflake", body)
        windows = list(tree.find_all(exp.Window))
        assert not [w for w in windows if _refused_on_snowflake(w)], tree.sql(dialect="snowflake")
        for window in windows:
            nested = [n for n in window.find_all(exp.AggFunc, exp.Window) if n is not window and n is not window.this]
            assert not nested, window.sql(dialect="snowflake")
        (last,) = [w for w in windows if isinstance(w.this, exp.LastValue)]
        assert len(last.args["partition_by"]) == 2, last.sql()
        assert len(last.args["order"].expressions) == 1, last.sql()
        assert last.args["partition_by"][-1] == last.args["order"].expressions[0].this, last.sql()
        assert _frame(last) == ("ROWS", _WHOLE), last.sql()
        cases = [c for c in tree.find_all(exp.Case) if c.find(exp.NthValue) is not None]
        assert len(cases) == 1, tree.sql(dialect="snowflake")
        case = cases[0]
        guard = case.args["ifs"][0].this
        assert isinstance(guard, exp.GTE), case.sql()
        assert isinstance(guard.this.this, exp.Count), case.sql()
        nth = case.find(exp.NthValue)
        assert nth is not None, case.sql()
        assert nth.args["offset"].sql() == "2", case.sql()
        assert guard.expression.sql() == "2", case.sql()


class TestSnowflakeOrderless:
    @pytest.mark.parametrize(("expression", "frame"), [
        ("ROW_NUMBER() OVER (PARTITION BY orders.region)", None),
        ("RANK() OVER (PARTITION BY orders.region)", None),
        ("NTILE(2) OVER (PARTITION BY orders.region)", None),
        (f"LAG({AMOUNT}) OVER ()", None),
        ("FIRST_VALUE(orders.region) OVER (PARTITION BY orders.region)", ...),
        (f"SUM({AMOUNT}) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)", ("RANGE", _RUNNING)),
        (f"SUM({AMOUNT}) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
         ("ROWS", ("1", "PRECEDING", "CURRENT ROW", None))),
    ], ids=["row_number", "rank", "ntile", "lag", "first_value", "range-frame", "rows-frame"])
    async def test_a_window_snowflake_demands_an_order_for_orders_by_a_constant(self, expression: str, frame: Any) -> None:
        (window,) = await _windows("snowflake", expression)
        order = window.args.get("order")
        assert order is not None, window.sql()
        assert [type(o.this) for o in order.expressions] == [exp.Null], window.sql()
        if frame is not ...:
            assert _frame(window) == frame, window.sql()

    async def test_an_orderless_aggregate_with_no_frame_stays_native(self) -> None:
        (window,) = await _windows("snowflake", f"SUM({AMOUNT}) OVER (PARTITION BY orders.region)")
        assert window.args.get("order") is None, window.sql()
        assert window.args.get("spec") is None, window.sql()


class TestSnowflakeFilter:
    @pytest.mark.parametrize(("frame", "kept"), [("", None),
                                                  (" RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", ("RANGE", _RUNNING))],
                             ids=["default", "range"])
    async def test_a_filtered_aggregate_window_keeps_its_filter(self, frame: str, kept: Optional[tuple]) -> None:
        (window,) = await _windows("snowflake",
                                   f"SUM({AMOUNT}) FILTER (WHERE {AMOUNT} > 10) OVER (ORDER BY {AMOUNT}{frame})")
        assert isinstance(window.this, exp.Sum), window.sql()
        assert isinstance(window.this.this, exp.Case), window.sql()
        assert _items(window) == [(AMOUNT, False, False)], window.sql()
        assert _frame(window) == kept, window.sql()


# --------------------------------------------------------------------------- #
# BigQuery
# --------------------------------------------------------------------------- #
class TestBigQueryRangeNullPlacement:
    @pytest.mark.parametrize("expression", [
        f"SUM({AMOUNT}) OVER (ORDER BY {AMOUNT})",
        f"SUM({AMOUNT}) OVER (ORDER BY {AMOUNT} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        f"FIRST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT})",
        f"LAST_VALUE({AMOUNT}) OVER (ORDER BY {AMOUNT} DESC)",
        f"NTH_VALUE({AMOUNT}, 2) OVER (ORDER BY {AMOUNT})",
        f"SUM({AMOUNT}) FILTER (WHERE {AMOUNT} > 10) OVER (ORDER BY {AMOUNT})",
        f"SUM({AMOUNT}) FILTER (WHERE {AMOUNT} > 10) OVER (ORDER BY {AMOUNT} DESC "
        "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        f"SUM({AMOUNT}) OVER (ORDER BY {AMOUNT} NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
    ], ids=["sum-default", "sum-range", "first_value", "last_value-desc", "nth_value", "filter-default",
            "filter-range", "offset-bigquery-placement"])
    async def test_a_range_framed_window_writes_no_nulls_clause(self, expression: str) -> None:
        sql = await _sql("bigquery", raw("orders", expression))
        _assert_no_nulls_under_range(sql)
        written = re.search(r"RANGE BETWEEN (.+) AND (.+)\)$", expression)
        if written:
            (window,) = sqlglot.parse_one(sql, dialect="bigquery").find_all(exp.Window)
            frame = _frame(window)
            assert frame is not None, sql
            assert frame[0] == "RANGE", sql
            assert " ".join(b for b in frame[1] if b) == f"{written.group(1)} {written.group(2)}", sql

    @pytest.mark.parametrize(("direction", "keyed"), [
        ("", True), (" DESC", True), (" NULLS FIRST", False), (" DESC NULLS LAST", False),
    ], ids=["asc-default", "desc-default", "asc-nulls-first", "desc-nulls-last"])
    async def test_a_placement_differing_from_bigquerys_is_a_null_sort_key(self, direction: str, keyed: bool) -> None:
        (window,) = await _windows("bigquery", f"SUM({AMOUNT}) OVER (ORDER BY {AMOUNT}{direction})")
        items = window.args["order"].expressions
        assert [_null_key(i) for i in items] == ([True, False] if keyed else [False]), window.sql(dialect="bigquery")
        assert items[-1].this.sql(dialect="bigquery") == AMOUNT

    async def test_a_filtered_window_keeps_its_filter(self) -> None:
        (window,) = await _windows("bigquery", f"SUM({AMOUNT}) FILTER (WHERE {AMOUNT} > 10) OVER (ORDER BY {AMOUNT})")
        assert isinstance(window.this, exp.Sum), window.sql()
        assert isinstance(window.this.this, exp.Case), window.sql()
        assert [_null_key(i) for i in window.args["order"].expressions] == [True, False], window.sql()

    @pytest.mark.parametrize(("expression", "frame"), [
        (f"SUM({AMOUNT}) OVER (ORDER BY {AMOUNT} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)", ("ROWS", _RUNNING)),
        (f"RANK() OVER (ORDER BY {AMOUNT})", None),
        (f"RANK() OVER (ORDER BY {AMOUNT} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)", None),
        (f"LAG({AMOUNT}) OVER (ORDER BY {AMOUNT})", None),
    ], ids=["rows-frame", "rank", "rank-written-range", "lag"])
    async def test_a_window_with_no_range_frame_keeps_its_nulls_clause(self, expression: str,
                                                                      frame: Optional[tuple]) -> None:
        sql = await _sql("bigquery", raw("orders", expression))
        ((_, body),) = _over_clauses(sql)
        assert "NULLS LAST" in body.upper(), sql
        assert "CASE" not in body.upper(), sql
        (window,) = sqlglot.parse_one(sql, dialect="bigquery").find_all(exp.Window)
        assert _frame(window) == frame, sql

    async def test_an_offset_range_frame_needing_a_null_key_is_refused(self) -> None:
        with pytest.raises(WindowFunctionError, match=rf"(?s)(?=.*{re.escape(AMOUNT)})(?=.*BigQuery)"):
            await _windows("bigquery", f"SUM({AMOUNT}) OVER (ORDER BY {AMOUNT} RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)")

    async def test_a_measure_level_window_writes_no_nulls_clause_under_range(self) -> None:
        body = {"population": "orders", "dimensions": [{"field": "orders.ordered_at", "alias": "d"}],
                "metrics": [{"metric": "SUM(SUM(orders.amount)) OVER (ORDER BY orders.ordered_at)", "alias": "m"},
                            {"metric": "LAST_VALUE(SUM(orders.amount)) OVER (ORDER BY orders.ordered_at DESC)",
                             "alias": "l"}]}
        sql = await _sql("bigquery", body)
        _assert_no_nulls_under_range(sql)
        windows = list(sqlglot.parse_one(sql, dialect="bigquery").find_all(exp.Window))
        assert len(windows) == 2, sql
        for window in windows:
            assert [_null_key(i) for i in window.args["order"].expressions] == [True, False], sql


class TestBigQueryOrderless:
    async def test_an_orderless_range_frame_is_dropped(self) -> None:
        (window,) = await _windows("bigquery", f"SUM({AMOUNT}) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")
        assert window.args.get("spec") is None, window.sql()
        assert window.args.get("order") is None, window.sql()

    @pytest.mark.parametrize(("expression", "name"), [
        ("RANK() OVER (PARTITION BY orders.region)", "RANK"),
        ("NTILE(2) OVER (PARTITION BY orders.region)", "NTILE"),
        ("FIRST_VALUE(orders.region) OVER (PARTITION BY orders.region)", "FIRST_VALUE"),
        (f"LAG({AMOUNT}) OVER ()", "LAG"),
        (f"SUM({AMOUNT}) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "ROWS"),
    ], ids=["rank", "ntile", "first_value", "lag", "rows-frame"])
    async def test_an_orderless_window_bigquery_cannot_run_is_refused(self, expression: str, name: str) -> None:
        with pytest.raises(WindowFunctionError, match=rf"(?s)(?=.*{name})(?=.*BigQuery)(?=.*ORDER BY)"):
            await _windows("bigquery", expression)

    @pytest.mark.parametrize(("expression", "frame"), [
        ("ROW_NUMBER() OVER (PARTITION BY orders.region)", None),
        (f"SUM({AMOUNT}) OVER (PARTITION BY orders.region)", None),
        (f"SUM({AMOUNT}) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)", ("ROWS", _WHOLE)),
    ], ids=["row_number", "aggregate", "whole-rows-frame"])
    async def test_an_orderless_window_bigquery_runs_stays_native(self, expression: str, frame: Optional[tuple]) -> None:
        (window,) = await _windows("bigquery", expression)
        assert window.args.get("order") is None, window.sql()
        assert _frame(window) == frame, window.sql()


# --------------------------------------------------------------------------- #
# A window over a windowed field, through materialisation
# --------------------------------------------------------------------------- #
def _windowed_field_datasets() -> list:
    fields = [DatasetField(name="last_amt", datatype=DataType.INTEGER,
                           expression=ExpressionObject(sql="LAST_VALUE(amount) OVER (ORDER BY ordered_at)")),
              DatasetField(name="running", datatype=DataType.INTEGER,
                           expression=ExpressionObject(sql="SUM(amount) OVER (ORDER BY ordered_at DESC)"))]
    return [orders_dataset(fields=fields), customers_dataset()]


async def test_snowflake_window_over_a_windowed_field() -> None:
    tree = await _tree("snowflake", raw("orders", "NTH_VALUE(orders.last_amt, 2) OVER (ORDER BY orders.last_amt)"),
                       datasets=_windowed_field_datasets())
    windows = list(tree.find_all(exp.Window))
    assert len(windows) >= 2, tree.sql(dialect="snowflake")
    assert not [w.sql(dialect="snowflake") for w in windows if _refused_on_snowflake(w)]


async def test_bigquery_window_over_a_windowed_field() -> None:
    sql = await _sql("bigquery", raw("orders", "LAST_VALUE(orders.running) OVER (ORDER BY orders.running)"),
                     datasets=_windowed_field_datasets())
    assert len(_over_clauses(sql)) == 2, sql
    _assert_no_nulls_under_range(sql)


# --------------------------------------------------------------------------- #
# DuckDB: scenario "An orderless window on Snowflake" also names DuckDB
# --------------------------------------------------------------------------- #
async def test_duckdb_orderless_windows_treat_every_row_as_a_peer() -> None:
    async with window_engine("duckdb") as engine:
        await check_orderless_peers(engine)


async def test_duckdb_measure_nth_value_over_tied_cells() -> None:
    async with window_engine("duckdb") as engine:
        await check_measure_nth_value_over_ties(engine)
