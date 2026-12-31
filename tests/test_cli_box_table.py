"""Spec: cli/commands › Query output as a box table."""

from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from slayer.cli import _print_box
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.engine.query_engine import SlayerResponse
from slayer.engine.response_meta import FieldMetadata, ResponseAttributes
from tests._cli_inprocess import run_cli_in_process
from tests._cli_shop import build_shop_storage

BY_STATUS = json.dumps({"population": "orders", "dimensions": ["orders.status"], "metrics": ["sum(orders.order_total)"],
                        "order": [{"field": "orders.status", "direction": "asc"}]})
PLAIN = ["orders.status | orders.order_total_sum", "------------- | ----------------------", "open | 647.33",
         "paid | 193000.0", "", "2 row(s)"]
BOXED = [
    "┌───────────────┬────────────────────────┐",
    "│ orders.status │ orders.order_total_sum │",
    "├───────────────┼────────────────────────┤",
    "│ open          │                 647.33 │",
    "│ paid          │               193000.0 │",
    "└───────────────┴────────────────────────┘",
    "2 row(s)",
]


def _response(*rows: dict[str, Any], **kwargs: Any) -> SlayerResponse:
    return SlayerResponse(data=list(rows), **kwargs)


class _Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def _lines(response: SlayerResponse, *, terminal_width: int | None = None) -> list[str]:
    """The box printed off a terminal, or on one of ``terminal_width``."""
    out = io.StringIO() if terminal_width is None else _Terminal()
    with pytest.MonkeyPatch.context() as patch, redirect_stdout(out):
        patch.setenv("COLUMNS", str(terminal_width or 20))
        _print_box(response)
    return out.getvalue().splitlines()


# --------------------------------------------------------------------------- #
# Which format prints
# --------------------------------------------------------------------------- #
@pytest.fixture
def shop(tmp_path: Path) -> str:
    return build_shop_storage(tmp_path)


@pytest.fixture
def on_terminal(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Runs ``slayer query`` with standard output a terminal."""

    def run(*args: str) -> list[str]:
        terminal = _Terminal()
        with monkeypatch.context() as patch:
            patch.setenv("COLUMNS", "100")
            patch.setattr("tests._cli_inprocess.redirect_stdout", lambda _out: redirect_stdout(terminal))
            result = run_cli_in_process(["query", *args])
        assert result.returncode == 0, result.stderr
        return terminal.getvalue().splitlines()

    return run


def _piped(*args: str) -> list[str]:
    result = run_cli_in_process(["query", *args])
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def test_the_default_stays_the_plain_table(shop: str, on_terminal: Any) -> None:
    assert _piped(BY_STATUS, "--storage", shop) == PLAIN
    assert on_terminal(BY_STATUS, "--storage", shop) == PLAIN


def test_box_prints_on_a_terminal_and_piped(shop: str, on_terminal: Any) -> None:
    assert on_terminal(BY_STATUS, "--storage", shop, "--format", "box") == BOXED
    assert _piped(BY_STATUS, "--storage", shop, "--format", "box") == BOXED


def test_a_statement_prints_as_a_box(shop: str) -> None:
    statement = "SELECT sum(order_total) AS total FROM orders"
    assert _piped("--sql", statement, "--storage", shop, "--format", "box")[3] == "│ 193647.33 │"


def test_a_plan_is_never_boxed(shop: str) -> None:
    plan = _piped(BY_STATUS, "--storage", shop, "--explain")
    assert "Query Plan:" in plan
    assert _piped(BY_STATUS, "--storage", shop, "--explain", "--format", "box") == plan


def test_no_rows(shop: str) -> None:
    none = json.dumps({"population": "orders", "dimensions": ["orders.status"], "filters": ["orders.status = 'x'"]})
    assert _piped(none, "--storage", shop, "--format", "box") == ["No results."]


def test_formatted_numbers_stay_right_aligned(shop: str) -> None:
    lines = _piped(BY_STATUS, "--storage", shop, "--format", "box", "--formatted")
    assert lines[3:5] == ["│ open          │                $647.33 │", "│ paid          │               $193.00K │"]


# --------------------------------------------------------------------------- #
# Cells
# --------------------------------------------------------------------------- #
def test_null_is_blank_and_keeps_a_number_column_right() -> None:
    lines = _lines(_response({"name": None, "n": None}, {"name": "x", "n": Decimal("60.00")}))
    assert lines[3:5] == ["│      │       │", "│ x    │ 60.00 │"]


def test_only_numbers_go_right() -> None:
    lines = _lines(_response({"a_flag": True, "a_code": "7", "a_count": 7}))
    assert lines[3] == "│ true   │ 7      │       7 │"


def test_decimals_keep_their_digits() -> None:
    lines = _lines(_response({"a": Decimal("300.00"), "b": Decimal("60.00")}))
    assert lines[3] == "│ 300.00 │ 60.00 │"


def test_equal_column_names_by_position() -> None:
    response = SlayerResponse(data=[{"x": 2}], columns=["x", "x"], rows=[["one", 2]])
    assert _lines(response)[3] == "│ one │ 2 │"


@pytest.mark.parametrize(("text", "cells"), [
    pytest.param("東京", 4, id="wide"),
    pytest.param("cafe\u0301", 4, id="combining accent"),
])
def test_wide_and_zero_width_characters(text: str, cells: int) -> None:
    lines = _lines(_response({"city": text}, {"city": "x" * 6}))
    assert lines[3] == f"│ {text}{' ' * (6 - cells)} │"


def test_control_characters_are_written_as_escapes() -> None:
    lines = _lines(_response({"a": "one\ntwo\t\x1b[31m"}))
    assert len(lines) == 6
    assert lines[3] == "│ one\\ntwo\\t\\x1b[31m │"


def test_bidi_and_line_separator_characters_are_written_as_escapes() -> None:
    lines = _lines(_response({"a": "x\N{RIGHT-TO-LEFT OVERRIDE}y\N{LINE SEPARATOR}z\N{LEFT-TO-RIGHT ISOLATE}", "n": 1}))
    assert lines[3] == "│ x\\u202ey\\u2028z\\u2066 │ 1 │"


def test_bidi_marks_are_written_as_escapes() -> None:
    text = "a\N{LEFT-TO-RIGHT MARK}b\N{RIGHT-TO-LEFT MARK}c\N{ARABIC LETTER MARK}d"
    assert _lines(_response({"a": text, "n": 1}))[3] == "│ a\\u200eb\\u200fc\\u061cd │ 1 │"


def test_an_emoji_joiner_is_kept() -> None:
    assert "\N{ZERO WIDTH JOINER}" in _lines(_response({"a": "\N{MAN}\N{ZERO WIDTH JOINER}\N{WOMAN}"}))[3]


def test_a_line_break_in_a_name_is_written_as_an_escape() -> None:
    lines = _lines(_response({"a\nb": "x"}))
    assert len(lines) == 6
    assert lines[1] == "│ a\\nb │"


def test_display_formats_apply_by_column() -> None:
    currency = NumberFormat(type=NumberFormatType.CURRENCY, precision=2)
    response = _response({"total": 7}, {"total": None},
                         attributes=ResponseAttributes(metrics={"total": FieldMetadata(format=currency)}))
    assert _lines(response.displayed())[3:5] == ["│ $7.00 │", "│       │"]


# --------------------------------------------------------------------------- #
# Narrow terminals
# --------------------------------------------------------------------------- #
def test_a_number_in_a_text_column_is_never_cut() -> None:
    response = _response({"v": 1234567890123456789}, {"v": "waiting for a very long approval"})
    lines = _lines(response, terminal_width=20)
    assert lines[3] == "│ 1234567890123456789 │"
    assert lines[4] == "│ waiting for a very… │"


def test_long_text_columns_shrink_together() -> None:
    lines = _lines(_response({"a": "x" * 200, "b": "y" * 30, "c": "short"}), terminal_width=60)
    assert lines[3] == f"│ {'x' * 21}… │ {'y' * 21}… │ short │"


def test_long_text_is_cut_only_on_a_terminal() -> None:
    response = _response({"id": 1, "note": "word " * 40})
    lines = _lines(response, terminal_width=40)
    assert {len(line) for line in lines[:-1]} == {40}
    assert lines[3].endswith("… │")
    assert "…" not in "".join(_lines(response))


def test_a_wide_character_is_not_cut_in_half() -> None:
    assert _lines(_response({"city": "東" * 20}), terminal_width=20)[3] == f"│ {'東' * 7}…  │"


def test_numbers_and_names_are_never_cut() -> None:
    row = {"warehouses.total_revenue": 12345678901234567890, "warehouses.note": "n" * 50}
    lines = _lines(_response(row), terminal_width=20)
    assert lines[1] == "│ warehouses.total_revenue │ warehouses.note │"
    assert lines[3] == f"│     12345678901234567890 │ {'n' * 14}… │"
