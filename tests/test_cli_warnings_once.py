"""Each warning SLayer emits reaches the CLI operator as one line.

Spec: cli/commands › The CLI prints each warning once.
"""

from __future__ import annotations

import io
import json
import warnings
from collections.abc import AsyncIterator
from contextlib import redirect_stderr
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import slayer.cli
from slayer.core import deprecation
from slayer.core.warnings import SlayerTimeZoneUndeclaredWarning, TimeZoneUndeclaredWarning
from slayer.storage.engine_view import EngineStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import PYTHON_WARNING_FORM, CliResult, python_warning_display, run_cli_in_process
from tests._cli_shop import build_shop_storage
from tests._deprecated_input_helpers import CROSS, mode, orders_engine

WARNING_PREFIX = "warning: "
ZONED = json.dumps({"population": "orders", "metrics": ["sum(orders.order_total)"],
                    "dimensions": ["date_trunc('month', orders.ordered_at)"], "time_zone": "America/New_York"})
NO_ZONE = "has no source time zone"
BROADCAST = "broadcast across"


class LibraryWarning(UserWarning):
    """A warning class no SLayer module defines."""


def lines_with(text: str, needle: str) -> list[str]:
    return [line for line in text.splitlines() if needle.lower() in line.lower()]


def one_line(text: str, needle: str) -> str:
    found = lines_with(text, needle)
    assert len(found) == 1, text
    return found[0]


def python_form(text: str) -> list[str]:
    return [line for line in text.splitlines() if PYTHON_WARNING_FORM.search(line)]


def warnings_on_one_line() -> Any:
    return getattr(deprecation, "warnings_on_one_line")()


def dry_run(store: str, body: str = ZONED) -> CliResult:
    with python_warning_display():
        result = run_cli_in_process(["query", body, "--storage", store, "--dry-run"])
    assert result.returncode == 0, result.stderr
    return result


@pytest.fixture
def shop_store(tmp_path: Path) -> str:
    return build_shop_storage(tmp_path)


@pytest.fixture
async def cross_store() -> AsyncIterator[str]:
    """A store whose ``CROSS`` query broadcasts a customers metric across ``orders.status``."""
    async with orders_engine() as engine:
        storage = engine.storage
        assert isinstance(storage, EngineStorage)
        inner = storage.inner
        assert isinstance(inner, YAMLStorage)
        yield inner.base_dir


def test_a_warning_that_is_not_a_deprecation_prints_once_as_one_line(shop_store: str) -> None:
    result = dry_run(shop_store)
    line = one_line(result.stderr, NO_ZONE)
    assert line.startswith(WARNING_PREFIX), result.stderr
    assert python_form(result.stderr) == [], result.stderr


def test_a_warning_whose_two_channels_word_it_differently_prints_once(cross_store: str) -> None:
    with python_warning_display():
        result = run_cli_in_process(["query", json.dumps(mode(CROSS, "broadcast")), "--storage", cross_store])
    assert result.returncode == 0, result.stderr
    line = one_line(result.stderr, BROADCAST)
    assert line.startswith(f"{WARNING_PREFIX}metric 'cm' (at "), result.stderr
    assert python_form(result.stderr) == [], result.stderr


def test_a_warning_on_no_response_prints_as_one_line(tmp_path: Path) -> None:
    """``datasets list`` skips a stored model that does not load, with a SLayer warning and no query response."""
    store = Path(build_shop_storage(tmp_path))
    document = store / "semantic_models" / "shop" / "orders.dataset.yaml"
    document.write_text(document.read_text(encoding="utf-8").replace("  source: orders\n",
                                                                     "  source: orders\n  zzz_unknown: 1\n", 1),
                        encoding="utf-8")
    with python_warning_display():
        result = run_cli_in_process(["datasets", "--storage", str(store), "list"])
    assert result.returncode == 0, result.stderr
    line = one_line(result.stderr, "cannot be loaded")
    assert line.startswith(WARNING_PREFIX), result.stderr
    assert python_form(result.stderr) == [], result.stderr


def test_a_library_warning_keeps_python_form(shop_store: str, monkeypatch: pytest.MonkeyPatch) -> None:
    printed = slayer.cli._print_query_warnings
    emitted: tuple[tuple[str, type[Warning]], ...] = (("a library deprecation", FutureWarning),
                                                      ("a library advisory", LibraryWarning))

    def warn_then_print(result: Any) -> None:
        for text, kind in emitted:  # by variable, so Python's echoed source line does not hold the text
            warnings.warn(text, kind, stacklevel=1)
        printed(result)

    monkeypatch.setattr(slayer.cli, "_print_query_warnings", warn_then_print)
    result = dry_run(shop_store)
    for needle, category in (("a library deprecation", "FutureWarning"), ("a library advisory", "LibraryWarning")):
        line = one_line(result.stderr, needle)
        assert f"{category}: {needle}" in line, result.stderr
        assert PYTHON_WARNING_FORM.search(line), result.stderr
    assert not any(line.startswith("Deprecated: a library") for line in result.stderr.splitlines()), result.stderr


def test_identical_response_warnings_print_once() -> None:
    payload = TimeZoneUndeclaredWarning(dataset="orders", field="ordered_at", time_zone="America/New_York")
    err = io.StringIO()
    with warnings_on_one_line(), redirect_stderr(err):
        slayer.cli._print_query_warnings(SimpleNamespace(warnings=[payload, payload.model_copy()]))
    assert err.getvalue().splitlines() == [f"{WARNING_PREFIX}{payload.human_message()}"]


def test_a_warning_shown_as_a_python_warning_is_not_printed_again() -> None:
    payload = TimeZoneUndeclaredWarning(dataset="orders", field="ordered_at", time_zone="America/New_York")
    err = io.StringIO()
    with python_warning_display(), warnings_on_one_line(), redirect_stderr(err):
        warnings.warn(SlayerTimeZoneUndeclaredWarning(payload), stacklevel=1)
        slayer.cli._print_query_warnings(SimpleNamespace(warnings=[payload]))
    assert err.getvalue().splitlines() == [f"{WARNING_PREFIX}{payload.human_message()}"]
