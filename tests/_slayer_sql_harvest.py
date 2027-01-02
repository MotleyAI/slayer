"""With ``SLAYER_SQL_HARVEST`` set, every query a test runs successfully is round-tripped through the printer
(``lang/printer``); a test whose queries do not round-trip fails, naming each query's problem."""

from __future__ import annotations

import contextlib
import functools
import inspect
import os
import warnings
from collections.abc import Callable, Generator
from contextvars import ContextVar
from typing import Any

import pytest

from slayer.core import probes
from slayer.core.enums import Conformance
from slayer.core.ossie_conformance import parse_conformance
from slayer.core.query import SlayerQuery, query_list_entry
from slayer.core.warnings import NormalizationWarning
from slayer.engine.query_engine import SlayerQueryEngine
from tests._emitted_reparse_law import outside_execution
from tests._slayer_sql_roundtrip import printed_with_catalog, round_trip_problem

ENV = "SLAYER_SQL_HARVEST"
_inside: ContextVar[bool] = ContextVar("slayer_sql_harvest_inside", default=False)
#: Per active strict harvest, innermost last: whether a printed statement must also return its query's rows.
_compare_rows: list[bool] = []
_recorders: list[Callable[[str], None]] = []  # the active harvests, innermost last


def harvesting_now() -> bool:
    """Whether the harvest is round-tripping a query: a spy on engine internals ignores what it runs."""
    return _inside.get()


def _harvestable(arguments: dict[str, Any]) -> bool:
    """A run of query objects, not a saved query, refinement, plan or strict run, carrying no runtime-only row
    filters and no statement's typed placeholders (no JSON query holds either)."""
    query = arguments["query"]
    entries = query if isinstance(query, list) else [query]
    return (not isinstance(query, str) and arguments["refine"] is None and not arguments["explain"]
            and parse_conformance(arguments["conformance"]).conformance is Conformance.SLAYER
            and not any(isinstance(e, SlayerQuery) and (e.row_filters or e.statement_values) for e in entries))


def _selects(query: Any) -> bool:
    """Whether the final query selects a column: one selecting none has no SLayer SQL spelling."""
    final = query_list_entry(query[-1] if isinstance(query, list) else query)
    return not isinstance(final, SlayerQuery) or bool(final.dimensions or final.time_dimensions or final.metrics)


@contextlib.contextmanager
def harvesting(record: Callable[[str], None]) -> Generator[None]:
    """Round-trip each successful ``SlayerQueryEngine.execute`` while active, passing each problem to ``record``; a
    nested harvest takes the problems over until it ends."""
    _recorders.append(record)
    try:
        if len(_recorders) > 1:
            yield
        else:
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(SlayerQueryEngine, "execute", _harvested(SlayerQueryEngine.execute))
                yield
    finally:
        _recorders.pop()


@contextlib.contextmanager
def strict_round_trip(*, rows: bool = False) -> Generator[None]:
    """Every query run successfully inside the block round-trips (and, with ``rows``, its printed statement returns
    its rows), else the block fails naming each problem."""
    problems: list[str] = []
    _compare_rows.append(rows)
    try:
        with harvesting(problems.append):
            yield
    finally:
        _compare_rows.pop()
    assert not problems, "SLayer SQL round trip failed\n\n" + "\n\n".join(problems)


def _row_key(row: Any) -> str:
    return repr(row)


async def _rows_problem(engine: SlayerQueryEngine, query: Any, response: Any, arguments: dict[str, Any]) -> str | None:
    """Why the printed statement of ``query`` returns other rows than ``response``; ``None`` when it does not."""
    printed = await engine.execute_slayer_sql(await printed_with_catalog(engine, query), arguments["variables"],
                                              data_source=arguments["data_source"])
    want = [tuple(r[c] for c in response.columns) for r in response.data]
    got = [tuple(r[c] for c in printed.columns) for r in printed.data]
    final = query[-1] if isinstance(query, list) else query
    ordered = bool(final.get("order") if isinstance(final, dict) else getattr(final, "order", None))
    if (want if ordered else sorted(want, key=_row_key)) == (got if ordered else sorted(got, key=_row_key)):
        return None
    return f"the printed statement returns other rows\n--- native\n{want}\n--- statement\n{got}"


@contextlib.contextmanager
def paused() -> Generator[None]:
    """No problem inside the block reaches an enclosing harvest; a harvest nested in it still reports."""
    with harvesting(lambda _problem: None):
        yield


def _harvested(original: Callable[..., Any]) -> Callable[..., Any]:
    signature = inspect.signature(original)

    @functools.wraps(original)
    async def execute(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> Any:
        response = await original(self, *args, **kwargs)
        bound = signature.bind(self, *args, **kwargs)
        bound.apply_defaults()
        arguments = bound.arguments
        if _inside.get() or not _harvestable(arguments) or any(
                isinstance(w, NormalizationWarning) for w in response.warnings):  # it ran another query than its input
            return response
        token = _inside.set(True)
        try:
            # The test's warning records and telemetry stay its own.
            with outside_execution(), warnings.catch_warnings(), pytest.MonkeyPatch.context() as quiet:
                quiet.setattr(probes, "_listeners", ())
                warnings.simplefilter("ignore")
                # The wrapped execute itself: a test's spy on the engine sees only the test's own queries.
                problem = await round_trip_problem(self, arguments["query"], variables=arguments["variables"],
                                                   data_source=arguments["data_source"],
                                                   execute=functools.partial(original, self)) \
                    if _selects(arguments["query"]) else None
                if problem is None and _compare_rows and _compare_rows[-1] and _selects(arguments["query"]) \
                        and not arguments.get("dry_run"):
                    problem = await _rows_problem(self, arguments["query"], response, arguments)
        except Exception as exc:  # noqa: BLE001 — any failure of the round trip is the finding
            problem = f"{type(exc).__name__}: {exc}"
        finally:
            _inside.reset(token)
        if problem is not None:
            _recorders[-1](f"{arguments['query']!r}\n{problem}")
        return response

    return execute


class _Harvest:
    def __init__(self) -> None:
        self.problems: dict[str, list[str]] = {}
        self.unreported: dict[str, list[str]] = {}

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None) -> Generator[None, Any, Any]:
        if item.get_closest_marker("no_slayer_sql_harvest") is not None:
            return (yield)
        with harvesting(self.problems.setdefault(item.nodeid, []).append):
            result = yield
        left = self.problems.pop(item.nodeid, [])
        if left:
            self.unreported[item.nodeid] = left
        return result

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item: pytest.Item, call: pytest.CallInfo[None]) -> Generator[None, Any, Any]:
        report = yield
        if call.when == "call" and report.passed:
            recorded = self.problems.get(item.nodeid, [])
            problems = list(recorded)
            recorded.clear()  # cleared in place: teardown still records into it
            if problems:
                report.outcome = "failed"
                report.longrepr = f"{item.nodeid}: SLayer SQL round trip failed\n\n" + "\n\n".join(problems)
        return report

    def pytest_terminal_summary(self, terminalreporter: Any) -> None:
        for nodeid, problems in self.unreported.items():
            terminalreporter.write_line(f"{nodeid}: SLayer SQL round trip failed outside the test call\n"
                                        + "\n\n".join(problems))

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        if self.unreported:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_configure(config: pytest.Config) -> None:
    if os.environ.get(ENV):
        config.pluginmanager.register(_Harvest(), "slayer_sql_harvest")
