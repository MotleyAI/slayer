"""Every Mode-B library function and operator has executed cases with one meaning (spec: queries/scalar-functions › One meaning on every Tier-1 dialect; queries/list-functions › One meaning on every database with native lists)."""

from __future__ import annotations

import functools
import re
from collections.abc import Awaitable, Callable, Iterable
from typing import TypeVar

import pytest

from slayer.core.errors import SlayerError
from slayer.core.keys import SCALAR_SPECS
from tests._dev2120_fixtures import (
    EXEC_BACKENDS,
    LIST_COLUMNS,
    LIST_FUNCTIONS,
    NATIVE_LIST_DIALECTS,
    NEW_FUNCTIONS,
    NO_LIST_DATABASES,
    OSSIE_FUNCTIONS,
    REFUSED_FUNCTIONS,
    TIER1_DIALECTS,
    Case,
    _coercion_cases,
    _date_cases,
    _json_cases,
    _like_cases,
    _math_cases,
    _numeric_semantics_cases,
    _ossie_cases,
    _regex_cases,
    _returning_cases,
    _string_cases,
    contractors_engine,
    emit_contractors,
    patch_profile,
    emit_lib,
    lib_engine,
    library_cases,
    list_cases,
    required_names,
    run_case,
)
from tests._dev2457_fixtures import BACKENDS as WINDOW_BACKENDS
from tests._dev2457_fixtures import window_engine
from tests._dev2457_fixtures import run
from tests._dev2457_matrix import CASE_IDS as WINDOW_CASE_IDS
from tests._dev2457_matrix import CASES as WINDOW_CASES
from tests._dev2457_matrix import (
    DUCKDB_HOLISTIC,
    HOLISTIC,
    HOLISTIC_IDS,
    WindowCase,
    assert_typed_refusal,
    check_case,
    emit_window,
    holds_window,
    window_values,
)
from tests._failure_accumulator import FailureAccumulator
from tests._ossie_gate import DISPLAY

T = TypeVar("T", Case, WindowCase)

#: Emission runs on the server dialects only; every case executes on the in-process ones.
SERVER_DIALECTS = tuple(d for d in TIER1_DIALECTS if d not in EXEC_BACKENDS)
FAMILIES: dict[str, list[Case]] = {
    "string": _string_cases(), "math": _math_cases(), "date": _date_cases(), "like": _like_cases(),
    "regex": _regex_cases(), "json": _json_cases(), "returning": _returning_cases(), "coercion": _coercion_cases(),
    "numeric_semantics": _numeric_semantics_cases(), "ossie": _ossie_cases(),
}
CASES = [c for cases in FAMILIES.values() for c in cases]
CASE_IDS = [c.case_id for c in CASES]
LIST_CASES = list_cases()
LIST_CASE_IDS = [c.case_id for c in LIST_CASES]


def _families(cases: Iterable[T], *, key: Callable[[T], str]) -> dict[str, list[T]]:
    out: dict[str, list[T]] = {}
    for case in cases:
        out.setdefault(key(case), []).append(case)
    return out


LIST_FAMILIES = _families(LIST_CASES, key=lambda c: c.covers[0])
WINDOW_FAMILIES = _families(WINDOW_CASES, key=lambda c: c.case_id.split("|")[0])


async def _refusal(pending: Awaitable[object], *, error: type[Exception]) -> str:
    """The message of the ``error`` ``pending`` raises."""
    try:
        await pending
    except error as exc:
        return str(exc)
    raise AssertionError(f"did not raise {error.__name__}")


async def _each(cases: Iterable[T], *, dialect: str, check: Callable[..., Awaitable[None]]) -> None:
    """``check(case, dialect=…)`` for every case; every failing case is reported."""
    acc = FailureAccumulator()
    for case in cases:
        await acc.run(case_id=f"{case.case_id}::{dialect}", check=functools.partial(check, case, dialect=dialect))
    acc.assert_none()


def test_every_case_emits_on_every_server_dialect() -> None:
    assert set(EXEC_BACKENDS) == set(WINDOW_BACKENDS) == set(TIER1_DIALECTS) - set(SERVER_DIALECTS) == {"sqlite", "duckdb"}
    assert len(SERVER_DIALECTS) == len(TIER1_DIALECTS) - 2
    for families, everything in ((FAMILIES, library_cases()), (LIST_FAMILIES, LIST_CASES),
                                 (WINDOW_FAMILIES, WINDOW_CASES)):
        batched = [(c.case_id, d) for d in SERVER_DIALECTS for cases in families.values() for c in cases]
        assert sorted(batched) == sorted((c.case_id, d) for d in SERVER_DIALECTS for c in everything)


class TestRegistry:
    def test_case_ids_are_unique(self) -> None:
        assert len(set(CASE_IDS)) == len(CASE_IDS)

    def test_new_functions_are_registered(self) -> None:
        assert sorted(NEW_FUNCTIONS - set(SCALAR_SPECS)) == []

    def test_ossie_functions_are_registered(self) -> None:
        assert sorted(OSSIE_FUNCTIONS - set(SCALAR_SPECS)) == []

    @pytest.mark.parametrize("name", sorted(required_names()))
    def test_every_function_and_operator_has_cases(self, name: str) -> None:
        assert any(name in c.covers for c in [*CASES, *LIST_CASES]), f"no matrix case covers {name!r}"

    def test_every_registered_scalar_has_cases(self) -> None:
        covered = {n for c in [*CASES, *LIST_CASES] for n in c.covers}
        assert sorted(set(SCALAR_SPECS) - covered) == []


@pytest.fixture(scope="module", params=EXEC_BACKENDS)
async def engine(request):
    async with lib_engine(request.param) as e:
        yield e


@pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
async def test_executes(engine, case: Case) -> None:
    await run_case(engine, case)


#: Spellings that read a function without naming it.
_READS = {"json_value": r"\bjson_value\s*\(|->|\bjsonb?_extract\w*\s*\("}


async def _emits(case: Case, *, dialect: str) -> None:
    refused = {f for f in REFUSED_FUNCTIONS.get(dialect, frozenset())
               if f in case.covers or re.search(_READS.get(f, rf"\b{f}\s*\("), case.expr or "")}
    query = case.query()
    if not refused:
        await emit_lib(query, dialect=dialect)
        return
    msg = await _refusal(emit_lib(query, dialect=dialect), error=SlayerError)
    assert DISPLAY[dialect] in msg, msg
    assert all(name in msg for name in refused), msg


@pytest.mark.parametrize("dialect", SERVER_DIALECTS)
@pytest.mark.parametrize("family", sorted(FAMILIES))
async def test_emits(monkeypatch: pytest.MonkeyPatch, family: str, dialect: str) -> None:
    if dialect == "clickhouse":
        patch_profile(monkeypatch, version=(25, 12, 0))  # a time of day needs a known server
    await _each(FAMILIES[family], dialect=dialect, check=_emits)


class TestListRegistry:
    def test_list_case_ids_are_unique(self) -> None:
        assert len(set(LIST_CASE_IDS)) == len(LIST_CASE_IDS)

    def test_list_functions_are_registered(self) -> None:
        assert sorted(LIST_FUNCTIONS - set(SCALAR_SPECS)) == []

    @pytest.mark.parametrize("name", sorted(LIST_FUNCTIONS))
    def test_every_list_function_has_list_cases(self, name: str) -> None:
        assert any(name in c.covers for c in LIST_CASES), f"no list case covers {name!r}"


@pytest.fixture(scope="module")
async def duckdb_lists():
    async with contractors_engine("duckdb") as e:
        yield e


@pytest.fixture(scope="module")
async def sqlite_lists():
    async with contractors_engine("sqlite") as e:
        yield e


@pytest.mark.parametrize("case", LIST_CASES, ids=LIST_CASE_IDS)
async def test_list_case_executes_on_duckdb(duckdb_lists, case: Case) -> None:
    await run_case(duckdb_lists, case)


def _is_list_construct(case: Case) -> bool:
    """A list function applied to a list (``IS NULL`` and the TEXT meanings are not list constructs)."""
    return bool(LIST_FUNCTIONS & set(case.covers)) and any(c in case.expr for c in LIST_COLUMNS)


LIST_CONSTRUCTS = [c for c in LIST_CASES if _is_list_construct(c)]


@pytest.mark.parametrize("case", LIST_CONSTRUCTS, ids=[c.case_id for c in LIST_CONSTRUCTS])
async def test_list_case_refused_on_sqlite(sqlite_lists, case: Case) -> None:
    q = case.query()
    with pytest.raises(SlayerError) as info:
        await sqlite_lists.execute(q)
    msg = str(info.value)
    assert "SQLite" in msg, msg
    assert any(name in msg for name in LIST_FUNCTIONS & set(case.covers)), msg


@pytest.mark.parametrize("case", [c for c in LIST_CASES if not _is_list_construct(c)],
                         ids=lambda c: c.case_id)
async def test_non_list_constructs_execute_on_sqlite(sqlite_lists, case: Case) -> None:
    await sqlite_lists.execute(case.query())


async def _list_emits(case: Case, *, dialect: str) -> None:
    if dialect in NATIVE_LIST_DIALECTS or not _is_list_construct(case):
        await emit_contractors(case.query(), dialect=dialect)
        return
    msg = await _refusal(emit_contractors(case.query(), dialect=dialect), error=SlayerError)
    assert NO_LIST_DATABASES[dialect] in msg, msg


@pytest.mark.parametrize("dialect", SERVER_DIALECTS)
@pytest.mark.parametrize("family", sorted(LIST_FAMILIES))
async def test_list_case_emits(family: str, dialect: str) -> None:
    await _each(LIST_FAMILIES[family], dialect=dialect, check=_list_emits)


# --------------------------------------------------------------------------- #
# Window functions (spec: queries/window-functions › Every database runs the required windows or refuses
# with a typed error)
# --------------------------------------------------------------------------- #
def test_window_case_ids_are_unique() -> None:
    assert len(set(WINDOW_CASE_IDS)) == len(WINDOW_CASE_IDS)


def test_tier1_holds_the_emission_only_databases() -> None:
    assert {"snowflake", "bigquery"} <= set(TIER1_DIALECTS)


@pytest.fixture(scope="module", params=WINDOW_BACKENDS)
async def windows(request):
    async with window_engine(request.param) as e:
        yield request.param, e


@pytest.fixture(scope="module")
async def duckdb_windows():
    async with window_engine("duckdb") as e:
        yield e


@pytest.fixture(scope="module")
async def sqlite_windows():
    async with window_engine("sqlite") as e:
        yield e


@pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
async def test_the_matrix_executes(windows, case: WindowCase) -> None:
    backend, engine = windows
    await check_case(engine, case)
    sql = (await run(engine, case.body(), dry_run=True)).sql
    assert sql is not None
    assert holds_window(sql, dialect=backend), sql


async def _emits_a_window(case: WindowCase, *, dialect: str) -> None:
    sql = await emit_window(case, dialect=dialect)
    assert holds_window(sql, dialect=dialect), sql


@pytest.mark.parametrize("dialect", SERVER_DIALECTS)
@pytest.mark.parametrize("family", sorted(WINDOW_FAMILIES))
async def test_the_matrix_emits_a_window(family: str, dialect: str) -> None:
    await _each(WINDOW_FAMILIES[family], dialect=dialect, check=_emits_a_window)


@pytest.mark.parametrize("expression", DUCKDB_HOLISTIC, ids=["median", "percentile_cont"])
async def test_a_holistic_aggregate_where_the_database_windows_it(duckdb_windows, expression: str) -> None:
    got = await window_values(duckdb_windows, "orders", expression)
    assert {k: float(v) for k, v in got.items()} == dict.fromkeys(range(1, 8), 40.0)


@pytest.mark.parametrize(("expression", "function"), HOLISTIC, ids=HOLISTIC_IDS)
async def test_a_holistic_aggregate_where_the_database_does_not(sqlite_windows, expression: str, function: str) -> None:
    await assert_typed_refusal(sqlite_windows, "orders", expression, function, "SQLite")
