"""The round-trip harvest (``tests/_slayer_sql_harvest.py``): with its env var set, a test running a query that does
not round-trip through the printer fails, named."""

from __future__ import annotations

import pytest

from tests._slayer_sql_harvest import ENV, paused

INNER = '''
import slayer.lang
from tests._slayer_sql_fixtures import scott_engine

QUERY = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "count(emp.*)", "alias": "n"}]}


async def test_runs_a_query(tmp_path, monkeypatch):
    if STUB:
        monkeypatch.setattr(slayer.lang, "to_slayer_sql", lambda query, catalog=None: "SELECT nosuch FROM nowhere", raising=False)
    async with scott_engine("duckdb", tmp_path) as engine:
        assert (await engine.execute(QUERY)).data


async def test_runs_nothing():
    assert True
'''


NESTED = '''
from tests._slayer_sql_fixtures import scott_engine
from tests._slayer_sql_harvest import harvesting

QUERY = {"population": "emp", "dimensions": ["emp.deptno"]}


async def test_runs_inside_a_second_harvest(tmp_path):
    problems = []
    with harvesting(problems.append):
        async with scott_engine("duckdb", tmp_path) as engine:
            assert (await engine.execute(QUERY)).data
    assert problems == []
'''

TEARDOWN = '''
import pytest
import slayer.lang
from tests._slayer_sql_fixtures import scott_engine

QUERY = {"population": "emp", "dimensions": ["emp.deptno"]}


@pytest.fixture
async def runs_at_teardown(tmp_path, monkeypatch):
    yield
    monkeypatch.setattr(slayer.lang, "to_slayer_sql", lambda query, catalog=None: "SELECT nosuch FROM nowhere", raising=False)
    async with scott_engine("duckdb", tmp_path) as engine:
        await engine.execute(QUERY)


async def test_passes(runs_at_teardown):
    assert True
'''


NORMALISED = '''
import slayer.lang
from tests._slayer_sql_fixtures import scott_engine

QUERY = {"population": "emp", "metrics": ["emp.job", {"metric": "count(emp.*)", "alias": "n"}]}


async def test_runs_a_normalised_query(tmp_path, monkeypatch):
    monkeypatch.setattr(slayer.lang, "to_slayer_sql", lambda query, catalog=None: "SELECT nosuch FROM nowhere", raising=False)
    async with scott_engine("duckdb", tmp_path) as engine:
        assert (await engine.execute(QUERY)).data
'''

MARKED = '''
import pytest
import slayer.lang
from tests._slayer_sql_fixtures import scott_engine

QUERY = {"population": "emp", "dimensions": ["emp.deptno"]}


@pytest.mark.no_slayer_sql_harvest
async def test_opts_out(tmp_path, monkeypatch):
    monkeypatch.setattr(slayer.lang, "to_slayer_sql", lambda query, catalog=None: "SELECT nosuch FROM nowhere", raising=False)
    async with scott_engine("duckdb", tmp_path) as engine:
        assert (await engine.execute(QUERY)).data
'''

SPIED = '''
from tests._slayer_sql_fixtures import scott_engine

QUERY = {"population": "emp", "dimensions": ["emp.deptno"]}


async def test_a_spy_sees_its_own_run(tmp_path, monkeypatch):
    async with scott_engine("duckdb", tmp_path) as engine:
        seen = []
        real = engine.execute

        async def spy(query, **kwargs):
            seen.append(query)
            return await real(query, **kwargs)

        monkeypatch.setattr(engine, "execute", spy)
        assert (await engine.execute(QUERY)).data
    assert seen == [QUERY]
'''


def _run(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, *, harvest: bool, stub: bool = False,
         source: str | None = None) -> pytest.RunResult:
    if harvest:
        monkeypatch.setenv(ENV, "1")
    else:
        monkeypatch.delenv(ENV, raising=False)
    pytester.makeini("[pytest]\nasyncio_mode = auto\nmarkers =\n    no_slayer_sql_harvest: opt out\n")
    pytester.makepyfile(test_inner=source or f"STUB = {stub}\n{INNER}")
    with paused():  # the inner session's queries are not this session's
        return pytester.runpytest("-p", "tests._slayer_sql_harvest", "-p", "no:cacheprovider")


def test_an_unprintable_query_fails_its_test(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run(pytester, monkeypatch, harvest=True, stub=True)
    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines(["*test_inner.py::test_runs_a_query: SLayer SQL round trip failed*"])


def test_the_harvest_is_off_without_its_env_var(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch, harvest=False, stub=True).assert_outcomes(passed=2)


def test_a_printable_query_passes(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch, harvest=True, stub=False).assert_outcomes(passed=2)


def test_a_second_harvest_inside_the_first_runs(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch, harvest=True, source=NESTED).assert_outcomes(passed=1)


def test_a_teardown_problem_fails_the_session(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run(pytester, monkeypatch, harvest=True, source=TEARDOWN)
    assert result.ret == pytest.ExitCode.TESTS_FAILED
    result.stdout.fnmatch_lines(["*test_inner.py::test_passes: SLayer SQL round trip failed outside the test call*"])


@pytest.mark.parametrize("source", [NORMALISED, MARKED, SPIED], ids=["normalised input", "marker", "instance spy"])
def test_a_run_the_harvest_leaves_alone_passes(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
                                               source: str) -> None:
    _run(pytester, monkeypatch, harvest=True, source=source).assert_outcomes(passed=1)


STRICT = '''
import slayer.lang
from tests._slayer_sql_fixtures import scott_engine
from tests._slayer_sql_harvest import strict_round_trip

QUERY = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "count(emp.*)", "alias": "n"}]}


async def test_strict(tmp_path, monkeypatch):
    if STUB:
        monkeypatch.setattr(slayer.lang, "to_slayer_sql", lambda query, catalog=None: "SELECT nosuch FROM nowhere", raising=False)
    async with scott_engine("duckdb", tmp_path) as engine:
        with strict_round_trip(rows=True):
            assert (await engine.execute(QUERY)).data
'''


@pytest.mark.parametrize(("stub", "passed"), [(False, 1), (True, 0)], ids=["printable", "unprintable"])
def test_a_strict_round_trip_fails_its_block_without_the_env_var(pytester: pytest.Pytester,
                                                                 monkeypatch: pytest.MonkeyPatch, stub: bool,
                                                                 passed: int) -> None:
    result = _run(pytester, monkeypatch, harvest=False, source=f"STUB = {stub}\n{STRICT}")
    result.assert_outcomes(passed=passed, failed=1 - passed)
