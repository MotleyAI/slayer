"""The round-trip harvest (``tests/_slayer_sql_harvest.py``): with its env var set, a test running a query that does
not round-trip through the printer fails, named."""

from __future__ import annotations

import pytest

from tests._slayer_sql_harvest import ENV

INNER = '''
import slayer.lang
from tests._slayer_sql_fixtures import scott_engine

QUERY = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "count(emp.*)", "alias": "n"}]}


async def test_runs_a_query(tmp_path, monkeypatch):
    if STUB:
        monkeypatch.setattr(slayer.lang, "to_slayer_sql", lambda query: "SELECT nosuch FROM nowhere", raising=False)
    async with scott_engine("duckdb", tmp_path) as engine:
        assert (await engine.execute(QUERY)).data


async def test_runs_nothing():
    assert True
'''


def _run(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, *, harvest: bool, stub: bool) -> pytest.RunResult:
    if harvest:
        monkeypatch.setenv(ENV, "1")
    else:
        monkeypatch.delenv(ENV, raising=False)
    pytester.makeini("[pytest]\nasyncio_mode = auto\n")
    pytester.makepyfile(test_inner=f"STUB = {stub}\n{INNER}")
    return pytester.runpytest("-p", "tests._slayer_sql_harvest", "-p", "no:cacheprovider")


def test_an_unprintable_query_fails_its_test(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    result = _run(pytester, monkeypatch, harvest=True, stub=True)
    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines(["*test_inner.py::test_runs_a_query: SLayer SQL round trip failed*"])


def test_the_harvest_is_off_without_its_env_var(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch, harvest=False, stub=True).assert_outcomes(passed=2)


def test_a_printable_query_passes(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch, harvest=True, stub=False).assert_outcomes(passed=2)
