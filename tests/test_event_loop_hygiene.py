"""An async test, then a sync ``asyncio.run``, leaves no unclosed event loop for a later leak check."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]

_TESTS = '''
import asyncio
import gc

import pytest


async def test_async_first():
    pass


def test_sync_asyncio_run():
    asyncio.run(asyncio.sleep(0))


@pytest.mark.filterwarnings("error::ResourceWarning", "error::pytest.PytestUnraisableExceptionWarning")
def test_leak_check():
    gc.collect()
'''


def _run(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, *plugins: str) -> pytest.RunResult:
    monkeypatch.setenv("PYTHONPATH", str(_REPO_ROOT))
    pytester.makeini("[pytest]\nasyncio_mode = auto\nasyncio_default_fixture_loop_scope = function\n")
    pytester.makepyfile(test_scenario=_TESTS)
    return pytester.runpytest_subprocess("-p", "no:cacheprovider", "-p", "no:xdist", *plugins)


@pytest.mark.skipif(sys.version_info >= (3, 14), reason="3.14's asyncio creates no implicit loop to leak")
def test_the_scenario_leaks_without_the_plugin(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch).assert_outcomes(passed=2, failed=1)


def test_the_plugin_leaves_no_loop_to_leak(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(pytester, monkeypatch, "-p", "tests._event_loop_hygiene").assert_outcomes(passed=3)
