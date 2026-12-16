"""The recorded-query check: it records deprecations, and every other warning gate still applies inside it."""

from __future__ import annotations

import warnings
from collections.abc import Awaitable, Callable
from typing import Any, ClassVar

import pytest

from tests import _upgrade_corpus
from tests._upgrade_corpus import Corpus, OnlineChecks

_KEY = "memory:recorded"
_ROWS = [{"n": 1}]


class _Checks(OnlineChecks):
    corpus: ClassVar[Corpus] = Corpus.model_construct(expected={_KEY: {"rows": _ROWS}})


def _run_warning(warning: Warning) -> Callable[..., Awaitable[list[dict[str, Any]]]]:
    async def run(*_args: Any) -> list[dict[str, Any]]:
        warnings.warn(warning, stacklevel=1)
        return _ROWS

    return run


async def test_a_deprecation_in_a_stored_memory_query_fails_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_upgrade_corpus, "run", _run_warning(FutureWarning("deprecated spelling")))
    checks = _Checks()
    with pytest.raises(AssertionError):
        await checks.test_recorded_query_returns_the_release_rows(None, _KEY)


async def test_an_error_filtered_warning_still_fails_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_upgrade_corpus, "run", _run_warning(RuntimeWarning("coroutine 'f' was never awaited")))
    checks = _Checks()
    with pytest.raises(RuntimeWarning, match="never awaited"):
        await checks.test_recorded_query_returns_the_release_rows(None, _KEY)
