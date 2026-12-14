"""The pg demo server's setup failure follows the required-live policy."""

from pathlib import Path

import pytest

from tests.integration import _pg_serve_helpers
from tests.integration._live_env import REQUIRE_LIVE_ENV


def _broken_demo(**_: object) -> None:
    raise RuntimeError("no demo")


def _outcome(tmp_path: Path) -> BaseException:
    """How starting the server ends: a skip or a failure, caught so neither ends the calling test."""
    try:
        _pg_serve_helpers.start_pg_demo_server(token=None, base_dir=str(tmp_path))
    except (pytest.fail.Exception, pytest.skip.Exception) as raised:
        return raised
    raise AssertionError("the demo server started")


@pytest.fixture
def broken_demo(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    monkeypatch.setattr(_pg_serve_helpers, "prepare_demo_storage", _broken_demo)
    return monkeypatch


def test_a_required_live_run_fails_when_the_demo_cannot_start(broken_demo: pytest.MonkeyPatch, tmp_path: Path) -> None:
    broken_demo.setenv(REQUIRE_LIVE_ENV, "1")
    raised = _outcome(tmp_path)
    assert isinstance(raised, pytest.fail.Exception), type(raised)
    assert "Jaffle Shop demo unavailable" in str(raised)


def test_an_optional_run_skips_when_the_demo_cannot_start(broken_demo: pytest.MonkeyPatch, tmp_path: Path) -> None:
    broken_demo.delenv(REQUIRE_LIVE_ENV, raising=False)
    raised = _outcome(tmp_path)
    assert isinstance(raised, pytest.skip.Exception), type(raised)
    assert "Jaffle Shop demo unavailable" in str(raised)
