"""``skip_unavailable``: a skip locally, a failure where CI requires the live environment."""

import pytest

from tests.integration._live_env import REQUIRE_LIVE_ENV, skip_unavailable


@pytest.mark.parametrize("value", [None, "0", ""])
def test_a_missing_environment_skips_unless_required(monkeypatch: pytest.MonkeyPatch, value: str | None) -> None:
    if value is None:
        monkeypatch.delenv(REQUIRE_LIVE_ENV, raising=False)
    else:
        monkeypatch.setenv(REQUIRE_LIVE_ENV, value)
    with pytest.raises(pytest.skip.Exception, match="Docker not available"):
        skip_unavailable("Docker not available")


def test_a_missing_environment_fails_when_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(REQUIRE_LIVE_ENV, "1")
    with pytest.raises(pytest.fail.Exception, match=f"Docker not available.*{REQUIRE_LIVE_ENV}=1"):
        skip_unavailable("Docker not available")
