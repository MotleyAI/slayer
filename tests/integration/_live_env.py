"""Environment skips that CI's key-gated workflows turn into failures, so a green run means the suite ran."""

import os
from typing import NoReturn

import pytest

REQUIRE_LIVE_ENV = "SLAYER_REQUIRE_LIVE_ENV"


def skip_unavailable(reason: str) -> NoReturn:
    """Skip for a missing environment (Docker, a service that never became ready); fail when it is required."""
    if os.environ.get(REQUIRE_LIVE_ENV) == "1":
        pytest.fail(f"{reason} ({REQUIRE_LIVE_ENV}=1)", pytrace=False)
    pytest.skip(reason)
