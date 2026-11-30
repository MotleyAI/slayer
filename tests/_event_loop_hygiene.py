"""No implicit main-thread event loop: pytest-asyncio would otherwise create one that a later ``asyncio.run`` orphans,
unclosed, failing whichever leak-checking test collects it."""

from __future__ import annotations

import asyncio

import pytest


@pytest.hookimpl(tryfirst=True)
def pytest_configure() -> None:
    asyncio.set_event_loop(None)
