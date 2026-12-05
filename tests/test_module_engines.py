"""``entered``: a fixture-body generator's value, with the generator finished or closed on exit."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager

import pytest

from tests._module_engines import entered


def _body(log: list[str]) -> AsyncGenerator[int]:
    async def body() -> AsyncGenerator[int]:
        try:
            yield 1
            log.append("finished")
        finally:
            log.append("closed")

    return body()


async def _fail_inside(cm: AbstractAsyncContextManager[int]) -> None:
    async with cm:
        raise RuntimeError("boom")


async def test_a_clean_exit_finishes_the_body() -> None:
    log: list[str] = []
    async with entered(_body(log)) as value:
        assert value == 1
    assert log == ["finished", "closed"]


async def test_an_error_inside_closes_the_body_at_once() -> None:
    log: list[str] = []
    cm = entered(_body(log))
    with pytest.raises(RuntimeError, match="boom"):
        await _fail_inside(cm)
    assert log == ["closed"]
