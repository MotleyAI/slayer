"""Module-scoped engines for read-only tests: built under ``checked_setup()``, live on the module's loop."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager
from typing import TypeVar

import pytest

from tests._checked_setup import checked_setup

T = TypeVar("T")

#: Tests reading a module-scoped engine run on the module's loop.
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")


@contextlib.asynccontextmanager
async def checked(cm: AbstractAsyncContextManager[T]) -> AsyncGenerator[T]:
    """Enter ``cm`` under the laws; release it on exit."""
    async with contextlib.AsyncExitStack() as stack:
        with checked_setup():
            value = await stack.enter_async_context(cm)
        yield value


@contextlib.asynccontextmanager
async def entered(body: AsyncGenerator[T]) -> AsyncGenerator[T]:
    """A fixture-body generator's one value; the generator finishes on exit, or is closed on an error."""
    async with contextlib.aclosing(body):
        async for value in body:
            yield value
