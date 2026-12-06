"""Batched matrix tests: run every case, collect every failure, assert none at the end."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from typing import Any


class FailureAccumulator:
    """Runs checks (sync or async) without stopping at the first failure."""

    def __init__(self) -> None:
        self.failures: list[tuple[str, str]] = []

    @staticmethod
    async def _call(check: Callable[[], Any]) -> str | None:
        """None when ``check`` passes, else its failure as text."""
        try:
            result = check()
            if inspect.isawaitable(result):
                await result
        except Exception as exc:  # noqa: BLE001 — every failure is collected
            return f"{type(exc).__name__}: {exc}"
        return None

    async def run(self, *, case_id: str, check: Callable[[], Any]) -> None:
        message = await self._call(check)
        if message is not None:
            self.failures.append((case_id, message))

    async def run_batch(self, *, batch: Callable[[], Any], cases: Mapping[str, Callable[[], Any]]) -> None:
        """Run ``batch``; when it fails, run each case alone and record the failing ones.

        A batch failing while every case passes alone is recorded against all its cases."""
        message = await self._call(batch)
        if message is None:
            return
        before = len(self.failures)
        for case_id, check in cases.items():
            await self.run(case_id=case_id, check=check)
        if len(self.failures) == before:
            self.failures.append((f"batch of {', '.join(cases)}", message))

    def assert_none(self) -> None:
        assert not self.failures, "\n\n".join(f"{case_id}:\n{message}" for case_id, message in self.failures)
