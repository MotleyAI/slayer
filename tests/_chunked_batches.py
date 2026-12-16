"""Batched matrix cases in chunks: one query per chunk, a failing chunk re-runs each of its cases alone."""

from __future__ import annotations

import functools
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from tests._failure_accumulator import FailureAccumulator


async def run_chunked(*, check: Callable[..., Awaitable[Any]], case_ids: Sequence[str], size: int | None = None) -> None:
    """``check(indices=…)`` over chunks of ``size`` cases (all at once when None); fails listing every failing case."""
    acc = FailureAccumulator()
    step = size or max(len(case_ids), 1)
    for start in range(0, len(case_ids), step):
        indices = list(range(start, min(start + step, len(case_ids))))
        await acc.run_batch(batch=functools.partial(check, indices=indices),
                            cases={case_ids[i]: functools.partial(check, indices=[i]) for i in indices})
    acc.assert_none()
