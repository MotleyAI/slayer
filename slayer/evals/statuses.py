"""How assertion results decide a trial, trial results a case, and case results an eval."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

Status = Literal["pass", "fail", "error"]


def trial_status(assertions: Sequence[Status]) -> Status:
    """``fail`` on any failure, else ``error`` on any ungraded assertion, else ``pass``."""
    if "fail" in assertions:
        return "fail"
    return "error" if "error" in assertions else "pass"


def case_status(trials: Sequence[Status], *, min_pass_count: int) -> Status:
    """``pass`` at ``min_pass_count`` passes; ``error`` when nothing was graded or errors could have made the count."""
    passes, errors = trials.count("pass"), trials.count("error")
    if passes >= min_pass_count:
        return "pass"
    if passes + trials.count("fail") == 0 or passes + errors >= min_pass_count:
        return "error"
    return "fail"


def eval_status(cases: Sequence[Status]) -> Status:
    """``pass`` when every case result passed, ``error`` when every one is an error, else ``fail``."""
    if all(c == "pass" for c in cases):
        return "pass"
    return "error" if all(c == "error" for c in cases) else "fail"
