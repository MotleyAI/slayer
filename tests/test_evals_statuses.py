"""evals/grading: how assertion results decide the trial, the case and the eval."""

from __future__ import annotations

import pytest

from slayer.evals.statuses import case_status, eval_status, trial_status


@pytest.mark.parametrize(("assertions", "expected"), [
    (["fail", "pass"], "fail"),
    (["fail", "error"], "fail"),
    (["pass", "error"], "error"),
    (["pass", "pass"], "pass"),
])
def test_trial_status(assertions: list[str], expected: str) -> None:
    assert trial_status(assertions) == expected


@pytest.mark.parametrize(("trials", "min_pass_count", "expected"), [
    (["pass", "fail", "pass"], 2, "pass"),
    (["pass", "fail", "fail"], 2, "fail"),
    (["pass", "error", "fail"], 2, "error"),
    (["error", "error", "error"], 2, "error"),
    (["error"], 1, "error"),
    (["pass", "fail", "fail"], 1, "pass"),
    (["fail", "fail", "error"], 2, "fail"),
])
def test_case_status(trials: list[str], min_pass_count: int, expected: str) -> None:
    assert case_status(trials, min_pass_count=min_pass_count) == expected


@pytest.mark.parametrize(("cases", "expected"), [
    (["pass", "fail"], "fail"),
    (["pass", "error"], "fail"),
    (["error", "error"], "error"),
    (["pass", "pass"], "pass"),
])
def test_eval_status(cases: list[str], expected: str) -> None:
    assert eval_status(cases) == expected
