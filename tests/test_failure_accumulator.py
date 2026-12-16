"""The failure accumulator behind batched matrix tests: one failure never hides another."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from tests._failure_accumulator import FailureAccumulator


def _case(name: str, ran: list[str], *, error: type[Exception] | None = None) -> Callable[[], None]:
    def check() -> None:
        ran.append(name)
        if error is not None:
            raise error(f"{name} broke")
    return check


def _async_case(name: str, ran: list[str], *, error: type[Exception] | None = None) -> Callable[[], object]:
    async def check() -> None:
        _case(name, ran, error=error)()
    return check


async def test_every_case_runs_after_a_failure() -> None:
    ran: list[str] = []
    acc = FailureAccumulator()
    for name in "abc":
        await acc.run(case_id=name, check=_case(name, ran, error=AssertionError if name == "b" else None))
    assert ran == ["a", "b", "c"]
    assert [case_id for case_id, _ in acc.failures] == ["b"]


async def test_every_failing_case_is_reported_with_its_message() -> None:
    ran: list[str] = []
    acc = FailureAccumulator()
    await acc.run(case_id="first", check=_async_case("first", ran, error=AssertionError))
    await acc.run(case_id="second", check=_case("second", ran))
    await acc.run(case_id="third", check=_async_case("third", ran, error=ValueError))
    assert [case_id for case_id, _ in acc.failures] == ["first", "third"]
    with pytest.raises(AssertionError) as raised:
        acc.assert_none()
    for text in ("first", "first broke", "third", "ValueError", "third broke"):
        assert text in str(raised.value)
    assert "second" not in str(raised.value)


async def test_no_failure_passes() -> None:
    acc = FailureAccumulator()
    await acc.run(case_id="a", check=_case("a", []))
    acc.assert_none()


async def test_a_failing_batch_reruns_each_case_alone() -> None:
    ran: list[str] = []
    acc = FailureAccumulator()
    await acc.run_batch(
        batch=_case("batch", ran, error=AssertionError),
        cases={"a": _case("a", ran), "b": _async_case("b", ran, error=AssertionError)},
    )
    assert ran == ["batch", "a", "b"]
    assert [case_id for case_id, _ in acc.failures] == ["b"]
    assert "b broke" in acc.failures[0][1]


async def test_a_batch_failing_only_as_a_batch_is_reported() -> None:
    ran: list[str] = []
    acc = FailureAccumulator()
    await acc.run_batch(batch=_case("batch", ran, error=AssertionError),
                        cases={"a": _case("a", ran), "b": _case("b", ran)})
    [(case_id, message)] = acc.failures
    assert "a" in case_id
    assert "b" in case_id
    assert "batch broke" in message


async def test_a_passing_batch_runs_no_case_alone() -> None:
    ran: list[str] = []
    acc = FailureAccumulator()
    await acc.run_batch(batch=_async_case("batch", ran), cases={"a": _case("a", ran), "b": _case("b", ran)})
    assert ran == ["batch"]
    acc.assert_none()
