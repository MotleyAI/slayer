"""Reading Mode-B text costs the same on every pyparsing release: linear work, today's depth and chain limits."""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable, Iterator
from typing import Any, Optional

import pytest

from slayer.core import syntax
from slayer.core.syntax import MAX_NESTING, parse_expr

#: Today's limits at recursion limit 1000 (Python 3.11, 3.12 and 3.14 measure the same).
NESTED_PARENS = 32
NESTED_CALLS = 29
NESTED_CASES = 26
NESTED_COALESCES = 25
NOT_CHAIN = 800
OR_CHAIN = 800
MINUS_CHAIN = 800
POW_CHAIN = 400
CONCAT_CHAIN = 400
#: Operand attempts at size 2n may exceed twice those at size n by this much.
SLACK = 4
#: Operand attempts past which a reading at size n counts as runaway.
BUDGET = 1000
#: Seconds a fresh-stack reading may take before it counts as hung.
HANG_SECONDS = 60

MIXED_TERMS = ("a::int = 1", "a::int is null", "a::int::text = b::text", "a in (1, 2)", "a between 1 and 2",
               "a::text like 'x%'")


def nested_parens(n: int) -> str:
    return "(" * n + "a" + ")" * n


def nested_calls(n: int) -> str:
    return "abs(" * n + "a" + ")" * n


def nested_cases(n: int) -> str:
    return "case when a then " * n + "1" + " end" * n


def nested_coalesces(n: int) -> str:
    return "coalesce(a, " * n + "0" + ")" * n


def chain(op: str, operand: str = "a") -> Callable[[int], str]:
    return lambda n: f" {op} ".join([operand] * n)


def mixed(n: int) -> str:
    """Casts with comparisons, ``IN``, ``BETWEEN`` and ``LIKE``, joined by alternating ``AND`` / ``OR``."""
    text = MIXED_TERMS[0]
    for i in range(1, n):
        text += f" {'and' if i % 2 else 'or'} {MIXED_TERMS[i % len(MIXED_TERMS)]}"
    return text


@pytest.fixture
def default_recursion_limit() -> Iterator[None]:
    """Python's default limit, which an imported library (jedi) may have raised."""
    before = sys.getrecursionlimit()
    sys.setrecursionlimit(1000)
    yield
    sys.setrecursionlimit(before)


def read_on_a_fresh_stack(text: str) -> Any:
    """``parse_expr(text)`` in a new thread, so the frames below the test do not count against the limit."""
    box: dict[str, Any] = {}

    def run() -> None:
        try:
            box["parsed"] = parse_expr(text)
        except BaseException as e:  # noqa: BLE001 — re-raised in the caller's thread
            box["error"] = e

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout=HANG_SECONDS)
    if thread.is_alive():
        pytest.fail(f"reading {text[:60]!r}… took over {HANG_SECONDS} s")
    if "error" in box:
        raise box["error"]
    return box["parsed"]


class _OverBudget(Exception):
    pass


def operand_attempts(text: str, *, budget: int) -> Optional[int]:
    """How many times reading ``text`` tries the operand element; ``None`` once it passes ``budget``."""
    try:
        return _count_operand_attempts(text, budget=budget)
    except _OverBudget:
        return None


def _count_operand_attempts(text: str, *, budget: int) -> int:
    count = 0

    def tried(*_args: Any) -> None:
        nonlocal count
        count += 1
        if count > budget:
            raise _OverBudget

    operand = syntax._PRIMARY
    saved = operand.debug, operand.debugActions
    operand.set_debug_actions(tried, lambda *_args: None, lambda *_args: None)
    syntax._read.cache_clear()
    try:
        parse_expr(text)
    finally:
        operand.debug, operand.debugActions = saved
    return count


# --------------------------------------------------------------------------- #
# Work grows linearly with nesting and chain length
# --------------------------------------------------------------------------- #

LINEAR_SHAPES = [
    pytest.param(nested_parens, 8, id="nested-parentheses"),
    pytest.param(nested_calls, 8, id="nested-calls"),
    pytest.param(chain("+"), 8, id="plus"),
    pytest.param(chain("-"), 8, id="minus"),
    pytest.param(chain("*"), 8, id="times"),
    pytest.param(chain("/"), 8, id="divide"),
    pytest.param(chain("%"), 8, id="modulo"),
    pytest.param(chain("**"), 8, id="power"),
    pytest.param(chain("||"), 8, id="concat"),
    pytest.param(lambda n: "a" + " -> 'k'" * (n - 1) + " ->> 'k'", 8, id="json-arrows"),
    pytest.param(lambda n: "- " * n + "a", 8, id="unary-minus"),
    pytest.param(lambda n: "a" + "::int" * n, 8, id="casts"),
    pytest.param(chain("and"), 8, id="and"),
    pytest.param(chain("or"), 8, id="or"),
    pytest.param(lambda n: "not " * n + "a", 8, id="not"),
    pytest.param(chain("and", "a > 1"), 8, id="and-of-comparisons"),
    pytest.param(chain("or", "a = 1"), 8, id="or-of-comparisons"),
    pytest.param(mixed, len(MIXED_TERMS), id="mixed"),
]


@pytest.mark.parametrize(("shape", "n"), LINEAR_SHAPES)
def test_operand_attempts_grow_linearly(shape: Callable[[int], str], n: int) -> None:
    small = operand_attempts(shape(n), budget=BUDGET)
    assert small is not None, f"more than {BUDGET} operand attempts reading {shape(n)!r}"
    assert small >= 1, "the operand element was never tried: the counter is not hooked on it"
    large = operand_attempts(shape(2 * n), budget=2 * small + SLACK)
    assert large is not None, f"more than 2 * {small} + {SLACK} operand attempts reading {shape(2 * n)!r}"


def test_the_counter_is_restored_after_counting() -> None:
    operand_attempts("a + 1", budget=BUDGET)
    assert not syntax._PRIMARY.debug


# --------------------------------------------------------------------------- #
# Deep nesting at the default recursion limit
# --------------------------------------------------------------------------- #


@pytest.mark.usefixtures("default_recursion_limit")
@pytest.mark.parametrize("text", [
    pytest.param(nested_parens(NESTED_PARENS), id="parentheses"),
    pytest.param(nested_calls(NESTED_CALLS), id="calls"),
    pytest.param(nested_cases(NESTED_CASES), id="case"),
    pytest.param(nested_coalesces(NESTED_COALESCES), id="coalesce"),
])
def test_deep_nesting_reads_at_the_default_recursion_limit(text: str) -> None:
    assert read_on_a_fresh_stack(text) is not None


@pytest.mark.usefixtures("default_recursion_limit")
def test_parentheses_past_the_nesting_limit_are_refused() -> None:
    assert MAX_NESTING == NESTED_PARENS
    too_deep = nested_parens(NESTED_PARENS + 1)
    with pytest.raises(ValueError, match=f"parentheses nest more than {NESTED_PARENS} deep"):
        read_on_a_fresh_stack(too_deep)


# --------------------------------------------------------------------------- #
# Long operator chains at the default recursion limit
# --------------------------------------------------------------------------- #


@pytest.mark.usefixtures("default_recursion_limit")
@pytest.mark.parametrize("text", [
    pytest.param("not " * NOT_CHAIN + "a", id="not"),
    pytest.param(" or ".join(f"a = {i}" for i in range(OR_CHAIN)), id="or-of-comparisons"),
    pytest.param("- " * MINUS_CHAIN + "a", id="unary-minus"),
    pytest.param(chain("**", "2")(POW_CHAIN), id="power"),
    pytest.param(chain("||", "'a'")(CONCAT_CHAIN), id="concat"),
])
def test_long_chains_read_at_the_default_recursion_limit(text: str) -> None:
    assert read_on_a_fresh_stack(text) is not None


# --------------------------------------------------------------------------- #
# A dangling operator
# --------------------------------------------------------------------------- #

DANGLING = [
    ("abs(a AND)", "syntax error at column 10, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 AND )", "FILTER (WHERE …) needs a condition."),
    ("a AND", "unexpected end of expression at column 6."),
    ("abs(a OR)", "syntax error at column 9, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 OR )", "FILTER (WHERE …) needs a condition."),
    ("a OR", "unexpected end of expression at column 5."),
    ("abs(a +)", "syntax error at column 8, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 + )", "FILTER (WHERE <condition>) is missing its ')'."),
    ("a +", "unexpected end of expression at column 4."),
    ("abs(a *)", "syntax error at column 8, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 * )", "FILTER (WHERE <condition>) is missing its ')'."),
    ("a *", "unexpected end of expression at column 4."),
    ("abs(a **)", "syntax error at column 9, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 ** )", "FILTER (WHERE <condition>) is missing its ')'."),
    ("a **", "unexpected end of expression at column 5."),
    ("abs(a ||)", "syntax error at column 9, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 || )", "FILTER (WHERE <condition>) is missing its ')'."),
    ("a ||", "unexpected end of expression at column 5."),
    ("abs(a =)", "syntax error at column 8, near ')'."),
    ("sum(a) FILTER (WHERE a > 1 = )", "FILTER (WHERE <condition>) is missing its ')'."),
    ("a =", "unexpected end of expression at column 4."),
    ("a and", "unexpected end of expression at column 6."),
]


@pytest.mark.parametrize(("text", "detail"), DANGLING)
def test_a_dangling_operator_keeps_todays_message(text: str, detail: str) -> None:
    with pytest.raises(ValueError) as caught:
        parse_expr(text)
    assert str(caught.value) == f"Invalid Mode-B expression {text!r}: {detail}"
