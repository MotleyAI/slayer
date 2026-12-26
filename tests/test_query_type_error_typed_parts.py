"""Spec: lang/entry-point › A refusal of a statement names its place and its fix in SQL — a ``QueryTypeError``'s typed
remedy and location keep its native text byte for byte and survive pickling."""

from __future__ import annotations

import itertools
import pickle
from typing import Any

import pytest

import slayer.engine.query_engine  # noqa: F401 — loads every module defining a family
from slayer.core import errors

SUMMARY = "The check refuses this."
REFERENCES = [errors.RemedyReference(native="emp.job")]
#: Families with a constructor of their own, each with arguments it takes.
BESPOKE: dict[str, dict[str, Any]] = {
    "ArrayAggUnsupportedError": {"database": "sqlite"},
    "DuplicateMetricNameError": {"name": "n", "occurrences": ["emp.n", "dept.n"]},
    "_RetiredCanonicalAliasShadowsFieldError": {"expression": "sum(sal)", "canonical": "sal_sum", "dataset": "emp"},
}
#: Their text today, byte for byte.
BESPOKE_TEXT = {
    "ArrayAggUnsupportedError": "ArrayAggUnsupportedError: ARRAY_AGG is not supported on sqlite: it cannot hold SQL's "
                                "ARRAY_AGG value (NULL elements, NULL over no rows).\n  suggestion: collect(x) is the "
                                "list aggregate that runs on sqlite: its distinct non-NULL values, sorted.",
    "DuplicateMetricNameError": "DuplicateMetricNameError: The metric name is declared more than once.\n  at metric "
                                "'n'\n  occurrences: ['emp.n', 'dept.n']",
    "_RetiredCanonicalAliasShadowsFieldError": "_RetiredCanonicalAliasShadowsFieldError: The canonical alias "
                                               "'sal_sum' shadows a source field on dataset 'emp'.\n  at metric "
                                               "'sum(sal)'",
}


def _families() -> list[type[errors.QueryTypeError]]:
    found, pending = [], [errors.QueryTypeError]
    while pending:
        for sub in pending.pop().__subclasses__():
            found.append(sub)
            pending.append(sub)
    return sorted({f for f in found if not f.__name__.startswith("_") or f.__name__ in BESPOKE},
                  key=lambda f: f.__name__)


FAMILIES = _families()
GENERIC = [f for f in FAMILIES if f.__name__ not in BESPOKE]


def _typed(name: str) -> Any:
    return getattr(errors, name)


def _samples() -> list[tuple[Any, Any]]:
    """Each remedy kind beside a location kind, every kind of both used."""
    remedies, parts = list(_typed("RemedyKind")), list(_typed("PartKind"))
    count = max(len(remedies), len(parts))
    return list(zip(itertools.islice(itertools.cycle(remedies), count), itertools.islice(itertools.cycle(parts), count)))


def _round_trip(error: errors.QueryTypeError) -> errors.QueryTypeError:
    return pickle.loads(pickle.dumps(error))  # noqa: S301 — our own object


@pytest.mark.parametrize("family", GENERIC, ids=lambda f: f.__name__)
def test_a_typed_remedy_and_location_render_the_native_text(family: type[errors.QueryTypeError]) -> None:
    remedy, part = _typed("Remedy"), _typed("QueryPart")
    for remedy_kind, part_kind in _samples():
        error = family(summary=SUMMARY, remedies=[remedy(kind=remedy_kind, references=REFERENCES)],
                       part=part(kind=part_kind, name="x", index=0))
        assert isinstance(error.suggestion, str)
        assert error.suggestion
        assert isinstance(error.location, str)
        assert error.location
        assert str(error) == f"{family.__name__}: {SUMMARY}\n  at {error.location}\n  suggestion: {error.suggestion}"


@pytest.mark.parametrize("family", GENERIC, ids=lambda f: f.__name__)
def test_free_text_still_renders_as_today(family: type[errors.QueryTypeError]) -> None:
    error = family(summary=SUMMARY, location="here", suggestion="Do that.")
    assert str(error) == f"{family.__name__}: {SUMMARY}\n  at here\n  suggestion: Do that."
    assert getattr(error, "remedies") == []
    assert getattr(error, "part") is None


@pytest.mark.parametrize("family", GENERIC, ids=lambda f: f.__name__)
def test_typed_fields_survive_pickling(family: type[errors.QueryTypeError]) -> None:
    remedy, part = _typed("Remedy"), _typed("QueryPart")
    remedy_kind, part_kind = _samples()[0]
    error = family(summary=SUMMARY, remedies=[remedy(kind=remedy_kind, references=REFERENCES)],
                   part=part(kind=part_kind, name="x", stage="s", index=2))
    back = _round_trip(error)
    assert type(back) is family
    assert str(back) == str(error)
    assert getattr(back, "remedies") == getattr(error, "remedies")
    assert getattr(back, "part") == getattr(error, "part")


@pytest.mark.parametrize("name", BESPOKE)
def test_a_bespoke_family_carries_typed_fields_through_pickling(name: str) -> None:
    family = next(f for f in FAMILIES if f.__name__ == name)
    error = family(**BESPOKE[name])
    assert str(error) == BESPOKE_TEXT[name]
    back = _round_trip(error)
    assert str(back) == str(error)
    assert getattr(back, "remedies") == getattr(error, "remedies")
    assert getattr(back, "part") == getattr(error, "part")


def test_every_family_is_covered() -> None:
    assert {f.__name__ for f in FAMILIES} >= {"TimeAxisError", "PartitionKeyError", "PositionTypingError",
                                              *BESPOKE}
