"""The retired shadowing error resolves under both names with one deprecation per lookup."""

from __future__ import annotations

import warnings
from collections.abc import Callable, Generator
from contextlib import contextmanager

import pytest

import slayer.core.errors as errors
from slayer.core.errors import NameCollisionError

NAMES = ("CanonicalAliasShadowsFieldError", "CanonicalAliasShadowsColumnError")


@contextmanager
def _one_deprecation() -> Generator[None]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield
    future = [w for w in caught if issubclass(w.category, FutureWarning)]
    assert len(future) == 1, [str(w.message) for w in future]
    assert "SLayer 3.0" in str(future[0].message)


def _from_import(name: str) -> type:
    namespace: dict[str, type] = {}
    exec(f"from slayer.core.errors import {name} as cls", namespace)  # noqa: S102
    return namespace["cls"]


LOOKUPS: dict[str, Callable[[str], type]] = {
    "from-import": _from_import,
    "attribute": lambda name: getattr(errors, name),
}


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize("lookup", list(LOOKUPS))
def test_each_lookup_warns_once(name: str, lookup: str) -> None:
    with _one_deprecation():
        cls = LOOKUPS[lookup](name)
    assert issubclass(cls, NameCollisionError)


def _resolve(name: str) -> type:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        return getattr(errors, name)


def test_both_names_are_one_class() -> None:
    field, column = (_resolve(n) for n in NAMES)
    assert field is column


def _caught_by(exc: Exception, cls: type[Exception]) -> bool:
    try:
        raise exc
    except cls:
        return True
    except Exception:  # noqa: BLE001
        return False


@pytest.mark.parametrize("caught_as", NAMES)
def test_an_instance_is_caught_under_either_name(caught_as: str) -> None:
    exc = _resolve(NAMES[0])(expression="sum(amount)", canonical="amount_sum", dataset="orders")
    assert all(isinstance(exc, _resolve(n)) for n in NAMES)
    assert _caught_by(exc, _resolve(caught_as))
