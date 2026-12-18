"""The one minting door: the prefixed base, else that with a suffix, distinct without case from every taken name."""

from __future__ import annotations

import importlib
from typing import Callable

import pytest

from tests._dev2699_fixtures import DOOR, DOOR_MODULE


@pytest.fixture
def mint() -> Callable[..., str]:
    return getattr(importlib.import_module(DOOR_MODULE), DOOR)


def test_a_free_base_is_the_prefixed_base(mint: Callable[..., str]) -> None:
    assert mint("row_id", taken=[]) == "__slayer_row_id"
    assert mint("row_id", taken=["row_id", "amount"]) == "__slayer_row_id"


def test_a_taken_base_gets_a_suffix(mint: Callable[..., str]) -> None:
    name = mint("row_id", taken=["__slayer_row_id"])
    assert name.startswith("__slayer_row_id")
    assert name != "__slayer_row_id"


def test_a_taken_base_and_suffix_get_another(mint: Callable[..., str]) -> None:
    taken: list[str] = []
    for _ in range(4):
        taken.append(mint("row_id", taken=taken))
    assert len({n.casefold() for n in taken}) == 4
    assert all(n.startswith("__slayer_row_id") for n in taken)


def test_names_compare_without_case(mint: Callable[..., str]) -> None:
    name = mint("row_id", taken=["__SLAYER_ROW_ID"])
    assert name.casefold() != "__slayer_row_id"
    assert mint("row_id", taken=["__Slayer_Row_Id", name.upper()]).casefold() not in {"__slayer_row_id",
                                                                                         name.casefold()}


def test_the_door_is_pure(mint: Callable[..., str]) -> None:
    taken = ["__slayer_w_running", "running"]
    assert mint("w_running", taken=taken) == mint("w_running", taken=list(reversed(taken)))
