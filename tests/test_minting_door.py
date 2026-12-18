"""The one minting door: the prefixed base, else that with a suffix, distinct without case from every taken name."""

from __future__ import annotations

import importlib
import tracemalloc
from typing import Callable

import pytest

from slayer.core.models import SlayerDataset, declared_columns
from slayer.sql.dialects import DuckdbDialect
from slayer.sql.mode_a_variables import check_mode_a_placeholders
from slayer.sql.naming import windowed_column
from tests._dev2699_fixtures import DOOR, DOOR_MODULE, DS, f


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


def test_the_fitted_name_is_the_one_checked(mint: Callable[..., str]) -> None:
    def fit(name: str) -> str:
        return f"{name}_fit"

    first = mint("row_id", taken=[], fit=fit)
    assert first == "__slayer_row_id_fit"
    assert mint("row_id", taken=[first], fit=fit).casefold() != first.casefold()


def test_a_stand_in_against_a_long_word_costs_no_more_than_the_word() -> None:
    text = "SELECT * FROM t WHERE a = '" + "x" * 4000 + "' AND b = {v}"
    check_mode_a_placeholders(text, dialect=DuckdbDialect(), field="f")
    tracemalloc.start()
    try:
        check_mode_a_placeholders(text, dialect=DuckdbDialect(), field="f")
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    # Every prefix of the word would hold about 8 MB.
    assert peak < 2_000_000


_LONG = "w" * 60


def _windowed(*extra: str) -> SlayerDataset:
    return SlayerDataset(name="facts", source="facts", data_source=DS, primary_key=["id"],
                         fields=[f("id"), f(_LONG, expression="SUM(id) OVER (ORDER BY id)"), *map(f, extra)])


def test_a_fitted_window_column_is_distinct_from_a_field_spelled_like_it() -> None:
    fitted = windowed_column(_LONG, dataset=_windowed())
    assert len(fitted.encode()) <= 63
    dataset = _windowed(fitted)
    assert windowed_column(_LONG, dataset=dataset) not in declared_columns(dataset)
