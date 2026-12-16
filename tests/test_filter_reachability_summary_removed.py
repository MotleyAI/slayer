"""A plan carries no filter-reachability summary."""

from __future__ import annotations

import importlib

import pytest

from slayer.ir import planned
from slayer.ir.planned import PlannedQuery


def test_planned_query_has_no_summary_field() -> None:
    assert "filter_reachability" not in PlannedQuery.model_fields


def test_summary_model_is_gone() -> None:
    assert not hasattr(planned, "FilterReachability")
    assert "FilterReachability" not in planned.__all__


def test_summary_module_is_gone() -> None:
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("slayer.engine.population.filter_reachability")
