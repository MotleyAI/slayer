"""Spec: aggregations/functional-form › The close match ignores letter case; models/extended-metadata › An error lists no
hidden member; queries/saved-measures › A close match of another case; and ``slayer.core.names``' one guess helper."""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest
import pytest_asyncio

from slayer.core import names
from slayer.core.errors import UnknownFunctionError, UnknownReferenceError
from slayer.core.syntax import metric_dependency_problems
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_suggestion_fixtures import Shop, shop_engine

LOOP = pytest.mark.asyncio(loop_scope="module")


def close_match(*, name: str, candidates: list[str]) -> Optional[str]:
    return getattr(names, "close_match")(name=name, candidates=candidates)


def did_you_mean(*, name: str, candidates: list[str]) -> Optional[str]:
    return getattr(names, "did_you_mean")(name=name, candidates=candidates)


# --------------------------------------------------------------------------- #
# The one guess helper
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("name", "candidates", "guess"), [
    ("SUMM", ["sum", "avg", "count"], "sum"),
    ("DATEPART", ["date_part", "date_add", "date_diff"], "date_part"),
    ("ordrs", ["Orders", "customers"], "Orders"),
    ("ORDERS", ["orders"], "orders"),
    ("ABCDE", ["abcxy"], "abcxy"),
], ids=["upper", "upper-underscore", "declared spelling", "only case", "at the cutoff"])
def test_the_guess_ignores_case_and_keeps_the_declared_spelling(name: str, candidates: list[str], guess: str) -> None:
    assert close_match(name=name, candidates=candidates) == guess


@pytest.mark.parametrize(("name", "candidates"), [
    ("zzzz", ["orders", "customers"]), ("ABCD", ["abxy"]), ("orders", []),
], ids=["far", "below the cutoff", "no candidates"])
def test_no_guess_below_the_cutoff(name: str, candidates: list[str]) -> None:
    assert close_match(name=name, candidates=candidates) is None
    assert did_you_mean(name=name, candidates=candidates) is None


def test_the_guess_text() -> None:
    assert did_you_mean(name="ordrs", candidates=["orders", "customers"]) == "Did you mean 'orders'?"


def test_a_saved_metrics_unknown_peer_is_guessed_ignoring_case() -> None:
    problems = metric_dependency_problems([("revenue", "sum(amount)"), ("m", "REVENU * 2")])
    assert problems[0] is None
    assert problems[1] is not None
    assert "Did you mean 'revenue'?" in problems[1]


# --------------------------------------------------------------------------- #
# The JSON route
# --------------------------------------------------------------------------- #
@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine("duckdb", tmp_path_factory.mktemp("guess_shop")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def hidden_shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine("duckdb", tmp_path_factory.mktemp("guess_hidden"), Shop(hidden=True)) as engine:
        yield engine


async def _refused(engine: SlayerQueryEngine, query: dict[str, Any], kind: type[Exception]) -> Any:
    with pytest.raises(kind) as raised:
        await engine.execute(query)
    return raised.value


@LOOP
@pytest.mark.parametrize(("metric", "name", "guess"), [
    ("SUMM(orders.price)", "SUMM", "sum"),
    ("DATEPART('month', orders.ordered_at)", "DATEPART", "date_part"),
], ids=["SUMM", "DATEPART"])
async def test_the_unknown_function_guess_ignores_case(shop: SlayerQueryEngine, metric: str, name: str,
                                                       guess: str) -> None:
    error = await _refused(shop, {"population": "orders", "metrics": [metric]}, UnknownFunctionError)
    assert error.name == name
    assert f"Did you mean '{guess}'?" in str(error)


@LOOP
async def test_a_dotted_name_of_another_case_is_guessed(shop: SlayerQueryEngine) -> None:
    error = await _refused(shop, {"population": "customers", "dimensions": ["customers.REGON"]},
                           UnknownReferenceError)
    assert "customers" in str(error)
    assert "Did you mean 'region'?" in str(error)


def _listed(error: UnknownReferenceError) -> str:
    """The error's text without its guess."""
    return re.sub(r"Did you mean '[^']*'\?", "", str(error))


@LOOP
async def test_a_hidden_member_is_guessed_never_listed(hidden_shop: SlayerQueryEngine) -> None:
    guessed = await _refused(hidden_shop, {"population": "orders", "dimensions": ["orders.cots"]},
                             UnknownReferenceError)
    assert "Did you mean 'cost'?" in str(guessed)
    unguessed = await _refused(hidden_shop, {"population": "orders", "dimensions": ["orders.nosuch"]},
                               UnknownReferenceError)
    for error in (guessed, unguessed):
        listed = _listed(error)
        assert "order_total" in listed, listed
        assert re.search(r"\bcost\b", listed) is None, listed
        assert "internal_margin" not in listed, listed


@LOOP
async def test_a_hidden_metric_stays_queryable_by_name(hidden_shop: SlayerQueryEngine) -> None:
    response = await hidden_shop.execute({"population": "orders", "metrics": ["orders.internal_margin"]})
    assert response.data == [{"orders.internal_margin": 85.5}]
