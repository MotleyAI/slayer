"""The strict binding's ``filters`` list: at most one entry, each judged at row 1 before the count at row 2.

Spec: queries/ossie-l3-binding › Only Ossie's query shape is admitted; Errors are Ossie's, in Ossie's order.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest

from slayer.core import errors
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2217_fixtures import fixture_engine, rows, strict, strict_error

REVENUE = "orders.total_revenue"
BY_REGION: dict[str, Any] = {"dimensions": ["customers.region"], "metrics": [REVENUE]}
#: Ossie §8, in precedence order, then the JSON result binding's code.
CODES = (
    "E_INVALID_QUERY", "E_DEFERRED_MULTIPLE_FILTERS", "E_EMPTY_AGGREGATION_QUERY", "E_NAME_NOT_FOUND",
    "E_METRIC_IN_DIMENSIONS", "E_FIELD_IN_METRICS", "E_AGGREGATE_IN_WHERE", "E_WINDOW_IN_WHERE",
    "E_CROSS_DATASET_FILTER", "E_UNAGGREGATED_FINER_GRAIN_REFERENCE", "E_DEFERRED_WINDOWED_METRIC",
    "E_AMBIGUOUS_MEASURE_GRAIN", "E_NO_PATH", "E_PARTIAL_DIMENSION_REACHABILITY", "E_NO_ANCHOR",
    "E_UNSUPPORTED_FILTER_PATH", "E_AMBIGUOUS_PATH", "E_UNSUPPORTED_QUERY", "E_NAME_COLLISION",
)


@pytest.fixture
async def engine(tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with fixture_engine(tmp_path, "retail") as engine:
        yield engine


def test_the_codes_in_order() -> None:
    assert [str(code) for code in errors.OssieErrorCode] == list(CODES)


async def test_a_filters_list_of_one_entry_is_the_filter(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"metrics": [REVENUE], "filters": ["orders.amount > 100"]})
    assert [row["orders.total_revenue"] for row in response.data] == [500]


@pytest.mark.parametrize("query", [
    pytest.param({"metrics": [REVENUE], "filter": "orders.amount > 100"}, id="singular-filter"),
    pytest.param({"metrics": [REVENUE], "filters": "orders.amount > 100"}, id="filters-a-string"),
    pytest.param({"metrics": [REVENUE], "filters": [1]}, id="entry-not-a-string"),
    pytest.param({"metrics": [REVENUE], "filters": [None]}, id="null-entry"),
    pytest.param({"metrics": [REVENUE], "filters": None}, id="null-filters"),
    pytest.param({"metrics": [REVENUE], "filters": {"orders.amount > 100": True}}, id="filters-an-object"),
    pytest.param({"metrics": [REVENUE], "filters": ["orders.amount >"]}, id="entry-does-not-parse"),
    pytest.param({"metrics": [REVENUE], "filter": "TRUE", "filters": ["TRUE"]}, id="both-spellings"),
])
async def test_a_malformed_filters_part(engine: SlayerQueryEngine, query: dict[str, Any]) -> None:
    """A list of queries or of filters is malformed; a null value is malformed."""
    await strict_error(engine, query, "E_INVALID_QUERY")


async def test_an_empty_filters_list_is_no_filter(engine: SlayerQueryEngine) -> None:
    """An empty filters list is no filter (upstream's ``a24_empty_filters``)."""
    empty = await strict(engine, {**BY_REGION, "filters": []})
    none = await strict(engine, BY_REGION)
    assert empty.columns == none.columns == ["customers.region", "orders.total_revenue"]
    assert rows(empty) == rows(none) == [("EAST", 350.0), ("WEST", 300.0)]


async def test_an_empty_filters_list_alone_is_an_empty_query(engine: SlayerQueryEngine) -> None:
    await strict_error(engine, {"filters": []}, "E_EMPTY_AGGREGATION_QUERY")


async def test_every_filters_entry_is_judged_before_the_count(engine: SlayerQueryEngine) -> None:
    """Every filters entry is judged before the count."""
    await strict_error(engine, {"metrics": [REVENUE], "filters": ["orders.status ~ '^c'", "orders.amount > 100"]},
                       "E_INVALID_QUERY")
    await strict_error(engine, {"metrics": [REVENUE], "filters": ["orders.amount > 100", "orders.status ~ '^c'"]},
                       "E_INVALID_QUERY")


@pytest.mark.parametrize("query", [
    pytest.param({"metrics": [REVENUE], "filters": ["orders.amount > 100", "customers.region = 'EAST'"]},
                 id="e27_deferred_multiple_filters"),
    pytest.param({**BY_REGION, "filters": ["customers.no_such_field = 1", "orders.amount > 100"]},
                 id="e28_order_multiple_filters_before_name"),
    pytest.param({"filters": ["orders.amount > 100", "orders.amount < 300"]}, id="before-an-empty-query"),
    pytest.param({**BY_REGION, "filters": ["SUM(orders.amount) > 1", "orders.amount > 1 OR customers.region = 'E'"]},
                 id="before-filter-kinds"),
    pytest.param({**BY_REGION, "filters": ["orders.amount > 1", "orders.amount > 1", "orders.amount > 1"]},
                 id="three-equal-entries"),
])
async def test_two_or_more_filters_are_deferred(engine: SlayerQueryEngine, query: dict[str, Any]) -> None:
    """Multiple filters before unknown names; later rows yield to earlier ones."""
    await strict_error(engine, query, "E_DEFERRED_MULTIPLE_FILTERS")


async def test_two_filters_yield_to_a_malformed_part(engine: SlayerQueryEngine) -> None:
    await strict_error(engine, {**BY_REGION, "limit": 1, "filters": ["orders.amount > 1", "orders.amount < 9"]},
                       "E_INVALID_QUERY")


async def test_the_deferred_error_is_one_typed_error(engine: SlayerQueryEngine) -> None:
    exc = await strict_error(engine, {"metrics": [REVENUE], "filters": ["orders.amount > 1", "orders.amount < 9"]},
                             "E_DEFERRED_MULTIPLE_FILTERS")
    assert isinstance(exc, errors.SlayerError)
    assert str(exc).splitlines()[0].startswith("OssieQueryError: E_DEFERRED_MULTIPLE_FILTERS: ")


async def test_the_filter_is_the_one_entry(engine: SlayerQueryEngine) -> None:
    """Rows 4-9 and 16 read the one entry of ``filters``."""
    for query, code in [
        ({"metrics": [REVENUE], "filters": ["orders.no_such_field > 1"]}, "E_NAME_NOT_FOUND"),
        ({"metrics": [REVENUE], "filters": ["orders.total_revenue > 100"]}, "E_AGGREGATE_IN_WHERE"),
        ({"dimensions": ["orders.order_id"], "filters": ["ROW_NUMBER() OVER (ORDER BY orders.amount) = 1"]},
         "E_WINDOW_IN_WHERE"),
        ({"dimensions": ["customers.region"], "filters": ["orders.amount > 1 OR customers.region = 'EAST'"]},
         "E_CROSS_DATASET_FILTER"),
        ({"dimensions": ["customers.region"], "filters": ["orders.amount > 100"]}, "E_UNSUPPORTED_FILTER_PATH"),
    ]:
        await strict_error(engine, query, code)


async def test_a_filter_path_error_names_the_entry(engine: SlayerQueryEngine) -> None:
    exc = await strict_error(engine, {"dimensions": ["customers.region"], "filters": ["orders.amount > 100"]},
                             "E_UNSUPPORTED_FILTER_PATH")
    assert (exc.filter, exc.anchor) == ("orders.amount > 100", "customers")


async def test_a_filter_without_fields_reaches_unconnected_metrics(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"metrics": [REVENUE, "tickets.ticket_count"], "filters": ["FALSE"]})
    assert response.data == [{"orders.total_revenue": None, "tickets.ticket_count": 0}]


async def test_a_placeholder_bound_by_the_runs_variables(engine: SlayerQueryEngine) -> None:
    response = await strict(engine, {"metrics": [REVENUE], "filters": ["customers.region = '{r}'"]},
                            variables={"r": "EAST"})
    assert response.data == [{"orders.total_revenue": 350}]


# --------------------------------------------------------------------------- #
# A query object built in Python
# --------------------------------------------------------------------------- #
async def test_a_python_query_counts_its_conditions(engine: SlayerQueryEngine) -> None:
    one = SlayerQuery.model_validate({"metrics": [REVENUE], "filters": ["orders.amount > 100"]})
    assert (await strict(engine, one)).data == [{"orders.total_revenue": 500}]
    as_text = SlayerQuery.model_validate({"metrics": [REVENUE], "filters": "orders.amount > 100"})
    assert (await strict(engine, as_text)).data == [{"orders.total_revenue": 500}]
    two = SlayerQuery.model_validate({"metrics": [REVENUE], "filters": ["orders.amount > 1", "orders.amount < 9"]})
    await strict_error(engine, two, "E_DEFERRED_MULTIPLE_FILTERS")


async def test_a_deprecated_python_input_form_is_malformed(engine: SlayerQueryEngine) -> None:
    """A deprecated Python input form is malformed."""
    with pytest.warns(FutureWarning, match="filters"):
        deprecated = SlayerQuery(metrics=[REVENUE], filter=["orders.amount > 100"])  # pyright: ignore[reportCallIssue, reportArgumentType] — the deprecated keyword, deliberately
    await strict_error(engine, deprecated, "E_INVALID_QUERY")
    current = SlayerQuery.model_validate({"metrics": [REVENUE], "filters": ["orders.amount > 100"]})
    assert (await strict(engine, current)).data == [{"orders.total_revenue": 500}]
