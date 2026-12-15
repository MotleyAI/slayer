"""An admitted strict query whose native evaluation raises a query type error is declined with
``E_UNSUPPORTED_QUERY``; every other error propagates unchanged.

Spec: queries/ossie-l3-binding › Unsupported queries are declined; The JSON result binding › A decline comes before
the binding; Explain and dry runs judge first.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import QueryTypeError, WindowFunctionError
from slayer.database.errors import DatabaseUnavailable
from tests._dev2217_fixtures import ossie_query_error, strict, strict_error
from tests._ossie_l3_binding_fixtures import DECLINED, SQL_BINDING, WINDOWED, WINDOWED_SQL, sqlite_engine

MODES = [pytest.param({}, id="run"), pytest.param({"dry_run": True}, id="dry-run"),
         pytest.param({"explain": True}, id="explain")]


@pytest.mark.parametrize("mode", MODES)
async def test_an_admitted_query_slayer_cannot_evaluate_is_declined(tmp_path: Path, mode: dict[str, Any]) -> None:
    """An admitted query SLayer cannot evaluate is declined, naming and chaining the native error."""
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED]) as engine:
        with pytest.raises(WindowFunctionError) as native:
            await engine.execute(DECLINED, **mode)
        exc = await strict_error(engine, DECLINED, "E_UNSUPPORTED_QUERY", **mode)
    assert isinstance(exc.__cause__, WindowFunctionError)
    assert "WindowFunctionError" in str(exc)
    assert str(native.value).splitlines()[0].removeprefix("WindowFunctionError: ") in str(exc)


async def test_a_decline_under_each_result_binding(tmp_path: Path) -> None:
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED]) as engine:
        await strict_error(engine, DECLINED, "E_UNSUPPORTED_QUERY", result_binding=SQL_BINDING)
        await strict_error(engine, DECLINED, "E_UNSUPPORTED_QUERY", result_binding="json")


@pytest.mark.parametrize("binding", ["json", "sql"])
async def test_a_decline_comes_before_the_binding(tmp_path: Path, binding: str) -> None:
    """A decline comes before the binding: two entries aliased ``amount`` still raise ``E_UNSUPPORTED_QUERY``."""
    query = {"dimensions": [{"field": "orders.region", "alias": "amount"}],
             "metrics": [{"metric": "orders.regions_seen", "alias": "amount"}]}
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED]) as engine:
        await strict_error(engine, query, "E_UNSUPPORTED_QUERY", result_binding=binding)


async def test_section_8_comes_before_a_decline(tmp_path: Path) -> None:
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED]) as engine:
        await strict_error(engine, {**DECLINED, "filters": ["orders.amount > 1", "orders.amount < 9"]},
                           "E_DEFERRED_MULTIPLE_FILTERS")
        await strict_error(engine, {**DECLINED, "filters": ["SUM(orders.amount) > 1"]}, "E_AGGREGATE_IN_WHERE")


async def test_an_admitted_query_without_the_window_answers(tmp_path: Path) -> None:
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED]) as engine:
        response = await strict(engine, {"dimensions": ["orders.region"], "metrics": ["orders.total"]})
    assert sorted((r["orders.region"], r["orders.total"]) for r in response.data) == [("EAST", 40), ("WEST", 20)]


async def test_the_decline_is_no_query_type_error(tmp_path: Path) -> None:
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED]) as engine:
        exc = await strict_error(engine, DECLINED, "E_UNSUPPORTED_QUERY")
    assert not isinstance(exc, QueryTypeError)


async def test_an_operational_failure_is_not_a_decline(tmp_path: Path) -> None:
    """An operational failure is not a decline: the connection error propagates with no Ossie code."""
    missing = tmp_path / "missing" / "orders.sqlite"
    async with sqlite_engine(tmp_path, sql=WINDOWED_SQL, datasets=[WINDOWED], database=missing) as engine:
        with pytest.raises(DatabaseUnavailable) as raised:
            await strict(engine, {"dimensions": ["orders.region"], "metrics": ["orders.total"]})
    assert not isinstance(raised.value, ossie_query_error())
