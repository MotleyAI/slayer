"""Spec: queries/date-range › a ``date_range`` returns the rows of its equivalent filter, or fails as it fails."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import SlayerError, TimeSpineError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import MODULE_LOOP, result_rows, scott_fixtures

backend, scott = scott_fixtures()

#: Name → (date_range, variables).
RANGES: dict[str, tuple[Any, dict[str, Any] | None]] = {
    "a point": ("1981", None),
    "a pair": (["1981-03", "1981-09"], None),
    "no upper bound": (["1981-06", None], None),
    "no lower bound": ([None, "1981-06-15"], None),
    "a relative point": ("last 3 months", None),
    "a variable bound": (["{start}", None], {"start": "1981"}),
}
FIELDS = {"a field": "emp.hiredate", "the time spine": "time_spine.timestamp"}
METRICS = {"a metric": "AGG(emp.emp_count)", "a transform": "cumsum(AGG(emp.emp_count))"}


def _filter(expr: str, date_range: Any) -> list[str]:
    if isinstance(date_range, str):
        return [f"{expr} in '{date_range}'"]
    lower, upper = date_range
    return [*([f"{expr} >= '{lower}'"] if lower is not None else []),
            *([f"{expr} <= '{upper}'"] if upper is not None else [])]


async def _outcome(engine: SlayerQueryEngine, query: dict[str, Any], variables: dict[str, Any] | None) -> Any:
    try:
        return sorted(result_rows(await engine.execute(query, variables=variables)), key=repr)
    except SlayerError as exc:
        return type(exc)


@MODULE_LOOP
@pytest.mark.parametrize("whole_periods_only", [False, True], ids=["partial periods", "whole periods"])
@pytest.mark.parametrize("metric", sorted(METRICS))
@pytest.mark.parametrize("field", sorted(FIELDS))
@pytest.mark.parametrize("name", sorted(RANGES))
async def test_a_date_range_equals_its_filter(scott: SlayerQueryEngine, name: str, field: str, metric: str,
                                             whole_periods_only: bool) -> None:
    date_range, variables = RANGES[name]
    expr = FIELDS[field]
    base = {"metrics": [{"metric": METRICS[metric], "alias": "n"}], "whole_periods_only": whole_periods_only,
            **({"population": "emp"} if expr.startswith("emp.") else {})}
    ranged = {**base, "time_dimensions": [{"field": expr, "granularity": "month", "alias": "m",
                                           "date_range": date_range}]}
    filtered = {**base, "time_dimensions": [{"field": expr, "granularity": "month", "alias": "m"}],
                "filter": _filter(expr, date_range)}
    outcome = await _outcome(scott, ranged, variables)
    assert outcome == await _outcome(scott, filtered, variables)
    if (name, field) == ("no lower bound", "the time spine"):
        assert outcome is TimeSpineError
    else:
        assert isinstance(outcome, list)
