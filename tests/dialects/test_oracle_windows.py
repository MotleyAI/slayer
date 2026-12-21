"""Oracle's windows by emission: a constant order key where a window has none, holistic windows by partition only
(spec: queries/window-functions › Every database runs the required windows or refuses with a typed error)."""

from __future__ import annotations

import pytest
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.errors import WindowFunctionError
from slayer.core.query import SlayerQuery
from tests._dev2101_fixtures import emit
from tests._dev2457_fixtures import raw, window_datasets
from tests._oracle_emission import at_release, oracle_tree


@pytest.fixture(autouse=True)
def _unknown_server(monkeypatch: pytest.MonkeyPatch) -> None:
    at_release(monkeypatch, None)


async def _windows(expression: str) -> list[exp.Window]:
    sql = await emit(SlayerQuery.model_validate(raw("orders", expression)), dialect="oracle",
                     datasets=window_datasets())
    return list(oracle_tree(sql).find_all(exp.Window))


def _order_keys(window: exp.Window) -> list[Expression]:
    order = window.args.get("order")
    return [o.this if isinstance(o, exp.Ordered) else o for o in (order.expressions if order else [])]


_ORDERLESS = {
    "rank": "RANK() OVER (PARTITION BY orders.region)",
    "dense_rank": "DENSE_RANK() OVER (PARTITION BY orders.region)",
    "row_number": "ROW_NUMBER() OVER (PARTITION BY orders.region)",
    "percent_rank": "PERCENT_RANK() OVER (PARTITION BY orders.region)",
    "cume_dist": "CUME_DIST() OVER (PARTITION BY orders.region)",
    "ntile": "NTILE(2) OVER (PARTITION BY orders.region)",
    "lag": "LAG(orders.amount) OVER (PARTITION BY orders.region)",
    "lead": "LEAD(orders.amount, 1, 0) OVER ()",
}


@pytest.mark.parametrize("name", sorted(_ORDERLESS))
async def test_an_orderless_ranking_or_offset_window_orders_by_a_constant(name: str) -> None:
    windows = await _windows(_ORDERLESS[name])
    assert windows
    for window in windows:
        keys = _order_keys(window)
        assert keys, window.sql(dialect="oracle")
        assert all(not list(k.find_all(exp.Column)) for k in keys), window.sql(dialect="oracle")


async def test_an_orderless_framed_aggregate_runs_over_the_whole_partition() -> None:
    (window,) = await _windows("SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)")
    keys, spec = _order_keys(window), window.args.get("spec")
    if not keys:
        assert spec is None, window.sql(dialect="oracle")
        return
    # A constant order makes every row a peer: only a RANGE frame from the partition's start through the peers
    # (or the partition's end), excluding nothing, then spans it all.
    assert all(not list(k.find_all(exp.Column)) for k in keys), window.sql(dialect="oracle")
    assert spec is None or (
        spec.args.get("kind") == "RANGE"
        and (spec.args.get("start"), spec.args.get("start_side")) == ("UNBOUNDED", "PRECEDING")
        and (spec.args.get("end"), spec.args.get("end_side")) in ((None, None), ("CURRENT ROW", None), ("UNBOUNDED", "FOLLOWING"))
        and not spec.args.get("exclude")
    ), window.sql(dialect="oracle")


@pytest.mark.parametrize("expression", [
    "MEDIAN(orders.amount) OVER ()",
    "MEDIAN(orders.amount) OVER (PARTITION BY orders.region)",
    "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY orders.amount) OVER (PARTITION BY orders.region)",
    "COUNT(DISTINCT orders.region) OVER ()",
    "COUNT(DISTINCT orders.region) OVER (PARTITION BY orders.customer_id)",
], ids=["median", "partitioned-median", "partitioned-percentile", "count-distinct", "partitioned-count-distinct"])
async def test_a_holistic_window_by_partition_only_emits(expression: str) -> None:
    windows = await _windows(expression)
    assert windows
    assert all(window.args.get("order") is None and window.args.get("spec") is None for window in windows)


@pytest.mark.parametrize(("expression", "named"), [
    ("COUNT(DISTINCT orders.region) OVER (ORDER BY orders.id)", "COUNT(DISTINCT"),
    ("MEDIAN(orders.amount) OVER (ORDER BY orders.id)", "MEDIAN"),
    ("PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY orders.amount) OVER (PARTITION BY orders.region "
     "ORDER BY orders.id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "PERCENTILE_CONT"),
], ids=["count-distinct", "median", "framed-percentile"])
async def test_a_holistic_window_with_an_order_is_refused(expression: str, named: str) -> None:
    with pytest.raises(WindowFunctionError) as info:
        await _windows(expression)
    message = str(info.value)
    assert named in message, message
    assert "Oracle" in message, message
