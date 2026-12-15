"""Guard dissolution (design D7/D8) — executed values for the shapes
the G4/G5/G6/G7 guards, their post-projection twin, and the
``time_shift``-over-ranked guard reject today, plus ``change``/``change_pct``
over an attached value (executes when the operand keeps the time axis, else
``TimeAxisError``).

Scenario coverage map (spec: openspec …/specs/queries/partitioned-aggregates):
  Transform over a bare windowed metric .............. TestWindowedTransforms
  Bare windowed metric inside arithmetic ............. TestWindowedComposites
  Filter-only reference to a bare windowed metric .... TestWindowedFilters
  One predicate mixing a bare windowed and a plain ... TestWindowedFilters
  Temporal transform over a bare first/last metric ... TestTemporalOverRanked
  Change over a partitioned aggregate executes ....... TestChangeOverAttached
"""

from __future__ import annotations

import pytest

from slayer.sql.scope_check import assert_scope_closed

from slayer.core.errors import TimeAxisError
from slayer.core.query import QueryMetric

from tests._dev1835_fixtures import (
    COL_WM,
    CHANGE_OVER_LAST,
    CHANGE_PCT_OVER_LAST,
    CUMSUM_OVER_W90,
    TS_OVER_LAST,
    TS_OVER_W90,
    W90_RATIO,
    make_exec_engine,
    month_key,
    month_td,
    q,
    with_nulls,
)


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


def _by_region_month(resp, col: str) -> dict:
    return {
        (r["orders.region"], month_key(r["orders.ordered_at"])): r[col]
        for r in resp.data
    }


def _assert_map(got: dict, expected: dict) -> None:
    assert set(got) == set(expected), sorted(map(str, got))
    for key, value in expected.items():
        if value is None:
            assert got[key] is None, f"{key}: expected NULL, got {got[key]!r}"
        else:
            assert got[key] is not None, f"{key}: expected {value}, got NULL"
            assert float(got[key]) == pytest.approx(value), f"{key}"


async def _run_x(engine, dialect, *, metrics, filters=None, dims=("orders.region",)):
    query = q(
        dimensions=list(dims), time_dimensions=month_td(),
        metrics=metrics, **({"filter": filters} if filters else {}),
    )
    resp = await engine.execute(query)
    dry = await engine.execute(query, dry_run=True)
    assert "__regroup__" not in dry.sql, dry.sql
    assert_scope_closed(dry.sql, dialect=dialect)
    return resp


class TestWindowedTransforms:
    """G4 dissolves: transforms accept a bare windowed input."""

    async def test_cumsum_over_bare_windowed(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="cumsum(sum(orders.amount, window='90d'))", alias="x"),
        ])
        _assert_map(_by_region_month(resp, "x"), CUMSUM_OVER_W90)

    async def test_time_shift_over_bare_windowed(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="time_shift(sum(orders.amount, window='90d'), -1)", alias="x"),
        ])
        expected = with_nulls(CUMSUM_OVER_W90.keys(), TS_OVER_W90)
        _assert_map(_by_region_month(resp, "x"), expected)


class TestWindowedComposites:
    """G5 dissolves: a bare windowed metric composes in arithmetic."""

    async def test_windowed_over_plain_ratio(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="sum(orders.amount)", alias="m"),
            QueryMetric(metric="sum(orders.amount, window='90d') / sum(orders.amount)", alias="x"),
        ])
        _assert_map(_by_region_month(resp, "x"), W90_RATIO)

    async def test_windowed_halved(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="sum(orders.amount, window='1y') / 2", alias="x"),
        ])
        _assert_map(
            _by_region_month(resp, "x"), {k: v / 2 for k, v in COL_WM.items()},
        )


class TestWindowedFilters:
    """G6/G7 and the post-projection twin dissolve; the OR that spans scopes
    keeps the no-common-scope directive (design D8)."""

    async def test_filter_only_windowed_reference(self, exec_backend) -> None:
        """G6 — hidden producer; qualifying rows keep their values and no
        internal name leaks into the projection."""
        dialect, engine = exec_backend
        resp = await _run_x(
            engine, dialect,
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            filters=["sum(orders.amount, window='90d') > 40"],
        )
        _assert_map(_by_region_month(resp, "m"), {
            ("North", "2024-02"): 70.0, ("South", "2024-03"): 25.0,
            (None, "2024-03"): 60.0,
        })
        assert set(resp.data[0]) == {"orders.region", "orders.ordered_at", "m"}

    async def test_one_predicate_windowed_vs_plain(self, exec_backend) -> None:
        """G7 — the whole predicate evaluates after attachment."""
        dialect, engine = exec_backend
        resp = await _run_x(
            engine, dialect,
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            filters=["sum(orders.amount, window='90d') > sum(orders.amount)"],
        )
        _assert_map(_by_region_month(resp, "m"), {
            ("North", "2024-02"): 70.0, ("South", "2024-03"): 25.0,
        })

    async def test_and_conjuncts_split_windowed_and_row(self, exec_backend) -> None:
        """The post-projection twin dissolves for AND: the windowed conjunct
        routes post-attach, the row conjunct pre-aggregation."""
        dialect, engine = exec_backend
        resp = await _run_x(
            engine, dialect,
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            filters=["sum(orders.amount, window='90d') > 40 and orders.status = 'ok'"],
        )
        # OK rows only: South loses its March bucket; the windowed values are
        # computed over the OK population, then > 40 keeps (N,Feb) and (NULL,Mar).
        _assert_map(_by_region_month(resp, "m"), {
            ("North", "2024-02"): 70.0, (None, "2024-03"): 60.0,
        })

    async def test_separate_filters_match_the_split(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(
            engine, dialect,
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            filters=["sum(orders.amount, window='90d') > 40", "orders.status = 'ok'"],
        )
        _assert_map(_by_region_month(resp, "m"), {
            ("North", "2024-02"): 70.0, (None, "2024-03"): 60.0,
        })

    async def test_mixed_or_equals_the_computed_dimension_route(self, exec_backend) -> None:
        """An OR spanning a windowed value and a row field types as a field over its attached value: the same rows as
        its computed-dimension route."""
        _, engine = exec_backend
        tds, metrics = month_td(), [QueryMetric(metric="sum(orders.amount)", alias="m")]
        got = await engine.execute(q(
            dimensions=["orders.region"], time_dimensions=tds, metrics=metrics,
            filters=["sum(orders.amount, window='90d') > 40 or orders.status = 'ok'"],
        ))
        route = "sum(orders.amount, window='90d', partition_by=orders.region) > 40 or orders.status = 'ok'"
        via = await engine.execute(q(
            dimensions=["orders.region", {"field": f"CASE WHEN {route} THEN 1 ELSE 0 END", "alias": "above"}],
            time_dimensions=tds, metrics=metrics, filters=["above = 1"],
        ))
        assert got.data
        assert _by_region_month(got, "m") == _by_region_month(via, "m")


class TestTemporalOverRanked:
    """The 7b.15e ``time_shift``-over-ranked guard dissolves."""

    async def test_time_shift_over_bare_last(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="time_shift(last(orders.amount), -1)", alias="x"),
        ])
        keys = {
            ("North", "2024-01"), ("North", "2024-02"), ("South", "2024-01"),
            ("South", "2024-03"), (None, "2024-03"),
        }
        _assert_map(_by_region_month(resp, "x"), with_nulls(keys, TS_OVER_LAST))

    async def test_change_over_bare_last(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="change(last(orders.amount))", alias="x"),
        ])
        keys = {
            ("North", "2024-01"), ("North", "2024-02"), ("South", "2024-01"),
            ("South", "2024-03"), (None, "2024-03"),
        }
        _assert_map(_by_region_month(resp, "x"), with_nulls(keys, CHANGE_OVER_LAST))

    async def test_change_pct_over_bare_last(self, exec_backend) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(metric="change_pct(last(orders.amount))", alias="x"),
        ])
        keys = {
            ("North", "2024-01"), ("North", "2024-02"), ("South", "2024-01"),
            ("South", "2024-03"), (None, "2024-03"),
        }
        _assert_map(
            _by_region_month(resp, "x"), with_nulls(keys, CHANGE_PCT_OVER_LAST),
        )


class TestChangeOverAttached:
    """``change``/``change_pct`` over an attached (region, month) value: only
    North Feb has a previous calendar month (Jan 30 → Feb 70)."""

    @pytest.mark.parametrize(("op", "expected"), [
        ("change", {("North", "2024-02"): 40.0}),
        ("change_pct", {("North", "2024-02"): 40.0 / 30.0}),
    ])
    async def test_change_over_partitioned(self, exec_backend, op, expected) -> None:
        dialect, engine = exec_backend
        resp = await _run_x(engine, dialect, metrics=[
            QueryMetric(
                metric=f"{op}(sum(orders.amount, partition_by=[orders.region, orders.ordered_at]))", alias="x",
            ),
        ])
        keys = {
            ("North", "2024-01"), ("North", "2024-02"), ("South", "2024-01"),
            ("South", "2024-03"), (None, "2024-03"),
        }
        _assert_map(_by_region_month(resp, "x"), with_nulls(keys, expected))

    @pytest.mark.parametrize("op", ["change", "change_pct"])
    async def test_change_over_time_less_partition_fails(self, exec_backend, op) -> None:
        _, engine = exec_backend
        query = q(
            dimensions=["orders.region"], time_dimensions=month_td(),
            metrics=[QueryMetric(metric=f"{op}(sum(orders.amount, partition_by=orders.region))", alias="x")],
        )
        with pytest.raises(TimeAxisError):
            await engine.execute(query)
