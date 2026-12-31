"""Oracle's time of day, date functions and zone conversion by emission (spec: queries/time-of-day › Every Tier-1
database holds a time of day; queries/date-functions › Date functions agree across dialects; queries/time-zones)."""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Optional

import pytest
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.query import SlayerQuery
from tests._dev2000_fixtures import NY, dst_dataset, hourly_dataset
from tests._dev2120_fixtures import emit_lib, lib_query
from tests._engine_helpers import _engine_generate
from tests._oracle_emission import RELEASES, at_release, calls, oracle_tree, projection, release_id, trunc_masks
from tests._time_of_day_fixtures import d, q
from tests._time_of_day_fixtures import emit as emit_shifts

_DAY_TIME = re.compile(r"DAY\s*\(\s*0\s*\)\s+TO\s+SECOND\s*\(\s*6\s*\)", re.IGNORECASE)
#: A computed time of day's cast: sqlglot cannot read ``CAST(… AS INTERVAL DAY(0) TO SECOND(6))``.
_DAY_TO_SECOND = re.compile(r"AS\s+INTERVAL\s+DAY\s+TO\s+SECOND\b", re.IGNORECASE)


@pytest.fixture(autouse=True)
def _unknown_server(monkeypatch: pytest.MonkeyPatch) -> None:
    at_release(monkeypatch, None)


async def _shift(expression: str) -> str:
    return await emit_shifts(q(dimensions=["shifts.id", d(expression)]), dialect="oracle")


def _time_types(sql: str) -> list[exp.DataType]:
    return [t for t in oracle_tree(sql).find_all(exp.DataType)
            if t.this in (exp.DataType.Type.TIME, exp.DataType.Type.TIMETZ)]


# --------------------------------------------------------------------------- #
# Time of day
# --------------------------------------------------------------------------- #
class TestTimeOfDay:
    async def test_the_literal_is_a_day_free_interval(self) -> None:
        sql = await _shift("TIME '10:30:00.123456'")
        assert "INTERVAL '0 10:30:00.123456' DAY(0) TO SECOND(6)" in " ".join(sql.split()), sql

    @pytest.mark.parametrize("expression", [
        "TIME '10:30:00'", "CAST('10:30' AS TIME)", "CAST(shifts.label AS TIME)", "TRY_CAST(shifts.label AS TIME)",
        "CAST(shifts.created_at AS TIME)", "shifts.created_at::TIME", "CAST(shifts.starts_at AS VARCHAR)",
        "current_time()", "date_part('hour', shifts.starts_at)", "EXTRACT(MINUTE FROM TIME '10:30:45')",
        "SECOND(shifts.starts_at)", "coalesce(shifts.ends_at, TIME '23:59:59')",
    ])
    @pytest.mark.parametrize("release", [*RELEASES, None], ids=release_id)
    async def test_no_time_type_reaches_oracle(self, monkeypatch: pytest.MonkeyPatch, expression: str,
                                               release: Optional[str]) -> None:
        at_release(monkeypatch, release)
        sql = await _shift(expression)
        assert _time_types(sql) == [], sql

    async def test_text_without_seconds_is_padded(self) -> None:
        sql = await _shift("CAST('10:30' AS TIME)")
        assert "10:30:00" in sql, sql
        assert "'0 10:30'" not in sql, sql

    async def test_a_text_column_cast_is_a_day_to_second_interval(self) -> None:
        sql = await _shift("CAST(shifts.label AS TIME)")
        assert _DAY_TO_SECOND.search(sql), sql
        assert not _DAY_TIME.search(sql), sql

    @pytest.mark.parametrize("expression", ["TRY_CAST('25:00:00' AS TIME)", "TRY_CAST(shifts.label AS TIME)"])
    async def test_try_cast_reads_null_on_a_conversion_error(self, expression: str) -> None:
        sql = await _shift(expression)
        assert "DEFAULT NULL ON CONVERSION ERROR" in " ".join(sql.upper().split()), sql

    @pytest.mark.parametrize("expression", ["CAST(shifts.created_at AS TIME)", "shifts.created_at::TIME"])
    async def test_a_timestamp_to_time_subtracts_its_day(self, expression: str) -> None:
        tree = oracle_tree(await _shift(expression))
        assert calls(tree, "TRUNC") or list(tree.find_all(exp.DateTrunc, exp.TimestampTrunc)), tree.sql(dialect="oracle")
        assert list(tree.find_all(exp.Sub)), tree.sql(dialect="oracle")

    async def test_current_time_reads_the_local_timestamp(self) -> None:
        sql = await _shift("current_time()")
        assert "LOCALTIMESTAMP" in sql.upper(), sql

    async def test_a_time_to_text_formats_to_microseconds(self) -> None:
        tree = oracle_tree(await _shift("CAST(shifts.starts_at AS VARCHAR)"))
        formats = [lit.name for f in calls(tree, "TO_CHAR") + list(tree.find_all(exp.TimeToStr))
                   for lit in f.find_all(exp.Literal) if lit.is_string]
        assert any("HH24:MI:SS" in f for f in formats), tree.sql(dialect="oracle")

    @pytest.mark.parametrize("part", ["hour", "minute", "second"])
    async def test_a_part_is_extracted(self, part: str) -> None:
        tree = oracle_tree(await _shift(f"date_part('{part}', shifts.starts_at)"))
        assert list(tree.find_all(exp.Extract)), tree.sql(dialect="oracle")


# --------------------------------------------------------------------------- #
# Dates
# --------------------------------------------------------------------------- #
async def _lib(expression: str) -> Expression:
    return oracle_tree(await emit_lib(lib_query(expression), dialect="oracle"))


def _masks(tree: Expression) -> list[str]:
    return trunc_masks(tree)


class TestDates:
    @pytest.mark.parametrize("unit", ["year", "quarter", "month", "week", "day", "hour", "minute"])
    async def test_date_trunc_of_a_timestamp_stays_a_timestamp(self, unit: str) -> None:
        tree = await _lib(f"date_trunc('{unit}', lib.ts)")
        value = projection(tree)
        assert isinstance(value, exp.Cast), tree.sql(dialect="oracle")
        assert value.to.this is exp.DataType.Type.TIMESTAMP, tree.sql(dialect="oracle")
        assert "SECOND" not in _masks(tree), tree.sql(dialect="oracle")

    async def test_second_truncation_drops_the_fraction_without_rounding(self) -> None:
        tree = await _lib("date_trunc('second', lib.ts)")
        sql = tree.sql(dialect="oracle")
        assert "MI" in _masks(tree), sql
        assert not {"SS", "SECOND"} & set(_masks(tree)), sql
        assert not re.search(r"TIMESTAMP\s*\(\s*0\s*\)", sql, flags=re.IGNORECASE), sql

    @pytest.mark.parametrize(("unit", "months"), [("month", "1"), ("quarter", "3"), ("year", "12")])
    async def test_month_arithmetic_clamps_through_add_months(self, unit: str, months: str) -> None:
        tree = await _lib(f"date_add(lib.ts, 1, '{unit}')")
        sql = tree.sql(dialect="oracle")
        assert calls(tree, "ADD_MONTHS") or list(tree.find_all(exp.AddMonths)), sql
        assert not re.search(r"INTERVAL\s*'?\d+'?\s*(MONTH|YEAR)", sql, flags=re.IGNORECASE), sql

    @pytest.mark.parametrize("expression", [
        "date_diff('second', CAST('2025-01-01' AS TIMESTAMP), lib.ts)",
        "date_diff('hour', CAST('2025-01-01' AS TIMESTAMP), lib.ts)",
        "date_part('epoch', lib.ts)", "date_part('second', lib.ts)", "date_part('millisecond', lib.ts)",
        "date_add(lib.ts, 90, 'second')", "date_add(lib.ts, 2, 'hour')",
    ])
    async def test_sub_day_arithmetic_emits(self, expression: str) -> None:
        tree = await _lib(expression)
        assert "ISODOW" not in tree.sql(dialect="oracle").upper()


# --------------------------------------------------------------------------- #
# Zones
# --------------------------------------------------------------------------- #
async def _zoned(population: str, *, zone: Optional[str], **body: object) -> Expression:
    dataset = dst_dataset() if population == "dst" else hourly_dataset()
    payload: dict[str, object] = {"population": population, **body}
    if zone is not None:
        payload["time_zone"] = zone
    sql = await _engine_generate(query=SlayerQuery.model_validate(payload), dataset=dataset, dialect="oracle",
                                 datasource_fields={"time_zone": "UTC"})
    return oracle_tree(sql)


def _zone_args(tree: Expression) -> list[str]:
    """The zone literal of every ``FROM_TZ`` call."""
    return [f.expressions[-1].name for f in calls(tree, "FROM_TZ")
            if f.expressions and isinstance(f.expressions[-1], exp.Literal)]


def _naive(node: Expression) -> bool:
    """A value Oracle returns without a zone: a ``TIMESTAMP`` cast or ``SYS_EXTRACT_UTC``."""
    return (isinstance(node, exp.Cast) and node.to.this is exp.DataType.Type.TIMESTAMP) or any(
        c is node for c in calls(node, "SYS_EXTRACT_UTC"))


class TestZones:
    @pytest.mark.parametrize("release", [*RELEASES, None], ids=release_id)
    async def test_a_naive_value_converts_from_its_zone(self, monkeypatch: pytest.MonkeyPatch,
                                                        release: Optional[str]) -> None:
        at_release(monkeypatch, release)
        tree = await _zoned("dst", zone="UTC", dimensions=["dst.id", "dst.local_at"])
        assert _naive(projection(tree, "dst.local_at")), tree.sql(dialect="oracle")

    async def test_a_wall_time_is_never_placed_in_its_zone_by_from_tz(self) -> None:
        # FROM_TZ of a wall time a forward transition skips fails (ORA-01878).
        tree = await _zoned("dst", zone="UTC", dimensions=["dst.id", "dst.local_at"])
        assert NY not in _zone_args(tree), tree.sql(dialect="oracle")

    @pytest.mark.parametrize("zone", ["UTC", NY])
    async def test_an_instant_converts_to_a_zoneless_timestamp(self, zone: str) -> None:
        tree = await _zoned("dst", zone=zone, dimensions=["dst.id", "dst.instant_at"])
        assert _naive(projection(tree, "dst.instant_at")), tree.sql(dialect="oracle")

    async def test_an_instant_reads_as_utc_without_a_zone(self) -> None:
        tree = await _zoned("dst", zone=None, dimensions=["dst.id", "dst.instant_at"])
        assert calls(tree, "SYS_EXTRACT_UTC"), tree.sql(dialect="oracle")

    async def test_a_day_bucket_converts_once(self) -> None:
        tree = await _zoned("hourly", zone=NY, time_dimensions=[{"field": "hourly.ts", "granularity": "day"}],
                            metrics=[{"metric": "count(hourly.*)", "alias": "n"}])
        sql = tree.sql(dialect="oracle")
        assert _naive(projection(tree, "hourly.ts")), sql
        assert list(tree.find_all(exp.AtTimeZone)), sql

    async def test_an_instant_filter_emits(self) -> None:
        await _zoned("dst", zone=NY, dimensions=["dst.id"], filters=["dst.instant_at >= '2024-11-03 05:00:00'"])


@pytest.mark.parametrize(("start", "sql"), [
    ("MONDAY", "TRUNC(x, 'IW')"), ("SUNDAY", "TRUNC(x - 6, 'IW') + 6"), ("WEDNESDAY", "TRUNC(x - 2, 'IW') + 2"),
])
def test_a_transpiled_week_truncation_names_its_start_day_whatever_the_territory(start: str, sql: str) -> None:
    """Spec: compatibility/sqlglot-releases › Emitted SQL does not depend on the sqlglot release."""
    trunc = exp.DateTrunc(this=exp.column("x"), unit=exp.WeekStart(this=exp.var(start)))
    assert trunc.sql(dialect="oracle") == sql


@pytest.mark.parametrize("day", range(14))
def test_the_shifted_iso_week_starts_on_sunday(day: int) -> None:
    """``TRUNC(d - 6, 'IW') + 6`` (``IW``: the ISO week's Monday) is the Sunday on or before ``d``."""
    d = date(2024, 1, 1) + timedelta(days=day)
    shifted = d - timedelta(days=6)
    start = shifted - timedelta(days=shifted.weekday()) + timedelta(days=6)
    assert start.weekday() == 6
    assert timedelta(0) <= d - start < timedelta(days=7)
