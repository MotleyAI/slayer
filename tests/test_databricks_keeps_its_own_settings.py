"""Databricks' own settings stay its own beside Spark: catalog reads, name comparison, and the refusals of zone
conversion, a time of day and the clock (specs: queries/time-zones, queries/time-of-day, database/execution)."""

from __future__ import annotations

from zoneinfo import ZoneInfo

import pytest
from sqlglot import exp

from slayer.core.errors import CastTypeError, SlayerError, TimeZoneError, UnsupportedServerFunctionError
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import LevelEquality, NameEquality
from tests._time_of_day_fixtures import NY, d, emit, q

DATABRICKS = dialect_for_ds_type("databricks")


def test_reflection_settings() -> None:
    exact = LevelEquality(rule="exact")
    assert DATABRICKS.system_schemas_any_case == frozenset({"information_schema"})
    assert DATABRICKS.name_equality == NameEquality(catalogs=exact, schemas=exact, tables=exact)
    assert DATABRICKS.zoned_timestamp_db_types == frozenset()


def test_timeout_hooks() -> None:
    """Spec: database/execution › Databricks is unchanged."""
    assert DATABRICKS.statement_timeout(120) is None
    assert DATABRICKS.transaction_local_statement_timeout(120) is None
    assert DATABRICKS.client_side_timeout is False
    assert DATABRICKS.timeout_reads_profile is False


def test_zone_conversion_is_refused() -> None:
    """Spec: queries/time-zones › Databricks fails when converting."""
    column, utc = exp.column("ordered_at"), ZoneInfo("UTC")
    with pytest.raises(TimeZoneError) as info:
        DATABRICKS.convert_zone(column, source=None, target=utc)
    assert "Databricks" in str(info.value)


async def test_a_query_converting_a_timestamp_is_refused() -> None:
    """Spec: queries/time-zones › Databricks fails when converting."""
    query = q(time_zone=NY, dimensions=["shifts.created_at"])
    with pytest.raises(TimeZoneError) as info:
        await emit(query, dialect="databricks", datasource_fields={"time_zone": "UTC"})
    assert "Databricks" in str(info.value)


@pytest.mark.parametrize("text", ["current_time()", "CURRENT_TIME", "CURRENT_TIME()"])
async def test_the_clock_is_refused(text: str) -> None:
    """Spec: queries/time-of-day › Databricks keeps refusing."""
    query = q(dimensions=[d(text)])
    with pytest.raises(UnsupportedServerFunctionError) as info:
        await emit(query, dialect="databricks")
    assert "current_time" in str(info.value).lower()
    assert "Databricks" in str(info.value)


@pytest.mark.parametrize("text", ["date_part('hour', shifts.starts_at)", "EXTRACT(MINUTE FROM shifts.starts_at)",
                                  "SECOND(shifts.starts_at)"])
async def test_the_parts_of_a_time_of_day_are_refused(text: str) -> None:
    """Spec: queries/time-of-day › Databricks keeps refusing."""
    query = q(dimensions=[d(text)])
    with pytest.raises(SlayerError) as info:
        await emit(query, dialect="databricks")
    assert "Databricks" in str(info.value)


@pytest.mark.parametrize("text", ["CAST('10:30:00' AS TIME)", "TIME '10:30:00'"])
async def test_a_time_of_day_cast_is_refused(text: str) -> None:
    """Spec: queries/time-of-day › Databricks keeps refusing."""
    query = q(dimensions=[d(text)])
    with pytest.raises(CastTypeError) as info:
        await emit(query, dialect="databricks")
    assert "databricks" in str(info.value).lower()
