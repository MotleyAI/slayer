"""Gapped ``streak_events`` series for the server-dialect calendar-streak cases.

One series per granularity (buckets 1, 2, 4, 5; bucket 3 empty), stored in a
DATE column ``d`` and a TIMESTAMP column ``ts``; the streak is 1, 2, 1, 2.
"""

from __future__ import annotations

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._multi_row_insert import insert_rows

#: granularity -> dates of buckets 1, 2, 4, 5.
_SERIES = {
    "month": ["2024-01-15", "2024-02-15", "2024-04-15", "2024-05-15"],
    "quarter": ["2024-01-15", "2024-04-15", "2024-10-15", "2025-01-15"],
    # Sunday weeks of 12-31, 01-07, 01-21, 01-28.
    "week_sunday": ["2024-01-06", "2024-01-07", "2024-01-21", "2024-01-28"],
}

#: ``(column, granularity)`` pairs every server dialect executes.
CALENDAR_CASES = [(col, g) for col in ("d", "ts") for g in _SERIES]


def seed_statements(
    *,
    date_type: str = "DATE",
    timestamp_type: str = "TIMESTAMP",
    int_type: str = "INTEGER",
    text_type: str = "VARCHAR(32)",
    float_type: str = "FLOAT",
    table_options: str = "",
    typed_temporals: bool = False,
    dialect: str = "",
) -> list[str]:
    """``CREATE TABLE streak_events`` plus one literal multi-row INSERT (typed DATE / TIMESTAMP literals on request)."""
    date_kw, ts_kw = ("DATE ", "TIMESTAMP ") if typed_temporals else ("", "")
    values = [
        f"({i}, '{g}', 1, {date_kw}'{day}', {ts_kw}'{day} 13:45:00')"
        for i, (g, day) in enumerate(
            ((g, day) for g, days in _SERIES.items() for day in days), start=1,
        )
    ]
    return [
        f"CREATE TABLE streak_events (id {int_type}, series {text_type}, "
        f"amount {float_type}, d {date_type}, ts {timestamp_type}) {table_options}",
        insert_rows("streak_events", values, dialect=dialect, columns=("id", "series", "amount", "d", "ts")),
    ]


def streak_dataset(data_source: str) -> SlayerDataset:
    return SlayerDataset(
        name="streak_events", source="streak_events", data_source=data_source,
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="series", expression="series", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="d", expression="d", datatype=DataType.DATE),
            DatasetField(name="ts", expression="ts", datatype=DataType.DATETIME),
        ], primary_key=['id'],
    )


async def assert_calendar_streak(
    engine: SlayerQueryEngine, *, field: str, granularity: str,
) -> None:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "streak_events",
        "time_dimensions": [{"field": f"streak_events.{field}", "granularity": granularity}],
        "filters": [f"streak_events.series = '{granularity}'"],
        "metrics": [{"metric": "consecutive_periods(sum(streak_events.amount) > 0)", "alias": "v"}],
    }))
    rows = sorted(resp.data, key=lambda r: str(r[f"streak_events.{field}"]))
    assert [int(r["v"]) for r in rows] == [1, 2, 1, 2], rows
