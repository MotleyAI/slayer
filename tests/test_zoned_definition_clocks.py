"""A stored definition's clock (queries/time-zones, system §12): under a zone a derived field's or a relationship
condition's ``current_date()`` / ``now()`` is the query's one clock reading in its zone, and a query reading a
definition that calls the clock is never cached.

Seeds and datasets: ``tests/_conditioned_fixtures.py``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from datetime import date, datetime, timezone
from typing import Any, Optional

import pytest
import sqlglot

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.render.clock import clock_reads, with_zone_clock
from tests._conditioned_fixtures import (
    REVENUE,
    TIER_NOW,
    all_datasets,
    by,
    orders_dataset,
    q,
    rel,
    tables,
    tier_now,
)
from tests._dev1737_fixtures import seed_backend
from tests._engine_helpers import seeded_exec_engine
from tests._time_points_fixtures import PinnedClock

BACKENDS = ("sqlite", "duckdb")
NEW_YORK = "America/New_York"
#: 2024-12-31 in New York, 2025-01-01 in UTC; customer 7's tier is silver until 2025-01-01, then gold.
CLOCK = datetime(2025, 1, 1, 3, 0, tzinfo=timezone.utc)
NY_TODAY = date(2024, 12, 31)


def _today(expression: Any) -> DatasetField:
    return DatasetField(name="today", datatype=DataType.DATE, expression=expression)


@contextlib.asynccontextmanager
async def _engine(backend: str, datasets: list[SlayerDataset]) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables()),
                                  datasets=datasets, clock=PinnedClock(CLOCK), cache=False) as (eng, _):
        yield eng


async def _prepared(eng: Any, payload: Any) -> Any:
    main, named, ds, chain = await eng._normalize_input(payload, runtime_kwarg={}, prefer_data_source=None)
    return await eng._prepare_pipeline(query=main, named_queries=named, runtime_kwarg={}, prefer_data_source=ds,
                                       splice_chain=chain)


# --------------------------------------------------------------------------- #
# Under a zone a definition reads the zone's clock
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_derived_fields_current_date_is_the_zones_day(backend: str) -> None:
    datasets = all_datasets(orders=orders_dataset([tier_now()], fields=[_today("current_date()")]))
    async with _engine(backend, datasets) as eng:
        resp = await eng.execute(q(dimensions=["orders.today"], metrics=[REVENUE], time_zone=NEW_YORK))
    assert by(resp, "orders.today") == {NY_TODAY.isoformat(): 750.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_conditions_current_date_is_the_zones_day(backend: str) -> None:
    async with _engine(backend, all_datasets()) as eng:
        resp = await eng.execute(q(dimensions=["orders.tier_now.tier"], metrics=[REVENUE], time_zone=NEW_YORK))
    assert by(resp, "orders.tier_now.tier") == {"silver": 600.0, "bronze": 90.0, None: 60.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_without_a_zone_a_condition_reads_the_database_clock(backend: str) -> None:
    async with _engine(backend, all_datasets()) as eng:
        resp = await eng.execute(q(dimensions=["orders.tier_now.tier"], metrics=[REVENUE]))
    assert by(resp, "orders.tier_now.tier") == {"gold": 600.0, "bronze": 90.0, None: 60.0}


# --------------------------------------------------------------------------- #
# A definition calling the clock makes its query read the clock
# --------------------------------------------------------------------------- #
_DIALECT_TODAY = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="CURRENT_DATE")])
_DIALECT_NOW = ExpressionObject(nonportable_dialects=[
    DialectEntry(dialect="DUCKDB", expression=TIER_NOW.replace("current_date()", "CURRENT_DATE")
                 .replace("tier_now.", "tier_dialect."))])


@pytest.mark.parametrize(("fields", "relationships", "dimension", "zone"), [
    ([_today("current_date()")], [tier_now()], "orders.today", None),
    ([_today("current_date()")], [tier_now()], "orders.today", NEW_YORK),
    ([_today(_DIALECT_TODAY)], [tier_now()], "orders.today", None),
    ([], [rel("tier_history", pairs=[("customer_id", "customer_id")], condition=_DIALECT_NOW, name="tier_dialect")],
     "orders.tier_dialect.tier", None),
], ids=["derived field", "derived field under a zone", "dialect-entry field", "dialect-only condition"])
async def test_a_definition_calling_the_clock_reads_the_clock(
    fields: list[DatasetField], relationships: list[Any], dimension: str, zone: Optional[str],
) -> None:
    datasets = all_datasets(orders=orders_dataset(relationships, fields=fields))
    async with _engine("duckdb", datasets) as eng:
        prepared = await _prepared(eng, q(dimensions=[dimension], metrics=[REVENUE],
                                          **({"time_zone": zone} if zone else {})))
    assert prepared.reads_clock is True


async def test_a_definition_calling_no_clock_does_not_read_the_clock() -> None:
    datasets = all_datasets(orders=orders_dataset([tier_now()], fields=[_today("cast(order_date as date)")]))
    async with _engine("duckdb", datasets) as eng:
        prepared = await _prepared(eng, q(dimensions=["orders.today"], metrics=[REVENUE]))
    assert prepared.reads_clock is False


# --------------------------------------------------------------------------- #
# The database clock calls a zone reads
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("dialect", "sql", "reads"), [
    ("postgres", "CURRENT_DATE", {"current_date"}), ("postgres", "now()", {"now"}),
    ("postgres", "LOCALTIME", {"current_time"}), ("tsql", "CAST(GETDATE() AS DATE)", {"now"}),
    ("clickhouse", "today()", {"current_date"}), ("bigquery", "CURRENT_DATETIME()", {"now"}),
    ("tsql", "GETUTCDATE()", {"now"}), ("mysql", "UTC_TIMESTAMP()", {"now"}), ("postgres", "amount + 1", set()),
])
def test_clock_reads_names_each_database_clock_call(dialect: str, sql: str, reads: set[str]) -> None:
    assert clock_reads(sqlglot.parse_one(sql, read=dialect)) == reads


def test_a_zone_reads_local_clock_calls_and_keeps_utc_ones() -> None:
    dialect = dialect_for_ds_type("postgres").zoned(zone=NEW_YORK, now=datetime(2024, 12, 31, 22, 0))
    tree = sqlglot.parse_one("CURRENT_DATE + 1 > CAST(now() AS DATE) AND x < transaction_timestamp()", read="postgres")
    out = with_zone_clock(tree, dialect=dialect).sql(dialect="postgres")
    assert "CURRENT_DATE" not in out and "NOW()" not in out.upper()
    assert "'2024-12-31'" in out and "'2024-12-31 22:00:00'" in out
    assert "TRANSACTION_TIMESTAMP()" in out.upper()


def test_without_a_zone_clock_calls_are_kept() -> None:
    tree = sqlglot.parse_one("CURRENT_DATE", read="postgres")
    assert with_zone_clock(tree, dialect=dialect_for_ds_type("postgres")) is tree
