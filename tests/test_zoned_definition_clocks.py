"""A stored definition's clock (queries/time-zones, queries/date-functions, system §12): under a zone a value
definition's ``current_date()`` / ``now()`` — a derived field, a relationship condition, an aggregation, a joined
population's ``on`` — is the query's one clock reading in its zone, while the predicates defining a dataset keep the
database's clock; a query whose SQL is left reading a clock is never cached.

Seeds and datasets: ``tests/_conditioned_fixtures.py``; the zoned emission datasets: ``tests/_dev2000_fixtures.py``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from datetime import date, datetime, timezone
from typing import Any, Optional, cast

import pytest
import sqlglot
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import dialect_for_ds_type, get_dialect
from slayer.sql.dialects.clock_calls import ClockCall
from slayer.sql.render.clock import reads_clock, with_zone_clock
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
from tests._dev2000_emission_fixtures import is_conversion, parse, render
from tests._engine_helpers import _engine_generate, seeded_exec_engine
from tests._time_points_fixtures import PinnedClock

BACKENDS = ("sqlite", "duckdb")
NEW_YORK = "America/New_York"
TOKYO = "Asia/Tokyo"
#: 2024-12-31 in New York, 2025-01-01 in UTC; customer 7's tier is silver until 2025-01-01, then gold.
CLOCK = datetime(2025, 1, 1, 3, 0, tzinfo=timezone.utc)
NY_TODAY = date(2024, 12, 31)
#: The database's own clock reads today, long after every order: a wrong zone reading drops orders 2 and 3.
ALL_ORDERS = 750.0


def _parsed(sql: str, dialect: str) -> Expression:
    return cast(Expression, sqlglot.parse_one(sql, read=dialect))


def _today(expression: Any) -> DatasetField:
    return DatasetField(name="today", datatype=DataType.DATE, expression=expression)


def _zone(zone: Optional[str]) -> dict[str, str]:
    return {"time_zone": zone} if zone else {}


@contextlib.asynccontextmanager
async def _engine(backend: str, datasets: list[SlayerDataset], *, cache: bool = False,
                  ) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables()),
                                  datasets=datasets, clock=PinnedClock(CLOCK), cache=cache) as (eng, _):
        yield eng


async def _prepared(eng: Any, payload: Any) -> Any:
    main, named, ds, chain = await eng._normalize_input(payload, runtime_kwarg={}, prefer_data_source=None)
    return await eng._prepare_pipeline(query=main, named_queries=named, runtime_kwarg={}, prefer_data_source=ds,
                                       splice_chain=chain)


# --------------------------------------------------------------------------- #
# Under a zone a value definition reads the zone's clock
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stored_definition_reads_the_zones_clock(backend: str) -> None:
    """Spec queries/time-zones: a derived field and a relationship condition both read 2024-12-31."""
    datasets = all_datasets(orders=orders_dataset([tier_now()], fields=[_today("current_date()")]))
    async with _engine(backend, datasets) as eng:
        resp = await eng.execute(q(dimensions=["orders.today", "orders.tier_now.tier"], metrics=[REVENUE],
                                   time_zone=NEW_YORK))
    got = {(r["orders.today"][:10] if isinstance(r["orders.today"], str) else r["orders.today"].isoformat(),
            r["orders.tier_now.tier"]): r["revenue"] for r in resp.data}
    assert got == {(NY_TODAY.isoformat(), "silver"): 600.0, (NY_TODAY.isoformat(), "bronze"): 90.0,
                   (NY_TODAY.isoformat(), None): 60.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_without_a_zone_a_condition_reads_the_database_clock(backend: str) -> None:
    async with _engine(backend, all_datasets()) as eng:
        resp = await eng.execute(q(dimensions=["orders.tier_now.tier"], metrics=[REVENUE]))
    assert by(resp, "orders.tier_now.tier") == {"gold": 600.0, "bronze": 90.0, None: 60.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_aggregations_clock_is_the_zones_day(backend: str) -> None:
    seen = Aggregation(name="seen_on", expression="MAX(CASE WHEN {value} IS NOT NULL THEN CURRENT_DATE END)")
    datasets = all_datasets(orders=orders_dataset([tier_now()], aggregations=[seen]))
    async with _engine(backend, datasets) as eng:
        resp = await eng.execute(q(metrics=[{"metric": "seen_on(orders.amount)", "alias": "seen"}],
                                   time_zone=NEW_YORK))
    assert str(resp.data[0]["seen"])[:10] == NY_TODAY.isoformat()


def _joined_on_today(zone: Optional[str]) -> SlayerQuery:
    on = ("o.customer_id = t.customer_id and t.valid_from <= current_date() "
          "and (t.valid_to is null or current_date() < t.valid_to)")
    return SlayerQuery.model_validate({
        "population": {"dataset": "orders", "alias": "o", "joins": [
            {"type": "inner", "dataset": "tier_history", "alias": "t", "on": on}]},
        "dimensions": ["t.tier"], "metrics": [{"metric": "sum(o.amount)", "alias": "revenue"}], **_zone(zone)})


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_joined_populations_on_reads_the_zones_clock(backend: str) -> None:
    async with _engine(backend, all_datasets()) as eng:
        zoned = await eng.execute(_joined_on_today(NEW_YORK))
        unzoned = await eng.execute(_joined_on_today(None))
    assert by(zoned, "t.tier") == {"silver": 600.0, "bronze": 90.0}
    assert by(unzoned, "t.tier") == {"gold": 600.0, "bronze": 90.0}


@pytest.mark.parametrize("dialect", ["duckdb", "postgres"])
async def test_a_joined_populations_timestamp_reads_convert_in_its_zone(dialect: str) -> None:
    def joined(zone: Optional[str]) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": {"dataset": "orders", "alias": "o", "joins": [
                {"type": "inner", "dataset": "marks", "alias": "m", "on": "o.ordered_at = m.marked_at"}]},
            "dimensions": ["o.ordered_at", "m.label"], **_zone(zone)})

    zoned, unzoned = await render(dialect, joined(NEW_YORK)), await render(dialect, joined(None))
    assert any(is_conversion(n) for n in parse(zoned, dialect).walk())
    assert not any(is_conversion(n) for n in parse(unzoned, dialect).walk())


# --------------------------------------------------------------------------- #
# The predicates defining a dataset keep the database's clock
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("zone", [None, NEW_YORK, TOKYO])
async def test_a_dataset_filters_clock_is_zone_independent(backend: str, zone: Optional[str]) -> None:
    datasets = all_datasets(orders=orders_dataset([tier_now()], filters=["order_date <= CURRENT_DATE"]))
    async with _engine(backend, datasets) as eng:
        resp = await eng.execute(q(metrics=[REVENUE], **_zone(zone)))
    assert resp.data[0]["revenue"] == ALL_ORDERS


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_field_filters_clock_is_zone_independent(backend: str) -> None:
    paid = DatasetField(name="dated_amount", datatype=DataType.FLOAT, expression="amount",
                        filter="order_date <= CURRENT_DATE")
    datasets = all_datasets(orders=orders_dataset([tier_now()], fields=[paid]))
    async with _engine(backend, datasets) as eng:
        resp = await eng.execute(q(metrics=[{"metric": "sum(orders.dated_amount)", "alias": "revenue"}],
                                   time_zone=NEW_YORK))
    assert resp.data[0]["revenue"] == ALL_ORDERS


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_sql_bodys_clock_is_zone_independent(backend: str) -> None:
    base = orders_dataset([tier_now()])
    body = base.model_copy(update={"source": "SELECT * FROM orders WHERE order_date <= CURRENT_DATE"})
    async with _engine(backend, all_datasets(orders=body)) as eng:
        resp = await eng.execute(q(metrics=[REVENUE], time_zone=NEW_YORK))
        prepared = await _prepared(eng, q(metrics=[REVENUE], time_zone=NEW_YORK))
    assert resp.data[0]["revenue"] == ALL_ORDERS
    assert "CURRENT_DATE" in prepared.sql.upper()
    assert prepared.reads_clock is True


# --------------------------------------------------------------------------- #
# A query whose SQL reads a clock is never cached
# --------------------------------------------------------------------------- #
_DIALECT_TODAY = ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="CURRENT_DATE")])
_DIALECT_NOW = ExpressionObject(nonportable_dialects=[
    DialectEntry(dialect="DUCKDB", expression=TIER_NOW.replace("current_date()", "CURRENT_DATE")
                 .replace("tier_now.", "tier_dialect."))])
_TIER_DIALECT = rel("tier_history", pairs=[("customer_id", "customer_id")], condition=_DIALECT_NOW, name="tier_dialect")
_NOW = DatasetField(name="stamp", datatype=DataType.DATETIME, expression="now()")


@pytest.mark.parametrize(("fields", "relationships", "dimension", "zone", "reads"), [
    ([_today("current_date()")], [tier_now()], "orders.today", None, True),
    ([_today("current_date()")], [tier_now()], "orders.today", NEW_YORK, False),
    ([_NOW], [tier_now()], "orders.stamp", NEW_YORK, True),
    ([_today(_DIALECT_TODAY)], [tier_now()], "orders.today", None, True),
    ([_today(_DIALECT_TODAY)], [tier_now()], "orders.today", NEW_YORK, False),
    ([], [_TIER_DIALECT], "orders.tier_dialect.tier", None, True),
    ([], [_TIER_DIALECT], "orders.tier_dialect.tier", NEW_YORK, False),
    ([_today("cast(order_date as date)")], [tier_now()], "orders.today", None, False),
], ids=["derived field", "derived field under a zone", "derived now() under a zone", "dialect-entry field",
        "dialect-entry field under a zone", "dialect-only condition", "dialect-only condition under a zone",
        "no clock"])
async def test_a_definitions_clock_decides_whether_the_query_reads_the_clock(
    fields: list[DatasetField], relationships: list[Any], dimension: str, zone: Optional[str], reads: bool,
) -> None:
    datasets = all_datasets(orders=orders_dataset(relationships, fields=fields))
    async with _engine("duckdb", datasets) as eng:
        prepared = await _prepared(eng, q(dimensions=[dimension], metrics=[REVENUE], **_zone(zone)))
    assert prepared.reads_clock is reads


@pytest.mark.parametrize("zone", [None, TOKYO])
async def test_a_dataset_filters_clock_reads_the_clock(zone: Optional[str]) -> None:
    datasets = all_datasets(orders=orders_dataset([tier_now()], filters=["order_date <= CURRENT_DATE"]))
    async with _engine("duckdb", datasets) as eng:
        prepared = await _prepared(eng, q(metrics=[REVENUE], **_zone(zone)))
    assert prepared.reads_clock is True


async def test_a_derived_fields_clock_is_not_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec queries/date-functions: both executions run against the database."""
    calls: list[str] = []
    original = SlayerSQLClient.execute

    async def spy(self: SlayerSQLClient, sql: str, timeout_seconds: int = 120) -> Any:
        calls.append(sql)
        return await original(self, sql=sql, timeout_seconds=timeout_seconds)

    monkeypatch.setattr(SlayerSQLClient, "execute", spy)
    datasets = all_datasets(orders=orders_dataset([tier_now()], fields=[_today("current_date()")]))
    query = q(dimensions=["orders.today"], metrics=[REVENUE])
    async with _engine("sqlite", datasets, cache=True) as eng:
        await eng.execute(query, cache=True)
        await eng.execute(query, cache=True)
        assert eng.cache_size == 0
    assert len([s for s in calls if "slayer_rk_" not in s]) == 2


# --------------------------------------------------------------------------- #
# Emission: the database clock calls a zone reads, and those it keeps
# --------------------------------------------------------------------------- #
async def _emitted(dialect: str, expression: Any, *, zone: Optional[str] = NEW_YORK) -> str:
    orders = orders_dataset([tier_now()], fields=[DatasetField(name="v", datatype=DataType.FLOAT,
                                                               expression=expression)])
    first, *rest = all_datasets(orders=orders)
    return await _engine_generate(query=q(dimensions=["orders.v"], metrics=[REVENUE], **_zone(zone)), dataset=first,
                                  extra_datasets=rest, dialect=dialect, clock=PinnedClock(CLOCK))


def _entry(dialect: str, sql: str) -> ExpressionObject:
    return ExpressionObject(nonportable_dialects=[DialectEntry(dialect=dialect, expression=sql)])


async def test_oracle_reads_sysdate_as_a_date_carrying_its_time() -> None:
    sql = await _emitted("oracle", _entry("ORACLE", "(SYSDATE - order_date) / 365"))
    assert "SYSDATE" not in sql.upper()
    assert "TO_DATE('2024-12-31 22:00:00', 'YYYY-MM-DD HH24:MI:SS')" in sql


async def test_a_dialect_entrys_epoch_of_now_matches_the_portable_form() -> None:
    epoch = DatasetField(name="epoch", datatype=DataType.FLOAT,
                         expression=_entry("DUCKDB", "EXTRACT(EPOCH FROM now())"))
    datasets = all_datasets(orders=orders_dataset([tier_now()], fields=[epoch]))
    async with _engine("duckdb", datasets) as eng:
        resp = await eng.execute(q(dimensions=["orders.epoch", {"field": "date_part('epoch', now())", "alias": "inline"}],
                                   metrics=[REVENUE], time_zone=NEW_YORK))
    [row] = resp.data
    assert float(row["orders.epoch"]) == float(row["inline"])


@pytest.mark.parametrize(("dialect", "entry", "kept"), [
    ("SNOWFLAKE", "DATEDIFF('day', order_date, SYSDATE())", "SYSDATE()"),
    ("CLICKHOUSE", "dateDiff('day', order_date, toDate(now('UTC')))", "NOW('UTC')"),
    ("DUCKDB", "date_diff('day', order_date, CAST(now() AT TIME ZONE 'UTC' AS DATE))", "AT TIME ZONE 'UTC'"),
])
async def test_a_clock_call_naming_its_zone_is_kept(dialect: str, entry: str, kept: str) -> None:
    sql = await _emitted(dialect.lower(), _entry(dialect, entry))
    assert kept in sql.upper()


@pytest.mark.parametrize(("dialect", "sql", "call"), [
    ("postgres", "CURRENT_DATE", ClockCall(name="current_date", reading="date")),
    ("postgres", "now()", ClockCall(name="now")),
    ("postgres", "LOCALTIME", ClockCall(name="current_time", reading="time")),
    ("postgres", "'today'::date", ClockCall(name="current_date", reading="date")),
    ("postgres", "'yesterday'::timestamp", ClockCall(name="current_date", days=-1)),
    ("postgres", "timeofday()", ClockCall(name="now", local=False)),
    ("postgres", "transaction_timestamp()", ClockCall(name="now", local=False)),
    ("postgres", "now() AT TIME ZONE 'UTC'", ClockCall(name="now", local=False)),
    ("tsql", "GETDATE()", ClockCall(name="now")),
    ("tsql", "GETUTCDATE()", ClockCall(name="now", local=False)),
    ("mysql", "SYSDATE()", ClockCall(name="now")),
    ("mysql", "UTC_TIMESTAMP()", ClockCall(name="now", local=False)),
    ("mysql", "UNIX_TIMESTAMP()", ClockCall(name="now", local=False)),
    ("clickhouse", "today()", ClockCall(name="current_date", reading="date")),
    ("clickhouse", "yesterday()", ClockCall(name="current_date", reading="date", days=-1)),
    ("clickhouse", "now64()", ClockCall(name="now")),
    ("clickhouse", "now('UTC')", ClockCall(name="now", local=False)),
    ("duckdb", "get_current_timestamp()", ClockCall(name="now")),
    ("bigquery", "CURRENT_DATETIME()", ClockCall(name="now")),
    ("snowflake", "SYSDATE()", ClockCall(name="now", local=False)),
    ("oracle", "SYSDATE", ClockCall(name="now", reading="date_time")),
    ("oracle", "CURRENT_DATE", ClockCall(name="now", reading="date_time")),
    ("sqlite", "date('now')", ClockCall(name="now", local=False)),
    ("sqlite", "datetime('now', '-1 day')", ClockCall(name="now", local=False)),
    ("sqlite", "strftime('%Y', 'now')", ClockCall(name="now", local=False)),
    ("sqlite", "julianday('now')", ClockCall(name="now", local=False)),
])
def test_each_database_clock_call_is_named(dialect: str, sql: str, call: ClockCall) -> None:
    reader = get_dialect(dialect)
    assert [c for c in map(reader.database_clock, _parsed(sql, dialect).walk()) if c] == [call]


@pytest.mark.parametrize(("dialect", "sql"), [
    ("mysql", "UNIX_TIMESTAMP(order_date)"), ("sqlite", "lower('now')"), ("postgres", "'now'"),
    ("postgres", "amount + 1"),
])
def test_a_call_reading_no_clock_is_not_named(dialect: str, sql: str) -> None:
    reader = get_dialect(dialect)
    assert not any(map(reader.database_clock, _parsed(sql, dialect).walk()))


def test_a_zone_reads_local_clock_calls_and_keeps_utc_ones() -> None:
    dialect = dialect_for_ds_type("postgres").zoned(zone=NEW_YORK, now=datetime(2024, 12, 31, 22, 0))
    tree = _parsed("CURRENT_DATE + 1 > CAST(now() AS DATE) AND x < transaction_timestamp()", "postgres")
    out = with_zone_clock(tree, dialect=dialect)
    text = out.sql(dialect="postgres")
    assert "CURRENT_DATE" not in text
    assert "NOW()" not in text.upper()
    assert "'2024-12-31'" in text
    assert "'2024-12-31 22:00:00'" in text
    assert "TRANSACTION_TIMESTAMP()" in text.upper()
    assert reads_clock(out, dialect=dialect)  # the zone's now() and transaction_timestamp() read the clock


def test_a_zones_current_date_reading_reads_no_clock() -> None:
    dialect = dialect_for_ds_type("postgres").zoned(zone=NEW_YORK, now=datetime(2024, 12, 31, 22, 0))
    out = with_zone_clock(_parsed("x < CURRENT_DATE", "postgres"), dialect=dialect)
    assert not reads_clock(out, dialect=dialect)


def test_without_a_zone_clock_calls_are_kept() -> None:
    tree = _parsed("CURRENT_DATE", "postgres")
    assert with_zone_clock(tree, dialect=dialect_for_ds_type("postgres")) is tree
