"""BigQuery: SLayer's TIMESTAMP is naive DATETIME; a zoned TIMESTAMP column compares through a cast of the other side."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import base as dialects_base
from slayer.sql.dialects import dialect_for_sa_backend, get_dialect
from slayer.sql.dialects.reflection import TableLocation, column_from_sa_type
from tests._dev1840_fixtures import dev1840_datasets, signup_month_td
from tests._dev1919_fixtures import WINDOWED_PARAM
from tests._dev2015_fixtures import JAN_MAR, TWO_FACTS, spine_datasets, spine_td
from tests._dev2120_fixtures import emit_lib, lib_dataset, lib_query
from tests._engine_helpers import _engine_generate


def _zoned_lib() -> SlayerDataset:
    base = lib_dataset()
    return base.model_copy(update={"fields": [
        c.model_copy(update={"db_type": "TIMESTAMP", "datatype": DataType.DATETIME_TZ}) if c.name == "ts" else c
        for c in base.fields]})


async def _sql(expr: str, *, dialect: str = "bigquery", filtered: bool = False, zoned: bool = False) -> str:
    query = lib_query(filters=[expr]) if filtered else lib_query(expr)
    sql = await emit_lib(query, dialect=dialect, datasets=[_zoned_lib()] if zoned else None)
    return " ".join(sql.upper().split())


class TestNaiveValues:
    async def test_now_is_current_datetime(self) -> None:
        sql = await _sql("now()")
        assert "CURRENT_DATETIME()" in sql, sql
        assert "CURRENT_TIMESTAMP" not in sql, sql

    @pytest.mark.parametrize("expr", ["TRY_CAST(lib.code AS TIMESTAMP)", "json_value(lib.payload, '$.t' RETURNING TIMESTAMP)"])
    async def test_portable_timestamp_casts_read_as_datetime(self, expr: str) -> None:
        sql = await _sql(expr)
        assert "AS DATETIME)" in sql, sql
        assert "AS TIMESTAMP)" not in sql, sql

    async def test_author_cast_is_the_databases_own(self) -> None:
        assert "CAST(LIB.CODE AS TIMESTAMP)" in await _sql("CAST(lib.code AS TIMESTAMP)")

    @pytest.mark.parametrize("unit", ["hour", "day", "week", "month"])
    async def test_date_add_stays_datetime(self, unit: str) -> None:
        sql = await _sql(f"date_add(lib.ts, 1, '{unit}')")
        assert "DATETIME_ADD(CAST(LIB.TS AS DATETIME)" in sql, sql
        assert "TIMESTAMP" not in sql, sql

    async def test_sub_day_date_diff_uses_datetime_functions(self) -> None:
        sql = await _sql("date_diff('hour', lib.ts, now())")
        assert "DATETIME_DIFF(" in sql, sql
        assert "DATETIME_TRUNC(" in sql, sql
        assert "TIMESTAMP_" not in sql, sql

    async def test_naive_column_compares_with_now_directly(self) -> None:
        assert "WHERE LIB.TS < CURRENT_DATETIME()" in await _sql("lib.ts < now()", filtered=True)


class TestZonedColumn:
    @pytest.mark.parametrize(("expr", "where"), [
        ("lib.ts < now()", "LIB.TS < CAST(CURRENT_DATETIME() AS TIMESTAMP)"),
        ("now() > lib.ts", "CAST(CURRENT_DATETIME() AS TIMESTAMP) > LIB.TS"),
        ("lib.ts < date_add(now(), -1, 'day')", "LIB.TS < CAST(DATETIME_ADD(CURRENT_DATETIME(), INTERVAL -1 DAY) AS TIMESTAMP)"),
    ])
    async def test_other_side_converts_and_the_column_stays_bare(self, expr: str, where: str) -> None:
        assert f"WHERE {where}" in await _sql(expr, filtered=True, zoned=True)

    async def test_temporal_literal_keeps_its_iso_text(self) -> None:
        sql = await _sql("lib.ts > TIMESTAMP '2024-01-01 10:00'", filtered=True, zoned=True)
        assert "WHERE LIB.TS > '2024-01-01 10:00:00'" in sql, sql

    async def test_column_against_itself_is_untouched(self) -> None:
        assert "WHERE LIB.TS = LIB.TS" in await _sql("lib.ts = lib.ts", filtered=True, zoned=True)

    async def test_a_stage_reads_the_zoned_column_naive(self) -> None:
        s1 = SlayerQuery.model_validate({"name": "s1", "population": "lib", "dimensions": ["lib.id", "lib.ts"]})
        root = SlayerQuery.model_validate({"population": "s1", "dimensions": ["s1.id"], "filters": ["s1.ts < now()"]})
        sql = " ".join((await _engine_generate(query=[s1, root], dataset=_zoned_lib(), dialect="bigquery")).upper().split())
        assert "CAST(LIB.TS AS DATETIME) AS `LIB___TS`" in sql, sql
        assert "WHERE S1.`TS` < CURRENT_DATETIME()" in sql, sql

    async def test_other_dialects_ignore_the_db_type(self) -> None:
        zoned = await _sql("lib.ts < now()", dialect="postgres", filtered=True, zoned=True)
        assert zoned == await _sql("lib.ts < now()", dialect="postgres", filtered=True)


class TestZonedColumnReadsNaive:
    @pytest.mark.parametrize(("expr", "fragment"), [
        ("lib.ts", "CAST(LIB.TS AS DATETIME) AS `V`"),
        ("coalesce(lib.ts, now())", "COALESCE(CAST(LIB.TS AS DATETIME), CURRENT_DATETIME())"),
        ("date_trunc('month', lib.ts)", "DATE_TRUNC(CAST(LIB.TS AS DATETIME), MONTH)"),
    ])
    async def test_value_positions(self, expr: str, fragment: str) -> None:
        assert fragment in await _sql(expr, zoned=True)

    async def test_time_dimension_bucket_and_date_range(self) -> None:
        query = SlayerQuery.model_validate({
            "population": "lib",
            "metrics": [{"metric": "count(lib.*)"}],
            "time_dimensions": [
            {"field": "lib.ts", "granularity": "month", "date_range": ["2024-01-01", "2024-03-31"]}],
        })
        sql = " ".join((await _engine_generate(query=query, dataset=_zoned_lib(), dialect="bigquery")).upper().split())
        assert "DATE_TRUNC(CAST(LIB.TS AS DATETIME), MONTH)" in sql, sql
        assert "LIB.TS >= '2024-01-01 00:00:00'" in sql, sql

    @pytest.mark.parametrize(("formula", "fragment"), [
        ("max(lib.ts)", "MAX(CAST(LIB.TS AS DATETIME))"), ("count_distinct(lib.ts)", "COUNT(DISTINCT CAST(LIB.TS AS DATETIME))"),
    ])
    async def test_aggregate_input_reads_naive(self, formula: str, fragment: str) -> None:
        query = SlayerQuery.model_validate({"population": "lib", "metrics": [{"metric": formula, "alias": "agg_v"}]})
        sql = " ".join((await _engine_generate(query=query, dataset=_zoned_lib(), dialect="bigquery")).upper().split())
        assert fragment in sql, sql

    async def test_derived_aggregate_source_reads_naive_once(self) -> None:
        base = _zoned_lib()
        model = base.model_copy(update={"fields": [*base.fields, DatasetField(
            name="ts_shifted", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="BIGQUERY", expression="TIMESTAMP_ADD(ts, INTERVAL 1 HOUR)")]), datatype=DataType.DATETIME_TZ, db_type="TIMESTAMP")]})
        query = SlayerQuery.model_validate({"population": "lib", "metrics": [{"metric": "max(lib.ts_shifted)",
                                                                                 "alias": "agg_v"}]})
        sql = " ".join((await _engine_generate(query=query, dataset=model, dialect="bigquery")).upper().split())
        assert "MAX(CAST(TIMESTAMP_ADD(LIB.TS, INTERVAL '1' HOUR) AS DATETIME))" in sql, sql
        assert "AS DATETIME) AS DATETIME))" not in sql, sql

    @pytest.mark.parametrize("agg", ["first", "last"])
    async def test_ranked_pick_reads_naive(self, agg: str) -> None:
        query = SlayerQuery.model_validate({
            "population": "lib",
            "metrics": [{"metric": f"{agg}(lib.ts)", "alias": "agg_v"}],
            "time_dimensions": [{"field": "lib.ts", "granularity": "month"}],
        })
        sql = " ".join((await _engine_generate(query=query, dataset=_zoned_lib(), dialect="bigquery")).upper().split())
        assert "CAST(LIB.TS AS DATETIME) AS _VAL_1" in sql, sql

    async def test_derived_time_column_reads_naive(self) -> None:
        base = _zoned_lib()
        model = base.model_copy(update={"fields": [*base.fields, DatasetField(
            name="ts_shifted", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="BIGQUERY", expression="TIMESTAMP_ADD(ts, INTERVAL 1 HOUR)")]), datatype=DataType.DATETIME_TZ, db_type="TIMESTAMP")]})
        query = SlayerQuery.model_validate({"population": "lib", "metrics": [{"metric": "count(lib.*)"}],
                                            "time_dimensions": [{"field": "lib.ts_shifted", "granularity": "month"}]})
        sql = " ".join((await _engine_generate(query=query, dataset=model, dialect="bigquery")).upper().split())
        assert "DATE_TRUNC(CAST(TIMESTAMP_ADD(LIB.TS, INTERVAL '1' HOUR) AS DATETIME), MONTH)" in sql, sql

    @pytest.mark.parametrize(("target_db_type", "on"), [
        (None, "ON CAST(a.at_raw AS DATETIME) = b.bt"), ("TIMESTAMP", "ON a.at_raw = b.bt"),
    ])
    async def test_join_keys_meet_in_one_type(self, target_db_type: str | None, on: str) -> None:
        # The zoned key's logical name differs from its physical one.
        a = SlayerDataset(name="a", sql_table="a", data_source="test", relationships=[
            DatasetRelationship(to="b", from_columns=["at"], to_columns=["bt"])], fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="at", expression="at_raw", datatype=DataType.DATETIME_TZ, db_type="TIMESTAMP"),
            DatasetField(name="ts_shifted", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="BIGQUERY", expression="TIMESTAMP_ADD(at_raw, INTERVAL 1 HOUR)")]), datatype=DataType.DATETIME)])
        b = SlayerDataset(name="b", sql_table="b", data_source="test", fields=[
            DatasetField(name="bt", datatype=DataType.DATETIME if target_db_type is None else DataType.DATETIME_TZ,
                         db_type=target_db_type, primary_key=True),
            DatasetField(name="label", datatype=DataType.STRING)])
        query = SlayerQuery.model_validate({"population": "a", "dimensions": ["b.label"]})
        sql = await _engine_generate(query=query, dataset=a, extra_datasets=[b], dialect="bigquery")
        assert on in " ".join(sql.split()), sql

    async def test_join_key_type_comes_from_the_named_column(self) -> None:
        # An earlier column sharing the key's physical spelling must not decide the key's read.
        a = SlayerDataset(name="a", sql_table="a", data_source="test", relationships=[
            DatasetRelationship(to="b", from_columns=["at"], to_columns=["bt"])], fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="at_copy", expression="at_raw", datatype=DataType.DATETIME),
            DatasetField(name="at", expression="at_raw", datatype=DataType.DATETIME_TZ, db_type="TIMESTAMP")])
        b = SlayerDataset(name="b", sql_table="b", data_source="test", fields=[
            DatasetField(name="bt", datatype=DataType.DATETIME, primary_key=True),
            DatasetField(name="label", datatype=DataType.STRING)])
        query = SlayerQuery.model_validate({"population": "a", "dimensions": ["b.label"]})
        sql = await _engine_generate(query=query, dataset=a, extra_datasets=[b], dialect="bigquery")
        assert "ON CAST(a.at_raw AS DATETIME) = b.bt" in " ".join(sql.split()), sql

    async def test_window_time_reads_naive(self) -> None:
        models = _zoned(dev1840_datasets(), {("customers", "signup_at")})
        query = SlayerQuery.model_validate({"population": "orders", "time_dimensions": signup_month_td(),
                                            "metrics": [{"metric": WINDOWED_PARAM, "alias": "w"}]})
        sql = await _engine_generate(query=query, dataset=models[0], extra_datasets=models[1:], dialect="bigquery",
                                     validate=False)
        assert "CAST(customers.signup_at AS DATETIME) AS _w_time" in " ".join(sql.split()), sql

    async def test_spine_fact_bucket_reads_naive(self) -> None:
        models = spine_datasets()
        models = _zoned(models, {(m.name, c.name) for m in models for c in m.fields
                                 if m.name in ("orders", "returns") and c.datatype in (DataType.DATE, DataType.DATETIME)})
        query = SlayerQuery.model_validate({"population": "customers", "metrics": TWO_FACTS,
                                            "dimensions": ["customers.region"],
                                            "time_dimensions": [spine_td(date_range=JAN_MAR)]})
        sql = " ".join((await _engine_generate(query=query, dataset=models[0], extra_datasets=models[1:],
                                               dialect="bigquery", validate=False)).split())
        assert "DATE_TRUNC(CAST(orders.order_date AS DATETIME), MONTH)" in sql, sql
        assert "orders.order_date >= '2025-01-01 00:00:00'" in sql, sql


def _zoned(datasets: list[SlayerDataset], fields: set[tuple[str, str]]) -> list[SlayerDataset]:
    return [m.model_copy(update={"fields": [
        c.model_copy(update={"db_type": "TIMESTAMP", "datatype": DataType.DATETIME_TZ}) if (m.name, c.name) in fields else c
        for c in m.fields]}) for m in datasets]


class TestIngestionRecordsZonedType:
    @pytest.mark.parametrize(("sa_type", "zoned", "db_type"), [
        (sa.TIMESTAMP(), frozenset({"TIMESTAMP"}), "TIMESTAMP"),
        (sa.DATETIME(), frozenset({"TIMESTAMP"}), None),
        (sa.TIMESTAMP(), frozenset(), None),
    ])
    def test_inspector_column(self, sa_type: sa.types.TypeEngine, zoned: frozenset[str], db_type: str | None) -> None:
        col = column_from_sa_type(name="ts", sa_type=sa_type, zoned_types=zoned)
        assert col.type is DataType.DATETIME
        assert col.db_type == db_type

    @pytest.mark.parametrize(("dialect", "db_type"), [("bigquery", "TIMESTAMP"), ("postgresql", None)])
    def test_inspector_path_reads_the_engine_dialect(self, dialect: str, db_type: str | None) -> None:
        cols = dialect_for_sa_backend(dialect).columns_from_inspector(
            [{"name": "ts", "type": sa.TIMESTAMP()}], connection=None, inspector=None, location=TableLocation(name="t"))
        assert [c.db_type for c in cols] == [db_type]

    @pytest.mark.parametrize(("dialect", "expected"), [
        ("bigquery", {"ts": "TIMESTAMP", "dt": None}), ("postgres", {"ts": None, "dt": None}),
    ])
    def test_information_schema_fallback(self, dialect: str, expected: dict[str, str | None]) -> None:
        inspector = MagicMock()
        inspector.get_columns.side_effect = RuntimeError("no inspector")
        with patch.object(dialects_base, "fetch", return_value=[("ts", "TIMESTAMP"), ("dt", "DATETIME")]):
            result = get_dialect(dialect).reflect_columns(
                connection=None, inspector=inspector, table="t", schema="s", catalog=None)
        assert {c.name: c.db_type for c in result} == expected

    @pytest.mark.parametrize(("dialect", "expected"), [
        ("snowflake", {"doc": "VARIANT", "tags": "ARRAY"}), ("postgres", {"doc": None, "tags": "ARRAY"}),
    ])
    def test_information_schema_fallback_keeps_the_dialects_json_types(
        self, dialect: str, expected: dict[str, str | None],
    ) -> None:
        inspector = MagicMock()
        inspector.get_columns.side_effect = RuntimeError("no inspector")
        with patch.object(dialects_base, "fetch", return_value=[("doc", "VARIANT"), ("tags", "ARRAY")]):
            result = get_dialect(dialect).reflect_columns(
                connection=None, inspector=inspector, table="t", schema="s", catalog=None)
        assert {c.name: c.db_type for c in result} == expected
