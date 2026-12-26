"""One Oracle type map for ingestion, drift, the column-type probe and result decoding (spec: queries/time-of-day ›
Database time-of-day columns ingest as Time; queries/exact-decimals)."""

from __future__ import annotations

import asyncio
import json
import tempfile
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import patch

import oracledb
import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import oracle

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import base as dialects_base
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import TableLocation
from slayer.storage.yaml_storage import YAMLStorage
from tests import _oracle_fake as fake
from tests._dev2120_fixtures import patch_profile
from tests._engine_helpers import owned_query_engine
from tests._time_of_day_fixtures import d, is_time, m, q, shifts_dataset

ORACLE = dialect_for_ds_type("oracle")
D = DataType
START = "shifts.starts_at"

#: An Inspector type (SQLAlchemy's Oracle reflection) and the type it ingests as.
INSPECTOR_TYPES: list[tuple[str, sa.types.TypeEngine, DataType]] = [
    ("number-p-0", oracle.NUMBER(precision=10, scale=0), D.INTEGER),
    ("number-38-0", oracle.NUMBER(precision=38, scale=0), D.INTEGER),
    ("integer", sa.INTEGER(), D.INTEGER),
    ("number-p-s", oracle.NUMBER(precision=10, scale=2), D.DECIMAL),
    ("number", oracle.NUMBER(), D.DECIMAL),
    ("binary-float", oracle.BINARY_FLOAT(), D.FLOAT),
    ("binary-double", oracle.BINARY_DOUBLE(), D.FLOAT),
    ("float", oracle.FLOAT(binary_precision=126), D.FLOAT),
    ("varchar2", oracle.VARCHAR2(20), D.STRING),
    ("nvarchar2", oracle.NVARCHAR2(20), D.STRING),
    ("char", sa.CHAR(3), D.STRING),
    ("nchar", sa.NCHAR(3), D.STRING),
    ("clob", sa.CLOB(), D.STRING),
    ("nclob", oracle.NCLOB(), D.STRING),
    ("date", oracle.DATE(), D.DATETIME),
    ("timestamp", oracle.TIMESTAMP(), D.DATETIME),
    ("timestamp-tz", oracle.TIMESTAMP(timezone=True), D.DATETIME_TZ),
    ("timestamp-ltz", oracle.TIMESTAMP(local_timezone=True), D.DATETIME_TZ),
    ("interval-day-0", oracle.INTERVAL(day_precision=0, second_precision=6), D.TIME),
    ("interval-day-0-sec-3", oracle.INTERVAL(day_precision=0, second_precision=3), D.TIME),
    ("interval-day-9", oracle.INTERVAL(day_precision=9, second_precision=6), D.OPAQUE),
    ("raw", oracle.RAW(16), D.OPAQUE),
    ("blob", sa.BLOB(), D.OPAQUE),
]
#: A column SQLAlchemy cannot type (``NullType``), its catalog type, and the type it ingests as.
CATALOG_TYPES: list[tuple[str, str, DataType]] = [
    ("boolean", "BOOLEAN", D.BOOLEAN),
    ("interval-year-month", "INTERVAL YEAR(2) TO MONTH", D.OPAQUE),
    ("json", "JSON", D.OPAQUE),
    ("xmltype", "XMLTYPE", D.OPAQUE),
    ("collection", "NUMLIST", D.OPAQUE),
]
#: A reflected INTERVAL carries no precisions: its catalog type, and the type it ingests as.
INTERVAL_CATALOG_TYPES: list[tuple[str, str, DataType]] = [
    ("interval-day-0", "INTERVAL DAY(0) TO SECOND(6)", D.TIME),
    ("interval-day-0-sec-3", "INTERVAL DAY(0) TO SECOND(3)", D.TIME),
    ("interval-day-9", "INTERVAL DAY(9) TO SECOND(6)", D.OPAQUE),
    ("interval-day-default", "INTERVAL DAY(2) TO SECOND(6)", D.OPAQUE),
]
#: A thin-mode description's (type code, precision, scale) and the type the column-type probe reads.
DESCRIPTIONS: list[tuple[str, Any, int | None, int | None, DataType]] = [
    ("number-p-0", oracledb.DB_TYPE_NUMBER, 10, 0, D.INTEGER),
    ("number-p-s", oracledb.DB_TYPE_NUMBER, 10, 2, D.DECIMAL),
    ("number", oracledb.DB_TYPE_NUMBER, 0, -127, D.DECIMAL),
    ("float", oracledb.DB_TYPE_NUMBER, 126, -127, D.FLOAT),
    ("binary-float", oracledb.DB_TYPE_BINARY_FLOAT, None, None, D.FLOAT),
    ("binary-double", oracledb.DB_TYPE_BINARY_DOUBLE, None, None, D.FLOAT),
    ("varchar", oracledb.DB_TYPE_VARCHAR, None, None, D.STRING),
    ("nvarchar", oracledb.DB_TYPE_NVARCHAR, None, None, D.STRING),
    ("char", oracledb.DB_TYPE_CHAR, None, None, D.STRING),
    ("nchar", oracledb.DB_TYPE_NCHAR, None, None, D.STRING),
    ("clob", oracledb.DB_TYPE_CLOB, None, None, D.STRING),
    ("nclob", oracledb.DB_TYPE_NCLOB, None, None, D.STRING),
    ("date", oracledb.DB_TYPE_DATE, None, None, D.DATETIME),
    ("timestamp", oracledb.DB_TYPE_TIMESTAMP, 0, 6, D.DATETIME),
    ("timestamp-tz", oracledb.DB_TYPE_TIMESTAMP_TZ, 0, 6, D.DATETIME_TZ),
    ("timestamp-ltz", oracledb.DB_TYPE_TIMESTAMP_LTZ, 0, 6, D.DATETIME_TZ),
    ("interval-day-0", oracledb.DB_TYPE_INTERVAL_DS, 0, 6, D.TIME),
    ("interval-day-9", oracledb.DB_TYPE_INTERVAL_DS, 9, 6, D.OPAQUE),
    ("interval-year-month", oracledb.DB_TYPE_INTERVAL_YM, 2, 0, D.OPAQUE),
    ("boolean", oracledb.DB_TYPE_BOOLEAN, None, None, D.BOOLEAN),
    ("raw", oracledb.DB_TYPE_RAW, None, None, D.OPAQUE),
    ("blob", oracledb.DB_TYPE_BLOB, None, None, D.OPAQUE),
    ("json", oracledb.DB_TYPE_JSON, None, None, D.OPAQUE),
    ("object", oracledb.DB_TYPE_OBJECT, None, None, D.OPAQUE),
]


class _Inspector:
    dialect = oracle.dialect()


def _reflected(raw: list[dict[str, Any]]) -> dict[str, DataType]:
    columns = ORACLE.columns_from_inspector(raw, connection=None, inspector=_Inspector(),
                                            location=TableLocation(name="t"))
    return {c.name: c.narrowed_type for c in columns}


class TestIngestion:
    @pytest.mark.parametrize(("name", "sa_type", "expected"), INSPECTOR_TYPES, ids=[n for n, _, _ in INSPECTOR_TYPES])
    def test_an_inspector_type(self, name: str, sa_type: sa.types.TypeEngine, expected: DataType) -> None:
        assert _reflected([{"name": name, "type": sa_type}]) == {name: expected}

    @pytest.mark.parametrize(("name", "declared", "expected"), CATALOG_TYPES, ids=[n for n, _, _ in CATALOG_TYPES])
    def test_a_type_the_driver_cannot_name_reads_its_catalog_type(self, name: str, declared: str,
                                                                 expected: DataType) -> None:
        raw = [{"name": name, "type": sa.types.NullType()}, {"name": "label", "type": oracle.VARCHAR2(10)}]
        with patch.object(dialects_base, "fetch", return_value=[(name, declared)]):
            assert _reflected(raw) == {name: expected, "label": D.STRING}

    @pytest.mark.parametrize("sa_type", [sa.types.NullType(), oracle.INTERVAL()], ids=["untyped", "interval"])
    def test_a_catalog_typed_column_keeps_its_quoted_name(self, sa_type: sa.types.TypeEngine) -> None:
        raw = [{"name": sa.sql.quoted_name("payload", quote=True), "type": sa_type}]
        with patch.object(dialects_base, "fetch", return_value=[("payload", "JSON")]):
            (column,) = ORACLE.columns_from_inspector(raw, connection=None, inspector=_Inspector(),
                                                      location=TableLocation(name="t"))
        assert column.quoted

    @pytest.mark.parametrize(("name", "declared", "expected"), INTERVAL_CATALOG_TYPES,
                             ids=[n for n, _, _ in INTERVAL_CATALOG_TYPES])
    def test_a_reflected_interval_reads_its_catalog_type(self, name: str, declared: str, expected: DataType) -> None:
        raw = [{"name": name, "type": oracle.INTERVAL()}, {"name": "label", "type": oracle.VARCHAR2(10)}]
        with patch.object(dialects_base, "fetch", return_value=[(name, declared)]):
            assert _reflected(raw) == {name: expected, "label": D.STRING}


class TestProbe:
    @pytest.mark.parametrize(("name", "code", "precision", "scale", "expected"), DESCRIPTIONS,
                             ids=[n for n, *_ in DESCRIPTIONS])
    def test_a_driver_description(self, name: str, code: Any, precision: int | None, scale: int | None,
                                  expected: DataType) -> None:
        described = ORACLE.describe_cursor_column((name, code, None, None, precision, scale, True))
        assert described is not None
        assert described.type is expected


class TestJsonCells:
    def test_a_decoded_json_cell_reads_as_json_text(self) -> None:
        """Thin mode decodes a JSON column (numbers as Decimal); the cell is JSON text again."""
        readers = ORACLE.result_readers([("o", oracledb.DB_TYPE_JSON, None, None, None, None, True),
                                         ("n", oracledb.DB_TYPE_NUMBER, None, None, 10, 0, True)])
        assert set(readers) == {0}
        assert json.loads(readers[0]({"a": Decimal(1), "b": [True, None]})) == {"a": 1, "b": [True, None]}
        assert readers[0]('{"a":1}') == '{"a":1}'


@pytest.fixture
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.mark.usefixtures("_fresh_engines")
class TestOverTheDriver:
    def test_a_statement_is_typed_by_its_description(self, monkeypatch: pytest.MonkeyPatch) -> None:
        server = fake.install(monkeypatch)
        server.answers("_types", rows=[], columns=[
            fake.Column(name="N", precision=10, scale=0),
            fake.Column(name="AMOUNT", precision=12, scale=4),
            fake.Column(name="OPENS", type_code=oracledb.DB_TYPE_INTERVAL_DS, precision=0, scale=6),
            fake.Column(name="SPAN", type_code=oracledb.DB_TYPE_INTERVAL_DS, precision=9, scale=6),
            fake.Column(name="AT", type_code=oracledb.DB_TYPE_DATE),
            fake.Column(name="LABEL", type_code=oracledb.DB_TYPE_VARCHAR),
        ])
        client = SlayerSQLClient(fake.datasource())
        try:
            types = asyncio.run(client.get_result_column_types("SELECT n, amount, opens, span, at, label FROM t"))
        finally:
            client.close()
        assert {name.lower(): column.type for name, column in types.items()} == {
            "n": D.INTEGER, "amount": D.DECIMAL, "opens": D.TIME, "span": D.OPAQUE, "at": D.DATETIME,
            "label": D.STRING}

    def test_slayer_installs_no_output_type_handler_of_its_own(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """SQLAlchemy's handler reads scale > 0 as ``Decimal``, LOBs as values; a second one would replace it."""
        server = fake.install(monkeypatch)
        SlayerSQLClient(fake.datasource()).execute_sync("SELECT 1 AS x FROM dual")
        handler = server.connections[0].outputtypehandler
        assert handler is not None
        assert handler.__module__.startswith("sqlalchemy.dialects.oracle"), handler.__module__


# ---------------------------------------------------------------------------
# Result decoding
# ---------------------------------------------------------------------------


def _ledger() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "ledger", "source": "ledger", "data_source": "test", "primary_key": ["id"],
        "fields": [DatasetField(name="id", datatype=D.INTEGER), DatasetField(name="amount", datatype=D.DECIMAL)],
    })


@asynccontextmanager
async def _served(monkeypatch: pytest.MonkeyPatch, row: dict[str, Any],
                  dataset: SlayerDataset) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine on an Oracle datasource whose database answers every statement with ``row``."""

    async def answer(self, sql, timeout_seconds=120):  # NOSONAR(S7503) — must stay async
        return ExecutionResult(rows=[dict(row)])

    monkeypatch.setattr(SlayerSQLClient, "execute", answer)
    patch_profile(monkeypatch, version=(23, 4, 0))
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        ds = fake.datasource("test")
        async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
            await storage.save_dataset(dataset, _validate=False)
            yield engine


class TestDecimalCells:
    @pytest.mark.parametrize(("cell", "expected"), [
        (37, Decimal(37)), (0, Decimal(0)), (-12, Decimal(-12)), (10**30, Decimal(10**30)),
        (Decimal("1.25"), Decimal("1.25")), (None, None),
    ])
    def test_a_decimal_cell(self, cell: Any, expected: Decimal | None) -> None:
        [row] = ORACLE.decimal_cells([{"t": cell, "n": 3}], columns=["t"])
        assert row == {"t": expected, "n": 3}
        assert expected is None or type(row["t"]) is Decimal

    async def test_a_whole_sum_of_a_decimal_is_a_decimal(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with _served(monkeypatch, {"total": 37}, _ledger()) as engine:
            resp = await engine.execute(SlayerQuery.model_validate(
                {"population": "ledger", "metrics": [m("sum(ledger.amount)", "total")]}))
        [row] = resp.data
        assert type(row["total"]) is Decimal, row
        assert row["total"] == Decimal(37), row


class TestPlannedCells:
    @pytest.mark.parametrize(("cell", "planned", "expected"), [
        (datetime(2024, 3, 1), D.DATE, date(2024, 3, 1)), (datetime(2024, 3, 1, 10, 30), D.DATE, date(2024, 3, 1)),
        (date(2024, 3, 1), D.DATE, date(2024, 3, 1)), (None, D.DATE, None),
        (1, D.BOOLEAN, True), (0, D.BOOLEAN, False), (Decimal(1), D.BOOLEAN, True), (True, D.BOOLEAN, True),
        (None, D.BOOLEAN, None), (1, D.INTEGER, 1),
    ], ids=repr)
    def test_a_cell_reads_as_its_planned_type(self, cell: Any, planned: DataType, expected: Any) -> None:
        """An Oracle DATE arrives as a datetime, a boolean before 23ai as 1 / 0; other columns stay."""
        [row] = ORACLE.planned_cells([{"v": cell, "ts": datetime(2024, 3, 1, 10, 30)}],
                                     column_types={"v": planned, "ts": D.DATETIME})
        assert row == {"v": expected, "ts": datetime(2024, 3, 1, 10, 30)}
        assert type(row["v"]) is type(expected)


class TestTimeOfDayCells:
    @pytest.mark.parametrize(("driver", "expected"), [
        (timedelta(hours=9, minutes=30), time(9, 30)),
        (timedelta(0), time(0, 0)),
        (timedelta(hours=10, minutes=30, seconds=45, microseconds=500000), time(10, 30, 45, 500000)),
        (timedelta(hours=23, minutes=59, seconds=59, microseconds=999999), time(23, 59, 59, 999999)),
        (None, None),
    ], ids=repr)
    async def test_an_interval_cell_is_a_time_of_day(self, monkeypatch: pytest.MonkeyPatch, driver: Any,
                                                     expected: time | None) -> None:
        async with _served(monkeypatch, {START: driver}, shifts_dataset()) as engine:
            resp = await engine.execute(q(dimensions=[START]))
        [row] = resp.data
        assert row[START] is None if expected is None else is_time(row[START], expected), row

    @pytest.mark.parametrize(("driver", "named"), [
        (timedelta(hours=24), "24:00:00"), (timedelta(days=1, hours=1), "25:00:00"),
        (-timedelta(hours=1, minutes=30), "-01:30:00"),
    ], ids=repr)
    async def test_a_duration_outside_the_day_fails_the_query(self, monkeypatch: pytest.MonkeyPatch, driver: Any,
                                                              named: str) -> None:
        query = q(dimensions=[START])
        async with _served(monkeypatch, {START: driver}, shifts_dataset()) as engine:
            with pytest.raises(SlayerError) as info:
                await engine.execute(query)
        assert START in str(info.value), str(info.value)
        assert named in str(info.value), str(info.value)

    async def test_a_computed_time_cell(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with _served(monkeypatch, {"v": timedelta(hours=10, minutes=30)}, shifts_dataset()) as engine:
            resp = await engine.execute(q(dimensions=[d("CAST(shifts.label AS TIME)")]))
        assert is_time(resp.data[0]["v"], time(10, 30)), resp.data
