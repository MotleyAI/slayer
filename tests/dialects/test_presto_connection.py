"""Presto through PyHive: result cells, poll interval, statement timeout, current catalog (specs: database/execution,
models/table-names)."""

from __future__ import annotations

import warnings
from collections.abc import Callable
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional
from zoneinfo import ZoneInfo

import pytest
from pyhive import presto

from slayer.core.errors import SlayerError
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.live_schema.schema_scope import SchemaContext
from slayer.sql.dialects.athena import AthenaDialect
from slayer.sql.dialects.presto import PrestoDialect
from tests._engine_helpers import disposable_engine

_TIMEOUT = "query_max_run_time"
#: Nobody listens here: a test reaching the network fails at once.
_HOST, _PORT = "127.0.0.1", 9
TYPED = DatasourceConfig(name="presto_typed", type="presto", host=_HOST, port=_PORT, username="u", catalog="memory",
                         schema_name="default")
URL_ONLY = DatasourceConfig(name="presto_url", type="presto", connection_string=f"presto://u@{_HOST}:{_PORT}/memory/default")
URL_NO_CATALOG = DatasourceConfig(name="presto_bare", type="presto", connection_string=f"presto://u@{_HOST}:{_PORT}")


def _description(*columns: tuple[str, str]) -> list[tuple[Any, ...]]:
    """A PyHive cursor description: ``(name, Presto type text, None, None, None, None, True)`` per column."""
    return [(name, type_code, None, None, None, None, True) for name, type_code in columns]


def _reader(type_code: str, *, column: str = "c") -> Callable[[Any], Any]:
    return PrestoDialect().result_readers(_description((column, type_code)))[0]


class TestCellReaders:
    def test_date(self) -> None:
        value = _reader("date")("2024-01-01")
        assert type(value) is date
        assert value == date(2024, 1, 1)

    @pytest.mark.parametrize(("text", "expected"), [
        ("2024-01-01 10:00:00.123", datetime(2024, 1, 1, 10, 0, 0, 123000)),
        ("2024-01-01 10:00:00.000", datetime(2024, 1, 1, 10, 0, 0)),
    ])
    def test_naive_timestamp(self, text: str, expected: datetime) -> None:
        value = _reader("timestamp")(text)
        assert type(value) is datetime
        assert value.tzinfo is None
        assert value == expected

    @pytest.mark.parametrize(("text", "zone"), [
        ("2024-01-01 10:00:00.123 UTC", timezone.utc),
        ("2024-01-01 10:00:00.123 America/New_York", ZoneInfo("America/New_York")),
        ("2024-01-01 10:00:00.123 +05:30", timezone(timedelta(hours=5, minutes=30))),
    ])
    def test_zoned_timestamp(self, text: str, zone: Any) -> None:
        expected = datetime(2024, 1, 1, 10, 0, 0, 123000, tzinfo=zone)
        value = _reader("timestamp with time zone")(text)
        assert isinstance(value, datetime)
        assert value.tzinfo is not None
        assert value == expected
        assert value.utcoffset() == expected.utcoffset()

    @pytest.mark.parametrize(("text", "expected"), [("10:30:00.123", time(10, 30, 0, 123000)),
                                                    ("10:30:00.000", time(10, 30))])
    def test_time(self, text: str, expected: time) -> None:
        value = _reader("time")(text)
        assert type(value) is time
        assert value.tzinfo is None
        assert value == expected

    @pytest.mark.parametrize(("type_code", "text", "expected"), [
        ("array(varchar)", '[ "Oslo", "Rome" ]', ["Oslo", "Rome"]),
        ("array(varchar(12))", '[ "he said \\"hi\\"", "x,y" ]', ['he said "hi"', "x,y"]),
        ("array(bigint)", "[ 1, null, 3 ]", [1, None, 3]),
        ("array(varchar(1))", '[ "a", null ]', ["a", None]),
        ("array(array(bigint))", '[ "[ 1, 2 ]", "[ 3 ]" ]', [[1, 2], [3]]),
        ("array(date)", '[ "2024-01-01" ]', [date(2024, 1, 1)]),
        ("array(double)", "[ 1.5, 2.0 ]", [1.5, 2.0]),
        ("array(boolean)", "[ true, false ]", [True, False]),
    ])
    def test_array(self, type_code: str, text: str, expected: list[Any]) -> None:
        assert _reader(type_code)(text) == expected

    def test_decimal_elements_are_exact(self) -> None:
        value = _reader("array(decimal(10,2))")('[ "1.50", null ]')
        assert value == [Decimal("1.50"), None]
        assert type(value[0]) is Decimal

    def test_map(self) -> None:
        assert _reader("map(varchar,bigint)")('{\n  "j" : 2,\n  "k" : 1\n}') == {"j": 2, "k": 1}

    def test_row(self) -> None:
        assert _reader("row(a bigint,b varchar)")('[ 1, "x" ]') == {"a": 1, "b": "x"}

    def test_json_keeps_the_server_text(self) -> None:
        readers = PrestoDialect().result_readers(_description(("doc", "json"), ("d", "date")))
        assert 0 not in readers
        assert readers[1]("2024-01-01") == date(2024, 1, 1)

    @pytest.mark.parametrize("type_code", ["timestamp", "date", "time", "timestamp with time zone"])
    def test_malformed_text_fails_naming_the_column(self, type_code: str) -> None:
        read = _reader(type_code, column="created_at")
        with pytest.raises(SlayerError) as info:
            read("not a value")
        assert "created_at" in str(info.value), str(info.value)

    def test_a_map_cell_holding_no_object_fails_naming_the_column(self) -> None:
        read = _reader("map(varchar,bigint)", column="tags")
        with pytest.raises(SlayerError) as info:
            read("[ 1 ]")
        assert "tags" in str(info.value), str(info.value)

    def test_athena_gets_no_readers(self) -> None:
        description = _description(("d", "date"), ("ts", "timestamp"), ("a", "array(varchar)"), ("m", "map(varchar,bigint)"))
        assert AthenaDialect().result_readers(description) == {}


def _poll_interval(ds: DatasourceConfig) -> float:
    raw = engine_factory.get_engine(ds).raw_connection()
    try:
        assert raw.dbapi_connection is not None
        return raw.dbapi_connection.cursor()._poll_interval
    finally:
        raw.close()


@pytest.mark.parametrize("ds", [TYPED, URL_ONLY], ids=["typed", "connection_string"])
def test_engine_polls_within_50ms(ds: DatasourceConfig) -> None:
    assert _poll_interval(ds) <= 0.05


def _session_props(conn: Any) -> dict[str, str]:
    return dict(conn.cursor()._session_props)


class TestStatementTimeout:
    def test_no_set_session_statement(self) -> None:
        assert PrestoDialect().statement_timeout(120) is None

    @pytest.mark.parametrize("configured", [
        None, {"join_distribution_type": "BROADCAST"}, {_TIMEOUT: "30m", "join_distribution_type": "BROADCAST"},
    ], ids=["none", "other", "own"])
    def test_set_then_restore_on_a_driver_connection(self, configured: Optional[dict[str, str]]) -> None:
        conn = presto.connect(host=_HOST, port=_PORT, username="u", session_props=configured)
        before = _session_props(conn)
        prior = PrestoDialect().set_connection_timeout(conn, 120)
        during = _session_props(conn)
        assert during[_TIMEOUT] == "120s"
        assert {k: v for k, v in during.items() if k != _TIMEOUT} == {k: v for k, v in before.items() if k != _TIMEOUT}
        PrestoDialect().restore_connection_timeout(conn, prior)
        assert _session_props(conn) == before

    def test_pooled_connections_do_not_share_the_setting(self) -> None:
        engine = engine_factory.get_engine(TYPED.model_copy(update={"name": "presto_pooled"}))
        timed, other = engine.raw_connection(), engine.raw_connection()
        try:
            prior = PrestoDialect().set_connection_timeout(timed.dbapi_connection, 120)
            try:
                assert _session_props(timed.dbapi_connection).get(_TIMEOUT) == "120s"
                assert _TIMEOUT not in _session_props(other.dbapi_connection)
            finally:
                PrestoDialect().restore_connection_timeout(timed.dbapi_connection, prior)
            assert _TIMEOUT not in _session_props(timed.dbapi_connection)
        finally:
            timed.close()
            other.close()


class TestCurrentCatalog:
    @pytest.mark.parametrize(("ds", "expected"), [(TYPED, "memory"), (URL_ONLY, "memory"), (URL_NO_CATALOG, "hive")],
                             ids=["typed", "connection_string", "default"])
    async def test_is_the_datasource_catalog(self, ds: DatasourceConfig, expected: str) -> None:
        client = SlayerSQLClient(ds)
        try:
            assert await client.current_catalog() == expected
        finally:
            client.close()

    @pytest.mark.parametrize(("ds", "expected"), [
        (DatasourceConfig(name="presto_sales", type="presto", connection_string=f"presto://u@{_HOST}:{_PORT}/memory/sales"),
         "sales"), (URL_NO_CATALOG, "default"),
    ], ids=["named", "default"])
    async def test_the_default_schema_is_the_datasource_schema(self, ds: DatasourceConfig, expected: str) -> None:
        client = SlayerSQLClient(ds)
        try:
            assert await client.default_schema() == expected
        finally:
            client.close()

    async def test_is_a_caller_engine_catalog(self) -> None:
        with disposable_engine(f"presto://u@{_HOST}:{_PORT}/hive/default") as engine:
            client = SlayerSQLClient(TYPED, sa_engine=engine)
            try:
                assert await client.current_catalog() == "hive"
            finally:
                client.close()

    @pytest.mark.parametrize("ds", [TYPED, URL_ONLY], ids=["typed", "connection_string"])
    async def test_catalog_qualified_spelling_is_an_own_schema(self, ds: DatasourceConfig) -> None:
        client = SlayerSQLClient(ds)
        try:
            ctx = SchemaContext(ds_type="presto", current_catalog=await client.current_catalog(),
                                name_equality=PrestoDialect().name_equality)
        finally:
            client.close()
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            qualified = ctx.spelled_ref('memory."sales.v1"', explicit=True)
            bare = ctx.spelled_ref('"sales.v1"', explicit=True)
        assert qualified.location == bare.location
        assert ctx.catalog_key("memory") is None


def test_a_quoted_row_field_keeps_its_name() -> None:
    assert _reader('row("event time" timestamp,"a""b" bigint)')('[ "2024-01-01 10:00:00.000", 2 ]') == {
        "event time": datetime(2024, 1, 1, 10), 'a"b': 2}


def test_a_quoted_row_field_may_hold_commas_and_parentheses() -> None:
    assert _reader('row("a,b" bigint,"c(d" date)')('[ 1, "2024-01-02" ]') == {"a,b": 1, "c(d": date(2024, 1, 2)}
