"""A ``redshift`` datasource: typed fields, its drivers, verified TLS, a session statement timeout and read-only
sessions (spec: database/execution)."""

from __future__ import annotations

import datetime
import json
import re
import tomllib
import warnings
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg2
import pytest
import redshift_connector
from sqlalchemy.engine.url import make_url

from slayer.core import errors
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.value_codec import JsonText, encode_json
from slayer.core.warnings import StatementTimeoutSkippedWarning
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import DatabaseUnavailable
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests import _redshift_fake as fake
from tests._dev2120_fixtures import contractors_dataset
from tests._redshift_fake import COMMIT, HOST, INT4_OID, PASSWORD, ROLLBACK, SUPER_OID, datasource, raw
from tests._tier2_connect import datasource_kwargs

_READ_ONLY = re.compile(r"^SET\s+default_transaction_read_only\s*(=|TO)\s*'?on'?\s*$", re.IGNORECASE)
_TIMEOUT = "SET statement_timeout = {ms}"
_Q = "SELECT 1 AS x"
_DRIVERS = ("redshift_connector", "psycopg2")
_PSYCOPG2_URL = f"redshift+psycopg2://u:{PASSWORD}@{HOST}:5439/dev"
_PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


@pytest.fixture
def nothing_connects(monkeypatch: pytest.MonkeyPatch) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a connection was opened")

    monkeypatch.setattr(redshift_connector, "connect", _refuse)
    monkeypatch.setattr(psycopg2, "connect", _refuse)


def _url(driver: str) -> str:
    return fake.URL if driver == "redshift_connector" else _PSYCOPG2_URL


def _refusal(ds: DatasourceConfig) -> errors.DatasourceFieldError:
    with pytest.raises(errors.DatasourceFieldError) as raised:
        ds.get_connection_string()
    return raised.value


def _assert_names(err: errors.DatasourceFieldError, *, ds: DatasourceConfig, fields: set[str]) -> None:
    assert (err.datasource_name, err.ds_type) == (ds.name, "redshift")
    assert fields <= set(err.fields)
    assert ds.name in str(err)
    assert all(f in str(err) for f in fields)
    assert PASSWORD not in str(err)


# ---------------------------------------------------------------------------
# Typed fields
# ---------------------------------------------------------------------------


def test_the_url_is_built_from_fields() -> None:
    built = datasource(password="a/b@c").get_connection_string()
    url = make_url(built)
    assert url.drivername == "redshift+redshift_connector"
    assert (url.username, url.password) == ("u", "a/b@c")
    assert (url.host, url.port, url.database) == (HOST, 5439, "dev")
    assert ":a%2Fb%40c@" in built


def test_a_bare_url_uses_redshift_connector() -> None:
    assert raw("redshift://u:p%40ss@h:5439/d").get_connection_string() == (
        "redshift+redshift_connector://u:p%40ss@h:5439/d"
    )


@pytest.mark.parametrize("field", ["host", "database", "username", "password"])
async def test_a_missing_required_field_is_refused_at_save_and_at_connect(
    storage: StorageBackend, field: str, nothing_connects: None,
) -> None:
    missing: dict[str, Any] = {field: None}
    ds = datasource(**missing)
    with pytest.raises(errors.DatasourceFieldError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.DatasourceFieldError) as at_connect:
        engine_factory.get_engine(ds)
    _assert_names(at_save.value, ds=ds, fields={field})
    assert str(at_connect.value) == str(at_save.value)
    assert await storage.get_datasource(ds.name) is None


@pytest.mark.parametrize(
    ("field", "value"),
    [("tls", True), ("ca_certificate", "-----BEGIN CERTIFICATE-----"), ("http_path", "/sql"), ("warehouse", "wh")],
)
async def test_an_unread_field_is_refused(storage: StorageBackend, field: str, value: Any) -> None:
    ds = datasource(**{field: value})
    _assert_names(_refusal(ds), ds=ds, fields={field})
    with pytest.raises(errors.DatasourceFieldError):
        await storage.save_datasource(ds)


async def test_a_complete_datasource_saves(storage: StorageBackend) -> None:
    ds = datasource(port=5440, schema_name="shop", connect_timeout=5)
    await storage.save_datasource(ds)
    assert await storage.get_datasource(ds.name) == ds


def test_a_raw_url_skips_the_field_requirements() -> None:
    assert make_url(raw().get_connection_string()).host == HOST


@pytest.mark.parametrize(("connect_timeout", "expected"), [(None, 30), (5, 5)])
@pytest.mark.parametrize(("driver", "argument"), [("redshift_connector", "timeout"), ("psycopg2", "connect_timeout")])
def test_the_driver_receives_the_connect_limit(driver: str, argument: str, connect_timeout: int | None,
                                               expected: int) -> None:
    ds = raw(_url(driver), connect_timeout=connect_timeout)
    assert float(datasource_kwargs(ds)[argument]) == expected


@pytest.mark.parametrize(("connect_timeout", "expected"), [(None, 30), (5, 5)])
def test_typed_fields_pass_the_connect_limit(connect_timeout: int | None, expected: int) -> None:
    assert float(datasource_kwargs(datasource(connect_timeout=connect_timeout))["timeout"]) == expected


@pytest.mark.parametrize("value", [0, -1])
def test_a_non_positive_limit_is_refused(value: int) -> None:
    ds = datasource(connect_timeout=value)
    _assert_names(_refusal(ds), ds=ds, fields={"connect_timeout"})


@pytest.mark.parametrize("driver", _DRIVERS)
def test_a_server_that_does_not_answer_fails_naming_the_limit(monkeypatch: pytest.MonkeyPatch, driver: str) -> None:
    def _silent(*_a: Any, **_k: Any) -> Any:
        if driver == "redshift_connector":
            raise redshift_connector.InterfaceError("timed out") from TimeoutError()
        raise psycopg2.OperationalError("timeout expired")

    monkeypatch.setattr(redshift_connector if driver == "redshift_connector" else psycopg2, "connect", _silent)
    ds = raw(_url(driver), name="rs_silent", connect_timeout=5)
    engine = engine_factory.get_engine(ds)
    with pytest.raises(DatabaseUnavailable) as raised:
        engine.connect()
    message = str(raised.value)
    assert "rs_silent" in message
    assert "5 seconds" in message
    assert "connect_timeout" in message
    assert PASSWORD not in message


# ---------------------------------------------------------------------------
# Drivers
# ---------------------------------------------------------------------------


def test_the_dialect_declares_its_drivers() -> None:
    d = dialect_for_ds_type("redshift")
    assert (d.url_scheme, d.default_driver, d.install_extra) == (
        "redshift+redshift_connector", "redshift_connector", "redshift")
    assert d.supported_drivers == frozenset({"redshift_connector", "psycopg2"})
    assert d.extra_drivers == {"redshift_connector": "redshift-connector"}


@pytest.mark.parametrize("url", ["redshift+psycopg2cffi://u@h.example:5439/d", "postgresql://u@h.example:5439/d"])
def test_another_driver_or_backend_is_refused(url: str, nothing_connects: None) -> None:
    ds = raw(url)
    with pytest.raises(errors.UnsupportedDriverError) as raised:
        engine_factory.get_engine(ds)
    assert "redshift+redshift_connector" in raised.value.hint


@pytest.mark.parametrize("driver", _DRIVERS)
def test_a_supported_driver_builds(driver: str) -> None:
    assert make_url(str(engine_factory.get_engine(raw(_url(driver))).url)).get_driver_name() == driver


# ---------------------------------------------------------------------------
# TLS always verifies against Amazon's CA
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("form", ["fields", "url"])
def test_redshift_connector_always_verifies(form: str) -> None:
    kwargs = datasource_kwargs(datasource() if form == "fields" else raw())
    assert kwargs["ssl"] is True
    assert kwargs["sslmode"] == "verify-full"


def test_psycopg2_verifies_against_amazons_ca() -> None:
    kwargs = datasource_kwargs(raw(_PSYCOPG2_URL))
    assert kwargs["sslmode"] == "verify-full"
    assert "BEGIN CERTIFICATE" in Path(kwargs["sslrootcert"]).read_text()


@pytest.mark.parametrize("driver", _DRIVERS)
@pytest.mark.parametrize("query", ["sslmode=require", "sslmode=verify-ca", "sslmode=disable", "ssl=false",
                                   "ssl_insecure=true"])
def test_a_url_that_weakens_verification_is_refused(driver: str, query: str, nothing_connects: None) -> None:
    ds = raw(f"{_url(driver)}?{query}")
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    _assert_names(raised.value, ds=ds, fields={"tls", "ca_certificate"})


@pytest.mark.parametrize("driver", _DRIVERS)
def test_a_url_setting_verify_full_builds(driver: str) -> None:
    assert datasource_kwargs(raw(f"{_url(driver)}?sslmode=verify-full"))["sslmode"] == "verify-full"


# ---------------------------------------------------------------------------
# Session: driver autocommit, a session statement timeout, read-only from connection start
# ---------------------------------------------------------------------------


def test_the_dialect_runs_in_autocommit_with_a_session_timeout() -> None:
    d = dialect_for_ds_type("redshift")
    assert d.transaction_mode == "dialect_autocommit"
    statement = d.statement_timeout(120)
    assert statement is not None
    assert statement.sql(dialect=d.sqlglot_name) == "SET statement_timeout = 120000"
    assert d.statement_timeout_best_effort is False
    assert d.transaction_local_statement_timeout(120) is None


def _run(client: SlayerSQLClient, *timeouts: int) -> None:
    for seconds in timeouts:
        assert client.execute_sync(_Q, timeout_seconds=seconds).rows == [{"x": 1}]


def _session(statements: list[str]) -> list[str]:
    """``statements`` from the first timeout or query on: the driver's own connect-time reads left out."""
    first = next(i for i, s in enumerate(statements) if s.startswith(("SET statement_timeout", _Q)))
    return statements[first:]


def test_the_session_is_read_only_before_any_other_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    _run(SlayerSQLClient(datasource=raw()), 120)
    assert _READ_ONLY.match(server.after_connect()[0]), server.log


@pytest.mark.parametrize(("schema_name", "statement"), [
    ("shop", 'SET search_path = "shop"'), ('"sales.v1"', 'SET search_path = "sales.v1"'),
])
def test_schema_name_is_the_sessions_search_path(monkeypatch: pytest.MonkeyPatch, schema_name: str,
                                                 statement: str) -> None:
    """Spec: models/table-names › A typed or persisted schema spelling reads with SLayer's identifier rule."""
    server = fake.install(monkeypatch)
    _run(SlayerSQLClient(datasource=raw(schema_name=schema_name)), 120)
    session = server.after_connect()
    assert _READ_ONLY.match(session[0]), server.log
    assert session.count(statement) == 1, server.log
    assert not {ROLLBACK, COMMIT} & set(server.log)


def test_the_timeout_is_set_once_and_each_warm_statement_costs_one_request(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    _run(SlayerSQLClient(datasource=raw()), 120, 120, 120)
    assert _session(server.after_connect()) == [_TIMEOUT.format(ms=120000), _Q, _Q, _Q]
    assert not {ROLLBACK, COMMIT} & set(server.log)


def test_the_connect_limit_bounds_connecting_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """A statement may outlast the connect limit: the socket's read timeout is cleared once connected."""
    server = fake.install(monkeypatch)
    _run(SlayerSQLClient(datasource=raw(connect_timeout=5)), 120)
    assert float(server.connect_kwargs[0]["timeout"]) == 5
    assert [s.timeout for s in server.sockets] == [None]


def test_a_changed_timeout_is_reset_once(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    _run(SlayerSQLClient(datasource=raw()), 120, 60, 120)
    assert _session(server.after_connect()) == [
        _TIMEOUT.format(ms=120000), _Q, _TIMEOUT.format(ms=60000), _Q, _TIMEOUT.format(ms=120000), _Q,
    ]


def test_a_replaced_connection_is_read_only_and_sets_its_timeout_afresh(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    ds = raw()
    client = SlayerSQLClient(datasource=ds)
    _run(client, 120)
    engine_factory.get_engine(ds).dispose()
    _run(client, 120)
    second = server.after_connect(2)
    assert _READ_ONLY.match(second[0]), server.log
    assert _session(second) == [_TIMEOUT.format(ms=120000), _Q]


def test_a_rejected_timeout_fails_the_query(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    server.reject_prefix = "SET statement_timeout"
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        client = SlayerSQLClient(datasource=raw())
        with pytest.raises(Exception) as raised:
            client.execute_sync(_Q, timeout_seconds=120)
    assert "unrecognized configuration parameter" in str(raised.value)
    assert _Q not in server.log
    assert not [w for w in caught if issubclass(w.category, StatementTimeoutSkippedWarning)]


@pytest.mark.parametrize(("url_options", "expected"), [
    (None, {"-c default_transaction_read_only=on"}),
    ("-c search_path=other", {"-c search_path=other", "-c default_transaction_read_only=on"}),
])
def test_psycopg2_starts_read_only_keeping_the_urls_options(url_options: str | None, expected: set[str]) -> None:
    query = "" if url_options is None else "?options=" + url_options.replace(" ", "%20").replace("=", "%3D")
    options = datasource_kwargs(raw(_PSYCOPG2_URL + query))["options"]
    assert {f"-c {part.strip()}" for part in options.split("-c") if part.strip()} == expected


# ---------------------------------------------------------------------------
# The redshift extra (spec: database/execution › Extras install only the default driver)
# ---------------------------------------------------------------------------


def test_the_redshift_extra_installs_its_default_driver_and_dialect() -> None:
    poetry = tomllib.loads(_PYPROJECT.read_text())["tool"]["poetry"]
    extras = poetry["extras"]
    assert set(extras["redshift"]) == {"sqlalchemy-redshift", "redshift-connector"}
    assert set(extras["redshift"]) <= set(extras["all"])
    assert str(poetry["dependencies"]["sqlalchemy"]).startswith(">=2.0.45")


# ---------------------------------------------------------------------------
# SUPER cells (spec: results/value-encoding › Redshift SUPER cells; models/list-columns)
# ---------------------------------------------------------------------------


def test_super_cells_are_the_servers_json_text_and_json_null_is_null(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    server.answer("FROM docs", columns=[("j", SUPER_OID)], rows=[('{"a":1}',), ('"abc"',), (None,)])
    rows = SlayerSQLClient(datasource=raw()).execute_sync("SELECT j FROM docs").rows
    assert [type(r["j"]) for r in rows[:2]] == [JsonText, JsonText]
    assert [r["j"] for r in rows] == ['{"a":1}', '"abc"', None]
    assert json.loads(encode_json(rows)) == [{"j": {"a": 1}}, {"j": "abc"}, {"j": None}]


async def test_a_super_list_column_reads_as_a_list(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    server = fake.install(monkeypatch)
    server.answer("contractors", columns=[("contractors.id", INT4_OID), ("contractors.skills", SUPER_OID)],
                  rows=[(1, '["go","sql"]'), (2, "[]"), (3, None)])
    ds = raw(name="test")
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(ds)
    await storage.save_dataset(contractors_dataset(data_source=ds.name))
    response = await SlayerQueryEngine(storage=storage).execute(
        {"population": "contractors", "dimensions": ["contractors.id", "contractors.skills"]})
    assert [r["contractors.skills"] for r in response.data] == [["go", "sql"], [], None]
    assert json.loads(encode_json(response.data))[0]["contractors.skills"] == ["go", "sql"]


@pytest.mark.parametrize(("column", "datatype", "cell", "expected"), [
    ("day", DataType.DATE, '["2024-01-02", "2024-03-01"]', [datetime.date(2024, 1, 2), datetime.date(2024, 3, 1)]),
    ("at", DataType.DATETIME, '["2024-01-02 03:04:05", null]', [datetime.datetime(2024, 1, 2, 3, 4, 5), None]),
])
async def test_collected_dates_decode_by_their_element_type(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                            column: str, datatype: DataType, cell: str,
                                                            expected: list[Any]) -> None:
    """Decision 20: DATE / TIMESTAMP elements arrive as ISO JSON strings and read as their type."""
    server = fake.install(monkeypatch)
    server.answer("LISTAGG", columns=[("c", SUPER_OID)], rows=[(cell,)])
    ds = raw(name="test")
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(ds)
    await storage.save_dataset(SlayerDataset(name="ev", source="ev", data_source=ds.name, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name=column, datatype=datatype)]))
    response = await SlayerQueryEngine(storage=storage).execute(
        {"population": "ev", "metrics": [{"metric": f"collect(ev.{column})", "alias": "c"}]})
    assert [r["c"] for r in response.data] == [expected]
