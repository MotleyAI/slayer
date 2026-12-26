"""An Oracle datasource's ``schema_name`` is each connection's current schema (spec: database/execution)."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from sqlalchemy.pool import QueuePool
from sqlglot import exp

from slayer.core import probes
from slayer.core.errors import DatasourceFieldError
from slayer.core.models import DatasourceConfig
from slayer.database import client as client_module
from slayer.database import engine_factory
from slayer.sql.dialects import dialect_for_ds_type
from tests._engine_helpers import disposable_engine
from tests._tier2_connect import FIELDS, RAW_URLS

_SET_SCHEMA = re.compile(r"ALTER\s+SESSION\s+SET\s+CURRENT_SCHEMA\s*=\s*(.+?)\s*", re.IGNORECASE)


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _ds(**overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name="oracle_ds", **{**FIELDS["oracle"], **overrides})


def _raw(**overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name="oracle_raw", type="oracle", connection_string=RAW_URLS["oracle"], **overrides)


class _Cursor:
    def __init__(self, connection: _DbapiConnection) -> None:
        self._connection = connection

    def execute(self, statement: str, *_parameters: Any) -> None:
        self._connection.sent.append(statement)
        if self._connection.failure is not None:
            raise self._connection.failure

    def close(self) -> None:
        pass

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *_exc: object) -> bool:
        return False


class _DbapiConnection:
    """Records the statements a session hook sends; ``failure`` is what the server answers them with."""

    def __init__(self, failure: Exception | None = None) -> None:
        self.sent: list[str] = []
        self.failure = failure

    def cursor(self) -> _Cursor:
        return _Cursor(self)


def _schema_set_on_checkout(ds: DatasourceConfig) -> str:
    """The schema operand of the one statement ``ds``'s session hook sends."""
    connection = _DbapiConnection()
    dialect_for_ds_type("oracle").apply_session_overrides(dbapi_connection=connection, datasource=ds)
    (sent,) = connection.sent
    found = _SET_SCHEMA.fullmatch(sent.strip().rstrip(";"))
    assert found, sent
    return found.group(1)


def test_oracle_reads_schema_name() -> None:
    assert _ds(schema_name="sales").get_connection_string() == _ds().get_connection_string()


@pytest.mark.parametrize("name", ["sales", "Sales_2", "HR$1"])
def test_a_plain_name_is_sent_unquoted(name: str) -> None:
    assert _schema_set_on_checkout(_ds(schema_name=name)).upper() == name.upper()


@pytest.mark.parametrize("name", ["élan", "Straße_1"])
def test_a_plain_non_ascii_name_is_sent_unquoted(name: str) -> None:
    assert _schema_set_on_checkout(_ds(schema_name=name)) == name


@pytest.mark.parametrize(("name", "sent"), [
    ("Sales Data", '"Sales Data"'), ("1st", '"1ST"'), ("sales; DROP USER x", '"sales; DROP USER x"'),
    ("sales.data", '"sales.data"'),
])
def test_any_other_name_is_sent_as_one_quoted_identifier(name: str, sent: str) -> None:
    """An unquoted name without an upper-case letter is sent as Oracle folds it."""
    assert _schema_set_on_checkout(_ds(schema_name=name)) == sent


def test_a_quoted_lower_case_name_is_sent_quoted() -> None:
    assert _schema_set_on_checkout(_ds(schema_name='"lower_schema"')) == '"lower_schema"'


def test_a_quote_in_the_name_never_ends_the_identifier() -> None:
    ds = _ds(schema_name='x" y')
    try:
        operand = _schema_set_on_checkout(ds)
    except DatasourceFieldError:
        return
    assert operand == '"x"" y"'


def test_the_schema_applies_with_a_connection_string() -> None:
    ds = _raw(schema_name="sales")
    assert ds.get_connection_string() == RAW_URLS["oracle"]
    assert _schema_set_on_checkout(ds).upper() == "SALES"


@pytest.mark.parametrize("ds", [_ds(), _raw()], ids=["fields", "url"])
def test_no_schema_set_sends_nothing(ds: DatasourceConfig) -> None:
    connection = _DbapiConnection()
    dialect_for_ds_type("oracle").apply_session_overrides(dbapi_connection=connection, datasource=ds)
    assert connection.sent == []


def test_a_schema_the_user_cannot_use_is_a_typed_error() -> None:
    failure = RuntimeError("ORA-01435: user does not exist")
    ds = _ds(schema_name="no_such_schema")
    dialect, connection = dialect_for_ds_type("oracle"), _DbapiConnection(failure)
    with pytest.raises(DatasourceFieldError) as raised:
        dialect.apply_session_overrides(dbapi_connection=connection, datasource=ds)
    assert raised.value.__cause__ is failure
    assert (raised.value.datasource_name, raised.value.ds_type, raised.value.fields) == (
        "oracle_ds", "oracle", ["schema_name"],
    )


def test_a_failed_schema_statement_leaves_no_connection_open(tmp_path: Path) -> None:
    ds = _ds(schema_name="sales")
    # SQLite refuses the statement, as Oracle refuses a schema that does not exist.
    with disposable_engine(f"sqlite:///{tmp_path / 'db.sqlite'}") as engine:
        engine_factory._attach_session_overrides_listener(engine=engine, datasource=ds)
        with pytest.raises(DatasourceFieldError) as raised:
            engine.connect()
        assert raised.value.fields == ["schema_name"]
        pool = engine.pool
        assert isinstance(pool, QueuePool)
        assert pool.checkedout() == 0


class _ProbeListener:
    def on_start(self, probe: probes.Probe) -> None:
        pass

    def on_end(self, probe: probes.Probe, *, error: BaseException | None) -> None:
        pass


def test_a_missing_schema_makes_one_attempt(tmp_path: Path) -> None:
    ds = _ds(schema_name="no_such_schema")
    with disposable_engine(f"sqlite:///{tmp_path / 'db.sqlite'}") as engine:
        engine_factory._attach_session_overrides_listener(engine=engine, datasource=ds)
        engine_factory._attach_connect_failure_listener(
            engine=engine, datasource=ds, dialect=dialect_for_ds_type("oracle"),
        )
        sa_dialect: Any = engine.dialect
        real_connect, attempts = sa_dialect.connect, []

        def _connect(*cargs: Any, **cparams: Any) -> Any:
            attempts.append(1)
            return real_connect(*cargs, **cparams)

        sa_dialect.connect = _connect
        listener = _ProbeListener()
        probes.add_listener(listener)
        try:
            with probes.scope(name="db.execute") as probe:
                with pytest.raises(DatasourceFieldError):
                    client_module._execute_with_retry_sync(
                        sql="SELECT 1", db_type="sqlite", engine=engine, datasource_name=ds.name,
                    )
        finally:
            probes.remove_listener(listener)
    assert len(attempts) == 1
    assert [e for e in probe.events if e.name == "db.retry"] == []


class _Rows:
    def __init__(self, row: tuple[Any, ...]) -> None:
        self._row = row

    def fetchone(self) -> tuple[Any, ...]:
        return self._row

    def first(self) -> tuple[Any, ...]:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [self._row]

    def scalar(self) -> Any:
        return self._row[0]

    def scalar_one(self) -> Any:
        return self._row[0]


class _SessionConnection:
    """A connection whose session's current schema is ``current``."""

    def __init__(self, current: str) -> None:
        self.current = current
        self.sent: list[str] = []

    def exec_driver_sql(self, statement: str) -> _Rows:
        self.sent.append(statement)
        return _Rows((self.current,))

    def rollback(self) -> None:
        pass


class _StaleInspector:
    """SQLAlchemy caches the default schema before the session statement runs."""

    default_schema_name = "slayer"


def test_the_default_schema_is_read_from_the_session() -> None:
    connection: Any = _SessionConnection("SALES")
    found = dialect_for_ds_type("oracle").reflect_default_schema(connection=connection, inspector=_StaleInspector())
    assert found == "SALES"
    (sent,) = connection.sent
    assert "SYS_CONTEXT" in sent.upper()
    assert "CURRENT_SCHEMA" in sent.upper()


def test_the_session_schema_read_is_not_captured_by_a_local_dual() -> None:
    connection: Any = _SessionConnection("SALES")
    dialect_for_ds_type("oracle").reflect_default_schema(connection=connection, inspector=_StaleInspector())
    (table,) = sqlglot.parse_one(connection.sent[0], dialect="oracle").find_all(exp.Table)
    assert (table.db.upper(), table.name.upper()) == ("SYS", "DUAL")


def test_the_schema_is_set_before_sqlalchemy_reads_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    # SQLite stands in: SQLAlchemy's first connect reads the engine's default schema in ``initialize``.
    order: list[str] = []

    def _set_schema(_self: Any, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        order.append("schema")

    monkeypatch.setattr(type(dialect_for_ds_type("oracle")), "apply_session_overrides", _set_schema)
    with disposable_engine("sqlite://") as engine:
        initialize = engine.dialect.initialize

        def _initialize(connection: Any) -> None:
            order.append("initialize")
            initialize(connection)

        monkeypatch.setattr(engine.dialect, "initialize", _initialize)
        engine_factory._attach_session_overrides_listener(engine=engine, datasource=_ds(schema_name="sales"))
        with engine.connect():
            pass
    assert order == ["schema", "initialize"]


def test_other_session_hooks_keep_their_order(monkeypatch: pytest.MonkeyPatch) -> None:
    order: list[str] = []

    def _use(_self: Any, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        order.append("use")

    monkeypatch.setattr(type(dialect_for_ds_type("snowflake")), "apply_session_overrides", _use)
    with disposable_engine("sqlite://") as engine:
        initialize = engine.dialect.initialize

        def _initialize(connection: Any) -> None:
            order.append("initialize")
            initialize(connection)

        monkeypatch.setattr(engine.dialect, "initialize", _initialize)
        snowflake = DatasourceConfig(name="sf", type="snowflake", connection_string="snowflake://u:p@acct/db")
        engine_factory._attach_session_overrides_listener(engine=engine, datasource=snowflake)
        with engine.connect():
            pass
    assert order == ["initialize", "use"]


@pytest.mark.parametrize("make", [_ds, _raw], ids=["fields", "url"])
def test_a_changed_schema_builds_a_new_engine(make: Any) -> None:
    keys = {engine_factory.client_cache_key(make(schema_name=name)) for name in ("sales", "hr", None)}
    assert len(keys) == 3
    sales, hr = engine_factory.get_engine(make(schema_name="sales")), engine_factory.get_engine(make(schema_name="hr"))
    assert sales is not hr
    assert engine_factory.get_engine(make(schema_name="sales")) is sales
