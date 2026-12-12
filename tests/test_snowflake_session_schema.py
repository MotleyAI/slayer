"""A Snowflake datasource's persisted ``schema_name`` is read by SLayer's identifier rule when the session is set up,
and the connection's default schema is the one the session ends up in (spec: models/table-names)."""

from __future__ import annotations

from typing import Any, cast

import pytest
from snowflake.sqlalchemy.snowdialect import SnowflakeDialect as SnowflakeSA
from sqlalchemy.sql.elements import quoted_name

from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import SchemaLocation


class _Cursor:
    def __init__(self, sent: list[str]) -> None:
        self._sent = sent

    def execute(self, statement: str, *_parameters: Any) -> None:
        self._sent.append(statement)

    def close(self) -> None:
        pass


class _DbapiConnection:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self.sent)


def _use_schema(schema_name: str, *, database: str | None = "SHOP") -> str:
    ds = DatasourceConfig(name="sf", type="snowflake", host="acct", database=database, schema_name=schema_name)
    connection = _DbapiConnection()
    dialect_for_ds_type("snowflake").apply_session_overrides(dbapi_connection=connection, datasource=ds)
    (statement,) = [s for s in connection.sent if s.upper().startswith("USE SCHEMA")]
    return statement


@pytest.mark.parametrize(("schema_name", "expected"), [
    ("analytics", "USE SCHEMA analytics"),
    ('"lower_schema"', 'USE SCHEMA "lower_schema"'),
    ('"sales.v1"', 'USE SCHEMA "sales.v1"'),
    ("SHOP.analytics", "USE SCHEMA SHOP.analytics"),
    ('"SHOP.analytics"', 'USE SCHEMA "SHOP.analytics"'),
])
def test_the_schema_is_set_as_spelled(schema_name: str, expected: str) -> None:
    assert _use_schema(schema_name) == expected


class _Rows:
    def __init__(self, row: tuple[Any, ...]) -> None:
        self._row = row

    def fetchone(self) -> tuple[Any, ...]:
        return self._row


class _SessionConnection:
    """A connection whose session is in ``current``; SQLAlchemy's Snowflake dialect spells it."""

    def __init__(self, current: str) -> None:
        self.current = current
        self.dialect = SnowflakeSA()

    def exec_driver_sql(self, _statement: str) -> _Rows:
        return _Rows((self.current,))

    def rollback(self) -> None:
        pass


class _StaleInspector:
    """SQLAlchemy caches the default schema before ``USE SCHEMA`` runs."""

    default_schema_name = "public"


@pytest.mark.parametrize(("current", "quoted"), [("sales.v1", True), ("lower_schema", True), ("ANALYTICS", None)])
def test_the_default_schema_is_the_session_schema(current: str, quoted: bool | None) -> None:
    connection: Any = _SessionConnection(current)
    found = dialect_for_ds_type("snowflake").reflect_default_schema(connection=connection, inspector=_StaleInspector())
    assert found == connection.dialect.normalize_name(current)
    assert getattr(found, "quote", None) is quoted


@pytest.mark.parametrize(("wanted", "listed"), [
    (quoted_name("foo", True), False),  # only FOO exists
    ("foo", True),
    ("FOO", True),
])
def test_a_quoted_schema_is_not_its_folded_twin(monkeypatch: pytest.MonkeyPatch, wanted: str, listed: bool) -> None:
    dialect = dialect_for_ds_type("snowflake")
    monkeypatch.setattr(type(dialect), "reflect_schema_locations",
                        lambda _self, **_kw: [SchemaLocation(name="foo")])
    client = SlayerSQLClient(datasource=DatasourceConfig(name="sf", type="snowflake", host="acct"))
    assert (client._listed_location(cast(Any, None), SchemaLocation(name=wanted)) is not None) is listed
