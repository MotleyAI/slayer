"""MONEY and SMALLMONEY are exact numerics (spec: aggregations/native-type-preservation)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
import sqlglot
from pytest_postgresql import factories
from sqlalchemy.dialects import mssql, postgresql
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.keys import AggregateKey, FieldKey
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.live_schema import ingestion
from slayer.engine.key_metadata import metric_key_preserves_native_type
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.postgres import describe_pg_cursor_column
from slayer.sql.dialects.reflection import (
    ResultColumnType,
    column_from_sa_type,
    column_from_type_string,
    is_exact_numeric_db_type,
)
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import _engine_generate, owned_query_engine
from tests._pg_helpers import pg_database

postgresql_proc = factories.postgresql_proc(port=None)

MONEY_NAMES = ["money", "MONEY", "SMALLMONEY", "smallmoney"]
_PG_MONEY_OID = 790
_SUM_AMOUNT = AggregateKey(source=FieldKey(leaf="amount"), agg="sum")


def _ledger(*, data_source: str = "ds", db_type: str = "money") -> SlayerDataset:
    return SlayerDataset(name="ledger", source="ledger", data_source=data_source, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="amount", datatype=DataType.FLOAT, db_type=db_type),
        DatasetField(name="doubled", expression="amount * 2", datatype=DataType.FLOAT, db_type=db_type),
    ], primary_key=['id'])


_SUM_QUERY = SlayerQuery.model_validate({"population": "ledger", "metrics": ["sum(ledger.amount)"]})
_DOUBLED_QUERY = SlayerQuery.model_validate({"population": "ledger", "dimensions": ["ledger.id", "ledger.doubled"]})


class TestRawNames:
    @pytest.mark.parametrize("name", MONEY_NAMES)
    def test_exact_numeric(self, name: str) -> None:
        assert is_exact_numeric_db_type(name) is True

    @pytest.mark.parametrize("name", MONEY_NAMES)
    def test_probed_type_keeps_the_name(self, name: str) -> None:
        assert ResultColumnType(type=DataType.FLOAT, db_type=name).lossy_db_type == name

    @pytest.mark.parametrize("name", MONEY_NAMES)
    def test_a_stored_money_column_preserves_its_aggregate(self, name: str) -> None:
        model = SlayerDataset(name="orders", data_source="ds", source="orders",
                            fields=[DatasetField(name="amount", datatype=DataType.FLOAT, db_type=name)])
        assert metric_key_preserves_native_type(dataset=model, key=_SUM_AMOUNT) is True


class TestInformationSchemaStrings:
    @pytest.mark.parametrize("name", MONEY_NAMES)
    def test_column_keeps_its_raw_type(self, name: str) -> None:
        column = column_from_type_string(name="amount", data_type=name)
        assert (column.type, column.db_type) == (DataType.DECIMAL, name)


class TestSqlAlchemyTypes:
    @pytest.mark.parametrize(("sa_type", "name"), [
        (postgresql.MONEY(), "MONEY"), (mssql.MONEY(), "MONEY"), (mssql.SMALLMONEY(), "SMALLMONEY"),
    ], ids=["postgres-money", "mssql-money", "mssql-smallmoney"])
    def test_column_keeps_its_raw_type(self, sa_type: Any, name: str) -> None:
        column = column_from_sa_type(name="amount", sa_type=sa_type)
        assert column.type is DataType.DECIMAL
        assert column.db_type is not None
        assert column.db_type.upper() == name
        assert is_exact_numeric_db_type(column.db_type)


class TestCursorDescriptions:
    def test_postgres_oid(self) -> None:
        described = describe_pg_cursor_column(("amount", _PG_MONEY_OID, None, None, None, None, None))
        assert described is not None
        assert (described.type, described.lossy_db_type) == (DataType.DECIMAL, "money")

    @pytest.mark.parametrize("name", ["money", "smallmoney"])
    def test_sql_server_result_description(self, name: str) -> None:
        (described,) = get_dialect("tsql").read_result_description(
            [{"name": "amount", "system_type_name": name, "is_hidden": False}]).values()
        assert (described.type, described.lossy_db_type) == (DataType.DECIMAL, name)


def assert_one_numeric_read(sql: str | None) -> None:
    """Postgres ``sql`` reads money through plain ``numeric`` casts, each read converted once (a GROUP BY repeats
    the read)."""
    assert sql is not None
    casts = list(sqlglot.parse_one(sql, dialect="postgres").find_all(exp.Cast))
    assert casts, sql
    assert all(c.to.this is exp.DataType.Type.DECIMAL and not c.to.expressions for c in casts), sql
    assert not any(c.this.find(exp.Cast) for c in casts), sql


class TestEmission:
    @pytest.mark.parametrize("query", [_SUM_QUERY, _DOUBLED_QUERY], ids=["sum", "derived"])
    async def test_postgres_reads_money_as_numeric_once(self, query: SlayerQuery) -> None:
        assert_one_numeric_read(await _engine_generate(query=query, dataset=_ledger(), dialect="postgres"))

    @pytest.mark.parametrize("db_type", ["money", "smallmoney"])
    @pytest.mark.parametrize("query", [_SUM_QUERY, _DOUBLED_QUERY], ids=["sum", "derived"])
    async def test_sql_server_carries_no_cast(self, query: SlayerQuery, db_type: str) -> None:
        sql = await _engine_generate(query=query, dataset=_ledger(db_type=db_type), dialect="tsql")
        assert "CAST(" not in sql.upper(), sql


_LEDGER = (
    "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount MONEY)",
    "INSERT INTO ledger VALUES (1, 0.10), (2, 0.20)",
)


async def _ingested(datasource: DatasourceConfig) -> SlayerDataset:
    client = SlayerSQLClient(datasource=datasource)
    try:
        models = await ingestion.ingest_datasource_async(datasource, client=client)
    finally:
        await client.aclose()
        client.close()
    return next(m for m in models if m.name == "ledger")


async def _probe(datasource: DatasourceConfig, sql: str) -> dict[str, ResultColumnType]:
    client = SlayerSQLClient(datasource=datasource)
    try:
        return await client.get_result_column_types(sql)
    finally:
        await client.aclose()
        client.close()


class TestExecutedPostgres:
    async def test_reflected_money_keeps_its_raw_type(self, postgresql_proc: Any) -> None:
        with pg_database(postgresql_proc, statements=_LEDGER, name="money_reflect") as datasource:
            model = await _ingested(datasource)
        amount = model.get_field("amount")
        assert amount is not None
        assert amount.datatype is DataType.DECIMAL
        assert amount.db_type is not None
        assert amount.db_type.lower() == "money"

    async def test_probed_money_keeps_its_raw_type(self, postgresql_proc: Any) -> None:
        with pg_database(postgresql_proc, statements=_LEDGER, name="money_probe") as datasource:
            types = await _probe(datasource, "SELECT amount, amount * 2 AS doubled FROM ledger")
        assert {name: (t.type, t.lossy_db_type) for name, t in types.items()} == {
            "amount": (DataType.DECIMAL, "money"), "doubled": (DataType.DECIMAL, "money"),
        }

    async def test_sum_and_derived_column_are_exact(self, tmp_path: Any, postgresql_proc: Any) -> None:
        with pg_database(postgresql_proc, statements=_LEDGER, name="money_exec") as datasource:
            storage = YAMLStorage(base_dir=str(tmp_path / "models"))
            async with owned_query_engine(storage=storage, datasources=[datasource]) as engine:
                await storage.save_dataset(_ledger(data_source=datasource.name))
                sum_sql = (await engine.execute(query=_SUM_QUERY, dry_run=True)).sql
                doubled_sql = (await engine.execute(query=_DOUBLED_QUERY, dry_run=True)).sql
                total = await engine.execute(query=_SUM_QUERY)
                doubled = await engine.execute(query=_DOUBLED_QUERY)
        assert_one_numeric_read(sum_sql)
        assert_one_numeric_read(doubled_sql)
        (row,) = total.data
        assert isinstance(row["ledger.amount_sum"], Decimal), row
        assert row["ledger.amount_sum"] == Decimal("0.30")
        values = {r["ledger.id"]: r["ledger.doubled"] for r in doubled.data}
        assert all(isinstance(v, Decimal) for v in values.values()), values
        assert values == {1: Decimal("0.20"), 2: Decimal("0.40")}
