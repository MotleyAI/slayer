"""A Postgres money column is read as a decimal (spec: aggregations/native-type-preservation)."""

from __future__ import annotations

import contextlib
import math
import tempfile
from collections.abc import AsyncGenerator, Sequence
from decimal import Decimal
from typing import Any

import psycopg
import pytest
import sqlglot
from pytest_postgresql import factories
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient
from slayer.engine.profiling import ensure_samples_fresh
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.live_schema import ingestion
from tests._pg_helpers import pg_database, pg_query_engine

postgresql_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

DS = "pg"
DEC, FLOAT = DataType.DECIMAL, DataType.FLOAT
_STATEMENTS = (
    "CREATE TABLE pay (id INTEGER PRIMARY KEY, amt MONEY, grp TEXT)",
    "INSERT INTO pay VALUES (1, 10.50, 'a'), (2, 1234.25, 'a'), (3, 99.00, 'b')",
    "CREATE TABLE tiers (amt MONEY PRIMARY KEY, label TEXT)",
    "INSERT INTO tiers VALUES (10.50, 'low'), (1234.25, 'high')",
)


def pay_dataset(*, amt_type: DataType = DEC, extra_fields: Sequence[DatasetField] = (),
                relationships: Sequence[dict[str, Any]] = ()) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "pay", "source": "pay", "data_source": DS, "primary_key": ["id"],
        "fields": [DatasetField(name="id", datatype=DataType.INTEGER),
                   DatasetField(name="amt", datatype=amt_type, db_type="money"),
                   DatasetField(name="grp", datatype=DataType.STRING), *extra_fields],
        "relationships": list(relationships),
    })


def tiers_dataset() -> SlayerDataset:
    return SlayerDataset(name="tiers", source="tiers", data_source=DS, primary_key=["amt"], fields=[
        DatasetField(name="amt", datatype=DEC, db_type="money"), DatasetField(name="label", datatype=DataType.STRING)])


@contextlib.asynccontextmanager
async def money_engine(pg_info: Any, *, datasets: Sequence[SlayerDataset] = (),
                       **engine_kwargs: Any) -> AsyncGenerator[SlayerQueryEngine]:
    with pg_database(pg_info, statements=_STATEMENTS, name=DS) as ds, tempfile.TemporaryDirectory() as tmp:
        async with pg_query_engine(ds, base_dir=tmp, datasets=datasets or [pay_dataset()], **engine_kwargs) as engine:
            yield engine


def q(**kw: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "pay", **kw})


def one_row(resp: SlayerResponse) -> dict[str, Any]:
    assert len(resp.data) == 1, resp.data
    return resp.data[0]


def assert_dec(value: Any, expected: str, *, where: str = "") -> None:
    assert isinstance(value, Decimal), f"{where}: expected Decimal({expected}), got {value!r}"
    assert value == Decimal(expected), f"{where}: expected Decimal({expected}), got {value!r}"


def assert_number(value: Any, expected: float, *, where: str = "") -> None:
    assert value is not None, f"{where}: expected a number, got NULL"
    assert not isinstance(value, str), f"{where}: expected a number, got {value!r}"
    assert math.isclose(float(value), expected, rel_tol=1e-9), f"{where}: expected {expected}, got {value!r}"


def numeric_casts_of(sql: str | None, column: str) -> list[exp.Cast]:
    """Casts to ``numeric`` of an expression reading ``column``."""
    assert sql is not None
    tree = sqlglot.parse_one(sql, dialect="postgres")
    return [c for c in tree.find_all(exp.Cast) if c.to.this is exp.DataType.Type.DECIMAL
            and any(col.name == column for col in c.this.find_all(exp.Column))]


async def test_ingestion_types_money_as_a_decimal(postgresql_proc: Any) -> None:
    with pg_database(postgresql_proc, statements=_STATEMENTS, name=DS) as ds:
        client = SlayerSQLClient(datasource=ds)
        try:
            models = await ingestion.ingest_datasource_async(ds, client=client)
        finally:
            await client.aclose()
            client.close()
    amt = next(m for m in models if m.name == "pay").get_field("amt")
    assert amt is not None
    assert amt.datatype is DEC
    assert (amt.db_type or "").lower() == "money"


async def test_values_are_decimals(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute(q(dimensions=["pay.id", "pay.amt"], order=[{"field": "pay.amt", "direction": "asc"}]))
    assert [r["pay.id"] for r in resp.data] == [1, 3, 2], resp.sql
    for row, want in zip(resp.data, ["10.50", "99.00", "1234.25"]):
        assert_dec(row["pay.amt"], want, where=f"id {row['pay.id']}")


async def test_aggregates_and_arithmetic_execute(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute(q(metrics=[
            {"metric": "sum(pay.amt)", "alias": "s"}, {"metric": "avg(pay.amt)", "alias": "a"},
            {"metric": "min(pay.amt)", "alias": "lo"}, {"metric": "sum(pay.amt) * 2", "alias": "s2"}]))
    row = one_row(resp)
    assert_dec(row["s"], "1343.75", where="sum")
    assert isinstance(row["a"], float), row
    assert_number(row["a"], 1343.75 / 3, where="avg")
    assert_dec(row["lo"], "10.50", where="min")
    assert_dec(row["s2"], "2687.50", where="sum * 2")
    assert {n: resp.column_types[n] for n in ("s", "a", "lo", "s2")} == {"s": DEC, "a": FLOAT, "lo": DEC, "s2": DEC}


async def test_filters_and_groups(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute(q(dimensions=["pay.grp"], metrics=[{"metric": "sum(pay.amt)", "alias": "s"}],
                                      filters=["pay.amt > 50"]))
    got = {r["pay.grp"]: r["s"] for r in resp.data}
    assert set(got) == {"a", "b"}, resp.sql
    assert_dec(got["a"], "1234.25", where="group a")
    assert_dec(got["b"], "99.00", where="group b")


async def test_a_money_group_key_and_order(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute(q(dimensions=["pay.amt"], metrics=[{"metric": "count(pay.*)", "alias": "n"}],
                                      order=[{"field": "pay.amt", "direction": "desc"}]))
    assert [r["n"] for r in resp.data] == [1, 1, 1], resp.sql
    for row, want in zip(resp.data, ["1234.25", "99.00", "10.50"]):
        assert_dec(row["pay.amt"], want, where="group key")


async def test_slayer_sql_over_money(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute_slayer_sql("SELECT grp, avg(amt) AS a, sum(amt) AS s FROM pay WHERE amt > 50 GROUP BY grp")
    got = {r["grp"]: r for r in resp.data}
    assert set(got) == {"a", "b"}, resp.sql
    assert_dec(got["a"]["s"], "1234.25", where="group a")
    assert_dec(got["b"]["s"], "99.00", where="group b")
    assert_number(got["a"]["a"], 1234.25, where="avg a")


async def test_a_field_declared_float_over_money(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc, datasets=[pay_dataset(amt_type=FLOAT)]) as engine:
        resp = await engine.execute(q(metrics=[{"metric": "avg(pay.amt)", "alias": "a"},
                                               {"metric": "sum(pay.amt)", "alias": "s"}]))
    row = one_row(resp)
    assert_number(row["a"], 1343.75 / 3, where="avg")
    assert_number(row["s"], 1343.75, where="sum")


async def test_a_join_on_a_money_key(postgresql_proc: Any) -> None:
    pay = pay_dataset(relationships=[{"to": "tiers", "from_columns": ["amt"], "to_columns": ["amt"],
                                      "cardinality": "many_to_one"}])
    async with money_engine(postgresql_proc, datasets=[pay, tiers_dataset()]) as engine:
        resp = await engine.execute(q(dimensions=["pay.id", "pay.tiers.label"]))
    assert {r["pay.id"]: r["pay.tiers.label"] for r in resp.data} == {1: "low", 2: "high", 3: None}, resp.sql


async def test_a_row_level_security_predicate_on_money(postgresql_proc: Any) -> None:
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="amt", value=(10.5, 99.0)))
    async with money_engine(postgresql_proc, policy=policy) as engine:
        resp = await engine.execute(q(metrics=[{"metric": "sum(pay.amt)", "alias": "s"}]))
    assert_dec(one_row(resp)["s"], "109.50", where="policy-scoped sum")


async def test_a_row_level_security_predicate_on_money_under_a_second_table_spelling(postgresql_proc: Any) -> None:
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="amt", value=(10.5, 99.0)))
    qualified = pay_dataset().model_copy(update={"name": "qpay", "source": "public.pay"})
    with pg_database(postgresql_proc, statements=_STATEMENTS, name=DS) as ds, tempfile.TemporaryDirectory() as tmp:
        ds = ds.model_copy(update={"schema_name": "public"})
        async with pg_query_engine(ds, base_dir=tmp, datasets=[pay_dataset(), qualified], policy=policy) as engine:
            await engine.execute(q(metrics=[{"metric": "sum(pay.amt)", "alias": "s"}]))
            resp = await engine.execute(SlayerQuery.model_validate(
                {"population": "qpay", "metrics": [{"metric": "sum(qpay.amt)", "alias": "s"}]}))
    assert_dec(one_row(resp)["s"], "109.50", where="policy-scoped sum over public.pay")


async def test_a_field_defined_over_money(postgresql_proc: Any) -> None:
    double = DatasetField(name="double_amt", expression="amt * 2", datatype=DEC, db_type="money")
    async with money_engine(postgresql_proc, datasets=[pay_dataset(extra_fields=[double])]) as engine:
        resp = await engine.execute(q(metrics=[{"metric": "sum(pay.double_amt)", "alias": "s"}]))
    assert_dec(one_row(resp)["s"], "2687.50", where="sum(double_amt)")
    assert len(numeric_casts_of(resp.sql, "amt")) == 1, resp.sql


async def test_across_a_stage_boundary(postgresql_proc: Any) -> None:
    first = q(name="s", dimensions=["pay.id"], metrics=[{"metric": "sum(pay.amt)", "alias": "t"}])
    second = SlayerQuery.model_validate({"population": "s", "filters": ["s.t > 50"],
                                         "metrics": [{"metric": "sum(s.t)", "alias": "v"}]})
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute([first, second])
    assert_dec(one_row(resp)["v"], "1333.25", where="second stage")
    assert len(numeric_casts_of(resp.sql, "amt")) == 1, resp.sql


async def test_a_query_backed_dataset_over_money(postgresql_proc: Any) -> None:
    sql_backed = SlayerDataset(name="pq", source="SELECT id, amt FROM pay", data_source=DS, primary_key=["id"],
                               fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                       DatasetField(name="amt", datatype=None)])
    async with money_engine(postgresql_proc, datasets=[pay_dataset(), sql_backed]) as engine:
        resp = await engine.execute(SlayerQuery.model_validate({"population": "pq", "metrics": [
            {"metric": "avg(pq.amt)", "alias": "a"}, {"metric": "sum(pq.amt)", "alias": "s"}]}))
        column = await engine.execute(SlayerQuery.model_validate({"population": "pq", "dimensions": ["pq.amt"],
                                                                  "filters": ["pq.id = 1"]}))
    assert column.column_types["pq.amt"] is DEC
    assert_dec(one_row(column)["pq.amt"], "10.50", where="pq.amt")
    row = one_row(resp)
    assert_dec(row["s"], "1343.75", where="sum")
    assert_number(row["a"], 1343.75 / 3, where="avg")
    assert resp.column_types["s"] is DEC


async def test_profile_samples_are_numbers(postgresql_proc: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    async with money_engine(postgresql_proc) as engine:
        sqls: list[str | None] = []
        real = engine.execute

        async def recording(*args: Any, **kwargs: Any) -> SlayerResponse:
            resp = await real(*args, **kwargs)
            sqls.append(resp.sql)
            return resp

        monkeypatch.setattr(engine, "execute", recording)
        dataset = pay_dataset()
        amt = dataset.get_field("amt")
        assert amt is not None
        outcome = await ensure_samples_fresh(dataset=dataset, fields=[amt], engine=engine, storage=engine.storage,
                                             force=True)
    assert not outcome.errors, outcome.errors
    sampled = outcome.fields[0].sampled
    assert sampled is not None
    lo, hi = sampled.split(" .. ")
    assert (Decimal(lo), Decimal(hi)) == (Decimal("10.50"), Decimal("1234.25")), sampled
    assert any(numeric_casts_of(sql, "amt") for sql in sqls), sqls


async def test_an_author_cast_to_money(postgresql_proc: Any) -> None:
    async with money_engine(postgresql_proc) as engine:
        resp = await engine.execute(q(dimensions=["pay.id", {"field": "CAST(pay.id AS MONEY)", "alias": "m"}],
                                      filters=["pay.id = 1"]))
    assert resp.sql is not None
    casts = list(sqlglot.parse_one(resp.sql, dialect="postgres").find_all(exp.Cast))
    assert any(c.to.sql(dialect="postgres").upper() == "MONEY" for c in casts), resp.sql
    with psycopg.connect(host=postgresql_proc.host, port=postgresql_proc.port, user=postgresql_proc.user,
                         dbname="postgres") as conn:
        cursor = conn.execute("SELECT CAST(1 AS money)")
        row = cursor.fetchone()
    assert row is not None
    assert one_row(resp)["m"] == row[0], resp.sql
