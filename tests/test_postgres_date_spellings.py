"""Postgres date spellings BI tools send: the ``dow`` and ``epoch`` parts, a multiplied interval, and ``TO_DATE`` /
``TO_TIMESTAMP`` of a literal with an ISO format (specs: queries/date-functions, queries/scalar-functions)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from datetime import datetime
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from pytest_postgresql import factories

from slayer.core.enums import DataType
from slayer.core.errors import UnknownFunctionError
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.scope import DatasetScope
from slayer.core.syntax import parse_expr
from slayer.engine.binding import bind_filter
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle
from tests._dev1737_fixtures import SERVER_TYPES, TableSpec, customers_dataset, orders_dataset, seed_backend, seed_statements
from tests._engine_helpers import seeded_exec_engine
from tests._ossie_functions_fixtures import (
    BACKENDS, FN, assert_twins, emit_fn, fn_body, fn_dataset, fn_engine, fn_query, ids, refusal,
)
from tests._ossie_gate import TIER1_DIALECTS
from tests._pg_helpers import pg_database, pg_query_engine
from tests._slayer_sql_fixtures import result_rows, run, scott_fixtures

pytestmark = pytest.mark.asyncio(loop_scope="module")

postgresql_proc = factories.postgresql_proc(port=None)
backend, scott = scott_fixtures()

#: The Tier-1 dialects runnable in a unit run.
LOCAL = (*BACKENDS, "postgres")
ISO_WEEKDAY = "date_part('day_of_week', x)"
POSTGRES_WEEKDAY = "date_part('dow', x)"

#: Sunday 2024-06-02 at midnight and 23:30, Monday 2024-06-03, Saturday 2024-06-08, NULL.
WK = TableSpec(
    name="wk", columns=[("id", "INT"), ("d", "DATE"), ("ts", "TIMESTAMP")],
    rows=[(1, "2024-06-02", "2024-06-02 00:00:00"), (2, "2024-06-02", "2024-06-02 23:30:00"),
          (3, "2024-06-03", "2024-06-03 00:00:00"), (4, "2024-06-08", "2024-06-08 12:00:00"), (5, None, None)],
)
EP = TableSpec(
    name="ep", columns=[("id", "INT"), ("d", "DATE"), ("ts", "TIMESTAMP")],
    rows=[(1, "1970-01-02", "2024-01-01 00:00:01.5"), (2, None, None),
          (3, None, "1970-01-01 00:00:00.999999"), (4, "1969-12-31", "1969-12-31 23:59:59.9999")],
)
TABLES = [FN, WK, EP]


def _temporal_dataset(name: str) -> SlayerDataset:
    return SlayerDataset(name=name, source=name, data_source="test", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="d", datatype=DataType.DATE), DatasetField(name="ts", datatype=DataType.DATETIME)], primary_key=['id'])


def _datasets() -> list[SlayerDataset]:
    return [fn_dataset(), _temporal_dataset("wk"), _temporal_dataset("ep")]


@contextlib.asynccontextmanager
async def _engine(backend_name: str, request: pytest.FixtureRequest,
                  tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    if backend_name == "postgres":
        info = request.getfixturevalue("postgresql_proc")
        statements = [s for table in TABLES for s in seed_statements(table, types=SERVER_TYPES["postgres"])]
        with pg_database(info, statements=statements, name="test") as ds:
            async with pg_query_engine(ds, base_dir=str(tmp_path_factory.mktemp("pg_store")), datasets=_datasets(),
                                       validate=False) as engine:
                yield engine
        return
    async with seeded_exec_engine(dialect=backend_name, seed=lambda p: seed_backend(backend_name, p, TABLES),
                                  datasets=_datasets()) as (engine, _db):
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=LOCAL)
async def engine(request: pytest.FixtureRequest,
                 tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with _engine(request.param, request, tmp_path_factory) as e:
        yield e


def _rows_query(source: str, expr: str) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": source, "distinct_dimension_values": False,
                                       "dimensions": [f"{source}.id", {"field": expr, "alias": "v"}]})


async def _values(engine: SlayerQueryEngine, source: str, expr: str) -> dict[int, Any]:
    resp = await engine.execute(_rows_query(source, expr))
    return {int(r[f"{source}.id"]): r["v"] for r in resp.data}


def _ints(values: dict[int, Any]) -> dict[int, int | None]:
    return {k: None if v is None else int(v) for k, v in values.items()}


async def _outcome(engine: SlayerQueryEngine, filter_text: str) -> Any:
    """The ids ``filter_text`` keeps on ``fn``, or the type of the error it fails with."""
    try:
        return ids(await engine.execute(fn_query(filter=[filter_text])))
    except Exception as error:  # noqa: BLE001 — a database's own error is compared by type
        return type(error)


# --------------------------------------------------------------------------- #
# dow
# --------------------------------------------------------------------------- #
class TestDow:
    @pytest.mark.parametrize("column", ["d", "ts"])
    async def test_sunday_is_dow_zero(self, engine: SlayerQueryEngine, column: str) -> None:
        assert _ints(await _values(engine, "wk", f"date_part('dow', wk.{column})")) == {
            1: 0, 2: 0, 3: 1, 4: 6, 5: None}
        assert _ints(await _values(engine, "wk", f"date_part('day_of_week', wk.{column})")) == {
            1: 7, 2: 7, 3: 1, 4: 6, 5: None}

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    @pytest.mark.parametrize("column", ["created_at", "order_date"])
    async def test_emits_on_every_dialect(self, dialect: str, column: str) -> None:
        await emit_fn(fn_query(f"date_part('dow', fn.{column})"), dialect=dialect)

    async def test_dow_as_a_function(self, engine: SlayerQueryEngine) -> None:
        await assert_twins(engine, "dow(fn.created_at)", "date_part('dow', fn.created_at)")

    @pytest.mark.parametrize("backend_name", BACKENDS)
    async def test_custom_aggregation_named_dow_still_works(self, backend_name: str) -> None:
        dataset = fn_dataset(aggregations=[Aggregation(name="dow", expression="MAX({value})")])
        async with fn_engine(backend_name, datasets=[dataset]) as eng:
            resp = await eng.execute({"population": "fn", "metrics": [{"metric": "dow(fn.amount)", "alias": "m"}]})
        assert [float(r["m"]) for r in resp.data] == [30.0]


# --------------------------------------------------------------------------- #
# epoch
# --------------------------------------------------------------------------- #
class TestEpoch:
    async def test_epoch_seconds(self, engine: SlayerQueryEngine) -> None:
        dates = await _values(engine, "ep", "date_part('epoch', ep.d)")
        stamps = await _values(engine, "ep", "date_part('epoch', ep.ts)")
        assert {k: None if v is None else float(v) for k, v in dates.items()} == {
            1: 86400.0, 2: None, 3: None, 4: -86400.0}
        assert {k: None if v is None else float(v) for k, v in stamps.items()} == {
            1: 1704067201.5, 2: None, 3: 0.999999, 4: pytest.approx(-0.0001, abs=1e-9)}

    async def test_epoch_keeps_the_fraction(self, engine: SlayerQueryEngine) -> None:
        value = (await _values(engine, "ep", "date_part('epoch', ep.ts)"))[1]
        assert isinstance(value, (float, Decimal)), type(value)

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    @pytest.mark.parametrize("column", ["created_at", "order_date"])
    async def test_emits_on_every_dialect(self, dialect: str, column: str) -> None:
        await emit_fn(fn_query(f"date_part('epoch', fn.{column})"), dialect=dialect)


# --------------------------------------------------------------------------- #
# extract of dow and epoch; weekday names
# --------------------------------------------------------------------------- #
class TestExtract:
    @pytest.mark.parametrize(("extract", "part"), [
        ("extract(DOW from fn.created_at) = 0", "date_part('dow', fn.created_at) = 0"),
        ("extract(EPOCH from fn.created_at) > 0", "date_part('epoch', fn.created_at) > 0"),
    ])
    async def test_extract_keeps_the_rows_of_its_part(self, engine: SlayerQueryEngine, extract: str,
                                                      part: str) -> None:
        kept = ids(await engine.execute(fn_query(filter=[extract])))
        assert kept == ids(await engine.execute(fn_query(filter=[part])))
        assert kept == ({5, 6} if "DOW" in extract else {1, 2, 3, 4, 6})

    @pytest.mark.parametrize("part", ["dow", "epoch"])
    async def test_extract_is_its_twin(self, engine: SlayerQueryEngine, part: str) -> None:
        await assert_twins(engine, f"extract({part} from fn.created_at)", f"date_part('{part}', fn.created_at)")


class TestWeekdayNames:
    async def test_dow_part_keeps_the_sundays(self, engine: SlayerQueryEngine) -> None:
        assert ids(await engine.execute(fn_query(filter=["extract(dow from fn.created_at) = 0"]))) == {5, 6}

    @pytest.mark.parametrize("expr", ["date_part('weekday', fn.created_at) = 1",
                                      "extract(weekday from fn.created_at) = 1"])
    async def test_weekday_part_names_both_conventions(self, engine: SlayerQueryEngine, expr: str) -> None:
        error = await refusal(engine, fn_body(filter=[expr]))
        for remedy in (ISO_WEEKDAY, POSTGRES_WEEKDAY):
            assert remedy in str(error), str(error)

    @pytest.mark.parametrize("name", ["weekday", "WEEKDAY", "dayofweek", "DAYOFWEEK"])
    async def test_function_names_both_conventions(self, engine: SlayerQueryEngine, name: str) -> None:
        error = await refusal(engine, fn_body(f"{name}(fn.created_at)"))
        remedies = [ISO_WEEKDAY, POSTGRES_WEEKDAY]
        if name.lower() == "dayofweek":
            remedies.append("EXTRACT(DAYOFWEEK FROM x)")
        for remedy in remedies:
            assert remedy in str(error), str(error)


# --------------------------------------------------------------------------- #
# A multiplied interval
# --------------------------------------------------------------------------- #
def _bound(text: str) -> Any:
    model = orders_dataset()
    bundle = ResolvedSourceBundle(dialect="postgres", population=model, referenced_datasets=[customers_dataset()])
    return bind_filter(parse_expr(text), scope=DatasetScope(population=model), bundle=bundle).value_key


#: Filter with a multiplied interval → the ``date_add`` filter it binds as.
MULTIPLIED = {
    "order_date + 7 * INTERVAL '1 DAY' > CURRENT_DATE": "date_add(order_date, 7, 'day') > current_date()",
    "order_date + INTERVAL '1 DAY' * 7 > CURRENT_DATE": "date_add(order_date, 7, 'day') > current_date()",
    "order_date + (7 * INTERVAL '1 DAY') > CURRENT_DATE": "date_add(order_date, 7, 'day') > current_date()",
    "order_date + (-EXTRACT(DOW FROM order_date) * INTERVAL '1 DAY') <= order_date":
        "date_add(order_date, -date_part('dow', order_date), 'day') <= order_date",
    "order_date + interval(1, 'day') * 2 > order_date": "date_add(order_date, 2, 'day') > order_date",
    "order_date + 2 * interval(1, 'day') > order_date": "date_add(order_date, 2, 'day') > order_date",
    "order_date - 2 * INTERVAL '1 day' < order_date": "date_add(order_date, -2, 'day') < order_date",
}


class TestMultipliedInterval:
    @pytest.mark.parametrize("written", sorted(MULTIPLIED))
    def test_binds_as_date_add(self, written: str) -> None:
        assert _bound(written) == _bound(MULTIPLIED[written])

    @pytest.mark.parametrize(("written", "twin"), [
        ("fn.order_date + 7 * INTERVAL '1 DAY' > DATE '2025-01-01'", "date_add(fn.order_date, 7, 'day') > DATE '2025-01-01'"),
        ("fn.order_date + (-EXTRACT(DOW FROM fn.order_date) * INTERVAL '1 DAY') = fn.order_date",
         "date_add(fn.order_date, -date_part('dow', fn.order_date), 'day') = fn.order_date"),
    ])
    async def test_runs_as_date_add(self, engine: SlayerQueryEngine, written: str, twin: str) -> None:
        a = await engine.execute(fn_query(filter=[written]))
        b = await engine.execute(fn_query(filter=[twin]))
        assert a.sql == b.sql
        assert ids(a) == ids(b)

    async def test_week_start_keeps_the_sundays(self, engine: SlayerQueryEngine) -> None:
        kept = ids(await engine.execute(fn_query(filter=[
            "fn.order_date + (-EXTRACT(DOW FROM fn.order_date) * INTERVAL '1 DAY') = fn.order_date"])))
        assert kept == {3, 5, 6}

    @pytest.mark.parametrize("expr", [
        "order_date + interval(1, 'day') * interval(1, 'day') > order_date",
        "order_date + INTERVAL '1 day' * INTERVAL '1 day' > order_date",
        "interval(7, 'day') - order_date > 0",
        "-interval(7, 'day') + order_date > order_date",
    ])
    def test_stray_interval_rejected(self, expr: str) -> None:
        with pytest.raises(ValueError, match="date_add"):
            parse_expr(expr)


# --------------------------------------------------------------------------- #
# TO_DATE / TO_TIMESTAMP with an ISO format
# --------------------------------------------------------------------------- #
#: A literal with an ISO format → the one-argument call it means.
ISO_FORMATTED = {
    "TO_DATE('2024-01-15', 'YYYY-MM-DD')": "TO_DATE('2024-01-15')",
    "to_date('2024-01-15', 'yyyy-mm-dd')": "TO_DATE('2024-01-15')",
    "TO_TIMESTAMP('2024-01-15', 'YYYY-MM-DD')": "TO_TIMESTAMP('2024-01-15')",
    "TO_TIMESTAMP('2024-01-15 10:30:00', 'YYYY-MM-DD HH24:MI:SS')": "TO_TIMESTAMP('2024-01-15 10:30:00')",
    "to_timestamp('2024-01-15 10:30:00', 'yyyy-mm-dd hh24:mi:ss')": "TO_TIMESTAMP('2024-01-15 10:30:00')",
    "TO_TIMESTAMP('2024-01-15 10:30:00.250', 'YYYY-MM-DD HH24:MI:SS.MS')": "TO_TIMESTAMP('2024-01-15 10:30:00.250')",
    "TO_TIMESTAMP('2024-01-15 10:30:00.000000', 'YYYY-MM-DD HH24:MI:SS.US')":
        "TO_TIMESTAMP('2024-01-15 10:30:00.000000')",
}
REFUSED_FORMATS = [
    "TO_DATE(fn.code, 'YYYY-MM-DD')", "TO_TIMESTAMP(fn.code, 'YYYY-MM-DD HH24:MI:SS')",
    "TO_DATE('15/01/2024', 'DD/MM/YYYY')", "TO_DATE(NULL, 'YYYY-MM-DD')",
    "TO_TIMESTAMP('2024-01-15 10:30', 'YYYY-MM-DD HH24:MI')", "to_date(fn.code, 'YYYY')",
]


class TestIsoFormat:
    @pytest.mark.parametrize("written", sorted(ISO_FORMATTED))
    async def test_means_the_one_argument_call(self, engine: SlayerQueryEngine, written: str) -> None:
        await assert_twins(engine, written, ISO_FORMATTED[written])

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    @pytest.mark.parametrize("written", sorted(ISO_FORMATTED))
    async def test_emits_its_twin_sql(self, written: str, dialect: str) -> None:
        twin = await emit_fn(fn_query(ISO_FORMATTED[written]), dialect=dialect)
        assert await emit_fn(fn_query(written), dialect=dialect) == twin

    @pytest.mark.parametrize(("written", "twin", "kept"), [
        ("fn.order_date >= TO_DATE('2024-01-15', 'YYYY-MM-DD')", "fn.order_date >= DATE '2024-01-15'",
         {1, 2, 3, 4, 6}),
        ("fn.created_at < TO_TIMESTAMP('2024-01-15 10:30:00.000000', 'YYYY-MM-DD HH24:MI:SS.US')",
         "fn.created_at < TIMESTAMP '2024-01-15 10:30:00'", {5}),
    ])
    async def test_filter_keeps_the_rows_of_the_literal(self, engine: SlayerQueryEngine, written: str, twin: str,
                                                        kept: set[int]) -> None:
        assert ids(await engine.execute(fn_query(filter=[written]))) == kept
        assert ids(await engine.execute(fn_query(filter=[twin]))) == kept

    @pytest.mark.parametrize("expr", REFUSED_FORMATS)
    async def test_format_argument_refused(self, engine: SlayerQueryEngine, expr: str) -> None:
        error = await refusal(engine, fn_body(expr))
        assert isinstance(error, UnknownFunctionError), (type(error), str(error))
        assert expr.split("(", 1)[0].lower() in str(error).lower(), str(error)
        assert "format" in str(error).lower(), str(error)

    async def test_a_malformed_literal_fails_as_the_cast(self, engine: SlayerQueryEngine,
                                                        request: pytest.FixtureRequest) -> None:
        cast = await _outcome(engine, "fn.order_date >= CAST('2024-02-30' AS DATE)")
        if request.node.callspec.params["engine"] != "sqlite":  # SQLite's cast takes any text
            assert isinstance(cast, type), cast
            assert issubclass(cast, Exception), cast
        assert await _outcome(engine, "fn.order_date >= TO_DATE('2024-02-30', 'YYYY-MM-DD')") == cast

    async def test_a_bound_string_counts_as_a_literal(self, scott: SlayerQueryEngine) -> None:
        text = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE hiredate >= TO_DATE($1, 'YYYY-MM-DD')"
        bound = result_rows(await run(scott, text, parameters=["1981-06-01"]))
        literal = result_rows(await run(scott, "SELECT COUNT(*) AS n FROM scott_model.emp "
                                               "WHERE hiredate >= DATE '1981-06-01'"))
        assert bound == literal
        assert int(bound[0][0]) > 0


def _naive(value: Any) -> datetime | None:
    return value if value is None or isinstance(value, datetime) else datetime.fromisoformat(str(value))


async def test_iso_timestamp_value(engine: SlayerQueryEngine) -> None:
    resp: SlayerResponse = await engine.execute(_rows_query(
        "fn", "TO_TIMESTAMP('2024-01-15 10:30:00.250', 'YYYY-MM-DD HH24:MI:SS.MS')"))
    assert {_naive(r["v"]) for r in resp.data} == {datetime(2024, 1, 15, 10, 30, 0, 250000)}
