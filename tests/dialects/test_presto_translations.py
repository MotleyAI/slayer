"""Presto's own translations, rendered by dry run (specs: queries/scalar-functions, queries/result-order,
queries/time-of-day, queries/time-points, queries/time-zones)."""

from __future__ import annotations

import re
import tempfile
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.errors import ScalarArgumentError, SlayerError
from slayer.core.models import DatasourceConfig
from slayer.core.query import SlayerQuery
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev1746_fixtures import dev1746_datasets
from tests._dev2000_emission_fixtures import parse as parse_zoned
from tests._dev2000_emission_fixtures import conversions_above, raw_sides, reads, render, zoned_query
from tests._dev2000_fixtures import PinnedClock, instant
from tests._dev2120_fixtures import emit_contractors, emit_lib, patch_profile
from tests._engine_helpers import _engine_generate, owned_query_engine
from tests._time_of_day_fixtures import NY, d, emit, m, q, shifts_dataset

PRESTO_SQL = ("presto", "athena")
#: Sub-millisecond digits a clock reading carries.
MICRO_CLOCK = "2025-01-01 03:30:00.123456"
_FRACTION = re.compile(r"\d{2}:\d{2}:\d{2}\.(\d+)")
_BIGINT_MIN = "-9223372036854775808"
_TEMPORAL_TYPES = frozenset({
    exp.DataType.Type.TIME, exp.DataType.Type.TIMETZ, exp.DataType.Type.TIMESTAMP, exp.DataType.Type.TIMESTAMPTZ,
})


@pytest.fixture(autouse=True)
def _current_server(monkeypatch: pytest.MonkeyPatch) -> None:
    patch_profile(monkeypatch, version=(99, 0, 0))


def _tree(sql: str) -> exp.Expr:
    return sqlglot.parse_one(sql, read="presto")


def _lib(expression: str) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "lib", "dimensions": ["lib.id", {"field": expression, "alias": "v"}]})


def _is_negative(node: Any) -> bool:
    return isinstance(node, exp.Neg) or (isinstance(node, exp.Literal) and str(node.this).startswith("-"))


def _fractions(sql: str) -> list[str]:
    return [found.group(1) for found in _FRACTION.finditer(sql)]


async def _offline(query: SlayerQuery) -> Any:
    """Execute ``query`` over ``shifts`` on a Presto datasource nobody listens on: only a plan-time refusal answers."""
    with tempfile.TemporaryDirectory() as root:
        storage = YAMLStorage(base_dir=root)
        await storage.save_datasource(DatasourceConfig(name="test", type="presto", host="127.0.0.1", port=9,
                                                       username="u"))
        await storage.save_dataset(shifts_dataset(), _validate=False)
        async with owned_query_engine(storage=storage) as engine:
            return await engine.execute(query)


async def _dry_run(query: SlayerQuery) -> Any:
    return await emit(query, dialect="presto")


RUNS: dict[str, Callable[[SlayerQuery], Awaitable[Any]]] = {"dry-run": _dry_run, "execution": _offline}


class TestRegexpCount:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", [
        "regexp_count(lib.code, 'a')", "regexp_count(lib.word, 'a', 'i')", "regexp_count(NULL, 'a')",
    ])
    async def test_translated(self, dialect: str, expression: str) -> None:
        sql = await emit_lib(_lib(expression), dialect=dialect)
        assert "REGEXP_COUNT" not in sql.upper(), sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_empty_match_still_refused(self, dialect: str) -> None:
        query = _lib("regexp_count(lib.code, 'x*')")
        with pytest.raises(ScalarArgumentError) as info:
            await emit_lib(query, dialect=dialect)
        assert "empty string" in str(info.value), str(info.value)


class TestFunctionsPrestoLacks:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_concat_ws(self, dialect: str) -> None:
        sql = await emit_lib(_lib("concat_ws('-', lib.word, NULL, lib.code)"), dialect=dialect)
        assert "CONCAT_WS" not in sql.upper(), sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", ["log(lib.x, lib.y)", "log(3, lib.y)"])
    async def test_two_argument_log(self, dialect: str, expression: str) -> None:
        sql = await emit_lib(_lib(expression), dialect=dialect)
        two_arg = [n for n in _tree(sql).find_all(exp.Log) if n.args.get("expression") is not None]
        assert not two_arg, sql


class TestNumbers:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", ["round(1250, -2)", "round(lib.h, -2)"])
    async def test_round_integer_to_negative_digits_rounds_a_decimal(self, dialect: str, expression: str) -> None:
        sql = await emit_lib(_lib(expression), dialect=dialect)
        negative = [n for n in _tree(sql).find_all(exp.Round) if _is_negative(n.args.get("decimals"))]
        assert negative, sql
        bare = [n for n in negative if isinstance(n.this, (exp.Literal, exp.Column))]
        assert not bare, sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", ["try_cast(2.5 AS INT)", "try_cast(lib.x AS INT)"])
    async def test_no_bigint_minimum_literal(self, dialect: str, expression: str) -> None:
        sql = await emit_lib(_lib(expression), dialect=dialect)
        assert _BIGINT_MIN not in sql, sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", ["trunc(2.5, 38)", "trunc(lib.d, 38)"])
    async def test_trunc_to_38_digits_needs_no_scale_38_decimal(self, dialect: str, expression: str) -> None:
        sql = await emit_lib(_lib(expression), dialect=dialect)
        tree = _tree(sql)
        scale_38 = [n for n in tree.find_all(exp.Literal) if not n.is_string and len(str(n.this).partition(".")[2]) >= 38]
        assert not scale_38, sql
        assert "DECIMAL(38, 38)" not in tree.sql(dialect="presto").upper(), sql


def _paged(*, limit: int | None, offset: int, ordered: bool = False) -> dict[str, Any]:
    body: dict[str, Any] = {"population": "orders", "dimensions": ["orders.status"],
                            "metrics": [{"metric": "count(orders.*)", "alias": "n"}], "limit": limit, "offset": offset}
    if ordered:
        body["order"] = [{"field": "count(orders.*)", "direction": "desc"}, {"field": "orders.status"}]
    return body


def _stage() -> dict[str, Any]:
    return {"name": "s1", "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}


def _final(*, limit: int | None, offset: int | None) -> dict[str, Any]:
    return {"population": "s1", "dimensions": ["s1.status"], "metrics": [{"metric": "sum(s1.n)", "alias": "t"}],
            "limit": limit, "offset": offset}


PAGED_QUERIES: dict[str, Any] = {
    "single-limit-offset": _paged(limit=2, offset=1),
    "single-offset": _paged(limit=None, offset=1),
    "single-ordered": _paged(limit=1, offset=2, ordered=True),
    "order-by-hidden-aggregate": {**_paged(limit=2, offset=1), "order": [{"field": "sum(orders.amount)",
                                                                          "direction": "desc"}]},
    "cross-dataset": {"population": "orders", "dimensions": ["customers.tier"],
                      "metrics": [{"metric": "sum(customers.spend)", "alias": "spend"}], "limit": 2, "offset": 1},
    "transform-chain": {"population": "orders", "time_dimensions": [{"field": "orders.created_at",
                                                                     "granularity": "month"}],
                        "metrics": [{"metric": "cumsum(sum(orders.amount))", "alias": "running"}], "offset": 1},
    "multistage-limit-offset": [_stage(), _final(limit=2, offset=1)],
    "multistage-offset": [_stage(), _final(limit=None, offset=1)],
    "multistage-inner-offset": [{**_stage(), "limit": 3, "offset": 1}, _final(limit=None, offset=None)],
}


async def _paged_sql(name: str, *, dialect: str) -> str:
    body = PAGED_QUERIES[name]
    query = body if isinstance(body, list) else SlayerQuery.model_validate(body)
    first, *rest = dev1746_datasets()
    return await _engine_generate(query=query, dataset=first, extra_datasets=rest, dialect=dialect)


class TestOffsetEmulation:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("name", sorted(PAGED_QUERIES))
    async def test_no_offset_clause(self, dialect: str, name: str) -> None:
        sql = await _paged_sql(name, dialect=dialect)
        tree = _tree(sql)
        assert tree.find(exp.Offset) is None, sql
        assert tree.find(exp.RowNumber) is not None, sql

    async def test_trino_keeps_offset(self) -> None:
        sql = await _paged_sql("single-limit-offset", dialect="trino")
        assert sqlglot.parse_one(sql, read="trino").find(exp.Offset) is not None, sql


class TestTimeOfDay:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", [
        "date_part('hour', TIME '10:30:00')", "date_part('minute', shifts.starts_at)", "SECOND(shifts.starts_at)",
    ])
    async def test_parts_render(self, dialect: str, expression: str) -> None:
        await emit(q(dimensions=["shifts.id", d(expression)]), dialect=dialect)

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", ["current_time()", "CAST('10:30:00' AS TIME)"])
    async def test_renders(self, dialect: str, expression: str) -> None:
        await emit(q(dimensions=[d(expression)]), dialect=dialect)

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("text", ["TIME '10:30:00.123'", "TIME '10:30:00.123000'"])
    async def test_millisecond_literal_is_millisecond_text(self, dialect: str, text: str) -> None:
        sql = await emit(q(dimensions=[d(text)]), dialect=dialect)
        assert "10:30:00.123" in sql, sql
        assert all(len(f) <= 3 for f in _fractions(sql)), sql


class TestSubMillisecondRefused:
    @pytest.mark.parametrize("run", sorted(RUNS))
    @pytest.mark.parametrize(("expression", "value"), [
        ("TIME '10:30:00.123456'", "10:30:00.123456"),
        ("CAST('10:30:00.1234' AS TIME)", "10:30:00.1234"),
        ("TIMESTAMP '2024-01-15 10:00:00.123456'", "10:00:00.123456"),
        ("CAST('2024-01-15 10:00:00.000500' AS TIMESTAMP)", "10:00:00.0005"),
    ])
    async def test_literal(self, run: str, expression: str, value: str) -> None:
        query, execute = q(dimensions=[d(expression)]), RUNS[run]
        with pytest.raises(SlayerError) as info:
            await execute(query)
        assert value in str(info.value), str(info.value)
        assert "Presto" in str(info.value), str(info.value)

    @pytest.mark.parametrize("run", sorted(RUNS))
    async def test_time_point_filter(self, run: str) -> None:
        query = q(dimensions=["shifts.id"], filter=["shifts.created_at >= '2024-01-15 10:00:00.000500'"])
        execute = RUNS[run]
        with pytest.raises(SlayerError) as info:
            await execute(query)
        assert "10:00:00.0005" in str(info.value), str(info.value)
        assert "Presto" in str(info.value), str(info.value)


class TestMillisecondTimePoints:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("query", [
        q(dimensions=[d("TIMESTAMP '2024-01-15 10:00:00.250'")]),
        q(dimensions=["shifts.id"], filter=["shifts.created_at >= '2024-01-15 10:00:00.250'"]),
        q(dimensions=["shifts.id"], filter=["shifts.created_at >= '2024-01-15 10:00:00.250000'"]),
    ], ids=["literal", "filter", "filter-zero-micros"])
    async def test_renders(self, dialect: str, query: SlayerQuery) -> None:
        sql = await emit(query, dialect=dialect)
        assert "10:00:00.25" in sql, sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("bound", ["last 7 days", "last 6 hours"])
    async def test_relative_bounds_hold_milliseconds(self, dialect: str, bound: str) -> None:
        sql = await emit(q(dimensions=["shifts.id"], filter=[f"shifts.created_at = '{bound}'"]), dialect=dialect,
                         clock=PinnedClock(instant(MICRO_CLOCK)))
        assert all(len(f) <= 3 for f in _fractions(sql)), sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("expression", ["now()", "current_time()"])
    async def test_the_query_clock_is_written_at_milliseconds(self, dialect: str, expression: str) -> None:
        sql = await emit(q(dimensions=[d(expression)], time_zone=NY), dialect=dialect,
                         clock=PinnedClock(instant(MICRO_CLOCK)))
        assert _fractions(sql), sql
        assert all(len(f) <= 3 for f in _fractions(sql)), sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_epoch_keeps_milliseconds(self, dialect: str) -> None:
        sql = await emit(q(dimensions=[d("date_part('epoch', shifts.created_at)")]), dialect=dialect)
        assert "WITH_TIMEZONE" not in sql.upper(), sql
        assert "'millisecond'" in sql.lower(), sql


def _zone_queries(name: str) -> dict[str, dict[str, Any]]:
    ref = f"orders.{name}"
    return {
        "bucket": {"time_dimensions": [{"field": ref, "granularity": "day"}], "metrics": [m("sum(orders.amount)", "s")]},
        "extract": {"dimensions": [d(f"hour({ref})", "h")], "metrics": [m("count(orders.*)", "n")]},
        "window": {"time_dimensions": [{"field": ref, "granularity": "month"}],
                   "metrics": [m("sum(orders.amount, window='7d')", "w")]},
        "projection": {"dimensions": ["orders.id", ref, d(f"date_add({ref}, 1, 'day')", "next_day")]},
        "literal": {"dimensions": ["orders.id"], "filters": [f"{ref} >= '2025-01-01 05:00:00.123'"]},
    }


def _precise_temporal_types(tree: exp.Expr) -> list[exp.DataType]:
    return [t for t in tree.find_all(exp.DataType) if t.this in _TEMPORAL_TYPES and t.expressions]


class TestZoneConversion:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    @pytest.mark.parametrize("shape", ["bucket", "extract", "window", "projection", "literal"])
    @pytest.mark.parametrize("name", ["ordered_at", "paid_at"])
    async def test_renders_without_with_timezone(self, dialect: str, name: str, shape: str) -> None:
        sql = await render(dialect, zoned_query(**_zone_queries(name)[shape]))
        tree = parse_zoned(sql, "presto")
        found = reads(tree, name)
        assert found, sql
        # The widened prefilter bound compares the stored column with a literal, on every dialect.
        prefilter = {id(c) for side, other in raw_sides(tree, name) if other.find(exp.Column) is None
                     for c in reads(side, name)}
        assert all(conversions_above(c) >= 1 for c in found if id(c) not in prefilter), sql
        assert "WITH_TIMEZONE" not in sql.upper(), sql
        assert not _precise_temporal_types(tree), sql


class TestPrestoParsing:
    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_an_author_bigint_minimum_is_no_literal(self, dialect: str) -> None:
        sql = await emit_lib(_lib("CAST(-9223372036854775808 AS DOUBLE)"), dialect=dialect)
        assert _BIGINT_MIN not in sql, sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_a_lambda_grouping_key_groups_by_position(self, dialect: str) -> None:
        body = {"population": "contractors", "dimensions": ["contractors.skills"],
                "metrics": [{"metric": "count(contractors.*)", "alias": "n"}]}
        sql = await emit_contractors(SlayerQuery.model_validate(body), dialect=dialect)
        groups = list(_tree(sql).find_all(exp.Group))
        assert groups, sql
        assert all(g.find(exp.Lambda) is None for g in groups), sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_a_naive_wall_clock_converts_without_a_zoned_text_cast(self, dialect: str) -> None:
        sql = await render(dialect, zoned_query(dimensions=["orders.id", "orders.ordered_at"]))
        assert "FROM_UNIXTIME" in sql.upper(), sql
        assert " America/New_York'" not in sql, sql

    @pytest.mark.parametrize("dialect", PRESTO_SQL)
    async def test_a_double_rounds_past_its_exponents(self, dialect: str) -> None:
        sql = await emit_lib(_lib("round(lib.fh, -400)"), dialect=dialect)
        assert not [n for n in _tree(sql).find_all(exp.Round) if _is_negative(n.args.get("decimals"))], sql


async def test_the_page_number_never_takes_an_output_name() -> None:
    body = {"population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "count(orders.*)", "alias": "_slayer_row"}], "limit": 2, "offset": 1}
    first, *rest = dev1746_datasets()
    sql = await _engine_generate(query=SlayerQuery.model_validate(body), dataset=first, extra_datasets=rest,
                                 dialect="presto")
    outer = _tree(sql)
    numbered = outer.find(exp.Subquery)
    assert numbered is not None, sql
    names = [s.alias_or_name for s in numbered.this.expressions]
    assert len(names) == len(set(names)), sql
