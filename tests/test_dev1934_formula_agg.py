"""Expression aggregations rendered through SqlTemplate (aggregations/formula-templates)."""

from __future__ import annotations

import re
from decimal import Decimal

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from pydantic import ValidationError
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import (
    AggregationArgumentError,
    UnknownMetricError,
    UnknownReferenceError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.models import (
    Aggregation, AggregationParam, DatasetField, DatasetRelationship, DatasetMetric, SlayerDataset,
)
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.sql.generator import AggRenderSpec, SQLGenerator
from slayer.sql.sql_template import SqlTemplateError
from slayer.storage.sqlite_conn import transaction
from tests._dev1832_fixtures import (
    WAVG_AMOUNT_WEIGHT_QAMT,
    _seed_sqlite as seed_1832_sqlite,
    dev1832_datasets,
    sales_q,
)
from tests._dev1900_fixtures import (
    BAD_POP,
    _seed_duckdb as seed_1900_duckdb,
    _seed_sqlite as seed_1900_sqlite,
    bad_pop_vals,
    dev1900_datasets,
    orders_q as orders_1900_q,
)
from tests._dev1910_fixtures import (
    SPEND_WAVG_AMOUNT,
    SPEND_WAVG_AMOUNT_SOUTH,
    SPEND_WAVG_HOME,
    SPEND_WAVG_SOUTH,
)
from tests._engine_helpers import _engine_generate, seeded_exec_engine
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name
from tests._trusted import trusting

_ROWS = [(1, 10.0, 2.0, 1.0), (2, 20.0, 5.0, 3.0), (3, 30.0, 0.0, 2.0)]
WAVG_NETD_BY_QTY = 113.0 / 6.0
WAVG_PRICE_BY_Q2 = 190.0 / 9.0
SUMSQ_NETD = 1189.0
SCALED_PRICE_100 = 0.6


def _squash(sql: str) -> str:
    return re.sub(r"\s+", "", sql)


def _orders(aggs: tuple[Aggregation, ...] = ()) -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="price", expression="price", datatype=DataType.FLOAT),
            DatasetField(name="discount", expression="discount", datatype=DataType.FLOAT),
            DatasetField(name="netd", expression="price - discount", datatype=DataType.FLOAT),
            DatasetField(name="quantity", expression="quantity", datatype=DataType.FLOAT),
            DatasetField(name="q2", expression="quantity + 1"),
        ], primary_key=['id'],
        aggregations=list(aggs),
    )


def _q(expression: str) -> SlayerQuery:
    return SlayerQuery(population="orders", metrics=[QueryMetric(metric=expression, alias="m")])


async def _sql(
    expression: str, *, dialect: str = "postgres", aggs: tuple[Aggregation, ...] = (), validate: bool = True,
) -> str:
    # validate=False: a dataset stored before its save-time rule existed (still loads, still queried).
    return await _engine_generate(query=_q(expression), dataset=_orders(aggs), dialect=dialect, validate=validate)


async def _joined_sql(*, agg: Aggregation, expression: str, validate: bool = True) -> str:
    customers = SlayerDataset(
        name="customers", source="customers", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="weight", expression="weight", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    host = _orders((agg,)).model_copy(
        update={"relationships": [DatasetRelationship(to="customers", from_columns=["id"], to_columns=["id"])]},
    )
    return await _engine_generate(query=_q(expression), dataset=trusting(host), extra_datasets=[customers], validate=validate)


async def _fails_as_its_comparison_twin(*, expression: str, twin: str, aggs: tuple[Aggregation, ...]) -> str:
    """``expression`` fails like ``twin``, its non-parameter ``name = value`` parenthesised; returns the message."""
    with pytest.raises(ValueError) as twin_info:
        await _sql(twin, aggs=aggs)
    with pytest.raises(ValueError) as info:
        await _sql(expression, aggs=aggs)
    assert type(info.value) is type(twin_info.value), str(info.value)
    assert "==" not in str(info.value)
    return str(info.value)


_SUMSQ = Aggregation(name="sumsq", expression="SUM({value} * {value})")
_SCALED = Aggregation(
    name="scaled", expression="SUM({value}) / {scale}",
    params=[AggregationParam(name="scale", sql="1")],
)


def _seed(db_path: str) -> None:
    if db_path.endswith(".duckdb"):
        con = duckdb.connect(db_path)
        try:
            con.execute("CREATE TABLE orders (id DOUBLE, price DOUBLE, discount DOUBLE, quantity DOUBLE)")
            con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", _ROWS)
        finally:
            con.close()
        return
    with transaction(db_path) as conn:
        conn.execute("CREATE TABLE orders (id REAL, price REAL, discount REAL, quantity REAL)")
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", _ROWS)


_CAST = {
    "postgres": "DOUBLEPRECISION", "sqlite": "REAL", "duckdb": "DOUBLE", "mysql": "DOUBLE", "mariadb": "DOUBLE",
    "clickhouse": "Nullable(Float64)", "tsql": "FLOAT", "trino": "DOUBLE", "presto": "DOUBLE", "snowflake": "DOUBLE", "bigquery": "FLOAT64",
    "redshift": "DOUBLEPRECISION",
    "oracle": "BINARY_DOUBLE",
    "spark": "DOUBLE",
}


class TestFormulaGoldens:
    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_weighted_avg_compound_value(self, dialect: str) -> None:
        nullif = "nullIf" if dialect == "clickhouse" else "NULLIF"
        net = f"CAST(orders.price-orders.discountAS{_CAST[dialect]})"
        sql = _squash(await _sql("weighted_avg(orders.netd, weight=orders.quantity)", dialect=dialect))
        assert f"SUM({net}*orders.quantity)*1.0/{nullif}(SUM(CASEWHEN" in sql, sql
        assert "THENorders.quantityEND),0)" in sql, sql

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_custom_repeated_placeholder(self, dialect: str) -> None:
        net = f"CAST(orders.price-orders.discountAS{_CAST[dialect]})"
        sql = _squash(await _sql("sumsq(orders.netd)", dialect=dialect, aggs=(_SUMSQ,)))
        assert f"SUM({net}*{net})" in sql, sql


class TestCompoundValueKeepsGrouping:
    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_weighted_avg_multiplies_the_whole_value(self, dialect: str) -> None:
        sql = await _sql("weighted_avg(orders.netd, weight=orders.quantity)", dialect=dialect)
        tree = sqlglot.parse_one(sql, dialect=sqlglot_name(dialect))
        mul = next(m for m in tree.find_all(exp.Mul) if m.find_ancestor(exp.Sum))
        left_cols = {c.name for c in mul.this.find_all(exp.Column)}
        assert left_cols == {"price", "discount"}, sql
        assert {c.name for c in mul.expression.find_all(exp.Column)} == {"quantity"}, sql

    @pytest.mark.parametrize("dialect", [d for d in TIER1_DIALECTS if d != "clickhouse"])
    async def test_compound_weight_parenthesised_only_under_operator(self, dialect: str) -> None:
        sql = _squash(await _sql("weighted_avg(orders.price, weight=orders.q2)", dialect=dialect))
        assert "SUM(orders.price*(orders.quantity+1))*1.0/NULLIF(SUM(CASEWHEN" in sql
        assert "THENorders.quantity+1END),0)" in sql

    async def test_compound_weight_clickhouse(self) -> None:
        sql = _squash(await _sql("weighted_avg(orders.price, weight=orders.q2)", dialect="clickhouse"))
        assert "SUM(orders.price*(orders.quantity+1))*1.0/nullIf(SUM(CASEWHEN" in sql
        assert "THENorders.quantity+1END),0)" in sql

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_plain_weighted_avg_byte_identical(self, dialect: str) -> None:
        sql = _squash(await _sql("weighted_avg(orders.price, weight=orders.quantity)", dialect=dialect))
        nullif = "nullIf" if dialect == "clickhouse" else "NULLIF"
        assert f"SUM(orders.price*orders.quantity)*1.0/{nullif}(SUM(CASEWHEN" in sql
        assert "THENorders.quantityEND),0)" in sql

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_custom_repeated_placeholder_renders_each_occurrence(self, dialect: str) -> None:
        sql = await _sql("sumsq(orders.netd)", dialect=dialect, aggs=(_SUMSQ,))
        tree = sqlglot.parse_one(sql, dialect=sqlglot_name(dialect))
        mul = next(m for m in tree.find_all(exp.Mul) if m.find_ancestor(exp.Sum))
        assert mul.this is not mul.expression
        for side in (mul.this, mul.expression):
            assert {c.name for c in side.find_all(exp.Column)} == {"price", "discount"}, sql

    @pytest.mark.parametrize("dialect", [d for d in TIER1_DIALECTS if d != "clickhouse"])
    async def test_custom_compound_param_under_division(self, dialect: str) -> None:
        sql = _squash(await _sql("scaled(orders.price, scale=orders.q2)", dialect=dialect, aggs=(_SCALED,)))
        assert "SUM(orders.price)/(orders.quantity+1)" in sql


class TestFormulaExecution:
    @pytest.mark.parametrize("dialect", ["sqlite", "duckdb"])
    @pytest.mark.parametrize(("formula", "expected"), [
        ("weighted_avg(orders.netd, weight=orders.quantity)", WAVG_NETD_BY_QTY),
        ("weighted_avg(orders.price, weight=orders.q2)", WAVG_PRICE_BY_Q2),
        ("sumsq(orders.netd)", SUMSQ_NETD),
        ("scaled(orders.price, scale=100)", SCALED_PRICE_100),
    ])
    async def test_executes_to_oracle(self, dialect: str, formula: str, expected: float) -> None:
        async with seeded_exec_engine(
            dialect=dialect, seed=_seed, datasets=[_orders((_SUMSQ, _SCALED))],
        ) as (engine, _db):
            resp = await engine.execute(_q(formula))
        assert resp.data[0]["m"] == pytest.approx(expected)


class TestPlaceholderRecognition:
    async def test_quoted_value_placeholder_is_rejected(self) -> None:
        lbl = Aggregation(name="lbl", expression="MAX(CASE WHEN {value} > 0 THEN '{value}' END)")
        with pytest.raises(SqlTemplateError, match=r"\{value\}"):
            await _sql("lbl(orders.price)", aggs=(lbl,))

    async def test_whitespace_inside_braces(self) -> None:
        spaced = Aggregation(name="s1", expression="SUM({ value })")
        tight = Aggregation(name="s1", expression="SUM({value})")
        assert await _sql("s1(orders.price)", aggs=(spaced,)) == await _sql("s1(orders.price)", aggs=(tight,))

    async def test_whitespace_placeholder_kwarg_registers_its_join(self) -> None:
        query = "scaled(orders.price, scale='customers.weight')"
        spaced = await _joined_sql(
            agg=Aggregation(name="scaled", expression="SUM({value}) / MAX({ scale })"), expression=query,
        )
        assert spaced == await _joined_sql(
            agg=Aggregation(name="scaled", expression="SUM({value}) / MAX({scale})"), expression=query,
        )
        assert "JOIN customers" in spaced

    async def test_unused_param_default_registers_no_join(self) -> None:
        unused = Aggregation(
            name="plain", expression="SUM({value})",
            params=[AggregationParam(name="w", sql="customers.weight")],
        )
        assert "customers" not in await _joined_sql(agg=unused, expression="plain(orders.price)", validate=False)

    @pytest.mark.parametrize("declared", [Aggregation(name="corr"), _SUMSQ])
    async def test_formula_less_builtin_string_kwarg_registers_its_join(
        self, declared: Aggregation,
    ) -> None:
        sql = await _joined_sql(agg=declared, expression="corr(orders.price, other='customers.weight')")
        assert "CORR(orders.price, customers.weight)" in sql
        assert "JOIN customers" in sql


class TestInvalidTemplates:
    @pytest.mark.parametrize("formula", ["SUM({value}", "SUM({t}.amount)"])
    async def test_invalid_formula_fails_naming_the_aggregation(self, formula: str) -> None:
        bad = Aggregation(name="broken_agg", expression=formula)
        query = _q("broken_agg(orders.price)")
        model = _orders((bad,))
        with pytest.raises(SqlTemplateError, match="broken_agg"):
            await _engine_generate(query=query, dataset=model, validate=False)

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_unbound_placeholder_fails_naming_aggregation_and_placeholder(
        self, dialect: str,
    ) -> None:
        missing = Aggregation(name="needs_scale", expression="SUM({value}) * {scale}")
        with pytest.raises(SqlTemplateError, match=r"needs_scale[\s\S]*scale|scale[\s\S]*needs_scale"):
            await _sql("needs_scale(orders.price)", dialect=dialect, aggs=(missing,))

    @pytest.mark.parametrize("sql", ["", "  "])
    def test_empty_param_default_is_rejected(self, sql: str) -> None:
        with pytest.raises(ValidationError, match="'scale' has an empty sql default"):
            AggregationParam(name="scale", sql=sql)

    @pytest.mark.parametrize("name", ["custom_agg", "weighted_avg", "percentile"])
    def test_param_named_value_is_rejected(self, name: str) -> None:
        params = [AggregationParam(name="value", sql="1")]
        with pytest.raises(ValidationError, match=rf"'{name}'.*may not be named 'value'.*aggregated field"):
            Aggregation(name=name, expression="SUM({value})" if name == "custom_agg" else None, params=params)

    @pytest.mark.parametrize(("formula", "aggs"), [
        ("sumsq(orders.price, value=0)", (_SUMSQ,)),
        ("sumsq(orders.price, value=orders.missing.path)", (_SUMSQ,)),
        ("sum(orders.price, value=0)", (Aggregation(name="sum", expression="SUM({value}) * 2"),)),
    ])
    async def test_value_kwarg_on_value_template_explains(
        self, formula: str, aggs: tuple[Aggregation, ...],
    ) -> None:
        with pytest.raises(SqlTemplateError, match=r"may not be named 'value'.*aggregated field"):
            await _sql(formula, aggs=aggs)

    async def test_dialect_only_formula_accepts_its_kwarg(self) -> None:
        duck = Aggregation(name="dk", expression="SUM({value}) * {scale} // 2")  # `//`: DuckDB-only
        sql = await _sql("dk(orders.price, scale=2)", dialect="duckdb", aggs=(duck,))
        assert "SUM(orders.price) * 2 // 2" in sql

    @pytest.mark.parametrize(("formula", "twin", "aggs"), [
        ("SUM(orders.price, value=0)", "SUM(orders.price, (orders.value=0))", ()),
        ("rows(orders.price, value=1)", "rows(orders.price, (orders.value=1))", (Aggregation(name="rows", expression="COUNT(*)"),)),
    ])
    async def test_non_parameter_name_on_a_parameterless_aggregation(
        self, formula: str, twin: str, aggs: tuple[Aggregation, ...],
    ) -> None:
        with pytest.raises(AggregationArgumentError) as info:  # names are checked first
            await _sql(formula, aggs=aggs)
        assert "aggregated field" not in str(info.value)
        with pytest.raises(UnknownReferenceError, match="'orders.value'"):
            await _sql(twin, aggs=aggs)

    @pytest.mark.parametrize(("formula", "twin", "aggs"), [
        ("percentile(orders.price, p=0.5, value=0)", "percentile(orders.price, p=0.5, (orders.value=0))", ()),
        ("corr(orders.price, other=orders.quantity, foo=1)", "corr(orders.price, other=orders.quantity, (orders.foo=1))", ()),
        ("scaled(orders.price, scale=2, bogus=1)", "scaled(orders.price, scale=2, (orders.bogus=1))", (_SCALED,)),
        ("weighted_avg(orders.price, weight=orders.quantity, value=0)", "weighted_avg(orders.price, weight=orders.quantity, (orders.value=0))", ()),
    ])
    async def test_non_parameter_name_is_a_comparison(
        self, formula: str, twin: str, aggs: tuple[Aggregation, ...],
    ) -> None:
        message = await _fails_as_its_comparison_twin(expression=formula, twin=twin, aggs=aggs)
        assert "aggregated field" not in message

    @pytest.mark.parametrize("name", ["custom_agg", "weighted_avg"])
    @pytest.mark.parametrize("formula", ["", "  "])
    def test_empty_formula_is_rejected(self, name: str, formula: str) -> None:
        with pytest.raises(ValidationError, match=f"'{name}' has an empty expression"):
            Aggregation(name=name, expression=formula)


async def _pct_sql(p: str | None = None, *, default: str | None = None) -> str:
    """``percentile(price)`` with ``p`` passed as a query-time string and/or a dataset default."""
    aggs = (Aggregation(name="percentile", params=[AggregationParam(name="p", sql=default)]),) \
        if default is not None else ()
    arg = "" if p is None else ", p='" + p.replace("'", "''") + "'"
    return await _sql(f"percentile(orders.price{arg})", aggs=aggs)


def _emitted_p(sql: str) -> Expression:
    node = sqlglot.parse_one(sql, dialect="postgres").find(exp.PercentileCont)
    assert node is not None
    return node.this


# A bare ``nan`` / ``inf`` is a (missing) field name, never a number.
_REJECTED = r"numeric literal|\[0, 1\]|Cannot resolve reference"


class TestPercentileP:
    @pytest.mark.parametrize(("p", "value"), [
        ("0", Decimal(0)), ("1", Decimal(1)), ("0.50", Decimal("0.5")),
        ("5e-2", Decimal("0.05")), ("-0", Decimal(0)), ("(0.5)", Decimal("0.5")),
    ])
    async def test_accepted_query_time(self, p: str, value: Decimal) -> None:
        emitted = _emitted_p(await _pct_sql(p))
        assert Decimal(emitted.sql(dialect="postgres").replace("(", "").replace(")", "")) == value

    @pytest.mark.parametrize(("p", "spelled"), [
        ("0", "0"), ("1", "1"), ("0.50", "0.50"), ("5e-2", "0.05"), ("-0", "0"), ("(0.5)", "0.5"),
    ])
    async def test_literal_spelling_emitted(self, p: str, spelled: str) -> None:
        sql = " ".join((await _pct_sql(p)).split())
        assert f"PERCENTILE_CONT({spelled}) WITHIN GROUP (ORDER BY orders.price)" in sql

    @pytest.mark.parametrize("p", ["(0.5)", "-0", "0.50"])
    async def test_accepted_model_default(self, p: str) -> None:
        await _pct_sql(default=p)

    async def test_model_default_spelling_reaches_the_query_sql(self) -> None:
        pct = Aggregation(name="percentile", params=[AggregationParam(name="p", sql="0.50")])
        sql = await _sql("percentile(orders.price)", aggs=(pct,))
        assert "PERCENTILE_CONT(0.50)" in sql

    @pytest.mark.parametrize("p", ["nan", "NaN", "1e999", "1.5", "-0.1", "'0.5'", "quantity",
                                   "0.1 + 0.2", "inf"])
    async def test_rejected_query_time(self, p: str) -> None:
        with pytest.raises(ValueError, match=_REJECTED):
            await _pct_sql(p)

    @pytest.mark.parametrize("p", ["nan", "1e999", "1.5", "'0.5'", "quantity", "0.1 + 0.2",
                                   "pg_sleep(10)"])
    async def test_rejected_model_default(self, p: str) -> None:
        with pytest.raises(ValueError, match=_REJECTED):
            await _pct_sql(default=p)

    async def test_range_error_shows_the_signed_value(self) -> None:
        with pytest.raises(ValueError, match=r"got -0\.5\.$"):
            await _pct_sql("-0.5")

    async def test_non_literal_p_rejected_at_query_level(self) -> None:
        with pytest.raises(ValueError, match=r"must be a numeric literal in \[0, 1\]"):
            await _sql("percentile(orders.price, p=orders.quantity)")

    @pytest.mark.parametrize("agg", ["percentile", "percentile_disc"])
    async def test_a_formula_less_override_keeps_the_fraction_check(self, agg: str) -> None:
        override = Aggregation(name=agg, params=[AggregationParam(name="p", sql="0.25")])
        with pytest.raises(AggregationArgumentError, match=r"must be a numeric literal in \[0, 1\]; got 'NULL'"):
            await _sql(f"{agg}(orders.price, p=NULL)", aggs=(override,))


class TestValueResolutionIsAst:
    def test_text_helpers_removed(self) -> None:
        assert not hasattr(SQLGenerator, "_resolve_value_sql")
        assert not hasattr(SQLGenerator, "_paren_fragment")

    def test_resolve_value_ast_returns_expression(self) -> None:
        spec = AggRenderSpec(
            name="netd", sql="price - discount", dataset_name="orders", alias="orders.netd_sum",
            aggregation="sum", agg_kwargs={}, field_type=DataType.FLOAT,
        )
        out = SQLGenerator(dialect="postgres")._resolve_value_ast(spec)
        assert isinstance(out, Expression)

    @pytest.mark.parametrize("measure", [SPEND_WAVG_HOME, SPEND_WAVG_AMOUNT])
    async def test_picked_value_not_reparsed(
        self, monkeypatch: pytest.MonkeyPatch, measure: DatasetMetric,
    ) -> None:
        seen: list[str] = []
        original = SQLGenerator._parse

        def _spy(self, sql, *, dialect=None):  # noqa: ANN001
            seen.append(sql)
            return original(self, sql, dialect=dialect)

        monkeypatch.setattr(SQLGenerator, "_parse", _spy)
        async with seeded_exec_engine(
            dialect="sqlite", seed=seed_1900_sqlite, datasets=dev1900_datasets(),
        ) as (engine, _db):
            resp = await engine.execute(_picked_q(measure), dry_run=True)
        assert resp.sql is not None
        assert re.search(r"MAX\(\w+\.spend\)", _squash(resp.sql)), resp.sql
        round_trips = [s for s in seen if re.fullmatch(r'\s*\w+\."?spend"?\s*', s)]
        assert round_trips == [], round_trips


def _picked_q(metric: DatasetMetric) -> SlayerQuery:
    return orders_1900_q(dimensions=[BAD_POP], metrics=[metric], to_many_handling="associate")


class TestPickedValueExecution:
    @pytest.mark.parametrize("dialect", ["sqlite", "duckdb"])
    @pytest.mark.parametrize(("measure", "south"), [
        (SPEND_WAVG_HOME, SPEND_WAVG_SOUTH),
        (SPEND_WAVG_AMOUNT, SPEND_WAVG_AMOUNT_SOUTH),
    ])
    async def test_cross_model_picked_oracle(
        self, dialect: str, measure: DatasetMetric, south: float,
    ) -> None:
        seed = seed_1900_duckdb if dialect == "duckdb" else seed_1900_sqlite
        async with seeded_exec_engine(
            dialect=dialect, seed=seed, datasets=dev1900_datasets(),
        ) as (engine, _db):
            resp = await engine.execute(_picked_q(measure))
        assert float(bad_pop_vals(resp, "wa")[230.0]) == pytest.approx(south)

    async def test_filtered_weight_oracle(self) -> None:
        async with seeded_exec_engine(
            dialect="sqlite", seed=seed_1832_sqlite, datasets=dev1832_datasets(),
        ) as (engine, _db):
            resp = await engine.execute(sales_q(metrics=[QueryMetric(
                metric="weighted_avg(sales.amount, weight=sales.q_amount)", alias="m")]))
        assert resp.data[0]["m"] == pytest.approx(WAVG_AMOUNT_WEIGHT_QAMT)


_XOR = Aggregation(name="masked", expression="SUM({value}) # {mask}")
_ARR = Aggregation(name="arr", expression="SUM({value}) * ARRAY[{scale}][1]")
_SUM_SCALE = Aggregation(
    name="sum", expression="SUM({value}) * {scale}", params=[AggregationParam(name="scale", sql="2")],
)
_WAVG_K = Aggregation(
    name="weighted_avg", expression="SUM({value}) * {k}", params=[AggregationParam(name="k", sql="7")],
)
_K_UNUSED = Aggregation(name="kx", expression="SUM({value}) * {k}", params=[
    AggregationParam(name="unused", sql="1"), AggregationParam(name="k", sql="2"),
])


async def _windowed_sql(expression: str, agg: Aggregation) -> str:
    model = _orders((agg,)).model_copy(update={"fields": [
        *_orders().fields, DatasetField(name="ordered_at", expression="ordered_at", datatype=DataType.DATETIME),
    ]})
    query = SlayerQuery(
        population="orders", metrics=[QueryMetric(metric=expression, alias="m")],
        time_dimensions=[TimeDimension(field="orders.ordered_at", granularity=TimeGranularity.MONTH)],
    )
    return " ".join((await _engine_generate(query=query, dataset=model)).split())


class TestKwargNamesFollowTheRenderDialect:
    async def test_postgres_array_placeholder_is_accepted(self) -> None:
        sql = await _sql("arr(orders.price, scale=3)", aggs=(_ARR,))
        assert "SUM(orders.price)*(ARRAY[3])[1]" in _squash(sql)

    async def test_placeholder_only_the_target_dialect_sees_is_accepted(self) -> None:
        sql = await _sql("masked(orders.price, mask=3)", aggs=(_XOR,))
        assert "SUM(orders.price) # 3" in sql

    async def test_placeholder_hidden_in_the_target_dialect_is_rejected(self) -> None:
        with pytest.raises(AggregationArgumentError, match="'masked' takes no args or kwargs other than window"):
            await _sql("masked(orders.price, mask=3)", dialect="mysql", aggs=(_XOR,))

    async def test_untokenizable_formula_fails_before_arguments_bind(self) -> None:
        bad = Aggregation(name="bad", expression="SUM({value}) + 'x")
        with pytest.raises(SqlTemplateError, match="Aggregation 'bad': cannot tokenize"):
            await _sql("bad(orders.price, foo=orders.missing.path)", aggs=(bad,), validate=False)


class TestOverrideFormulaRenders:
    async def test_builtin_override_formula_renders_with_its_default(self) -> None:
        assert "SUM(orders.price) * 2" in await _sql("sum(orders.price)", aggs=(_SUM_SCALE,))

    async def test_builtin_override_formula_takes_its_placeholder_kwarg(self) -> None:
        assert "SUM(orders.price) * 3" in await _sql("sum(orders.price, scale=3)", aggs=(_SUM_SCALE,))

    async def test_weighted_avg_override_needs_no_builtin_weight(self) -> None:
        assert "SUM(orders.price) * 7" in await _sql("weighted_avg(orders.price)", aggs=(_WAVG_K,))

    async def test_builtin_param_the_override_never_reads_is_rejected(self) -> None:
        with pytest.raises(AggregationArgumentError, match="'weighted_avg' does not accept argument 'weight'; accepted: k, window"):
            await _sql("weighted_avg(orders.price, weight=orders.quantity)", aggs=(_WAVG_K,))

    @pytest.mark.parametrize(("formula", "agg", "rendered"), [
        ("sum(orders.price, window='1y')", _SUM_SCALE, "SUM(_src._w_value) * 2"),
        ("weighted_avg(orders.price, window='1y')", _WAVG_K, "SUM(_src._w_value) * 7"),
        ("weighted_avg(orders.price, k=3, window='1y')", _WAVG_K, "SUM(_src._w_value) * 3"),
    ])
    async def test_windowed_override_formula_renders(self, formula: str, agg: Aggregation, rendered: str) -> None:
        assert rendered in await _windowed_sql(formula, agg)

    async def test_formula_less_override_keeps_the_builder(self) -> None:
        pct = Aggregation(name="percentile", params=[AggregationParam(name="p", sql="0.25")])
        assert "PERCENTILE_CONT(0.25)" in await _sql("percentile(orders.price)", aggs=(pct,))


class TestArgumentNamesCheckedFirst:
    async def test_positional_onto_unreferenced_param_is_rejected(self) -> None:
        with pytest.raises(AggregationArgumentError, match="'kx' does not accept argument 'unused'; accepted: k, window"):
            await _sql("kx(orders.price, 5)", aggs=(_K_UNUSED,), validate=False)

    async def test_positional_name_rejected_before_its_value_binds(self) -> None:
        with pytest.raises(AggregationArgumentError, match="'kx' does not accept argument 'unused'"):
            await _sql("kx(orders.price, orders.missing.path)", aggs=(_K_UNUSED,), validate=False)

    async def test_non_parameter_name_binds_as_a_comparison(self) -> None:
        with pytest.raises(UnknownMetricError, match="'bogus'") as info:
            await _sql("scaled(orders.price, bogus=orders.missing.path)", aggs=(_SCALED,))
        assert "does not accept argument 'bogus'" not in str(info.value)
        with pytest.raises(UnknownReferenceError, match="'orders.bogus'"):
            await _sql("scaled(orders.price, (orders.bogus=orders.missing.path))", aggs=(_SCALED,))

    async def test_accepted_name_still_resolves_its_value(self) -> None:
        with pytest.raises(UnresolvableDimensionRelationshipError, match="missing.path"):
            await _sql("scaled(orders.price, scale=orders.missing.path)", aggs=(_SCALED,))


_COUNT_K = Aggregation(
    name="count", expression="COUNT({value}) * {k}", params=[AggregationParam(name="k", sql="7")],
)


async def _star_sql(expression: str, *, filters: list[str] | None = None) -> str:
    query = SlayerQuery(
        population="orders", metrics=[QueryMetric(metric=expression, alias="m")], filters=filters,
    )
    return " ".join((await _engine_generate(query=query, dataset=_orders((_COUNT_K,)))).split())


async def _associated_star_sql(expression: str) -> str:
    customers = SlayerDataset(
        name="customers", source="customers", data_source="test", aggregations=[_COUNT_K],
        fields=[DatasetField(name="id", expression="id", datatype=DataType.FLOAT)], primary_key=['id'],
    )
    host = _orders().model_copy(update={"relationships": [DatasetRelationship(to="customers", from_columns=["id"], to_columns=["id"])]})
    query = SlayerQuery(
        population="orders", metrics=[QueryMetric(metric=expression, alias="m")],
        dimensions=[QueryDimension(field="orders.quantity")], to_many_handling="associate",
    )
    return " ".join((await _engine_generate(query=query, dataset=host, extra_datasets=[customers])).split())


class TestCountStarOverride:
    @pytest.mark.parametrize(("formula", "rendered"), [
        ("count(orders.*)", "COUNT(*) * 7"), ("count(orders.*, k=3)", "COUNT(*) * 3"),
    ])
    async def test_star_renders_the_override(self, formula: str, rendered: str) -> None:
        assert rendered in await _star_sql(formula)

    async def test_having_renders_the_override(self) -> None:
        assert "HAVING(COUNT(*)*7)>1" in _squash(await _star_sql("count(orders.*)", filters=["count(orders.*) > 1"]))

    async def test_windowed_star_renders_the_override(self) -> None:
        assert "COUNT(_src._w_value) * 7" in await _windowed_sql("count(orders.*, window='1y')", _COUNT_K)

    async def test_associated_cross_model_star_renders_the_override(self) -> None:
        assert "COUNT(*) * 7" in await _associated_star_sql("count(customers.*)")
