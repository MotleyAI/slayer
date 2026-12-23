"""Admit the last four parser-only scalars — greatest, least, trunc, mod.

Closes the parser/binder allowlist divergence pinned by
``tests/test_dev1744_value_expr.py::TestParserAndBinderScalarSetsAgree``. After
this change ``SCALAR_PASSTHROUGH - SCALAR_FUNCTIONS == set()``.

* ``greatest`` / ``least`` — NULL when any argument is NULL: native where the engine propagates NULL,
  else ``CASE WHEN a IS NULL OR … THEN NULL ELSE GREATEST(…) END``.
* ``trunc`` — 1-arg only; the 2-arg form silently drops the digits on SQLite.
* ``mod`` — routed through the ``%`` composer so complex operands are
  parenthesised correctly; a raw ``exp.Mod`` mis-groups ``mod(a+b, c)``.
* 2-arg strip form of ``ltrim`` / ``rtrim`` stays OUT.
"""

from __future__ import annotations

import os

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.keys import (
    SCALAR_FUNCTION_ARITY,
    SCALAR_FUNCTIONS,
    SCALAR_PASSTHROUGH,
    check_scalar_arity,
)
from slayer.core.models import (
    DatasetField,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.render.value_expr import render_arithmetic, render_scalar_call
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._ossie_gate import TIER1_DIALECTS


def _emit(name: str, args, dialect_name: str) -> str:
    d = dialect_for_ds_type(dialect_name)
    node = render_scalar_call(
        name=name, args=[a.copy() for a in args], dialect=d,
    )
    return node.sql(dialect=d.sqlglot_name)


# ===========================================================================
# A. The allowlists agree, and the arity table pins each new name.
# ===========================================================================


class TestScalarSetsClosed:
    def test_the_four_are_admitted(self) -> None:
        assert {"greatest", "least", "trunc", "mod"} <= SCALAR_FUNCTIONS

    def test_no_parser_only_names_remain(self) -> None:
        """The DoD headline: the parser and binder now admit exactly the same
        pass-through scalars."""
        assert SCALAR_PASSTHROUGH - SCALAR_FUNCTIONS == set()

    def test_binder_only_names_are_like_iif_and_date_functions(self) -> None:
        # Rewrite targets and dialect-rendered date functions are not SQL pass-throughs.
        assert SCALAR_FUNCTIONS - SCALAR_PASSTHROUGH == {
            "like", "ilike", "iif", "date_part", "date_diff", "date_add", "interval",
            "current_date", "now", "current_time",
        }

    def test_arity_entries_exist_for_the_four(self) -> None:
        assert SCALAR_FUNCTION_ARITY["greatest"] == (2, None)
        assert SCALAR_FUNCTION_ARITY["least"] == (2, None)
        assert SCALAR_FUNCTION_ARITY["trunc"] == (1, 2)
        assert SCALAR_FUNCTION_ARITY["mod"] == (2, 2)


class TestArityBoundaries:
    def test_mod_requires_exactly_two(self) -> None:
        assert check_scalar_arity(name="mod", argc=1) is not None
        assert check_scalar_arity(name="mod", argc=2) is None
        assert check_scalar_arity(name="mod", argc=3) is not None

    def test_trunc_takes_one_or_two(self) -> None:
        assert check_scalar_arity(name="trunc", argc=1) is None
        assert check_scalar_arity(name="trunc", argc=2) is None
        msg = check_scalar_arity(name="trunc", argc=3)
        assert msg is not None
        assert "trunc" in msg

    def test_greatest_least_need_at_least_two(self) -> None:
        for name in ("greatest", "least"):
            assert check_scalar_arity(name=name, argc=1) is not None, name
            assert check_scalar_arity(name=name, argc=2) is None, name
            assert check_scalar_arity(name=name, argc=5) is None, name

    def test_ltrim_rtrim_stay_one_arg(self) -> None:
        """A 2-arg strip form must still be rejected so a later widen is a deliberate edit, not a silent drift."""
        assert SCALAR_FUNCTION_ARITY["ltrim"] == (1, 1)
        assert SCALAR_FUNCTION_ARITY["rtrim"] == (1, 1)
        assert check_scalar_arity(name="ltrim", argc=2) is not None
        assert check_scalar_arity(name="rtrim", argc=2) is not None


# ===========================================================================
# B. Per-dialect emission (render layer). Pins the ratified shapes exactly.
# ===========================================================================


_CASE = "CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE {}(a, b) END"
_GREATEST_EXPECTED = {
    "sqlite": "MAX(a, b)",
    "postgres": _CASE.format("GREATEST"),
    "duckdb": _CASE.format("GREATEST"),
    "mysql": "GREATEST(a, b)",
    "mariadb": "GREATEST(a, b)",
    "clickhouse": _CASE.format("GREATEST"),
    "tsql": _CASE.format("GREATEST"),
    "trino": "GREATEST(a, b)",
    "presto": "GREATEST(a, b)",
    "snowflake": "GREATEST(a, b)",
    "bigquery": "GREATEST(a, b)",
    "redshift": _CASE.format("GREATEST"),
    "oracle": "GREATEST(a, b)",
    "spark": _CASE.format("GREATEST"),
}
_LEAST_EXPECTED = {
    "sqlite": "MIN(a, b)",
    "postgres": _CASE.format("LEAST"),
    "duckdb": _CASE.format("LEAST"),
    "mysql": "LEAST(a, b)",
    "mariadb": "LEAST(a, b)",
    "clickhouse": _CASE.format("LEAST"),
    "tsql": _CASE.format("LEAST"),
    "trino": "LEAST(a, b)",
    "presto": "LEAST(a, b)",
    "snowflake": "LEAST(a, b)",
    "bigquery": "LEAST(a, b)",
    "redshift": _CASE.format("LEAST"),
    "oracle": "LEAST(a, b)",
    "spark": _CASE.format("LEAST"),
}
_TRUNC_EXPECTED = {
    "sqlite": "TRUNC(x)",
    "postgres": "TRUNC(x)",
    "duckdb": "TRUNC(x)",
    # MySQL has no single-arg TRUNCATE; SLayer adds the ``, 0``.
    "mysql": "TRUNCATE(x, 0)",
    "mariadb": "TRUNCATE(x, 0)",
    "clickhouse": "trunc(x)",
    "tsql": "ROUND(x, 0, 1)",
    "trino": "TRUNCATE(x)",
    "presto": "TRUNCATE(x)",
    "snowflake": "TRUNC(x)",
    "bigquery": "TRUNC(x)",
    "redshift": "TRUNC(x)",
    "oracle": "TRUNC(x)",
    # Spark's ``trunc`` takes a date.
    "spark": "CAST(x AS BIGINT)",
}


class TestPerDialectEmission:
    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    def test_greatest(self, dialect) -> None:
        args = [exp.column("a"), exp.column("b")]
        assert _emit("greatest", args, dialect).upper() == _GREATEST_EXPECTED[dialect].upper()

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    def test_least(self, dialect) -> None:
        args = [exp.column("a"), exp.column("b")]
        assert _emit("least", args, dialect).upper() == _LEAST_EXPECTED[dialect].upper()

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    def test_trunc(self, dialect) -> None:
        assert _emit("trunc", [exp.column("x")], dialect) == _TRUNC_EXPECTED[dialect]

    def test_trunc_is_lowercase_on_clickhouse(self) -> None:
        """ClickHouse function names are case-sensitive in general; sqlglot
        deliberately lowercases ``trunc``. Pin it (a live check runs in the
        ClickHouse integration suite)."""
        out = _emit("trunc", [exp.column("x")], "clickhouse")
        assert out == "trunc(x)"
        assert "TRUNC(" not in out

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    def test_mod_emits_percent_or_bigquery_func(self, dialect) -> None:
        out = _emit("mod", [exp.column("a"), exp.column("b")], dialect)
        expected = "MOD(a, b)" if dialect in ("bigquery", "oracle") else "a % b"
        assert out == expected


# ===========================================================================
# C. mod precedence / round-trip (the `%` re-verification).
# ===========================================================================


def _mod(*operands: exp.Expression) -> exp.Expression:
    """Build a ``mod`` node the way ``render_value_key`` does: args are already
    rendered, then handed to ``render_scalar_call``."""
    return render_scalar_call(
        name="mod", args=list(operands), dialect=dialect_for_ds_type("postgres"),
    )


class TestModPrecedence:
    """A raw ``exp.Mod(this=a+b, expression=c)`` emits ``a + b % c`` — which
    re-parses as ``a + (b % c)`` because sqlglot's parser puts ``%`` on the
    ``+``/``-`` tier. Routing ``mod`` through the ``%`` composer parenthesises
    complex operands, so the built tree survives the round-trip."""

    @pytest.mark.parametrize(
        "build,expected_pct,expected_bq",
        [
            (lambda: _mod(exp.column("a"), exp.column("b")),
             "a % b", "MOD(a, b)"),
            (lambda: _mod(sqlglot.parse_one("a + b"), exp.column("c")),
             "(a + b) % c", "MOD(a + b, c)"),
            (lambda: _mod(exp.column("a"), sqlglot.parse_one("b + c")),
             "a % (b + c)", "MOD(a, b + c)"),
            (lambda: _mod(_mod(exp.column("a"), exp.column("b")), exp.column("c")),
             "(a % b) % c", "MOD(MOD(a, b), c)"),
            (lambda: _mod(exp.column("a"), _mod(exp.column("b"), exp.column("c"))),
             "a % (b % c)", "MOD(a, MOD(b, c))"),
        ],
    )
    def test_shapes(self, build, expected_pct, expected_bq) -> None:
        node = build()
        for d in ("postgres", "sqlite", "mysql"):
            assert node.sql(dialect=d) == expected_pct, d
        assert node.sql(dialect="bigquery") == expected_bq

    def test_mod_nested_in_addition_is_grouped(self) -> None:
        node = render_arithmetic(
            op="+",
            operands=[exp.column("x"), _mod(exp.column("b"), exp.column("c"))],
        )
        assert node.sql(dialect="postgres") == "x + (b % c)"

    def test_mod_of_sum_survives_reparse(self) -> None:
        """The concrete regression: ``mod(a+b, c)`` must not collapse to
        ``a + (b % c)`` after sqlglot re-parses the emitted SQL."""
        for d in ("postgres", "sqlite", "mysql"):
            sql = _mod(sqlglot.parse_one("a + b"), exp.column("c")).sql(dialect=d)
            tree = sqlglot.parse_one(sql, read=d)
            assert isinstance(tree, exp.Mod), (d, sql, type(tree).__name__)
            assert isinstance(tree.this, exp.Paren), (d, sql)


# ===========================================================================
# D. End-to-end through the binder: bind, render, execute (SQLite).
# ===========================================================================


async def _engine(base_dir: str, *, dialect: str = "sqlite") -> SlayerQueryEngine:
    db_path = os.path.join(base_dir, "s.db")
    with transaction(db_path) as con:
        cur = con.cursor()
        cur.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, "
            "amount REAL, disc REAL, qty REAL)"
        )
        cur.executemany(
            "INSERT INTO orders VALUES (?,?,?,?,?)",
            [
                (1, "new", 10.0, None, 2.0),
                (2, "new", 20.0, 5.0, 4.0),
                (3, "old", 30.0, None, 1.0),
                (4, "old", None, None, 3.0),
            ],
        )

    storage = YAMLStorage(base_dir=os.path.join(base_dir, "store"))
    await storage.save_datasource(
        DatasourceConfig(name="prod", type=dialect, database=db_path)
    )
    await storage.save_dataset(
        SlayerDataset(
            name="orders", source="orders", data_source="prod",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="disc", datatype=DataType.FLOAT),
                DatasetField(name="qty", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
    )
    return SlayerQueryEngine(storage=storage)


@pytest.fixture
async def engine(tmp_path) -> SlayerQueryEngine:
    return await _engine(str(tmp_path))


class TestEndToEndBinding:
    async def test_each_scalar_binds_and_appears_in_sql(self, engine) -> None:
        cases = [
            ("greatest(orders.amount, orders.disc) > 15", "MAX("),
            ("least(orders.amount, orders.disc) < 15", "MIN("),
            ("trunc(orders.amount) >= 20", "TRUNC("),
            ("mod(orders.id, 2) == 0", "%"),
        ]
        for predicate, needle in cases:
            resp = await engine.execute(
                SlayerQuery(
                    population="orders",
                    dimensions=[QueryDimension(field="orders.status")],
                    metrics=[QueryMetric(metric="count(orders.*)", alias="n")],
                    filters=[predicate],
                ),
                dry_run=True,
            )
            assert needle in (resp.sql or ""), (predicate, resp.sql)

    async def test_mod_with_complex_operand_executes(self, engine) -> None:
        """``mod(amount + qty, 3)`` must group as ``(amount + qty) % 3``. id=2:
        (20+4)%3 = 0; id=1: (10+2)%3 = 0; id=3: (30+1)%3 = 1; id=4 amount NULL."""
        resp = await engine.execute(
            SlayerQuery(
                population="orders",
                metrics=[QueryMetric(metric="count(orders.*)", alias="n")],
                filters=["mod(orders.amount + orders.qty, 3) == 0"],
            )
        )
        assert resp.data[0]["n"] == 2

    @pytest.mark.parametrize(
        "predicate,func",
        [
            ("trunc(orders.amount, 2, 3) > 1", "trunc"),
            ("mod(orders.amount) > 1", "mod"),
            ("greatest(orders.amount) > 1", "greatest"),
        ],
    )
    async def test_arity_errors_surface_at_bind_time(
        self, engine, predicate, func,
    ) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="count(orders.*)", alias="n")],
            filters=[predicate],
        )
        with pytest.raises(ValueError, match=func):
            await engine.execute(query, dry_run=True)


class TestGreatestLeastNullSemanticsSqlite:
    """Witnessed live on SQLite (the default store): NULL when any argument is NULL. Grouped by ``id`` so each
    aggregate is over one row, isolating the scalar's NULL behavior."""

    async def _values(self, engine, expression):
        resp = await engine.execute(
            SlayerQuery(
                population="orders",
                dimensions=[QueryDimension(field="orders.id")],
                metrics=[QueryMetric(metric=expression, alias="g")],
            )
        )
        return {int(r["orders.id"]): r["g"] for r in resp.data}

    async def test_greatest_is_null_on_a_null_argument(self, engine) -> None:
        got = await self._values(engine, "greatest(max(orders.amount), max(orders.disc))")
        assert got == {1: None, 2: 20.0, 3: None, 4: None}

    async def test_least_is_null_on_a_null_argument(self, engine) -> None:
        got = await self._values(engine, "least(max(orders.amount), max(orders.disc))")
        assert got == {1: None, 2: 5.0, 3: None, 4: None}
