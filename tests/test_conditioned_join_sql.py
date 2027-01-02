"""The SQL a conditioned hop is lowered to (spec: sql/conditioned-joins): one join on pairs and condition, the open-end
bound, the native as-of join and the per-database limits; emitted on every Tier 1 database, Athena and Databricks.

Seeds and datasets: ``tests/_conditioned_fixtures.py``.
"""

from __future__ import annotations

import contextlib
import tempfile
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine import query_engine as query_engine_module
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.generator import build_planned_statement, generate_from_planned
from slayer.storage.yaml_storage import YAMLStorage
from tests._conditioned_fixtures import (
    DS,
    ORDERS,
    REVENUE,
    TIER_ASOF,
    TIER_AT_SALE,
    all_datasets,
    by,
    dataset,
    emp_dataset,
    engine as seed_engine,
    interval_test,
    orders_dataset,
    range_key,
    rel,
    rows,
    tables,
    tier_asof,
    tier_at_sale,
    tier_changes_dataset,
    tier_history_dataset,
)
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2120_fixtures import patch_profile
from tests._engine_helpers import owned_query_engine, seeded_exec_engine
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name
from tests._point_fixtures import (
    CUR,
    LEVEL_PAIRS,
    STEP_TIERS,
    generic_levels_dataset,
    levels_dataset,
    per_step,
    point_datasets,
    point_engine,
    point_test,
    step,
    step_queries,
)
from tests._tier2_connect import minimal_fields
from tests.integration._conditioned_suite import (
    TABLE_PREFIX,
    check_parity,
    check_points,
    check_tiers,
    suite_datasets,
    suite_tables,
)

#: Every Tier 1 database, then the Tier 2 ones checked by emission only.
TIER1 = tuple(dict.fromkeys([*TIER1_DIALECTS, "motherduck"]))
EMITTED = (*TIER1, "athena", "databricks")
NATIVE_ASOF = ("duckdb", "motherduck", "clickhouse", "snowflake")
CLICKHOUSE_FLOOR = (24, 12)

#: Text of each database's greatest date (tasks.md, task 1.2).
GREATEST_DATE = {
    "sqlite": "9999-12-31", "duckdb": "infinity", "motherduck": "infinity", "postgres": "infinity",
    "redshift": "5874897-12-31", "mysql": "9999-12-31", "mariadb": "9999-12-31", "tsql": "9999-12-31",
    "oracle": "9999-12-31", "clickhouse": "2299-12-31", "trino": "5881580-07-11", "presto": "5881580-07-11",
    "spark": "5881580-07-11", "snowflake": "5881580-07-11", "bigquery": "9999-12-31",
}
#: Text of each database's greatest timestamp; on Snowflake the last instant of its greatest date.
GREATEST_TIMESTAMP = {
    "sqlite": "9999-12-31 23:59:59.999999", "duckdb": "infinity", "motherduck": "infinity", "postgres": "infinity",
    "redshift": "infinity", "mysql": "9999-12-31 23:59:59.999999", "mariadb": "9999-12-31 23:59:59.999999",
    "tsql": "9999-12-31 23:59:59.9999999", "oracle": "9999-12-31 23:59:59.999999999",
    "clickhouse": "2299-12-31 23:59:59.999999", "trino": "294247-01-10 04:00:54.775807",
    "presto": "292278994-08-17 07:12:55.807", "spark": "294247-01-10 04:00:54.775807",
    "snowflake": "5881580-07-11 23:59:59.999999999", "bigquery": "9999-12-31 23:59:59.999999",
}

TIER_QUERY = {"dimensions": ["orders.tier_at_sale.tier"], "metrics": [REVENUE]}
ASOF_QUERY = {"dimensions": ["orders.tier_asof.tier"], "metrics": [REVENUE]}


def q(body: dict[str, Any]) -> SlayerQuery:
    return SlayerQuery.model_validate(body)


@contextlib.asynccontextmanager
async def emission_engine(dialect: str, datasets: Optional[list[SlayerDataset]] = None,
                          ) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over a ``dialect`` datasource that never connects; ``datasets`` defaults to the whole seed."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(DatasourceConfig(name=DS, type=dialect, **minimal_fields(dialect)))
        for model in datasets if datasets is not None else all_datasets():
            await storage.save_dataset(model, _validate=False)
        async with owned_query_engine(storage=storage) as eng:
            yield eng


@pytest.fixture
def clickhouse_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """ClickHouse dry runs read a server at 25.8."""
    patch_profile(monkeypatch, version=(25, 8))


async def emitted(dialect: str, body: dict[str, Any], datasets: Optional[list[SlayerDataset]] = None) -> exp.Expr:
    """The dry-run statement for ``body`` on ``dialect``, parsed in that dialect."""
    async with emission_engine(dialect, datasets) as eng:
        resp = await eng.execute(q(body), dry_run=True)
    assert resp.sql is not None
    return sqlglot.parse_one(resp.sql, read=sqlglot_name(dialect))


def joins_of(tree: exp.Expr, table: str) -> list[exp.Join]:
    """Every join whose joined side reads ``table``."""
    return [j for j in tree.find_all(exp.Join) if any(t.name == table for t in j.this.find_all(exp.Table))]


def join_of(tree: exp.Expr, table: str) -> exp.Join:
    found = joins_of(tree, table)
    assert len(found) == 1, (table, [j.sql() for j in found])
    return found[0]


def tables_named(tree: exp.Expr, table: str) -> int:
    return sum(1 for t in tree.find_all(exp.Table) if t.name == table)


def column_names(node: exp.Expr) -> set[str]:
    return {c.name for c in node.find_all(exp.Column)}


def comparisons(node: exp.Expr, kinds: tuple[type[exp.Expr], ...]) -> list[exp.Expr]:
    return [c for c in node.find_all(*kinds)]


def compares(node: exp.Expr, left: str, right: str, kinds: tuple[type[exp.Expr], ...]) -> bool:
    """Some comparison of ``kinds`` in ``node`` reads a column ``left`` on one side and ``right`` on the other."""
    for c in comparisons(node, kinds):
        sides = (column_names(c.this), column_names(c.expression))
        if (left in sides[0] and right in sides[1]) or (left in sides[1] and right in sides[0]):
            return True
    return False


def is_asof(join: exp.Join) -> bool:
    words = {str(join.args.get(k) or "").upper() for k in ("method", "kind")}
    return "ASOF" in words or join.args.get("match_condition") is not None


def leads(node: exp.Expr) -> list[exp.Expr]:
    """``LEAD`` windows, however the dialect spells them."""
    return [n for n in node.find_all(exp.Lead, exp.Anonymous)
            if isinstance(n, exp.Lead) or n.name.lower() in ("lead", "leadinframe")]


def coalesce_bound(on: exp.Expr, *, end: str) -> exp.Coalesce:
    (found,) = [c for c in on.find_all(exp.Coalesce) if end in column_names(c.this)]
    return found


# --------------------------------------------------------------------------- #
# A conditioned hop joins on its pairs and its condition
# --------------------------------------------------------------------------- #
@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", EMITTED)
async def test_equality_and_range_in_one_on(dialect: str) -> None:
    tree = await emitted(dialect, TIER_QUERY)
    join = join_of(tree, "tier_history")
    on = join.args["on"]
    assert tables_named(tree, "tier_history") == 1
    assert str(join.args.get("side") or "").upper() == "LEFT"
    assert not is_asof(join)
    assert compares(on, "customer_id", "customer_id", (exp.EQ,))
    assert compares(on, "order_date", "valid_from", (exp.GTE, exp.LTE))
    assert compares(on, "order_date", "valid_to", (exp.LT, exp.GT))


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", EMITTED)
async def test_a_carried_instant_reads_the_first_hops_source(dialect: str) -> None:
    tree = await emitted(dialect, {"dimensions": ["orders.plan_at_sale.plan.name"], "metrics": [REVENUE]})
    on = join_of(tree, "plans").args["on"]
    assert compares(on, "order_date", "valid_from", (exp.GTE, exp.LTE))
    assert compares(on, "order_date", "valid_to", (exp.LT, exp.GT))
    (instant,) = {c.table for c in on.find_all(exp.Column) if c.name == "order_date"}
    assert instant not in {j.alias_or_name for j in joins_of(tree, "plans")}


@pytest.mark.parametrize("dialect", ["duckdb", "sqlite"])
async def test_a_condition_with_no_pairs_joins_on_the_condition_alone(dialect: str) -> None:
    tree = await emitted(dialect, {"dimensions": ["emp.grade.grade"], "metrics": ["count(emp.*)"]})
    on = join_of(tree, "salgrade").args["on"]
    assert compares(on, "sal", "losal", (exp.GTE, exp.LTE))
    assert compares(on, "sal", "hisal", (exp.LTE, exp.GTE))
    assert not comparisons(on, (exp.EQ,))


# --------------------------------------------------------------------------- #
# An open end is compared with the type's greatest value
# --------------------------------------------------------------------------- #
@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", ["duckdb", "tsql"])
async def test_the_emitted_bound_has_no_or(dialect: str) -> None:
    on = join_of(await emitted(dialect, TIER_QUERY), "tier_history").args["on"]
    bound = coalesce_bound(on, end="valid_to")
    assert GREATEST_DATE[dialect] in bound.sql(dialect=sqlglot_name(dialect)).lower()
    assert compares(on, "order_date", "valid_to", (exp.LT, exp.GT))
    assert not list(on.find_all(exp.Or))


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", TIER1)
async def test_each_database_bounds_an_open_date_by_its_greatest_date(dialect: str) -> None:
    on = join_of(await emitted(dialect, TIER_QUERY), "tier_history").args["on"]
    assert GREATEST_DATE[dialect] in coalesce_bound(on, end="valid_to").sql(dialect=sqlglot_name(dialect)).lower()
    assert not list(on.find_all(exp.Or))


@pytest.mark.parametrize("dialect", ["athena", "databricks"])
async def test_tier2_databases_bound_an_open_date_with_no_or(dialect: str) -> None:
    on = join_of(await emitted(dialect, TIER_QUERY), "tier_history").args["on"]
    assert coalesce_bound(on, end="valid_to") is not None
    assert not list(on.find_all(exp.Or))


def _timestamp_datasets() -> list[SlayerDataset]:
    """``tier_history`` bounded by timestamps, ``orders`` testing ``ordered_at`` against them."""
    history = tier_history_dataset(relationships=[], fields=[
        DatasetField(name="customer_id", datatype=DataType.INTEGER), DatasetField(name="tier"),
        DatasetField(name="valid_from", datatype=DataType.DATETIME),
        DatasetField(name="valid_to", datatype=DataType.DATETIME)])
    orders = orders_dataset(relationships=[tier_at_sale(interval_test("ordered_at", via="tier_at_sale"))],
                            fields=[DatasetField(name="ordered_at", datatype=DataType.DATETIME)])
    return [orders, history]


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", TIER1)
async def test_each_database_bounds_an_open_timestamp_by_its_greatest_timestamp(dialect: str) -> None:
    on = join_of(await emitted(dialect, TIER_QUERY, _timestamp_datasets()), "tier_history").args["on"]
    text = coalesce_bound(on, end="valid_to").sql(dialect=sqlglot_name(dialect)).lower()
    assert GREATEST_TIMESTAMP[dialect] in text
    assert not list(on.find_all(exp.Or))


async def test_a_numeric_band_keeps_its_test() -> None:
    band = "sal >= g.losal and (g.hisal is null or sal <= g.hisal)"
    datasets = all_datasets(emp=emp_dataset([rel("salgrade", condition=band, name="g")]))
    on = join_of(await emitted("duckdb", {"dimensions": ["emp.g.grade"], "metrics": ["count(emp.*)"]}, datasets),
                 "salgrade").args["on"]
    assert list(on.find_all(exp.Or))
    assert not list(on.find_all(exp.Coalesce))


async def test_an_unguarded_upper_test_is_kept_as_written() -> None:
    unguarded = "order_date >= tier_at_sale.valid_from and order_date < tier_at_sale.valid_to"
    datasets = all_datasets(orders=orders_dataset([tier_at_sale(unguarded)]))
    on = join_of(await emitted("duckdb", TIER_QUERY, datasets), "tier_history").args["on"]
    assert compares(on, "order_date", "valid_to", (exp.LT, exp.GT))
    assert not list(on.find_all(exp.Coalesce))


#: A Postgres-only spelling of the interval test: a ``::date`` cast marks it.
_POSTGRES_ENTRY = ("order_date::date >= tier_at_sale.valid_from AND "
                   "(tier_at_sale.valid_to IS NULL OR order_date::date < tier_at_sale.valid_to)")


async def test_a_dialect_entry_is_not_rewritten() -> None:
    condition = ExpressionObject(sql=TIER_AT_SALE,
                                 nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression=_POSTGRES_ENTRY)])
    datasets = all_datasets(orders=orders_dataset([tier_at_sale(condition)]))
    pg_on = join_of(await emitted("postgres", TIER_QUERY, datasets), "tier_history").args["on"]
    assert list(pg_on.find_all(exp.Or))
    assert list(pg_on.find_all(exp.Cast))
    assert not list(pg_on.find_all(exp.Coalesce))
    duck_on = join_of(await emitted("duckdb", TIER_QUERY, datasets), "tier_history").args["on"]
    assert list(duck_on.find_all(exp.Coalesce))
    assert not list(duck_on.find_all(exp.Or))


# --------------------------------------------------------------------------- #
# A pure as-of hop uses the native as-of join
# --------------------------------------------------------------------------- #
@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", ["duckdb", "motherduck", "clickhouse"])
async def test_native_asof_on_duckdb_and_clickhouse(dialect: str) -> None:
    tree = await emitted(dialect, ASOF_QUERY)
    join = join_of(tree, "tier_changes")
    assert is_asof(join)
    assert str(join.args.get("side") or "").upper() == "LEFT"
    on = join.args["on"]
    assert compares(on, "customer_id", "customer_id", (exp.EQ,))
    assert compares(on, "order_date", "changed_at", (exp.GTE, exp.LTE))
    assert not leads(join)


async def test_native_asof_on_snowflake() -> None:
    tree = await emitted("snowflake", ASOF_QUERY)
    join = join_of(tree, "tier_changes")
    match = join.args.get("match_condition")
    assert str(join.args.get("method") or "").upper() == "ASOF"
    assert match is not None
    assert compares(match, "order_date", "changed_at", (exp.GTE, exp.LTE))
    assert compares(join.args["on"], "customer_id", "customer_id", (exp.EQ,))
    assert not leads(join)


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", [d for d in EMITTED if d not in NATIVE_ASOF])
async def test_every_other_database_joins_over_the_windowed_end(dialect: str) -> None:
    tree = await emitted(dialect, ASOF_QUERY)
    join = join_of(tree, "tier_changes")
    assert not is_asof(join)
    assert leads(join)


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", NATIVE_ASOF)
async def test_a_constant_instant_takes_the_generic_form(dialect: str) -> None:
    now = interval_test("current_date()", via="tier_asof", start="changed_at")
    datasets = all_datasets(orders=orders_dataset([tier_asof(now)]))
    join = join_of(await emitted(dialect, ASOF_QUERY, datasets), "tier_changes")
    assert not is_asof(join)
    assert leads(join)


EXTRA_CONJUNCT = f"{TIER_ASOF} and tier_asof.tier <> 'gold'"


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", NATIVE_ASOF)
async def test_an_extra_conjunct_takes_the_generic_form(dialect: str) -> None:
    datasets = all_datasets(orders=orders_dataset([tier_asof(EXTRA_CONJUNCT)]))
    join = join_of(await emitted(dialect, ASOF_QUERY, datasets), "tier_changes")
    assert not is_asof(join)
    assert leads(join)


async def test_an_extra_conjunct_filters_before_the_pick() -> None:
    datasets = all_datasets(orders=orders_dataset([tier_asof(EXTRA_CONJUNCT)]))
    async with seed_engine("duckdb", datasets) as eng:
        resp = await eng.execute(q({"dimensions": ["orders.id", "orders.tier_asof.tier"], "metrics": [REVENUE]}))
    assert rows(resp, "orders.id", "orders.tier_asof.tier") == sorted(
        [(1.0, "silver"), (2.0, None), (3.0, None), (4.0, None), (5.0, "bronze"), (6.0, None)], key=repr)


@pytest.mark.parametrize("dialect", ["duckdb", "snowflake"])
async def test_every_statement_parses_in_its_dialect(dialect: str) -> None:
    for body in (TIER_QUERY, ASOF_QUERY, {"dimensions": ["orders.plan_at_sale.plan.name"], "metrics": [REVENUE]}):
        assert isinstance(await emitted(dialect, body), exp.Query)


# --------------------------------------------------------------------------- #
# A test on date and sequence (seed: ``tests/_point_fixtures.py``)
# --------------------------------------------------------------------------- #
PERIOD_QUERY = {"population": "periods", "distinct_dimension_values": False,
                "dimensions": ["periods.last_day", "periods.level_at.tier"]}
NATIVE_POINT_ASOF = ("duckdb", "motherduck")


async def emitted_steps(dialect: str, condition: str = CUR, *, to: str = "levels",
                        datasets: Optional[list[SlayerDataset]] = None) -> exp.Expr:
    """The dry-run statement of the step query on ``dialect``, parsed in that dialect."""
    async with emission_engine(dialect, datasets if datasets is not None else point_datasets()) as eng:
        resp = await eng.execute(step_queries("k.cur.tier", condition=condition, to=to), dry_run=True)
    assert resp.sql is not None
    return sqlglot.parse_one(resp.sql, read=sqlglot_name(dialect))


@pytest.mark.usefixtures("clickhouse_profile")
@pytest.mark.parametrize("dialect", [d for d in EMITTED if d not in NATIVE_POINT_ASOF])
async def test_a_test_on_date_and_sequence_keeps_its_test(dialect: str) -> None:
    join = join_of(await emitted_steps(dialect), "levels")
    on = join.args["on"]
    assert not is_asof(join)
    assert leads(join)
    assert compares(on, "account", "account", (exp.EQ,))
    assert compares(on, "day", "changed_on", (exp.GT, exp.LT))
    assert compares(on, "seq", "seq", (exp.GTE, exp.LTE))
    assert list(on.find_all(exp.Or))
    assert not list(on.find_all(exp.Coalesce))
    assert _not_null_tests(on) == {"seq"}


def _not_null_tests(on: exp.Expr) -> set[str]:
    """The columns ``on`` tests for not being NULL."""
    tests = [n.this.unnest() for n in on.find_all(exp.Not)]  # ClickHouse writes ``NOT (x IS NULL)``
    return {name for t in tests if isinstance(t, exp.Is) and isinstance(t.expression, exp.Null)
            for name in column_names(t.this)}


@pytest.mark.parametrize("dialect", ["duckdb", "postgres"])
async def test_a_date_against_a_date_and_sequence_range_key_is_bounded_with_no_or(dialect: str) -> None:
    join = join_of(await emitted(dialect, PERIOD_QUERY, point_datasets()), "levels")
    on = join.args["on"]
    assert not is_asof(join)
    assert compares(on, "last_day", "changed_on", (exp.GTE, exp.LTE))
    assert GREATEST_DATE[dialect] in " ".join(c.sql(dialect=sqlglot_name(dialect)).lower()
                                              for c in on.find_all(exp.Coalesce))
    assert not list(on.find_all(exp.Or))


async def test_an_unguarded_test_on_date_and_sequence_is_kept_as_written() -> None:
    on = join_of(await emitted_steps("postgres", point_test("cur", guarded=False)), "levels").args["on"]
    assert list(on.find_all(exp.Or))
    assert not list(on.find_all(exp.Coalesce))
    assert all(isinstance(test.parent, exp.Not) for test in on.find_all(exp.Is))


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_an_unguarded_test_on_date_and_sequence_matches_no_open_row(backend: str) -> None:
    async with point_engine(backend) as eng:
        resp = await eng.execute(step_queries("k.cur.tier", condition=point_test("cur", guarded=False)))
    assert per_step(resp, "k.cur.tier") == {
        **STEP_TIERS, step("2026-03-05", 4): None, step("2026-03-01", 1, "B"): None}


@pytest.mark.parametrize("dialect", NATIVE_POINT_ASOF)
async def test_date_and_sequence_join_natively_on_duckdb(dialect: str) -> None:
    join = join_of(await emitted_steps(dialect), "levels")
    assert is_asof(join)
    assert str(join.args.get("side") or "").upper() == "LEFT"
    on = join.args["on"]
    assert compares(on, "account", "account", (exp.EQ,))
    assert compares(on, "day", "changed_on", (exp.GTE, exp.LTE))
    assert compares(on, "seq", "seq", (exp.GTE, exp.LTE))
    assert not leads(join)


@pytest.mark.parametrize("dialect", NATIVE_POINT_ASOF)
@pytest.mark.parametrize("condition", [
    f"{CUR} and cur.tier <> 'gold'", point_test("cur", day="date '2026-03-03'", seq="1")],
    ids=["an extra conjunct", "a constant instant"])
async def test_an_impure_point_hop_takes_the_generic_form(dialect: str, condition: str) -> None:
    join = join_of(await emitted_steps(dialect, condition), "levels")
    assert not is_asof(join)
    assert leads(join)


#: One key of ``levels`` whose first row, product ``A``, is ended by a row of product ``X``, and a step after both.
BEYOND_KEY_LEVELS = [("A", 1, "2026-03-01", 1, "A", "bronze"), ("A", 1, "2026-03-02", 1, "X", "silver")]
BEYOND_KEY_PAIRS = [*LEVEL_PAIRS, ("account", "product")]


@pytest.mark.parametrize("dialect", NATIVE_POINT_ASOF)
async def test_a_pair_beyond_the_key_takes_the_generic_form(dialect: str) -> None:
    async with emission_engine(dialect, point_datasets()) as eng:
        resp = await eng.execute(step_queries("k.cur.tier", pairs=BEYOND_KEY_PAIRS), dry_run=True)
    assert resp.sql is not None
    join = join_of(sqlglot.parse_one(resp.sql, read=sqlglot_name(dialect)), "levels")
    assert not is_asof(join)
    assert leads(join)


async def test_a_pair_beyond_the_key_joins_no_superseded_row() -> None:
    async with point_engine("duckdb", level_rows=BEYOND_KEY_LEVELS, step_rows=[("A", 1, "2026-03-03", 1)]) as eng:
        resp = await eng.execute(step_queries("k.cur.tier", pairs=BEYOND_KEY_PAIRS))
    assert per_step(resp, "k.cur.tier") == {step("2026-03-03", 1): None}


@pytest.mark.parametrize("dialect", NATIVE_POINT_ASOF)
async def test_a_nullable_later_start_field_takes_the_generic_form(dialect: str) -> None:
    datasets = point_datasets(levels=levels_dataset(seq_not_null=False))
    join = join_of(await emitted_steps(dialect, datasets=datasets), "levels")
    assert not is_asof(join)
    assert leads(join)


async def test_a_null_later_start_after_a_start_of_its_date_ends_that_row() -> None:
    datasets = point_datasets(levels=levels_dataset(seq_not_null=False))
    level_rows = [("A", 1, "2026-03-01", 1, "P", "bronze"), ("A", 1, "2026-03-01", None, "P", "no seq")]
    async with point_engine("duckdb", datasets, level_rows=level_rows,
                            step_rows=[("A", 1, "2026-03-01", 2)]) as eng:
        resp = await eng.execute(step_queries("k.cur.tier"))
    assert per_step(resp, "k.cur.tier") == {step("2026-03-01", 2): None}


@pytest.mark.parametrize("dialect", NATIVE_POINT_ASOF)
async def test_a_shorter_instant_takes_the_generic_form(dialect: str) -> None:
    join = join_of(await emitted(dialect, PERIOD_QUERY, point_datasets()), "levels")
    assert not is_asof(join)
    assert leads(join)


#: A key with no rows, a step before the first row, at a start, between two rows of one date, with a NULL ``day`` and
#: with a NULL ``seq`` (on a row's date, and between two dates); a row with a NULL ``date``.
PARITY_LEVEL_ROWS = [
    ("A", 1, "2026-03-01", 1, "P", "bronze"), ("A", 1, "2026-03-01", 5, "P", "silver"),
    ("A", 1, "2026-03-05", 1, "P", "gold"), ("C", 1, None, 1, "P", "no date"),
    ("D", 1, "2026-03-02", 1, "P", "later")]
PARITY_STEP_ROWS = [
    ("Z", 1, "2026-03-01", 1), ("A", 1, "2026-02-01", 9), ("A", 1, "2026-03-01", 5), ("A", 1, "2026-03-01", 3),
    ("A", 1, None, 1), ("A", 1, "2026-03-01", None), ("A", 1, "2026-03-03", None), ("C", 1, "2026-03-01", 1),
    ("D", 1, "2026-03-01", 7), ("D", 1, "2026-03-03", 1)]
PARITY_STEP_TIERS = {
    step("2026-03-01", 1, "Z"): None, step("2026-02-01", 9): None, step("2026-03-01", 5): "silver",
    step("2026-03-01", 3): "bronze", ("A", None, 1.0): None, step("2026-03-01", None): None,
    step("2026-03-03", None): None, step("2026-03-01", 1, "C"): None, step("2026-03-01", 7, "D"): None,
    step("2026-03-03", 1, "D"): "later"}


async def test_native_and_generic_forms_return_the_same_rows_on_date_and_sequence() -> None:
    datasets = point_datasets(levels_generic=generic_levels_dataset("levels_generic"))
    found = {}
    async with point_engine("duckdb", datasets, level_rows=PARITY_LEVEL_ROWS, step_rows=PARITY_STEP_ROWS) as eng:
        for form, to in (("native", "levels"), ("generic", "levels_generic")):
            resp = await eng.execute(step_queries("k.cur.tier", to=to))
            assert resp.sql is not None
            joins = sqlglot.parse_one(resp.sql, read="duckdb").find_all(exp.Join)
            found[form] = (per_step(resp, "k.cur.tier"), sum(1 for j in joins if is_asof(j)))
    assert found["native"][1] == 1, found
    assert found["generic"][1] == 0, found
    assert found["native"][0] == found["generic"][0] == PARITY_STEP_TIERS


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_the_live_point_checks_hold_in_process(backend: str) -> None:
    seeded = _in_process_tables()
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, seeded),
                                  datasets=suite_datasets(data_source=DS), cache=False) as (eng, _):
        await check_points(eng)


# --------------------------------------------------------------------------- #
# The live checks, in process (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › Parity)
# --------------------------------------------------------------------------- #
def _in_process_tables() -> list[TableSpec]:
    """The live suite's tables but ``edge_orders``, whose greatest-date rows are SQL, not values."""
    return [t.model_copy(update={"name": TABLE_PREFIX + t.name}) for t in suite_tables() if t.name != "edge_orders"]


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_the_live_checks_hold_in_process(backend: str) -> None:
    seeded = _in_process_tables()
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, seeded),
                                  datasets=suite_datasets(data_source=DS), cache=False) as (eng, _):
        await check_tiers(eng)


async def test_native_and_generic_forms_return_the_same_rows() -> None:
    seeded = _in_process_tables()
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_backend("duckdb", p, seeded),
                                  datasets=suite_datasets(data_source=DS), cache=False) as (eng, _):
        await check_parity(eng, read="duckdb")


# --------------------------------------------------------------------------- #
# The boundary instant, in process
# --------------------------------------------------------------------------- #
#: An order at the greatest date, one at a lesser date, both of customer 7 whose last version is open.
_BOUNDARY = {"duckdb": ("infinity", "5881580-07-10"), "sqlite": ("9999-12-31", "9999-12-30")}


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_the_boundary_instant_joins_no_version(backend: str) -> None:
    greatest, lesser = _BOUNDARY[backend]
    edge = TableSpec(name="orders", columns=ORDERS.columns,
                     rows=[(1, 7, 1, greatest, 10.0), (2, 7, 1, lesser, 1.0)])
    history = TableSpec(name="tier_history", columns=[("customer_id", "INT"), ("tier", "TEXT"),
                                                      ("valid_from", "DATE"), ("valid_to", "DATE")],
                        rows=[(7, "silver", "2023-01-01", "2025-01-01"), (7, "gold", "2025-01-01", None)])
    datasets = [orders_dataset([tier_at_sale()]), tier_history_dataset(relationships=[])]
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, [edge, history]),
                                  datasets=datasets, cache=False) as (eng, _):
        resp = await eng.execute(q(TIER_QUERY))
    assert by(resp, "orders.tier_at_sale.tier") == {None: 10.0, "gold": 1.0}



# --------------------------------------------------------------------------- #
# Limits are refused before the query runs (ClickHouse)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("version", [(24, 10), (24, 11, 5)])
async def test_an_old_clickhouse_server_refuses_a_conditioned_hop(monkeypatch: pytest.MonkeyPatch,
                                                                  version: tuple[int, ...]) -> None:
    patch_profile(monkeypatch, version=version)
    with pytest.raises(SlayerError) as raised:
        await emitted("clickhouse", TIER_QUERY)
    text = str(raised.value)
    assert "ClickHouse" in text
    assert "24.12" in text


@pytest.mark.parametrize("version", [CLICKHOUSE_FLOOR, (25, 8)])
async def test_clickhouse_at_the_floor_runs_a_conditioned_hop(monkeypatch: pytest.MonkeyPatch,
                                                              version: tuple[int, ...]) -> None:
    patch_profile(monkeypatch, version=version)
    assert joins_of(await emitted("clickhouse", TIER_QUERY), "tier_history")


async def test_clickhouse_of_unknown_version_refuses_a_conditioned_hop(monkeypatch: pytest.MonkeyPatch) -> None:
    patch_profile(monkeypatch, version=None)
    with pytest.raises(SlayerError, match="24.12"):
        await emitted("clickhouse", TIER_QUERY)


@pytest.mark.parametrize("version", [(24, 10), CLICKHOUSE_FLOOR, (25, 8)])
async def test_clickhouse_refuses_a_hop_with_no_pairs_at_every_version(monkeypatch: pytest.MonkeyPatch,
                                                                       version: tuple[int, ...]) -> None:
    patch_profile(monkeypatch, version=version)
    with pytest.raises(SlayerError) as raised:
        await emitted("clickhouse", {"dimensions": ["emp.grade.grade"], "metrics": ["count(emp.*)"]})
    text = str(raised.value)
    assert "ClickHouse" in text
    assert "grade" in text


async def test_clickhouse_refuses_an_asof_hop_with_no_pairs(monkeypatch: pytest.MonkeyPatch) -> None:
    patch_profile(monkeypatch, version=(25, 8))
    changes = tier_changes_dataset(end="lead(changed_at) over (order by changed_at)",
                                   range_keys=[range_key([], start="changed_at")])
    datasets = all_datasets(orders=orders_dataset([rel("tier_changes", condition=TIER_ASOF, name="tier_asof")]),
                            tier_changes=changes)
    with pytest.raises(SlayerError, match="ClickHouse"):
        await emitted("clickhouse", ASOF_QUERY, datasets)


# --------------------------------------------------------------------------- #
# ClickHouse lag / lead read NULL past a partition's edge
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("function", ["lead", "lag"])
async def test_clickhouse_offsets_read_null_past_the_edge(function: str) -> None:
    changes = dataset("tier_changes", [
        DatasetField(name="customer_id", datatype=DataType.INTEGER),
        DatasetField(name="changed_at", datatype=DataType.DATE),
        DatasetField(name="neighbour", datatype=DataType.DATE,
                     expression=f"{function}(changed_at) over (partition by customer_id order by changed_at)")])
    async with emission_engine("clickhouse", [changes]) as eng:
        resp = await eng.execute(q({"population": "tier_changes",
                                    "dimensions": ["tier_changes.customer_id", "tier_changes.neighbour"]}),
                                 dry_run=True)
    sql = " ".join((resp.sql or "").split())
    assert f"{function}InFrame(toNullable(" in sql, sql


@pytest.mark.parametrize("function", ["lead", "lag"])
async def test_clickhouse_offsets_over_a_list_stay_non_nullable(function: str) -> None:
    """``toNullable`` cannot hold an array: a list's offset reads ``[]`` past the edge."""
    contractors = dataset("contractors", [
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="skills", datatype=DataType.ARRAY, element_type=DataType.STRING),
        DatasetField(name="neighbour", datatype=DataType.ARRAY, element_type=DataType.STRING,
                     expression=f"{function}(skills) over (order by id)")])
    async with emission_engine("clickhouse", [contractors]) as eng:
        resp = await eng.execute(q({"population": "contractors",
                                    "dimensions": ["contractors.id", "contractors.neighbour"]}), dry_run=True)
    sql = " ".join((resp.sql or "").split())
    assert f"{function}InFrame(" in sql, sql
    assert "toNullable" not in sql, sql


# --------------------------------------------------------------------------- #
# Spark's greatest timestamps read the same in every session time zone
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", ["spark", "databricks"])
@pytest.mark.parametrize(("datatype", "cast"), [
    pytest.param(DataType.DATETIME, "CAST('+294247-01-10 04:00:54.775807' AS TIMESTAMP_NTZ)", id="naive"),
    pytest.param(DataType.DATETIME_TZ, "CAST('+294247-01-10 04:00:54.775807Z' AS TIMESTAMP)", id="zoned"),
])
async def test_spark_greatest_timestamps_name_their_zone(dialect: str, datatype: DataType, cast: str) -> None:
    history = tier_history_dataset(relationships=[], fields=[
        DatasetField(name="customer_id", datatype=DataType.INTEGER), DatasetField(name="tier"),
        DatasetField(name="valid_from", datatype=datatype), DatasetField(name="valid_to", datatype=datatype)])
    orders = orders_dataset(relationships=[tier_at_sale(interval_test("ordered_at", via="tier_at_sale"))],
                            fields=[DatasetField(name="ordered_at", datatype=datatype)])
    on = join_of(await emitted(dialect, TIER_QUERY, [orders, history]), "tier_history").args["on"]
    assert cast in coalesce_bound(on, end="valid_to").sql(dialect=sqlglot_name(dialect)), on.sql(dialect="spark")


# --------------------------------------------------------------------------- #
# Native and generic forms return the same rows (spec: sql/conditioned-joins › Parity)
# --------------------------------------------------------------------------- #
#: Customer 7's open gold and customer 8's open bronze match nothing under an unguarded upper test.
UNGUARDED_ROWS = [(1.0, "silver"), (2.0, None), (3.0, None), (4.0, None), (5.0, None), (6.0, None)]


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_an_unguarded_as_of_test_keeps_its_upper_test(backend: str) -> None:
    unguarded = "order_date >= tier_asof.changed_at and order_date < tier_asof.valid_to"
    datasets = all_datasets(orders=orders_dataset([tier_asof(unguarded)]))
    async with seed_engine(backend, datasets) as eng:
        resp = await eng.execute(q({"dimensions": ["orders.id", "orders.tier_asof.tier"], "metrics": [REVENUE]}))
    assert rows(resp, "orders.id", "orders.tier_asof.tier") == UNGUARDED_ROWS


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_a_computed_end_is_bounded_whole(backend: str) -> None:
    """``end2`` closes every open range on 2024-06-15: gold's range is empty, bronze's ends before order 5."""
    end2 = DatasetField(name="end2", datatype=DataType.DATE, expression="coalesce(valid_to, cast('2024-06-15' as date))")
    history = tier_history_dataset(range_keys=[range_key(["customer_id"], end="end2")], fields=[
        DatasetField(name="customer_id", datatype=DataType.INTEGER), DatasetField(name="tier"),
        DatasetField(name="valid_from", datatype=DataType.DATE), DatasetField(name="valid_to", datatype=DataType.DATE),
        end2])
    orders = orders_dataset([tier_at_sale(interval_test("order_date", via="tier_at_sale", end="end2"))])
    async with seed_engine(backend, all_datasets(orders=orders, tier_history=history)) as eng:
        resp = await eng.execute(q({"dimensions": ["orders.id", "orders.tier_at_sale.tier"], "metrics": [REVENUE]}))
    assert rows(resp, "orders.id", "orders.tier_at_sale.tier") == UNGUARDED_ROWS


@pytest.mark.parametrize("dimension", ["orders.tier_asof.tier", "orders.tier_at_sale.tier"])
async def test_an_instant_at_the_greatest_date_matches_no_open_range(dimension: str) -> None:
    """The native as-of join and the generic join agree: no version, and the order is kept."""
    at_infinity = ORDERS.model_copy(update={"rows": [*ORDERS.rows, (7, 7, 1, "infinity", 1.0)]})
    seeded = [at_infinity if t.name == "orders" else t for t in tables()]
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_backend("duckdb", p, seeded),
                                  datasets=all_datasets(), cache=False) as (eng, _):
        resp = await eng.execute(q({"dimensions": ["orders.id", dimension], "metrics": [REVENUE]}))
    assert (7.0, None) in rows(resp, "orders.id", dimension)
    assert ("ASOF" in (resp.sql or "")) is (dimension == "orders.tier_asof.tier")


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
async def test_a_dataset_filter_through_a_condition_reading_the_row(backend: str) -> None:
    """``later_returns`` reads ``orders.order_date``: the filter's correlated join reads it from its spine."""
    datasets = all_datasets(orders=orders_dataset(filters=["later_returns.reason = 'damaged'"]))
    async with seed_engine(backend, datasets) as eng:
        resp = await eng.execute(q({"dimensions": ["orders.id"], "metrics": [REVENUE]}))
    assert rows(resp, "orders.id", "revenue") == [(1.0, 100.0), (4.0, 40.0), (5.0, 50.0)]


async def test_both_render_entries_read_no_omitted_as_of_end(monkeypatch: pytest.MonkeyPatch) -> None:
    """Projecting an as-of key's windowed end needs it materialised: neither entry joins natively."""
    seen: list[tuple[Any, Any]] = []

    def spy(planned: Any, *, bundle: Any, **kw: Any) -> Any:
        seen.append((planned, bundle))
        return build_planned_statement(planned, bundle=bundle, **kw)

    monkeypatch.setattr(query_engine_module, "build_planned_statement", spy)
    async with emission_engine("duckdb") as eng:
        resp = await eng.execute(q({"dimensions": ["orders.id", "orders.tier_asof.valid_to"]}), dry_run=True)
    planned, bundle = seen[-1]
    assert "ASOF" not in (resp.sql or "")
    assert "ASOF" not in generate_from_planned(planned[-1], bundle=planned[-1].stage_bundle, dialect="duckdb")
