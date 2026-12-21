"""MariaDB's semi-join spine carries no outer column; each first-level hop correlates in its ``ON`` (spec:
sql/statement-assembly › A filter that holds on a null-extended related row)."""

from __future__ import annotations

from collections.abc import Callable
from contextvars import ContextVar
from typing import Any, Optional

import pytest
import sqlglot
from pydantic import BaseModel, ConfigDict
from pytest_postgresql import factories
from sqlglot import exp

from slayer.core.models import SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.sql.dialects import SQLGLOT_NAMES, dialect_for_ds_type, get_dialect
from slayer.sql.dialects.base import ServerProfile, SqlDialect
from slayer.sql.dialects.mysql import MariadbDialect, MysqlDialect
from slayer.sql.generator import SQLGenerator

from tests._dev1737_fixtures import seed_backend
from tests._dev1840_fixtures import dev1840_datasets
from tests._dev1900_fixtures import _seed_sqlite as seed_dev1900
from tests._dev1935_fixtures import (
    GOLD_OR_OK,
    GOLD_OR_OK_SPEND,
    NEW_OR_EVENT,
    NEW_OR_EVENT_SPEND,
    NO_ORDERS,
    NO_ORDERS_SPEND,
    dev1900_datasets,
)
from tests._dev2120_fixtures import contractors_dataset, contractors_statements
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, metric
from tests._dev2212_fixtures import q, rows, seed_datasets, seed_tables, table
from tests._engine_helpers import _engine_generate, seeded_exec_engine
from tests._ossie_gate import TIER1_DIALECTS
from tests._pg_helpers import client_datasource, pg_query_engine
from tests.test_dev2243_relationship_shapes import _K_TABLES, _k_customers, _k_orders
from tests.test_dev2537_semi_join_attachments import ABOVE_REGION_AVG, REGION

postgresql_proc = factories.postgresql_proc(port=None)
postgresql = factories.postgresql("postgresql_proc")

CAPABILITY = "spine_carries_outer_keys"
SPINE = "__slayer_spine"
SPEND = {"metric": "sum(customers.spend)", "alias": "sp"}
#: gold {c1,c3,c6,c7} = 245, plus c2 (an order at the NYC store) = 395.
GOLD_OR_NYC = "customers.tier = 'gold' or orders.stores.city = 'NYC'"
GOLD_OR_NYC_SPEND = 395.0
#: gold = 245, plus North's non-gold c2 (North has events of 50) = 395.
GOLD_OR_EVENT = "customers.tier = 'gold' or regions.region_events.value >= 50"
GOLD_OR_EVENT_SPEND = 395.0
#: SF (B,1) 200 + the stores with a 'new' order, (A,1) 500 and (A,2) 300 = 1000.
SF_OR_NEW_RENT = 1000.0
#: Bob 200 + the customers with a 'new' order, Ann 100 and Cid 300 = 600.
BOB_OR_NEW_CREDIT = 600.0
#: Customers with an 'ok' order: c1+c2+c3+c5+c6 = 420.
OK_ORDER_SPEND = 420.0


class Shape(BaseModel):
    """A spine-shaped semi-join: its query, data, outer alias and the joins whose ``ON`` reads the outer row."""

    model_config = ConfigDict(frozen=True)

    query: dict[str, Any]
    datasets: Callable[[], list[SlayerDataset]]
    outer: str
    first_level: tuple[str, ...]
    seed: Optional[Callable[[str], None]] = None
    keys: tuple[str, ...] = ()
    oracle: Optional[list[tuple]] = None


def _spend(predicate: str) -> dict[str, Any]:
    return {"population": "customers", "metrics": [SPEND], "filters": [predicate]}


def _filtered_customers() -> list[SlayerDataset]:
    """The dev1900 graph with a customers dataset filter crossing the fanning orders hop."""
    datasets = dev1900_datasets()
    next(d for d in datasets if d.name == "customers").filters = ["orders.status = 'ok'"]
    return datasets


def _seed_2212(db_path: str) -> None:
    seed_backend(backend="sqlite", db_path=db_path, tables=seed_tables())


def _seed_keys(db_path: str) -> None:
    seed_backend(backend="sqlite", db_path=db_path, tables=_K_TABLES)


def _dev1900(predicate: str, *, first_level: tuple[str, ...], oracle: float) -> Shape:
    return Shape(query=_spend(predicate), datasets=dev1900_datasets, outer="customers", first_level=first_level,
                 seed=seed_dev1900, keys=("sp",), oracle=rows((oracle,)))


SHAPES: dict[str, Shape] = {
    "first-level": _dev1900(GOLD_OR_OK, first_level=("orders",), oracle=GOLD_OR_OK_SPEND),
    "absence": _dev1900(NO_ORDERS, first_level=("orders",), oracle=NO_ORDERS_SPEND),
    "nested": _dev1900(GOLD_OR_NYC, first_level=("orders",), oracle=GOLD_OR_NYC_SPEND),
    "nested-region-events": _dev1900(GOLD_OR_EVENT, first_level=("regions",), oracle=GOLD_OR_EVENT_SPEND),
    "two-hops-two-outer-keys": _dev1900(NEW_OR_EVENT, first_level=("orders", "regions"), oracle=NEW_OR_EVENT_SPEND),
    "composite-key": Shape(
        query={"population": "stores", "metrics": [{"metric": "sum(stores.rent)", "alias": "r"}],
               "filters": ["stores.city = 'SF' or orders.status = 'new'"]},
        datasets=dev1900_datasets, outer="stores", first_level=("orders",), seed=seed_dev1900, keys=("r",),
        oracle=rows((SF_OR_NEW_RENT,))),
    "computed-key": Shape(
        query={"population": "customers", "metrics": [{"metric": "sum(customers.credit)", "alias": "cr"}],
               "filters": ["customers.name = 'Bob' or orders.status = 'new'"]},
        datasets=lambda: [_k_customers(computed_pk=True), _k_orders()], outer="customers", first_level=("orders",),
        seed=_seed_keys, keys=("cr",), oracle=rows((BOB_OR_NEW_CREDIT,))),
    "attached-value": Shape(
        query={"dimensions": [REGION], "metrics": ["returns.total_returns"], "filters": [ABOVE_REGION_AVG]},
        # The attachment's ON reads the outer row itself; the restricting hop may be the FROM or a join.
        datasets=seed_datasets, outer="customers", first_level=("_sj_attached",),
        seed=_seed_2212, keys=(REGION, "returns.total_returns"), oracle=rows(("EAST", 25))),
    "dataset-filter": Shape(
        query={"population": "customers", "metrics": [SPEND]}, datasets=_filtered_customers, outer="customers",
        first_level=("orders",), seed=seed_dev1900, keys=("sp",), oracle=rows((OK_ORDER_SPEND,))),
}
#: List hops run only where lists exist (refused on MySQL / MariaDB at plan time): Postgres.
LIST_SHAPES: dict[str, Shape] = {
    "list-under-first-level": Shape(
        query={"population": "contractors", "metrics": [metric("count(contractors.*)", "n")],
               "filters": ["contractors.name = 'Bob' or assignments.id = 3 or contractors.skills.value = 'go'"]},
        datasets=lambda: [contractors_dataset(data_source="pg"), assignments_dataset(data_source="pg")],
        outer="contractors", first_level=("assignments",), keys=("n",)),
    "list-under-a-to-one-hop": Shape(
        query={"population": "assignments", "metrics": [metric("count(assignments.*)", "n")],
               "filters": ["assignments.id = 6 or contractors.skills.value = 'sql' or contractors.name = 'Eve'"]},
        datasets=lambda: [assignments_dataset(data_source="pg"), contractors_dataset(data_source="pg")],
        outer="assignments", first_level=("contractors",), keys=("n",)),
}
MEMBERSHIP_SHAPES = ("first-level", "absence")
DEFAULT_DIALECTS = tuple(d for d in TIER1_DIALECTS if d != "mariadb")

_IN_SEMI_JOIN: ContextVar[bool] = ContextVar("_IN_SEMI_JOIN", default=False)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _read(dialect: str) -> str:
    return dialect if dialect in SQLGLOT_NAMES else dialect_for_ds_type(dialect).sqlglot_name


async def _emit(shape: Shape, *, dialect: str) -> exp.Expr:
    first, *rest = shape.datasets()
    sql = await _engine_generate(query=q(**shape.query), dataset=first, extra_datasets=rest, dialect=dialect,
                                 validate=False)
    return sqlglot.parse_one(sql, read=_read(dialect))


def _spine_exists(tree: exp.Expr) -> list[tuple[exp.Select, exp.Subquery]]:
    """Every ``EXISTS`` whose ``FROM`` is a derived table its hops join onto, with that table."""
    found = []
    for node in tree.find_all(exp.Exists):
        select = node.this
        source = select.args.get("from_") if isinstance(select, exp.Select) else None
        if source is not None and isinstance(source.this, exp.Subquery) and select.args.get("joins"):
            found.append((select, source.this))
    return found


def _outer_reads(derived: exp.Subquery) -> list[str]:
    """Columns ``derived`` reads from a relation it does not define."""
    body = derived.this
    defined = {t.alias_or_name for t in body.find_all(exp.Table)} | {a.name for a in body.find_all(exp.TableAlias)}
    return [c.sql() for c in body.find_all(exp.Column) if c.table and c.table not in defined]


def _joins(select: exp.Select) -> dict[str, exp.Join]:
    return {j.this.alias_or_name: j for j in select.args.get("joins") or []}


def _assert_constant_spine(tree: exp.Expr, *, shape: Shape) -> None:
    """No semi-join's derived ``FROM`` reads an outer column or is read; ``shape``'s joins read the outer row."""
    semi_joins = [s for s in (e.this for e in tree.find_all(exp.Exists)) if isinstance(s, exp.Select)
                  and s.args.get("joins")]
    found = [s for s in semi_joins if set(shape.first_level) <= set(_joins(s))]
    assert found, tree.sql()
    for select in semi_joins:
        source = select.args["from_"].this
        if not isinstance(source, exp.Subquery):
            continue
        assert not _outer_reads(source), f"outer columns {_outer_reads(source)} inside the spine:\n{select.sql()}"
        if source.alias.startswith(SPINE):
            assert not [c.sql() for c in select.find_all(exp.Column) if c.table == source.alias], select.sql()
    for select in found:
        for alias in shape.first_level:
            on = _joins(select)[alias].args["on"]
            assert any(c.table == shape.outer for c in on.find_all(exp.Column)), on.sql()


def _membership_on(monkeypatch: pytest.MonkeyPatch, ds_type: str) -> None:
    """``ds_type``'s dialect wants a membership, and every semi-join hop reads a joined relation."""
    monkeypatch.setitem(dialect_for_ds_type(ds_type).__dict__, "joined_membership", True)
    plain = SlayerDataset.joined_aliases.fget
    assert plain is not None
    monkeypatch.setattr(SlayerDataset, "joined_aliases",
                        property(lambda self: ("_j",) if _IN_SEMI_JOIN.get() else plain(self)))
    build = SQLGenerator._semi_join_exists

    def scoped(self: SQLGenerator, **kw: Any) -> exp.Expr:
        token = _IN_SEMI_JOIN.set(True)
        try:
            return build(self, **kw)
        finally:
            _IN_SEMI_JOIN.reset(token)

    monkeypatch.setattr(SQLGenerator, "_semi_join_exists", scoped)


async def _correlating(_self: Any) -> ServerProfile:
    return ServerProfile(version=(25, 8), readonly=0, correlated_subqueries=True)


async def _both_shapes(engine: SlayerQueryEngine, *, shape: Shape, ds_type: str,
                       monkeypatch: pytest.MonkeyPatch) -> tuple[SlayerResponse, SlayerResponse]:
    """``shape`` run with the capability at its default, then off on ``ds_type``'s dialect."""
    default = await engine.execute(q(**shape.query))
    monkeypatch.setattr(type(dialect_for_ds_type(ds_type)), CAPABILITY, False)
    engine.clear_cache()
    constant = await engine.execute(q(**shape.query))
    assert constant.sql is not None
    _assert_constant_spine(sqlglot.parse_one(constant.sql, read=ds_type), shape=shape)
    return default, constant


# --------------------------------------------------------------------------- #
# The capability
# --------------------------------------------------------------------------- #
def test_the_capability_is_on_by_default_and_off_on_mariadb() -> None:
    assert getattr(SqlDialect, CAPABILITY) is True
    assert getattr(MysqlDialect, CAPABILITY) is True
    assert getattr(MariadbDialect, CAPABILITY) is False
    assert getattr(dialect_for_ds_type("mariadb"), CAPABILITY) is False


# --------------------------------------------------------------------------- #
# MariaDB emission
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(SHAPES))
async def test_mariadb_spine_reads_no_outer_column(name: str) -> None:
    shape = SHAPES[name]
    _assert_constant_spine(await _emit(shape, dialect="mariadb"), shape=shape)


@pytest.mark.parametrize("name", MEMBERSHIP_SHAPES)
async def test_mariadb_spine_under_the_membership_lowering(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _membership_on(monkeypatch, "mariadb")
    flat = await _emit(SHAPES["first-level"].model_copy(update={"query": _spend("orders.status = 'ok'")}),
                       dialect="mariadb")
    assert not list(flat.find_all(exp.Exists)), flat.sql()
    assert list(flat.find_all(exp.In)), flat.sql()
    _assert_constant_spine(await _emit(SHAPES[name], dialect="mariadb"), shape=SHAPES[name])


# --------------------------------------------------------------------------- #
# Executed: the constant spine returns the default spine's rows
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(SHAPES))
async def test_sqlite_constant_spine_returns_the_same_rows(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    shape = SHAPES[name]
    assert shape.seed is not None
    async with seeded_exec_engine(dialect="sqlite", seed=shape.seed, datasets=shape.datasets()) as (engine, _):
        default, constant = await _both_shapes(engine, shape=shape, ds_type="sqlite", monkeypatch=monkeypatch)
    assert table(constant, *shape.keys) == table(default, *shape.keys) == shape.oracle


@pytest.mark.parametrize("name", MEMBERSHIP_SHAPES)
async def test_sqlite_constant_spine_under_the_membership_lowering(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    shape = SHAPES[name]
    assert shape.seed is not None
    _membership_on(monkeypatch, "sqlite")
    async with seeded_exec_engine(dialect="sqlite", seed=shape.seed, datasets=shape.datasets()) as (engine, _):
        default, constant = await _both_shapes(engine, shape=shape, ds_type="sqlite", monkeypatch=monkeypatch)
    assert table(constant, *shape.keys) == table(default, *shape.keys) == shape.oracle


@pytest.fixture
def pg_ds(postgresql: Any) -> Any:
    cur = postgresql.cursor()
    for statement in [*contractors_statements(dialect="postgres"), *assignments_statements(dialect="postgres")]:
        cur.execute(statement)
    postgresql.commit()
    return client_datasource(postgresql.info)


@pytest.mark.parametrize("name", sorted(LIST_SHAPES))
async def test_postgres_constant_spine_over_a_list_hop_returns_the_same_rows(
    name: str, pg_ds: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    shape = LIST_SHAPES[name]
    async with pg_query_engine(pg_ds, base_dir=str(tmp_path), datasets=shape.datasets()) as engine:
        default, constant = await _both_shapes(engine, shape=shape, ds_type="postgres", monkeypatch=monkeypatch)
    assert default.data
    assert table(constant, *shape.keys) == table(default, *shape.keys)


# --------------------------------------------------------------------------- #
# Every other dialect keeps the default spine
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", DEFAULT_DIALECTS)
async def test_every_other_dialect_projects_the_outer_keys(dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SlayerSQLClient, "server_profile", _correlating)
    # dev1840's graph carries no per-dialect field, so every dialect can emit it.
    shape = SHAPES["first-level"].model_copy(update={"datasets": dev1840_datasets})
    spines = _spine_exists(await _emit(shape, dialect=dialect))
    assert spines
    for select, spine in spines:
        assert [c for c in spine.this.find_all(exp.Column) if c.table == "customers"], spine.sql()
        on = _joins(select)["orders"].args["on"]
        assert any(c.table == spine.alias for c in on.find_all(exp.Column)), on.sql()
    assert getattr(type(get_dialect(_read(dialect))), CAPABILITY) is True
