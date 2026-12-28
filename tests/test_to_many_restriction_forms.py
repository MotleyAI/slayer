"""Every form of a to-many restriction returns the same rows on SQLite and DuckDB (spec: sql/statement-assembly › A
restriction across a to-many relationship runs on every database: › NULL keys, equal keys and repeated rows, › Every
form returns the same rows)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager
from typing import Any, cast

import duckdb
import pytest
from pydantic import BaseModel, ConfigDict

from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.sql.dialects import dialect_for_ds_type
from tests._dev1737_fixtures import seed_backend
from tests._dev1900_fixtures import _seed_duckdb as seed_dev1900_duckdb
from tests._dev1900_fixtures import _seed_sqlite as seed_dev1900_sqlite
from tests._dev1900_fixtures import dev1900_datasets
from tests._dev1935_fixtures import (
    GOLD_OR_OK,
    MATERIALISED_OR,
    NEW_OR_EVENT,
    NO_ORDERS,
    REDUCED_PUSH_OR,
    disconnected_dataset_datasets,
    unproven_plans_datasets,
)
from tests._dev2137_fixtures import all_datasets as list_datasets
from tests._dev2137_fixtures import list_engine
from tests._dev2210_fixtures import filtered_engine
from tests._dev2212_fixtures import q, seed_engine, table
from tests._dev2457_fixtures import raw, window_engine
from tests._engine_helpers import seeded_exec_engine
from tests._to_many_restrictions import SCENARIOS, local_engine, outer_reads, run_scenario
from tests.test_dev2243_relationship_shapes import _K_TABLES, _k_customers, _k_orders
from tests.test_dev2537_semi_join_attachments import ABOVE_REGION_AVG, REGION

#: The dialect fact naming where a correlated subquery may read the outer row, and its values.
FACT = "correlated_reads"
NOWHERE, WHERE, JOIN_ON, DERIVED_TABLE = "nowhere", "where", "join_on", "derived_table"
#: The forms each in-process engine runs (DuckDB rejects an outer read in a join's ``ON``).
FORMS = {"sqlite": (NOWHERE, WHERE, JOIN_ON, DERIVED_TABLE), "duckdb": (NOWHERE, WHERE, DERIVED_TABLE)}
CASES = [(backend, form) for backend, forms in FORMS.items() for form in forms]
SPEND = {"metric": "sum(customers.spend)", "alias": "sp"}
SIGNUP_MONTH = [{"dimension": "customers.signup_at", "granularity": "month"}]


def force(monkeypatch: pytest.MonkeyPatch, *, backend: str, form: str) -> None:
    monkeypatch.setitem(dialect_for_ds_type(backend).__dict__, FACT, form)


def assert_form(sql: str | None, *, backend: str, form: str, native: str | None, outer: tuple[str, ...] = ()) -> None:
    """``sql`` is ``form``'s statement: where it reads the rows of ``outer`` (every table when empty)."""
    assert sql is not None
    if form == DERIVED_TABLE:
        assert sql == native
        return
    places = {place for place, table in outer_reads(sql, read=backend) if not outer or table in outer}
    allowed = {NOWHERE: set(), WHERE: {"where"}, JOIN_ON: {"where", "on"}}[form]
    assert places <= allowed, f"{form}: outer reads in {places - allowed}\n{sql}"


# --------------------------------------------------------------------------- #
# The shared scenarios under every form
# --------------------------------------------------------------------------- #
def test_the_in_process_dialects_read_the_outer_row_in_a_derived_table() -> None:
    assert getattr(dialect_for_ds_type("sqlite"), FACT) == DERIVED_TABLE
    assert getattr(dialect_for_ds_type("duckdb"), FACT) == DERIVED_TABLE


@pytest.mark.parametrize("name", sorted(SCENARIOS))
@pytest.mark.parametrize(("backend", "form"), CASES)
async def test_a_shared_scenario_under_each_form(
    backend: str, form: str, name: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with local_engine(backend) as engine:
        native = (await run_scenario(engine, name)).sql
        force(monkeypatch, backend=backend, form=form)
        engine.clear_cache()
        forced = await run_scenario(engine, name)
    assert_form(forced.sql, backend=backend, form=form, native=native)


# --------------------------------------------------------------------------- #
# Every kind of restriction, and every body a semi-join restricts
# --------------------------------------------------------------------------- #
class Kind(BaseModel):
    """A restriction: its query, the keys its rows are compared on, the engine it runs on and the restricted alias."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    query: dict[str, Any]
    keys: tuple[str, ...]
    engine: Callable[[str], AbstractAsyncContextManager[SlayerQueryEngine]]
    outer: tuple[str, ...]
    backends: tuple[str, ...] = ("sqlite", "duckdb")
    #: Whether the restriction keeps any row.
    rows: bool = True


_DEV1900_SEEDS = {"sqlite": seed_dev1900_sqlite, "duckdb": seed_dev1900_duckdb}


def _dev1900(datasets: Callable[[], list[SlayerDataset]] = dev1900_datasets):
    @contextlib.asynccontextmanager
    async def engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
        async with seeded_exec_engine(dialect=backend, seed=_DEV1900_SEEDS[backend], datasets=datasets()) as (e, _):
            yield e
    return engine


def _seed_duplicate_plan(db_path: str) -> None:
    """dev1900's DuckDB rows, plan ``p1`` held twice (``basic`` and ``pro``)."""
    seed_dev1900_duckdb(db_path)
    con = duckdb.connect(db_path)
    try:
        con.execute("INSERT INTO plans VALUES ('p1', 'pro', 1.0)")
    finally:
        con.close()


_SIBLING_ORDER = ("INSERT INTO orders (id, customer_id, status, channel, amount, ordered_at, store_co, store_no) "
                  "VALUES (20, 3, 'new', 'web', 1.0, '2024-03-06', 'B', 1)")


def _seed_with_sibling(backend: str) -> Callable[[str], None]:
    """dev1900's rows plus a non-``ok`` order of customer 3 (South, no region event reaching 50)."""
    def seed(db_path: str) -> None:
        _DEV1900_SEEDS[backend](db_path)
        if backend != "duckdb":
            with transaction(db_path) as con:
                con.execute(_SIBLING_ORDER)
            return
        con = duckdb.connect(db_path)
        try:
            con.execute(_SIBLING_ORDER)
        finally:
            con.close()
    return seed


@contextlib.asynccontextmanager
async def _sibling_order(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=_seed_with_sibling(backend),
                                  datasets=dev1900_datasets()) as (e, _):
        yield e


@contextlib.asynccontextmanager
async def _duplicate_plan(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=_seed_duplicate_plan,
                                  datasets=unproven_plans_datasets()) as (e, _):
        yield e


def _keys_engine():
    @contextlib.asynccontextmanager
    async def engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
        async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, _K_TABLES),
                                      datasets=[_k_customers(computed_pk=True), _k_orders()]) as (e, _):
            yield e
    return engine


def _filtered_customers() -> list[SlayerDataset]:
    datasets = dev1900_datasets()
    next(d for d in datasets if d.name == "customers").filters = ["orders.status = 'ok'"]
    return datasets


@contextlib.asynccontextmanager
async def _dev2210(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with filtered_engine(backend, cast(pytest.FixtureRequest, None)) as e:
        yield e


@contextlib.asynccontextmanager
async def _lists(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with list_engine(backend=backend, datasets=list_datasets()) as e:
        yield e


def _spend(predicate: str, **extra: Any) -> dict[str, Any]:
    return {"population": "customers", "metrics": [SPEND], "filters": [predicate], **extra}


def _count(population: str, predicate: str) -> dict[str, Any]:
    return {"population": population, "metrics": [{"metric": f"count({population}.*)", "alias": "n"}],
            "filters": [predicate]}


KINDS: dict[str, Kind] = {
    # Restriction kinds.
    "dataset-filter-association": Kind(query={"population": "customers", "metrics": [SPEND]}, keys=("sp",),
                                       engine=_dev1900(_filtered_customers), outer=("customers",)),
    "dataset-filter-across-one-hop": Kind(query={"population": "ups_orders", "dimensions": ["ups_orders.id"]},
                                          keys=("ups_orders.id",), engine=_dev2210, outer=("ups_orders",)),
    "dataset-filter-or-local": Kind(query={"population": "ups_or_big_orders", "dimensions": ["ups_or_big_orders.id"]},
                                    keys=("ups_or_big_orders.id",), engine=_dev2210, outer=("ups_or_big_orders",)),
    "dataset-filter-split-entries": Kind(
        query={"population": "split_entry_orders", "dimensions": ["split_entry_orders.id"]},
        keys=("split_entry_orders.id",), engine=_dev2210, outer=("split_entry_orders",), rows=False),
    "null-rejecting": Kind(query=_spend("orders.status = 'ok'"), keys=("sp",), engine=_dev1900(), outer=("customers",)),
    "null-extended": Kind(query=_spend(GOLD_OR_OK), keys=("sp",), engine=_dev1900(), outer=("customers",)),
    "absence": Kind(query=_spend(NO_ORDERS), keys=("sp",), engine=_dev1900(), outer=("customers",)),
    "two-hops": Kind(query=_spend("customers.tier = 'gold' or orders.stores.city = 'NYC'"), keys=("sp",),
                     engine=_dev1900(), outer=("customers",)),
    "to-one-then-to-many": Kind(query=_spend("customers.tier = 'gold' or regions.region_events.value >= 50"),
                                keys=("sp",), engine=_dev1900(), outer=("customers",)),
    "two-first-level": Kind(query=_spend(NEW_OR_EVENT), keys=("sp",), engine=_dev1900(), outer=("customers",)),
    "composite-key": Kind(
        query={"population": "stores", "metrics": [{"metric": "sum(stores.rent)", "alias": "r"}],
               "filters": ["stores.city = 'SF' or orders.status = 'new'"]},
        keys=("r",), engine=_dev1900(), outer=("stores",)),
    "computed-key": Kind(
        query={"population": "customers", "metrics": [{"metric": "sum(customers.credit)", "alias": "cr"}],
               "filters": ["customers.name = 'Bob' or orders.status = 'new'"]},
        keys=("cr",), engine=_keys_engine(), outer=("customers",)),
    "attached-value": Kind(
        query={"dimensions": [REGION], "metrics": ["returns.total_returns"], "filters": [ABOVE_REGION_AVG]},
        keys=(REGION, "returns.total_returns"), engine=seed_engine, outer=("customers",)),
    "list-under-first-level": Kind(
        query=_count("contractors", "contractors.name = 'Bob' or assignments.id = 3 or contractors.skills.value = 'go'"),
        keys=("n",), engine=_lists, outer=("contractors",), backends=("duckdb",)),
    "list-under-a-to-one-hop": Kind(
        query=_count("assignments", "assignments.id = 6 or contractors.skills.value = 'sql' or contractors.name = 'Eve'"),
        keys=("n",), engine=_lists, outer=("assignments",), backends=("duckdb",)),
    # A branch the outer row materialises binds to its own row: never a sibling's.
    "materialised-branch": Kind(query={"population": "customers", "dimensions": ["orders.id"],
                                       "filters": [MATERIALISED_OR]},
                                keys=("orders.id",), engine=_dev1900(), outer=("customers",)),
    "materialised-branch-reduced-push": Kind(query={"population": "customers", "dimensions": ["orders.id"],
                                                    "filters": [REDUCED_PUSH_OR]},
                                             keys=("orders.id",), engine=_dev1900(), outer=("customers",)),
    "materialised-branch-reduced-push-sibling": Kind(
        query={"population": "customers", "dimensions": ["orders.id"], "filters": [REDUCED_PUSH_OR]},
        keys=("orders.id",), engine=_sibling_order, outer=("customers",)),
    "materialised-untrusted-to-one": Kind(
        query={"population": "customers", "dimensions": ["customers.id", "customers.plans.level"],
               "filters": ["customers.plans.level = 'basic' or orders.status = 'new'"]},
        keys=("customers.id", "customers.plans.level"), engine=_duplicate_plan, outer=("customers",),
        backends=("duckdb",)),
    # The bodies a semi-join restricts, by the generator site reaching each.
    "body-list-elements[_semi_join_restricted]": Kind(
        query={"population": "contractors", "dimensions": ["contractors.team"],
               "metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"},
                           {"metric": "count(contractors.*)", "alias": "m"}],
               "filters": ["assignments.id IN (1, 4)"]},
        keys=("contractors.team", "n", "m"), engine=_lists, outer=("contractors",), backends=("duckdb",)),
    "body-list-elements-read[_semi_join_restricted]": Kind(
        query={"population": "contractors", "dimensions": ["contractors.team"],
               "metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"}],
               "filters": ["contractors.skills.value = 'go' or assignments.id = 1"]},
        keys=("contractors.team", "n"), engine=_lists, outer=("contractors",), backends=("duckdb",)),
    "body-base[_generate_from_planned_body]": Kind(
        query=_spend(GOLD_OR_OK, dimensions=["customers.tier"]), keys=("customers.tier", "sp"), engine=_dev1900(),
        outer=("customers",)),
    "body-windowed[_window_src_rows,_build_windowed_grain_base]": Kind(
        query={"population": "customers", "time_dimensions": SIGNUP_MONTH, "filters": [GOLD_OR_OK],
               "metrics": [{"metric": "sum(customers.spend, window='1y')", "alias": "w"}]},
        keys=("customers.signup_at", "w"), engine=_dev1900(), outer=("customers",)),
    "body-ranked[_ranked_cte_where]": Kind(
        query={"population": "customers", "dimensions": ["customers.tier"], "filters": [GOLD_OR_OK],
               "metrics": [SPEND, {"metric": "last(customers.spend, customers.signup_at)", "alias": "l"}]},
        keys=("customers.tier", "sp", "l"), engine=_dev1900(), outer=("customers",)),
    "body-association-producer[_association_level_one_from_host]": Kind(
        query={"population": "customers", "dimensions": ["customers.tier"], "filters": [GOLD_OR_OK],
               "metrics": [{"metric": "avg(sum(customers.spend, partition_by=customers.tier))", "alias": "ac"}]},
        keys=("customers.tier", "ac"), engine=_dev1900(), outer=("customers",)),
    "body-combined-host[_render_with_combined_attaches]": Kind(
        query={"population": "customers", "dimensions": ["customers.tier"], "filters": [GOLD_OR_OK],
               "metrics": [{"metric": "sum(customers.spend, partition_by=customers.tier)", "alias": "pt"}]},
        keys=("customers.tier", "pt"), engine=_dev1900(), outer=("customers",)),
    "body-population-windows[_population_window_layers]": Kind(
        query=raw("customers", "ROW_NUMBER() OVER (ORDER BY customers.id)", filters=["orders.amount > 50"]),
        keys=("id", "v0"), engine=window_engine, outer=("customers",)),
}
KIND_CASES = [(name, backend, form) for name, kind in KINDS.items() for backend in kind.backends
              for form in FORMS[backend] if form != DERIVED_TABLE]


@pytest.mark.parametrize(("name", "backend", "form"), KIND_CASES)
async def test_every_form_returns_the_same_rows(name: str, backend: str, form: str, monkeypatch: pytest.MonkeyPatch) -> None:
    kind = KINDS[name]
    async with kind.engine(backend) as engine:
        native = await engine.execute(q(**kind.query))
        force(monkeypatch, backend=backend, form=form)
        engine.clear_cache()
        forced = await engine.execute(q(**kind.query))
    assert bool(native.data) == kind.rows
    assert table(forced, *kind.keys) == table(native, *kind.keys)
    assert_form(forced.sql, backend=backend, form=form, native=native.sql, outer=kind.outer)


@pytest.mark.parametrize(("backend", "form"), CASES)
async def test_an_unreachable_filter_is_refused_under_every_form(
    backend: str, form: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    force(monkeypatch, backend=backend, form=form)
    async with seeded_exec_engine(dialect=backend, seed=_DEV1900_SEEDS[backend],
                                  datasets=disconnected_dataset_datasets()) as (engine, _):
        query = q(population="customers", dimensions=["customers.tier"], filters=["promos.discount > 0"])
        with pytest.raises((SlayerError, ValueError)):
            await engine.execute(query)
