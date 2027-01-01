"""Spec: queries/population › A filled dimension lists every value of its fill set as a row: a filled time dimension
reading a dimension's alias, and a dimension alias spelled like a filled time dimension's field, on every row-supply
path. Also queries/time-spine › A spine month beside its axis column at the same grain."""

from __future__ import annotations

import copy
import datetime
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2212_fixtures import seed_engine
from tests._dev2501_fixtures import join, joined
from tests._ossie_gate import IN_PROCESS
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows
from tests._slayer_sql_shop import shop_engine


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def shop_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"fill_alias_{backend}"), backend=backend) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="seed")
async def seed_fixture(backend: Backend) -> AsyncGenerator[SlayerQueryEngine]:
    """Customers, orders and the unrelated ``tickets``: a product of groups, so a spine plan reads its reader's rows."""
    async with seed_engine(backend) as engine:
        yield engine


JOINED = joined("orders", "o", join("inner", "customers", "c", on="c.id = o.customer_id"))
AMOUNT = {"metric": "sum(o.discount)", "alias": "amount"}
SPINE = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-01-01", "2024-06-30"]}
FILLED_MONTH = {"field": "fill(orders.created_at)", "granularity": "month"}
STATUS_AS_CREATED_AT = {"field": "orders.status", "alias": "created_at"}


def _alias_read(alias: str) -> dict[str, Any]:
    """The joined query whose filled time dimension reads the dimension alias ``alias``."""
    return {"population": JOINED, "dimensions": [{"field": "o.created_at", "alias": alias}],
            "time_dimensions": [{"field": f"fill({alias})", "granularity": "month"}], "metrics": [AMOUNT]}


def _written_out(alias: str) -> dict[str, Any]:
    return {**_alias_read(alias), "time_dimensions": [{"field": "fill(o.created_at)", "granularity": "month"}]}


def _renamed(query: dict[str, Any], *, alias: str, to: str) -> dict[str, Any]:
    """``query`` with each dimension aliased ``alias`` aliased ``to``."""
    twin = copy.deepcopy(query)
    for entry in twin.get("dimensions", []):
        if isinstance(entry, dict) and entry.get("alias") == alias:
            entry["alias"] = to
    return twin


def _rows(response: SlayerResponse, *, rename: dict[str, str] | None = None) -> list[list[tuple[str, Any]]]:
    rename = rename or {}
    return sorted(([(rename.get(k, k), repr(row[k])) for k in response.columns] for row in response.data), key=repr)


async def _assert_as_twin(engine: SlayerQueryEngine, query: dict[str, Any], *, alias: str) -> None:
    """``query`` returns its twin's keys and rows, the twin's dimension aliased ``twin_of_<alias>``."""
    other = f"twin_of_{alias}"
    twin = await engine.execute(_renamed(query, alias=alias, to=other))
    assert twin.data
    response = await engine.execute(query)
    assert response.columns == [alias if c == other else c for c in twin.columns]
    assert _rows(response) == _rows(twin, rename={other: alias})


# --------------------------------------------------------------------------- #
# The population scenarios
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("alias", ["status", "foo"])
async def test_a_filled_time_dimension_reads_a_dimensions_alias(shop: SlayerQueryEngine, alias: str) -> None:
    written = await shop.execute(_written_out(alias))
    assert len(written.data) > 7
    response = await shop.execute(_alias_read(alias))
    assert response.columns == [alias, "o.created_at", "amount"]
    assert written.columns == response.columns
    assert _rows(response) == _rows(written)


def _month(m: int) -> datetime.datetime:
    return datetime.datetime(2024, m, 1)


#: Every status of ``R`` in every month with an order: ``R``'s cells, the others empty.
PAID = {1: 5.0, 2: 10.0, 4: 1.0, 6: 2.0}
STATUS_BY_MONTH = [(status, _month(m), PAID.get(m) if status == "paid" else None)
                   for status in ("open", "paid", "void") for m in range(1, 7)]
COLLISION = {"population": "orders", "dimensions": [STATUS_AS_CREATED_AT], "time_dimensions": [FILLED_MONTH],
             "metrics": [{"metric": "sum(orders.discount)", "alias": "amount"}]}


@MODULE_LOOP
async def test_a_dimension_alias_spelled_like_a_filled_time_dimensions_field(
        shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute(COLLISION)
    assert response.columns == ["created_at", "orders.created_at", "amount"]
    assert_rows(response, STATUS_BY_MONTH, backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# The collision on each row-supply path
# --------------------------------------------------------------------------- #
STATUSES = ("open", "paid", "void")
CUMULATIVE_PAID = {1: 5.0, 2: 15.0, 3: 15.0, 4: 16.0, 5: 16.0, 6: 18.0}
#: The spine month × the filled month: only a month's own orders reach its cell.
BY_SPINE_MONTH = [(status, _month(s), _month(m), PAID.get(m) if status == "paid" and s == m else None)
                  for status in STATUSES for s in range(1, 7) for m in range(1, 7)]
CUMULATIVE = [(status, _month(m), CUMULATIVE_PAID[m] if status == "paid" else None)
              for status in STATUSES for m in range(1, 7)]
WITH_STATUS_TOTAL = [(*row, 18.0 if row[0] == "paid" else None) for row in STATUS_BY_MONTH]
#: A query whose dimension alias ``created_at`` equals a filled time dimension's declared name, by row-supply path;
#: its rows in column order, ``None`` for a guard checked against its twin alone.
COLLISION_PATHS: dict[str, tuple[dict[str, Any], list[tuple[Any, ...]] | None]] = {
    "a named population's host rows": (COLLISION, STATUS_BY_MONTH),
    "an inferred stage": ({k: v for k, v in COLLISION.items() if k != "population"}, STATUS_BY_MONTH),
    "the spine population": ({**COLLISION, "time_dimensions": [SPINE, FILLED_MONTH]}, BY_SPINE_MONTH),
    "a transform over the filled grain": ({**COLLISION, "metrics": ["cumsum(sum(orders.discount))"]}, CUMULATIVE),
    "a partitioned aggregate beside the filled grain": ({**COLLISION, "metrics": [
        "sum(orders.discount)", "sum(sum(orders.discount), partition_by=orders.status)"]}, WITH_STATUS_TOTAL),
    # The operand's producer names its own columns, so no two collide there.
    "a fill under a partitioned aggregate [guard]": ({
        "population": "orders", "dimensions": [STATUS_AS_CREATED_AT],
        "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
        "metrics": ["avg(coalesce(sum(orders.discount, partition_by=plus(fill(orders.customer_id, customers.id))), 0))"],
    }, None),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(COLLISION_PATHS))
async def test_the_collision_returns_its_twins_rows(shop: SlayerQueryEngine, backend: str, name: str) -> None:
    query, rows = COLLISION_PATHS[name]
    await _assert_as_twin(shop, query, alias="created_at")
    if rows is not None:
        assert_rows(await shop.execute(query), rows, backend=backend, ordered=False)


SEED_SPINE = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}
DEGENERATE = {"metric": "max(coalesce(sum(orders.amount), 0))", "alias": "v"}
#: A degenerate re-aggregation over the spine reads its reader's rows; the query and the alias its twin renames.
SPINE_ROWS: dict[str, tuple[dict[str, Any], str]] = {
    # At day, the two time dimensions read two home keys.
    "an alias equal to a time dimension's declared name": (
        {"dimensions": ["fill(customers.region)", {"field": "tickets.priority", "alias": "ordered_at"}],
         "time_dimensions": [SEED_SPINE, {"field": "orders.ordered_at", "granularity": "day"}],
         "metrics": [DEGENERATE]}, "ordered_at"),
    "an alias equal to another dimension's field name [guard]": (
        {"dimensions": ["fill(customers.region)", {"field": "tickets.priority", "alias": "region"}],
         "time_dimensions": [SEED_SPINE], "metrics": [DEGENERATE]}, "region"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(SPINE_ROWS))
async def test_the_spine_readers_rows_return_the_twins_rows(seed: SlayerQueryEngine, name: str) -> None:
    query, alias = SPINE_ROWS[name]
    await _assert_as_twin(seed, query, alias=alias)


def _seed_month(m: int) -> datetime.datetime:
    return datetime.datetime(2025, m, 1)


#: The spine month beside ``orders.ordered_at`` at month: both read one home key.
SAME_BUCKET = {"dimensions": ["customers.region", "tickets.priority"],
               "time_dimensions": [SEED_SPINE, {"field": "orders.ordered_at", "granularity": "month"}]}
#: (region, ordered month) → its orders' total; every spine month off its own is an empty cell.
ORDERED = {("EAST", 1): 150.0, ("EAST", 2): 200.0, ("WEST", 2): 300.0}


def _same_bucket_rows(*, empty: float | None) -> list[tuple[Any, ...]]:
    return [(region, priority, _seed_month(spine), _seed_month(ordered), total if spine == ordered else empty)
            for (region, ordered), total in ORDERED.items() for priority in ("high", "low") for spine in (1, 2)]


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "empty"), [("max(coalesce(sum(orders.amount), 0))", 0.0),
                                               ("sum(orders.amount)", None)], ids=["degenerate", "sum"])
async def test_the_spine_month_beside_the_axis_column_at_month(
        seed: SlayerQueryEngine, backend: str, metric: str, empty: float | None) -> None:
    response = await seed.execute({**SAME_BUCKET, "metrics": [{"metric": metric, "alias": "v"}]})
    assert response.columns == ["customers.region", "tickets.priority", "time_spine.timestamp", "orders.ordered_at",
                                "v"]
    assert_rows(response, _same_bucket_rows(empty=empty), backend=backend, ordered=False)


#: (status, created month) → its orders' total: ``R``'s tuples on the shop fixture.
CREATED = {("paid", 1): 115.5, ("paid", 2): 120.0, ("void", 2): 12.0, ("open", 3): 60.0, ("paid", 4): 8.0,
           ("open", 5): 210.0, ("paid", 6): 33.0}


@MODULE_LOOP
async def test_the_spine_month_beside_the_axis_column_at_month_on_a_named_population(
        shop: SlayerQueryEngine, backend: str) -> None:
    spine = {**SPINE, "date_range": ["2024-01-01", "2024-03-31"]}
    response = await shop.execute({"population": "orders", "dimensions": ["orders.status"], "time_dimensions": [
        spine, {"field": "orders.created_at", "granularity": "month"}], "metrics": ["sum(orders.amount)"]})
    rows = [(status, _month(s), _month(m), total if s == m else None)
            for (status, m), total in CREATED.items() for s in (1, 2, 3)]
    assert_rows(response, rows, backend=backend, ordered=False)
