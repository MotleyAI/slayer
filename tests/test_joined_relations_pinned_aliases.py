"""Spec: queries/joined-relations › a field of an alias is determined by that alias: the aliases an aggregation reads
determine every alias they pin (semantics Axiom 16)."""

from __future__ import annotations

import datetime
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2501_fixtures import error, join, joined
from tests._repeated_rows import assert_none, assert_one
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, result_rows, run, scott_fixtures
from tests._slayer_sql_shop import shop_engine
from tests._slayer_sql_unnest_fixtures import SHOP_DS, lists_only, unnest_engine

backend, scott = scott_fixtures()

ERROR = " WITH (to_many_handling = 'error')"
MODES = pytest.mark.parametrize("tail", ["", ERROR], ids=["default", "error"])


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"pinned_shop_{backend}"), backend=backend) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def tagged(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop tables with the list ``customers.tags``, and ``accounts``: ``customers`` keyed by a unique key."""
    accounts = SlayerDataset(name="accounts", source="customers", data_source=SHOP_DS, unique_keys=[["id"]], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, not_null=True),
        DatasetField(name="region", datatype=DataType.STRING)])
    async with unnest_engine(backend, tmp_path_factory.mktemp(f"pinned_tags_{backend}")) as engine:
        await engine.storage.save_dataset(accounts, _validate=False)
        yield engine


def _associated(response: SlayerResponse) -> list[Any]:
    return [w for w in response.warnings or [] if w.kind == "associated"]


def _kinds(response: SlayerResponse) -> list[str]:
    return sorted(w.kind for w in response.warnings or [])


def _day(month: int, day: int, *, hour: int = 9, minute: int = 30) -> datetime.datetime:
    return datetime.datetime(2024, month, day, hour, minute)


#: One row per customer: the customer's first order.
F = ("WITH f AS (SELECT customer_id, MIN(created_at) AS fd FROM orders WHERE customer_id IS NOT NULL "
     "GROUP BY customer_id) ")
ON_F = "o.customer_id = f.customer_id"
#: ``customers.id`` is its primary key.
BY_KEY = "orders o LEFT JOIN customers c ON o.customer_id = c.id"
BY_REGION = [("APAC", 210.0), ("EU", 247.5), ("US", 68.0), (None, 33.0)]
FIRST_ORDERS = [(_day(1, 3), 115.5), (_day(2, 2), 132.0), (_day(3, 9), 68.0), (_day(5, 18), 210.0)]


# --------------------------------------------------------------------------- #
# Aliases the aggregation's aliases pin
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("call", "tail"), [("AGG(SUM(o.amount))", ""), ("AGG(SUM(o.amount))", ERROR),
                                            ("SUM(o.amount)", "")], ids=["agg", "agg under error", "sum"])
async def test_a_stage_keyed_by_the_join_key(shop: SlayerQueryEngine, backend: str, call: str, tail: str) -> None:
    response = await run(shop, f"{F}SELECT DATE_TRUNC('quarter', f.fd) AS q, {call} AS revenue "
                               f"FROM orders o JOIN f ON {ON_F} GROUP BY 1 ORDER BY 1{tail}")
    assert_rows(response, [(_day(1, 1, hour=0, minute=0), 315.5), (_day(4, 1, hour=0, minute=0), 210.0)],
                backend=backend)
    assert response.warnings == []


@MODULE_LOOP
@MODES
async def test_a_dataset_pinned_by_its_primary_key(shop: SlayerQueryEngine, backend: str, tail: str) -> None:
    response = await run(shop, f"SELECT c.region, AGG(SUM(o.amount)) AS a, AGG(o.revenue) AS r FROM {BY_KEY} "
                               f"GROUP BY c.region ORDER BY c.region{tail}")
    assert_rows(response, [(region, total, total) for region, total in BY_REGION], backend=backend, ordered=False)
    assert response.warnings == []


@MODULE_LOOP
@pytest.mark.parametrize("mode", [None, "error"])
async def test_a_dataset_pinned_by_its_primary_key_as_a_query_object(shop: SlayerQueryEngine, backend: str,
                                                                    mode: str | None) -> None:
    """The rows ``orders`` grouped by ``customers.region`` returns."""
    extra = {"to_many_handling": mode} if mode else {}
    population = joined("orders", "o", join("left", "customers", "c", on="o.customer_id = c.id"))
    response = await shop.execute({"population": population, "dimensions": ["c.region"],
                                   "metrics": ["sum(o.amount)", "o.revenue"], **extra})
    declared = await shop.execute({"population": "orders", "dimensions": ["customers.region"],
                                   "metrics": ["sum(orders.amount)", "orders.revenue"], **extra})
    assert_rows(response, [(region, total, total) for region, total in BY_REGION], backend=backend, ordered=False)
    assert_rows(response, result_rows(declared), backend=backend, ordered=False)
    assert response.warnings == []


@MODULE_LOOP
@MODES
@pytest.mark.parametrize(("kind", "rows"), [("RIGHT", BY_REGION[:3]), ("FULL", BY_REGION)])
async def test_right_and_full_joins(shop: SlayerQueryEngine, backend: str, kind: str, rows: list,
                                    tail: str) -> None:
    response = await run(shop, f"SELECT c.region, AGG(SUM(o.amount)) AS a FROM orders o {kind} JOIN customers c "
                               f"ON o.customer_id = c.id GROUP BY c.region{tail}")
    assert_rows(response, rows, backend=backend, ordered=False)
    assert not _associated(response)


@MODULE_LOOP
@MODES
async def test_an_unmatched_home_row(shop: SlayerQueryEngine, backend: str, tail: str) -> None:
    response = await run(shop, f"{F}SELECT f.fd, AGG(SUM(o.amount)) AS a FROM orders o LEFT JOIN f ON {ON_F} "
                               f"GROUP BY f.fd{tail}")
    assert_rows(response, [*FIRST_ORDERS, (None, 33.0)], backend=backend, ordered=False)
    assert response.warnings == []


@MODULE_LOOP
@MODES
async def test_another_alias_repeats_the_homes_rows(shop: SlayerQueryEngine, backend: str, tail: str) -> None:
    """Each order once, though ``o2`` repeats it."""
    relation = f"orders o JOIN f ON {ON_F} JOIN orders o2 ON o2.customer_id = o.customer_id"
    once = await run(shop, f"{F}SELECT f.fd, AGG(SUM(o.amount)) AS a FROM {relation} GROUP BY f.fd ORDER BY f.fd"
                           f"{tail}")
    assert_rows(once, FIRST_ORDERS, backend=backend)
    assert not _associated(once)
    naive = await run(shop, f"{F}SELECT f.fd, SUM(o.amount) AS a FROM {relation} GROUP BY f.fd ORDER BY f.fd")
    assert_one(naive.warnings, alias="o")


#: ``e`` pins ``m`` (its primary key), and ``m`` pins ``d``.
THROUGH = ("scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno "
           "JOIN scott_model.dept d ON m.deptno = d.deptno")
BY_MANAGERS_DEPT = [("ACCOUNTING", 9575), ("RESEARCH", 7900), ("SALES", 6550)]


@MODULE_LOOP
@MODES
@pytest.mark.parametrize("call", ["AGG(SUM(e.sal))", "AGG(SUM(e.sal + 0 * m.sal))"],
                         ids=["pinned through another alias", "joint rows pin an alias"])
async def test_pinning_is_transitive(scott: SlayerQueryEngine, backend: str, call: str, tail: str) -> None:
    response = await run(scott, f"SELECT d.dname, {call} AS s FROM {THROUGH} GROUP BY d.dname ORDER BY d.dname"
                                f"{tail}")
    assert_rows(response, BY_MANAGERS_DEPT, backend=backend)
    assert sum(row[1] for row in result_rows(response)) == 24025
    assert response.warnings == []


@MODULE_LOOP
@MODES
async def test_a_further_condition_beside_the_key_equality(shop: SlayerQueryEngine, backend: str,
                                                           tail: str) -> None:
    response = await run(shop, "SELECT c.region, AGG(SUM(o.amount)) AS a FROM orders o LEFT JOIN customers c "
                               f"ON o.customer_id = c.id AND c.tier = 'gold' GROUP BY c.region{tail}")
    assert_rows(response, [("APAC", 210.0), ("EU", 115.5), (None, 233.0)], backend=backend, ordered=False)
    assert response.warnings == []


@MODULE_LOOP
async def test_a_filter_on_the_joined_relation(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, f"SELECT c.region, AGG(SUM(o.amount)) AS a, AGG(o.revenue) AS r FROM {BY_KEY} "
                               f"WHERE c.region = 'EU' GROUP BY c.region ORDER BY c.region{ERROR}")
    assert_rows(response, [("EU", 247.5, 247.5)], backend=backend)
    assert response.warnings == []


@MODULE_LOOP
@MODES
async def test_a_one_row_stage(shop: SlayerQueryEngine, backend: str, tail: str) -> None:
    response = await run(shop, "WITH t AS (SELECT MIN(amount) AS lo FROM orders) "
                               f"SELECT t.lo, AGG(SUM(o.amount)) AS a FROM orders o CROSS JOIN t GROUP BY t.lo{tail}")
    assert_rows(response, [(8.0, 558.5)], backend=backend)
    assert not _associated(response)


@MODULE_LOOP
@pytest.mark.parametrize("mode", [None, "error"])
async def test_an_unnested_list_pins_its_parent(tagged: SlayerQueryEngine, backend: str, mode: str | None) -> None:
    lists_only(backend)
    population = joined("customers", "d", {"type": "cross", "unnest": "d.tags", "alias": "u", "column": "value"})
    response = await tagged.execute({"population": population, "dimensions": ["d.region"],
                                     "metrics": ["count(u.value)"], **({"to_many_handling": mode} if mode else {})})
    assert_rows(response, [("EU", 4)], backend=backend)
    assert not _associated(response)


@MODULE_LOOP
@MODES
async def test_a_declared_unique_key(tagged: SlayerQueryEngine, backend: str, tail: str) -> None:
    """``accounts`` has no primary key; ``id`` is its declared unique key."""
    relation = "orders o LEFT JOIN accounts a ON o.customer_id = a.id"
    assert_none((await run(tagged, f"SELECT SUM(o.amount) AS s FROM {relation}")).warnings)
    response = await run(tagged, f"SELECT a.region, AGG(SUM(o.amount)) AS v FROM {relation} GROUP BY a.region{tail}")
    assert_rows(response, BY_REGION, backend=backend, ordered=False)
    assert response.warnings == []


# --------------------------------------------------------------------------- #
# Conditions that pin nothing
# --------------------------------------------------------------------------- #
UNPINNED = {
    "under or": ("orders o JOIN customers c ON o.customer_id = c.id OR c.tier = 'gold'", "c.region", 3),
    "no key equated": ("orders o JOIN orders o2 ON o2.customer_id = o.customer_id", "o2.status", 3),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(UNPINNED))
async def test_conditions_that_pin_nothing(shop: SlayerQueryEngine, name: str) -> None:
    relation, field, cells = UNPINNED[name]
    text = f"SELECT {field}, AGG(SUM(o.amount)) AS a FROM {relation} GROUP BY {field}"
    response = await run(shop, text)
    assert len(response.data) == cells
    (warning,) = _associated(response)
    assert field in warning.dimensions
    with pytest.raises(error("AssociationError")) as raised:
        await run(shop, text + ERROR)
    assert field in str(raised.value)


# --------------------------------------------------------------------------- #
# Typed as over a declared to-one relationship
# --------------------------------------------------------------------------- #
LAST_BY_REGION = [("APAC", 210.0), ("EU", 120.0), ("US", 8.0), (None, 33.0)]
#: Call → its rows by region, over the join and over ``orders`` reading ``customers.region``.
BY_DECLARED_RELATIONSHIP = {
    "AGG(LAST(o.amount))": LAST_BY_REGION,
    "AGG(LAST(o.amount, o.created_at))": LAST_BY_REGION,
    "AGG(AVG(SUM(o.amount) PER (o.status)))": [("APAC", 210.0), ("EU", 123.75), ("US", 34.0), (None, 33.0)],
}


@MODULE_LOOP
@MODES
@pytest.mark.parametrize("call", sorted(BY_DECLARED_RELATIONSHIP))
async def test_ranked_and_nested_aggregations_match_the_declared_relationship(
        shop: SlayerQueryEngine, backend: str, call: str, tail: str) -> None:
    response = await run(shop, f"SELECT c.region, {call} AS v FROM {BY_KEY} GROUP BY c.region{tail}")
    declared = await run(shop, f"SELECT o.customers.region AS region, {call} AS v FROM orders o "
                               f"GROUP BY o.customers.region{tail}")
    assert_rows(response, BY_DECLARED_RELATIONSHIP[call], backend=backend, ordered=False)
    assert_rows(response, result_rows(declared), backend=backend, ordered=False)
    assert _kinds(response) == _kinds(declared)
    assert not _associated(response)


#: Name → (keys over the join, keys over the declared relationship, the call with ``{region}`` for its key, rows).
KEYED_BY_THE_PINNED_ALIAS = {
    "a nested aggregation's grain": (
        "o.status", "o.status", "AGG(SUM(SUM(o.amount) PER ({region})))",
        [("open", 270.0), ("paid", 276.5), ("void", 12.0)]),
    "a partition key": (
        "o.status, c.region", "o.status, o.customers.region", "AGG(SUM(o.amount, partition_by={region}))",
        [("open", "APAC", 210.0), ("open", "US", 68.0), ("paid", "EU", 247.5), ("paid", "US", 68.0),
         ("paid", None, 33.0), ("void", "EU", 247.5)]),
}


@MODULE_LOOP
@MODES
@pytest.mark.parametrize("name", sorted(KEYED_BY_THE_PINNED_ALIAS))
async def test_a_key_on_the_pinned_alias_matches_the_declared_relationship(
        shop: SlayerQueryEngine, backend: str, name: str, tail: str) -> None:
    keys, declared_keys, call, rows = KEYED_BY_THE_PINNED_ALIAS[name]
    response = await run(shop, f"SELECT {keys}, {call.format(region='c.region')} AS v FROM {BY_KEY} "
                               f"GROUP BY {keys}{tail}")
    declared = await run(shop, f"SELECT {declared_keys}, {call.format(region='o.customers.region')} AS v "
                               f"FROM orders o GROUP BY {declared_keys}{tail}")
    assert_rows(response, rows, backend=backend, ordered=False)
    assert_rows(response, result_rows(declared), backend=backend, ordered=False)
    assert _kinds(response) == _kinds(declared)
    assert not _associated(response)


# --------------------------------------------------------------------------- #
# One judgement for attribution and for grain determination
# --------------------------------------------------------------------------- #
#: ``o`` pins ``c`` and does not pin ``o2``.
BOTH = f"{BY_KEY} JOIN orders o2 ON o2.customer_id = o.customer_id"
JUDGED = {"attribution": "AGG(SUM(o.amount))", "grain determination": "AGG(AVG(SUM(o.amount) PER (o.status)))"}
PINNED_ROWS = {"attribution": [("APAC", 210.0), ("EU", 247.5), ("US", 68.0)],
               "grain determination": [("APAC", 210.0), ("EU", 123.75), ("US", 34.0)]}


@MODULE_LOOP
@pytest.mark.parametrize("judged", sorted(JUDGED))
async def test_a_pinned_and_an_unpinned_alias_of_one_relation(shop: SlayerQueryEngine, backend: str,
                                                              judged: str) -> None:
    pinned = await run(shop, f"SELECT c.region, {JUDGED[judged]} AS v FROM {BOTH} GROUP BY c.region{ERROR}")
    assert_rows(pinned, PINNED_ROWS[judged], backend=backend, ordered=False)
    assert pinned.warnings == []
    with pytest.raises(error("SlayerError")):
        await run(shop, f"SELECT o2.status, {JUDGED[judged]} AS v FROM {BOTH} GROUP BY o2.status{ERROR}")
