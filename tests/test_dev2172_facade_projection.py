"""A plain projection over a wire protocol returns one row per record; DISTINCT, GROUP BY, HAVING, aggregates and
measure references group (spec: facade/projection)."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from collections import Counter
from collections.abc import Iterator
from typing import Any

import pytest

from tests._dev2120_fixtures import CONTRACTORS
from tests._dev2172_fixtures import (
    DS,
    ORDERS,
    STATUSES,
    THINGS,
    FacadeStore,
    Servers,
    build_store,
    flight_query,
    pg_query,
    serve,
)

MONTHS = Counter((int(t[:4]), int(t[5:7])) for _, _, _, t in ORDERS)


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    return asyncio.run(build_store(tmp_path_factory.mktemp("dev2172-projection")))


@pytest.fixture(scope="module")
def servers(store: FacadeStore) -> Iterator[Servers]:
    with serve(store) as running:
        yield running


def _month(value: Any) -> tuple[int, int]:
    assert isinstance(value, (dt.date, dt.datetime)), value
    return value.year, value.month


def _pg(servers: Servers, sql: str) -> list[tuple[Any, ...]]:
    return pg_query(servers.pg_port, sql).rows


def _flight(servers: Servers, sql: str) -> list[tuple[Any, ...]]:
    table = flight_query(servers.flight_port, sql)
    return [tuple(r.values()) for r in table.to_pylist()]


WIRES = {"pg": _pg, "flight": _flight}


# --------------------------------------------------------------------------- #
# Raw or grouped, by the rows returned
# --------------------------------------------------------------------------- #
TRUNC = "DATE_TRUNC('month', ordered_at)"
PAID = sum(1 for _, s, _, _ in ORDERS if s == "paid")
#: Statement → rows of a plain projection: one per record.
RAW: list[tuple[str, int]] = [
    ("SELECT status FROM orders", len(ORDERS)),
    ("SELECT status, ordered_at FROM orders WHERE status = 'paid'", PAID),
    ("SELECT status FROM orders ORDER BY status LIMIT 3 OFFSET 2", 3),
    (f"SELECT {TRUNC} FROM orders", len(ORDERS)),
    (f"SELECT {TRUNC} AS m FROM orders ORDER BY m", len(ORDERS)),
    ("SELECT month(ordered_at) FROM orders", len(ORDERS)),
    ("SELECT month(ordered_at) AS m FROM orders ORDER BY m", len(ORDERS)),
    ("SELECT name, skills FROM contractors", len(CONTRACTORS)),
    (f"SELECT status FROM {DS}.orders", len(ORDERS)),
    ("SELECT status FROM public.orders", len(ORDERS)),
]
#: Statement → rows of a grouped one: one per distinct combination.
GROUPED: list[tuple[str, int]] = [
    ("SELECT DISTINCT status FROM orders", len(STATUSES)),
    ("SELECT status FROM orders GROUP BY status", len(STATUSES)),
    ("SELECT status FROM orders GROUP BY status HAVING COUNT(*) > 2", 2),
    ("SELECT status, COUNT(*) FROM orders", len(STATUSES)),
    ("SELECT status, SUM(revenue) FROM orders", len(STATUSES)),
    ("SELECT status, revenue_total FROM orders", len(STATUSES)),
    ("SELECT status FROM orders WHERE revenue_total > 150", 2),
    (f"SELECT DISTINCT {TRUNC} FROM orders", len(MONTHS)),
    (f"SELECT {TRUNC} FROM orders GROUP BY {TRUNC}", len(MONTHS)),
    ("SELECT DISTINCT month(ordered_at) FROM orders", len(MONTHS)),
]


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize(("sql", "count"), RAW)
def test_plain_projection_is_one_row_per_record(servers: Servers, wire: str, sql: str, count: int) -> None:
    assert len(WIRES[wire](servers, sql)) == count


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize(("sql", "count"), GROUPED)
def test_grouping_forms_return_one_row_per_group(servers: Servers, wire: str, sql: str, count: int) -> None:
    assert len(WIRES[wire](servers, sql)) == count


#: Statement → its result names, as SLayer SQL names an unaliased item.
NAMES = [
    ("SELECT status, COUNT(*) FROM orders GROUP BY status", ["status", "COUNT(*)"]),
    ("SELECT status, SUM(revenue) FROM orders GROUP BY status", ["status", "SUM(revenue)"]),
    (f"SELECT {TRUNC} FROM orders", [TRUNC]),
    ("SELECT status, revenue_total FROM orders", ["status", "revenue_total"]),
    ("SELECT teams.label FROM things", ["label"]),
]


@pytest.mark.parametrize(("sql", "names"), NAMES)
def test_unaliased_result_names(servers: Servers, sql: str, names: list[str]) -> None:
    assert pg_query(servers.pg_port, sql).columns == names
    assert flight_query(servers.flight_port, sql).column_names == names


# --------------------------------------------------------------------------- #
# Executed over both wires
# --------------------------------------------------------------------------- #
#: ``(wire, grain)``.
GRAINS = [("pg", TRUNC), ("flight", TRUNC)]


@pytest.mark.parametrize(("wire", "grain"), GRAINS)
@pytest.mark.parametrize("alias", ["", " AS m"])
def test_time_grain_without_an_aggregate_is_one_value_per_record(servers: Servers, wire: str, grain: str,
                                                                alias: str) -> None:
    rows = WIRES[wire](servers, f"SELECT {grain}{alias} FROM orders")
    assert Counter(_month(r[0]) for r in rows) == MONTHS


@pytest.mark.parametrize(("wire", "grain"), GRAINS)
@pytest.mark.parametrize("form", ["SELECT DISTINCT {g} FROM orders", "SELECT {g} FROM orders GROUP BY {g}"])
def test_time_grain_grouped_is_one_value_per_bucket(servers: Servers, wire: str, grain: str, form: str) -> None:
    rows = WIRES[wire](servers, form.format(g=grain))
    assert sorted(_month(r[0]) for r in rows) == sorted(MONTHS)


@pytest.mark.parametrize("wire", WIRES)
class TestRowCounts:
    def test_plain_projection_keeps_duplicates(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT status FROM orders")
        assert Counter(r[0] for r in rows) == Counter(s for _, s, _, _ in ORDERS)

    @pytest.mark.parametrize("sql", ["SELECT DISTINCT status FROM orders",
                                     "SELECT status FROM orders GROUP BY status"])
    def test_distinct_and_group_by_group(self, servers: Servers, wire: str, sql: str) -> None:
        rows = WIRES[wire](servers, sql)
        assert sorted(r[0] for r in rows) == sorted(STATUSES)

    def test_having_groups(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT status FROM orders GROUP BY status HAVING COUNT(*) > 2")
        counts = Counter(s for _, s, _, _ in ORDERS)
        assert sorted(r[0] for r in rows) == sorted(s for s, n in counts.items() if n > 2)

    def test_aggregate_in_select_groups(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT status, COUNT(*) FROM orders")
        assert {r[0]: r[1] for r in rows} == dict(Counter(s for _, s, _, _ in ORDERS))

    def test_measure_in_where_groups_and_filters_the_aggregate(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT status FROM orders WHERE revenue_total > 150")
        sums = Counter[str]()
        for _, s, r, _ in ORDERS:
            sums[s] += int(r)
        assert sorted(r[0] for r in rows) == sorted(s for s, total in sums.items() if total > 150)

    def test_duplicate_timestamps_are_kept(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT ordered_at FROM orders")
        assert len(rows) == len(ORDERS)

    def test_ordered_and_paged_time_grain(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, f"SELECT {TRUNC} AS m FROM orders ORDER BY m LIMIT 3 OFFSET 4")
        per_record = sorted(m for m, n in MONTHS.items() for _ in range(n))
        assert [_month(r[0]) for r in rows] == per_record[4:7]

    def test_ordering_and_paging_a_plain_projection_with_a_list(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT name, skills FROM contractors ORDER BY name LIMIT 2 OFFSET 1")
        expected = sorted(CONTRACTORS, key=lambda c: c["name"])[1:3]
        assert [r[0] for r in rows] == [c["name"] for c in expected]
        assert [None if r[1] is None else json.loads(r[1]) for r in rows] == [c["skills"] for c in expected]

    def test_bi_table_preview_of_a_model_with_a_list(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT id, name, skills FROM contractors")
        got = {r[0]: (r[1], None if r[2] is None else json.loads(r[2])) for r in rows}
        assert got == {c["id"]: (c["name"], c["skills"]) for c in CONTRACTORS}
        assert len(rows) == len(CONTRACTORS)

    def test_a_path_across_a_to_one_hop_is_one_row_per_record(self, servers: Servers, wire: str) -> None:
        rows = WIRES[wire](servers, "SELECT teams.label FROM things")
        assert Counter(r[0] for r in rows) == Counter({1: "red", 2: "blue"}[t["team_id"]] for t in THINGS)
