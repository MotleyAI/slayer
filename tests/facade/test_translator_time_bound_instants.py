"""A date-only literal compared with a date or timestamp column is the instant at its midnight, over the wire.

Spec: facade/time-filter-translation › Translated time bounds keep their SQL meaning. Each order's revenue is a
distinct power of two, so a sum names the rows a filter kept.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests.facade._wire import build_store, pg_rows

#: revenue, ordered_at, delivered_at, status
ROWS = (
    (1.0, "2024-01-01 00:00:00", "2024-01-01", "a"),
    (2.0, "2024-12-31 00:00:00", "2024-12-31", "a"),
    (4.0, "2024-12-31 10:00:00", "2024-12-31", "a"),
    (8.0, "2025-01-01 00:00:00", "2025-01-01", "a"),
    (16.0, "2024-06-01 00:00:00", "2024-06-01", "2024-12-31"),
)


def _store(base: Path) -> FacadeStore:
    values = ", ".join(f"({i}, {r}, '{o}', '{d}', '{s}')" for i, (r, o, d, s) in enumerate(ROWS, start=1))
    orders = SlayerDataset(name="orders", data_source="jaffle", sql_table="orders", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="revenue", datatype=DataType.FLOAT),
        DatasetField(name="ordered_at", datatype=DataType.DATETIME),
        DatasetField(name="delivered_at", datatype=DataType.DATE),
        DatasetField(name="status", datatype=DataType.STRING),
    ])
    return build_store(base, datasets=[orders], statements=[
        "CREATE TABLE orders(id INT, revenue DOUBLE, ordered_at TIMESTAMP, delivered_at DATE, status VARCHAR)",
        f"INSERT INTO orders VALUES {values}"])


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with serve(_store(tmp_path_factory.mktemp("time_bounds"))) as running:
        yield running


def _case(where: str, total: float, name: str) -> object:
    return pytest.param(f"SELECT SUM(revenue) AS s FROM orders WHERE {where}", [(total,)], id=name)


#: statement, rows: the sum of the kept orders' revenues
BOUNDS = [
    _case("ordered_at BETWEEN '2024-01-01' AND '2024-12-31'", 19.0, "between ends at midnight"),
    _case("ordered_at BETWEEN DATE '2024-01-01' AND TIMESTAMP '2024-12-31'", 19.0, "between typed literals"),
    _case("ordered_at BETWEEN '2024-01-01 10:00:00' AND '2024-12-31 23:59:59'", 22.0, "between instants"),
    _case("ordered_at NOT BETWEEN '2024-01-01' AND '2024-12-31'", 12.0, "not between"),
    _case("ordered_at BETWEEN '2024-01-01' AND '2024-12-31' AND ordered_at >= '2024-06-01'", 18.0,
          "between plus a comparator"),
    _case("ordered_at >= '2024-01-01' AND ordered_at < '2025-01-01'", 23.0, "strict upper bound"),
    _case("ordered_at >= '2024-01-01' AND ordered_at <= '2025-01-01'", 31.0, "inclusive upper bound"),
    _case("ordered_at <= '2024-12-31'", 19.0, "at or before midnight"),
    _case("ordered_at > '2024-12-31'", 12.0, "after midnight"),
    _case("'2024-12-31' < ordered_at", 12.0, "literal first"),
    _case("DATE '2024-12-31' <= ordered_at", 14.0, "typed literal first"),
    _case("DATE '2024-12-31' >= ordered_at", 19.0, "typed literal first, at or before"),
    _case("ordered_at < TIMESTAMP '2025-01-01'", 23.0, "typed timestamp literal"),
    _case("ordered_at < '2024-12-31 10:00:00'", 19.0, "an instant literal"),
    _case("ordered_at = '2024-06-01'", 16.0, "equal to midnight"),
    _case("ordered_at <= '2024-12-31' AND ordered_at != '2024-06-01'", 3.0, "not equal to midnight"),
    _case("ordered_at <= '2024-12-31' OR revenue > 5", 27.0, "a bound inside OR"),
    _case("delivered_at <= '2024-12-31'", 23.0, "a date column"),
    _case("delivered_at > '2024-12-31'", 8.0, "a date column, strict"),
    _case("status = '2024-12-31'", 16.0, "a text column is compared as text"),
    _case("revenue BETWEEN 1 AND 5", 7.0, "a number between"),
    _case("revenue >= 10", 16.0, "a number comparison"),
]


@pytest.mark.parametrize(("sql", "rows"), BOUNDS)
def test_a_filter_on_an_unprojected_column(servers: Servers, sql: str, rows: list[tuple[float]]) -> None:
    assert pg_rows(servers, sql) == rows


@pytest.mark.parametrize(("sql", "rows"), BOUNDS)
def test_a_filter_under_a_month_bucket(servers: Servers, sql: str, rows: list[tuple[float]]) -> None:
    bucketed = sql.replace("SELECT SUM(revenue) AS s", "SELECT date_trunc('month', ordered_at) AS m, SUM(revenue) AS s")
    got = pg_rows(servers, bucketed + " GROUP BY 1")
    assert sum(s for _, s in got) == rows[0][0]
    assert len({m for m, _ in got}) == len(got)


def test_a_filter_on_another_column_keeps_each_month_bucket(servers: Servers) -> None:
    sql = ("SELECT date_trunc('month', ordered_at) AS m, SUM(revenue) AS s FROM orders "
           "WHERE delivered_at <= '2024-12-31' GROUP BY 1")
    assert [s for _, s in sorted(pg_rows(servers, sql))] == [1.0, 16.0, 6.0]
