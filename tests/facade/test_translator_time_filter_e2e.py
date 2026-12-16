"""One-sided and two-sided time filters over the Postgres wire, run on DuckDB.

Spec: facade/time-filter-translation › One-sided time filters return correct results end-to-end.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests.facade._wire import build_store, pg_rows

SELECT = "SELECT date_trunc('month', ordered_at) AS m, SUM(revenue) AS s FROM orders "


def _store(base: Path) -> FacadeStore:
    orders = SlayerDataset(name="orders", data_source="jaffle", sql_table="orders", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="revenue", datatype=DataType.FLOAT),
        DatasetField(name="ordered_at", datatype=DataType.DATETIME),
    ])
    return build_store(base, datasets=[orders], statements=[
        "CREATE TABLE orders(id INT, revenue DOUBLE, ordered_at TIMESTAMP)",
        "INSERT INTO orders VALUES (1, 5.0, '2023-12-15 00:00:00'), (2, 10.0, '2024-01-10 00:00:00'), "
        "(3, 20.0, '2024-02-20 00:00:00')"])


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with serve(_store(tmp_path_factory.mktemp("time_filter"))) as running:
        yield running


def _by_month(servers: Servers, where: str) -> dict[str, float]:
    return {str(month)[:7]: total for month, total in pg_rows(servers, f"{SELECT}{where} GROUP BY 1")}


@pytest.mark.parametrize("where", ["WHERE ordered_at >= '2024-01-01'", "WHERE '2024-01-01' <= ordered_at"],
                         ids=["gte", "reversed-operand"])
def test_one_sided_filter_returns_matching_rows(servers: Servers, where: str) -> None:
    assert _by_month(servers, where) == {"2024-01": 10.0, "2024-02": 20.0}


def test_between_filters_inclusively(servers: Servers) -> None:
    where = "WHERE ordered_at BETWEEN '2023-12-15 00:00:00' AND '2024-01-10 00:00:00'"
    assert _by_month(servers, where) == {"2023-12": 5.0, "2024-01": 10.0}


def test_strict_upper_bound_excludes_the_boundary_row(servers: Servers) -> None:
    where = "WHERE ordered_at >= '2024-01-01' AND ordered_at < '2024-02-20 00:00:00'"
    assert _by_month(servers, where) == {"2024-01": 10.0}
