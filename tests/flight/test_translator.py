"""Statements over Flight SQL that the Flight door once refused: a cast select item arrives with the cast's Arrow
type, and a refusal is ``INVALID_ARGUMENT``.

Specs: facade/statements › A statement's columns are typed without running it, Errors carry a SQLSTATE by error type.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pyarrow as pa
import pytest

from tests._dev2172_fixtures import Servers
from tests._wire_fixtures import flight_run, flight_schema
from tests.facade._wire import jaffle_fixture

servers = jaffle_fixture()

#: cast item, its Arrow type, its value for order 1
CASTS = [
    pytest.param("CAST(delivered_at AS TIMESTAMP)", pa.timestamp("us"), dt.datetime(2024, 1, 7), id="date-timestamp"),
    pytest.param("CAST(is_paid AS TEXT)", pa.utf8(), "true", id="boolean-text"),
    pytest.param("CAST(revenue AS TEXT)", pa.utf8(), "10.0", id="double-text"),
    pytest.param("CAST(id AS TEXT)", pa.utf8(), "1", id="integer-text"),
    pytest.param("CAST(delivered_at AS TEXT)", pa.utf8(), "2024-01-07", id="date-text"),
    pytest.param("CAST(ordered_at AS TEXT)", pa.utf8(), "2024-01-05 10:00:00", id="timestamp-text"),
    pytest.param("CAST(ordered_at AS DATE)", pa.date32(), dt.date(2024, 1, 5), id="timestamp-date"),
    pytest.param("CAST(id AS DOUBLE)", pa.float64(), 1.0, id="integer-double"),
]


@pytest.mark.parametrize(("item", "arrow_type", "value"), CASTS)
def test_a_cast_item_has_the_cast_s_type(servers: Servers, item: str, arrow_type: pa.DataType, value: Any) -> None:
    sql = f"SELECT {item} AS c FROM orders ORDER BY id LIMIT 1"
    assert flight_schema(servers.flight_port, sql).field("c").type == arrow_type
    table = flight_run(servers.flight_port, sql)
    assert table.schema.field("c").type == arrow_type
    assert table.column("c").to_pylist() == [value]


def test_a_month_bucket_cast_to_a_date(servers: Servers) -> None:
    table = flight_run(servers.flight_port, "SELECT CAST(date_trunc('month', ordered_at) AS DATE) AS m, "
                                            "SUM(revenue) AS s FROM orders GROUP BY 1 ORDER BY 1")
    assert table.schema.field("m").type == pa.date32()
    assert table.to_pylist() == [{"m": dt.date(2024, 1, 1), "s": 30.0}, {"m": dt.date(2024, 2, 1), "s": 70.0},
                                 {"m": dt.date(2024, 3, 1), "s": 50.0}]


@pytest.mark.parametrize(("sql", "said"), [
    ("SELECT bogus FROM orders", "bogus"),
    ("SELECT 1 FROM nope", "nope"),
    ("SELECT FROM WHERE", "FROM"),
    ("SELECT SUM(status) FROM orders", "status"),
], ids=["unknown column", "unknown relation", "not a statement", "aggregate not allowed"])
def test_a_refusal_is_an_invalid_argument(servers: Servers, sql: str, said: str) -> None:
    with pytest.raises(pa.ArrowInvalid, match=said) as raised:
        flight_run(servers.flight_port, sql)
    assert not isinstance(raised.value, pa.ArrowNotImplementedError)
