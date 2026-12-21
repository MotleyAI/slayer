"""The test process removes DuckDB 2.0.1's removed relation methods on every DuckDB version."""

from __future__ import annotations

from collections.abc import Generator
from operator import methodcaller

import duckdb
import pytest

REMOVED = ["fetchone", "fetchmany", "fetch_df_chunk", "execute"]


@pytest.fixture
def connection() -> Generator[duckdb.DuckDBPyConnection, None, None]:
    with duckdb.connect() as conn:
        yield conn


@pytest.mark.parametrize("method", REMOVED)
def test_a_removed_relation_method_raises(connection: duckdb.DuckDBPyConnection, method: str) -> None:
    relation = connection.sql("SELECT 1")
    read = methodcaller(method)
    with pytest.raises(AttributeError, match=rf"no longer have {method}\(\)"):
        read(relation)


def test_cursor_reads_still_work(connection: duckdb.DuckDBPyConnection) -> None:
    assert connection.execute("SELECT 1").fetchone() == (1,)
    assert connection.execute("SELECT 1").fetchmany(1) == [(1,)]


def test_the_portable_relation_reads_work(connection: duckdb.DuckDBPyConnection) -> None:
    relation = connection.sql("SELECT * FROM range(3) AS t(x)")
    assert relation.fetchall() == [(0,), (1,), (2,)]
    assert relation.limit(1).fetchall() == [(0,)]
    assert relation.limit(2).fetchall() == [(0,), (1,)]
    assert relation.limit(2).df()["x"].tolist() == [0, 1]
