"""Shared engines, checks and accessors for the SLayer SQL tests.

Statements run over upstream's scott model (``scott_model``: ``emp``, ``dept``, ``salgrade``, ``pet``, ``bonus``) on
SQLite and DuckDB. Names the front end adds are reached through accessors, so a missing one fails only its own test.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any, Literal

import pytest
import pytest_asyncio

from slayer.core import errors, syntax
from slayer.core.models import SlayerDataset
from slayer.core.policy import SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import convert
from tests._ossie_gate import IN_PROCESS, logical_problem, multiset_problem
from tests._ossie_gate_fixtures import QUERY_DS as QUERY_DS
from tests._ossie_gate_fixtures import Table, file_provider, query_engine, query_fixture

Backend = Literal["sqlite", "duckdb"]
#: Engines live as long as their module, on one loop.
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")
SLAYER = "slayer"
OSSIE_L2 = "ossie-l2"
CONFORMANCES = (SLAYER, OSSIE_L2)

# The typed errors of ``slayer.core.errors`` the front end raises (all subclasses of BASE_ERROR).
BASE_ERROR = "SlayerSqlError"
#: Text that is not one statement; carries ``position``.
SYNTAX_ERROR = "SlayerSqlSyntaxError"
#: An unknown or ambiguous relation; carries ``name`` and ``candidates``.
RELATION_ERROR = "SlayerSqlRelationError"
#: An unknown or ambiguous column, or an ordinal outside the select list; carries ``name`` and ``candidates``.
COLUMN_ERROR = "SlayerSqlColumnError"
#: A use of a measure with no meaning; carries ``construct``, ``clause`` and ``hint``.
MEASURE_ERROR = "MeasureTypeError"
#: A statement accepted only under ``slayer``; carries ``construct``, ``clause`` and ``hint``.
OSSIE_L2_ERROR = "OssieL2RefusalError"
#: A form a later change lowers, or a correlation not yet decorrelated; carries ``construct``.
UNSUPPORTED_ERROR = "UnsupportedSlayerSqlError"
#: Set-operation inputs whose column counts or types do not match; carries ``construct`` (the operator) and
#: ``position`` (1-based column, or None for a count mismatch).
SET_OPERATION_ERROR = "SetOperationError"
#: ``GROUPING(…)`` over a non-key; carries ``construct``.
GROUPING_ERROR = "GroupingSetError"
#: A scalar subquery that does not return one column; carries ``construct``.
SUBQUERY_ERROR = "SubqueryShapeError"
#: A scalar subquery returning more than one row for an outer row (raised after reading); carries ``construct``.
CARDINALITY_ERROR = "SubqueryCardinalityError"


def error(name: str) -> type[Exception]:
    return getattr(errors, name)


def parse_statement(text: str) -> Any:
    """The statement tree ``core.syntax`` reads from ``text``."""
    return getattr(syntax, "parse_statement")(text)


# --------------------------------------------------------------------------- #
# Engines
# --------------------------------------------------------------------------- #
@contextlib.asynccontextmanager
async def scott_engine(backend: Backend, base: Path, *, tables: Sequence[Table] | None = None,
                       documents: Sequence[str] = (), datasets: Sequence[SlayerDataset] = (),
                       policy: SessionPolicy | None = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the scott model on ``backend``; ``tables`` replaces or adds to scott's by name."""
    seeded = {(t.schema_name, t.name): t for t in (*query_fixture(), *(tables or ()))}
    provider = file_provider(backend, base / "db", list(seeded.values()))
    async with query_engine(provider, base / "engine", documents=documents, datasets=datasets,
                            policy=policy) as engine:
        yield engine


def scott_fixtures() -> tuple[Any, Any]:
    """Module fixtures ``backend`` (each in-process engine) and ``scott`` (the scott engine on it)."""

    @pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
    def backend(request: pytest.FixtureRequest) -> str:
        return request.param

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name="scott")
    async def scott(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with scott_engine(backend, tmp_path_factory.mktemp(f"scott_{backend}")) as engine:
            yield engine

    return backend, scott


# --------------------------------------------------------------------------- #
# Running and checking
# --------------------------------------------------------------------------- #
async def run(engine: SlayerQueryEngine, text: str, *, conformance: str = SLAYER, **kwargs: Any) -> SlayerResponse:
    """``text`` through ``execute_slayer_sql``; the default conformance passes no argument."""
    execute = getattr(engine, "execute_slayer_sql")
    if conformance == SLAYER:
        return await execute(text, **kwargs)
    return await execute(text, conformance=conformance, **kwargs)


async def converted(engine: SlayerQueryEngine, text: str, *, conformance: str = SLAYER) -> list[dict[str, Any]]:
    """``text``'s native query objects, stages first, each as its ``model_dump(mode="json", exclude_none=True)``."""
    conversion = await convert(engine, text, conformance=conformance, data_source=None)
    return [SlayerQuery.model_validate(q).model_dump(mode="json", exclude_none=True) for q in conversion.queries]


def result_rows(response: SlayerResponse) -> list[tuple[Any, ...]]:
    return [tuple(row[column] for column in response.columns) for row in response.data]


def assert_rows(response: SlayerResponse, want: Sequence[Sequence[Any]], *, backend: str,
                ordered: bool = True) -> None:
    """The response's rows are ``want`` by logical type: in order, or as a multiset."""
    got = result_rows(response)
    if not ordered:
        problem = multiset_problem(got, want, engine=backend)
        assert problem is None, f"{problem}\n{response.sql}"
        return
    assert len(got) == len(want), f"expected {list(want)}, got {got}\n{response.sql}"
    for row, expected in zip(got, want):
        assert len(row) == len(expected), f"expected {list(want)}, got {got}"
        for cell, value in zip(row, expected):
            problem = logical_problem(cell, value, engine=backend)
            assert problem is None, f"{problem}: expected {list(want)}, got {got}\n{response.sql}"


def seal_database(patch: pytest.MonkeyPatch) -> None:
    """Any statement, plan or type probe sent to a database from now on fails the test."""

    async def _reached(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a statement reached the database")

    for method in ("execute", "explain", "get_result_column_types"):
        patch.setattr(SlayerSQLClient, method, _reached)


async def refused(engine: SlayerQueryEngine, text: str, name: str, *, conformance: str = SLAYER,
                  **kwargs: Any) -> Any:
    """``text`` fails with typed error ``name`` before any database is read; returns the error."""
    expected = error(name)
    assert issubclass(expected, error(BASE_ERROR))
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(expected) as raised:
            await run(engine, text, conformance=conformance, **kwargs)
    return raised.value
