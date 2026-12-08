"""Spec: facade/statements › upstream's Layer 2 query cases through the Postgres wire on DuckDB, under each
conformance, with the state the gate declares for them through ``execute_slayer_sql``."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from pydantic import BaseModel

import tests._ossie_gate_suite as suite
from slayer.core.errors import SlayerError
from tests._ossie_gate import mark_cell
from tests._wire_fixtures import Servers, pg_run, scott_servers

#: SQLSTATEs a refused statement carries (``facade/statements`` › Errors carry a SQLSTATE by error type).
REFUSALS = frozenset({"42601", "42P01", "42P09", "42703", "42702", "42804", "21000", "22023", "0A000", "42000"})


class WireRefusal(SlayerError):
    """A statement the server refused with one of ``REFUSALS``."""


class WireResponse(BaseModel):
    columns: list[str]
    data: list[dict[str, Any]]
    sql: str


class WireEngine:
    """The shape ``check_query_case`` runs a case through, over a psycopg connection."""

    def __init__(self, port: int) -> None:
        self.port = port

    async def execute_slayer_sql(self, text: str, *, conformance: str) -> WireResponse:
        try:
            result = pg_run(self.port, text, conformance=conformance)
        except psycopg.Error as failure:
            if failure.sqlstate not in REFUSALS:
                raise  # a crash or a database error is no refusal
            raise WireRefusal(f"{failure.sqlstate}: {failure}") from failure
        assert len(set(result.columns)) == len(result.columns), result.columns
        return WireResponse(columns=result.columns, data=[dict(zip(result.columns, row)) for row in result.rows],
                            sql=text)


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with scott_servers(tmp_path_factory.mktemp("wire_cases"), documents=suite.inline_query_models()) as running:
        yield running


@pytest.mark.parametrize("conformance", suite.QUERY_CONFORMANCES)
@pytest.mark.parametrize("case", suite.query_cases(), ids=lambda c: c.name)
async def test_query_case_over_the_postgres_wire(request: pytest.FixtureRequest, servers: Servers,
                                                 case: suite.QueryCase, conformance: str) -> None:
    mark_cell(request, suite.query_case_state(case.name, "duckdb"))
    await suite.check_query_case(WireEngine(servers.pg_port), case, conformance=conformance)


async def test_a_failure_that_is_no_refusal_does_not_pass_an_error_case(monkeypatch: pytest.MonkeyPatch) -> None:
    """The adapter turns only a refusal SQLSTATE into the error an error case expects."""
    monkeypatch.setattr("tests.test_wire_query_cases.pg_run", _crash)
    unreachable = WireEngine(0)
    with pytest.raises(psycopg.Error) as raised:
        await unreachable.execute_slayer_sql("SELECT 1", conformance="slayer")
    assert not isinstance(raised.value, SlayerError)


def _crash(*_args: Any, **_kwargs: Any) -> Any:
    raise psycopg.errors.InternalError_("server crashed")
