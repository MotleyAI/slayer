"""A mistake the rewritten texts no longer warn about is answered by an error naming the fix, in both languages.

Spec: mcp/flavours › A removed caveat is answered by its error.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from tests._mcp_flavours import FLAVOURS, flavoured_server
from tests._slayer_sql_surfaces import open_store, scott_store

#: (mistake, query object, statement, tokens the error names)
CAVEATS = [
    pytest.param(
        {"population": "emp", "metrics": ["sum(emp.sal, window='3 months')"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "month"}]},
        "SELECT date_trunc('month', emp.hiredate) AS m, SUM(emp.sal, window='3 months') AS s FROM emp GROUP BY 1",
        ("3 months", "90d"), id="window-duration-in-words"),
    pytest.param(
        {"population": "emp", "metrics": ["rank(sum(emp.sal))"], "dimensions": ["emp.job"]},
        "SELECT emp.job, rank(SUM(emp.sal)) AS r FROM emp GROUP BY 1",
        ("direction='asc'", "direction='desc'"), id="rank-without-direction"),
]


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("caveat_scott")
    asyncio.run(scott_store(base))
    return base


async def _error(base: Path, flavour: str, **arguments: object) -> str:
    server = flavoured_server(open_store(base), flavor=flavour)
    try:
        with pytest.raises(ToolError) as raised:
            await server.call_tool(name="query", arguments=arguments)
    finally:
        await getattr(server, "_slayer_engine").aclose()
    return str(raised.value)


@pytest.mark.parametrize("flavour", FLAVOURS)
@pytest.mark.parametrize(("query_object", "statement", "named"), CAVEATS)
async def test_the_mistake_is_answered_by_its_error(scott_base: Path, flavour: str, query_object: dict,
                                                    statement: str, named: tuple[str, ...]) -> None:
    messages = [await _error(scott_base, flavour, sql=statement)]
    if flavour == "json":  # a SQL-flavour server takes no query object
        messages.append(await _error(scott_base, flavour, query=query_object))
    for message in messages:
        for token in named:
            assert token in message, (token, message)
