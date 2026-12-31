"""Spec: lang/measures › An ordinary aggregate over rows a join may have repeated is warned: a to-one path."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from tests._mcp_results import text_blocks
from tests._repeated_rows import SELF_JOIN_ON, assert_names, assert_one, warning_text
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, run, scott_fixtures
from tests._slayer_sql_shop import shop_engine
from tests._slayer_sql_surfaces import deprecations
from tests._statement_warning_fixtures import place_problems

backend, scott = scott_fixtures()

PATH_SUM = "SUM(dept.deptno)"
ONE_RELATION = f"SELECT {PATH_SUM} AS s, MAX(dept.deptno) AS m FROM scott_model.emp"
SETTING = "native_names"
SHOP_SUM = "SUM(customers.id * 1)"
SHOP_STATEMENT = f"SELECT {SHOP_SUM} AS s FROM orders"
SHOP_TEXTS = (SHOP_SUM, f"AGG({SHOP_SUM})")

def _names_path(warning: Any, *, path: str, aggregate: str) -> bool:
    """Whether ``warning`` names ``path`` outside the aggregate it quotes."""
    rest = re.sub(re.escape(aggregate), "", warning_text(warning), flags=re.IGNORECASE)
    return re.search(rf"(?<!\w){re.escape(path)}(?!\w|\.\w)", rest) is not None


def _of_the_setting(warnings: Any) -> list[Any]:
    return [w for w in deprecations(warnings) if SETTING in warning_text(w)]


@MODULE_LOOP
async def test_a_path_in_a_from_of_one_relation(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, ONE_RELATION)
    assert_rows(response, [(310, 30)], backend=backend)
    warning = assert_one(response.warnings, texts=(PATH_SUM, f"AGG({PATH_SUM})"))
    assert _names_path(warning, path="dept", aggregate=PATH_SUM), warning_text(warning)
    assert place_problems(warning, names=["s"]) == []


@MODULE_LOOP
@pytest.mark.parametrize(("text", "rows"), [
    (f"SELECT e.job, sum(m.sal) AS n FROM scott_model.emp e JOIN scott_model.emp m ON {SELF_JOIN_ON} "
     "GROUP BY 1 ORDER BY 1", [("ANALYST", 5950), ("CLERK", 11300), ("MANAGER", 15000), ("SALESMAN", 11400)]),
    ("SELECT sum(dept.deptno) AS s FROM scott_model.emp", [(310,)]),
], ids=["a written join", "a path"])
async def test_native_names_changes_no_value(scott: SlayerQueryEngine, backend: str, text: str,
                                             rows: list[tuple[Any, ...]]) -> None:
    plain = await run(scott, text)
    flagged = await run(scott, f"{text} WITH ({SETTING} = TRUE)")
    assert_rows(plain, rows, backend=backend)
    assert_rows(flagged, rows, backend=backend)
    assert _of_the_setting(plain.warnings) == []
    assert len(_of_the_setting(flagged.warnings)) == 1, [warning_text(w) for w in flagged.warnings]


# --------------------------------------------------------------------------- #
# Every output format
# --------------------------------------------------------------------------- #
@pytest_asyncio.fixture(scope="module", loop_scope="module", name="store")
async def store_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[Any]:
    async with shop_engine(tmp_path_factory.mktemp(f"shop_{backend}"), backend=backend) as engine:
        yield engine.storage


@MODULE_LOOP
@pytest.mark.parametrize("fmt", ["json", "markdown"])
async def test_the_mcp_query_tool_carries_the_path_warning(store: Any, fmt: str) -> None:
    server = create_mcp_server(storage=store, _seed_help=False)
    reply = await server.call_tool(name="query", arguments={"sql": SHOP_STATEMENT, "format": fmt})
    text = "\n".join(block.text for block in text_blocks(reply))
    if fmt == "json":
        payload = json.loads(text)
        assert isinstance(payload, dict), text
        assert_one(payload.get("warnings"), texts=(*SHOP_TEXTS, "select item 's'"))
    else:
        assert_names({"reply": text}, texts=SHOP_TEXTS)


@MODULE_LOOP
async def test_rest_carries_the_path_warning(store: Any) -> None:
    with TestClient(create_app(storage=store)) as client:
        response = client.post("/sql", json={"sql": SHOP_STATEMENT})
    assert response.status_code == 200, response.text
    assert_one(response.json().get("warnings"), texts=(*SHOP_TEXTS, "select item 's'"))
