"""The deprecated key ``native_names``: accepted, without effect, with a warning naming what it used to change.

Spec: lang/extensions › Trailing settings set a query's settings (The deprecated key; The warning names what the key
used to change). A stored statement carrying the key is shown with the stale-statement warning.
"""

from __future__ import annotations

import json
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import DistinctDimensionValuesError
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._slayer_sql_fixtures import (
    BASE_ERROR, MODULE_LOOP, SYNTAX_ERROR, assert_rows, error, refused, result_rows, run, scott_fixtures,
)
from tests._slayer_sql_shop import shop_engine
from tests._slayer_sql_surfaces import open_store, scott_store
from tests._statement_warning_fixtures import INTERNAL_TERM, QUERY_OBJECT_KEYS, STAGE_INDEX
from tests.test_statement_inputs import LEARNING, save_on
from tests.test_stored_statements import (
    DATASET, MEMORY, hit, inspect_dataset, make_dataset, markdown_warnings, memory_row, on_mcp, statement_warnings,
    stored,
)

backend, scott = scott_fixtures()

KEY = "native_names"
FLAG = f"WITH ({KEY} = TRUE)"
BY_DEPT = "SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1"
#: Shop statements the key read differently, each ending in its settings.
PLACEHOLDER_IN_A_STRING = "SELECT COUNT(*) AS n FROM orders WHERE status = '{s}' WITH (variables = (s = 'paid'))"
#: ``amount`` is a column of ``orders`` and a select alias.
CAPTURED_NAME = "SELECT customer_id AS amount, COUNT(*) AS n FROM orders GROUP BY amount WITH (time_zone = 'UTC')"
AGGREGATE_OVER_A_PATH = f"SELECT sum(customers.id * 1) AS s FROM orders {FLAG}"
#: A statement saved while the key was read, and the query it was stored as: ``sal`` is the grouping key's alias.
STORED_STATEMENT = f"SELECT emp.deptno AS sal, count(*) AS n FROM emp GROUP BY sal {FLAG}"
STORED_QUERY = {"population": "emp", "dimensions": [{"field": "emp.deptno", "alias": "sal"}],
                "metrics": [{"metric": "count(*)", "alias": "n"}]}


def _flagged(text: str) -> str:
    """``text``, which ends in its settings, carrying the key too."""
    return f"{text.removesuffix(')')}, {KEY} = TRUE)"


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def _shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp("shop")) as engine:
        yield engine


def _shown(warning: Any) -> str:
    """What a reader sees of ``warning``: its sentence and its place."""
    return f"{warning.human_message()} {getattr(warning, 'location', None) or ''}"


def _key_warnings(response: SlayerResponse) -> list[str]:
    """The text of each warning of ``response`` naming the key."""
    return [_shown(w) for w in response.warnings or [] if KEY in _shown(w)]


async def _key_warning(engine: SlayerQueryEngine, text: str) -> str:
    """The one warning naming the key that ``text`` runs with."""
    found = _key_warnings(await run(engine, text))
    assert len(found) == 1, found
    return found[0]


def _names(text: str, written: str, *, outside: tuple[str, str] = ("", "")) -> bool:
    """Whether ``text`` holds ``written`` somewhere not wrapped in ``outside``."""
    before, after = (re.escape(part) for part in outside)
    pattern = (f"(?<!{before})" if before else "") + re.escape(written) + (f"(?!{after})" if after else "")
    return re.search(pattern, text) is not None


def _query_object_terms(text: str) -> list[str]:
    return [m.group(0) for pattern in (INTERNAL_TERM, QUERY_OBJECT_KEYS, STAGE_INDEX) for m in pattern.finditer(text)]


# --------------------------------------------------------------------------- #
# The deprecated key
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_deprecated_key_returns_the_same_rows(scott: SlayerQueryEngine, backend: str) -> None:
    """Spec scenario: The deprecated key."""
    want = [(20, 10875), (30, 9400)]
    assert_rows(await run(scott, BY_DEPT), want, backend=backend)
    assert_rows(await run(scott, f"{BY_DEPT} {FLAG}"), want, backend=backend)


@MODULE_LOOP
async def test_the_deprecated_key_adds_one_warning(scott: SlayerQueryEngine) -> None:
    """Spec scenario: The deprecated key."""
    assert _key_warnings(await run(scott, BY_DEPT)) == []
    assert "3.0" in await _key_warning(scott, f"{BY_DEPT} {FLAG}")


@MODULE_LOOP
async def test_the_deprecated_key_takes_a_boolean(scott: SlayerQueryEngine) -> None:
    """Spec scenario: The deprecated key."""
    raised = await refused(scott, f"{BY_DEPT} WITH ({KEY} = 'yes')", BASE_ERROR)
    assert not isinstance(raised, error(SYNTAX_ERROR)), raised
    assert KEY in str(raised)


@MODULE_LOOP
@pytest.mark.parametrize("text", [PLACEHOLDER_IN_A_STRING, CAPTURED_NAME], ids=["placeholder in a string", "captured name"])
async def test_the_deprecated_key_changes_no_result(shop: SlayerQueryEngine, text: str) -> None:
    plain, flagged = await run(shop, text), await run(shop, _flagged(text))
    assert result_rows(plain)
    assert (flagged.columns, sorted(result_rows(flagged), key=repr)) == (
        plain.columns, sorted(result_rows(plain), key=repr))


@MODULE_LOOP
async def test_the_deprecated_key_set_to_false_warns_too(scott: SlayerQueryEngine) -> None:
    assert "3.0" in await _key_warning(scott, f"{BY_DEPT} WITH ({KEY} = FALSE)")


# --------------------------------------------------------------------------- #
# The warning names what the key used to change
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_warning_names_a_placeholder_in_a_string(shop: SlayerQueryEngine) -> None:
    """Spec scenario: The warning names what the key used to change."""
    warning = await _key_warning(shop, _flagged(PLACEHOLDER_IN_A_STRING))
    assert "'{s}'" in warning, warning
    assert _names(warning, "{s}", outside=("'", "'")), warning
    assert _query_object_terms(warning) == [], warning


@MODULE_LOOP
async def test_a_plain_aggregate_over_a_path_is_refused_with_the_key_too(shop: SlayerQueryEngine) -> None:
    """Spec scenario: The warning names what the key used to change."""
    with pytest.raises(DistinctDimensionValuesError) as raised:
        await run(shop, AGGREGATE_OVER_A_PATH)
    assert "AGG(sum(customers.id * 1))" in (raised.value.suggestion or ""), raised.value


@MODULE_LOOP
async def test_the_warning_names_a_name_a_column_captures(shop: SlayerQueryEngine) -> None:
    warning = await _key_warning(shop, _flagged(CAPTURED_NAME))
    assert _names(warning, "amount"), warning
    assert _query_object_terms(warning) == [], warning


@MODULE_LOOP
async def test_a_statement_holding_none_of_them_names_none(shop: SlayerQueryEngine) -> None:
    warning = await _key_warning(shop, f"SELECT status, COUNT(*) AS n FROM orders GROUP BY 1 {FLAG}")
    assert "3.0" in warning
    assert "AGG(" not in warning, warning
    assert "{" not in warning, warning


# --------------------------------------------------------------------------- #
# A stored statement carrying the key
# --------------------------------------------------------------------------- #
async def test_a_stored_dataset_statement_carrying_the_key_is_shown_with_a_warning(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    await scott_store(tmp_path)
    created = await make_dataset("mcp json", tmp_path, monkeypatch, query=STORED_QUERY)
    assert created.ok, created.text
    dataset = await stored(tmp_path)
    await open_store(tmp_path).save_dataset(dataset.model_copy(update={"source_statement": STORED_STATEMENT}),
                                            _validate=False)
    markdown, payload = await inspect_dataset(tmp_path)
    assert payload["backing_query"]["sql"] == STORED_STATEMENT
    for warnings in (payload["warnings"], markdown_warnings(markdown)):
        (warning,) = statement_warnings(warnings)
        assert DATASET in warning


async def test_a_stored_memory_statement_carrying_the_key_is_found_with_a_warning(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    await scott_store(tmp_path)
    saved = await save_on("mcp json", tmp_path, monkeypatch, linked=STORED_QUERY, id=MEMORY)
    assert saved.ok, saved.text
    row = await memory_row(tmp_path)
    await open_store(tmp_path).save_memory(id=MEMORY, learning=row.learning, entities=row.entities, query=row.query,
                                           query_statement=STORED_STATEMENT)
    found = json.loads(await on_mcp(tmp_path, "sql", "search", question=LEARNING, kinds=["memory"]))
    assert hit(found["results"])["query"] == STORED_STATEMENT
    (warning,) = statement_warnings(found["warnings"])
    assert MEMORY in warning
