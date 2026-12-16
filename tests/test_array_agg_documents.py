"""``ARRAY_AGG`` in Ossie documents and under strict conformance.

Spec: aggregations/array-agg › ARRAY_AGG returns SQL's value, Strict conformance refuses ARRAY_AGG;
models/semantic-model-documents › Every construct the 1.x importer converted keeps its meaning natively.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
import yaml

from slayer.core.errors import OssieL2RefusalError, OssieQueryError, SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._array_agg_fixtures import (
    DOCUMENT, ansi_metric, import_problems, imported_orders, multiset, orders_document, orders_engine,
)
from tests._dev2217_fixtures import STRICT
from tests._dev2243_fixtures import DS, metric

#: Every ``ARRAY_AGG`` form strict conformance refuses: Mode B over ``orders`` and as a statement writes it.
STRICT_FORMS = {
    "plain": ("ARRAY_AGG(orders.status)", "ARRAY_AGG(status)"),
    "distinct": ("ARRAY_AGG(DISTINCT orders.status)", "ARRAY_AGG(DISTINCT status)"),
    "order-by": ("ARRAY_AGG(orders.status ORDER BY orders.placed)", "ARRAY_AGG(status ORDER BY placed)"),
    "filter": ("ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 1)",
               "ARRAY_AGG(status) FILTER (WHERE amount > 1)"),
    "over": ("ARRAY_AGG(orders.status) OVER (PARTITION BY orders.region)",
             "ARRAY_AGG(status) OVER (PARTITION BY region)"),
}
#: Document metric texts the default validity check admits.
DOCUMENT_FORMS = {
    "distinct": "ARRAY_AGG(DISTINCT status)",
    "plain": "ARRAY_AGG(status)",
    "order-by": "ARRAY_AGG(status ORDER BY placed)",
    "filter": "ARRAY_AGG(status) FILTER (WHERE amount > 1)",
}
DISTINCT = "ARRAY_AGG(DISTINCT status)"


@pytest.fixture(scope="module")
async def engine() -> AsyncGenerator[SlayerQueryEngine]:
    async with orders_engine() as e:
        yield e


def assert_not_an_ossie_function(reason: str) -> None:
    """``reason`` refuses ``ARRAY_AGG`` as a function Ossie does not define, not as a parse or spelling problem."""
    low = reason.lower()
    assert "array_agg" in low, reason
    assert "function" in low, reason
    assert "does not parse" not in low, reason
    assert "syntax" not in low, reason


# --------------------------------------------------------------------------- #
# Strict conformance refuses every form
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("form", STRICT_FORMS)
async def test_an_ossie_l3_filter_refuses_array_agg(engine: SlayerQueryEngine, form: str) -> None:
    """Spec: Refused under strict conformance."""
    query = {"dimensions": ["orders.region"], "filters": [f"{STRICT_FORMS[form][0]} IS NOT NULL"]}
    with pytest.raises(OssieQueryError) as refused:
        await engine.execute(query, conformance=STRICT)
    assert refused.value.code == "E_INVALID_QUERY", refused.value
    assert_not_an_ossie_function(str(refused.value))


@pytest.mark.parametrize("form", STRICT_FORMS)
@pytest.mark.parametrize("clause", ["SELECT {a} AS s FROM orders",
                                    "SELECT region FROM orders GROUP BY region HAVING {a} IS NOT NULL"],
                         ids=["select", "having"])
async def test_an_ossie_l2_statement_refuses_array_agg(engine: SlayerQueryEngine, form: str, clause: str) -> None:
    """Spec: Refused under strict conformance."""
    statement = clause.format(a=STRICT_FORMS[form][1])
    with pytest.raises(OssieL2RefusalError) as refused:
        await engine.execute_slayer_sql(statement, conformance="ossie-l2")
    assert_not_an_ossie_function(str(refused.value).replace(refused.value.construct, ""))


@pytest.mark.parametrize("form", DOCUMENT_FORMS)
async def test_a_document_with_array_agg_is_valid_by_default(tmp_path: Path, form: str) -> None:
    """Spec: Valid in a document under the default conformance."""
    text = orders_document(metric("statuses", DOCUMENT_FORMS[form]))
    async with imported_orders(tmp_path, backend="duckdb", text=text) as (eng, result):
        assert import_problems(result) == []
        assert await eng.storage.get_semantic_model_text(DOCUMENT, DS) == text
        await eng.storage.save_semantic_model_text(data_source=DS, name=DOCUMENT, text=text)
        loaded = await eng.storage.get_dataset("orders", DS)
        assert loaded is not None
        assert [m.name for m in loaded.metrics] == ["statuses"]


# --------------------------------------------------------------------------- #
# A document's ARRAY_AGG returns SQL's value
# --------------------------------------------------------------------------- #
async def test_portable_and_ansi_sql_metrics_return_sql_value(tmp_path: Path) -> None:
    """Spec: The same text in an Ossie document."""
    text = orders_document(metric("statuses", DISTINCT), ansi_metric("ansi_statuses", DISTINCT))
    async with imported_orders(tmp_path, backend="duckdb", text=text) as (eng, result):
        assert import_problems(result) == []
        resp = await eng.execute({"population": "orders", "dimensions": [{"field": "orders.region", "alias": "r"}],
                                  "metrics": [{"metric": "orders.statuses", "alias": "s"},
                                              {"metric": "orders.ansi_statuses", "alias": "a"}]})
        got = {r["r"]: (multiset(r["s"]), multiset(r["a"])) for r in resp.data}
        assert got == {"N": (["open", "paid", None], ["open", "paid", None]), "S": (["zzz"], ["zzz"])}, resp.sql
        assert await eng.storage.get_semantic_model_text(DOCUMENT, DS) == text


async def test_a_fresh_document_array_agg_distinct_keeps_sql_meaning_on_duckdb(tmp_path: Path) -> None:
    """Spec: ARRAY_AGG DISTINCT keeps SQL's meaning."""
    text = orders_document(metric("statuses", DISTINCT), with_regions=True)
    assert yaml.safe_load(text)["datasets"][0]["metrics"][0]["expression"] == {"sql": DISTINCT}
    async with imported_orders(tmp_path, backend="duckdb", text=text) as (eng, result):
        assert import_problems(result) == []
        whole = await eng.execute({"population": "orders", "metrics": [{"metric": "orders.statuses", "alias": "s"}],
                                   "filters": ["orders.region = 'N'"]})
        assert multiset(whole.data[0]["s"]) == ["open", "paid", None], whole.sql
        # W has no orders: no input rows.
        grouped = await eng.execute({"population": "regions",
                                     "dimensions": [{"field": "regions.code", "alias": "r"}],
                                     "metrics": [{"metric": "orders.statuses", "alias": "s"}]})
        got = {r["r"]: multiset(r["s"]) for r in grouped.data}
        assert got == {"N": ["open", "paid", None], "S": ["zzz"], "W": None}, grouped.sql


@pytest.mark.parametrize("which", ["portable", "ansi"])
async def test_a_fresh_document_array_agg_is_refused_on_sqlite(tmp_path: Path, which: str) -> None:
    """Spec: ARRAY_AGG DISTINCT keeps SQL's meaning."""
    text = orders_document(metric("statuses", DISTINCT) if which == "portable" else ansi_metric("statuses", DISTINCT))
    async with imported_orders(tmp_path, backend="sqlite", text=text) as (eng, _):
        with pytest.raises(SlayerError) as refused:
            await eng.execute({"population": "orders", "metrics": [{"metric": "orders.statuses", "alias": "s"}]})
    message = str(refused.value)
    assert "array_agg" in message.lower(), message
    assert "SQLite" in message, message
    assert re.search(r"collect\((orders\.)?status\)", message), message
