"""Comparisons do not chain.

Spec: models/semantic-model-documents › The native validity check agrees with upstream's validator (chained
comparisons in ``OSSIE_SQL_2026``); queries/expression-grammar › Comparisons do not chain (Mode B).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig
from slayer.core.syntax import Cmp, parse_expr
from tests._dev2243_fixtures import DS, STORAGES, dataset, document_text, error, field, make_storage, place_document
from tests._dev2394_fixtures import orders_metrics, orders_with_field, validity_errors
from tests.test_dev2394_validity import upstream_expression_errors

FIELD = "[SQL] Field 'orders.revenue' in model 'm' (OSSIE_SQL_2026): "
NO_CHAIN = "comparisons do not chain; parenthesize each comparison, as in (a = b) = c"
CHAINED = ["a = b = c", "FALSE = NULL IS NULL", "x NOT IN (1, 2) = TRUE", "x NOT BETWEEN 1 AND 2 = TRUE",
           "x IS NOT NULL = TRUE", "x = y NOT IN (1, 2)", "FALSE = NULL IS NULL AND (NULL IS NULL)",
           "a LIKE 'x' = TRUE", "x IN (1) IS NULL"]
SEPARATE = ["(a = b) = c", "FALSE = (NULL IS NULL)", "(x IS NOT NULL) = TRUE", "COALESCE(x > 0, y > 0)",
            "IF(x IS NULL, y IS NULL, FALSE)", "a = b AND b = c", "a > 0 OR b > 0"]
WINDOW_METRIC = "SUM(total_usd) OVER (PARTITION BY order_id > 0, customer_id > 0)"
CHAINED_DOC = document_text(datasets=[dataset("orders", primary_key=["order_id"], fields=[
    field("order_id"), field("amount", datatype="Float"), field("flagged", "amount > 1 = TRUE", datatype="Boolean")])])


def sql_errors(errors: list[str]) -> list[str]:
    return [e for e in errors if e.startswith("[SQL]")]


def entry(dialect: str, expression: str) -> dict[str, Any]:
    return {"nonportable_dialects": [{"dialect": dialect, "expression": expression}]}


# --------------------------------------------------------------------------- #
# The validity check (OSSIE_SQL_2026)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("expression", CHAINED)
def test_chained_comparisons_in_portable_sql_are_refused(expression: str) -> None:
    """Spec scenario: Chained comparisons in portable sql are refused."""
    assert sql_errors(validity_errors(orders_with_field(expression))) == [f"{FIELD}{NO_CHAIN}"]


@pytest.mark.parametrize("expression", SEPARATE)
def test_parenthesised_and_separate_comparisons_are_accepted(expression: str) -> None:
    """Spec scenario: Parenthesised and separate comparisons are accepted."""
    assert sql_errors(validity_errors(orders_with_field(expression))) == []


def test_comparisons_as_partition_keys_are_accepted() -> None:
    assert sql_errors(validity_errors(orders_metrics(revenue_total=WINDOW_METRIC))) == []


@pytest.mark.parametrize("dialect", ["DUCKDB", "POSTGRES", "OSSIE_SQL_2026"])
def test_a_chained_comparison_in_a_dialect_entry_is_accepted(dialect: str) -> None:
    """Spec scenario: A chained comparison in a dialect entry is accepted."""
    assert sql_errors(validity_errors(orders_with_field(entry(dialect, "a = b = c")))) == []


@pytest.fixture(scope="module")
def upstream_errors(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Expression → upstream's error for it (context ``ctx``), from one ``uv run``."""
    lines = [*CHAINED, *SEPARATE, WINDOW_METRIC]
    errors = upstream_expression_errors(lines, tmp=tmp_path_factory.mktemp("upstream_chains"))
    return dict(zip(lines, errors, strict=True))


@pytest.mark.parametrize("expression", CHAINED)
def test_a_chain_gets_upstreams_error(upstream_errors: dict[str, Any], expression: str) -> None:
    assert upstream_errors[expression] == f"[SQL] ctx: {NO_CHAIN}"


@pytest.mark.parametrize("expression", [*SEPARATE, WINDOW_METRIC])
def test_upstream_accepts_what_slayer_accepts(upstream_errors: dict[str, Any], expression: str) -> None:
    assert upstream_errors[expression] is None


# --------------------------------------------------------------------------- #
# At save as at load
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_saving_a_document_with_a_chained_comparison_is_refused(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    with pytest.raises(error("OssieDocumentInvalidError")) as info:
        await storage.save_semantic_model_text(data_source=DS, name="sales", text=CHAINED_DOC)
    assert "flagged" in str(info.value)
    assert "comparisons do not chain" in str(info.value)
    assert await storage.list_semantic_models(DS) == []


async def test_a_stored_document_with_a_chained_comparison_is_unloadable(tmp_path: Path) -> None:
    path = place_document(tmp_path, CHAINED_DOC, name="sales")
    storage = make_storage("yaml", tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    loaded, errs = await storage.load_datasets(data_source=DS)
    assert "orders" not in {d.name for d in loaded}
    causes = {e.name: e.cause_text for e in errs if e.kind == "semantic_model"}
    assert "flagged" in causes["sales"], causes
    assert "comparisons do not chain" in causes["sales"], causes
    assert path.read_text(encoding="utf-8") == CHAINED_DOC


# --------------------------------------------------------------------------- #
# Mode B
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("expression", ["a = b = c", "x IS NOT NULL = TRUE", "x NOT IN (1, 2) = TRUE",
                                        "x NOT BETWEEN 1 AND 2 = TRUE", "FALSE = NULL IS NULL", "x = y NOT IN (1, 2)"])
def test_a_chained_comparison_fails_at_parse_time(expression: str) -> None:
    """Spec scenario: A chained comparison is refused."""
    with pytest.raises(ValueError, match="chained comparisons are not supported"):
        parse_expr(expression)


@pytest.mark.parametrize("expression", ["(a = b) = c", "(x IS NOT NULL) = TRUE", "a = b AND b = c",
                                        "coalesce(x > 0, y > 0)"])
def test_parenthesised_comparisons_parse(expression: str) -> None:
    """Spec scenario: Parenthesised comparisons parse."""
    parse_expr(expression)


def test_a_parenthesised_comparison_is_a_boolean_operand() -> None:
    parsed = parse_expr("(a = b) = c")
    assert isinstance(parsed, Cmp)
    assert isinstance(parsed.left, Cmp)
