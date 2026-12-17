"""Golden SQL for the seven ordered transforms under a general order; mechanics in ``tests/_golden_harness.py``."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.query import SlayerQuery
from tests._golden_harness import bind_golden_tests, record_raise
from tests._ordered_transforms_fixtures import AMOUNT, PARETO, STREAK, generate, pareto_query, size_query

GOLDEN_PATH = Path(__file__).parent / "golden" / "ordered_transforms_sql_baseline.json"

DIALECTS = ["postgres", "sqlite", "duckdb", "tsql", "bigquery"]

# ``<case_id>::<dialect>`` -> why this entry is allowed to change right now; empty in every committed state.
ALLOWED_DELTAS: dict[str, str] = {}


def _cases() -> dict[str, SlayerQuery]:
    """The matrix. Keys are stable ids — renaming one is a golden change."""
    return {
        "size/cumsum": size_query(f"cumsum({AMOUNT}, order_by=sales.size)"),
        "size/cumsum_desc_nulls_last": size_query(f"cumsum({AMOUNT}, order_by=sales.size DESC NULLS LAST)"),
        "size/cumsum_whole_result": size_query(f"cumsum({AMOUNT}, order_by=sales.size, partition_by=[])"),
        "size/lag": size_query(f"lag({AMOUNT}, order_by=sales.size)"),
        "size/lead": size_query(f"lead({AMOUNT}, 2, order_by=sales.size)"),
        "size/time_shift": size_query(f"time_shift({AMOUNT}, -1, order_by=sales.size)"),
        "size/change": size_query(f"change({AMOUNT}, order_by=sales.size)"),
        "size/change_pct": size_query(f"change_pct({AMOUNT}, order_by=sales.size)"),
        "size/consecutive_periods": size_query(STREAK),
        "pareto/cumsum": pareto_query(PARETO),
    }


async def _generate_one(query: SlayerQuery, dialect: str):
    """Emitted SQL, or a structured record of the raised error."""
    try:
        return await generate(query, dialect=dialect)
    except Exception as exc:  # noqa: BLE001 — the exception itself is contract
        return record_raise(exc)


bind_golden_tests(
    namespace=globals(),
    golden_path=GOLDEN_PATH,
    cases=_cases,
    dialects=DIALECTS,
    allowed=ALLOWED_DELTAS,
    generate_one=_generate_one,
)


@pytest.mark.parametrize("case_id", sorted(_cases()))
@pytest.mark.parametrize("dialect", DIALECTS)
def test_every_case_renders_a_window(case_id: str, dialect: str) -> None:
    sql = asyncio.run(_generate_one(_cases()[case_id], dialect))
    assert isinstance(sql, str), sql
    assert sqlglot.parse_one(sql, dialect=dialect).find(exp.Window) is not None, sql
