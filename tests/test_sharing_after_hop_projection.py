"""Relations are compared as the built statement holds them (spec: sql/statement-assembly › Relations equal only once
an untrusted hop is read through its distinct projection)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.sql import generator
from slayer.sql.untrusted_projection import mark_untrusted
from tests._dev2541_fixtures import plan_and_render, twins
from tests._slayer_sql_shop import shop_engine

_BODY = ("SELECT orders.status AS status, SUM(orders.amount) AS s FROM orders AS orders "
         "JOIN customers AS buyer ON orders.customer_id = buyer.id WHERE {where} GROUP BY orders.status")
_A, _B, _MATCHED = "orders.amount > 10", "orders.status <> 'void'", "NOT buyer.id IS NULL"


def _pair() -> exp.Select:
    """Two CTEs whose WHEREs nest differently; projecting the marked hop takes ``_MATCHED`` inside and flattens both."""
    statement = sqlglot.parse_one(
        f"WITH p1 AS ({_BODY.format(where=f'({_A} AND {_B}) AND {_MATCHED}')}), "
        f"p2 AS ({_BODY.format(where=f'{_A} AND {_B} AND {_MATCHED}')}) "
        "SELECT p1.status AS status, p1.s AS s, p2.s AS t FROM p1 JOIN p2 ON p1.status = p2.status")
    assert isinstance(statement, exp.Select)
    for table in statement.find_all(exp.Table):
        if table.name == "customers":
            mark_untrusted(table)
    return statement


STAGES: dict[str, Any] = {
    "single stage": {"population": "orders", "dimensions": ["orders.status"]},
    "multi stage": [{"name": "s", "population": "orders", "dimensions": ["orders.status"],
                     "metrics": [{"metric": "sum(orders.amount)", "alias": "t"}]},
                    {"population": "s", "dimensions": ["s.status"]}],
}


@pytest.mark.parametrize("shape", sorted(STAGES))
async def test_two_entries_equal_after_projection_are_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shape: str,
) -> None:
    async with shop_engine(tmp_path, backend="duckdb") as engine:
        rendered = await plan_and_render(engine, STAGES[shape])
    root = rendered.planned_list[-1]
    build = generator.SQLGenerator._build_from_planned

    def root_is_the_pair(self: generator.SQLGenerator, planned: Any, **kw: Any) -> exp.Select:
        return _pair() if planned is root else build(self, planned, **kw)

    monkeypatch.setattr(generator.SQLGenerator, "_build_from_planned", root_is_the_pair)
    statement = generator.build_planned_statement(rendered.planned_list, bundle=rendered.bundle,
                                                  dialect="duckdb").statement
    assert twins(statement) == []
    assert [c.alias for c in statement.find_all(exp.CTE) if c.alias in ("p1", "p2")] == ["p1"]
    # The final select reads the survivor; ``p2`` may stay only as a range alias.
    assert "p2" not in {t.name for t in statement.find_all(exp.Table)}
    assert sqlglot.parse_one(statement.sql(dialect="duckdb"), read="duckdb") is not None
