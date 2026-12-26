"""Law (semantics Axiom 17): a read through a composite is rewritten into an ordinary query before it is planned;
nothing downstream of the rewrite reads ``SlayerDataset.composite``."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import month, shop_fixtures
from tests._slayer_sql_fixtures import MODULE_LOOP
from tests.test_law_concept_queries_are_ordinary import DOWNSTREAM, SLAYER

backend, shop = shop_fixtures()

#: Beyond the concept law's list (``sql/generator.py`` is inside ``sql``): type inference and profiling.
TYPING_AND_PROFILING = ("engine/unknown_types.py", "engine/definitions.py", "engine/key_metadata.py",
                        "engine/response_meta.py", "engine/profiling.py")


def downstream_files() -> list[Path]:
    found: list[Path] = []
    for entry in (*DOWNSTREAM, *TYPING_AND_PROFILING):
        path = SLAYER / entry
        assert path.exists(), entry
        found += sorted(path.rglob("*.py")) if path.is_dir() else [path]
    return found


def test_the_list_holds_the_generator() -> None:
    assert SLAYER / "sql" / "generator.py" in downstream_files()


@pytest.mark.parametrize("path", downstream_files(), ids=lambda p: p.relative_to(SLAYER).as_posix())
def test_nothing_downstream_reads_a_composite(path: Path) -> None:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    assert not [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr == "composite"]


#: One read through each shop composite.
READS: dict[str, dict[str, Any]] = {
    "customer": {"population": "customer", "dimensions": ["customer.id", "customer.plan"],
                 "metrics": ["count(customer.*)"]},
    "sales": {"population": "sales", "time_dimensions": [month("sales.date")],
              "metrics": ["count(sales.*)", "sum(sales.orders.amount)"]},
    "order_desk": {"population": "order_desk", "dimensions": ["order_desk.customers.name"],
                   "metrics": ["sum(order_desk.orders.amount)"]},
}


@MODULE_LOOP
@pytest.mark.parametrize("name", READS)
async def test_a_read_through_a_composite_plans(shop: SlayerQueryEngine, name: str) -> None:
    response = await shop.execute(READS[name], dry_run=True)
    assert isinstance(response.sql, str), response
    assert response.sql.strip(), response
