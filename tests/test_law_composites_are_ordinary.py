"""Law (semantics Axiom 17): a read through a composite is rewritten into an ordinary query before it is planned;
nothing downstream of the rewrite reads ``SlayerDataset.composite``; the composite check changes no query entry, and
no module carries a definition's variables on a query."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import SHOP_DS, month, shop_fixtures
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


#: Reads whose references an own field, a member, a filter and an order spell; fully qualified, as stored.
WRITTEN: dict[str, dict[str, Any]] = {
    **READS,
    "own-field-clauses": {"population": "customer", "dimensions": ["customer.id", "customer.channel"],
                          "filters": ["customer.plan = 'pro'"],
                          "order": [{"field": "customer.zone", "direction": "asc"}]},
    "own-field-aggregated": {"population": "customer", "dimensions": ["customer.plan"],
                             "metrics": ["count(customer.profiles.*)", "max(customer.zone)"]},
}


def _written_items(query: SlayerQuery) -> list[Any]:
    return [*(query.dimensions or []), *(query.time_dimensions or []), *(query.metrics or [])]


@MODULE_LOOP
@pytest.mark.parametrize("name", WRITTEN)
async def test_the_composite_check_returns_the_entry_given(shop: SlayerQueryEngine, name: str) -> None:
    given = SlayerQuery.model_validate(WRITTEN[name])
    main, named, _, _ = await shop._normalize_input(given, runtime_kwarg={}, prefer_data_source=None)
    assert main is given, main.model_dump(exclude_none=True, exclude_defaults=True)
    assert not named
    assert [item._written for item in _written_items(main)] == [None] * len(_written_items(main))


@MODULE_LOOP
async def test_the_composite_check_returns_each_entry_of_a_list(shop: SlayerQueryEngine) -> None:
    first = SlayerQuery.model_validate({"name": "plans", "population": "customer",
                                        "dimensions": ["customer.plan"], "metrics": ["count(customer.*)"]})
    last = SlayerQuery.model_validate({"population": "plans", "dimensions": ["plans.plan"]})
    main, named, _, _ = await shop._normalize_input([first, last], runtime_kwarg={}, prefer_data_source=None)
    assert named["plans"] is first, named["plans"].model_dump(exclude_none=True, exclude_defaults=True)
    assert main is last


@MODULE_LOOP
async def test_a_stored_stage_reading_a_composite_is_read_as_written(shop: SlayerQueryEngine) -> None:
    stage = SlayerQuery.model_validate({"population": "customer", "dimensions": ["customer.plan"],
                                        "metrics": ["count(customer.*)"]})
    saved = SlayerDataset(name="plans", data_source=SHOP_DS, source_queries=[stage])
    read = await shop._read_stored(saved)
    assert read.source_queries == [stage], read.source_queries


def test_no_module_reads_definition_variables() -> None:
    found = [f"{path.relative_to(SLAYER).as_posix()}:{number}"
             for path in sorted(SLAYER.rglob("*.py"))
             for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1)
             if "definition_variables" in line]
    assert not found, found
