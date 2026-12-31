"""A boolean variable inside a string literal reads ``true`` / ``false``.

Spec: queries/variables › Every Mode-B formula surface substitutes variables, Mode-A surfaces bind variables as literals.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import seed_tables, seeded_exec_engine
from tests._module_engines import MODULE_LOOP, checked

EXEC_BACKENDS = ["sqlite", "duckdb"]
#: Statuses ``true``, ``True`` and another; amounts tell the rows apart in a sum.
_ROWS = [(1, "true", "Ann", 1.0), (2, "True", "Bob", 10.0), (3, "ok", "Cid", 100.0)]


def _seed(db_path: str) -> None:
    seed_tables(db_path, {"orders": ("id INTEGER, status TEXT, name TEXT, amount DOUBLE", _ROWS)})


def _fields(*extra: DatasetField) -> list[DatasetField]:
    base = [("id", DataType.INTEGER), ("status", DataType.STRING), ("name", DataType.STRING), ("amount", DataType.FLOAT)]
    return [DatasetField(name=n, datatype=t) for n, t in base] + list(extra)


def _native(expression: str) -> ExpressionObject:
    return ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression=expression) for d in ("SQLITE", "DUCKDB")])


_TAGGED = DatasetField(name="tagged", expression=_native("name || '{flag}'"), datatype=DataType.STRING)
_FLAGGED = DatasetField(name="flagged", expression="amount", filter="status = '{flag}'", datatype=DataType.FLOAT)


def _datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(name="orders", source="orders", data_source="test", primary_key=["id"],
                      fields=_fields(_TAGGED, _FLAGGED)),
        SlayerDataset(name="orders_filtered", source="orders", data_source="test", primary_key=["id"],
                      filters=["status = '{flag}'"], fields=_fields()),
        SlayerDataset(name="orders_sql", source="SELECT id, 'x{flag}' AS t FROM orders", data_source="test",
                      primary_key=["id"], fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                                  DatasetField(name="t", datatype=DataType.STRING)]),
    ]


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=EXEC_BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with checked(seeded_exec_engine(dialect=request.param, seed=_seed, datasets=_datasets())) as (e, _):
        yield e


async def _column(engine: SlayerQueryEngine, raw: dict[str, Any], key: str) -> set[Any]:
    resp = await engine.execute(SlayerQuery.model_validate(raw))
    return {row[key] for row in resp.data}


class TestModeB:
    @MODULE_LOOP
    @pytest.mark.parametrize(("value", "want"), [(True, "xtrue"), (False, "xfalse")], ids=["true", "false"])
    async def test_a_dimension(self, engine: SlayerQueryEngine, value: bool, want: str) -> None:
        raw = {"population": "orders", "dimensions": [{"field": "'x{n}'", "alias": "d"}], "variables": {"n": value}}
        assert await _column(engine, raw, "d") == {want}

    @MODULE_LOOP
    async def test_a_filter(self, engine: SlayerQueryEngine) -> None:
        raw = {"population": "orders", "dimensions": ["orders.id"], "filters": ["orders.status = '{n}'"],
               "variables": {"n": True}}
        assert await _column(engine, raw, "orders.id") == {1}


class TestModeA:
    @MODULE_LOOP
    async def test_column_sql(self, engine: SlayerQueryEngine) -> None:
        raw = {"population": "orders", "dimensions": ["orders.tagged"], "variables": {"flag": True}}
        assert await _column(engine, raw, "orders.tagged") == {"Anntrue", "Bobtrue", "Cidtrue"}

    @MODULE_LOOP
    async def test_column_filter(self, engine: SlayerQueryEngine) -> None:
        raw = {"population": "orders", "metrics": [{"metric": "sum(orders.flagged)", "alias": "v"}],
               "variables": {"flag": True}}
        assert await _column(engine, raw, "v") == {1.0}

    @MODULE_LOOP
    async def test_model_filter(self, engine: SlayerQueryEngine) -> None:
        raw = {"population": "orders_filtered", "dimensions": ["orders_filtered.id"], "variables": {"flag": True}}
        assert await _column(engine, raw, "orders_filtered.id") == {1}

    @MODULE_LOOP
    async def test_model_sql(self, engine: SlayerQueryEngine) -> None:
        raw = {"population": "orders_sql", "dimensions": ["orders_sql.t"], "variables": {"flag": True}}
        assert await _column(engine, raw, "orders_sql.t") == {"xtrue"}
