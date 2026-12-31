"""Spec: models/save-validation › A query-backed dataset's keys come from its backing query (a last stage that does
not group); models/composite-datasets › A composite by base, › A composite by key (a dataset keyed by such a stage).

Seeds: ``tests/_raw_row_keys_fixtures.py``.
"""

from __future__ import annotations

import pickle
from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import DatasetKeyError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import owned_query_engine
from tests._raw_row_keys_fixtures import (
    BACKENDS, CELL_TOTAL_ROWS, CELL_TOTALS, DS, FEB, JAN, ORDER_LINES, PLAIN, composite, key_refusal, keys_engine,
    keys_of, save_statement,
)
from tests._slayer_sql_fixtures import assert_rows

MONTH_REGION = ([], {frozenset(["month", "region"])})
GROUPED = "SELECT s.month AS month, s.region AS region, SUM(s.amount) AS amount FROM sales s GROUP BY 1, 2"
#: The ``key`` composite of the issue: ``cell_totals`` as its one member, ``amount`` read from it.
KEY_COMPOSITE = {"members": [{"dataset": "cell_totals", "alias": "q", "on": {"month": "month", "region": "region"}}],
                 "key": ["month", "region"]}
AMOUNT = [{"name": "amount", "expression": "q.amount", "meta": {"provenance": "derived"}}]
CELL_AMOUNTS = [(JAN, "north", 12.0), (JAN, "south", 0.0), (FEB, "north", 1.0)]


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _base(dataset: str) -> dict[str, Any]:
    return {"members": [], "base": {"dataset": dataset, "alias": "q", "flatten": True}}


async def _read(engine: SlayerQueryEngine, name: str, *fields: str) -> Any:
    return await engine.execute({"population": name, "dimensions": [f"{name}.{f}" for f in fields]})


# --------------------------------------------------------------------------- #
# The issue's reproduction
# --------------------------------------------------------------------------- #
async def test_the_issues_reproduction(backend: str) -> None:
    async with keys_engine(backend) as engine:
        plain = await save_statement(engine, "plain", PLAIN, primary_key=["month", "region"])
        grouped = await save_statement(engine, "grouped", GROUPED, primary_key=["month", "region"])
        await engine.save_dataset(composite("grouped_report", _base("grouped")))
        inferred = await save_statement(engine, "cell_totals", CELL_TOTALS)
        await engine.save_dataset(composite("cell_report", _base("cell_totals")))
        by_base = await _read(engine, "cell_report", "month", "region", "amount")
        await engine.save_dataset(composite("cell_keyed", KEY_COMPOSITE, AMOUNT))
        by_key = await _read(engine, "cell_keyed", "month", "region", "amount")
        declared = await save_statement(engine, "cell_totals", CELL_TOTALS, primary_key=["month", "region"])
    assert keys_of(plain) == keys_of(inferred) == keys_of(declared) == MONTH_REGION
    assert grouped.primary_key == ["month", "region"]
    assert_rows(by_base, CELL_AMOUNTS, backend=backend, ordered=False)
    assert_rows(by_key, CELL_AMOUNTS, backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# models/save-validation › A query-backed dataset's keys come from its backing query
# --------------------------------------------------------------------------- #
async def test_an_ungrouped_backing_querys_key_is_inferred(backend: str) -> None:
    async with keys_engine(backend) as engine:
        stored = await save_statement(engine, "cell_totals", CELL_TOTALS)
    assert keys_of(stored) == MONTH_REGION


@pytest.mark.parametrize("statement", [CELL_TOTALS, PLAIN], ids=["joined", "plain"])
async def test_a_declared_key_an_ungrouped_backing_query_derives_is_kept(backend: str, statement: str) -> None:
    async with keys_engine(backend) as engine:
        stored = await save_statement(engine, "q", statement, primary_key=["month", "region"])
    assert keys_of(stored) == MONTH_REGION


async def test_a_stored_dataset_gains_its_key_when_saved_again(backend: str) -> None:
    async with keys_engine(backend) as engine:
        saved = await save_statement(engine, "cell_totals", CELL_TOTALS)
        await engine.storage.save_dataset(saved.model_copy(update={"primary_key": [], "unique_keys": []}))
        older = await engine.storage.get_dataset("cell_totals", data_source=DS)
        assert older is not None
        assert keys_of(older) == ([], set())
        await engine.save_dataset(older.model_copy(update={"fields": []}))  # as an edit re-saves it
        resaved = await engine.storage.get_dataset("cell_totals", data_source=DS)
        await engine.save_dataset(composite("cell_report", _base("cell_totals")))
    assert resaved is not None
    assert keys_of(resaved) == MONTH_REGION


async def test_a_key_lost_to_a_join_names_the_join(backend: str) -> None:
    statement = "SELECT o.id AS id, l.qty AS qty FROM orders o JOIN lines l ON l.order_id = o.id"
    async with keys_engine(backend) as engine:
        error = await key_refusal(engine, "lined", statement, primary_key=["id"])
    assert (error.key, error.members) == ("primary_key", ["id"])
    assert (getattr(error, "alias", None), getattr(error, "joined", None)) == ("o", "l")
    assert "l.order_id = o.id" in str(getattr(error, "condition", ""))
    assert "l.order_id = o.id" in str(error)


async def test_a_key_lost_to_an_expression_names_the_member(backend: str) -> None:
    statement = "SELECT CAST(c.month AS DATE) AS month, c.region AS region FROM cells c"
    async with keys_engine(backend) as engine:
        error = await key_refusal(engine, "cast", statement, primary_key=["month", "region"])
    assert (error.key, error.members) == ("primary_key", ["month", "region"])
    assert getattr(error, "member", None) == "month"
    assert "'month'" in str(error).split("refused", 1)[1]


async def test_a_key_lost_in_an_earlier_stage_names_that_stage(backend: str) -> None:
    statement = ("WITH held AS (SELECT c.month AS month, c.region AS region FROM cells c UNION ALL "
                 "SELECT c.month AS month, c.region AS region FROM cells c) "
                 "SELECT h.month AS month, h.region AS region FROM held h")
    async with keys_engine(backend) as engine:
        error = await key_refusal(engine, "twice", statement, primary_key=["month", "region"])
    assert (error.key, error.members) == ("primary_key", ["month", "region"])
    assert getattr(error, "keyless", None) == "held"
    assert "'held'" in str(error)


_SHADOW = [{"name": "region", "expression": "substr(region, 1, 1)", "datatype": "String"}]


@pytest.mark.parametrize("statement", [PLAIN, GROUPED], ids=["raw rows", "grouped"])
async def test_a_declared_field_over_a_key_column_drops_the_key(backend: str, statement: str) -> None:
    async with keys_engine(backend) as engine:
        stored = await save_statement(engine, "q", statement, fields=_SHADOW)
        expanded = await engine.expand_query_backed_dataset(stored)
        report = composite("q_report", _base("q"))
        with pytest.raises(Exception) as caught:  # noqa: PT011 — the composite has no key to stand on
            await engine.save_dataset(report)
        error = await key_refusal(engine, "q2", statement, fields=_SHADOW, primary_key=["month", "region"])
    assert keys_of(stored) == keys_of(expanded) == ([], set())
    assert "base 'q'" in str(caught.value)
    assert (error.members, getattr(error, "member", None)) == (["month", "region"], "region")


@pytest.mark.parametrize(("first", "members", "cause"), [
    ("SELECT CAST(c.month AS DATE) AS month, c.region AS region FROM cells c", ["month", "region"],
     {"member": "month"}),
    ("SELECT o.id AS month, l.qty AS region FROM orders o JOIN lines l ON l.order_id = o.id", ["month"],
     {"alias": "o", "joined": "l"}),
], ids=["a member", "a join"])
async def test_a_key_lost_two_stages_back_names_the_stage_that_loses_it(
        backend: str, first: str, members: list[str], cause: dict[str, str]) -> None:
    statement = (f"WITH s1 AS ({first}), s2 AS (SELECT s.month AS month, s.region AS region FROM s1 s) "
                 "SELECT t.month AS month, t.region AS region FROM s2 t")
    async with keys_engine(backend) as engine:
        error = await key_refusal(engine, "chain", statement, primary_key=members)
    assert {k: getattr(error, k, None) for k in cause} == cause
    assert (getattr(error, "stage", None), getattr(error, "keyless", None)) == ("s1", None)
    assert "'s1'" in str(error)


def test_a_refusals_cause_survives_a_pickle() -> None:
    error = DatasetKeyError(dataset="d", key="primary_key", members=["id"], reason="r", alias="o", joined="l",
                            condition="ON l.order_id = o.id", stage="s1")
    copied = pickle.loads(pickle.dumps(error))
    assert (copied.alias, copied.joined, copied.condition, copied.member, copied.keyless, copied.stage) == (
        "o", "l", "ON l.order_id = o.id", None, None, "s1")
    assert str(copied) == str(error)


async def test_an_export_and_an_import_keep_the_derived_key(backend: str, tmp_path: Path) -> None:
    async with keys_engine(backend) as engine:
        saved = await save_statement(engine, "cell_totals", CELL_TOTALS)
        exported = await export_osi(engine=engine, datasource=DS)
        config = await engine.storage.get_datasource(DS)
        assert config is not None
        path = tmp_path / "keys.osi.yaml"
        path.write_text(exported.text, encoding="utf-8")
        target = YAMLStorage(base_dir=str(tmp_path / "imported"))
        async with owned_query_engine(storage=target, datasources=[config]) as imported_engine:  # the same database
            await import_osi(storage=target, path=path, data_source=DS, engine=imported_engine)
            imported = await target.get_dataset("cell_totals", data_source=DS)
            cells = await target.get_dataset("cells", data_source=DS)
            await imported_engine.save_dataset(composite("cell_report", _base("cell_totals")))
            response = await _read(imported_engine, "cell_report", "month", "region", "target", "amount")
    assert imported is not None
    assert cells is not None
    assert keys_of(imported) == keys_of(saved) == MONTH_REGION
    assert (imported.enforced_keys, cells.enforced_keys) == ([], [])
    assert_rows(response, CELL_TOTAL_ROWS, backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# models/composite-datasets › A composite by base / by key
# --------------------------------------------------------------------------- #
async def test_a_base_whose_last_stage_does_not_group(backend: str) -> None:
    async with keys_engine(backend) as engine:
        await save_statement(engine, "cell_totals", CELL_TOTALS)
        await engine.save_dataset(composite("cell_report", _base("cell_totals")))
        response = await _read(engine, "cell_report", "month", "region", "target", "amount")
    assert_rows(response, CELL_TOTAL_ROWS, backend=backend, ordered=False)


async def test_an_ungrouped_base_with_a_null_padded_key_part(backend: str) -> None:
    async with keys_engine(backend) as engine:
        await save_statement(engine, "order_lines", ORDER_LINES)
        await engine.save_dataset(composite("desk", _base("order_lines")))
        response = await _read(engine, "desk", "order_id", "line_id", "qty")
    assert_rows(response, [(1, 1, 2), (1, 2, 3), (2, 3, 1), (3, 4, 4), (4, None, None)], backend=backend,
                ordered=False)


async def test_a_member_keyed_by_an_ungrouped_backing_query(backend: str) -> None:
    async with keys_engine(backend) as engine:
        await save_statement(engine, "cell_totals", CELL_TOTALS)
        await engine.save_dataset(composite("cell_keyed", KEY_COMPOSITE, AMOUNT))
        response = await _read(engine, "cell_keyed", "month", "region", "amount")
    assert_rows(response, CELL_AMOUNTS, backend=backend, ordered=False)
