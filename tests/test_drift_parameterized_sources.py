"""A parameterized ``sql`` source is drift-checked on its bound text (spec: models/schema-drift › A parameterized sql
source is checked as a query without variables binds it)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField
from slayer.live_schema import ingestion
from tests._parameterized_source_fixtures import (
    BLOCK, FX_WITHOUT_RATE, entries_for, fx_dataset, fx_engine, fx_fields, report,
)


async def test_a_plain_source_is_not_drift(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset("SELECT * FROM fx")) as (engine, _):
        assert entries_for(await report(engine)) == []


async def test_an_optional_block_is_not_drift(tmp_path: Path) -> None:
    async with fx_engine(tmp_path, fx_dataset(BLOCK)) as (engine, _):
        assert entries_for(await report(engine)) == []


@pytest.mark.parametrize(("source", "query_variables"), [
    pytest.param("SELECT * FROM fx WHERE currency = '{currency}'", {"currency": "EUR"}, id="string-literal"),
    pytest.param("SELECT * FROM fx WHERE rate > {min_rate}", {"min_rate": 0}, id="bare"),
])
async def test_a_defaulted_variable_is_not_drift(tmp_path: Path, source: str, query_variables: dict[str, Any]) -> None:
    async with fx_engine(tmp_path, fx_dataset(source, query_variables=query_variables)) as (engine, _):
        assert entries_for(await report(engine)) == []


async def test_a_dropped_column_under_a_block_bearing_source_is_found(tmp_path: Path) -> None:
    async with fx_engine(tmp_path / "plain", fx_dataset("SELECT * FROM fx WHERE (1=1)"),
                         live=(FX_WITHOUT_RATE,)) as (engine, _):
        expected = entries_for(await report(engine))
    async with fx_engine(tmp_path / "block", fx_dataset(BLOCK), live=(FX_WITHOUT_RATE,)) as (engine, _):
        found = entries_for(await report(engine))
    assert [e.get("tool") for e in expected] == ["edit_dataset"], expected
    assert "rate" in (expected[0].get("remove") or {}).get("fields", []), expected
    assert found == expected


@pytest.mark.parametrize(("collapsed", "template"), [
    pytest.param("SELECT * FROM missing_table WHERE (1 = 1)",
                 "SELECT * FROM missing_table WHERE {? recorded_at <= '{as_of}' ?}", id="missing-table"),
    pytest.param("SELECT * FROM fx WHERE no_such_fn(rate) > 0 AND (1 = 1)",
                 "SELECT * FROM fx WHERE no_such_fn(rate) > 0 AND {? recorded_at <= '{as_of}' ?}",
                 id="invalid-sql-over-a-live-table"),
])
async def test_a_broken_block_bearing_source_is_reported_as_a_broken_source(
    tmp_path: Path, collapsed: str, template: str,
) -> None:
    async with fx_engine(tmp_path / "plain", fx_dataset(collapsed)) as (engine, _):
        expected = entries_for(await report(engine))
    async with fx_engine(tmp_path / "block", fx_dataset(template)) as (engine, _):
        found = entries_for(await report(engine))
    assert [e.get("tool") for e in expected] == ["delete_dataset"], expected
    assert found == expected


async def test_sources_binding_to_one_text_share_a_trial(tmp_path: Path) -> None:
    datasets = (
        fx_dataset("SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}", name="fx_a"),
        fx_dataset("SELECT * FROM fx WHERE {? currency = '{currency}' ?}", name="fx_b"),
        fx_dataset("SELECT * FROM fx WHERE currency = '{currency}'", name="fx_c", query_variables={"currency": "EUR"}),
    )
    trials: list[str] = []
    real = ingestion.sql_result_types

    async def counted(**kwargs: Any) -> Any:
        trials.append(kwargs["sql"])
        return await real(**kwargs)

    async with fx_engine(tmp_path, *datasets) as (engine, _):
        with patch.object(ingestion, "sql_result_types", side_effect=counted):
            entries = await report(engine)
    assert [e for e in entries if e.get("dataset_name", "").startswith("fx_")] == []
    assert sorted(trials) == ["SELECT * FROM fx WHERE (1=1)", "SELECT * FROM fx WHERE currency = 'EUR'"]


def _with_bad_field(source: str) -> Any:
    bad = DatasetField(name="bad", datatype=DataType.FLOAT, expression=ExpressionObject(
        nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="no_such_fn(rate)")]))
    return fx_dataset(source, fields=[*fx_fields(), bad])


@pytest.mark.parametrize(("source", "variables"), [
    pytest.param(BLOCK, {}, id="block-bearing"),
    pytest.param("SELECT * FROM fx WHERE rate > {min_rate}", {"min_rate": 0}, id="cannot-be-bound"),
])
async def test_query_time_attribution_does_not_blame_a_parameterized_source(
    tmp_path: Path, source: str, variables: dict[str, Any],
) -> None:
    async with fx_engine(tmp_path, _with_bad_field(source)) as (engine, _):
        with pytest.raises(SQLAlchemyError) as info:
            await engine.execute({"population": "fx", "metrics": [{"metric": "sum(fx.bad)", "alias": "s"}],
                                  "variables": variables})
    assert not isinstance(info.value, SchemaDriftError), info.value


async def test_query_time_attribution_keys_its_trial_by_the_bound_text(tmp_path: Path) -> None:
    trials: list[str] = []
    real = ingestion.sql_result_types

    async def counted(**kwargs: Any) -> Any:
        trials.append(kwargs["sql"])
        return await real(**kwargs)

    query = {"population": "fx", "metrics": [{"metric": "sum(fx.bad)", "alias": "s"}]}
    async with fx_engine(tmp_path, _with_bad_field(BLOCK)) as (engine, _):
        with patch.object(ingestion, "sql_result_types", side_effect=counted):
            for _ in range(2):
                with pytest.raises(SQLAlchemyError):
                    await engine.execute(query)
    assert trials == ["SELECT * FROM fx WHERE (1=1)"]
