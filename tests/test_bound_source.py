"""An ``sql``-mode source bound as a query passing no variables binds it, or the reason it cannot be
(spec: models/schema-drift › A parameterized sql source is checked as a query without variables binds it)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset, SourceDatasetOrigin
from slayer.sql.bound_source import BoundSource, bound_source
from slayer.sql.dialects import DuckdbDialect


def _bound(source: str, **query_variables: Any) -> BoundSource:
    dataset = SlayerDataset(name="fx", source=source, data_source="ds", query_variables=query_variables,
                            fields=[DatasetField(name="rate", datatype=DataType.FLOAT)])
    return bound_source(dataset, dialect=DuckdbDialect())


@pytest.mark.parametrize(("source", "query_variables", "expected"), [
    pytest.param("SELECT * FROM fx", {}, "SELECT * FROM fx", id="no-placeholder"),
    pytest.param("SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}", {},
                 "SELECT * FROM fx WHERE (1=1)", id="block-collapsed"),
    pytest.param("SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}", {"as_of": "2024-02-01"},
                 "SELECT * FROM fx WHERE (recorded_at <= '2024-02-01')", id="block-kept-under-its-default"),
    pytest.param("SELECT * FROM fx WHERE currency = '{currency}'", {"currency": "EUR"},
                 "SELECT * FROM fx WHERE currency = 'EUR'", id="string-default"),
    pytest.param("SELECT * FROM fx WHERE rate > {min_rate}", {"min_rate": 1},
                 "SELECT * FROM fx WHERE rate > 1", id="bare-default"),
    pytest.param("SELECT * FROM fx WHERE currency IN ({currencies})", {"currencies": ["EUR", "USD"]},
                 "SELECT * FROM fx WHERE currency IN ('EUR', 'USD')", id="list-default"),
])
def test_a_source_that_binds(source: str, query_variables: dict[str, Any], expected: str) -> None:
    bound = _bound(source, **query_variables)
    assert (bound.sql, bound.reason) == (expected, None)


@pytest.mark.parametrize(("source", "query_variables", "named"), [
    pytest.param("SELECT * FROM fx WHERE currency = '{currency}'", {}, "currency", id="undefaulted-variable"),
    pytest.param("SELECT * FROM fx WHERE rate > {min_rate} AND {? currency = '{currency}' ?}", {}, "min_rate",
                 id="undefaulted-variable-beside-a-block"),
    pytest.param("SELECT * FROM {table}", {"table": "fx"}, "table", id="placeholder-outside-a-literal-position"),
    pytest.param("SELECT * FROM fx WHERE currency = '{currency}'", {"currency": ["EUR", "USD"]}, "currency",
                 id="default-that-is-no-literal-there"),
])
def test_a_source_that_cannot_be_bound(source: str, query_variables: dict[str, Any], named: str) -> None:
    bound = _bound(source, **query_variables)
    assert bound.sql is None
    assert bound.reason is not None
    assert named in bound.reason


def test_a_dataset_with_a_source_origin_comes_back_unbound() -> None:
    template = "SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}"
    dataset = SlayerDataset(name="fx", source=template, data_source="ds",
                            fields=[DatasetField(name="rate", datatype=DataType.FLOAT)],
                            source_dataset_origin=SourceDatasetOrigin(name="upstream"))
    assert bound_source(dataset, dialect=DuckdbDialect()) == BoundSource(sql=template, reason=None)
