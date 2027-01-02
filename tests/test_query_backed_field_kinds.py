"""A query-backed dataset's fields told apart by content: generated columns, annotated columns, derived fields."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset, authored, set_generated
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.naming import is_own_column

META = {"provenance": "copied"}


def _dataset(*fields: dict[str, Any], query_backed: bool = True) -> SlayerDataset:
    source: dict[str, Any] = ({"source_queries": [{"population": "cells", "dimensions": ["cells.month"]}]}
                              if query_backed else {"source": "cells"})
    return SlayerDataset.model_validate({"name": "q", "data_source": "ds", **source, "fields": list(fields)})


def _names(fields: list[DatasetField]) -> list[str]:
    return [f.name for f in fields]


def test_each_kind() -> None:
    dataset = _dataset(
        {"name": "month", "datatype": "Date"},
        {"name": "region", "meta": META},
        {"name": "double", "expression": "target * 2", "datatype": "Float"},
        {"name": "target", "datatype": "Float", "filter": "target > 10"},
    )
    assert _names(dataset.output_columns) == ["month", "region"]
    assert _names(dataset.generated_columns) == ["month"]
    assert _names(dataset.annotated_columns) == ["region"]
    assert _names(dataset.declared_fields) == ["double", "target"]
    assert not dataset.awaits_fields


def test_own_fields_keep_what_the_author_set() -> None:
    dataset = _dataset(
        {"name": "month", "datatype": "Date", "description": "the month", "label": "Month", "meta": META},
        {"name": "region"},
        {"name": "double", "expression": "target * 2", "datatype": "Float"},
    )
    month, double = dataset.own_fields
    assert month.model_dump(mode="json", exclude_defaults=True) == {"name": "month", "meta": META}
    assert double == dataset.fields[2]


def test_annotations_alone_await_fields() -> None:
    assert _dataset({"name": "month", "meta": META}).awaits_fields
    assert _dataset({"name": "double", "expression": "target * 2"}).awaits_fields


def test_a_table_dataset_has_no_kinds() -> None:
    dataset = _dataset({"name": "month", "meta": META}, query_backed=False)
    assert (dataset.output_columns, dataset.annotated_columns, dataset.declared_fields, dataset.own_fields) == (
        [], [], [], [])


@pytest.mark.parametrize(("attribute", "value"), [("db_type", "DOUBLE"), ("sampled", "1, 2"), ("distinct_count", 3)])
def test_a_recorded_value_is_neither_authored_nor_generated(attribute: str, value: Any) -> None:
    field = DatasetField.model_validate({"name": "target", attribute: value})
    assert (authored(field), set_generated(field)) == ({}, [])


def test_authored_and_generated_read_non_defaults() -> None:
    field = DatasetField.model_validate({"name": "month", "datatype": "Date", "hidden": True, "not_null": True,
                                         "meta": META})
    assert authored(field) == {"not_null": True, "meta": META}
    assert set_generated(field) == ["datatype", "hidden"]
    assert (authored(DatasetField(name="x")), set_generated(DatasetField(name="x"))) == ({}, [])


@pytest.mark.parametrize("expression", [None, "target", {"sql": "target"}, '"target"', '"TARGET"'])
def test_an_annotation_of_an_untyped_column_defers_its_aggregation_check(expression: Any) -> None:
    dataset = _dataset({"name": "target", "expression": expression, "allowed_aggregations": ["sum"]})
    assert dataset.fields[0].allowed_aggregations == ["sum"]


@pytest.mark.parametrize("field", [
    pytest.param({"name": "target", "datatype": "String"}, id="typed"),
    pytest.param({"name": "target", "expression": "upper(target)"}, id="derived"),
    pytest.param({"name": "target", "expression": '"Target"'}, id="a spelling no dialect folds to"),
    pytest.param({"name": "target", "expression": {"sql": "target", "nonportable_dialects": [
        {"dialect": "DUCKDB", "expression": "target"}]}}, id="a dialect entry"),
])
def test_any_other_field_is_checked_at_once(field: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="not applicable to String"):
        _dataset({**field, "allowed_aggregations": ["sum"]})


@pytest.mark.parametrize(("expression", "name", "own"), [
    ("month", "month", True),
    (ExpressionObject(sql="month"), "month", True),
    ('"select"', "select", True),
    ("select", "select", True),
    ('"Month"', "month", False),
    ("MONTH", "month", False),
    ("upper(month)", "month", False),
    (ExpressionObject(sql="month", nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="month")]),
     "month", False),
    (None, "month", False),
])
def test_is_own_column(expression: Any, name: str, own: bool) -> None:
    assert is_own_column(expression, name=name, dialect=dialect_for_ds_type("duckdb")) is own
