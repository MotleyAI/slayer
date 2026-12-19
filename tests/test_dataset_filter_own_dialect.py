"""A dataset filter is read in its datasource's own dialect: a variable holding a backslash and a quote, escaped as
that dialect escapes them, never fails the query (spec: queries/scalar-functions › A quote in a string literal)."""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import DatasetFilterCycleError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.field_dependency import check_dataset_filters
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.window_detect import holds_window
from tests._engine_helpers import _engine_generate

#: ``status = 'a\'b'`` with its backslash and quote escaped by backslashes.
ESCAPED = "status = 'a\\\\\\'b'"


def _esc(*filters: str) -> SlayerDataset:
    return SlayerDataset(name="esc", source="esc", data_source="test", filters=list(filters), primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="status", datatype=DataType.STRING),
    ])


def test_text_its_dialect_reads_holds_no_window() -> None:
    assert holds_window(ESCAPED, dialect="spark") is False


def test_text_that_does_not_tokenize_holds_no_window() -> None:
    assert holds_window(ESCAPED) is False


@pytest.mark.parametrize("ds_type", ["spark", "mysql"])
def test_the_filter_check_reads_the_datasource_dialect(ds_type: str) -> None:
    dialect = dialect_for_ds_type(ds_type)
    check_dataset_filters(dataset=_esc(ESCAPED), reachable={}, dialect=dialect)
    windowed = _esc("row_number() OVER (ORDER BY id) = 1")
    with pytest.raises(DatasetFilterCycleError):
        check_dataset_filters(dataset=windowed, reachable={}, dialect=dialect)


@pytest.mark.parametrize("ds_type", ["spark", "mysql"])
def test_a_window_holding_the_escaped_literal_is_found(ds_type: str) -> None:
    """Text only its own dialect tokenizes: read in the default dialect, it would hold no window."""
    windowed = _esc(f"row_number() OVER (ORDER BY {ESCAPED}) = 1")
    dialect = dialect_for_ds_type(ds_type)
    with pytest.raises(DatasetFilterCycleError):
        check_dataset_filters(dataset=windowed, reachable={}, dialect=dialect)


@pytest.mark.parametrize(("dialect", "literal"), [("spark", "'a\\\\\\'b'"), ("mysql", "'a\\\\''b'")])
async def test_a_variable_holding_a_backslash_and_a_quote(dialect: str, literal: str) -> None:
    query = SlayerQuery.model_validate({"population": "esc", "dimensions": ["esc.id"], "variables": {"v": "a\\'b"}})
    sql = await _engine_generate(query=query, dataset=_esc("status = '{v}'"), dialect=dialect)
    assert literal in sql, sql
