"""A bare column, ASCII or not, is read by the Mode B reader: a non-ASCII-leading one is a physical reader too."""
from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset, is_base_field_sql
from slayer.live_schema.schema_drift import (
    LiveTable,
    _CascadeState,
    _diff_sql_table_columns,
    _first_dropped_sql_field_ref,
    _is_bare_identifier,
)


# --- Group 1: the helper directly ------------------------------------------

@pytest.mark.parametrize("value", ["год", "émile", "über", "Ω"])
def test_non_ascii_leading_accepted(value):
    assert _is_bare_identifier(value) is True


@pytest.mark.parametrize(
    "value",
    ["amount", "_x", "col1", "__dunder__", "café", "  amount  ", "\tamount\n"],
)
def test_bare_identifiers_accepted(value):
    # ASCII, non-ASCII *non-leading* ('café'), and surrounding whitespace unchanged.
    assert _is_bare_identifier(value) is True


@pytest.mark.parametrize("value", ["1col", "a b", "amount * 2", "", "   ", None])
def test_non_identifiers_rejected(value):
    assert _is_bare_identifier(value) is False


# --- Group 2: the immediate caller -----------------------------------------

def test_column_is_base_sql_none():
    assert is_base_field_sql(None) is True


def test_column_is_base_ascii_identifier():
    assert is_base_field_sql("amount") is True


def test_column_is_base_non_ascii_leading():
    assert is_base_field_sql("год") is True


# --- Group 3: end-to-end drift diff -----------------------------------------

def test_diff_checks_a_non_ascii_leading_alias():
    """A base field reading a non-ASCII-leading physical name is diffed against the live schema, as an ASCII one is."""
    model = SlayerDataset(
        name="orders",
        data_source="db",
        sql_table="orders",
        fields=[
            DatasetField(name="year", expression="год", datatype=DataType.INTEGER),
            DatasetField(name="year_ascii", expression="yr_phys", datatype=DataType.INTEGER),
        ],
    )
    live = LiveTable(columns={"amount": DataType.INTEGER})  # both physical names absent
    dropped, _reasons = _diff_sql_table_columns(dataset=model, live_table=live)
    assert dropped == ["year", "year_ascii"]


def test_first_dropped_ref_scans_non_ascii_leading_alias():
    """The other call site: a bare non-ASCII-leading ``DatasetField.sql`` is now
    scanned for dropped references instead of short-circuiting as base."""
    model = SlayerDataset(
        name="orders",
        data_source="db",
        sql_table="orders",
        fields=[DatasetField(name="year", expression="orders.год", datatype=DataType.INTEGER)],
    )
    state = _CascadeState(
        datasets_by_name={"orders": model},
        edit_entries={},
        whole_entries={},
        dropped_cols={"orders": {"год"}},
        dropped_metrics={},
        dropped_relationships={},
        pk_per_dataset={},
    )
    result = _first_dropped_sql_field_ref(
        col=model.fields[0], dataset=model, state=state
    )
    assert result == (model, "год")
