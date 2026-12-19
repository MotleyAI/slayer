"""Negative validator-boundary tests.

A naive converter would let collisions / reserved names / broken SQL throw a
`ValidationError` and lose the whole dataset. The converter must instead route
them to the report and emit what it safely can — `convert()` never raises.
"""

import pytest

from slayer.cube.converter import CubeToSlayerConverter
from slayer.cube.models import (
    CubeCube,
    CubeDimension,
    CubeJoin,
    CubeMeasure,
    CubeProject,
)
from slayer.cube.report import CubeIssueCategory

DS = "test_ds"


def _convert(project: CubeProject):
    result = CubeToSlayerConverter(project=project, data_source=DS).convert()
    return {m.name: m for m in result.datasets}, result.report


@pytest.mark.parametrize("name", ["cumsum", "rank"])
def test_measure_named_after_transform_is_imported(name):
    project = CubeProject(cubes=[CubeCube(
        name="orders", sql_table="public.orders",
        measures=[CubeMeasure(name=name, type="sum", sql="{CUBE}.amount")],
        dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number")],
    )])
    models, _ = _convert(project)
    assert models["orders"].get_metric(name) is not None


def test_dimension_measure_name_overlap_does_not_raise():
    """A dimension and a measure that would share a name (SLayer forbids the
    overlap) must be disambiguated, not crash the dataset."""
    project = CubeProject(cubes=[CubeCube(
        name="orders", sql_table="public.orders",
        measures=[CubeMeasure(name="revenue", type="sum", sql="{CUBE}.amount")],
        dimensions=[CubeDimension(name="revenue", sql="{CUBE}.revenue_flag",
                                  type="string")],
    )])
    models, _ = _convert(project)
    orders = models["orders"]
    col_names = {c.name for c in orders.fields}
    measure_names = {m.name for m in orders.metrics}
    assert not (col_names & measure_names)  # disjoint after disambiguation


def test_whole_run_survives_one_broken_cube():
    """A structurally-broken cube must not abort conversion of the others."""
    project = CubeProject(cubes=[
        CubeCube(name="good", sql_table="public.good",
                 dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number")]),
        CubeCube(name="bad"),  # no source
    ])
    models, report = _convert(project)
    assert "good" in models
    assert report.issues


def test_structurally_broken_column_sql_dropped_via_offline_validation():
    """Codex #7: a translated DatasetField.sql that doesn't parse as SQL must be caught
    by the offline validation pass and dropped (complex_sql), not persisted to
    blow up later at enrichment."""
    project = CubeProject(cubes=[CubeCube(
        name="orders", sql_table="public.orders",
        dimensions=[
            CubeDimension(name="id", sql="{CUBE}.id", type="number"),
            CubeDimension(name="broken", sql="{CUBE}.amount + )", type="number"),
        ],
    )])
    models, report = _convert(project)
    assert models["orders"].get_field("broken") is None
    assert models["orders"].get_field("id") is not None
    assert any(i.category == CubeIssueCategory.COMPLEX_SQL for i in report.issues)


def test_a_cube_named_with_the_internal_prefix_imports():
    """Every Ossie name is a dataset name, the ``__slayer_`` prefix included."""
    project = CubeProject(cubes=[
        CubeCube(name="__slayer_x", sql_table="public.x",
                 dimensions=[CubeDimension(name="__slayer_d", sql="{CUBE}.d", type="string")]),
        CubeCube(name="ok", sql_table="public.ok",
                 dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number")]),
    ])
    models, report = _convert(project)
    assert "__slayer_x" in models
    assert models["__slayer_x"].get_field("__slayer_d") is not None
    assert "ok" in models
    assert not [i for i in report.issues if "__slayer_" in str(i)]


def test_a_literal_spelled_like_a_marker_after_a_newline_is_kept():
    project = CubeProject(cubes=[CubeCube(name="orders", sql_table="public.orders", dimensions=[
        CubeDimension(name="id", sql="{CUBE}.id", type="number"),
        CubeDimension(name="label", sql="'\n__slayer_member_0__' || {id}", type="string")])])
    models, _ = _convert(project)
    label = models["orders"].get_field("label")
    assert label is not None
    assert label.sql == "'\n__slayer_member_0__' || orders.id"


def test_join_on_without_equality_yields_no_empty_join_pairs():
    """An ON with no equality must drop the join (never construct DatasetRelationship
    with empty from_columns/to_columns, which the validator rejects)."""
    project = CubeProject(cubes=[
        CubeCube(name="orders", sql_table="public.orders",
                 joins=[CubeJoin(name="customers", relationship="many_to_one",
                                 sql="{CUBE}.customer_id")],
                 dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number")]),
        CubeCube(name="customers", sql_table="public.customers",
                 dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number")]),
    ])
    models, report = _convert(project)
    assert models["orders"].relationships == []
    assert any(i.category == CubeIssueCategory.UNSUPPORTED_JOIN for i in report.issues)
