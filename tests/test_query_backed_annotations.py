"""Spec: models/field-expressions › A query-backed dataset annotates an output column under its name;
models/save-validation › A query-backed dataset's keys come from its backing query (annotated members).

Seeds: ``tests/_raw_row_keys_fixtures.py``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog, dataset_input
from slayer.inspect.service import InspectService
from slayer.mcp.server import create_mcp_server
from slayer.search.service import SearchService
from tests._raw_row_keys_fixtures import (
    BACKENDS, DS, FEB, JAN, PLAIN, base_datasets, composite, key_refusal, keys_engine, keys_of, save_statement,
    with_datasets,
)
from tests._slayer_sql_fixtures import assert_rows, run

META = {"provenance": "copied"}
MONTH = {"name": "month", "expression": "month", "meta": META}
REGION = {"name": "region", "expression": "region", "meta": META}
GROUPED = ("SELECT c.month AS month, c.region AS region, SUM(c.target) AS target FROM cells c "
           "GROUP BY c.month, c.region")
KEY_ONLY = "SELECT c.month AS month, c.region AS region FROM cells c"
WIDER = "SELECT c.month AS month, c.region AS region, c.target AS target, c.target * 2 AS double FROM cells c"
NO_MONTH = "SELECT c.region AS region, c.target AS target FROM cells c"
MONTH_REGION = ([], {frozenset(["month", "region"])})
NO_KEY: tuple[list[str], set[frozenset[str]]] = ([], set())
CELL_ROWS = [(JAN, "north", 10.0), (JAN, "south", 20.0), (FEB, "north", 30.0)]
ORDER = ["month", "region", "target"]
#: The attributes an annotation may set, each with a value to set it to, on a column it suits.
AUTHORED = [
    ("month", "meta", META),
    ("month", "ai_context", "the first day of the month"),
    ("month", "group_labels", ["calendar"]),
    ("target", "default_aggregation", "sum"),
    ("month", "default_time_granularity", "month"),
    # Checked against the column's type (Float), not the String an untyped field defaults to.
    ("target", "allowed_aggregations", ["sum", "avg"]),
    ("target", "not_null", True),
    ("month", "nonportable_extensions", [{"vendor_name": "dbt", "data": {"tag": "x"}}]),
]
#: The attributes SLayer generates for an output column, each with a value an annotation is refused for.
GENERATED = [
    ("datatype", "Date"),
    ("datatype", "String"),  # its default
    ("element_type", "String"),
    ("dimension", {"is_time": True}),
    ("granularity", "month"),
    ("time_zone", "UTC"),
    ("label", "First day"),
    ("description", "first day"),
    ("format", {"type": "percent"}),
    ("hidden", True),
]
#: What SLayer records on a field; none of it makes one an annotation.
RECORDED = [("db_type", "DOUBLE"), ("sampled", "10, 20"), ("sampled_values", ["10", "20"]), ("distinct_count", 3)]


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _described_cells() -> SlayerDataset:
    [cells] = [d for d in base_datasets() if d.name == "cells"]
    return cells.model_copy(update={"fields": [
        f.model_copy(update={"description": "the month", "label": "Month"}) if f.name == "month" else f
        for f in cells.fields]})


@asynccontextmanager
async def _engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """The keys shop, ``cells.month`` described ``the month`` and labelled ``Month``."""
    async with keys_engine(backend, with_datasets(_described_cells())) as engine:
        yield engine


async def _stored(engine: SlayerQueryEngine, name: str = "q") -> SlayerDataset:
    stored = await engine.storage.get_dataset(name, data_source=DS)
    assert stored is not None
    return stored


def _field(dataset: SlayerDataset, name: str) -> DatasetField:
    [field] = [f for f in dataset.fields if f.name == name]
    return field


def _authored(field: DatasetField) -> dict[str, Any]:
    """What an author set on ``field`` among the attributes an annotation may set."""
    return field.model_dump(mode="json", include={a for _, a, _ in AUTHORED}, exclude_defaults=True)


def _own(dataset: SlayerDataset) -> list[DatasetField]:
    """The fields a door hands back to a save: derived fields as stored, annotations as what their author set."""
    out: list[DatasetField] = []
    for f in dataset.fields:
        if f.expression is not None or f.filter is not None:
            out.append(f)
        elif authored := _authored(f):
            out.append(DatasetField.model_validate({"name": f.name, **authored}))
    return out


def _as_column(field: DatasetField) -> dict[str, Any]:
    """``field`` without what an author set on it: the output column it stands for."""
    return field.model_dump(mode="json", exclude={a for _, a, _ in AUTHORED})


def _written(attribute: str, value: Any) -> Any:
    """``value`` of ``attribute`` as a field stores it."""
    return DatasetField.model_validate({"name": "x", attribute: value}).model_dump(mode="json")[attribute]


async def _rows(engine: SlayerQueryEngine, name: str = "q", *fields: str) -> Any:
    names = fields or ("month", "region", "target")
    return await engine.execute({"population": name, "dimensions": [f"{name}.{f}" for f in names]})


def _base(dataset: str) -> dict[str, Any]:
    return {"members": [], "base": {"dataset": dataset, "alias": "q", "flatten": True}}


async def _refused(engine: SlayerQueryEngine, statement: str, *fields: dict[str, Any], name: str = "q",
                   **attributes: Any) -> BaseException:
    """What saving ``statement`` as ``name`` with ``fields`` raises; nothing is stored."""
    given = list(fields)
    with pytest.raises(Exception) as caught:  # noqa: PT011 — asserted by what it names
        await save_statement(engine, name, statement, fields=given, **attributes)
    assert await engine.storage.get_dataset(name, data_source=DS) is None
    return caught.value


@asynccontextmanager
async def _mcp(engine: SlayerQueryEngine) -> AsyncGenerator[Any]:
    server: Any = create_mcp_server(storage=engine.storage)
    try:
        yield server
    finally:
        await server._slayer_engine.aclose()


async def _edit(server: Any, **arguments: Any) -> str:
    """``edit_dataset`` of ``q`` with ``arguments``; its text result."""
    result = await server.call_tool(name="edit_dataset", arguments={"dataset_name": "q", **arguments})
    return result.content[0].text


async def _edited(engine: SlayerQueryEngine, server: Any, **arguments: Any) -> SlayerDataset:
    """``q`` as stored after an edit that succeeds."""
    result = await _edit(server, **arguments)
    assert '"success": true' in result, result
    return await _stored(engine)


# --------------------------------------------------------------------------- #
# The issue's reproduction
# --------------------------------------------------------------------------- #
async def test_the_issues_reproduction(backend: str) -> None:
    async with _engine(backend) as engine:
        bare = await save_statement(engine, "bare", PLAIN)
        target = await save_statement(engine, "target_meta", PLAIN, fields=[{**MONTH, "name": "target",
                                                                             "expression": "target"}])
        month = await save_statement(engine, "month_meta", PLAIN, fields=[MONTH])
        await engine.save_dataset(composite("target_meta_report", _base("target_meta")))
        await engine.save_dataset(composite("month_meta_report", _base("month_meta")))
    assert keys_of(bare) == keys_of(target) == keys_of(month) == MONTH_REGION
    assert [f.name for f in month.fields] == [f.name for f in target.fields] == ORDER
    assert (_field(month, "month").expression, _field(month, "month").meta) == (None, META)


# --------------------------------------------------------------------------- #
# models/save-validation › A query-backed dataset's keys come from its backing query
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("statement", [PLAIN, GROUPED], ids=["raw rows", "grouped"])
async def test_an_annotated_key_column_keeps_the_key(backend: str, statement: str) -> None:
    async with _engine(backend) as engine:
        bare = await save_statement(engine, "bare", statement)
        stored = await save_statement(engine, "q", statement, fields=[MONTH])
        expanded = await engine.expand_query_backed_dataset(stored)
        await engine.save_dataset(composite("q_report", _base("q")))
    assert keys_of(bare) != NO_KEY
    assert keys_of(stored) == keys_of(expanded) == keys_of(bare)
    assert {frozenset(["month", "region"])} <= {frozenset(k) for k in [stored.primary_key, *stored.unique_keys]}


async def test_a_declared_key_over_annotated_columns_is_accepted(backend: str) -> None:
    async with _engine(backend) as engine:
        stored = await save_statement(engine, "q", PLAIN, fields=[MONTH], primary_key=["month", "region"])
    assert keys_of(stored) == MONTH_REGION


async def test_every_column_annotated_keeps_the_key(backend: str) -> None:
    async with _engine(backend) as engine:
        stored = await save_statement(engine, "q", KEY_ONLY, fields=[MONTH, REGION])
    assert keys_of(stored) == MONTH_REGION
    assert [(f.name, f.expression, f.meta) for f in stored.fields] == [("month", None, META), ("region", None, META)]


@pytest.mark.parametrize("declaration", [
    pytest.param({**MONTH, "expression": '"Month"'}, id="another spelling"),
    pytest.param({**MONTH, "filter": "region = 'north'"}, id="a filter"),
])
async def test_another_spelling_or_a_filter_over_a_key_column_drops_the_key(
        backend: str, declaration: dict[str, Any]) -> None:
    if backend != "duckdb" and "filter" not in declaration:
        pytest.skip("the quoted spelling is DuckDB's")
    async with _engine(backend) as engine:
        stored = await save_statement(engine, "q", PLAIN, fields=[declaration])
    assert keys_of(stored) == NO_KEY


async def test_a_dataset_annotated_under_an_earlier_version_regains_its_key(backend: str) -> None:
    async with _engine(backend) as engine:
        saved = await save_statement(engine, "q", PLAIN)
        older = [*(f for f in saved.fields if f.name != "month"),
                 DatasetField(name="month", datatype=DataType.STRING, meta=META)]
        await engine.storage.save_dataset(saved.model_copy(update={"fields": older, "primary_key": [],
                                                                   "unique_keys": []}))
        loaded = await _stored(engine)
        assert keys_of(loaded) == NO_KEY
        await engine.save_dataset(loaded.model_copy(update={"fields": _own(loaded)}))
        resaved = await _stored(engine)
    assert keys_of(resaved) == MONTH_REGION
    assert [f.name for f in resaved.fields] == ORDER
    assert (_field(resaved, "month").datatype, _field(resaved, "month").meta) == (DataType.DATE, META)


# --------------------------------------------------------------------------- #
# models/field-expressions › A query-backed dataset annotates an output column under its name
# --------------------------------------------------------------------------- #
async def test_an_own_name_declaration_annotates_the_column(backend: str) -> None:
    async with _engine(backend) as engine:
        bare = await save_statement(engine, "bare", PLAIN)
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        stored = await _stored(engine)
    month = _field(stored, "month")
    assert [f.name for f in stored.fields] == ORDER
    assert (month.expression, month.datatype, month.description, month.label, month.meta) == (
        None, DataType.DATE, "the month", "Month", META)
    assert _as_column(month) == _as_column(_field(bare, "month"))


async def test_the_annotated_column_is_read_as_the_column(backend: str) -> None:
    to_q = DatasetRelationship(to="q", from_columns=["month", "region"], to_columns=["month", "region"],
                               join_type=JoinType.LEFT, cardinality=RelationshipCardinality.MANY_TO_ONE)
    async with _engine(backend) as engine:
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        rows = await _rows(engine)
        by_month = await engine.execute({"population": "q", "dimensions": ["q.month"], "metrics": ["sum(q.target)"]})
        await engine.save_dataset((await _stored(engine, "cells")).model_copy(update={"relationships": [to_q]}))
        related = await engine.execute({"population": "cells",
                                        "dimensions": ["cells.month", "cells.region", "q.target"]})
        in_sql = await run(engine, "SELECT month, target FROM q ORDER BY month")
    assert_rows(rows, CELL_ROWS, backend=backend, ordered=False)
    assert_rows(by_month, [(JAN, 30.0), (FEB, 30.0)], backend=backend, ordered=False)
    assert_rows(related, CELL_ROWS, backend=backend, ordered=False)
    assert_rows(in_sql, [(JAN, 10.0), (JAN, 20.0), (FEB, 30.0)], backend=backend, ordered=False)


async def test_a_field_with_no_expression_that_carries_meta_is_the_annotation(backend: str) -> None:
    async with _engine(backend) as engine:
        declared = await save_statement(engine, "declared", PLAIN, fields=[{**MONTH, "name": "target",
                                                                            "expression": "target"}])
        bare = await save_statement(engine, "q", PLAIN, fields=[{"name": "target", "meta": META}])
    assert [f.model_dump(mode="json") for f in bare.fields] == [f.model_dump(mode="json") for f in declared.fields]
    assert keys_of(bare) == MONTH_REGION


async def test_an_edit_keeps_the_annotation(backend: str) -> None:
    async with _engine(backend) as engine, _mcp(engine) as server:
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        described = await _edited(engine, server, description="cells as a query")
        declared = await _edited(engine, server, fields=[{"name": "double", "expression": "target * 2",
                                                          "datatype": "Float"}])
    for stored in (described, declared):
        assert (_field(stored, "month").expression, _field(stored, "month").meta) == (None, META)
        assert keys_of(stored) == MONTH_REGION
    assert [f.name for f in declared.fields] == [*ORDER, "double"]


async def test_an_edit_changes_the_annotation(backend: str) -> None:
    derived = {"provenance": "derived"}
    async with _engine(backend) as engine, _mcp(engine) as server:
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        stored = await _edited(engine, server, fields=[{"name": "month", "meta": derived}])
    month = _field(stored, "month")
    assert (month.expression, month.datatype, month.meta) == (None, DataType.DATE, derived)
    assert keys_of(stored) == MONTH_REGION


async def test_a_replaced_backing_query_keeps_the_annotation(backend: str) -> None:
    async with _engine(backend) as engine, _mcp(engine) as server:
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        stored = await _edited(engine, server, source_queries=WIDER)
    assert [(f.name, f.expression) for f in stored.fields] == [(n, None) for n in [*ORDER, "double"]]
    assert _field(stored, "month").meta == META
    assert keys_of(stored) == MONTH_REGION


async def test_a_backing_query_that_drops_an_annotated_column_is_refused(backend: str) -> None:
    async with _engine(backend) as engine, _mcp(engine) as server:
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        before = await _stored(engine)
        result = await _edit(server, source_queries=NO_MONTH)
        after = await _stored(engine)
    assert '"success": true' not in result, result
    assert "month" in result
    assert after == before


async def test_a_backing_query_that_drops_an_annotated_column_is_refused_at_the_engine(backend: str) -> None:
    async with _engine(backend) as engine:
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        before = await _stored(engine)
        with pytest.raises(Exception) as caught:  # noqa: PT011 — asserted by what it names
            await save_statement(engine, "q", NO_MONTH, fields=[MONTH])
        after = await _stored(engine)
    assert "'month'" in str(caught.value)
    assert after == before


@pytest.mark.parametrize(("attribute", "value"), GENERATED, ids=[f"{a}={v}" for a, v in GENERATED])
async def test_an_annotation_that_sets_a_generated_attribute_is_refused(backend: str, attribute: str,
                                                                        value: Any) -> None:
    async with _engine(backend) as engine:
        refusal = await _refused(engine, PLAIN, {**MONTH, attribute: value})
    assert "'month'" in str(refusal)
    assert attribute in str(refusal)


@pytest.mark.parametrize("annotation", [
    pytest.param({"name": "missing", "meta": META}, id="no expression"),
    pytest.param({"name": "missing", "expression": "missing", "meta": META}, id="its own name"),
])
async def test_an_annotation_of_no_output_column_is_refused(backend: str, annotation: dict[str, Any]) -> None:
    async with _engine(backend) as engine:
        refusal = await _refused(engine, PLAIN, annotation)
    assert "missing" in str(refusal)


@pytest.mark.parametrize("spelling", ['"Month"', "MONTH"])
async def test_another_spelling_of_the_name_is_a_derived_field(spelling: str) -> None:
    async with _engine("duckdb") as engine:
        stored = await save_statement(engine, "q", PLAIN, fields=[{**MONTH, "expression": spelling}])
    month = _field(stored, "month")
    assert month.expression is not None
    assert str(month.expression) == spelling
    assert keys_of(stored) == NO_KEY


async def test_an_own_name_declaration_with_a_filter_is_a_derived_field(backend: str) -> None:
    above = {"name": "target", "expression": "target", "datatype": "Float", "filter": "target > 10"}
    expected = [(JAN, "north", None), (JAN, "south", 20.0), (FEB, "north", 30.0)]
    async with _engine(backend) as engine, _mcp(engine) as server:
        await save_statement(engine, "q", PLAIN, fields=[above])
        saved = await _rows(engine)
        loaded = await _stored(engine)
        await engine.save_dataset(loaded.model_copy(update={"fields": _own(loaded)}))
        resaved = await _rows(engine)
        await _edited(engine, server, description="cells above 10")
        edited = await _rows(engine)
    assert _field(loaded, "target").filter == "target > 10"
    for response in (saved, resaved, edited):
        assert_rows(response, expected, backend=backend, ordered=False)


async def test_a_composite_over_an_annotated_dataset(backend: str) -> None:
    async with _engine(backend) as engine:
        await save_statement(engine, "q", PLAIN, fields=[MONTH, REGION])
        await engine.save_dataset(composite("q_report", _base("q")))
        response = await _rows(engine, "q_report", "month", "target")
        stored = await _stored(engine)
    assert_rows(response, [(JAN, 10.0), (JAN, 20.0), (FEB, 30.0)], backend=backend, ordered=False)
    assert (_field(stored, "month").meta, _field(stored, "region").meta) == (META, META)


async def test_a_filtered_own_name_field_is_saved_as_a_load_reads_it(backend: str) -> None:
    above = {"name": "target", "expression": "target", "datatype": "Float", "filter": "target > 10"}
    async with _engine(backend) as engine:
        data = await dataset_input(engine, {"name": "q", "data_source": DS, "source_statement": PLAIN,
                                            "fields": [above]})
        saved = await engine.save_dataset(SlayerDataset.model_validate(data))
        stored = await _stored(engine)
    assert [(f.name, f.expression, f.filter) for f in saved.declared_fields] == [("target", None, "target > 10")]
    assert [(f.name, f.expression, f.filter) for f in stored.declared_fields] == [("target", None, "target > 10")]


async def test_a_composite_over_a_dataset_with_a_filtered_own_name_field(backend: str) -> None:
    above = {"name": "target", "expression": "target", "datatype": "Float", "filter": "target > 10"}
    async with _engine(backend) as engine:
        await save_statement(engine, "q", PLAIN, fields=[above])
        await engine.save_dataset(composite("q_report", _base("q")))
        response = await _rows(engine, "q_report", "month", "region", "target")
    assert_rows(response, [(JAN, "north", None), (JAN, "south", 20.0), (FEB, "north", 30.0)], backend=backend,
                ordered=False)


# --------------------------------------------------------------------------- #
# Each attribute an annotation may carry, and each it may not
# --------------------------------------------------------------------------- #
async def test_a_quoted_own_spelling_is_typed_as_the_column_for_its_allowed_aggregations(backend: str) -> None:
    reserved = 'SELECT c.month AS month, c.region AS region, c.target AS "order" FROM cells c'
    async with _engine(backend) as engine:
        stored = await save_statement(engine, "q", reserved, fields=[{"name": "order", "expression": '"order"',
                                                                      "allowed_aggregations": ["sum"]}])
    column = _field(stored, "order")
    assert (column.expression, column.datatype, column.allowed_aggregations) == (None, DataType.FLOAT, ["sum"])
    assert keys_of(stored) == MONTH_REGION


async def test_a_derived_field_keeps_its_allowed_aggregations_checked() -> None:
    async with _engine("duckdb") as engine:
        refusal = await _refused(engine, PLAIN, {"name": "month", "expression": '"Month"',
                                                 "allowed_aggregations": ["sum"]})
    assert "sum" in str(refusal)


async def test_every_column_annotated_checks_its_range_keys(backend: str) -> None:
    gap = [{"key": ["region"], "start": "missing", "end": "month"}]
    async with _engine(backend) as engine:
        stored = await save_statement(engine, "q", KEY_ONLY, fields=[MONTH, REGION])
        refusal = await _refused(engine, KEY_ONLY, MONTH, REGION, name="r", range_keys=gap)
    assert not stored.awaits_fields
    assert "missing" in str(refusal)


async def test_an_unsaved_dataset_from_a_query_annotates_as_a_save_does(backend: str) -> None:
    query = {"population": "cells", "dimensions": ["cells.month", "cells.region"]}
    async with _engine(backend) as engine:
        saved, unsaved = [await engine.create_dataset_from_query(query, name=f"q{save}", save=save,
                                                                 attributes={"fields": [MONTH]})
                          for save in (True, False)]
    assert keys_of(unsaved) == keys_of(saved)
    assert [(f.name, f.expression, f.datatype, f.meta) for f in unsaved.fields] == [
        (f.name, f.expression, f.datatype, f.meta) for f in saved.fields]


async def test_an_edit_clears_the_last_authored_attribute(backend: str) -> None:
    async with _engine(backend) as engine, _mcp(engine) as server:
        bare = await save_statement(engine, "bare", PLAIN)
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        stored = await _edited(engine, server, fields=[{"name": "month", "meta": None}])
    assert _field(stored, "month").model_dump(mode="json") == _field(bare, "month").model_dump(mode="json")
    assert keys_of(stored) == MONTH_REGION


@pytest.mark.parametrize(("column", "attribute", "value"), AUTHORED, ids=[a for _, a, _ in AUTHORED])
async def test_an_authored_attribute_is_kept_through_save_load_and_edit(backend: str, column: str, attribute: str,
                                                                        value: Any) -> None:
    annotation = {"name": column, "expression": column, attribute: value}
    async with _engine(backend) as engine, _mcp(engine) as server:
        bare = await save_statement(engine, "bare", PLAIN)
        saved = await save_statement(engine, "q", PLAIN, fields=[annotation])
        loaded = await _stored(engine)
        await engine.save_dataset(loaded.model_copy(update={"fields": _own(loaded)}))
        resaved = await _stored(engine)
        edited = await _edited(engine, server, description="cells as a query")
    for stored in (saved, resaved, edited):
        field = _field(stored, column)
        assert field.model_dump(mode="json")[attribute] == _written(attribute, value)
        assert _as_column(field) == _as_column(_field(bare, column))
        assert [f.name for f in stored.fields] == ORDER
        assert keys_of(stored) == MONTH_REGION


@pytest.mark.parametrize(("attribute", "value"), RECORDED, ids=[a for a, _ in RECORDED])
async def test_a_recorded_value_alone_makes_no_annotation(backend: str, attribute: str, value: Any) -> None:
    async with _engine(backend) as engine:
        with pytest.raises(ValueError, match="generated"):
            await save_statement(engine, "q", PLAIN, fields=[{"name": "target", attribute: value}])
        assert await engine.storage.get_dataset("q", data_source=DS) is None


# --------------------------------------------------------------------------- #
# Shown as the column
# --------------------------------------------------------------------------- #
_TYPE = "query($name: String!) { __type(name: $name) { fields { name type { name ofType { name } } } } }"


def _graphql_types(engine: SlayerQueryEngine, *names: str) -> dict[str, dict[str, str]]:
    """``{dataset: {field: GraphQL type}}`` of each of ``names``, as the served schema lists them, without the
    dataset's prefix."""
    out: dict[str, dict[str, str]] = {}
    with TestClient(create_app(storage=engine.storage)) as client:
        for name in names:
            body = client.post("/graphql", json={"query": _TYPE, "variables": {"name": f"{DS}_{name}"}}).json()
            fields = body["data"]["__type"]["fields"]
            out[name] = {f["name"]: (f["type"]["name"] or f["type"]["ofType"]["name"]).removeprefix(f"{DS}_{name}_")
                         for f in fields}
    return out


async def test_shown_as_the_column(backend: str) -> None:
    async with _engine(backend) as engine:
        await save_statement(engine, "bare", PLAIN)
        await save_statement(engine, "q", PLAIN, fields=[MONTH])
        inspected = json.loads(await InspectService(storage=engine.storage).inspect(
            reference=f"{DS}.q", entity_type="dataset", compact=False, format="json", show_sql=True))
        catalog = StorageCatalog(engine.storage, engine=engine)
        [model] = [m for m in await catalog.models() if "q" in m.datasets and not m.alias]
        listed = {n: {f.name: f.datatype for f in (await catalog.dataset(model=model, name=n)).listed}
                  for n in ("bare", "q")}
        graphql = await asyncio.to_thread(_graphql_types, engine, "bare", "q")
        found = await SearchService(storage=engine.storage).search(question="month", datasource=DS)
    [month] = [f for f in inspected["fields"] if f["name"] == "month"]
    assert month.get("sql") is None
    assert month.get("meta") == META
    assert [f["name"] for f in inspected["fields"]] == ORDER
    assert listed["q"] == listed["bare"]
    assert listed["q"]["month"] == DataType.DATE.value
    assert graphql["q"]["month"] == graphql["bare"]["month"]
    assert graphql["q"]["month"] != graphql["q"]["region"]
    assert f"{DS}.q.month" in {hit.id for hit in found.results}


# --------------------------------------------------------------------------- #
# Left as they are
# --------------------------------------------------------------------------- #
async def test_a_declared_field_over_a_key_column_with_another_expression_still_drops_the_key(backend: str) -> None:
    upper = {"name": "region", "expression": "upper(region)", "datatype": "String", "meta": META}
    async with _engine(backend) as engine:
        stored = await save_statement(engine, "q", PLAIN, fields=[upper])
        error = await key_refusal(engine, "q2", PLAIN, fields=[upper], primary_key=["month", "region"])
    assert keys_of(stored) == NO_KEY
    assert (error.members, getattr(error, "member", None)) == (["month", "region"], "region")
