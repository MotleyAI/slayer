"""List fields as dataset metadata: the type, ingestion, eligibility, NULL elements, refusals, re-typing and rendering
(spec: models/list-columns)."""

from __future__ import annotations

import contextlib
import json
import os
import tempfile
from typing import Any, Optional

import pytest
import sqlalchemy as sa
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import TextContent
from sqlalchemy.dialects import postgresql

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import Aggregation, DatasetField, DatasourceConfig, SlayerDataset
from slayer.live_schema.ingestion import (
    IntrospectedColumn, ResultList, _inferred_elements, _retyped_list, ingest_datasource_idempotent,
    retyped_sql_fields,
)
from slayer.mcp.server import create_mcp_server
from slayer.live_schema.schema_scope import SchemaRef
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.collection_render import render_datasets_summary
from slayer.inspect.dataset_render import render_dataset_inspection
from slayer.search.render import render_field_text
from slayer.database import engine_factory
from slayer.sql.dialects import get_dialect
from slayer.database.client import ExecutionResult
from slayer.sql.dialects.reflection import SchemaLocation, column_from_sa_type, column_from_type_string
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2120_fixtures import contractors_engine, contractors_dataset, emit_contractors
from tests._dev2137_fixtures import list_engine, metric, num, query
from tests._stored_upgrade_fixtures import DS, raw_ossie, raw_store, slayer_payload


def _array(element: str) -> dict[str, Any]:
    return {"datatype": "Array", "element_type": element}


class TestTheType:
    def test_missing_element_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="(?s)skills.*element_type|element_type.*skills"):
            SlayerDataset.model_validate({"name": "c", "sql_table": "c", "data_source": "test",
                                        "fields": [{"name": "skills", "datatype": "Array"}]})

    def test_element_type_on_a_scalar_rejected(self) -> None:
        with pytest.raises(ValueError, match="team"):
            SlayerDataset.model_validate({"name": "c", "sql_table": "c", "data_source": "test",
                                        "fields": [{"name": "team", "datatype": "String", "element_type": "Integer"}]})

    def test_nested_element_type_rejected(self) -> None:
        raw = {"name": "grid", **_array("Array")}
        with pytest.raises(ValueError, match="grid"):
            DatasetField.model_validate(raw)

    @pytest.mark.parametrize("element", ["String", "Integer", "Decimal", "Float", "Boolean", "Date", "Time", "DateTime", "DateTimeTz", "Opaque"])
    def test_scalar_and_opaque_elements_accepted(self, element: str) -> None:
        col = DatasetField.model_validate({"name": "xs", **_array(element)})
        assert col.datatype is DataType.ARRAY
        assert col.element_type is DataType(element)

    def test_scalar_column_has_no_element_type(self) -> None:
        assert DatasetField(name="team").element_type is None

    async def test_element_type_survives_storage(self, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(DatasourceConfig(name="test", type="duckdb", database=":memory:"))
        await storage.save_dataset(contractors_dataset())
        loaded = await storage.get_dataset("contractors", data_source="test")
        assert loaded is not None
        scores = loaded.get_field("scores")
        assert scores is not None
        assert (scores.datatype, scores.element_type) == (DataType.ARRAY, DataType.INTEGER)


# --------------------------------------------------------------------------- #
# Ingestion
# --------------------------------------------------------------------------- #
def _mapped(sa_type: sa.types.TypeEngine) -> tuple[DataType, Optional[DataType], Optional[str]]:
    col = column_from_sa_type(name="xs", sa_type=sa_type)
    return col.type, col.element_type, col.db_type


class TestIngestionMapping:
    def test_postgres_integer_array(self) -> None:
        data_type, element, db_type = _mapped(postgresql.ARRAY(sa.Integer()))
        assert (data_type, element) == (DataType.ARRAY, DataType.INTEGER)
        assert "INTEGER[]" in (db_type or "").upper()

    def test_postgres_text_array(self) -> None:
        assert _mapped(postgresql.ARRAY(sa.Text()))[:2] == (DataType.ARRAY, DataType.STRING)

    def test_bigquery_repeated_string(self) -> None:
        bq = pytest.importorskip("sqlalchemy_bigquery")
        data_type, element, db_type = _mapped(sa.ARRAY(bq.STRING()))
        assert (data_type, element) == (DataType.ARRAY, DataType.STRING)
        assert "STRING" in (db_type or "").upper(), db_type

    def test_bigquery_repeated_record_is_opaque(self) -> None:
        bq = pytest.importorskip("sqlalchemy_bigquery")
        assert _mapped(sa.ARRAY(bq.STRUCT(x=bq.INT64())))[:2] == (DataType.ARRAY, DataType.OPAQUE)

    def test_clickhouse_wrapped_element(self) -> None:
        ch = pytest.importorskip("clickhouse_sqlalchemy.types")
        wrapped = ch.Array(ch.LowCardinality(ch.Nullable(ch.String)))
        assert _mapped(wrapped)[:2] == (DataType.ARRAY, DataType.STRING)

    def test_clickhouse_nested_list_is_opaque(self) -> None:
        ch = pytest.importorskip("clickhouse_sqlalchemy.types")
        assert _mapped(ch.Array(ch.Array(ch.Int32)))[:2] == (DataType.ARRAY, DataType.OPAQUE)

    def test_trino_array(self) -> None:
        assert _mapped(sa.ARRAY(sa.VARCHAR()))[:2] == (DataType.ARRAY, DataType.STRING)

    def test_multidimensional_array_is_opaque(self) -> None:
        assert _mapped(postgresql.ARRAY(sa.Integer(), dimensions=2))[:2] == (DataType.ARRAY, DataType.OPAQUE)

    def test_snowflake_structured_array(self) -> None:
        sf = pytest.importorskip("snowflake.sqlalchemy")
        assert _mapped(sf.ARRAY(value_type=sa.VARCHAR()))[:2] == (DataType.ARRAY, DataType.STRING)

    def test_scalars_carry_no_element_type(self) -> None:
        assert _mapped(sa.Integer())[1] is None


DUCKDB_KINDS = {
    "tags": ("VARCHAR[]", DataType.STRING), "scores": ("INTEGER[]", DataType.INTEGER),
    "ratios": ("DOUBLE[]", DataType.FLOAT), "flags": ("BOOLEAN[]", DataType.BOOLEAN),
    "days": ("DATE[]", DataType.DATE), "grid": ("INTEGER[][]", DataType.OPAQUE),
    "recs": ("STRUCT(x INTEGER)[]", DataType.OPAQUE),
}


@contextlib.contextmanager
def _duckdb_file(*statements: str):
    duckdb = pytest.importorskip("duckdb")
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "live.duckdb")
        with contextlib.closing(duckdb.connect(db_path)) as con:
            for stmt in statements:
                con.execute(stmt)
        ds = DatasourceConfig(name="test", type="duckdb", database=db_path)
        try:
            yield ds, tmp
        finally:
            engine_factory.invalidate_engine(ds)


class TestDuckDBIngestion:
    def test_lists_ingested_with_element_types(self) -> None:
        cols = ", ".join(f"{c} {t}" for c, (t, _) in DUCKDB_KINDS.items())
        with _duckdb_file(f"CREATE TABLE kinds (id INTEGER, {cols})") as (ds, tmp):
            engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=os.path.join(tmp, "store")))
            try:
                model = engine.ingest_sync(ds, include_tables=["kinds"])[0]
            finally:
                engine.close()
        for name, (db_type, element) in DUCKDB_KINDS.items():
            col = model.get_field(name)
            assert col is not None
            assert (col.datatype, col.element_type) == (DataType.ARRAY, element), name
            assert (col.db_type or "").upper() == db_type.upper(), name


# --------------------------------------------------------------------------- #
# Eligibility
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
async def engine():
    async with list_engine() as e:
        yield e


async def _refused(engine: SlayerQueryEngine, *, names: tuple[str, ...], **body: Any) -> str:
    q = query(**body)
    with pytest.raises(SlayerError) as info:
        await engine.execute(q)
    msg = str(info.value)
    for name in names:
        assert name in msg, msg
    return msg


def _names_the_list_type(msg: str) -> bool:
    return "list" in msg.lower() or "ARRAY" in msg


class TestEligibility:
    @pytest.mark.parametrize(("filter_", "remedy"), [
        ("contractors.skills = 'go'", "contains"), ("contractors.skills <> 'go'", "contains"), ("contractors.skills IN ('go', 'sql')", "contains_any"),
    ])
    async def test_comparing_a_list(self, engine, filter_: str, remedy: str) -> None:
        await _refused(engine, names=(remedy,), metrics=[metric("count(contractors.*)", "n")], filters=[filter_])

    @pytest.mark.parametrize("filter_", [
        "contractors.skills < 'go'", "contractors.skills >= 'go'", "contractors.skills BETWEEN 'a' AND 'z'",
    ])
    async def test_other_comparisons_refused(self, engine, filter_: str) -> None:
        await _refused(engine, names=("skills",), metrics=[metric("count(contractors.*)", "n")], filters=[filter_])

    @pytest.mark.parametrize("agg", ["min", "max", "first", "last", "count_distinct_approx"])
    async def test_other_builtins_refused(self, engine, agg: str) -> None:
        await _refused(engine, names=("skills",), metrics=[metric(f"{agg}(contractors.skills)", "n")])

    async def test_counting_lists(self, engine) -> None:
        resp = await engine.execute(query(metrics=[metric("count(contractors.skills)", "n")],
                                          filters=["contractors.name IN ('Cid', 'Dee', 'Eve')"]))
        assert num(resp.data[0]["n"]) == 2

    async def test_counting_lists_unnamed_measure(self, engine) -> None:
        resp = await engine.execute(query(metrics=["count(contractors.skills)"]))
        assert num(next(iter(resp.data[0].values()))) == 4

    async def test_custom_aggregation_over_a_list(self) -> None:
        model = contractors_dataset().model_copy(update={
            "aggregations": [Aggregation(name="my_agg", expression="COUNT({value})")]})
        async with contractors_engine(datasets=[model]) as e:
            msg = await _refused(e, names=(), metrics=[metric("my_agg(contractors.skills)", "n")])
        assert _names_the_list_type(msg), msg

    async def test_expression_source_over_a_list(self, engine) -> None:
        msg = await _refused(engine, names=(), metrics=[metric("max(coalesce(contractors.skills, contractors.required))", "n")])
        assert _names_the_list_type(msg), msg

    async def test_aggregating_a_collected_list(self, engine) -> None:
        msg = await _refused(engine, names=(), metrics=[metric("min(collect(contractors.team))", "n")])
        assert _names_the_list_type(msg), msg

    def test_save_time_allowed_aggregations(self) -> None:
        raw = {"name": "c", "sql_table": "c", "data_source": "test", "fields": [
            {"name": "skills", "datatype": "Array", "element_type": "String", "allowed_aggregations": ["sum"]}]}
        with pytest.raises(ValueError, match="skills"):
            SlayerDataset.model_validate(raw)

    def test_count_is_an_allowed_aggregation(self) -> None:
        SlayerDataset(name="c", sql_table="c", data_source="test", fields=[
            DatasetField(name="skills", datatype=DataType.ARRAY, element_type=DataType.STRING, allowed_aggregations=["count"])])

    async def test_null_test(self, engine) -> None:
        resp = await engine.execute(query(dimensions=["contractors.name"], filters=["contractors.skills IS NULL"]))
        assert {r["contractors.name"] for r in resp.data} == {"Dee"}


class TestNullElements:
    async def test_null_element_is_not_an_element(self, engine) -> None:
        bob = ["contractors.name = 'Bob'"]
        resp = await engine.execute(query(
            dimensions=["contractors.name", {"field": "length(contractors.skills)", "alias": "n"},
                        {"field": "contains(contractors.skills, 'go')", "alias": "has_go"}],
            filters=bob))
        row = resp.data[0]
        assert num(row["n"]) == 1
        assert row["has_go"] in (False, 0)
        elements = await engine.execute(query(dimensions=["contractors.skills.value"], metrics=[metric("count(contractors.skills.*)", "n")],
                                              filters=bob))
        assert {r["contractors.skills.value"]: num(r["n"]) for r in elements.data} == {"sql": 1}


GRIDS = ("CREATE TABLE grids (id INTEGER, grid INTEGER[][])", "INSERT INTO grids VALUES (1, [[1, 2], [3]]), (2, NULL)")


def _grids_dataset() -> SlayerDataset:
    return SlayerDataset(name="grids", sql_table="grids", data_source="test", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="grid", datatype=DataType.ARRAY, element_type=DataType.OPAQUE)])


class TestOpaqueElements:
    async def test_length_and_element_access_refused(self) -> None:
        async with contractors_engine(datasets=[contractors_dataset(), _grids_dataset()], extra=GRIDS) as e:
            with pytest.raises(SlayerError, match="Opaque"):
                await e.execute({"population": "grids", "dimensions": [
                    "grids.id", {"field": "length(grids.grid)", "alias": "n"}]})
            with pytest.raises(SlayerError, match="Opaque"):
                await e.execute({"population": "grids", "dimensions": ["grids.grid.value"]})
            with pytest.raises(SlayerError, match="grid"):
                await e.execute({"population": "grids", "dimensions": ["grids.id"],
                                 "filter": ["contains(grids.grid, 1)"]})

    async def test_null_tests_run(self) -> None:
        async with contractors_engine(datasets=[contractors_dataset(), _grids_dataset()], extra=GRIDS) as e:
            resp = await e.execute({"population": "grids", "dimensions": ["grids.id"], "filter": ["grids.grid IS NULL"]})
            assert {int(r["grids.id"]) for r in resp.data} == {2}


# --------------------------------------------------------------------------- #
# Backends without native lists
# --------------------------------------------------------------------------- #
class TestNoNativeLists:
    async def test_list_function_on_sqlite(self) -> None:
        async with contractors_engine("sqlite") as e:
            q = query(metrics=[metric("count(contractors.*)", "n")], filters=["contains(contractors.skills, 'go')"])
            with pytest.raises(SlayerError) as info:
                await e.execute(q)
        assert "contains" in str(info.value), str(info.value)
        assert "SQLite" in str(info.value), str(info.value)

    @pytest.mark.parametrize(("dialect", "database"), [("mysql", "MySQL"), ("tsql", "SQL Server"),
                                                       ("sqlite", "SQLite")])
    async def test_collect(self, dialect: str, database: str) -> None:
        q = query(dimensions=["contractors.city"], metrics=[metric("collect(contractors.team)", "c")])
        with pytest.raises(SlayerError) as info:
            await emit_contractors(q, dialect=dialect)
        assert "collect" in str(info.value), str(info.value)
        assert database in str(info.value), str(info.value)

    @pytest.mark.parametrize(("dialect", "database"), [("mysql", "MySQL"), ("tsql", "SQL Server"),
                                                       ("sqlite", "SQLite")])
    async def test_element_access(self, dialect: str, database: str) -> None:
        q = query(metrics=[metric("count(contractors.*)", "n")], filters=["contractors.skills.value = 'go'"])
        with pytest.raises(SlayerError) as info:
            await emit_contractors(q, dialect=dialect)
        assert database in str(info.value), str(info.value)

    @pytest.mark.parametrize(("dialect", "database"), [("mysql", "MySQL"), ("tsql", "SQL Server")])
    async def test_array_literal(self, dialect: str, database: str) -> None:
        q = query(metrics=[metric("count(contractors.*)", "n")], filters=["contains_any(contractors.skills, ['go'])"])
        with pytest.raises(SlayerError) as info:
            await emit_contractors(q, dialect=dialect)
        assert database in str(info.value), str(info.value)


# --------------------------------------------------------------------------- #
# Re-ingest re-typing
# --------------------------------------------------------------------------- #
LIVE = ("CREATE TABLE contractors (id INTEGER, skills VARCHAR[], scores INTEGER[])",
        "INSERT INTO contractors VALUES (1, ['go'], [1])")


async def _reingest(ds: DatasourceConfig, tmp: str, stored: SlayerDataset) -> SlayerDataset:
    storage = YAMLStorage(base_dir=os.path.join(tmp, "store"))
    await storage.save_datasource(ds)
    await storage.save_dataset(stored)
    engine = SlayerQueryEngine(storage=storage)
    try:
        await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds),
                                           include_tables=["contractors"])
    finally:
        await engine.aclose()
        engine.close()
    loaded = await storage.get_dataset(stored.name, data_source=ds.name)
    assert loaded is not None
    return loaded


def _stored(*fields: DatasetField) -> SlayerDataset:
    return SlayerDataset(name="contractors", sql_table="contractors", data_source="test",
                       fields=[DatasetField(name="id", datatype=DataType.INTEGER), *fields])


class TestReingest:
    async def test_retyping_keeps_metadata(self) -> None:
        stale = DatasetField(name="skills", datatype=DataType.STRING, description="What they can do", label="Skills",
                       meta={"source": "hr"})
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(stale))
        skills = loaded.get_field("skills")
        assert skills is not None
        assert (skills.datatype, skills.element_type) == (DataType.ARRAY, DataType.STRING)
        assert (skills.description, skills.label, skills.meta) == ("What they can do", "Skills", {"source": "hr"})
        assert (skills.db_type or "").upper() == "VARCHAR[]"

    async def test_retyping_keeps_only_the_count_aggregation(self) -> None:
        stale = DatasetField(name="skills", datatype=DataType.STRING, allowed_aggregations=["count", "max"])
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(stale))
        skills = loaded.get_field("skills")
        assert skills is not None
        assert (skills.datatype, skills.allowed_aggregations) == (DataType.ARRAY, ["count"])

    async def test_retyping_keeps_a_distinct_count(self) -> None:
        stale = DatasetField(name="skills", datatype=DataType.STRING, allowed_aggregations=["count", "count_distinct", "min"])
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(stale))
        skills = loaded.get_field("skills")
        assert skills is not None
        assert (skills.datatype, skills.allowed_aggregations) == (DataType.ARRAY, ["count", "count_distinct"])

    async def test_a_users_element_type_survives(self) -> None:
        mine = DatasetField(name="scores", datatype=DataType.ARRAY, element_type=DataType.STRING)
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(mine))
        scores = loaded.get_field("scores")
        assert scores is not None
        assert (scores.datatype, scores.element_type) == (DataType.ARRAY, DataType.STRING)

    async def test_a_declared_unknown_element_type_survives(self) -> None:
        opaque = DatasetField(name="scores", datatype=DataType.ARRAY, element_type=DataType.OPAQUE)
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(opaque))
        scores = loaded.get_field("scores")
        assert scores is not None
        assert (scores.datatype, scores.element_type) == (DataType.ARRAY, DataType.OPAQUE)

    @pytest.mark.parametrize(("live_db_type", "refilled"), [("ARRAY", DataType.INTEGER), ("ARRAY(NUMBER(38,0))", None)])
    def test_only_an_untyped_snowflake_list_is_re_inferred(self, live_db_type: str, refilled: Any) -> None:
        stored = DatasetField(name="scores", datatype=DataType.ARRAY, element_type=DataType.OPAQUE)
        live = DatasetField(name="scores", datatype=DataType.ARRAY, element_type=DataType.INTEGER, db_type=live_db_type)
        merged = _retyped_list(persisted=stored, fresh=live)
        assert (merged.element_type if merged is not None else None) == refilled

    async def test_a_derived_text_column_named_like_a_live_list_untouched(self) -> None:
        derived = DatasetField(name="skills", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="CAST(id AS VARCHAR)")]), datatype=DataType.STRING)
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(derived))
        skills = loaded.get_field("skills")
        assert skills is not None
        assert (skills.datatype, skills.element_type) == (DataType.STRING, None)

    async def test_text_over_a_live_text_column_untouched(self) -> None:
        with _duckdb_file("CREATE TABLE contractors (id INTEGER, skills VARCHAR)") as (ds, tmp):
            loaded = await _reingest(ds, tmp, _stored(DatasetField(name="skills", datatype=DataType.STRING)))
        skills = loaded.get_field("skills")
        assert skills is not None
        assert (skills.datatype, skills.element_type) == (DataType.STRING, None)


# --------------------------------------------------------------------------- #
# Rendering for agents
# --------------------------------------------------------------------------- #
def _find_field(node: Any, name: str) -> Optional[dict[str, Any]]:
    if isinstance(node, dict):
        if node.get("name") == name and "datatype" in node:
            return node
        children = node.values()
    elif isinstance(node, list):
        children = node
    else:
        return None
    for child in children:
        found = _find_field(child, name)
        if found is not None:
            return found
    return None


class TestRendering:
    async def test_inspect_model_markdown(self, engine: SlayerQueryEngine) -> None:
        model = await engine.storage.get_dataset("contractors", data_source="test")
        assert model is not None
        out = await render_dataset_inspection(dataset=model, storage=engine.storage, engine=engine, format="markdown",
                                            sections=["fields"])
        for needle in ("Array<String>", "go", "sql", "contains", "contains_any", "contains_all", "skills.value"):
            assert needle in out, (needle, out)

    async def test_inspect_model_json(self, engine: SlayerQueryEngine) -> None:
        model = await engine.storage.get_dataset("contractors", data_source="test")
        assert model is not None
        out = await render_dataset_inspection(dataset=model, storage=engine.storage, engine=engine, format="json",
                                            sections=["fields"])
        skills = _find_field(json.loads(out), "skills")
        assert skills is not None
        assert (skills["datatype"], skills["element_type"]) == ("Array", "String")
        assert skills.get("sampled_values") == ["go", "sql"]

    def test_search_column_text(self) -> None:
        model = contractors_dataset()
        skills = model.get_field("skills")
        assert skills is not None
        text = render_field_text(dataset=model, field=skills)
        assert "Array<String>" in text, text
        assert "skills.value" in text, text
        assert "contains" in text, text

    def test_models_summary(self) -> None:
        models = [contractors_dataset()]
        markdown = render_datasets_summary(datasource_name="test", datasets=models, fmt="markdown", compact=False)
        assert "Array<String>" in markdown, markdown
        assert "Array<Integer>" in markdown, markdown
        skills = _find_field(json.loads(render_datasets_summary(datasource_name="test", datasets=models, fmt="json",
                                                               compact=False)), "skills")
        assert skills is not None
        assert skills["element_type"] == "String"


class TestSnowflakeJson:
    async def test_json_value_reads_an_array_column(self) -> None:
        tags = DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING, db_type="ARRAY")
        model = contractors_dataset().model_copy(update={"fields": [*contractors_dataset().fields, tags]})
        sql = await emit_contractors(query(dimensions=["contractors.id", {"field": "json_value(contractors.tags, '$[0]')", "alias": "t"}]),
                                     dialect="snowflake", datasets=[model])
        assert "TRY_PARSE_JSON" not in sql.upper(), sql


class TestCatalogFallbackLists:
    def test_a_bare_array_type_string_is_a_list_with_opaque_elements(self) -> None:
        col = column_from_type_string(name="tags", data_type="ARRAY")
        assert (col.type, col.element_type, col.db_type) == (DataType.ARRAY, DataType.OPAQUE, "ARRAY")

    def test_a_snowflake_array_cursor_column_is_a_list(self) -> None:
        described = get_dialect("snowflake").describe_cursor_column(("tags", 10, None, None, None, None, None))
        assert described is not None
        assert described.type is DataType.ARRAY

    def test_snowflake_element_inference_reads_the_table_in_its_own_database(self) -> None:
        statements: list[str] = []

        class _Client:
            datasource = DatasourceConfig(name="sf", type="snowflake")

            async def execute(self, sql: str) -> ExecutionResult:
                statements.append(sql)
                return ExecutionResult(rows=[{"t": "INTEGER"}])

        column = IntrospectedColumn(name="ints", type=DataType.ARRAY, element_type=DataType.OPAQUE)
        typed = run_sync(_inferred_elements(column, client=_Client(), table_name="kinds",  # pyright: ignore[reportArgumentType]  # a minimal client double
                                            ref=SchemaRef(location=SchemaLocation(name="RAW", catalog="OTHER_DB"))))
        assert typed.element_type is DataType.INTEGER
        assert "OTHER_DB.RAW.kinds" in statements[0], statements


# --------------------------------------------------------------------------- #
# sql-mode list fields
# --------------------------------------------------------------------------- #
SKILLS_SQL = "SELECT id, skills FROM contractors"


def _dev_skills(skills: dict[str, Any], *, data_source: str = "test") -> SlayerDataset:
    return SlayerDataset.model_validate({"name": "dev_skills", "sql": SKILLS_SQL, "data_source": data_source,
                                       "fields": [{"name": "id", "datatype": "Integer", "primary_key": True},
                                                   {"name": "skills", **skills}]})


def _skills(dataset: Optional[SlayerDataset]) -> DatasetField:
    assert dataset is not None
    skills = dataset.get_field("skills")
    assert skills is not None
    return skills


class TestSqlModeElementType:
    def test_a_standalone_column_needs_no_element_type(self) -> None:
        assert DatasetField.model_validate({"name": "skills", "datatype": "Array"}).datatype is DataType.ARRAY

    def test_undeclared_element_type_is_unknown(self) -> None:
        assert _skills(_dev_skills({"datatype": "Array"})).element_type is DataType.OPAQUE

    def test_a_declared_element_type_is_kept(self) -> None:
        assert _skills(_dev_skills(_array("String"))).element_type is DataType.STRING

    async def test_element_access_names_the_opaque_type(self) -> None:
        async with contractors_engine(datasets=[contractors_dataset(), _dev_skills({"datatype": "Array"})]) as e:
            with pytest.raises(SlayerError, match="Opaque"):
                await e.execute({"population": "dev_skills", "dimensions": ["dev_skills.skills.value"]})

    @pytest.mark.parametrize("backend", ["yaml", "sqlite"])
    async def test_a_stored_model_loads_and_re_saves_unknown(self, tmp_path, backend: str) -> None:
        doc = {"version": CURRENT_VERSIONS["SlayerModel"], "name": "dev_skills", "sql": SKILLS_SQL,
               "data_source": DS, "fields": [{"name": "id", "datatype": "Integer", "primary_key": True},
                                              {"name": "skills", "datatype": "Array"}]}
        storage = await raw_store(backend=backend, base=str(tmp_path), models=[doc],
                                  datasource=DatasourceConfig(name=DS, type="duckdb", database=":memory:"))
        loaded = await storage.get_dataset("dev_skills", data_source=DS)
        assert _skills(loaded).element_type is DataType.OPAQUE
        assert loaded is not None
        await storage.save_dataset(loaded)
        (saved,) = [c for c in (await raw_ossie(storage, "dev_skills"))["dataset"]["fields"] if c["name"] == "skills"]
        assert (slayer_payload(saved).get("field") or {}).get("element_type") == "Opaque", saved

    async def test_a_declared_element_type_survives_re_ingest(self) -> None:
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _dev_skills(_array("String")))
            assert _skills(loaded).element_type is DataType.STRING
            engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=os.path.join(tmp, "store")))
            try:
                resp = await engine.execute({"population": "dev_skills", "dimensions": ["dev_skills.id"],
                                             "filter": ["contains(dev_skills.skills, 'go')"]})
            finally:
                engine.close()
        assert [int(r["dev_skills.id"]) for r in resp.data] == [1]

    async def test_an_undeclared_element_type_stays_opaque_on_re_ingest(self) -> None:
        with _duckdb_file(*LIVE) as (ds, tmp):
            loaded = await _reingest(ds, tmp, _dev_skills({"datatype": "Array"}))
        assert (_skills(loaded).datatype, _skills(loaded).element_type) == (DataType.ARRAY, DataType.OPAQUE)

    def test_snowflake_re_inference_applies(self) -> None:
        model = SlayerDataset.model_validate({"name": "tagged", "sql": "SELECT id, tags FROM t", "data_source": "sf",
                                            "fields": [{"name": "id", "datatype": "Integer"},
                                                        {"name": "tags", "datatype": "Array"}]})
        updated, retyped = retyped_sql_fields(model, lists={"tags": ResultList(element_type=DataType.INTEGER,
                                                                                db_type="ARRAY")})
        tags = updated.get_field("tags")
        assert tags is not None
        assert (retyped, tags.element_type) == (["tags"], DataType.INTEGER)


async def _mcp(server: Any, *, name: str, arguments: dict[str, Any]) -> str:
    """The tool's text, or its error's when it raises."""
    try:
        blocks = (await server.call_tool(name=name, arguments=arguments)).content
    except ToolError as exc:
        return str(exc)
    return "\n".join(b.text for b in blocks if isinstance(b, TextContent))


class TestMCPSqlModeElementType:
    @contextlib.asynccontextmanager
    async def _server(self):
        with _duckdb_file(*LIVE) as (ds, tmp):
            storage = YAMLStorage(base_dir=os.path.join(tmp, "store"))
            await storage.save_datasource(ds)
            await storage.save_dataset(SlayerDataset(name="contractors", sql_table="contractors", data_source="test",
                                                 fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)]))
            yield create_mcp_server(storage=storage, _seed_help=False), storage

    async def test_create_model_canonicalises_sql_mode(self) -> None:
        async with self._server() as (server, storage):
            await _mcp(server, name="create_dataset", arguments={
                "name": "dev_skills", "data_source": "test", "sql": SKILLS_SQL,
                "fields": [{"name": "id", "datatype": "Integer"}, {"name": "skills", "datatype": "Array"}]})
            assert _skills(await storage.get_dataset("dev_skills")).element_type is DataType.OPAQUE

    async def test_create_model_refuses_a_table_backed_list(self) -> None:
        async with self._server() as (server, storage):
            out = await _mcp(server, name="create_dataset", arguments={
                "name": "raw_skills", "data_source": "test", "sql_table": "contractors",
                "fields": [{"name": "id", "datatype": "Integer"}, {"name": "skills", "datatype": "Array"}]})
            assert "skills" in out, out
            assert "element_type" in out, out
            assert await storage.get_dataset("raw_skills") is None

    async def test_edit_model_canonicalises_sql_mode(self) -> None:
        async with self._server() as (server, storage):
            await storage.save_dataset(_dev_skills(_array("String")).model_copy(update={"fields": [
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)]}))
            await _mcp(server, name="edit_dataset", arguments={
                "dataset_name": "dev_skills", "fields": [{"name": "skills", "datatype": "Array"}]})
            assert _skills(await storage.get_dataset("dev_skills")).element_type is DataType.OPAQUE

    async def test_edit_model_refuses_a_table_backed_list(self) -> None:
        async with self._server() as (server, storage):
            out = await _mcp(server, name="edit_dataset", arguments={
                "dataset_name": "contractors", "fields": [{"name": "skills", "datatype": "Array"}]})
            assert "skills" in out, out
            assert "element_type" in out, out
            stored = await storage.get_dataset("contractors")
            assert stored is not None
            assert stored.get_field("skills") is None
