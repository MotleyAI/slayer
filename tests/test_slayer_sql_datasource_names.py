"""Spec: lang/relations › A relation is a dataset named through its semantic model (the datasource name);
facade/statements › Earlier schema names keep resolving."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Iterator
from pathlib import Path

import pytest
import pytest_asyncio

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog, convert
from slayer.facade.catalog import RelationSnapshot, read_relations
from slayer.facade.statements import schema_aliases
from tests._dev2172_fixtures import Servers
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_gate_fixtures import QUERY_DS, Table
from tests._slayer_sql_doors import DOORS, door_run
from tests._slayer_sql_fixtures import (
    MODULE_LOOP, RELATION_ERROR, Backend, assert_rows, refused, result_rows, run, scott_engine, scott_fixtures,
)
from tests._slayer_sql_surfaces import scott_store
from tests._wire_fixtures import MODEL, flight_rows, flight_run, flight_schemas, pg_run, scott_servers

backend, scott = scott_fixtures()
SCOTT = ("emp", "dept", "salgrade", "pet", "bonus")
QUALIFIED_MEASURE = f"SELECT AGG({QUERY_DS}.emp.sum_sal) AS s FROM {QUERY_DS}.emp"
QUOTED = f'SELECT AGG(emp_count) AS n FROM "{QUERY_DS}"."emp"'
DESCRIBE_DATASOURCE = f"DESCRIBE {QUERY_DS}.emp"
DESCRIBE_MODEL = f"DESCRIBE {MODEL}.emp"
SPINE = ("SELECT date_trunc('year', timestamp) AS y FROM {relation} WHERE timestamp >= DATE '1981-01-01' "
         "AND timestamp < DATE '1983-01-01' GROUP BY 1 ORDER BY 1")
ORDERS = Table(name="orders", columns=(("id", "INT"), ("quantity", "INT")), rows=((1, 2), (2, 3)))
#: A semantic model named ``query`` in datasource ``other``.
QUERY_NAMED_MODEL = document_text(name=QUERY_DS, datasets=[dataset(
    "orders", primary_key=["id"], fields=[field("id", datatype="Integer"), field("quantity", datatype="Integer")])])


#: A model in datasource ``other`` declaring its own ``emp``, spelling ``DEPTNO``.
OTHER_EMP = document_text(name="other", datasets=[dataset(
    "emp", primary_key=["DEPTNO"], fields=[field("DEPTNO", datatype="Integer")])])


def _schemata(port: int) -> set[str]:
    return {name for (name,) in pg_run(port, "SELECT schema_name FROM information_schema.schemata").rows}


# --------------------------------------------------------------------------- #
# The datasource names a model's dataset
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_datasource_names_a_models_dataset(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await run(scott, QUALIFIED_MEASURE), [(29025,)], backend=backend)
    assert_rows(await run(scott, QUOTED), [(14,)], backend=backend)


@MODULE_LOOP
async def test_describe_through_the_datasource(scott: SlayerQueryEngine) -> None:
    through_model = await run(scott, DESCRIBE_MODEL)
    described = await run(scott, DESCRIBE_DATASOURCE)
    assert described.columns == through_model.columns
    assert described.data == through_model.data


async def test_a_model_scoped_metric_through_the_datasource(backend: Backend, tmp_path: Path) -> None:
    document = document_text(name="m1", datasets=[dataset(
        "orders", primary_key=["id"], fields=[field("id", datatype="Integer"), field("quantity", datatype="Integer")],
        metrics=[metric("total_quantity", "SUM(quantity)")])],
        metrics=[metric("total_twice", "AGG(orders.total_quantity) * 2")])
    async with scott_engine(backend, tmp_path, tables=[ORDERS], documents=[document]) as engine:
        response = await run(engine, f"SELECT total_twice AS t FROM {QUERY_DS}.orders")
    assert_rows(response, [(10,)], backend=backend)


@MODULE_LOOP
async def test_the_time_spine_through_its_datasource(scott: SlayerQueryEngine, backend: str) -> None:
    through_datasource = await run(scott, SPINE.format(relation=f"{QUERY_DS}.time_spine"))
    bare = await run(scott, SPINE.format(relation="time_spine"))
    assert len(through_datasource.data) == 2
    assert [str(row[0])[:4] for row in result_rows(through_datasource)] == ["1981", "1982"]
    assert_rows(through_datasource, result_rows(bare), backend=backend)


@pytest_asyncio.fixture
async def with_empty(backend: Backend, tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """The scott store plus datasource ``empty``, holding no dataset."""
    async with scott_engine(backend, tmp_path) as engine:
        here = await engine.storage.get_datasource(QUERY_DS)
        assert here is not None
        await engine.storage.save_datasource(DatasourceConfig.model_validate({**here.model_dump(), "name": "empty"}))
        yield engine


async def test_the_time_spine_through_a_datasource_with_no_datasets(with_empty: SlayerQueryEngine) -> None:
    response = await run(with_empty, SPINE.format(relation="empty.time_spine"))
    assert [str(row[0])[:4] for row in result_rows(response)] == ["1981", "1982"]


@pytest.mark.parametrize("data_source", [QUERY_DS, "empty"])
async def test_the_time_spine_runs_on_the_datasource_it_is_named_through(with_empty: SlayerQueryEngine,
                                                                         data_source: str) -> None:
    conversion = await convert(with_empty, SPINE.format(relation=f"{data_source}.time_spine"), conformance="slayer",
                               data_source=None)
    assert conversion.data_source == data_source


@MODULE_LOOP
async def test_the_catalog_lists_one_alias_per_datasource(scott: SlayerQueryEngine) -> None:
    models = await StorageCatalog(scott.storage).models()
    aliases = [m for m in models if m.alias]
    assert [(m.name, m.data_source) for m in aliases] == [(QUERY_DS, QUERY_DS)]
    assert set(SCOTT) <= set(aliases[0].datasets)
    assert MODEL in {m.name for m in models if not m.alias}


@MODULE_LOOP
async def test_a_wire_name_equal_to_its_datasources_name(scott: SlayerQueryEngine) -> None:
    base = StorageCatalog(scott.storage, engine=scott)
    snapshot = RelationSnapshot(base, await read_relations(base), aliases=schema_aliases({QUERY_DS: QUERY_DS}))
    conversion = await convert(scott, f"SELECT AGG(emp_count) AS n FROM {QUERY_DS}.emp", conformance="slayer",
                               data_source=None, catalog=snapshot)
    assert conversion.data_source == QUERY_DS
    aliases = [(m.name, m.data_source) for m in await snapshot.models() if m.alias]
    assert len(aliases) == len(set(aliases)), aliases


def test_the_wire_aliases_are_the_earlier_schema_names_only() -> None:
    assert schema_aliases({QUERY_DS: None}) == {"public": [QUERY_DS]}
    assert schema_aliases({QUERY_DS: "legacy", "other": None}) == {"legacy": [QUERY_DS], "public": ["other"]}


# --------------------------------------------------------------------------- #
# A model named like another datasource
# --------------------------------------------------------------------------- #
@pytest_asyncio.fixture
async def query_named_model(backend: Backend, tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """Datasource ``query`` holds scott; datasource ``other`` holds a semantic model ``query`` declaring ``orders``."""
    async with scott_engine(backend, tmp_path, tables=[ORDERS]) as engine:
        here = await engine.storage.get_datasource(QUERY_DS)
        assert here is not None
        await engine.storage.save_datasource(DatasourceConfig.model_validate({**here.model_dump(), "name": "other"}))
        await engine.storage.save_semantic_model_text(data_source="other", name=QUERY_DS, text=QUERY_NAMED_MODEL)
        yield engine


@pytest_asyncio.fixture
async def other_emp(backend: Backend, tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    """Datasource ``query`` holds scott; datasource ``other`` holds its own ``emp``, spelling ``DEPTNO``."""
    async with scott_engine(backend, tmp_path) as engine:
        here = await engine.storage.get_datasource(QUERY_DS)
        assert here is not None
        await engine.storage.save_datasource(DatasourceConfig.model_validate({**here.model_dump(), "name": "other"}))
        await engine.storage.save_semantic_model_text(data_source="other", name="other", text=OTHER_EMP)
        yield engine


async def test_a_stage_is_named_over_its_own_datasource(other_emp: SlayerQueryEngine) -> None:
    """A same-named dataset another datasource's read cached first never names the stage's columns."""
    catalog = StorageCatalog(other_emp.storage, engine=other_emp)
    await catalog._source_datasets("other")
    columns = await catalog.stage_columns({"population": "emp", "dimensions": ["emp.DeptNo"]}, stages=[],
                                          data_source=QUERY_DS)
    assert columns == ["deptno"]


@pytest.mark.parametrize("data_source", [None, QUERY_DS], ids=["no data_source", "data_source query"])
async def test_a_dataset_the_same_named_model_does_not_hold_reads_through_the_datasource(
        query_named_model: SlayerQueryEngine, backend: str, data_source: str | None) -> None:
    response = await run(query_named_model, f"SELECT AGG(emp_count) AS n FROM {QUERY_DS}.emp", data_source=data_source)
    assert_rows(response, [(14,)], backend=backend)


async def test_a_dataset_the_same_named_model_holds_reads_through_the_model(query_named_model: SlayerQueryEngine,
                                                                            backend: str) -> None:
    response = await run(query_named_model, f"SELECT COUNT(*) AS n FROM {QUERY_DS}.orders")
    assert_rows(response, [(2,)], backend=backend)


async def test_the_data_source_narrows_the_same_named_model_away(query_named_model: SlayerQueryEngine) -> None:
    refusal = await refused(query_named_model, f"SELECT COUNT(*) AS n FROM {QUERY_DS}.orders", RELATION_ERROR,
                            data_source=QUERY_DS)
    assert refusal.name == f"{QUERY_DS}.orders"


# --------------------------------------------------------------------------- #
# Every door: MCP, REST, the CLI, the Python client
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("datasource_names")
    asyncio.run(scott_store(base))
    return base


@pytest.mark.parametrize("door", DOORS)
async def test_the_datasource_names_a_dataset_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                            door: str) -> None:
    measured = await door_run(door, scott_base, QUALIFIED_MEASURE, monkeypatch=monkeypatch)
    assert [float(r["s"]) for r in measured.rows] == [29025]
    counted = await door_run(door, scott_base, QUOTED, monkeypatch=monkeypatch)
    assert counted.rows == [{"n": 14}]
    described = await door_run(door, scott_base, DESCRIBE_DATASOURCE, monkeypatch=monkeypatch)
    through_model = await door_run(door, scott_base, DESCRIBE_MODEL, monkeypatch=monkeypatch)
    assert described.rows == through_model.rows
    assert {"empno", "sum_sal"} <= {r["column_name"] for r in described.rows}


# --------------------------------------------------------------------------- #
# The Postgres wire and Flight SQL
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with scott_servers(tmp_path_factory.mktemp("datasource_names_wire")) as running:
        yield running


def test_the_datasource_name_on_both_wires(servers: Servers) -> None:
    statement = f"SELECT AGG(emp_count) AS n FROM {QUERY_DS}.emp"
    assert pg_run(servers.pg_port, statement).rows == [(14,)]
    assert flight_rows(flight_run(servers.flight_port, statement)) == [(14,)]


def test_the_datasource_names_a_dataset_on_both_wires(servers: Servers) -> None:
    for run_on in (lambda sql: pg_run(servers.pg_port, sql).rows, lambda sql: flight_rows(flight_run(
            servers.flight_port, sql))):
        assert [float(s) for (s,) in run_on(QUALIFIED_MEASURE)] == [29025]
        assert run_on(QUOTED) == [(14,)]
        assert run_on(DESCRIBE_DATASOURCE) == run_on(DESCRIBE_MODEL)


def test_datasource_names_are_not_listed(servers: Servers) -> None:
    schemata = _schemata(servers.pg_port)
    flight = set(flight_schemas(servers.flight_port))
    assert MODEL in schemata
    assert MODEL in flight
    assert QUERY_DS not in schemata
    assert QUERY_DS not in flight
