"""Smoke tests: plan/generate SQL against converted Cube datasets.

These don't just assert converter *output* — they
push the converted datasets through the engine's typed pipeline + SQL generation, which
is where mapping breaks actually surface (e.g. a facade metric that
referenced a Cube measure *name* instead of the underlying field would raise
"Column '<name>' not found" at binding).
"""


import pytest

from slayer.core.models import DatasourceConfig
from slayer.core.query import QueryDimension, SlayerQuery
from slayer.cube.converter import CubeToSlayerConverter
from slayer.cube.models import (
    CubeCube,
    CubeDimension,
    CubeJoin,
    CubeMeasure,
    CubeMeasureFilter,
    CubeProject,
    CubeView,
    CubeViewCubeRef,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import assert_rows

DS = "cube_ds"
_ORDERS = Table(name="orders", columns=(("id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE"), ("customer_id", "INT")),
                rows=((1, "completed", 10.0, 101), (2, "open", 20.0, 101), (3, "completed", 5.0, 102)))
_CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("ltv", "DOUBLE")),
                   rows=((101, "Ann", 100.0), (102, "Bo", 50.0)))


def _orders_customers_view_project() -> CubeProject:
    return CubeProject(
        cubes=[
            CubeCube(
                name="orders", sql_table="public.orders",
                joins=[CubeJoin(name="customers", relationship="many_to_one",
                                sql="{CUBE}.customer_id = {customers.id}")],
                measures=[
                    CubeMeasure(name="count", type="count"),
                    CubeMeasure(name="total_revenue", type="sum", sql="{CUBE}.amount"),
                    CubeMeasure(name="completed_revenue", type="sum", sql="{CUBE}.amount",
                                filters=[CubeMeasureFilter(sql="{CUBE}.status = 'completed'")]),
                ],
                dimensions=[
                    CubeDimension(name="id", sql="{CUBE}.id", type="number", primary_key=True),
                    CubeDimension(name="status", sql="{CUBE}.status", type="string"),
                    CubeDimension(name="customer_id", sql="{CUBE}.customer_id", type="number"),
                ],
            ),
            CubeCube(
                name="customers", sql_table="public.customers",
                measures=[CubeMeasure(name="lifetime_value", type="sum", sql="{CUBE}.ltv")],
                dimensions=[
                    CubeDimension(name="id", sql="{CUBE}.id", type="number", primary_key=True),
                    CubeDimension(name="name", sql="{CUBE}.name", type="string"),
                ],
            ),
        ],
        views=[CubeView(name="orders_overview", cubes=[
            CubeViewCubeRef(join_path="orders", includes=["count", "total_revenue",
                                                          "completed_revenue", "status"]),
            CubeViewCubeRef(join_path="orders.customers", prefix=True,
                            includes=["name", "lifetime_value"]),
        ])],
    )


async def _save_converted(tmp_path) -> tuple[SlayerQueryEngine, dict]:
    result = CubeToSlayerConverter(
        project=_orders_customers_view_project(), data_source=DS).convert()
    storage = YAMLStorage(base_dir=str(tmp_path))
    # The typed pipeline resolves the datasource to pick a
    # dialect, so the converted datasets need one saved alongside them (the
    # legacy _enrich path took the dialect as a bare SQLGenerator argument).
    await storage.save_datasource(
        DatasourceConfig(name=DS, type="sqlite", database=":memory:")
    )
    for model in result.datasets:
        await storage.save_dataset(model)
    engine = SlayerQueryEngine(storage=storage)
    return engine, {m.name: m for m in result.datasets}


async def _gen_sql(engine: SlayerQueryEngine, query: SlayerQuery) -> str:
    """Render ``query`` through the typed pipeline.

    Was ``engine._enrich`` + ``SQLGenerator.generate(
    enriched=...)``. Going through ``execute(dry_run=True)`` exercises the same
    thing this module is actually for — that a converted Cube dataset survives
    resolution and SQL generation — and covers more of the path than the two
    legacy calls did. The ``model`` argument is gone: it only ever restated
    ``query.population``, which the engine resolves from storage itself.
    """
    resp = await engine.execute(query, dry_run=True)
    assert resp.sql is not None, "dry-run returned no SQL"
    return resp.sql


@pytest.mark.parametrize("backend", IN_PROCESS)
async def test_view_cross_model_measure_resolves_to_underlying_column(backend, tmp_path):
    """The view's `customers_lifetime_value` reads the customers member's metric through the composite."""
    cube_project = _orders_customers_view_project()
    for cube in cube_project.cubes:
        cube.sql_table = cube.name
    provider = file_provider(backend, tmp_path / "db", [_ORDERS, _CUSTOMERS])
    async with gate_engine(provider, tmp_path / "engine", data_source=DS) as engine:
        converter = CubeToSlayerConverter(project=cube_project, data_source=DS)
        await converter.collect_metadata(client=engine.client_for(provider.datasource(DS)))
        datasets = converter.convert().datasets
        composites = [d for d in datasets if "composite" in d.model_dump(mode="json", exclude_none=True, by_alias=True)]
        assert [d.name for d in composites] == ["orders_overview"]
        for dataset in datasets:
            if dataset not in composites:
                await engine.storage.save_dataset(dataset, _validate=False)
        await engine.storage.save_dataset(composites[0])
        response = await engine.execute({
            "population": "orders_overview", "dimensions": ["orders_overview.status"],
            "metrics": ["orders_overview.customers_lifetime_value"]})
    assert_rows(response, [("completed", 150), ("open", 100)], backend=backend, ordered=False)


async def test_view_status_dimension_generates(tmp_path):
    engine, _models = await _save_converted(tmp_path)
    query = SlayerQuery.model_validate({
        "population": "orders_overview",
        "dimensions": [QueryDimension(field="orders_overview.status")],
        "metrics": [{"metric": "orders_overview.total_revenue"}],
    })
    sql = await _gen_sql(engine, query)
    assert "status" in sql.lower()


async def test_filtered_and_unfiltered_measures_emit_distinct_sql(tmp_path):
    """Codex #4 at the SQL layer: total_revenue (plain SUM) and
    completed_revenue (SUM over CASE WHEN) must both appear, distinctly."""
    engine, _models = await _save_converted(tmp_path)
    query = SlayerQuery.model_validate({
        "population": "orders",
        "metrics": [{"metric": "orders.total_revenue"}, {"metric": "orders.completed_revenue"}],
    })
    sql = await _gen_sql(engine, query)
    assert sql.lower().count("sum(") >= 2
    assert "case" in sql.lower()  # the filtered one wraps amount in CASE WHEN
