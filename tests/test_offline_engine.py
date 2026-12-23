"""Spec: cli/compile › An offline compile opens nothing; An offline compile assumes an unknown server; An untyped field
compiles as an unknown type, with a warning — each database reach of an offline engine meets its unreachable
outcome."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
import pytest_asyncio
import sqlglot

from slayer.core.errors import MeasureCatalogError, ServerVersionError, SlayerError
from slayer.core.models import DatasourceConfig
from slayer.core.source_measures import MeasureRelation
from slayer.core.warnings import UntypedFieldsWarning
from slayer.database.offline import OfflineClient, OfflineDatabaseError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.importer import import_osi
from slayer.sql.session_policy import ScopedTable
from slayer.storage.yaml_storage import YAMLStorage
from tests._compile_fixtures import SCOTT, SHOP_LABELS, SHOP_MODEL, Reaches, no_connection, write_model

TIME_OF_DAY = "SELECT ename FROM scott_model.emp WHERE TIME '10:00:00' < TIME '11:00:00'"
# ``doubled`` reads a source column no field declares, so a resolve asks for live column types.
PORTABLE_MODEL = SHOP_MODEL.replace(
    "    metrics:\n",
    "      - name: doubled\n        datatype: Integer\n        expression: {sql: amount * 2}\n    metrics:\n",
)


class _Offline:
    def __init__(self, engine: SlayerQueryEngine, datasource: DatasourceConfig, reaches: Reaches) -> None:
        self.engine, self.datasource, self.reaches = engine, datasource, reaches


async def _offline(base: Path, *, ds_type: str, models: list[Path]) -> AsyncGenerator[_Offline]:
    """An offline engine over ``models``, loaded through it; every connection reach refused and recorded."""
    with no_connection() as reaches:
        storage = YAMLStorage(base_dir=str(base / "store"), embeddings=False)
        datasource = DatasourceConfig.model_validate({"name": "shop", "type": ds_type, "host": "h", "database": "d"})
        await storage.save_datasource(datasource)
        engine = SlayerQueryEngine(storage=storage, offline=True)
        for model in models:
            result = await import_osi(storage=engine.storage, path=model, data_source="shop", engine=engine)
            assert result.stored, result.render_report()
            assert not result.refused, result.render_report()
        try:
            yield _Offline(engine, datasource, reaches)
        finally:
            await engine.aclose()
    assert reaches.calls == []


@pytest_asyncio.fixture
async def shop(tmp_path: Path) -> AsyncGenerator[_Offline]:
    async for offline in _offline(tmp_path, ds_type="postgres", models=[write_model(tmp_path, PORTABLE_MODEL)]):
        yield offline


@pytest_asyncio.fixture
async def clickhouse(tmp_path: Path) -> AsyncGenerator[_Offline]:
    async for offline in _offline(tmp_path, ds_type="clickhouse", models=[SCOTT]):
        yield offline


def test_documents_load_through_an_offline_engine(shop: _Offline) -> None:
    """The fixture loaded the model through the offline engine without a reach; its teardown asserts none."""
    assert shop.reaches.calls == []


def test_one_offline_client_for_every_datasource(shop: _Offline) -> None:
    other = DatasourceConfig(name="other", type="snowflake", host="h", database="d")
    client = shop.engine.client_for(shop.datasource)
    assert isinstance(client, OfflineClient)
    assert shop.engine.client_for(other) is client
    assert shop.reaches.calls == []


async def test_every_call_on_the_offline_client_raises(shop: _Offline) -> None:
    client = shop.engine.client_for(shop.datasource)
    with pytest.raises(OfflineDatabaseError):
        await client.server_profile()
    with pytest.raises(OfflineDatabaseError):
        await client.get_result_column_types("SELECT 1")
    with pytest.raises(OfflineDatabaseError):
        await client.execute("SELECT 1")


async def test_an_untyped_field_stays_untyped_with_a_typed_warning(shop: _Offline) -> None:
    response = await shop.engine.execute(SHOP_LABELS, dry_run=True)
    assert response.sql
    [warning] = [w for w in response.warnings if isinstance(w, UntypedFieldsWarning)]
    assert warning.fields == ["orders.label"]
    assert "orders.label" in warning.human_message()


async def test_no_untyped_warning_without_an_untyped_read(shop: _Offline) -> None:
    response = await shop.engine.execute({"dimensions": ["orders.id"], "metrics": ["orders.order_count"]},
                                         dry_run=True)
    assert not [w for w in response.warnings if isinstance(w, UntypedFieldsWarning)]


async def test_live_column_types_of_a_portable_definition_stay_unknown(shop: _Offline) -> None:
    response = await shop.engine.execute({"dimensions": ["orders.id"], "metrics": ["sum(orders.doubled)"]},
                                         dry_run=True)
    assert response.sql
    assert shop.reaches.calls == []


async def test_a_time_of_day_on_an_unknown_clickhouse_server(clickhouse: _Offline) -> None:
    with pytest.raises(ServerVersionError):
        await clickhouse.engine.execute_slayer_sql(TIME_OF_DAY, dry_run=True)


async def test_a_correlated_exists_on_an_unknown_clickhouse_server(clickhouse: _Offline) -> None:
    statement = sqlglot.parse_one("SELECT 1 AS n WHERE EXISTS (SELECT 1 AS m)", dialect="clickhouse")
    associated: set[str] = set()
    with pytest.raises(SlayerError, match="correlated EXISTS"):
        await clickhouse.engine._require_correlated_subqueries(
            dialect="clickhouse", datasource=clickhouse.datasource, planned_list=[], statement=statement,
            associated=associated)


async def test_the_connection_catalog_and_column_presence_are_unconfirmed(shop: _Offline) -> None:
    assert await shop.engine._own_catalog(shop.datasource, catalog="elsewhere") == (False, None)
    assert await shop.engine._column_present(datasource=shop.datasource, scoped_table=ScopedTable(name="orders"),
                                             column="id") is None


async def test_a_measure_catalog_read_fails_as_on_an_unreachable_database(shop: _Offline) -> None:
    relation = MeasureRelation(graph="g")
    with pytest.raises(MeasureCatalogError):
        await shop.engine._read_measure_catalog(relation, datasource=shop.datasource)


async def test_executing_on_an_offline_engine_raises(shop: _Offline) -> None:
    with pytest.raises(OfflineDatabaseError):
        await shop.engine.execute(SHOP_LABELS)
