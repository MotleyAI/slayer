"""Live Trino suite: the Presto-family checks on a ``trinodb/trino`` container, plus Trino's own.

The federation tests run a second Trino with live Postgres and MySQL catalogs.
Skipped when ``testcontainers[trino]`` or the Trino driver is missing, or Docker is unreachable.
"""

import contextlib
import json
from collections.abc import Generator, Iterator, Mapping
from datetime import datetime, time
from pathlib import Path
from typing import Any, Optional
from urllib.parse import quote

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests.integration._container_memory import TRINO_MEMORY
from tests.integration._live_env import skip_unavailable

pytest.importorskip("testcontainers.trino")
pytest.importorskip("trino.sqlalchemy")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.trino import TrinoContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from tests.integration._presto_family_suite import (  # ALLOW(import-not-top): imports the drivers gated above  # noqa: F401 — collected fixtures
    CATALOG,
    ConditionedRelationshipsChecks,
    ToManyRestrictionsChecks,
    DOTTED_CATALOG_PROPERTIES,
    DS,
    SLOW_SQL,
    TIMEOUT_ERROR,
    CrossModelAndMultistageChecks,
    DateFunctionsChecks,
    DistinctAndPercentilesChecks,
    Family,
    FamilyDottedSchemaChecks,
    FamilyNonNullIngestionChecks,
    FederationChecks,
    IngestionChecks,
    InvariantsChecks,
    ListsChecks,
    LogicalTypesChecks,
    MedianPercentileChecks,
    ModeAEscapingChecks,
    PagingChecks,
    PortableLibraryChecks,
    QueriesChecks,
    ResultCellsChecks,
    Server,
    StatAggregationsChecks,
    StatementTimeoutChecks,
    TimeOfDayChecks,
    TimePointChecks,
    TimeSpineChecks,
    TimeZoneChecks,
    TruncationChecks,
    WindowsChecks,
    pooled_run_time,
    seconds,
    base_env,
    base_storage,
    comments_ds,
    conditioned_storage,
    to_many_storage,
    cross_dataset_env,
    dates,
    dates_storage,
    decimal_storage,
    derived_chain_env,
    dev2120_storage,
    dev2458_storage,
    dotted_ds,
    non_null_ds,
    epoch_env,
    esc_storage,
    federation_env,
    ingest_ds,
    lists,
    log_env,
    logical_types_storage,
    planets_env,
    seeded_schema,
    spine_storage,
    windows,
    windows_storage,
    zones_engine,
    array_agg_storage,
    decimals_env,
    epoch_keeps_sub_seconds as test_epoch_keeps_microseconds,
    every_alias_failure_is_quoted as test_every_trino_alias_failure_is_quoted,
    test_a_case_differing_spelling_is_the_same_table,
    test_array_agg_same_value,
    test_cross_model_derived_columnsql,
    test_decimal_sum_preserves_exact_value,
    test_decimals_are_exact as test_decimals_are_exact_trino,
    test_filter_on_windowed_column,
    test_json_column_cells_are_the_servers_json_text,
    test_log10_log2_round_trip,
    test_warm_statement_costs_one_request,
    test_warm_statements_return_promptly,
)

pytestmark = pytest.mark.integration

_IMAGE = "trinodb/trino:483"


class TrinoFamily(Family):
    def datasource(self, server: Server, *, schema: str, catalog: str = CATALOG, name: str = DS) -> DatasourceConfig:
        return DatasourceConfig(name=name, type="trino", host=server.host, port=server.port,
                                database=f"{catalog}/{schema}", username=server.user)

    def comment_statements(self) -> list[str]:
        return [
            "CREATE TABLE customers (id INTEGER, name VARCHAR)",
            "CREATE TABLE orders (id INTEGER, amount DOUBLE, status VARCHAR)",
            "COMMENT ON TABLE orders IS 'All orders'",
            "COMMENT ON COLUMN orders.amount IS 'Order amount'",
        ]

    def session_property(self, dbapi_connection: Any, name: str) -> Optional[str]:
        return dbapi_connection._client_session.properties.get(name)

    @contextlib.contextmanager
    def start(self, *, config_dir: Path, catalogs: Mapping[str, str], network: Any = None) -> Generator[Server]:
        trino = TrinoContainer(_IMAGE, container_start_timeout=180, mem_limit=TRINO_MEMORY)
        for name, properties in catalogs.items():
            path = config_dir / f"{name}.properties"
            path.write_text(properties)
            trino.with_volume_mapping(str(path), f"/etc/trino/catalog/{name}.properties")
        if network is not None:
            trino.with_network(network)
        with trino as container:
            yield Server(family=self, host=container.get_container_host_ip(),
                         port=int(container.get_exposed_port(8080)), user=container.user)


FAMILY = TrinoFamily(
    name="trino", display="Trino", timestamp="TIMESTAMP(6)", timestamp_tz="TIMESTAMP(6) WITH TIME ZONE",
    epoch_rows=((1, "1970-01-01 00:00:00.999999", 0.999999), (2, "2024-01-01 00:00:01.500000", 1704067201.5)),
    time_literal=("10:30:00.123456", time(10, 30, 0, 123456)), fraction_digits=6, comments_catalog=CATALOG,
)


@pytest.fixture(scope="session", autouse=True)
def _docker_available_or_skip():
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        skip_unavailable(f"Docker not available: {exc}")


@pytest.fixture(scope="session")
def server(tmp_path_factory) -> Iterator[Server]:
    with FAMILY.start(config_dir=tmp_path_factory.mktemp("trino_catalogs"), catalogs=DOTTED_CATALOG_PROPERTIES) as up:
        yield up


class TestTrinoQueries(QueriesChecks):
    pass


class TestTrinoInvariants(InvariantsChecks):
    pass


class TestTrinoPaging(PagingChecks):
    pass


class TestTrinoMedianPercentile(MedianPercentileChecks):
    pass


class TestTrinoDistinctAndPercentiles(DistinctAndPercentilesChecks):
    pass


class TestTrinoStatAggregations(StatAggregationsChecks):
    pass


class TestCrossModelAndMultistageTrino(CrossModelAndMultistageChecks):
    pass


class TestTrinoFederation(FederationChecks):
    pass


class TestTrinoModeAEscaping(ModeAEscapingChecks):
    pass


class TestTrinoIngestion(IngestionChecks):
    pass


class TestTrinoStatementTimeout(StatementTimeoutChecks):
    def test_configured_value_restored(self, server: Server) -> None:
        props = quote(json.dumps({"query_max_run_time": "30m"}))
        client = SlayerSQLClient(datasource=DatasourceConfig(
            name="trino_configured", type="trino",
            connection_string=f"{FAMILY.url(server, schema='default')}?session_properties={props}",
        ))
        prior = pooled_run_time(client)
        assert seconds(prior["value"]) == 1800
        with pytest.raises(Exception, match=TIMEOUT_ERROR):
            client.execute_sync(SLOW_SQL, timeout_seconds=1)
        assert pooled_run_time(client) == prior


class TestTrinoDateFunctions(DateFunctionsChecks):
    pass


class TestTrinoTruncation(TruncationChecks):
    pass


class TestTrinoTimeSpine(TimeSpineChecks):
    pass


class TestTrinoLogicalTypes(LogicalTypesChecks):
    pass


class TestTrinoPortableLibrary(PortableLibraryChecks):
    pass


class TestTrinoWindows(WindowsChecks):
    pass


class TestTrinoConditionedRelationships(ConditionedRelationshipsChecks):
    pass


class TestTrinoLists(ListsChecks):
    pass


class TestTrinoResultCells(ResultCellsChecks):
    pass


class TestTrinoDottedSchema(FamilyDottedSchemaChecks):
    pass


class TestTrinoNonNullIngestion(FamilyNonNullIngestionChecks):
    pass


class TestTrinoTimeZones(TimeZoneChecks):
    pass


class TestTrinoTimeOfDay(TimeOfDayChecks):
    pass


class TestTrinoTimePoints(TimePointChecks):
    async def test_a_typed_timestamp_literal_keeps_its_fraction_in_a_query(
        self, base_env: SlayerQueryEngine,  # noqa: F811 — the imported fixture
    ) -> None:
        """A typed literal as a dimension and in an inline metric returns its microseconds."""
        stamp = "TIMESTAMP '2024-01-02 10:00:00.123456'"
        resp = await base_env.execute(SlayerQuery.model_validate({
            "population": "orders", "filters": ["orders.id = 1"],
            "dimensions": [{"field": stamp, "alias": "d"}], "metrics": [{"metric": f"max({stamp})", "alias": "m"}]}))
        want = datetime(2024, 1, 2, 10, 0, 0, 123456)
        assert [(r["d"], r["m"]) for r in resp.data] == [(want, want)], resp.sql


class TestTrinoToManyRestrictions(ToManyRestrictionsChecks):
    pass


_STAMPED = Aggregation(name="stamped", expression="MAX(CASE WHEN {value} > 0 THEN TIMESTAMP '2024-01-02 10:00:00.123456' END)")


@pytest.fixture(scope="module")
def stamped_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, ["CREATE TABLE amounts (id INTEGER, amount INTEGER)",
                                "INSERT INTO amounts VALUES (1, 5), (2, -5)"]) as schema:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("trino_stamped")))
        run_sync(storage.save_datasource(FAMILY.datasource(server, schema=schema)))
        run_sync(storage.save_dataset(SlayerDataset(
            name="amounts", source="amounts", data_source=DS, primary_key=["id"], aggregations=[_STAMPED],
            fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                    DatasetField(name="amount", datatype=DataType.INTEGER)])))
        yield storage


async def test_a_typed_timestamp_literal_keeps_its_fraction(stamped_storage: YAMLStorage) -> None:
    """Spec scenario "A Trino timestamp literal renders the same": Trino returns the fractional seconds."""
    resp = await SlayerQueryEngine(storage=stamped_storage).execute(SlayerQuery.model_validate({
        "population": "amounts", "dimensions": ["amounts.id"],
        "metrics": [{"metric": "stamped(amounts.amount)", "alias": "m"}]}))
    assert {int(r["amounts.id"]): r["m"] for r in resp.data} == {
        1: datetime(2024, 1, 2, 10, 0, 0, 123456), 2: None}, resp.sql
