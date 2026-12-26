"""Live PrestoDB suite: the Presto-family checks on a ``prestodb/presto`` container, plus Presto's own.

The container holds the ``memory`` catalog, an empty ``dotted`` memory catalog, a ``hive`` catalog on a file
metastore (it keeps comments) and ``tpch``; the federation tests run a second Presto with live Postgres and MySQL
catalogs. Skipped when ``testcontainers`` or PyHive is missing, or Docker is unreachable.
"""

from __future__ import annotations

import contextlib
from collections.abc import Generator, Iterator, Mapping
from datetime import time
from pathlib import Path
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects.reflection import TableLocation
from tests._non_null_ingestion import NonNullSeed
from tests.integration._live_env import skip_unavailable
from tests.integration._tier2_smoke import ingest_and_aggregate

pytest.importorskip("testcontainers.core.container")
pytest.importorskip("pyhive.presto")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from tests.integration import _presto_container  # ALLOW(import-not-top): imports the drivers gated above
from tests.integration._presto_family_suite import (  # ALLOW(import-not-top): imports the drivers gated above  # noqa: F401 — collected fixtures
    CATALOG,
    ConditionedRelationshipsChecks,
    ToManyRestrictionsChecks,
    DOTTED_CATALOG_PROPERTIES,
    DS,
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
    SubMillisecondRefusalChecks,
    TimeOfDayChecks,
    TimePointChecks,
    TimeSpineChecks,
    TimeZoneChecks,
    TruncationChecks,
    WindowsChecks,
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
    non_null_schema,
    epoch_env,
    esc_storage,
    federation_env,
    ingest_ds,
    lists,
    log_env,
    logical_types_storage,
    planets_env,
    spine_storage,
    windows,
    windows_storage,
    zones_engine,
    array_agg_storage,
    decimals_env,
    epoch_keeps_sub_seconds as test_epoch_keeps_milliseconds,
    every_alias_failure_is_quoted as test_every_presto_alias_failure_is_quoted,
    test_a_case_differing_spelling_is_the_same_table,
    test_array_agg_same_value,
    test_cross_model_derived_columnsql,
    test_decimal_sum_preserves_exact_value,
    test_decimals_are_exact,
    test_filter_on_windowed_column,
    test_json_column_cells_are_the_servers_json_text,
    test_log10_log2_round_trip,
    test_warm_statement_costs_one_request,
    test_warm_statements_return_promptly,
)

pytestmark = pytest.mark.integration

_HIVE = "hive"


class PrestoFamily(Family):
    def datasource(self, server: Server, *, schema: str, catalog: str = CATALOG, name: str = DS) -> DatasourceConfig:
        return DatasourceConfig(name=name, type="presto", host=server.host, port=server.port, username=server.user,
                                catalog=catalog, schema_name=schema)

    def comment_statements(self) -> list[str]:
        """Presto has no ``COMMENT ON``: ``CREATE TABLE … COMMENT`` sets both."""
        return [
            "CREATE TABLE customers (id INTEGER, name VARCHAR)",
            "CREATE TABLE orders (id INTEGER, amount DOUBLE COMMENT 'Order amount', status VARCHAR) "
            "COMMENT 'All orders'",
        ]

    def session_property(self, dbapi_connection: Any, name: str) -> Optional[str]:
        return dbapi_connection.cursor()._session_props.get(name)

    @contextlib.contextmanager
    def start(self, *, config_dir: Path, catalogs: Mapping[str, str], network: Any = None) -> Generator[Server]:
        built = _presto_container.container(config_dir=config_dir, catalogs=catalogs)
        if network is not None:
            built = built.with_network(network)
        with built as started:
            try:
                host, port = _presto_container.wait_ready(started)
            except _presto_container.NotReady as exc:
                skip_unavailable(str(exc))
            yield Server(family=self, host=host, port=port, user=_presto_container.USER)


FAMILY = PrestoFamily(
    name="presto", display="Presto", timestamp="TIMESTAMP", timestamp_tz="TIMESTAMP WITH TIME ZONE",
    epoch_rows=((1, "1970-01-01 00:00:00.999", 0.999), (2, "2024-01-01 00:00:00.123", 1704067200.123)),
    time_literal=("10:30:00.123", time(10, 30, 0, 123000)), fraction_digits=3, comments_catalog=_HIVE,
    engine_kwargs={"connect_args": {"poll_interval": 0.05}},
)


@pytest.fixture(scope="session", autouse=True)
def _docker_available_or_skip() -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        skip_unavailable(f"Docker not available: {exc}")


@pytest.fixture(scope="session")
def server(tmp_path_factory) -> Iterator[Server]:
    catalogs = {**DOTTED_CATALOG_PROPERTIES, _HIVE: _presto_container.HIVE_CATALOG}
    with FAMILY.start(config_dir=tmp_path_factory.mktemp("presto_catalogs"), catalogs=catalogs) as up:
        yield up


class TestPrestoQueries(QueriesChecks):
    pass


class TestPrestoInvariants(InvariantsChecks):
    pass


class TestPrestoPaging(PagingChecks):
    pass


class TestPrestoMedianPercentile(MedianPercentileChecks):
    pass


class TestPrestoDistinctAndPercentiles(DistinctAndPercentilesChecks):
    pass


class TestPrestoStatAggregations(StatAggregationsChecks):
    pass


class TestCrossModelAndMultistagePresto(CrossModelAndMultistageChecks):
    pass


class TestPrestoFederation(FederationChecks):
    pass


class TestPrestoModeAEscaping(ModeAEscapingChecks):
    pass


class TestPrestoIngestion(IngestionChecks):
    pass


class TestPrestoStatementTimeout(StatementTimeoutChecks):
    pass


class TestPrestoDateFunctions(DateFunctionsChecks):
    pass


class TestPrestoTruncation(TruncationChecks):
    pass


class TestPrestoTimeSpine(TimeSpineChecks):
    pass


class TestPrestoLogicalTypes(LogicalTypesChecks):
    pass


class TestPrestoPortableLibrary(PortableLibraryChecks):
    pass


class TestPrestoWindows(WindowsChecks):
    pass


class TestPrestoConditionedRelationships(ConditionedRelationshipsChecks):
    pass


class TestPrestoLists(ListsChecks):
    pass


class TestPrestoResultCells(ResultCellsChecks):
    async def test_map_and_row_cells_are_objects(self, server: Server) -> None:
        """Spec: database/execution › Map and row cells are objects."""
        client = SlayerSQLClient(datasource=server.datasource("default"))
        try:
            [row] = (await client.execute(
                sql="SELECT MAP(ARRAY['a', 'b'], ARRAY[1, 2]) AS mp, CAST(ROW(1, 'x') AS ROW(a BIGINT, b VARCHAR)) AS r",
            )).rows
        finally:
            await client.aclose()
            client.close()
        assert row == {"mp": {"a": 1, "b": 2}, "r": {"a": 1, "b": "x"}}, row


class TestPrestoDottedSchema(FamilyDottedSchemaChecks):
    pass


class TestPrestoNonNullIngestion(FamilyNonNullIngestionChecks):
    """Presto's memory connector refuses NOT NULL: both columns are nullable."""

    seed = NonNullSeed(keys=False, not_null=False)

    @pytest.fixture(scope="class")
    def non_null_ds(self, server: Server) -> Iterator[DatasourceConfig]:
        with non_null_schema(server, not_null=False) as ds:
            yield ds


class TestPrestoTimeZones(TimeZoneChecks):
    pass


class TestPrestoTimeOfDay(TimeOfDayChecks):
    pass


class TestPrestoTimePoints(TimePointChecks):
    pass


class TestPrestoSubMillisecondRefusals(SubMillisecondRefusalChecks):
    pass


# ---------------------------------------------------------------------------
# Presto's own: bounded strings, decimals and arrays in ``memory``; another catalog; cross-catalog types
# ---------------------------------------------------------------------------

_SMOKE_SEED = [
    "CREATE SCHEMA memory.slayer",
    "CREATE TABLE memory.slayer.orders (id bigint, status varchar(25), amount decimal(12,2), tags array(bigint))",
    "INSERT INTO memory.slayer.orders VALUES "
    "(1, 'paid', DECIMAL '100.25', ARRAY[1, 2]), (2, 'paid', DECIMAL '200.50', ARRAY[3]), "
    "(3, 'open', DECIMAL '50.00', ARRAY[])",
]


@pytest.fixture(scope="module")
def smoke(server: Server) -> Iterator[Server]:
    server.run(_SMOKE_SEED)
    try:
        yield server
    finally:
        server.run(["DROP TABLE memory.slayer.orders", "DROP SCHEMA memory.slayer"])


def _smoke_datasource(server: Server, **overrides: Any) -> DatasourceConfig:
    fields: dict[str, Any] = dict(type="presto", host=server.host, port=server.port, username=server.user,
                                  catalog="memory", schema_name="slayer")
    return DatasourceConfig(name="presto_live", **{**fields, **overrides})


async def test_presto_runs_end_to_end_with_its_column_types(smoke: Server) -> None:
    result = await ingest_and_aggregate(_smoke_datasource(smoke), table="orders", metric="sum({t}.amount)")
    assert result.field("orders", "status").datatype is DataType.STRING
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    tags = result.field("orders", "tags")
    assert (tags.datatype, tags.element_type) == (DataType.ARRAY, DataType.INTEGER)
    assert float(result.value()) == pytest.approx(350.75)


async def test_presto_reads_another_catalog(smoke: Server) -> None:
    ds = _smoke_datasource(smoke, catalog="tpch", schema_name="tiny")
    result = await ingest_and_aggregate(ds, table="nation", metric="count({t}.*)")
    assert result.value() == 25


async def test_a_table_in_another_catalog_keeps_its_types(smoke: Server) -> None:
    client = SlayerSQLClient(_smoke_datasource(smoke, catalog="tpch", schema_name="tiny"))
    try:
        found = await client.reflect_columns(TableLocation(name="orders", schema_name="slayer", catalog="memory"))
    finally:
        await client.aclose()
        client.close()
    columns = {c.name: c for c in found}
    assert columns["status"].narrowed_type is DataType.STRING
    assert columns["amount"].narrowed_type is DataType.DECIMAL
    assert (columns["tags"].type, columns["tags"].element_type) == (DataType.ARRAY, DataType.INTEGER)


class TestPrestoToManyRestrictions(ToManyRestrictionsChecks):
    pass
