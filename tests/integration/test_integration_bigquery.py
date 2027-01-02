"""Live BigQuery integration tests for comment/description ingestion.

Runs against a real GCP project: requires ``GCP_PROJECT_ID`` plus Application
Default Credentials (``GOOGLE_APPLICATION_CREDENTIALS`` or ambient ADC), and a
service account allowed to create/delete datasets in that project. Skips
cleanly when the env var or credentials are absent (local dev machines);
fails loudly when credentials exist but lack dataset-create rights, so a CI
permissions regression is visible rather than silently skipped.

A uniquely-named temporary dataset (with a description) is created, populated
with commented tables, ingested, and deleted on teardown.
"""

import contextlib
import json
import os
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.errors import AggArgumentError, SchemaDriftError
from slayer.core.models import Aggregation, DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import (
    ingest_datasource_idempotent,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.schema_drift import EditDatasetDelete, WholeDatasetDelete, validate_datasource
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient, SqlClient
from slayer.sql.dialects.bigquery import BigqueryDialect
from slayer.storage.yaml_storage import YAMLStorage
from tests._cast_fixtures import check_author_casts, check_try_cast_targets
from tests._dev2120_fixtures import (
    DOCS_ROWS,
    LIB,
    check_library,
    check_native_json,
    contractors_dataset,
    contractors_statements,
    lib_dataset,
    server_literal,
    server_table_statements as dev2120_table_statements,
)
from tests._dev2137_fixtures import as_list, assignments_dataset, assignments_statements, check_lists, num
from tests.integration._conditioned_suite import (
    check_boundary,
    check_points,
    check_query_backed_hop,
    check_tiers,
    server_statements as conditioned_statements,
    suite_datasets as conditioned_datasets,
)
from tests._to_many_restrictions import (
    SCENARIOS as TO_MANY_SCENARIOS,
    run_scenario,
    server_statements as to_many_statements,
    suite_datasets as to_many_datasets,
)
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_dataset, mixed_numbers_statements
from tests._sql_mode_retype_fixtures import (
    check_query_carries_finding,
    check_reingest_retypes,
    check_validation_finding,
    sql_shapes,
    stale_sql_dataset,
)
from tests.integration._bigquery_sweep import TEST_DATASET_PREFIX, stale_test_datasets
from tests.integration._json_cells import check_json_cells
from tests.integration._one_request import PATHS, assert_one_request_each, run_three
from tests.integration import _dev2458_matrix as dev2458
from tests import _dev2530_fixtures as dev2530
from tests._dev2457_fixtures import column as window_column, ints
from tests import _dev2399_fixtures as dev2399
from tests._dev2243_fixtures import metric as dev2243_metric
from tests._dev2243_fixtures import store_document
from tests._dataset_access_fixtures import mcp_text
from tests._engine_helpers import owned_query_engine
from tests._non_null_ingestion import NonNullIngestionChecks, NonNullSeed
from tests._reserved_alias_probe import (
    BIGQUERY_KEYWORDS,
    keyword_universe,
    unquoted_alias_failures,
)
from slayer.storage.base import StorageBackend

pytest.importorskip("sqlalchemy_bigquery")
bigquery = pytest.importorskip("google.cloud.bigquery")
_google_http = pytest.importorskip("google.cloud._http")
_api_errors = pytest.importorskip("google.api_core.exceptions")
BadRequest, Forbidden, GoogleAPIError = _api_errors.BadRequest, _api_errors.Forbidden, _api_errors.GoogleAPIError
DefaultCredentialsError = pytest.importorskip("google.auth.exceptions").DefaultCredentialsError

pytestmark = pytest.mark.integration

_PROJECT = os.environ.get("GCP_PROJECT_ID")
_DATASET_DESCRIPTION = "Dataset for SLayer ingestion tests"


def _created(client: Any, item: Any) -> datetime | None:
    try:
        return client.get_dataset(item.reference).created
    except GoogleAPIError:  # unknown creation time: keep the dataset
        return None


def _sweep_stale_test_datasets(client: Any) -> None:
    """Drop test datasets leaked by runs killed before teardown."""
    found = [
        (item.dataset_id, _created(client, item)) for item in client.list_datasets(project=_PROJECT)
        if item.dataset_id.startswith(TEST_DATASET_PREFIX)
    ]
    for dataset_id in stale_test_datasets(found, now=datetime.now(UTC)):
        client.delete_dataset(f"{_PROJECT}.{dataset_id}", delete_contents=True, not_found_ok=True)


@pytest.fixture(scope="module")
def bq_dataset():
    """Temp dataset with a description + commented tables; dropped on teardown."""
    if not _PROJECT:
        pytest.skip("GCP_PROJECT_ID not set — live BigQuery tests need a billing project")
    try:
        client = bigquery.Client(project=_PROJECT)
    except DefaultCredentialsError as exc:
        pytest.skip(f"No Google Application Default Credentials: {exc}")
    dataset_id = f"{TEST_DATASET_PREFIX}{uuid.uuid4().hex[:12]}"
    dataset = bigquery.Dataset(f"{_PROJECT}.{dataset_id}")
    dataset.description = _DATASET_DESCRIPTION
    try:
        _sweep_stale_test_datasets(client)
        client.create_dataset(dataset)
    except Forbidden as exc:
        client.close()
        pytest.fail(
            f"Service account cannot create datasets in {_PROJECT} "
            f"(grant roles/bigquery.user or dataEditor): {exc}"
        )
    except Exception:
        client.close()
        raise
    try:
        orders = bigquery.Table(
            f"{_PROJECT}.{dataset_id}.orders",
            schema=[
                bigquery.SchemaField("id", "INTEGER", description="Order id"),
                bigquery.SchemaField(
                    "amount", "FLOAT", description="Order amount in USD"
                ),
                bigquery.SchemaField("status", "STRING"),
                bigquery.SchemaField(
                    "payload",
                    "RECORD",
                    fields=[
                        bigquery.SchemaField(
                            "city", "STRING", description="City in the payload"
                        ),
                    ],
                    description="Structured payload",
                ),
            ],
        )
        orders.description = "All orders"
        client.create_table(orders)
        client.create_table(bigquery.Table(
            f"{_PROJECT}.{dataset_id}.plain",
            schema=[bigquery.SchemaField("x", "INTEGER")],
        ))
        yield client, dataset_id
    finally:
        client.delete_dataset(
            f"{_PROJECT}.{dataset_id}", delete_contents=True, not_found_ok=True
        )
        client.close()


def _ds_config(dataset_id: str, *, name: str = "bqtest", description: str | None = None):
    # Dataset-qualified URL so table names reflect bare (not "dataset.table").
    return DatasourceConfig(
        name=name,
        type="bigquery",
        connection_string=f"bigquery://{_PROJECT}/{dataset_id}",
        description=description,
    )


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=sql_client, **kwargs)
    finally:
        await sql_client.aclose()
        sql_client.close()


@pytest.fixture
async def client_for(tmp_path: Path) -> AsyncIterator[Callable[[DatasourceConfig], SqlClient]]:
    """An engine's client builder; its clients are released at teardown."""
    engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "client_engine")))
    try:
        yield engine.client_for
    finally:
        await engine.aclose()
        engine.close()


@pytest.fixture(scope="module")
def bq_datasets(bq_dataset) -> tuple[dict[str, SlayerDataset], str]:
    _, dataset_id = bq_dataset
    models = run_sync(_ingest(_ds_config(dataset_id), schema=dataset_id))
    return {m.name: m for m in models}, dataset_id


class TestBigQueryCommentIngestion:
    def test_column_descriptions_imported(self, bq_datasets: tuple[dict[str, SlayerDataset], str]) -> None:
        models, _ = bq_datasets
        cols = {c.name: c for c in models["orders"].fields}
        assert cols["id"].description == "Order id"
        assert cols["amount"].description == "Order amount in USD"
        assert cols["status"].description is None

    def test_table_description_imported(self, bq_datasets: tuple[dict[str, SlayerDataset], str]) -> None:
        models, _ = bq_datasets
        assert models["orders"].description == "All orders"
        assert models["plain"].description is None

    def test_record_column_description(self, bq_datasets: tuple[dict[str, SlayerDataset], str]) -> None:
        models, _ = bq_datasets
        cols = {c.name: c for c in models["orders"].fields}
        assert cols["payload"].description == "Structured payload"
        # Flattened RECORD subfields (dotted names) never become fields.
        assert not any("." in name for name in cols)

    def test_a_struct_subfield_is_not_a_field(self, bq_datasets: tuple[dict[str, SlayerDataset], str]) -> None:
        """Spec: models/field-expressions › A BigQuery STRUCT subfield is not a field."""
        models, _ = bq_datasets
        assert [c.name for c in models["orders"].fields] == ["id", "amount", "status", "payload"]

    def test_types_sanity(self, bq_datasets: tuple[dict[str, SlayerDataset], str]) -> None:
        models, _ = bq_datasets
        cols = {c.name: c for c in models["orders"].fields}
        assert cols["id"].datatype is DataType.INTEGER
        assert cols["amount"].datatype is DataType.FLOAT


class TestBigQueryDatasetDescription:
    async def test_dataset_description_fills_datasource(
        self, bq_dataset, tmp_path: Path, client_for
    ) -> None:
        _, dataset_id = bq_dataset
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        ds = _ds_config(dataset_id)
        await storage.save_datasource(ds)

        result = await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )
        assert result.datasource_described is True
        loaded = await storage.get_datasource("bqtest")
        assert loaded.description == _DATASET_DESCRIPTION

        # Re-ingest with the reloaded datasource: no-op, nothing re-reported.
        result2 = await ingest_datasource_idempotent(
            datasource=loaded, storage=storage, client=client_for(loaded), schema=dataset_id
        )
        assert result2.datasource_described is False

    async def test_preset_description_untouched(
        self, bq_dataset, tmp_path: Path, client_for
    ) -> None:
        _, dataset_id = bq_dataset
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        ds = _ds_config(dataset_id, name="bqtest2", description="user text")
        await storage.save_datasource(ds)

        result = await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )
        assert result.datasource_described is False
        loaded = await storage.get_datasource("bqtest2")
        assert loaded.description == "user text"


class TestBigQueryReingest:
    async def test_fill_if_empty_and_preservation(
        self, bq_dataset, tmp_path: Path, client_for
    ) -> None:
        _, dataset_id = bq_dataset
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        ds = _ds_config(dataset_id)
        await storage.save_datasource(ds)
        await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )

        loaded = await storage.get_dataset("orders", data_source="bqtest")
        for c in loaded.fields:
            if c.name == "amount":
                c.description = None
            if c.name == "status":
                c.description = "hand-authored"
        await storage.save_dataset(loaded)

        result = await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )
        addition = next(a for a in result.additions if a.dataset_name == "orders")
        assert addition.described_fields == ["amount"]
        loaded2 = await storage.get_dataset("orders", data_source="bqtest")
        cols = {c.name: c for c in loaded2.fields}
        assert cols["amount"].description == "Order amount in USD"
        assert cols["status"].description == "hand-authored"

    async def test_new_commented_column_arrives_with_description(
        self, bq_dataset, tmp_path: Path, client_for
    ) -> None:
        client, dataset_id = bq_dataset
        storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
        ds = _ds_config(dataset_id)
        await storage.save_datasource(ds)
        await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )

        table = client.get_table(f"{_PROJECT}.{dataset_id}.orders")
        table.schema = list(table.schema) + [
            bigquery.SchemaField("discount", "FLOAT", description="Discount applied"),
        ]
        client.update_table(table, ["schema"])

        result = await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )
        addition = next(a for a in result.additions if a.dataset_name == "orders")
        assert "discount" in addition.new_fields
        assert "discount" not in addition.described_fields
        loaded = await storage.get_dataset("orders", data_source="bqtest")
        discount = next(c for c in loaded.fields if c.name == "discount")
        assert discount.description == "Discount applied"


@pytest.fixture
def second_dataset(bq_dataset):
    """Another dataset in the project, holding a same-named ``plain`` twin."""
    client, _ = bq_dataset
    other_id = f"{TEST_DATASET_PREFIX}{uuid.uuid4().hex[:12]}"
    client.create_dataset(bigquery.Dataset(f"{_PROJECT}.{other_id}"))
    try:
        client.create_table(bigquery.Table(
            f"{_PROJECT}.{other_id}.plain",
            schema=[bigquery.SchemaField("ghost", "STRING")],
        ))
        yield other_id
    finally:
        client.delete_dataset(f"{_PROJECT}.{other_id}", delete_contents=True, not_found_ok=True)


class TestBigQueryDriftWithSecondDataset:
    async def test_bare_models_resolve_in_the_url_dataset(
        self, bq_dataset, second_dataset, client_for, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _, dataset_id = bq_dataset
        ds = _ds_config(dataset_id, name="bqdrift")
        models = await ingestion.ingest_datasource_async(ds, client=client_for(ds))
        assert {m.source_table() for m in models} == {"orders", "plain"}
        plain = next(m for m in models if m.name == "plain")
        plain.fields.append(DatasetField(name="ghost", datatype=DataType.STRING))

        sent: list[str] = []
        real = _google_http.JSONConnection.api_request

        def _record(self: Any, method: str, path: str, *args: Any, **kwargs: Any) -> Any:
            sent.append(json.dumps([method, path, kwargs.get("query_params"), kwargs.get("data")], default=str))
            return real(self, method, path, *args, **kwargs)

        monkeypatch.setattr(_google_http.JSONConnection, "api_request", _record)
        entries = await validate_datasource(datasource=ds, datasets=models, client=client_for(ds))

        assert [
            (type(e).__name__, e.dataset_name, e.remove.fields if isinstance(e, EditDatasetDelete) else None)
            for e in entries
        ] == [("EditDatasetDelete", "plain", ["ghost"])]
        assert sent, "validation must reach the service"
        assert [r for r in sent if second_dataset in r] == []


async def test_default_schema_is_the_url_dataset_without_a_request(bq_dataset, monkeypatch: pytest.MonkeyPatch) -> None:
    bq_client, dataset_id = bq_dataset
    second = f"{_PROJECT}.{TEST_DATASET_PREFIX}{uuid.uuid4().hex[:12]}"
    bq_client.create_dataset(bigquery.Dataset(second))
    ds = _ds_config(dataset_id, name="bqdefault")

    def _no_request(*_args, **_kwargs):
        raise AssertionError("a request was made to resolve the default schema")

    sa_engine = engine_factory.get_engine(ds)
    monkeypatch.setattr(sa_engine, "connect", _no_request)
    monkeypatch.setattr(sa_engine, "raw_connection", _no_request)
    client = SlayerSQLClient(datasource=ds)
    try:
        assert await client.default_schema() == dataset_id
    finally:
        client.close()
        engine_factory.invalidate_engine(ds)
        bq_client.delete_dataset(second, delete_contents=True, not_found_ok=True)


def test_every_bigquery_alias_failure_is_quoted(bq_dataset) -> None:
    client, dataset_id = bq_dataset
    dry_run = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)

    def fails(sql: str) -> bool:
        try:
            client.query(sql, job_config=dry_run)
        except BadRequest:
            return True
        return False

    assert unquoted_alias_failures(
        dialect="bigquery", words=keyword_universe(BIGQUERY_KEYWORDS), table=f"{dataset_id}.plain", column="x",
        fails=fails, workers=8,
    ) == []


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions, regex, json, mixed-type-coercion, string-matching)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def bq_dev2120_storage(bq_dataset, tmp_path_factory):
    client, dataset_id = bq_dataset
    for stmt in dev2120_table_statements(LIB, dialect="bigquery", prefix=f"{dataset_id}."):
        client.query(stmt).result()
    rows = ", ".join(f"({rid}, PARSE_JSON({server_literal(doc, kind='TEXT', dialect='bigquery')}))"
                     for rid, doc in DOCS_ROWS)
    client.query(f"CREATE TABLE {dataset_id}.docs (id INT64, payload JSON)").result()
    client.query(f"INSERT INTO {dataset_id}.docs VALUES {rows}").result()
    client.query(f"CREATE TABLE {dataset_id}.events (id INT64, zoned_ts TIMESTAMP, wall_ts DATETIME)").result()
    client.query(f"INSERT INTO {dataset_id}.events VALUES {_EVENT_ROWS}").result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_dev2120")))
    run_sync(storage.save_datasource(ds))
    run_sync(storage.save_dataset(lib_dataset(data_source=ds.name)))
    for model in run_sync(_ingest(ds, include_tables=["docs", "events"])):
        run_sync(storage.save_dataset(model))
    return storage


async def test_dev2120_library(bq_dev2120_storage) -> None:
    await check_library(SlayerQueryEngine(storage=bq_dev2120_storage))


async def test_try_cast_integer_targets(bq_dev2120_storage) -> None:
    await check_try_cast_targets(SlayerQueryEngine(storage=bq_dev2120_storage), dataset=LIB.name)


async def test_author_casts(bq_dev2120_storage) -> None:
    await check_author_casts(SlayerQueryEngine(storage=bq_dev2120_storage), dataset=LIB.name)


async def test_dev2120_native_json_column(bq_dev2120_storage) -> None:
    await check_native_json(SlayerQueryEngine(storage=bq_dev2120_storage))


_EVENT_ROWS = ("(1, TIMESTAMP '2024-02-29 10:00:00 UTC', DATETIME '2024-02-29 10:00:00'), "
               "(2, TIMESTAMP '2025-06-01 23:30:00 UTC', DATETIME '2025-06-01 23:30:00')")


async def test_dev2120_zoned_timestamp_column(bq_dev2120_storage: StorageBackend) -> None:
    model = await bq_dev2120_storage.get_dataset("events", data_source="bqtest")
    assert model is not None
    db_types = {c.name: c.db_type for c in model.fields if c.name in ("zoned_ts", "wall_ts")}
    assert db_types == {"zoned_ts": "TIMESTAMP", "wall_ts": None}
    engine = SlayerQueryEngine(storage=bq_dev2120_storage)
    for column in ("zoned_ts", "wall_ts"):
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "events", "dimensions": ["events.id", {"field": f"date_add(events.{column}, 1, 'day')", "alias": "v"}],
            "filters": [f"events.{column} < now()", f"events.{column} > date_add(now(), -36500, 'day')"],
        }))
        got = {int(r["events.id"]): r["v"] for r in resp.data}
        assert got == {1: datetime(2024, 3, 1, 10, 0), 2: datetime(2025, 6, 2, 23, 30)}, (column, resp.sql)
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "events",
            "dimensions": ["events.id", f"events.{column}", {"field": f"date_trunc('month', events.{column})", "alias": "bucket"}],
        }))
        rows = {int(r["events.id"]): (r[f"events.{column}"], r["bucket"]) for r in resp.data}
        assert rows == {1: (datetime(2024, 2, 29, 10, 0), datetime(2024, 2, 1)),
                        2: (datetime(2025, 6, 1, 23, 30), datetime(2025, 6, 1))}, (column, resp.sql)


# ---------------------------------------------------------------------------
# List fields: REPEATED fields (spec: models/list-columns, models/schema-drift, queries/list-functions,
# queries/list-children, aggregations/collect)
# ---------------------------------------------------------------------------


def _stale_contractors(data_source: str) -> SlayerDataset:
    """``contractors`` as stored before list fields: ``skills`` as TEXT."""
    return SlayerDataset(name="stale", source="contractors", data_source=data_source, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="skills", datatype=DataType.STRING)], primary_key=['id'])


@pytest.fixture(scope="module")
def bq_lists(bq_dataset, tmp_path_factory):
    client, dataset_id = bq_dataset
    prefix = f"{dataset_id}."
    for stmt in [*contractors_statements(dialect="bigquery", prefix=prefix),
                 *assignments_statements(dialect="bigquery", prefix=prefix),
                 *mixed_numbers_statements(dialect="bigquery", prefix=prefix)]:
        client.query(stmt).result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_lists")))
    run_sync(storage.save_datasource(ds))
    for model in (contractors_dataset(data_source=ds.name), assignments_dataset(data_source=ds.name),
                  mixed_numbers_dataset(data_source=ds.name), _stale_contractors(ds.name)):
        run_sync(storage.save_dataset(model))
    return storage, ds


async def test_lists(bq_lists) -> None:
    await check_lists(SlayerQueryEngine(storage=bq_lists[0]), dialect="bigquery")


async def test_mixed_numeric_lists(bq_lists) -> None:
    await check_mixed_numbers(SlayerQueryEngine(storage=bq_lists[0]))


def test_repeated_field_ingested(bq_lists) -> None:
    (model,) = run_sync(_ingest(bq_lists[1], include_tables=["contractors"]))
    skills = model.get_field("skills")
    assert skills is not None
    assert (skills.datatype, skills.element_type) == (DataType.ARRAY, DataType.STRING)
    assert "STRING" in (skills.db_type or "").upper(), skills.db_type


async def test_refused_group_by_on_a_stale_list_column_is_drift(bq_lists) -> None:
    engine = SlayerQueryEngine(storage=bq_lists[0])
    stale = SlayerQuery.model_validate({"population": "stale", "dimensions": ["stale.skills"]})
    with pytest.raises(SchemaDriftError) as info:
        await engine.execute(stale)
    assert "skills" in str(info.value), str(info.value)
    assert "ingest" in str(info.value).lower(), str(info.value)


# NUMERIC / BIGNUMERIC ingest as DOUBLE: collect's typed ``[]`` fallback must unify with their ARRAY_AGG.
_AMOUNT_ROWS = ("(1, 'a', NUMERIC '1.5', BIGNUMERIC '1.5', 1), (2, 'a', NUMERIC '2.25', BIGNUMERIC '2.25', 2), "
                "(3, 'a', NUMERIC '1.5', BIGNUMERIC '1.5', 1), (4, 'b', NULL, NULL, NULL)")
_AMOUNT_FIELDS = ("n", "big", "i")


@pytest.fixture(scope="module")
def bq_amounts(bq_dataset, tmp_path_factory):
    client, dataset_id = bq_dataset
    client.query(f"CREATE TABLE {dataset_id}.amounts "
                 "(id INT64, team STRING, n NUMERIC, big BIGNUMERIC, i INT64)").result()
    client.query(f"INSERT INTO {dataset_id}.amounts VALUES {_AMOUNT_ROWS}").result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_amounts")))
    run_sync(storage.save_datasource(ds))
    for model in run_sync(_ingest(ds, include_tables=["amounts"])):
        run_sync(storage.save_dataset(model))
    return storage


async def test_collect_over_exact_numerics(bq_amounts) -> None:
    resp = await SlayerQueryEngine(storage=bq_amounts).execute(SlayerQuery.model_validate({
        "population": "amounts", "dimensions": ["amounts.team"],
        "metrics": [{"metric": f"collect(amounts.{c})", "alias": f"{c}_set"} for c in _AMOUNT_FIELDS],
    }))
    got = {r["amounts.team"]: {c: [num(v) for v in as_list(r[f"{c}_set"]) or ()] for c in _AMOUNT_FIELDS}
           for r in resp.data}
    assert got == {"a": {"n": [1.5, 2.25], "big": [1.5, 2.25], "i": [1.0, 2.0]},
                   "b": {"n": [], "big": [], "i": []}}, resp.sql
    assert all(r[f"{c}_set"] is not None for r in resp.data for c in _AMOUNT_FIELDS), resp.data


# --------------------------------------------------------------------------- #
# Spec: aggregations/distinct-and-percentiles — percentiles are exact on BigQuery.
# --------------------------------------------------------------------------- #
# Team a: 1.5, 2.25, 1.5 (n, big) and 1, 2, 1 (i); team b: NULL only.
_MEDIANS = {"n": (1.5, 2.1), "big": (1.5, 2.1), "i": (1.0, 1.8)}


@pytest.mark.parametrize("dimensions", [[], ["amounts.team"]], ids=["scalar", "grouped"])
async def test_median_and_percentile(bq_amounts, dimensions: list[str]) -> None:
    metrics = [m for c in _AMOUNT_FIELDS for m in (
        {"metric": f"median(amounts.{c})", "alias": f"{c}_median"},
        {"metric": f"percentile(amounts.{c}, p=0.9)", "alias": f"{c}_p90"})]
    resp = await SlayerQueryEngine(storage=bq_amounts).execute(SlayerQuery.model_validate({
        "population": "amounts", "dimensions": dimensions, "metrics": metrics,
        "order": [{"field": "n_median", "direction": "desc"}],
    }))

    def cells(row: dict[str, Any]) -> dict[str, tuple[float | None, float | None]]:
        return {c: (num(row[f"{c}_median"]), num(row[f"{c}_p90"])) for c in _AMOUNT_FIELDS}

    raw = [r[f"{c}_{m}"] for r in resp.data for c in _AMOUNT_FIELDS for m in ("median", "p90")]
    assert all(type(v) is float for v in raw if v is not None), raw  # FLOAT64, not NUMERIC / INT64
    expected = {c: pytest.approx(v) for c, v in _MEDIANS.items()}
    if dimensions:
        got = {r["amounts.team"]: cells(r) for r in resp.data}
        assert got == {"a": expected, "b": {c: (None, None) for c in _AMOUNT_FIELDS}}, resp.sql
    else:
        assert [cells(r) for r in resp.data] == [expected], resp.sql


def _f(text: str) -> str:
    return f"CAST('{text}' AS FLOAT64)"


# (id, g, k, d, x). BigQuery sorts NaN below -inf, so {NaN, -inf, +inf} sorts NaN, -inf, +inf.
_STATS_ROWS = [
    (1, "a", "0.5", "2024-01-05", "1.0"), (2, "a", "0.5", "2024-01-25", "4.0"),
    (3, "a", "0.0", "2024-02-10", "2.0"), (4, "a", "NULL", "2024-02-20", "NULL"),
    (5, "b", "0.0", "2024-03-05", "6.0"), (6, "b", "NULL", "2024-03-15", "3.0"),
    (7, "b", "NULL", "2024-04-10", "9.0"), (8, "b", "0.5", "2024-04-20", "NULL"),
    (9, "c", "1.5", "2024-12-05", _f("nan")), (10, "c", "1.5", "2024-12-15", _f("inf")),
    (11, "c", "1.5", "2024-12-25", _f("-inf")),
]
_PARITY_P = {"p0": 0.0, "p25": 0.25, "p90": 0.9, "p100": 1.0}
# BigQuery stores -0.0 as 0.0, so the key's -0.0 is made at query time.
_K_SQL = "CASE WHEN id = 5 THEN -k ELSE k END"
_AUTHOR_FORMULAS = {
    "q25": "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value})",
    "q25d": "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value} DESC)",
    "d25d": "PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY {value} DESC)",
    "d0d": "PERCENTILE_DISC(0) WITHIN GROUP (ORDER BY {value} DESC)",
}
_AUTHOR_METRICS = [{"metric": f"{name}(stats.x)", "alias": name} for name in _AUTHOR_FORMULAS]
_FILTERED_FORMULAS = {f"{name}_f": f"{sql} FILTER (WHERE {{value}} > 1)" for name, sql in _AUTHOR_FORMULAS.items()}
_NAN, _INF = float("nan"), float("inf")


@pytest.fixture(scope="module")
def bq_stats(bq_dataset, tmp_path_factory):
    client, dataset_id = bq_dataset
    values = ", ".join(f"({i}, '{g}', {k}, DATE '{d}', {x})" for i, g, k, d, x in _STATS_ROWS)
    client.query(f"CREATE TABLE {dataset_id}.stats (id INT64, g STRING, k FLOAT64, d DATE, x FLOAT64)").result()
    client.query(f"INSERT INTO {dataset_id}.stats VALUES {values}").result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_stats")))
    run_sync(storage.save_datasource(ds))
    (model,) = run_sync(_ingest(ds, include_tables=["stats"]))
    k_signed = DatasetField(name="k_signed", expression=_K_SQL, datatype=DataType.FLOAT)
    aggregations = [Aggregation(name=name, expression=sql)
                    for name, sql in {**_AUTHOR_FORMULAS, **_FILTERED_FORMULAS}.items()]
    run_sync(storage.save_dataset(model.model_copy(update={
        "fields": [*model.fields, k_signed], "aggregations": [*model.aggregations, *aggregations]})))
    return storage, client, dataset_id


def _cells(row: dict[str, Any], names: Any) -> dict[str, Any]:
    return {n: pytest.approx(num(row[n]), nan_ok=True) if row[n] is not None else None for n in names}


async def test_float64_dimension_groups_as_group_by(bq_stats) -> None:
    storage, client, dataset_id = bq_stats
    (negative_zeros,) = client.query(
        f"SELECT COUNTIF(k = 0 AND IEEE_DIVIDE(1, k) < 0) FROM (SELECT {_K_SQL} AS k FROM {dataset_id}.stats)").result()
    assert negative_zeros[0] == 1
    resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "stats", "dimensions": ["stats.k_signed"],
        "metrics": [{"metric": "median(stats.x)", "alias": "median"}, {"metric": "percentile(stats.x, p=0.9)", "alias": "p90"},
                    {"metric": "percentile_disc(stats.x, p=0.5)", "alias": "disc"}, *_AUTHOR_METRICS],
    }))
    names = ["median", "p90", "disc", *_AUTHOR_FORMULAS]
    got = {r["stats.k_signed"]: [num(r[n]) for n in names] for r in resp.data}
    # Keys 0.5: 1, 4 · zero: 2, 6 · NULL: 3, 9 · 1.5: NaN, -inf, +inf.
    expected = {0.5: [2.5, 3.7, 1.0, 1.75, 3.25, 4.0, 4.0], 0.0: [4.0, 5.6, 2.0, 3.0, 5.0, 6.0, 6.0],
                None: [6.0, 8.4, 3.0, 4.5, 7.5, 9.0, 9.0], 1.5: [-_INF, _NAN, -_INF, _NAN, _NAN, _INF, _INF]}
    assert resp.sql is not None
    assert "THEN -" in resp.sql, resp.sql  # the -0.0 key reaches the GROUP BY
    assert len(resp.data) == 4, (resp.data, resp.sql)
    assert got.keys() == expected.keys(), (resp.data, resp.sql)
    for key, values in expected.items():
        assert got[key] == [pytest.approx(v, nan_ok=True) for v in values], (key, resp.sql)


async def test_an_author_filter_clause_equals_a_query_filter(bq_stats) -> None:
    storage, _client, _dataset_id = bq_stats
    engine = SlayerQueryEngine(storage=storage)

    async def rows(metrics: list[str], filters: list[str]) -> dict[Any, list[Any]]:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "stats", "dimensions": ["stats.g"], "filters": filters,
            "metrics": [{"metric": f"{m}(stats.x)", "alias": m} for m in metrics]}))
        return {r["stats.g"]: [num(r[m]) for m in metrics] for r in resp.data}

    filtered, plain = await rows([*_FILTERED_FORMULAS], []), await rows([*_AUTHOR_FORMULAS], ["stats.x > 1"])
    # Group a keeps 2.0 and 4.0, b keeps 3.0, 6.0 and 9.0; c keeps +inf only (NaN > 1 is false).
    assert filtered.keys() >= plain.keys(), (filtered, plain)
    for key, values in plain.items():
        assert filtered[key] == [pytest.approx(v, nan_ok=True) for v in values], key


async def test_results_equal_native_percentiles(bq_stats) -> None:
    storage, client, dataset_id = bq_stats
    metrics = [{"metric": "median(stats.x)", "alias": "median"}, *_AUTHOR_METRICS[:2],
               *({"metric": f"percentile(stats.x, p={p})", "alias": f"cont_{n}"} for n, p in _PARITY_P.items()),
               *({"metric": f"percentile_disc(stats.x, p={p})", "alias": f"disc_{n}"} for n, p in _PARITY_P.items())]
    resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "stats", "dimensions": ["stats.g"], "metrics": metrics}))
    native_columns = {"median": "PERCENTILE_CONT(x, 0.5)", "q25": "PERCENTILE_CONT(x, 0.25)",
                      "q25d": "PERCENTILE_CONT(x, 0.75)",
                      **{f"cont_{n}": f"PERCENTILE_CONT(x, {p})" for n, p in _PARITY_P.items()},
                      **{f"disc_{n}": f"PERCENTILE_DISC(x, {p})" for n, p in _PARITY_P.items()}}
    columns = ", ".join(f"{sql} OVER (PARTITION BY g) AS {n}" for n, sql in native_columns.items())
    native = {r["g"]: {n: r[n] for n in native_columns}
              for r in client.query(f"SELECT DISTINCT g, {columns} FROM {dataset_id}.stats").result()}
    got = {r["stats.g"]: {n: num(r[n]) for n in native_columns} for r in resp.data}
    assert set(got) == set(native) == {"a", "b", "c"}, resp.data
    for g, cells in native.items():
        assert got[g] == _cells(cells, native_columns), (g, resp.sql)


async def test_author_ordered_set_formulas_ungrouped(bq_stats) -> None:
    storage, client, dataset_id = bq_stats
    resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "stats", "metrics": [{"metric": "percentile(stats.x, p=0.75)", "alias": "p75"}, *_AUTHOR_METRICS]}))
    (row,) = resp.data
    (native,) = client.query(f"SELECT DISTINCT PERCENTILE_CONT(x, 0.75) OVER () AS p75 FROM {dataset_id}.stats").result()
    # Non-NULL values sort NaN, -inf, 1, 2, 3, 4, 6, 9, +inf.
    assert {n: num(row[n]) for n in ["p75", *_AUTHOR_FORMULAS]} == _cells(
        {"p75": native["p75"], "q25": 1.0, "q25d": native["p75"], "d25d": 6.0, "d0d": _INF},
        ["p75", *_AUTHOR_FORMULAS]), resp.sql


async def test_trailing_window_median(bq_stats) -> None:
    resp = await SlayerQueryEngine(storage=bq_stats[0]).execute(SlayerQuery.model_validate({
        "population": "stats", "time_dimensions": [{"field": "stats.d", "granularity": "month"}],
        "metrics": [{"metric": "median(stats.x, window='90d')", "alias": "w"}],
    }))
    got = {str(r["stats.d"])[:7]: num(r["w"]) for r in resp.data}
    assert got == {"2024-01": 2.5, "2024-02": 2.0, "2024-03": 3.0, "2024-04": 4.5,
                   "2024-12": float("-inf")}, resp.sql


# Last in the module: re-ingest re-types the shared ``stale`` dataset too. The BigQuery driver reports a
# REPEATED result column by its element type, so only sqlglot typing finds the list (no untypeable shape).
@pytest.mark.parametrize(("sql", "column", "element"), sql_shapes(table="contractors", field="scores", untypeable=None))
async def test_sql_mode_list_retype(bq_lists: tuple[StorageBackend, Any], sql: str, column: str, element: DataType) -> None:
    storage, ds = bq_lists
    engine = SlayerQueryEngine(storage=storage)
    await storage.save_dataset(stale_sql_dataset(sql=sql, field=column, data_source=ds.name))
    await check_validation_finding(engine, data_source=ds.name, field=column)
    await check_query_carries_finding(engine, field=column)
    await check_reingest_retypes(engine, datasource=ds, table="contractors", field=column, element=element)


# ---------------------------------------------------------------------------
# A warm statement costs one request
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", PATHS)
def test_warm_statement_costs_one_request(bq_dataset, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    sent: list[str] = []

    def _spy(name: str) -> None:
        real = getattr(bigquery.Client, name)

        def _call(self: Any, query: str, *args: Any, **kwargs: Any) -> Any:
            sent.append(query)
            return real(self, query, *args, **kwargs)

        monkeypatch.setattr(bigquery.Client, name, _call)

    # Each query job is one request to the service.
    _spy("query")
    _spy("query_and_wait")
    _, dataset_id = bq_dataset
    run_three(
        SlayerSQLClient(datasource=_ds_config(dataset_id)), path=path,
        sql=lambda marker: f"SELECT '{marker}' AS m",
    )
    assert_one_request_each(sent)


# --------------------------------------------------------------------------- #
# Spec: aggregations/distinct-and-percentiles — the analytic PERCENTILE_DISC collapsed by MAX (NULL keys, no GROUP BY,
# several keys) and percentile_approx as the exact percentile.
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def bq_dev2458(bq_dataset, tmp_path_factory):
    client, dataset_id = bq_dataset
    for stmt in dev2458.statements(dialect="bigquery", prefix=f"{dataset_id}."):
        client.query(stmt).result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_dev2458")))
    run_sync(storage.save_datasource(ds))
    for model in dev2458.datasets(data_source=ds.name):
        run_sync(storage.save_dataset(model))
    return storage


@pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_exact], ids=lambda c: c.__name__)
async def test_distinct_and_percentiles(bq_dev2458, check) -> None:
    await dev2458.run_check(check, storage=bq_dev2458)


async def test_var_samp_is_the_sample_variance(bq_dev2458) -> None:
    """Groups a (10, 20, 30, 40, 60, NULL), b (5, 5, 7, 9), all-NULL c and NULL (50, 70)."""
    resp = await SlayerQueryEngine(storage=bq_dev2458).execute(SlayerQuery.model_validate({
        "population": "pq", "dimensions": ["pq.grp"], "metrics": [{"metric": "var_samp(pq.amount)", "alias": "v"}]}))
    got = {r["pq.grp"]: r["v"] for r in resp.data}
    assert got == {"a": pytest.approx(370.0), "b": pytest.approx(11 / 3), "c": None, None: pytest.approx(200.0)}, \
        resp.sql


# --------------------------------------------------------------------------- #
# Spec: queries/window-functions — BigQuery runs or refuses every window shape it rejects.
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def bq_windows_storage(bq_dataset, tmp_path_factory):
    client, dataset_id = bq_dataset
    for stmt in dev2530.server_statements("bigquery", prefix=f"{dataset_id}."):
        client.query(stmt).result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_windows")))
    run_sync(storage.save_datasource(ds))
    for model in dev2530.server_datasets(data_source=ds.name):
        run_sync(storage.save_dataset(model))
    return storage


@pytest.mark.parametrize("check", [dev2530.check_bigquery_range_null_placement, dev2530.check_bigquery_orderless],
                         ids=lambda c: c.__name__)
async def test_window_frames(bq_windows_storage, check) -> None:
    await check(SlayerQueryEngine(storage=bq_windows_storage))


async def test_a_running_total_keeps_its_null_placement(bq_windows_storage) -> None:
    """Spec scenario "A BigQuery running total keeps its null placement": scores 5, 10, then the NULL."""
    running = "SUM(scores.score) OVER (ORDER BY scores.score ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
    got = ints(await window_column(SlayerQueryEngine(storage=bq_windows_storage), "scores", running))
    assert got == {3: 5, 1: 15, 2: 15}


async def test_a_name_holding_a_backtick_stays_one_identifier(bq_windows_storage) -> None:
    """An alias holding a backtick names one relation; result keys are plain."""
    resp = await SlayerQueryEngine(storage=bq_windows_storage).execute(SlayerQuery.model_validate({
        "population": {"dataset": "scores", "alias": "s`x", "joins": []}, "distinct_dimension_values": False,
        "dimensions": [{"field": '"s`x".id', "alias": "id"}, {"field": '"s`x".score', "alias": "score"}]}))
    assert {int(r["id"]): r["score"] for r in resp.data} == {1: 10, 2: None, 3: 5}, resp.sql


# ---------------------------------------------------------------------------
# Case-insensitive datasets (spec: models/table-names, models/schema-drift)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def bq_case_datasets():
    """Datasets ``…_CI`` (created ``is_case_insensitive``) and ``…_CS`` (ordinary), each holding ``Orders``."""
    if not _PROJECT:
        pytest.skip("GCP_PROJECT_ID not set — live BigQuery tests need a billing project")
    try:
        client = bigquery.Client(project=_PROJECT)
    except DefaultCredentialsError as exc:
        pytest.skip(f"No Google Application Default Credentials: {exc}")
    stem = f"{TEST_DATASET_PREFIX}{uuid.uuid4().hex[:12]}"
    ids = {"ci": f"{stem}_CI", "cs": f"{stem}_CS"}
    try:
        for kind, dataset_id in ids.items():
            dataset = bigquery.Dataset(f"{_PROJECT}.{dataset_id}")
            dataset.is_case_insensitive = kind == "ci"
            client.create_dataset(dataset)
            client.create_table(bigquery.Table(f"{_PROJECT}.{dataset_id}.Orders", schema=[
                bigquery.SchemaField("id", "INTEGER"), bigquery.SchemaField("amount", "INTEGER")]))
        yield ids
    finally:
        for dataset_id in ids.values():
            client.delete_dataset(f"{_PROJECT}.{dataset_id}", delete_contents=True, not_found_ok=True)
        client.close()


def _lower_orders(dataset_id: str) -> SlayerDataset:
    """``Orders`` of ``dataset_id`` spelled all lower-case."""
    return SlayerDataset(name="orders", source=f"{dataset_id.lower()}.orders", data_source="bqtest", fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
    ])


async def _bq_deletes(ds: DatasourceConfig, datasets: list[SlayerDataset]) -> list[str]:
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        entries = await validate_datasource(datasource=ds, datasets=datasets, client=sql_client)
    finally:
        await sql_client.aclose()
        sql_client.close()
    return [e.dataset_name for e in entries if isinstance(e, WholeDatasetDelete)]


class TestBigQueryCaseInsensitiveDatasets:
    @pytest.mark.parametrize(("kind", "deleted"), [("ci", []), ("cs", ["orders"])])
    async def test_a_flagged_dataset_folds_its_names(self, bq_case_datasets: dict[str, str], kind: str,
                                                     deleted: list[str]) -> None:
        """Spec: models/schema-drift › A case-insensitive BigQuery dataset."""
        ds = _ds_config(bq_case_datasets["cs"])
        assert await _bq_deletes(ds, [_lower_orders(bq_case_datasets[kind])]) == deleted

    async def test_an_unreadable_flag_compares_exactly(self, bq_case_datasets: dict[str, str],
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
        """Spec: models/schema-drift › BigQuery's case-insensitive datasets cannot be read."""

        def unreadable(self: Any, *, connection: Any, inspector: Any) -> Any:
            raise BadRequest("INFORMATION_SCHEMA.SCHEMATA_OPTIONS needs a region qualifier")

        monkeypatch.setattr(BigqueryDialect, "reflect_name_equality", unreadable)
        ds = _ds_config(bq_case_datasets["cs"])
        assert await _bq_deletes(ds, [_lower_orders(bq_case_datasets["ci"])]) == ["orders"]


# ---------------------------------------------------------------------------
# Measure-relation sources: GRAPH_EXPAND (spec: compatibility/measure-relation-sources)
# ---------------------------------------------------------------------------
_MR_ORDERS = ("(1, 'EU', DATE '2024-01-05', 10.0), (2, 'EU', DATE '2024-02-05', 20.0), "
              "(3, 'EU', DATE '2024-02-07', 50.0), (4, 'US', DATE '2024-01-09', 30.0), "
              "(5, 'US', DATE '2024-02-03', 40.0), (6, 'US', DATE '2024-03-03', 70.0), "
              "(7, 'APAC', DATE '2024-03-01', 60.0), (8, 'APAC', DATE '2024-03-02', 80.0)")
_MR_BY_REGION = {"population": "orders", "dimensions": ["orders.Orders_region"], "metrics": ["orders.revenue"]}
_MR_MONTH = [{"field": "orders.Orders_order_date", "granularity": "month"}]


def _mr_graph(dataset_id: str, name: str, *, factor: str = "") -> str:
    return (f"CREATE OR REPLACE PROPERTY GRAPH {dataset_id}.{name} NODE TABLES ({dataset_id}.mr_orders AS Orders "
            f"KEY (order_id) PROPERTIES (order_id, region, order_date, amount, "
            f"MEASURE(SUM(amount){factor}) AS total_revenue, MEASURE(COUNT(order_id)) AS order_count))")


@pytest.fixture(scope="module")
def bq_measure_graphs(bq_dataset) -> str:
    """The spec's orders graph ``mr_g``, teams, and a customers graph ``mr_cg`` beside an ordinary orders table."""
    client, dataset_id = bq_dataset
    for stmt in [
        f"CREATE TABLE {dataset_id}.mr_orders (order_id INT64 PRIMARY KEY NOT ENFORCED, region STRING, "
        f"order_date DATE, amount FLOAT64)",
        f"INSERT INTO {dataset_id}.mr_orders VALUES {_MR_ORDERS}",
        _mr_graph(dataset_id, "mr_g"),
        f"CREATE TABLE {dataset_id}.mr_teams (region STRING, member STRING, team STRING)",
        f"INSERT INTO {dataset_id}.mr_teams VALUES ('EU', 'Alice', 'North'), ('EU', 'Bob', 'North'), "
        f"('US', 'Carol', 'South')",
        f"CREATE TABLE {dataset_id}.mr_customers (customer_id INT64 PRIMARY KEY NOT ENFORCED, credit_limit FLOAT64)",
        f"INSERT INTO {dataset_id}.mr_customers VALUES (1, 100.0), (2, 200.0), (3, 300.0)",
        f"CREATE PROPERTY GRAPH {dataset_id}.mr_cg NODE TABLES ({dataset_id}.mr_customers AS Customers "
        f"KEY (customer_id) PROPERTIES (customer_id, credit_limit, MEASURE(SUM(credit_limit)) AS total_credit))",
        f"CREATE TABLE {dataset_id}.mr_plain_orders (order_id INT64, customer_id INT64, region STRING)",
        f"INSERT INTO {dataset_id}.mr_plain_orders VALUES (1, 1, 'EU'), (2, 1, 'EU'), (3, 2, 'EU'), (4, 3, 'US'), "
        f"(5, 3, 'US')",
    ]:
        client.query(stmt).result()
    return dataset_id


def _mr_source(dataset_id: str, graph: str = "mr_g") -> str:
    return f"SELECT * FROM GRAPH_EXPAND('{dataset_id}.{graph}')"


@contextlib.asynccontextmanager
async def _mr_engine(tmp_path: Path, dataset_id: str, *documents: str,
                     datasets: tuple[SlayerDataset, ...] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path / "mr_store"))
    async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
        for text in documents:
            await store_document(storage, text, data_source=ds.name)
        for dataset in datasets:
            await engine.save_dataset(dataset)
        yield engine


def _by(rows: list[dict[str, Any]], key: str, value: str) -> dict[Any, float]:
    return {r[key]: round(float(r[value]), 3) for r in rows}


_MR_METRICS = [dev2243_metric("revenue", "AGG(source.Orders_total_revenue)"),
               dev2243_metric("paid", "SUM(source.Orders_amount)"),
               dev2243_metric("revenue_per_order",
                              "AGG(source.Orders_total_revenue) / COUNT(DISTINCT Orders_order_id)"),
               dev2243_metric("order_count", "AGG(source.Orders_order_count)")]


class TestBigQueryMeasureRelationSources:
    async def test_the_source_measure_evaluates(self, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenarios: A GRAPH_EXPAND source evaluates its source measure; An ordinary source column keeps its
        meaning; A mixed metric combines the measure with the dataset's rows."""
        doc = dev2399.graph_document(source=_mr_source(bq_measure_graphs), metrics=_MR_METRICS)
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            orders = await engine.storage.get_dataset("orders", data_source="bqtest")
            resp = await engine.execute({**_MR_BY_REGION, "metrics": [
                "orders.revenue", "orders.paid", "orders.revenue_per_order"]})
        assert orders is not None
        assert {m.name: m.load_warning for m in orders.metrics}["revenue"] is None
        assert _by(resp.data, "orders.Orders_region", "orders.revenue") == {"APAC": 140, "EU": 80, "US": 140}
        assert _by(resp.data, "orders.Orders_region", "orders.paid") == {"APAC": 140, "EU": 80, "US": 140}
        assert _by(resp.data, "orders.Orders_region", "orders.revenue_per_order") == {
            "APAC": 70, "EU": 26.667, "US": 46.667}

    async def test_filters_and_time_grains_reach_the_measure(self, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenario: Filters and time grains reach the measure."""
        doc = dev2399.graph_document(source=_mr_source(bq_measure_graphs))
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            filtered = await engine.execute({**_MR_BY_REGION, "filters": ["orders.Orders_order_date >= '2024-02-01'"]})
            monthly = await engine.execute({"population": "orders", "metrics": ["orders.revenue"],
                                            "time_dimensions": _MR_MONTH})
        assert _by(filtered.data, "orders.Orders_region", "orders.revenue") == {"APAC": 140, "EU": 70, "US": 110}
        assert [float(r["orders.revenue"]) for r in monthly.data] == [40, 110, 210]

    async def test_a_dataset_filter_and_a_having_reach_the_measure(self, bq_measure_graphs: str,
                                                                   tmp_path: Path) -> None:
        native = dev2399.native_orders(sql=_mr_source(bq_measure_graphs), data_source="bqtest",
                                       filters=["Orders_amount > 15"])
        async with _mr_engine(tmp_path, bq_measure_graphs, datasets=(native,)) as engine:
            resp = await engine.execute({**_MR_BY_REGION, "filters": ["orders.revenue > 100"]})
        assert _by(resp.data, "orders.Orders_region", "orders.revenue") == {"APAC": 140, "US": 140}

    async def test_a_model_scoped_metric_over_the_source_measure(self, bq_measure_graphs: str,
                                                                 tmp_path: Path) -> None:
        """Spec scenario: A model-scoped metric over the source-measure metric."""
        doc = dev2399.graph_document(source=_mr_source(bq_measure_graphs),
                                     model_metrics=[dev2243_metric("share", "AGG(orders.revenue) / 360")])
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            resp = await engine.execute({"population": "orders", "dimensions": ["orders.Orders_region"],
                                         "metrics": ["share"]})
        assert _by(resp.data, "orders.Orders_region", "share") == {"APAC": 0.389, "EU": 0.222, "US": 0.389}

    async def test_a_transform_over_the_source_measure(self, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenario: A transform over the source-measure metric."""
        doc = dev2399.graph_document(source=_mr_source(bq_measure_graphs))
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            resp = await engine.execute({"population": "orders", "metrics": ["cumsum(orders.revenue)"],
                                         "time_dimensions": _MR_MONTH})
        [key] = [k for k in resp.data[0] if "cumsum" in k or "revenue" in k]
        assert [float(r[key]) for r in resp.data] == [40, 150, 360]

    async def test_a_join_that_repeats_rows_does_not_duplicate(self, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenario: A join that repeats rows does not duplicate the measure."""
        doc = dev2399.team_document(source=_mr_source(bq_measure_graphs), teams_table=f"{bq_measure_graphs}.mr_teams")
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            resp = await engine.execute({"population": "orders", "dimensions": ["orders.teams.team"],
                                         "metrics": ["orders.revenue"]})
        assert _by(resp.data, "orders.teams.team", "orders.revenue") == {"North": 80, "South": 140, None: 140}

    async def test_a_to_one_measure_read_from_the_many_side(self, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenario: A to-one dataset's measure read from the many side counts each row once."""
        doc = dev2399.credit_document(customers_source=_mr_source(bq_measure_graphs, "mr_cg"),
                                      orders_table=f"{bq_measure_graphs}.mr_plain_orders")
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            resp = await engine.execute({"population": "orders", "dimensions": ["orders.region"],
                                         "metrics": ["orders.customers.credit"]})
        assert _by(resp.data, "orders.region", "orders.orders_to_customers.credit") == {"EU": 300, "US": 300}

    async def test_a_redefined_graph_is_read_fresh(self, bq_dataset, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenario: A redefined graph is read fresh."""
        client, _ = bq_dataset
        client.query(_mr_graph(bq_measure_graphs, "mr_g2")).result()
        doc = dev2399.graph_document(source=_mr_source(bq_measure_graphs, "mr_g2"))
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            first = await engine.execute(_MR_BY_REGION)
            client.query(_mr_graph(bq_measure_graphs, "mr_g2", factor=" * 2")).result()
            second = await engine.execute(_MR_BY_REGION)
        assert _by(first.data, "orders.Orders_region", "orders.revenue") == {"APAC": 140, "EU": 80, "US": 140}
        assert _by(second.data, "orders.Orders_region", "orders.revenue") == {"APAC": 280, "EU": 160, "US": 280}

    async def test_typed_refusals(self, bq_measure_graphs: str, tmp_path: Path) -> None:
        """Spec scenarios: AGG of a non-measure column is refused; A field reading a measure is refused."""
        sql = _mr_source(bq_measure_graphs)
        async with _mr_engine(tmp_path, bq_measure_graphs) as engine:
            bad = dev2399.native_orders(sql=sql, data_source="bqtest", metrics=[("bad", "AGG(source.Orders_amount)")])
            with pytest.raises(AggArgumentError, match="Orders_amount"):
                await engine.save_dataset(bad)
            base = dev2399.native_orders(sql=sql, data_source="bqtest")
            reads = base.model_copy(update={"fields": [
                *base.fields, DatasetField(name="rev", expression="Orders_total_revenue")]})
            with pytest.raises(dev2399.errors_name("MeasureReadError"), match="Orders_total_revenue"):
                await engine.save_dataset(reads)

    async def test_a_native_dataset_saves_and_types_from_the_catalog(self, bq_measure_graphs: str,
                                                                     tmp_path: Path) -> None:
        """Spec scenario: The metric's type comes from the catalog (planned types and SLayer SQL discovery)."""
        doc = dev2399.graph_document(source=_mr_source(bq_measure_graphs), metrics=_MR_METRICS)
        native = dev2399.native_orders(sql=_mr_source(bq_measure_graphs), data_source="bqtest",
                                       metrics=[("revenue", "AGG(source.Orders_total_revenue)")]).model_copy(
            update={"name": "native_orders"})
        async with _mr_engine(tmp_path, bq_measure_graphs, doc) as engine:
            await engine.save_dataset(native)
            native_resp = await engine.execute({"population": "native_orders", "metrics": ["native_orders.revenue"]})
            planned = await engine.planned_column_types(
                {"population": "orders", "metrics": ["orders.revenue", "orders.order_count"]}, data_source="bqtest")
            described = await engine.describe_slayer_sql(
                "SELECT AGG(revenue) AS r, AGG(order_count) AS c FROM graph.orders", data_source="bqtest")
            inspected = await mcp_text(engine.storage, "inspect", reference="bqtest.orders.order_count",
                                       entity_type="metric")
        assert DataType.INTEGER.value in inspected, inspected
        assert [float(r["native_orders.revenue"]) for r in native_resp.data] == [360]
        assert planned == [DataType.FLOAT, DataType.INTEGER]
        assert [c.datatype for c in described] == [DataType.FLOAT, DataType.INTEGER]


def test_json_column_cells_are_the_servers_json_text(bq_dataset) -> None:
    _client, dataset_id = bq_dataset
    check_json_cells(
        _ds_config(dataset_id),
        "SELECT JSON '{\"a\":1}' AS o, JSON 'null' AS jn, CAST(NULL AS JSON) AS sn",
    )


# ---------------------------------------------------------------------------
# Reflected nullability (spec: models/fk-ingestion; BigQuery holds no unique key, so nothing is recorded)
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def non_null_ds(bq_dataset) -> DatasourceConfig:
    client, dataset_id = bq_dataset
    client.create_table(bigquery.Table(f"{_PROJECT}.{dataset_id}.nn_people", schema=[
        bigquery.SchemaField("id", "INTEGER"), bigquery.SchemaField("email", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("phone", "STRING")]))
    return _ds_config(dataset_id, name="bq_non_null").model_copy(update={"schema_name": dataset_id})


@pytest.mark.integration
class TestBigQueryNonNullIngestion(NonNullIngestionChecks):
    seed = NonNullSeed(keys=False)


# ---------------------------------------------------------------------------
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def bq_conditioned(bq_dataset, tmp_path_factory) -> YAMLStorage:
    client, dataset_id = bq_dataset
    for stmt in conditioned_statements("bigquery", prefix=f"{dataset_id}."):
        client.query(stmt).result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_conditioned")))
    run_sync(storage.save_datasource(ds))
    for model in conditioned_datasets(data_source=ds.name):
        run_sync(storage.save_dataset(model))
    return storage


async def test_conditioned_tiers(bq_conditioned) -> None:
    await check_tiers(SlayerQueryEngine(storage=bq_conditioned))


async def test_a_joined_alias_hop_into_a_query_backed_dataset(bq_conditioned) -> None:
    await check_query_backed_hop(SlayerQueryEngine(storage=bq_conditioned))


async def test_conditioned_boundary_instant(bq_conditioned) -> None:
    await check_boundary(SlayerQueryEngine(storage=bq_conditioned))


async def test_conditioned_points(bq_conditioned) -> None:
    await check_points(SlayerQueryEngine(storage=bq_conditioned))

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def bq_to_many(bq_dataset, tmp_path_factory) -> YAMLStorage:
    client, dataset_id = bq_dataset
    for stmt in to_many_statements("bigquery", prefix=f"{dataset_id}."):
        client.query(stmt).result()
    ds = _ds_config(dataset_id)
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("bq_to_many")))
    run_sync(storage.save_datasource(ds))
    for model in to_many_datasets(data_source=ds.name):
        run_sync(storage.save_dataset(model))
    return storage


@pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
async def test_a_restriction_across_a_to_many_relationship(bq_to_many, name: str) -> None:
    await run_scenario(SlayerQueryEngine(storage=bq_to_many), name)
