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

import os
import uuid
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.models import Column, DatasourceConfig, SlayerModel
from slayer.core.query import SlayerQuery
from slayer.engine import ingestion
from slayer.engine.ingestion import (
    ingest_datasource_idempotent,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.schema_drift import EditModelDelete, validate_datasource
from slayer.sql import engine_factory
from slayer.sql.client import SlayerSQLClient, SqlClient
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2120_fixtures import contractors_model, contractors_statements
from tests._dev2137_fixtures import as_list, assignments_model, assignments_statements, check_lists, num
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_model, mixed_numbers_statements
from tests._reserved_alias_probe import (
    BIGQUERY_KEYWORDS,
    keyword_universe,
    unquoted_alias_failures,
)

pytest.importorskip("sqlalchemy_bigquery")
bigquery = pytest.importorskip("google.cloud.bigquery")
_api_errors = pytest.importorskip("google.api_core.exceptions")
BadRequest, Forbidden = _api_errors.BadRequest, _api_errors.Forbidden
DefaultCredentialsError = pytest.importorskip("google.auth.exceptions").DefaultCredentialsError

pytestmark = pytest.mark.integration

_PROJECT = os.environ.get("GCP_PROJECT_ID")
_DATASET_DESCRIPTION = "Dataset for SLayer ingestion tests"


@pytest.fixture(scope="module")
def bq_dataset():
    """Temp dataset with a description + commented tables; dropped on teardown."""
    if not _PROJECT:
        pytest.skip("GCP_PROJECT_ID not set — live BigQuery tests need a billing project")
    try:
        client = bigquery.Client(project=_PROJECT)
    except DefaultCredentialsError as exc:
        pytest.skip(f"No Google Application Default Credentials: {exc}")
    dataset_id = f"slayer_test_{uuid.uuid4().hex[:12]}"
    dataset = bigquery.Dataset(f"{_PROJECT}.{dataset_id}")
    dataset.description = _DATASET_DESCRIPTION
    try:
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


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerModel]:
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
def bq_models(bq_dataset):
    _, dataset_id = bq_dataset
    models = run_sync(_ingest(_ds_config(dataset_id), schema=dataset_id))
    return {m.name: m for m in models}, dataset_id


class TestBigQueryCommentIngestion:
    def test_column_descriptions_imported(self, bq_models) -> None:
        models, _ = bq_models
        cols = {c.name: c for c in models["orders"].columns}
        assert cols["id"].description == "Order id"
        assert cols["amount"].description == "Order amount in USD"
        assert cols["status"].description is None

    def test_table_description_imported(self, bq_models) -> None:
        models, _ = bq_models
        assert models["orders"].description == "All orders"
        assert models["plain"].description is None

    def test_record_column_description(self, bq_models) -> None:
        models, _ = bq_models
        cols = {c.name: c for c in models["orders"].columns}
        assert cols["payload"].description == "Structured payload"
        # Flattened RECORD subfields (dotted names) never become columns.
        assert not any("." in name for name in cols)

    def test_types_sanity(self, bq_models) -> None:
        models, _ = bq_models
        cols = {c.name: c for c in models["orders"].columns}
        assert cols["id"].type is DataType.INT
        assert cols["amount"].type is DataType.DOUBLE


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

        loaded = await storage.get_model("orders", data_source="bqtest")
        for c in loaded.columns:
            if c.name == "amount":
                c.description = None
            if c.name == "status":
                c.description = "hand-authored"
        await storage.save_model(loaded)

        result = await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=client_for(ds), schema=dataset_id
        )
        addition = next(a for a in result.additions if a.model_name == "orders")
        assert addition.described_columns == ["amount"]
        loaded2 = await storage.get_model("orders", data_source="bqtest")
        cols = {c.name: c for c in loaded2.columns}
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
        addition = next(a for a in result.additions if a.model_name == "orders")
        assert "discount" in addition.new_columns
        assert "discount" not in addition.described_columns
        loaded = await storage.get_model("orders", data_source="bqtest")
        discount = next(c for c in loaded.columns if c.name == "discount")
        assert discount.description == "Discount applied"


@pytest.fixture
def second_dataset(bq_dataset):
    """Another dataset in the project, holding a same-named ``plain`` twin."""
    client, _ = bq_dataset
    other_id = f"slayer_test_{uuid.uuid4().hex[:12]}"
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
    async def test_bare_models_resolve_in_the_url_dataset(self, bq_dataset, second_dataset, client_for) -> None:
        _, dataset_id = bq_dataset
        ds = _ds_config(dataset_id, name="bqdrift")
        models = await ingestion.ingest_datasource_async(ds, client=client_for(ds))
        assert {m.sql_table for m in models} == {"orders", "plain"}
        plain = next(m for m in models if m.name == "plain")
        plain.columns.append(Column(name="ghost", type=DataType.TEXT))

        entries = await validate_datasource(datasource=ds, models=models, client=client_for(ds))

        assert [
            (type(e).__name__, e.model_name, e.remove.columns if isinstance(e, EditModelDelete) else None)
            for e in entries
        ] == [("EditModelDelete", "plain", ["ghost"])]


async def test_default_schema_is_the_url_dataset_without_a_request(bq_dataset, monkeypatch) -> None:
    bq_client, dataset_id = bq_dataset
    second = f"{_PROJECT}.slayer_test_{uuid.uuid4().hex[:12]}"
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
# List columns: REPEATED fields (spec: models/list-columns, models/schema-drift, queries/list-functions,
# queries/list-children, aggregations/collect)
# ---------------------------------------------------------------------------


def _stale_contractors(data_source: str) -> SlayerModel:
    """``contractors`` as stored before list columns: ``skills`` as TEXT."""
    return SlayerModel(name="stale", sql_table="contractors", data_source=data_source, columns=[
        Column(name="id", type=DataType.INT, primary_key=True), Column(name="skills", type=DataType.TEXT)])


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
    for model in (contractors_model(data_source=ds.name), assignments_model(data_source=ds.name),
                  mixed_numbers_model(data_source=ds.name), _stale_contractors(ds.name)):
        run_sync(storage.save_model(model))
    return storage, ds


async def test_lists(bq_lists) -> None:
    await check_lists(SlayerQueryEngine(storage=bq_lists[0]), dialect="bigquery")


async def test_mixed_numeric_lists(bq_lists) -> None:
    await check_mixed_numbers(SlayerQueryEngine(storage=bq_lists[0]))


async def test_repeated_field_ingested(bq_lists) -> None:
    (model,) = await _ingest(bq_lists[1], include_tables=["contractors"])
    skills = model.get_column("skills")
    assert skills is not None
    assert (skills.type, skills.element_type) == (DataType.ARRAY, DataType.TEXT)
    assert "STRING" in (skills.db_type or "").upper(), skills.db_type


async def test_refused_group_by_on_a_stale_list_column_is_drift(bq_lists) -> None:
    engine = SlayerQueryEngine(storage=bq_lists[0])
    stale = SlayerQuery.model_validate({"source_model": "stale", "dimensions": ["skills"]})
    with pytest.raises(SchemaDriftError) as info:
        await engine.execute(stale)
    assert "skills" in str(info.value), str(info.value)
    assert "ingest" in str(info.value).lower(), str(info.value)


# NUMERIC / BIGNUMERIC ingest as DOUBLE: collect's empty-list fallback must unify with their ARRAY_AGG.
_AMOUNT_ROWS = ("(1, 'a', NUMERIC '1.5', BIGNUMERIC '1.5', 1), (2, 'a', NUMERIC '2.25', BIGNUMERIC '2.25', 2), "
                "(3, 'a', NUMERIC '1.5', BIGNUMERIC '1.5', 1), (4, 'b', NULL, NULL, NULL)")
_AMOUNT_COLUMNS = ("n", "big", "i")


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
        run_sync(storage.save_model(model))
    return storage


async def test_collect_over_exact_numerics(bq_amounts) -> None:
    resp = await SlayerQueryEngine(storage=bq_amounts).execute(SlayerQuery.model_validate({
        "source_model": "amounts", "dimensions": ["team"],
        "measures": [{"formula": f"collect({c})", "name": f"{c}_set"} for c in _AMOUNT_COLUMNS],
    }))
    got = {r["amounts.team"]: {c: [num(v) for v in as_list(r[f"amounts.{c}_set"]) or ()] for c in _AMOUNT_COLUMNS}
           for r in resp.data}
    assert got == {"a": {"n": [1.5, 2.25], "big": [1.5, 2.25], "i": [1.0, 2.0]},
                   "b": {"n": [], "big": [], "i": []}}, resp.sql
    assert all(r[f"amounts.{c}_set"] is not None for r in resp.data for c in _AMOUNT_COLUMNS), resp.data


# Team a: 1.5, 2.25, 1.5 (n, big) and 1, 2, 1 (i); team b: NULL only.
_MEDIANS = {"n": (1.5, 2.1), "big": (1.5, 2.1), "i": (1.0, 1.8)}


@pytest.mark.parametrize("dimensions", [[], ["team"]], ids=["scalar", "grouped"])
async def test_median_and_percentile(bq_amounts, dimensions: list[str]) -> None:
    measures = [m for c in _AMOUNT_COLUMNS for m in (f"{c}:median", f"percentile({c}, p=0.9)")]
    resp = await SlayerQueryEngine(storage=bq_amounts).execute(SlayerQuery.model_validate({
        "source_model": "amounts", "dimensions": dimensions, "measures": measures,
        "order": [{"column": "n:median", "direction": "desc"}],
    }))

    def cells(row: dict[str, Any]) -> dict[str, tuple[float | None, float | None]]:
        return {c: (num(row[f"amounts.{c}_median"]), num(row[f"amounts.{c}_percentile_p_0_9"]))
                for c in _AMOUNT_COLUMNS}

    raw = [r[f"amounts.{c}_{m}"] for r in resp.data for c in _AMOUNT_COLUMNS for m in ("median", "percentile_p_0_9")]
    assert all(type(v) is float for v in raw if v is not None), raw  # FLOAT64, not NUMERIC / INT64
    expected = {c: pytest.approx(v) for c, v in _MEDIANS.items()}
    if dimensions:
        got = {r["amounts.team"]: cells(r) for r in resp.data}
        assert got == {"a": expected, "b": {c: (None, None) for c in _AMOUNT_COLUMNS}}, resp.sql
    else:
        assert [cells(r) for r in resp.data] == [expected], resp.sql


def _f(text: str) -> str:
    return f"CAST('{text}' AS FLOAT64)"


# (id, g, k, d, x). BigQuery sorts NaN below -inf, so {NaN, -inf, +inf} has median -inf.
_STATS_ROWS = [
    (1, "a", "0.5", "2024-01-05", "1.0"), (2, "a", "0.5", "2024-01-25", "4.0"),
    (3, "a", "0.0", "2024-02-10", "2.0"), (4, "a", "NULL", "2024-02-20", "NULL"),
    (5, "b", "0.0", "2024-03-05", "6.0"), (6, "b", "NULL", "2024-03-15", "3.0"),
    (7, "b", "NULL", "2024-04-10", "9.0"), (8, "b", "0.5", "2024-04-20", "NULL"),
    (9, "c", "1.5", "2024-12-05", _f("nan")), (10, "c", "1.5", "2024-12-15", _f("inf")),
    (11, "c", "1.5", "2024-12-25", _f("-inf")),
]
_PARITY_P = {"median": 0.5, "p0": 0.0, "p25": 0.25, "p90": 0.9, "p100": 1.0}
# BigQuery stores -0.0 as 0.0, so the key's -0.0 is made at query time.
_K_SQL = "IF(id = 5, -k, k)"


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
    k_signed = Column(name="k_signed", sql=_K_SQL, type=DataType.DOUBLE)
    run_sync(storage.save_model(model.model_copy(update={"columns": [*model.columns, k_signed]})))
    return storage, client, dataset_id


async def test_float64_dimension_groups_as_group_by(bq_stats) -> None:
    storage, client, dataset_id = bq_stats
    (negative_zeros,) = client.query(
        f"SELECT COUNTIF(k = 0 AND IEEE_DIVIDE(1, k) < 0) FROM (SELECT {_K_SQL} AS k FROM {dataset_id}.stats)").result()
    assert negative_zeros[0] == 1
    resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "source_model": "stats", "dimensions": ["k_signed"], "measures": ["x:median"],
    }))
    assert len(resp.data) == 4, resp.data
    got = {r["stats.k_signed"]: num(r["stats.x_median"]) for r in resp.data}
    assert got == {0.5: 2.5, 0.0: 4.0, None: 6.0, 1.5: float("-inf")}, resp.sql


async def test_results_equal_native_percentile_cont(bq_stats) -> None:
    storage, client, dataset_id = bq_stats
    resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "source_model": "stats", "dimensions": ["g"],
        "measures": [{"formula": f"percentile(x, p={p})", "name": n} if n != "median" else
                     {"formula": "x:median", "name": n} for n, p in _PARITY_P.items()],
    }))
    got = {r["stats.g"]: {n: num(r[f"stats.{n}"]) for n in _PARITY_P} for r in resp.data}
    columns = ", ".join(f"PERCENTILE_CONT(x, {p}) OVER (PARTITION BY g) AS {n}" for n, p in _PARITY_P.items())
    native = {r["g"]: {n: r[n] for n in _PARITY_P}
              for r in client.query(f"SELECT DISTINCT g, {columns} FROM {dataset_id}.stats").result()}
    assert set(got) == set(native) == {"a", "b", "c"}, resp.data
    for g, cells in native.items():
        assert got[g] == {n: pytest.approx(v, nan_ok=True) for n, v in cells.items()}, (g, resp.sql)


async def test_trailing_window_median(bq_stats) -> None:
    resp = await SlayerQueryEngine(storage=bq_stats[0]).execute(SlayerQuery.model_validate({
        "source_model": "stats", "time_dimensions": [{"dimension": "d", "granularity": "month"}],
        "measures": [{"formula": "x:median(window='90d')", "name": "w"}],
    }))
    got = {str(r["stats.d"])[:7]: num(r["stats.w"]) for r in resp.data}
    assert got == {"2024-01": 2.5, "2024-02": 2.0, "2024-03": 3.0, "2024-04": 4.5,
                   "2024-12": float("-inf")}, resp.sql
