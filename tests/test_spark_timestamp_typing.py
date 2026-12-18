"""A Spark ``TIMESTAMP`` column is an instant: ingested ``DateTimeTz``, while a stored ``DateTime`` field over one keeps
its type and converts as an instant (spec: queries/time-zones › A Spark TIMESTAMP column is an instant)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.live_schema.ingestion import _fields_to_dataset, _introspected_field, _merge_one_field
from slayer.live_schema.schema_drift import LiveTable, retype_findings
from slayer.sql.dialects import dialect_for_ds_type, get_dialect
from slayer.sql.dialects import spark as spark_dialect
from slayer.sql.dialects.reflection import column_from_type_string
from tests._engine_helpers import _engine_generate, minimal_fields
from tests._stored_upgrade_fixtures import BACKENDS, DS, raw_store, stored_bytes

DT, TZ = DataType.DATETIME, DataType.DATETIME_TZ
#: The dataset version 2.3.0 stores, and one from before BigQuery's v31 instant typing.
LEGACY_VERSIONS = (33, 30)
ZONE = "America/New_York"


def _catalog_type(ds_type: str, type_name: str) -> DataType:
    """The type a column the catalog names ``type_name`` ingests as on ``ds_type``."""
    dialect = dialect_for_ds_type(ds_type)
    return column_from_type_string(
        name="c", data_type=type_name, zoned_types=dialect.zoned_timestamp_db_types, json_types=dialect.json_db_types,
        instant=dialect.is_instant_db_type,
    ).narrowed_type


@pytest.mark.parametrize(("type_name", "expected"), [
    ("TIMESTAMP", TZ), ("timestamp", TZ), ("TIMESTAMP_LTZ", TZ), ("timestamp_ltz", TZ),
    ("TIMESTAMP_NTZ", DT), ("timestamp_ntz", DT),
])
def test_spark_catalog_types(type_name: str, expected: DataType) -> None:
    """Spec: queries/time-zones › Ingested types."""
    assert _catalog_type("spark", type_name) is expected


@pytest.mark.parametrize(("db_type", "instant"), [("TIMESTAMP", True), ("TIMESTAMP_LTZ", True), ("TIMESTAMP_NTZ", False)])
def test_a_spark_field_over_a_timestamp_column_holds_instants(db_type: str, instant: bool) -> None:
    """Spec: queries/time-zones › A stored field keeps its type and converts as an instant."""
    assert dialect_for_ds_type("spark").holds_instant(datatype=DT, db_type=db_type) is instant


@pytest.mark.parametrize(("type_name", "expected"), [
    ("TIMESTAMP", DT), ("timestamp", DT), ("TIMESTAMP_LTZ", TZ), ("TIMESTAMP_NTZ", DT),
])
def test_databricks_catalog_types_are_unchanged(type_name: str, expected: DataType) -> None:
    """Spec: queries/time-zones › Databricks is unchanged."""
    assert _catalog_type("databricks", type_name) is expected
    assert dialect_for_ds_type("databricks").holds_instant(datatype=DT, db_type=type_name) is False


# ---------------------------------------------------------------------------
# A stored DateTime field over a Spark TIMESTAMP column keeps its type
# ---------------------------------------------------------------------------


def _datasource(ds_type: str) -> DatasourceConfig:
    return DatasourceConfig.model_validate({"name": DS, "type": ds_type, **minimal_fields(ds_type)})


def _events_doc(*, version: int, db_type: str) -> dict[str, Any]:
    return {"version": version, "name": "events", "sql_table": "events", "data_source": DS, "fields": [
        {"name": "id", "datatype": "Integer", "primary_key": True},
        {"name": "paid_at", "datatype": "DateTime", "db_type": db_type},
        {"name": "ordered_at", "datatype": "DateTime", "db_type": "TIMESTAMP_NTZ"},
        {"name": "wall_at", "datatype": "DateTime"},
    ]}


def _events(*, db_type: str) -> SlayerDataset:
    return SlayerDataset(name="events", source="events", data_source=DS, primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="paid_at", datatype=DT, db_type=db_type),
        DatasetField(name="ordered_at", datatype=DT, db_type="TIMESTAMP_NTZ"),
        DatasetField(name="wall_at", datatype=DT)])


async def _loaded_types(
    tmp_path: Path, *, backend: str, ds_type: str, db_type: str, version: int | None,
) -> dict[str, DataType | None]:
    """The field types the stored events dataset loads with (``version=None``: saved by the current writer), after
    checking that loading left the stored document alone."""
    base = str(tmp_path / f"store-{backend}")
    models = [] if version is None else [_events_doc(version=version, db_type=db_type)]
    storage = await raw_store(backend=backend, base=base, datasource=_datasource(ds_type), models=models)
    if version is None:
        await storage.save_dataset(_events(db_type=db_type))
    raw = stored_bytes(backend=backend, base=base, name="events")
    model = await storage.get_dataset("events", data_source=DS)
    assert model is not None
    assert stored_bytes(backend=backend, base=base, name="events") == raw
    return {f.name: f.datatype for f in model.fields}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("version", [None, *LEGACY_VERSIONS], ids=["current", *(f"v{v}" for v in LEGACY_VERSIONS)])
@pytest.mark.parametrize("db_type", ["TIMESTAMP", "TIMESTAMP_LTZ"])
async def test_a_stored_spark_timestamp_field_keeps_datetime(
    tmp_path: Path, backend: str, version: int | None, db_type: str,
) -> None:
    """Spec: queries/time-zones › A stored field keeps its type and converts as an instant."""
    types = await _loaded_types(tmp_path, backend=backend, ds_type="spark", version=version, db_type=db_type)
    assert types == {"id": DataType.INTEGER, "paid_at": DT, "ordered_at": DT, "wall_at": DT}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("version", LEGACY_VERSIONS)
async def test_a_stored_databricks_timestamp_field_stays_datetime(tmp_path: Path, backend: str, version: int) -> None:
    """Spec: queries/time-zones › Databricks is unchanged."""
    types = await _loaded_types(tmp_path, backend=backend, ds_type="databricks", version=version, db_type="TIMESTAMP")
    assert types == {"id": DataType.INTEGER, "paid_at": DT, "ordered_at": DT, "wall_at": DT}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(("version", "expected"), [(30, TZ), (33, DT)])
async def test_bigquery_stored_typing_is_unchanged(
    tmp_path: Path, backend: str, version: int, expected: DataType,
) -> None:
    """BigQuery's v31 typing still retypes a field stored below v31, and only that."""
    types = await _loaded_types(tmp_path, backend=backend, ds_type="bigquery", version=version, db_type="TIMESTAMP")
    assert types["paid_at"] is expected


def test_a_stored_spark_timestamp_field_is_no_drift() -> None:
    """Spec: queries/time-zones › A stored field keeps its type and converts as an instant."""
    live = LiveTable(columns={"id": DataType.INTEGER, "paid_at": TZ, "ordered_at": DT, "wall_at": DT},
                     db_types={"paid_at": "timestamp", "ordered_at": "timestamp_ntz", "wall_at": "timestamp_ntz"})
    assert retype_findings(dataset=_events(db_type="TIMESTAMP"), live_table=live) == []


def test_reingest_retypes_a_stored_spark_timestamp_field() -> None:
    """Re-ingest types a stored ``DateTime`` field over a live Spark ``TIMESTAMP`` as ``DateTimeTz``."""
    rows = [("paid_at", "timestamp", None), ("ordered_at", "timestamp_ntz", None)]
    with patch.object(spark_dialect, "fetch", return_value=rows):
        reflected = get_dialect("spark").reflect_columns(connection=None, inspector=None, table="events", schema=None,
                                                         catalog=None)
    fresh = _fields_to_dataset(name="events", data_source=DS, sql_table="events",
                               fields=[_introspected_field(c, name=c.name, primary_key=False) for c in reflected])
    stored = _events(db_type="TIMESTAMP")
    for name, expected in (("paid_at", TZ), ("ordered_at", DT)):
        persisted = stored.get_field(name)
        assert persisted is not None
        merged, *_ = _merge_one_field(persisted_col=persisted, fresh_col=fresh.get_field(name), dataset_name="events",
                                      sqlite_widen_enabled=False)
        assert merged.datatype is expected, name


# ---------------------------------------------------------------------------
# The stored field converts as an instant under a zone, and is unchanged without one
# ---------------------------------------------------------------------------

ZONED_QUERIES: dict[str, dict[str, Any]] = {
    "bucket": {"time_dimensions": [{"field": "ev.paid_at", "granularity": "day"}],
               "metrics": [{"metric": "count(ev.*)", "alias": "n"}]},
    "filter": {"dimensions": ["ev.id"], "filters": ["ev.paid_at >= '2025-01-01 00:00:00'"]},
}
NO_ZONE_QUERIES: dict[str, dict[str, Any]] = {
    **ZONED_QUERIES,
    "group": {"dimensions": ["ev.paid_at"], "metrics": [{"metric": "count(ev.*)", "alias": "n"}]},
    "cast": {"dimensions": ["ev.id", {"field": "CAST(ev.paid_at AS DATE)", "alias": "v"}]},
}


def _ev(datatype: DataType, db_type: str | None) -> SlayerDataset:
    return SlayerDataset(name="ev", source="ev", data_source=DS, primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="paid_at", datatype=datatype, db_type=db_type)])


async def _sql(spec: dict[str, Any], *, dataset: SlayerDataset, zone: str | None = None) -> str:
    query = SlayerQuery.model_validate({"population": "ev", **spec, **({"time_zone": zone} if zone else {})})
    return await _engine_generate(query=query, dataset=dataset, dialect="spark")


@pytest.mark.parametrize("name", sorted(ZONED_QUERIES))
async def test_a_stored_spark_timestamp_field_converts_as_an_instant(name: str) -> None:
    """Spec: queries/time-zones › A stored field keeps its type and converts as an instant."""
    spec = ZONED_QUERIES[name]
    stored = await _sql(spec, dataset=_ev(DT, "TIMESTAMP"), zone=ZONE)
    assert stored == await _sql(spec, dataset=_ev(TZ, "TIMESTAMP"), zone=ZONE)
    assert stored != await _sql(spec, dataset=_ev(DT, "TIMESTAMP_NTZ"), zone=ZONE)


@pytest.mark.parametrize("name", sorted(NO_ZONE_QUERIES))
@pytest.mark.parametrize(("datatype", "db_type"), [(TZ, "TIMESTAMP"), (DT, "TIMESTAMP"), (TZ, None)],
                         ids=["instant", "stored", "untyped-instant"])
async def test_a_query_without_a_zone_is_unchanged(name: str, datatype: DataType, db_type: str | None) -> None:
    """Spec: queries/time-zones › A query without a zone is unchanged."""
    spec = NO_ZONE_QUERIES[name]
    assert await _sql(spec, dataset=_ev(datatype, db_type)) == await _sql(spec, dataset=_ev(DT, None))
