"""A Spark ``TIMESTAMP`` column is an instant: typed ``DateTimeTz`` when read from the catalog and when a stored field
loads, with no change to a query without a zone (spec: queries/time-zones › A Spark TIMESTAMP column is an instant)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import column_from_type_string
from tests._engine_helpers import _engine_generate, minimal_fields
from tests._stored_upgrade_fixtures import BACKENDS, DS, raw_store, stored_bytes

DT, TZ = DataType.DATETIME, DataType.DATETIME_TZ
#: The dataset version in force before a Spark ``TIMESTAMP`` was an instant, and one older still.
STORED_VERSIONS = (36, 30)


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
    """Spec: queries/time-zones › A stored field loads as an instant."""
    assert dialect_for_ds_type("spark").holds_instant(datatype=DT, db_type=db_type) is instant


@pytest.mark.parametrize(("type_name", "expected"), [
    ("TIMESTAMP", DT), ("timestamp", DT), ("TIMESTAMP_LTZ", TZ), ("TIMESTAMP_NTZ", DT),
])
def test_databricks_catalog_types_are_unchanged(type_name: str, expected: DataType) -> None:
    """Spec: queries/time-zones › Databricks is unchanged."""
    assert _catalog_type("databricks", type_name) is expected
    assert dialect_for_ds_type("databricks").holds_instant(datatype=DT, db_type=type_name) is False


# ---------------------------------------------------------------------------
# A stored DateTime field over a Spark TIMESTAMP column loads as DateTimeTz
# ---------------------------------------------------------------------------


def _datasource(ds_type: str) -> DatasourceConfig:
    return DatasourceConfig.model_validate({"name": DS, "type": ds_type, **minimal_fields(ds_type)})


def _events(*, version: int, db_type: str) -> dict[str, Any]:
    return {"version": version, "name": "events", "sql_table": "events", "data_source": DS, "fields": [
        {"name": "id", "datatype": "Integer", "primary_key": True},
        {"name": "paid_at", "datatype": "DateTime", "db_type": db_type},
        {"name": "ordered_at", "datatype": "DateTime", "db_type": "TIMESTAMP_NTZ"},
        {"name": "wall_at", "datatype": "DateTime"},
    ]}


async def _loaded_types(tmp_path: Path, *, backend: str, ds_type: str, version: int, db_type: str) -> dict[str, DataType | None]:
    """The field types ``_events`` loads with, after checking that loading left the stored document alone."""
    base = str(tmp_path / f"store-{backend}")
    storage = await raw_store(backend=backend, base=base, datasource=_datasource(ds_type),
                              models=[_events(version=version, db_type=db_type)])
    raw = stored_bytes(backend=backend, base=base, name="events")
    model = await storage.get_dataset("events", data_source=DS)
    assert model is not None
    assert stored_bytes(backend=backend, base=base, name="events") == raw
    return {f.name: f.datatype for f in model.fields}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("version", STORED_VERSIONS)
@pytest.mark.parametrize("db_type", ["TIMESTAMP", "TIMESTAMP_LTZ"])
async def test_a_stored_spark_timestamp_field_loads_as_datetimetz(
    tmp_path: Path, backend: str, version: int, db_type: str,
) -> None:
    """Spec: queries/time-zones › A stored field loads as an instant."""
    types = await _loaded_types(tmp_path, backend=backend, ds_type="spark", version=version, db_type=db_type)
    assert types == {"id": DataType.INTEGER, "paid_at": TZ, "ordered_at": DT, "wall_at": DT}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("version", STORED_VERSIONS)
async def test_a_stored_databricks_timestamp_field_stays_datetime(tmp_path: Path, backend: str, version: int) -> None:
    """Spec: queries/time-zones › Databricks is unchanged."""
    types = await _loaded_types(tmp_path, backend=backend, ds_type="databricks", version=version, db_type="TIMESTAMP")
    assert types == {"id": DataType.INTEGER, "paid_at": DT, "ordered_at": DT, "wall_at": DT}


# ---------------------------------------------------------------------------
# Without a zone the retyped field emits the SQL the DateTime field emits
# ---------------------------------------------------------------------------

NO_ZONE_QUERIES: dict[str, dict[str, Any]] = {
    "group": {"dimensions": ["ev.paid_at"], "metrics": [{"metric": "count(ev.*)", "alias": "n"}]},
    "bucket": {"time_dimensions": [{"field": "ev.paid_at", "granularity": "month"}],
               "metrics": [{"metric": "count(ev.*)", "alias": "n"}]},
    "filter": {"dimensions": ["ev.id"], "filter": ["ev.paid_at >= '2025-01-01 00:00:00'"]},
    "cast": {"dimensions": ["ev.id", {"field": "CAST(ev.paid_at AS DATE)", "alias": "v"}]},
}


def _ev(datatype: DataType, db_type: str | None) -> SlayerDataset:
    return SlayerDataset(name="ev", sql_table="ev", data_source=DS, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="paid_at", datatype=datatype, db_type=db_type)])


@pytest.mark.parametrize("name", sorted(NO_ZONE_QUERIES))
@pytest.mark.parametrize(("datatype", "db_type"), [(TZ, "TIMESTAMP"), (DT, "TIMESTAMP"), (TZ, None)],
                         ids=["instant", "stored", "untyped-instant"])
async def test_a_query_without_a_zone_is_unchanged(name: str, datatype: DataType, db_type: str | None) -> None:
    """Spec: queries/time-zones › A query without a zone is unchanged."""
    query = SlayerQuery.model_validate({"population": "ev", **NO_ZONE_QUERIES[name]})
    naive = await _engine_generate(query=query, dataset=_ev(DT, None), dialect="spark")
    assert await _engine_generate(query=query, dataset=_ev(datatype, db_type), dialect="spark") == naive
