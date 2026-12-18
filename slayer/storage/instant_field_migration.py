"""SlayerModel v31 / v37: a stored ``DateTime`` field over a column type holding instants (BigQuery ``TIMESTAMP`` from
v31, Spark ``TIMESTAMP`` from v37) loads as ``DateTimeTz``. The datasource type decides, so the work runs in the storage
load path."""

from typing import Any

from slayer.core.enums import DataType
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.migrations import register_migration, stamp_stored

#: The newest version a dialect's ``instant_fields_since`` names: a stored dataset below it may need typing.
INSTANT_FIELD_VERSION = 37


def _typed(field: Any, *, is_instant: Any) -> Any:
    if not isinstance(field, dict) or field.get("datatype") != DataType.DATETIME.value:
        return field
    db_type = field.get("db_type")
    return {**field, "datatype": DataType.DATETIME_TZ.value} if isinstance(db_type, str) and is_instant(db_type) else field


def typed_instant_fields(data: dict, *, ds_type: str | None, version: int) -> dict:
    """``data`` (stored at ``version``) with each ``DateTime`` field over an instant ``db_type`` typed ``DateTimeTz``
    when ``ds_type``'s dialect types it so from a later version; other datasources re-type on re-ingest."""
    fields = data.get("fields")
    if ds_type is None or not isinstance(fields, list):
        return data
    dialect = dialect_for_ds_type(ds_type)
    if dialect.instant_fields_since is None or version >= dialect.instant_fields_since:
        return data
    return {**data, "fields": [_typed(f, is_instant=dialect.is_zoned_db_type) for f in fields]}


def awaits_datasource_type(data: Any) -> bool:
    """Whether typing stored dataset ``data``'s instant fields needs its datasource type: below the latest typing
    version, with a ``DateTime`` field over a recorded ``db_type``."""

    data = stamp_stored(data)
    if not isinstance(data, dict) or int(data["version"]) >= INSTANT_FIELD_VERSION:
        return False
    fields = data.get("fields")
    return isinstance(fields, list) and any(
        isinstance(f, dict) and f.get("datatype") == DataType.DATETIME.value and isinstance(f.get("db_type"), str)
        for f in fields
    )


@register_migration(entity="SlayerModel", source_version=30, stored_only=True)
def _dataset_v30_to_v31(data: dict) -> dict:
    """Per-doc no-op; ``typed_instant_fields`` runs in the storage load path."""
    return data


@register_migration(entity="SlayerModel", source_version=36, stored_only=True)
def _dataset_v36_to_v37(data: dict) -> dict:
    """Per-doc no-op; ``typed_instant_fields`` runs in the storage load path."""
    return data
