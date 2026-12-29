"""An offline compile's database side: a client every call of which fails as an unreachable database does, the
Tier-1 targets, and the datasource a target compiles for."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, NoReturn

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from slayer.core.errors import MissingDriverError
from slayer.core.models import DatasourceConfig
from slayer.database.client import ExecutionResult
from slayer.database.errors import DatabaseUnavailable
from slayer.sql.dialects import dialect_for_ds_type, tier1_ds_types
from slayer.sql.dialects.connection import OFFLINE_UNREAD_FIELDS
from slayer.sql.dialects.base import ExplainStatements, MeasureRelation, MeasureRelationColumn, ServerProfile
from slayer.sql.dialects.drivers import load_driver
from slayer.sql.dialects.reflection import (
    NameEquality, ObjectListing, ReflectedColumn, ResultColumnType, SchemaLocation, TableKeys, TableLocation,
)


class OfflineDatabaseError(DatabaseUnavailable):
    """An offline engine reached for a database; it opens none."""


def _refuse(call: str) -> NoReturn:
    raise OfflineDatabaseError(f"an offline compile opens no database ({call})")


class OfflineClient:
    """The one client of an offline engine: every call raises ``OfflineDatabaseError``; releasing is a no-op."""

    @property
    def datasource(self) -> DatasourceConfig:
        _refuse("datasource")

    async def execute(self, sql: str) -> ExecutionResult:  # NOSONAR(S7503,S1172) — SqlClient protocol method
        _refuse("execute")

    async def explain(  # NOSONAR(S7503) — SqlClient protocol method
        self, statements: ExplainStatements,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> ExecutionResult:
        _refuse("explain")

    async def get_result_column_types(  # NOSONAR(S7503) — SqlClient protocol method
        self, sql: str,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> dict[str, ResultColumnType]:
        _refuse("get_result_column_types")

    async def server_profile(self) -> ServerProfile:  # NOSONAR(S7503) — SqlClient protocol method
        _refuse("server_profile")

    async def ping(self) -> None:  # NOSONAR(S7503) — SqlClient protocol method
        _refuse("ping")

    async def list_schema_locations(self) -> list[SchemaLocation]:  # NOSONAR(S7503) — SqlClient protocol method
        _refuse("list_schema_locations")

    async def default_schema(self) -> str | None:  # NOSONAR(S7503) — SqlClient protocol method
        _refuse("default_schema")

    async def current_catalog(self) -> str | None:  # NOSONAR(S7503) — SqlClient protocol method
        _refuse("current_catalog")

    async def name_equality(self) -> NameEquality:  # NOSONAR(S7503) — SqlClient protocol method
        _refuse("name_equality")

    async def list_schema_objects(  # NOSONAR(S7503) — SqlClient protocol method
        self, location: SchemaLocation | None,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> ObjectListing:
        _refuse("list_schema_objects")

    async def reflect_columns(  # NOSONAR(S7503) — SqlClient protocol method
        self, location: TableLocation,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> list[ReflectedColumn]:
        _refuse("reflect_columns")

    async def reflect_table_keys(  # NOSONAR(S7503) — SqlClient protocol method
        self, location: TableLocation,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> TableKeys:
        _refuse("reflect_table_keys")

    async def table_comment(  # NOSONAR(S7503) — SqlClient protocol method
        self, location: TableLocation,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> str | None:
        _refuse("table_comment")

    async def schema_description(  # NOSONAR(S7503) — SqlClient protocol method
        self, schema: str | None, configured_schema: str | None,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> str | None:
        _refuse("schema_description")

    async def describe_measure_relation(  # NOSONAR(S7503) — SqlClient protocol method
        self, relation: MeasureRelation,  # NOSONAR(S1172) — SqlClient protocol method
    ) -> list[MeasureRelationColumn]:
        _refuse("describe_measure_relation")

    async def release_local_connections(self) -> None:  # NOSONAR(S7503) — SqlClient protocol method
        return None

    async def aclose(self) -> None:  # NOSONAR(S7503) — SqlClient protocol method
        return None

    def close(self) -> None:
        return None


def compile_targets() -> tuple[str, ...]:
    """Every name and alias of the datasource types an offline compile targets: the Tier-1 ones."""
    return tier1_ds_types()


def offline_document(document: Mapping[str, Any], *, name: str) -> dict[str, Any]:
    """A datasource document's type and SQL settings, its keys read as the model reads them (old spellings included)
    and nothing resolved, without the connection fields an offline compile never reads."""
    read = DatasourceConfig.model_validate({**document, "name": name}).model_dump(mode="json", exclude_none=True)
    return {k: v for k, v in read.items() if k == "type" or k not in OFFLINE_UNREAD_FIELDS}


def offline_datasource(*, name: str, ds_type: str, settings: Mapping[str, Any] | None = None) -> DatasourceConfig:
    """``ds_type``'s offline datasource carrying ``settings``' SQL settings, built by its dialect."""
    return dialect_for_ds_type(ds_type).offline_datasource(name=name, ds_type=ds_type, settings=settings)


def require_driver(datasource: DatasourceConfig) -> None:
    """Load ``datasource``'s driver as connecting would: a missing one is a ``MissingDriverError`` naming its extra."""
    url = datasource.get_connection_string()
    load_driver(datasource=datasource, url=url, dialect=dialect_for_ds_type(datasource.type), is_async=False)


def require_driver_as_written(*, document: Mapping[str, Any], name: str) -> bool:
    """:func:`require_driver` on ``document`` with its ``${…}`` unresolved; ``False``, loading nothing, when no
    connection URL can be built so."""
    try:
        datasource = DatasourceConfig.model_validate({**document, "name": name})
        url = datasource.get_connection_string()
        make_url(url)
    except MissingDriverError:  # a vendor URL builder imports the driver
        raise
    except (ValueError, ArgumentError):
        return False
    load_driver(datasource=datasource, url=url, dialect=dialect_for_ds_type(datasource.type), is_async=False)
    return True
