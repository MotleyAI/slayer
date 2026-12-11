"""SLayer SQL: a statement's tree (``core.syntax``) bound, typed and lowered to native query objects."""

from __future__ import annotations

from slayer.core.enums import SqlConformance
from slayer.core.syntax import SqlDescribe, SqlQuery
from slayer.lang.catalog import (
    CatalogDataset, CatalogField, CatalogMeasure, CatalogModel, CatalogRelationship, CatalogResolver,
)
from slayer.lang.lower import DESCRIBE_COLUMNS, Conversion, Lowering, OutputColumn
from slayer.lang.options import SESSION_SETTINGS, session_option, with_defaults
from slayer.lang.printer import to_slayer_sql


async def convert_statement(statement: SqlQuery | SqlDescribe, *, resolver: CatalogResolver,
                            conformance: SqlConformance, data_source: str | None = None) -> Conversion:
    """``statement`` as native query objects under ``conformance``; raises a ``SlayerSqlError`` when refused."""
    lowering = Lowering(resolver, conformance=conformance, data_source=data_source)
    if isinstance(statement, SqlDescribe):
        return await lowering.describe(statement)
    return await lowering.statement(statement)


__all__ = [
    "CatalogDataset", "CatalogField", "CatalogMeasure", "CatalogModel", "CatalogRelationship", "CatalogResolver",
    "Conversion", "DESCRIBE_COLUMNS", "OutputColumn", "SESSION_SETTINGS", "convert_statement", "session_option",
    "to_slayer_sql", "with_defaults",
]
