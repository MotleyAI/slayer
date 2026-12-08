"""SLayer SQL: a statement's tree (``core.syntax``) bound, typed and lowered to native query objects."""

from __future__ import annotations

from slayer.core.enums import SqlConformance
from slayer.core.syntax import SqlQuery
from slayer.lang.catalog import CatalogDataset, CatalogMeasure, CatalogModel, CatalogResolver
from slayer.lang.lower import Conversion, Lowering, OutputColumn
from slayer.lang.printer import to_slayer_sql


async def convert_statement(statement: SqlQuery, *, resolver: CatalogResolver, conformance: SqlConformance,
                            data_source: str | None = None) -> Conversion:
    """``statement`` as native query objects under ``conformance``; raises a ``SlayerSqlError`` when refused."""
    return await Lowering(resolver, conformance=conformance, data_source=data_source).statement(statement)


__all__ = [
    "CatalogDataset", "CatalogMeasure", "CatalogModel", "CatalogResolver", "Conversion", "OutputColumn",
    "convert_statement", "to_slayer_sql",
]
