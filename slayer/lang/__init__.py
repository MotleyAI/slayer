"""SLayer SQL: a statement's tree (``core.syntax``) bound, typed and lowered to native query objects."""

from __future__ import annotations

from collections.abc import Collection

from slayer.core.enums import Conformance
from slayer.core.errors import SlayerError
from slayer.core.syntax import SqlDescribe, SqlQuery
from slayer.lang.catalog import (
    CatalogDataset, CatalogField, CatalogMeasure, CatalogModel, CatalogRelationship, CatalogResolver,
)
from slayer.lang.guesses import suggested_syntax_error
from slayer.lang.lower import DESCRIBE_COLUMNS, Conversion, Lowering, OutputColumn
from slayer.lang.options import DEPRECATED_SETTING, SESSION_SETTINGS, deprecated_setting, session_option, with_defaults
from slayer.lang.printer import to_slayer_sql
from slayer.lang.readings import Readings, forgiving
from slayer.lang.remedies import in_sql, remedy_sql, respelled, warning_in_sql


#: The private state marking a native query a statement lowered as reading its ``{name}`` placeholders as statement
#: values; never a key of a query object.
STATEMENT_VALUES_KEY = "_statement_values"
#: The private state marking a native stage whose column names the lowering added; never a key of a query object.
ADDED_NAMES_KEY = "_added_names"


async def convert_statement(statement: SqlQuery | SqlDescribe, *, resolver: CatalogResolver,
                            conformance: Conformance, data_source: str | None = None,
                            variables: Collection[str] = (), readings: Readings | None = None) -> Conversion:
    """``statement`` as native query objects under ``conformance``, run with ``variables``; raises a
    ``SlayerSqlError`` when refused. With ``readings`` (``slayer`` only) each refusal carrying a reading is read
    into it, and a statement still refused raises what it raises without."""
    if readings is None or conformance is Conformance.OSSIE:
        return await _lowered(statement, resolver=resolver, conformance=conformance, data_source=data_source,
                              variables=variables, readings=None)
    try:
        return await _lowered(statement, resolver=resolver, conformance=conformance, data_source=data_source,
                              variables=variables, readings=readings)
    except SlayerError:
        if not readings.made():
            raise
        await _lowered(statement, resolver=resolver, conformance=conformance, data_source=data_source,
                       variables=variables, readings=None)
        raise


async def _lowered(statement: SqlQuery | SqlDescribe, *, resolver: CatalogResolver, conformance: Conformance,
                   data_source: str | None, variables: Collection[str], readings: Readings | None) -> Conversion:
    lowering = Lowering(resolver, conformance=conformance, data_source=data_source, variables=variables)
    with forgiving(readings):
        if isinstance(statement, SqlDescribe):
            return await lowering.describe(statement)
        return await lowering.statement(statement)


__all__ = [
    "CatalogDataset", "CatalogField", "CatalogMeasure", "CatalogModel", "CatalogRelationship", "CatalogResolver",
    "Conversion", "DEPRECATED_SETTING", "DESCRIBE_COLUMNS", "OutputColumn", "Readings", "deprecated_setting", "SESSION_SETTINGS", "STATEMENT_VALUES_KEY", "ADDED_NAMES_KEY",
    "convert_statement", "in_sql", "remedy_sql", "respelled", "session_option", "suggested_syntax_error",
    "warning_in_sql",
    "to_slayer_sql", "with_defaults",
]
