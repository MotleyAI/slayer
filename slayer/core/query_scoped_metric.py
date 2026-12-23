"""The schema a query-scoped metric or relationship is advertised with: a saved one's listing and UI attributes and
its Ossie export attributes left out, since a query's own metric is never listed nor grouped, and nothing a query
declares is stored or exported. A query's metrics and relationships still validate as ``slayer.core.models``'s."""

from __future__ import annotations

from typing import Any

from pydantic import ConfigDict, GetJsonSchemaHandler

from slayer.core import models

#: The attributes a query-scoped metric accepts but does not advertise.
UNLISTED_ATTRIBUTES = frozenset({"hidden", "group_labels", "desired_direction"})
#: The Ossie attributes a query-scoped metric or relationship accepts but does not advertise.
UNEXPORTED_ATTRIBUTES = frozenset({"ai_context", "nonportable_extensions"})


def _without(schema: dict[str, Any], names: frozenset[str]) -> None:
    for name in names:
        schema.get("properties", {}).pop(name, None)


def _metric_schema(schema: dict[str, Any]) -> None:
    _without(schema, UNLISTED_ATTRIBUTES | UNEXPORTED_ATTRIBUTES)


def _relationship_schema(schema: dict[str, Any]) -> None:
    _without(schema, UNEXPORTED_ATTRIBUTES)
    # A query carries no datasource SQL: its condition is portable text.
    if "condition" in schema.get("properties", {}):
        schema["properties"]["condition"] = {"type": "string", "description": "Boolean SQL the related rows satisfy."}


class DatasetMetric(models.DatasetMetric):
    __doc__ = models.DatasetMetric.__doc__  # advertised only: named and described as the metric it stands for

    model_config = ConfigDict(json_schema_extra=_metric_schema)


class DatasetRelationship(models.DatasetRelationship):
    __doc__ = models.DatasetRelationship.__doc__  # advertised only, as the relationship it stands for

    model_config = ConfigDict(json_schema_extra=_relationship_schema)


class QueryScopedMetricSchema:
    """Advertises a query-scoped metric as :class:`DatasetMetric` here; it validates as itself."""

    def __get_pydantic_json_schema__(self, core_schema: Any, handler: GetJsonSchemaHandler) -> Any:
        del core_schema  # only the advertised schema differs
        return handler(DatasetMetric.__pydantic_core_schema__)


class QueryScopedRelationshipSchema:
    """Advertises a query-scoped relationship as :class:`DatasetRelationship` here; it validates as itself."""

    def __get_pydantic_json_schema__(self, core_schema: Any, handler: GetJsonSchemaHandler) -> Any:
        del core_schema  # only the advertised schema differs
        return handler(DatasetRelationship.__pydantic_core_schema__)
