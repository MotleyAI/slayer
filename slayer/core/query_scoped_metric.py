"""The schema a query-scoped metric is advertised with: a saved metric's listing and UI attributes left out, since a
query's own metric is never listed nor grouped. A query's metrics still validate as ``slayer.core.models``'s."""

from __future__ import annotations

from typing import Any

from pydantic import ConfigDict, GetJsonSchemaHandler

from slayer.core import models

#: The attributes a query-scoped metric accepts but does not advertise.
UNLISTED_ATTRIBUTES = frozenset({"hidden", "group_labels", "desired_direction"})


def _without_unlisted(schema: dict[str, Any]) -> None:
    for name in UNLISTED_ATTRIBUTES:
        schema.get("properties", {}).pop(name, None)


class DatasetMetric(models.DatasetMetric):
    __doc__ = models.DatasetMetric.__doc__  # advertised only: named and described as the metric it stands for

    model_config = ConfigDict(json_schema_extra=_without_unlisted)


class QueryScopedMetricSchema:
    """Advertises a query-scoped metric as :class:`DatasetMetric` here; it validates as itself."""

    def __get_pydantic_json_schema__(self, core_schema: Any, handler: GetJsonSchemaHandler) -> Any:
        del core_schema  # only the advertised schema differs
        return handler(DatasetMetric.__pydantic_core_schema__)
