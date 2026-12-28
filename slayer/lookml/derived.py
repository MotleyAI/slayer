"""A native derived table as a saved query over its explore's composite."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.models import SlayerDataset
from slayer.lookml.explores import ExplorePlan
from slayer.lookml.expressions import Refused, portable
from slayer.lookml.filters import FilterRefused, condition
from slayer.lookml.views import DerivedSource, Name

_STAGE = "lookml_rows"


def build_derived(*, name: str, data_source: str, source: DerivedSource, explore: ExplorePlan,
                  names: Mapping[str, Mapping[str, Name]], description: str | None = None) -> SlayerDataset:
    """The dataset whose rows are ``source``'s query over ``explore``'s composite; refused when one part has no form."""
    dimensions: list[dict[str, Any]] = []
    time_dimensions: list[dict[str, Any]] = []
    metrics: list[dict[str, Any]] = []
    for column, field in source.columns:
        kind, path, granularity = explore.path(field, names=lambda view: names.get(view))
        if kind == "metric":
            metrics.append({"metric": path, "alias": column})
        elif kind == "bucket" and granularity is not None:
            time_dimensions.append({"field": path, "granularity": granularity, "alias": column})
        else:
            dimensions.append({"field": path, "alias": column})
    stage: dict[str, Any] = {"population": explore.name, "dimensions": dimensions, "metrics": metrics}
    if time_dimensions:
        stage["time_dimensions"] = time_dimensions
    filters = [_filter(pair, explore=explore, names=names) for pair in source.filters]
    if filters:
        stage["filters"] = filters
    if source.limit is not None:
        stage["limit"] = source.limit
    stages = [stage]
    if source.derived_columns:
        columns = [c for c, _ in source.columns]
        stages = [{**stage, "name": _STAGE}, {
            "population": _STAGE,
            "dimensions": [{"field": f"{_STAGE}.{c}", "alias": c} for c in columns] + [
                {"field": _derived_column(sql, columns=columns, name=column), "alias": column}
                for column, sql in source.derived_columns]}]
    return SlayerDataset.model_validate({"name": name, "data_source": data_source, "hidden": True,
                                         "description": description, "source_queries": stages})


def _filter(pair: Mapping[str, str], *, explore: ExplorePlan, names: Mapping[str, Mapping[str, Name]]) -> str:
    field, value = str(pair.get("field", "")), str(pair.get("value", ""))
    _, path, _ = explore.path(field, names=lambda view: names.get(view))
    alias, _, local = field.rpartition(".")
    member = explore.member(alias)
    found = names.get(member.dataset, {}).get(local) if member is not None else None
    try:
        return found.condition(value, path=path) if found is not None else condition(value, field=path, kind="string")
    except FilterRefused as exc:
        raise Refused(f"its filter value {value!r} on {field} has no SLayer form: {exc}") from exc


def _derived_column(sql: str, *, columns: list[str], name: str) -> str:
    try:
        tree = sqlglot.parse_one(sql)
    except (SqlglotError, ValueError) as exc:
        raise Refused(f"its derived_column {name!r} does not parse ({type(exc).__name__})") from exc
    for column in [*tree.find_all(exp.Column)]:
        if column.table or column.name not in columns:
            raise Refused(f"its derived_column {name!r} reads {column.sql()!r}, no column of the derived table")
        column.replace(exp.column(column.name, table=_STAGE))
    text = tree.sql()
    if (problem := portable(text)) is not None:
        raise Refused(f"its derived_column {name!r} does not read as SQL every database runs ({problem})")
    return text
