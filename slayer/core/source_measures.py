"""Measure relations: sources whose measures a dataset metric evaluates with ``AGG(source.measure)`` (Ossie
Metric Scoping rules 7–9; spec: compatibility/measure-relation-sources)."""

from __future__ import annotations

from collections.abc import Iterable

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType

__all__ = ["MeasureRelation", "MeasureRelationColumn", "UnsupportedMeasureRelation", "catalog_measure",
           "source_measure_reason"]


class MeasureRelation(BaseModel):
    """A source the engine evaluates measures of: ``GRAPH_EXPAND(graph[, start_node])``, flattened."""

    model_config = ConfigDict(frozen=True)

    graph: str
    start_node: str | None = None
    flatten: bool = True


class UnsupportedMeasureRelation(BaseModel):
    """Why a source is not a measure relation SLayer evaluates."""

    model_config = ConfigDict(frozen=True)

    reason: str


class MeasureRelationColumn(BaseModel):
    """One column of a measure relation, as the engine's catalog describes it."""

    model_config = ConfigDict(frozen=True)

    name: str
    datatype: DataType
    is_measure: bool = False


def catalog_measure(measures: Iterable[str], name: str) -> str | None:
    """The catalog's spelling of ``name`` among ``measures``, matched ignoring case (as BigQuery resolves it)."""
    folded = name.casefold()
    return next((m for m in measures if m.casefold() == folded), None)


def source_measure_reason(why: str) -> str:
    """Why a metric reading ``AGG(source.<measure>)`` does not evaluate: its source is no supported measure relation."""
    return f"evaluates a measure of its source with AGG(source.<measure>), which SLayer cannot evaluate here: {why}"
