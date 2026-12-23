"""One native query object under construction, as SLayer SQL lowers a statement to them."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict


class Native(BaseModel):
    """A native query object: its population (``None`` without ``FROM``), positions, filters (native text), ordering,
    row limits, whether its dimension values are distinct, its ``EXTEND`` entries, the query-local relationships of its
    population, and its settings."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: Any = None
    dimensions: List[Dict[str, Any]] = []
    time_dimensions: List[Dict[str, Any]] = []
    metrics: List[Dict[str, Any]] = []
    filters: List[str] = []
    order: List[Dict[str, Any]] = []
    limit: Optional[int] = None
    offset: Optional[int] = None
    distinct: bool = True
    extensions: List[Dict[str, Any]] = []
    relationships: List[Dict[str, Any]] = []
    settings: Dict[str, Any] = {}
    #: Read as a native query reads it (``native_names``): its placeholders bind as a native query's do.
    native_names: bool = False

    def dump(self, name: Optional[str] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {"population": self.population} if self.population is not None else {}
        for key, value in (("name", name), ("extensions", self.all_extensions()), ("dimensions", self.dimensions),
                           ("time_dimensions", self.time_dimensions), ("metrics", self.metrics),
                           ("filters", self.filters), ("order", self.order), ("limit", self.limit),
                           ("offset", self.offset)):
            if value or (key == "limit" and value is not None):
                out[key] = value
        if not self.distinct and not self.metrics:
            out["distinct_dimension_values"] = False
        return {**out, **self.settings}

    def all_extensions(self) -> List[Dict[str, Any]]:
        """The ``EXTEND`` entries, the population's query-local relationships joined to its own entry."""
        out = [dict(e) for e in self.extensions]
        if not self.relationships:
            return out
        own = next((e for e in out if self.population is not None
                    and str(e.get("dataset", "")).casefold() == self.population.casefold()), None)
        if own is None:
            out.append({"dataset": self.population, "relationships": list(self.relationships)})
        else:
            own["relationships"] = [*(own.get("relationships") or []), *self.relationships]
        return out
