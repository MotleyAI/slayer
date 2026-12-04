"""One native query object under construction, as SLayer SQL lowers a statement to them."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict


class Native(BaseModel):
    """A native query object: its population, positions, filters (native text), ordering, row limits, whether its
    dimension values are distinct, and the query-local relationships of its population."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: Any
    dimensions: List[Dict[str, Any]] = []
    time_dimensions: List[Dict[str, Any]] = []
    metrics: List[Dict[str, Any]] = []
    filters: List[str] = []
    order: List[Dict[str, Any]] = []
    limit: Optional[int] = None
    offset: Optional[int] = None
    distinct: bool = True
    relationships: List[Dict[str, Any]] = []

    def dump(self, name: Optional[str] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {"population": self.population}
        for key, value in (("name", name), ("dimensions", self.dimensions), ("time_dimensions", self.time_dimensions),
                           ("metrics", self.metrics), ("filter", self.filters), ("order", self.order),
                           ("limit", self.limit), ("offset", self.offset)):
            if value or (key == "limit" and value is not None):
                out[key] = value
        if not self.distinct:
            out["distinct_dimension_values"] = False
        if self.relationships:
            out["extensions"] = [{"dataset": self.population, "relationships": list(self.relationships)}]
        return out
