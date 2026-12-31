"""One native query object under construction, as SLayer SQL lowers a statement to them."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict


class WrittenPart(BaseModel):
    """A native entry of query ``stage`` (``None`` for the final one) — its list ``kind`` and ``index`` there, and its
    ``native`` alias or filter text — with the statement part it lowers, as written."""

    stage: Optional[str] = None
    kind: str
    index: int
    text: str
    native: Optional[str] = None
    #: The expression it writes, when ``text`` names it otherwise.
    expression: Optional[str] = None
    #: Its duplicate-sensitive aggregates outside ``AGG(…)``, as written; ``staged`` when its ``SELECT`` was read over
    #: its join's raw rows.
    aggregates: List[str] = []
    staged: bool = False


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
    #: The statement part behind each entry, as written; a filter's by its native text; each order entry's.
    written: List[WrittenPart] = []
    conditions: Dict[str, str] = {}
    order_texts: List[str] = []

    def provenance(self, stage: Optional[str]) -> List[WrittenPart]:
        """Each entry, filter and order entry of this query, as query ``stage``, with the part it lowers."""
        out = [w.model_copy(update={"stage": stage}) for w in self.written]
        out += [WrittenPart(stage=stage, kind="filters", index=i, text=self.conditions[f], native=f)
                for i, f in enumerate(self.filters) if f in self.conditions]
        if len(self.order_texts) == len(self.order):
            out += [WrittenPart(stage=stage, kind="order", index=i, text=t) for i, t in enumerate(self.order_texts)]
        return out

    def dump(self, name: Optional[str] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {"population": self.population} if self.population is not None else {}
        for key, value in (("name", name), ("extensions", self.all_extensions()), ("dimensions", self.dimensions),
                           ("time_dimensions", self.time_dimensions), ("metrics", self.metrics),
                           ("filters", self.filters), ("order", self.order), ("limit", self.limit),
                           ("offset", self.offset)):
            if value or (key in ("limit", "offset") and value is not None):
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
