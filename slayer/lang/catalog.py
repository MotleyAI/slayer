"""What SLayer SQL knows of the stored datasets, and the protocol the engine implements to supply it."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Protocol

from pydantic import BaseModel


class CatalogMeasure(BaseModel):
    """A dataset metric: a measure column of its relation; ``expression`` is its portable text, relative to its dataset
    (``None`` when it has dialect forms only)."""

    name: str
    expression: Optional[str] = None


class CatalogDataset(BaseModel):
    """A relation: a dataset of semantic model ``model``, with its fields and their types, its measures, the heads of
    its relationship paths and its model's model-scoped metrics."""

    model: str
    name: str
    data_source: str
    fields: List[str]
    #: Each field's type as Mode B casts to it, where it has one.
    types: Dict[str, str] = {}
    measures: List[CatalogMeasure] = []
    paths: List[str] = []
    model_metrics: List[str] = []


class CatalogModel(BaseModel):
    """A semantic model and the names of its datasets."""

    name: str
    data_source: str
    datasets: List[str]


class CatalogResolver(Protocol):
    """The engine's view of the catalog."""

    async def models(self) -> List[CatalogModel]:
        """Every semantic model a statement may name."""
        ...

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:
        """Dataset ``name`` of ``model``."""
        ...

    async def extended(self, *, dataset: CatalogDataset, extension: Dict[str, Any]) -> CatalogDataset:
        """``dataset`` with a native ``extensions`` entry applied; raises the native error when it refuses it."""
        ...

    def stage_columns(self, query: Dict[str, Any]) -> List[str]:
        """The column names a later stage reads of stage ``query``, in result order."""
        ...
