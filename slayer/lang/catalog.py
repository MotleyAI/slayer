"""What SLayer SQL knows of the stored datasets, and the protocol the engine implements to supply it."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Protocol

from pydantic import BaseModel


class CatalogMeasure(BaseModel):
    """A dataset metric: a measure column of its relation; ``expression`` is its portable text, relative to its dataset
    (``None`` when it has dialect forms only), with its label, description and datatype."""

    name: str
    expression: Optional[str] = None
    label: Optional[str] = None
    description: Optional[str] = None
    datatype: Optional[str] = None


class CatalogField(BaseModel):
    """A field of a relation as discovery lists it: its datatype (a ``DataType`` value), label and description, and
    whether it is hidden from listings."""

    name: str
    datatype: Optional[str] = None
    label: Optional[str] = None
    description: Optional[str] = None
    hidden: bool = False


class CatalogRelationship(BaseModel):
    """A stored relationship of a relation: its target ``model.to``, the joined column pairs and its cardinality (a
    ``RelationshipCardinality`` value, ``None`` when none is stored)."""

    name: str
    model: str
    to: str
    from_columns: List[str]
    to_columns: List[str]
    cardinality: Optional[str] = None
    description: Optional[str] = None


class CatalogDataset(BaseModel):
    """A relation: a dataset of semantic model ``model``, with its fields and their types, its measures, the heads of
    its relationship paths and its model's model-scoped metrics; and what discovery lists of it."""

    model: str
    name: str
    data_source: str
    fields: List[str]
    #: Each field's type as Mode B casts to it, where it has one.
    types: Dict[str, str] = {}
    measures: List[CatalogMeasure] = []
    paths: List[str] = []
    model_metrics: List[str] = []
    #: Each field in order, as discovery lists it.
    listed: List[CatalogField] = []
    relationships: List[CatalogRelationship] = []
    description: Optional[str] = None
    hidden: bool = False
    #: Defined by SQL text or by queries, not read from one table.
    view: bool = False


class CatalogModel(BaseModel):
    """A semantic model and the names of its datasets. An ``alias`` is another name its datasets are read by: it
    resolves a relation named ``<alias>.<dataset>`` and nothing else, and a model of the same name is read first."""

    name: str
    data_source: str
    datasets: List[str]
    alias: bool = False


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

    async def bare_data_source(self, name: str) -> Optional[str]:
        """The datasource a native query's bare ``population`` name resolves to, ``None`` when no rule chooses."""
        ...

    async def measure_types(self, dataset: CatalogDataset) -> Dict[str, str]:
        """The datatype (a ``DataType`` value) the value of each measure of ``dataset`` stored without one has;
        a measure that cannot be typed is left out."""
        ...


async def listed_dataset(resolver: CatalogResolver, dataset: CatalogDataset) -> CatalogDataset:
    """``dataset`` as discovery lists it: each measure stored without a datatype typed as its value is."""
    if all(m.datatype is not None for m in dataset.measures):
        return dataset
    types = await resolver.measure_types(dataset)
    measures = [m if m.datatype is not None else m.model_copy(update={"datatype": types.get(m.name)})
                for m in dataset.measures]
    return dataset.model_copy(update={"measures": measures})
