"""What SLayer SQL knows of the stored datasets, and the protocol the engine implements to supply it."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Protocol, Sequence

from pydantic import BaseModel


class CatalogMeasure(BaseModel):
    """A dataset metric: a measure column of its relation; ``expression`` is its portable text, relative to its dataset
    (``None`` when it has dialect forms only), with its label, description and datatype."""

    name: str
    expression: Optional[str] = None
    label: Optional[str] = None
    description: Optional[str] = None
    datatype: Optional[str] = None
    #: Left out of listings, still queryable.
    hidden: bool = False
    #: Its formula aggregates; one that does not is a per-row value.
    aggregates: bool = True


class CatalogField(BaseModel):
    """A field of a relation as discovery lists it: its datatype (a ``DataType`` value), label and description,
    whether it is hidden from listings, and whether it is part of its dataset's primary key."""

    name: str
    datatype: Optional[str] = None
    label: Optional[str] = None
    description: Optional[str] = None
    hidden: bool = False
    primary_key: bool = False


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
    #: ``name`` is the relationship's own; else its target's.
    named: bool = True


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
    #: Each model-scoped metric with a portable formula: that formula.
    model_metric_expressions: Dict[str, str] = {}
    #: Each field in order, as discovery lists it.
    listed: List[CatalogField] = []
    relationships: List[CatalogRelationship] = []
    #: Every relationship a path follows from the relation, from either end, oriented from it; never listed.
    traversal: List[CatalogRelationship] = []
    description: Optional[str] = None
    hidden: bool = False
    #: Defined by SQL text or by queries, not read from one table.
    view: bool = False
    #: A composite's: the path heads a native query reaches only through it (its members, its shared relationships).
    members: List[str] = []
    #: A composite's: each field its members expose, as ``<member>.<field>``.
    member_fields: List[str] = []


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

    async def stage_columns(self, query: Dict[str, Any], *, stages: List[Dict[str, Any]],
                            data_source: Optional[str] = None) -> List[str]:
        """The column names a later stage reads of stage ``query``, written over the earlier ``stages`` in
        ``data_source``, in result order, as planning names them."""
        ...

    async def bare_data_source(self, name: str) -> Optional[str]:
        """The datasource a native query's bare ``population`` name resolves to, ``None`` when no rule chooses."""
        ...

    async def listed(self, dataset: CatalogDataset) -> CatalogDataset:
        """``dataset`` as discovery lists it: each measure stored without a datatype typed as its value is, and no
        relationship to a hidden or absent dataset."""
        ...

    async def unlisted(self, model: CatalogModel) -> List[str]:
        """Those of ``model``'s datasets no listing names: hidden ones, and any it cannot read."""
        ...

    async def check_call(self, name: str, *, data_source: Optional[str]) -> None:
        """Raise the native unknown-function error, unplaced, when no callable of ``data_source`` (of every
        datasource when ``None``) has ``name``."""
        ...

    async def granularities(self, data_source: str) -> List[str]:
        """The names of the granularities ``data_source`` defines."""
        ...

    async def aggregations(self, data_source: Optional[str]) -> List[str]:
        """The names of the aggregations the datasets of ``data_source`` (of every datasource when ``None``)
        declare."""
        ...

    async def aggregate_valued(self, expressions: Sequence[str], *, query: Dict[str, Any],
                               stages: Sequence[Dict[str, Any]], data_source: Optional[str]) -> List[bool]:
        """Whether each of ``expressions`` is aggregate-valued where native ``query``, written over ``stages``, reads
        it beside its entries; raises the native error of one the query cannot read. Reads no database."""
        ...
