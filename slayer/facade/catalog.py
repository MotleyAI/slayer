"""The wire catalog: the relation catalog of SLayer SQL rendered as schemas, tables and columns.

One snapshot of ``lang``'s catalog serves a wire protocol twice: as the resolver a data statement's names are read
in, and as the source of every metadata answer (``pg_catalog``, ``information_schema``, Flight SQL).
"""

from __future__ import annotations

import collections
import logging
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog, catalog_dataset
from slayer.facade.datatypes import SUPPORTED_DATATYPES
from slayer.facade.statements import schema_aliases
from slayer.lang import CatalogDataset, CatalogModel, CatalogResolver
from slayer.storage.base import StorageBackend

logger = logging.getLogger(__name__)

CATALOG_NAME = "slayer"
_MANY_TO_ONE = "MANY_TO_ONE"


class FacadeField(BaseModel):
    """A column of a relation: a field, or a measure (a dataset metric)."""

    name: str
    data_type: DataType
    description: str | None = None
    label: str | None = None
    measure: bool = False


class FacadeRelationship(BaseModel):
    """A stored relationship of a table: its target table and the joined column pairs, in order."""

    name: str
    target_schema: str
    target_table: str
    column_pairs: list[tuple[str, str]]
    #: The stored cardinality, upper case; ``None`` when none is stored.
    cardinality: str | None = None
    description: str | None = None

    @property
    def reported_cardinality(self) -> str:
        """The cardinality discovery reports: ``MANY_TO_ONE`` when none is stored."""
        return self.cardinality or _MANY_TO_ONE


class FacadeTable(BaseModel):
    """A listed dataset: its fields in dataset order, then its measures."""

    name: str
    table_type: str
    description: str | None = None
    columns: list[FacadeField]
    relationships: list[FacadeRelationship] = []


class FacadeSchema(BaseModel):
    """A semantic model."""

    name: str
    tables: list[FacadeTable]


class FacadeCatalog(BaseModel):
    catalog_name: str = CATALOG_NAME
    schemas: list[FacadeSchema]


class Relations(BaseModel):
    """A snapshot of the relation catalog: each semantic model with its datasets."""

    models: list[CatalogModel]
    datasets: dict[tuple[str, str], CatalogDataset]

    def of(self, model: CatalogModel) -> list[CatalogDataset]:
        return [self.datasets[(model.data_source, name)] for name in model.datasets]


async def read_relations(resolver: CatalogResolver) -> Relations:
    """Every model and dataset ``resolver`` holds, read once, each as discovery lists it."""
    models = [m for m in await resolver.models() if not m.alias]
    datasets = {(m.data_source, name): await resolver.listed(await resolver.dataset(model=m, name=name))
                for m in models for name in m.datasets}
    return Relations(models=models, datasets=datasets)


class RelationSnapshot:
    """A ``CatalogResolver`` over one snapshot of ``base``'s catalog, plus the schema names a wire protocol advertised
    before its schemas were models (``aliases``: name → the datasources it covered), each read as an alias."""

    def __init__(self, base: CatalogResolver, relations: Relations, *, aliases: Mapping[str, Sequence[str]]) -> None:
        self.base = base
        self.relations = relations
        named = {m.name for m in relations.models}
        self.aliases = [
            CatalogModel(name=alias, data_source=source, alias=True,
                         datasets=[key[1] for key in relations.datasets if key[0] == source])
            for alias, sources in aliases.items() if alias not in named for source in sources]

    async def models(self) -> list[CatalogModel]:  # NOSONAR(S7503) — async as the resolver protocol is
        return [*self.relations.models, *self.aliases]

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:  # NOSONAR(S7503) — as above
        return self.relations.datasets[(model.data_source, name)]

    async def extended(self, *, dataset: CatalogDataset, extension: dict[str, Any]) -> CatalogDataset:
        return await self.base.extended(dataset=dataset, extension=extension)

    def stage_columns(self, query: dict[str, Any], *, stages: list[dict[str, Any]]) -> list[str]:
        return self.base.stage_columns(query, stages=stages)

    async def bare_data_source(self, name: str) -> str | None:
        return await self.base.bare_data_source(name)

    async def listed(self, dataset: CatalogDataset) -> CatalogDataset:
        return await self.base.listed(dataset)


class Reading(BaseModel):
    """One reading of a store: the relation snapshot data statements resolve in, and the wire catalog it renders."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    snapshot: RelationSnapshot
    catalog: FacadeCatalog


async def read_store(storage: StorageBackend, *, engine: SlayerQueryEngine | None) -> Reading:
    """Read ``storage``'s relation catalog once; ``engine`` types a query-backed dataset's columns. The schema names
    advertised before schemas were models keep resolving in statements."""
    base = StorageCatalog(storage, engine=engine)
    schemas: dict[str, str | None] = {}
    for datasource in await storage.list_datasources():
        config = await storage.get_datasource(datasource)
        schemas[datasource] = config.postgres_schema if config is not None else None
    relations = await read_relations(base)
    return Reading(snapshot=RelationSnapshot(base, relations, aliases=schema_aliases(schemas)),
                   catalog=render_catalog(relations))


def _listable(dataset: CatalogDataset) -> bool:
    """A dataset is listed unless hidden, or a listed field's type has no wire type."""
    if dataset.hidden:
        return False
    supported = {t.value for t in SUPPORTED_DATATYPES}
    unsupported = next((f for f in dataset.listed if not f.hidden and f.datatype is not None
                        and f.datatype not in supported), None)
    if unsupported is not None:
        logger.warning("Wire catalog: skipping dataset %r (datasource %r): field %r has unsupported type %r.",
                       dataset.name, dataset.data_source, unsupported.name, unsupported.datatype)
    return unsupported is None


def _typed(datatype: str | None) -> DataType:
    """An untyped column travels as text."""
    return DataType(datatype) if datatype is not None else DataType.STRING


def _table(dataset: CatalogDataset, *, listed: set[tuple[str, str]]) -> FacadeTable:
    fields = [FacadeField(name=f.name, data_type=_typed(f.datatype), description=f.description, label=f.label)
              for f in dataset.listed if not f.hidden]
    measures = [FacadeField(name=m.name, data_type=_typed(m.datatype), description=m.description, label=m.label,
                            measure=True) for m in dataset.measures]
    relationships = [
        FacadeRelationship(name=r.name, target_schema=r.model, target_table=r.to,
                           column_pairs=list(zip(r.from_columns, r.to_columns)),
                           cardinality=r.cardinality.upper() if r.cardinality else None, description=r.description)
        for r in dataset.relationships if (r.model, r.to) in listed]
    return FacadeTable(name=dataset.name, table_type="VIEW" if dataset.view else "TABLE",
                       description=dataset.description, columns=[*fields, *measures], relationships=relationships)


def _unambiguous(model: str, datasets: list[CatalogDataset]) -> list[CatalogDataset]:
    """``datasets`` without those two datasources hold under one model name: a statement cannot name either."""
    counts = collections.Counter(d.name.casefold() for d in datasets)
    for name in sorted({d.name for d in datasets if counts[d.name.casefold()] > 1}):
        logger.warning("Wire catalog: skipping %s.%s: several datasources hold it under that name.", model, name)
    return [d for d in datasets if counts[d.name.casefold()] == 1]


def render_catalog(relations: Relations) -> FacadeCatalog:
    """``relations`` as a wire catalog: one schema per model, one table per listed dataset of it."""
    found: dict[str, list[CatalogDataset]] = {}
    for model in relations.models:  # models of one name on several datasources are one schema
        found.setdefault(model.name, []).extend(d for d in relations.of(model) if _listable(d))
    held = {model: _unambiguous(model, datasets) for model, datasets in found.items()}
    listed = {(model, d.name) for model, datasets in held.items() for d in datasets}
    return FacadeCatalog(schemas=[FacadeSchema(name=model, tables=[_table(d, listed=listed) for d in datasets])
                                  for model, datasets in held.items()])


def build_catalog(*, datasets_by_datasource: dict[str, list[SlayerDataset]]) -> FacadeCatalog:
    """The wire catalog of datasets belonging to no named model: one schema per datasource."""
    models, datasets = [], {}
    for source, held in datasets_by_datasource.items():
        models.append(CatalogModel(name=source, data_source=source, datasets=[d.name for d in held]))
        for dataset in held:
            datasets[(source, dataset.name)] = catalog_dataset(dataset, model=source, data_source=source,
                                                               datasets={d.name: d for d in held})
    return render_catalog(Relations(models=models, datasets=datasets))
