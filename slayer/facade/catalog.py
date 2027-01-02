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
_ONE_TO_MANY = "ONE_TO_MANY"
_MANY_TO_MANY = "MANY_TO_MANY"


def primary_key_name(table: str) -> str:
    """The name of ``table``'s primary key."""
    return f"{table}_pkey"


def foreign_key_name(relationship: str) -> str:
    """The name of the foreign key stored relationship ``relationship`` is."""
    return f"{relationship}_fkey"


class FacadeField(BaseModel):
    """A column of a relation: a field, or a measure (a dataset metric); ``primary_key`` marks a column of the table's
    listed primary key."""

    name: str
    data_type: DataType
    description: str | None = None
    label: str | None = None
    measure: bool = False
    primary_key: bool = False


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


class FacadeForeignKey(BaseModel):
    """A foreign key a table holds, from a stored relationship: its columns, ordered by the referenced primary key's."""

    name: str
    columns: list[str]
    target_schema: str
    target_table: str
    target_columns: list[str]

    @property
    def target_key(self) -> str:
        """The name of the primary key it references."""
        return primary_key_name(self.target_table)


class FacadeTable(BaseModel):
    """A listed dataset: its fields in dataset order, then its measures; its stored relationships and the foreign keys
    it holds."""

    name: str
    table_type: str
    description: str | None = None
    columns: list[FacadeField]
    relationships: list[FacadeRelationship] = []
    foreign_keys: list[FacadeForeignKey] = []

    @property
    def primary_key(self) -> list[str]:
        """Its primary key's columns, in field order; empty when it lists none."""
        return [c.name for c in self.columns if c.primary_key]


class FacadeSchema(BaseModel):
    """A semantic model."""

    name: str
    tables: list[FacadeTable]


class FacadeCatalog(BaseModel):
    catalog_name: str = CATALOG_NAME
    schemas: list[FacadeSchema]


class Relations(BaseModel):
    """A snapshot of the relation catalog: each semantic model with its datasets, and the catalog's aliases."""

    models: list[CatalogModel]
    datasets: dict[tuple[str, str], CatalogDataset]
    aliases: list[CatalogModel] = []

    def of(self, model: CatalogModel) -> list[CatalogDataset]:
        return [self.datasets[(model.data_source, name)] for name in model.datasets]


async def read_relations(resolver: CatalogResolver) -> Relations:
    """Every model and dataset ``resolver`` holds, read once, each as discovery lists it."""
    every = await resolver.models()
    models = [m for m in every if not m.alias]
    datasets = {(m.data_source, name): await resolver.listed(await resolver.dataset(model=m, name=name))
                for m in models for name in m.datasets}
    return Relations(models=models, datasets=datasets, aliases=[m for m in every if m.alias])


class RelationSnapshot:
    """A ``CatalogResolver`` over one snapshot of ``base``'s catalog with its aliases, plus the schema names a wire
    protocol advertised before its schemas were models (``aliases``: name → the datasources it covered), each read as
    an alias."""

    def __init__(self, base: CatalogResolver, relations: Relations, *, aliases: Mapping[str, Sequence[str]]) -> None:
        self.base = base
        self.relations = relations
        named = {m.name for m in relations.models}
        held = {(m.name, m.data_source) for m in relations.aliases}  # a datasource's own name already reads it
        self.aliases = [
            CatalogModel(name=alias, data_source=source, alias=True,
                         datasets=[key[1] for key in relations.datasets if key[0] == source])
            for alias, sources in aliases.items() if alias not in named for source in sources
            if (alias, source) not in held]

    async def models(self) -> list[CatalogModel]:  # NOSONAR(S7503) — async as the resolver protocol is
        return [*self.relations.models, *self.relations.aliases, *self.aliases]

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:  # NOSONAR(S7503) — as above
        return self.relations.datasets[(model.data_source, name)]

    async def extended(self, *, dataset: CatalogDataset, extension: dict[str, Any]) -> CatalogDataset:
        return await self.base.extended(dataset=dataset, extension=extension)

    async def stage_columns(self, query: dict[str, Any], *, stages: list[dict[str, Any]],
                            data_source: str | None = None) -> list[str]:
        return await self.base.stage_columns(query, stages=stages, data_source=data_source)

    async def bare_data_source(self, name: str) -> str | None:
        return await self.base.bare_data_source(name)

    async def listed(self, dataset: CatalogDataset) -> CatalogDataset:
        return await self.base.listed(dataset)

    async def unlisted(self, model: CatalogModel) -> list[str]:  # NOSONAR(S7503) — async as the resolver protocol is
        held = self.relations.datasets
        return [d for d in model.datasets if (model.data_source, d) not in held or held[(model.data_source, d)].hidden]

    async def check_call(self, name: str, *, data_source: str | None) -> None:
        await self.base.check_call(name, data_source=data_source)

    async def granularities(self, data_source: str) -> list[str]:
        return await self.base.granularities(data_source)

    async def aggregations(self, data_source: str | None) -> list[str]:
        return await self.base.aggregations(data_source)

    async def aggregate_valued(self, expressions: Sequence[str], *, query: dict[str, Any],
                               stages: Sequence[dict[str, Any]], data_source: str | None) -> list[bool]:
        return await self.base.aggregate_valued(expressions, query=query, stages=stages, data_source=data_source)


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
    key = [f for f in dataset.listed if f.primary_key]
    keyed = bool(key) and not any(f.hidden for f in key)
    fields = [FacadeField(name=f.name, data_type=_typed(f.datatype), description=f.description, label=f.label,
                          primary_key=keyed and f.primary_key)
              for f in dataset.listed if not f.hidden]
    measures = [FacadeField(name=m.name, data_type=_typed(m.datatype), description=m.description, label=m.label,
                            measure=True) for m in dataset.measures if not m.hidden]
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
    catalog = FacadeCatalog(schemas=[FacadeSchema(name=model, tables=[_table(d, listed=listed) for d in datasets])
                                     for model, datasets in held.items()])
    _hold_foreign_keys(catalog)
    return catalog


def _hold_foreign_keys(catalog: FacadeCatalog) -> None:
    """Each stored relationship pairing exactly the primary key its one side references, as a foreign key of its many
    side: the source of a ``MANY_TO_ONE`` (also when none is stored) or ``ONE_TO_ONE`` one, the target of a
    ``ONE_TO_MANY`` one; a ``MANY_TO_MANY`` one is none."""
    tables = {(schema.name, table.name): table for schema in catalog.schemas for table in schema.tables}
    for schema in catalog.schemas:
        for table in schema.tables:
            for edge in table.relationships:
                held = _foreign_key(edge, schema=schema.name, table=table, tables=tables)
                if held is not None:
                    held[0].foreign_keys.append(held[1])


def _foreign_key(
    edge: FacadeRelationship, *, schema: str, table: FacadeTable, tables: dict[tuple[str, str], FacadeTable],
) -> tuple[FacadeTable, FacadeForeignKey] | None:
    """The table holding ``edge`` as a foreign key, and that key; ``None`` when it is none."""
    cardinality = edge.reported_cardinality
    target = tables.get((edge.target_schema, edge.target_table))
    if cardinality == _MANY_TO_MANY or target is None:
        return None
    pairs = edge.column_pairs
    if cardinality == _ONE_TO_MANY:
        holder, referenced, referenced_schema, by_key = target, table, schema, dict(pairs)
    else:
        holder, referenced, referenced_schema, by_key = table, target, edge.target_schema, {b: a for a, b in pairs}
    key = referenced.primary_key
    if not key or len(pairs) != len(key) or sorted(by_key) != sorted(key):
        return None
    columns = [by_key[k] for k in key]
    if not set(columns) <= {c.name for c in holder.columns if not c.measure}:
        return None  # a hidden or withheld holder column has no wire column to key
    return holder, FacadeForeignKey(
        name=foreign_key_name(edge.name), columns=columns, target_schema=referenced_schema,
        target_table=referenced.name, target_columns=list(key))


def build_catalog(*, datasets_by_datasource: dict[str, list[SlayerDataset]]) -> FacadeCatalog:
    """The wire catalog of datasets belonging to no named model: one schema per datasource."""
    models, datasets = [], {}
    for source, held in datasets_by_datasource.items():
        models.append(CatalogModel(name=source, data_source=source, datasets=[d.name for d in held]))
        for dataset in held:
            datasets[(source, dataset.name)] = catalog_dataset(dataset, model=source, data_source=source,
                                                               datasets={d.name: d for d in held})
    return render_catalog(Relations(models=models, datasets=datasets))
