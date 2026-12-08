"""SLayer SQL through the engine: the catalog read from storage, and a statement run as the native query it lowers to."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Optional

from slayer.core.enums import DataType
from slayer.core.errors import AmbiguousDatasetError, SubqueryCardinalityError
from slayer.core.field_expression import portable_text
from slayer.core.models import SlayerDataset
from slayer.core.ossie_conformance import parse_sql_conformance
from slayer.core.query import DatasetExtension, SetQuery, SlayerQuery
from slayer.core.syntax import parse_statement
from slayer.engine.extensions import stage_output_names
from slayer.engine.stage_ordering import topologically_order_stages
from slayer.ir.source_bundle import apply_extension_overlay
from slayer.lang import CatalogDataset, CatalogMeasure, CatalogModel, Conversion, convert_statement

if TYPE_CHECKING:
    from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
    from slayer.storage.base import StorageBackend


#: Each logical type as Mode B casts to it.
_CAST_TYPES = {
    DataType.STRING: "VARCHAR", DataType.INTEGER: "INTEGER", DataType.DECIMAL: "DECIMAL", DataType.FLOAT: "DOUBLE",
    DataType.BOOLEAN: "BOOLEAN", DataType.DATE: "DATE", DataType.TIME: "TIME", DataType.DATETIME: "TIMESTAMP",
    DataType.DATETIME_TZ: "TIMESTAMPTZ",
}


class StorageCatalog:
    """The catalog a statement names: every semantic model in ``storage`` and its datasets."""

    def __init__(self, storage: "StorageBackend") -> None:
        self.storage = storage

    async def models(self) -> List[CatalogModel]:
        """Each document with its datasets, plus per datasource an implicit model named like it holding the datasets no
        document declares (none when a document has that name)."""
        documents = await self.storage.list_semantic_models()
        registered = set(await self.storage.list_datasources())
        out = []
        for data_source in sorted({*registered, *(ds for ds, _ in documents)}):
            names = [name for ds, name in documents if ds == data_source]
            out += await self._datasource_catalog(data_source, documents=names, registered=data_source in registered)
        return out

    async def _datasource_catalog(self, data_source: str, *, documents: List[str],
                                 registered: bool) -> List[CatalogModel]:
        try:
            datasets = await self.storage.list_datasets(data_source)
        except ValueError:
            if registered:
                raise
            datasets = []  # unregistered, and none of its documents loads
        members: Dict[str, List[str]] = {name: [] for name in documents}
        standalone = []
        for dataset in datasets:
            owner = await self.storage.semantic_model_owner(dataset, data_source) if members else None
            if owner is None:
                standalone.append(dataset)
            elif owner in members:
                members[owner].append(dataset)
        models = [CatalogModel(name=name, data_source=data_source, datasets=held) for name, held in members.items()]
        if standalone and data_source not in members:
            models.append(CatalogModel(name=data_source, data_source=data_source, datasets=standalone))
        return models

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:
        dataset = await self.storage.get_dataset(name, data_source=model.data_source)
        assert dataset is not None, f"{model.name}.{name} lists a dataset storage does not hold"
        model_metrics = [m.name for m in await self.storage.list_model_scoped_metrics(model.data_source)
                         if m.semantic_model == model.name]
        return _catalog_dataset(dataset, model=model.name, data_source=model.data_source, model_metrics=model_metrics)

    async def extended(self, *, dataset: CatalogDataset, extension: Dict[str, Any]) -> CatalogDataset:
        stored = await self.storage.get_dataset(dataset.name, data_source=dataset.data_source)
        assert stored is not None, f"{dataset.model}.{dataset.name} names a dataset storage does not hold"
        native = DatasetExtension.model_validate(extension)
        overlaid = _catalog_dataset(apply_extension_overlay(stored, native), model=dataset.model,
                                    data_source=dataset.data_source, model_metrics=dataset.model_metrics)
        heads = [r.name or r.to for r in native.relationships or []]
        return overlaid.model_copy(update={"paths": [*overlaid.paths, *heads]})

    def stage_columns(self, query: Dict[str, Any]) -> List[str]:
        return stage_output_names(SlayerQuery.model_validate(query))

    async def bare_data_source(self, name: str) -> Optional[str]:
        try:
            identity = await self.storage.resolve_dataset_identity(name)
        except AmbiguousDatasetError:  # no priority chooses: the statement refuses it
            return None
        return identity[0] if identity is not None else None


def _fields(dataset: SlayerDataset) -> List[str]:
    """The dataset's field names; a query-backed dataset's are its final stage's columns, a set query's its first
    input's."""
    if not dataset.source_queries:
        return [f.name for f in dataset.fields]
    stages = topologically_order_stages(list(dataset.source_queries), expressions=False)
    by_name = {s.name: s for s in stages if s.name is not None}
    final = stages[-1]
    while isinstance(final, SetQuery):
        final = by_name[final.inputs[0]]
    return stage_output_names(final)


def _catalog_dataset(dataset: SlayerDataset, *, model: str, data_source: str, model_metrics: List[str]) -> CatalogDataset:
    relationships = dataset.relationships or []
    return CatalogDataset(
        model=model, name=dataset.name, data_source=data_source, fields=_fields(dataset),
        types={f.name: _CAST_TYPES[f.datatype] for f in dataset.fields if f.datatype is not None
               and f.datatype in _CAST_TYPES},
        measures=[CatalogMeasure(name=m.name, expression=portable_text(m.expression), label=m.label,
                                 description=m.description, datatype=m.datatype.value if m.datatype else None)
                  for m in dataset.metrics or []],
        paths=[*(r.to for r in relationships), *(r.name for r in relationships if r.name)],
        model_metrics=model_metrics,
    )


async def convert(engine: "SlayerQueryEngine", text: str, *, conformance: Any,
                  data_source: Optional[str]) -> Conversion:
    """``text`` read and lowered under ``conformance``; refused with a ``SlayerSqlError`` before any database is read."""
    chosen = parse_sql_conformance(conformance)
    return await convert_statement(parse_statement(text), resolver=StorageCatalog(engine.storage),
                                   conformance=chosen, data_source=data_source)


async def _check_guards(engine: "SlayerQueryEngine", conversion: Conversion, *, variables: Optional[Dict[str, Any]],
                        data_source: Optional[str]) -> None:
    """Fail when a scalar subquery returns more than one row for a row its statement keeps, before any row returns."""
    for guard in conversion.guards:
        checked = await engine.execute(list(guard.queries), variables=variables, data_source=data_source)
        largest = checked.data[0].get("n") if checked.data else None
        if largest is not None and largest > 1:
            raise SubqueryCardinalityError(construct=guard.subquery)


async def execute_slayer_sql(engine: "SlayerQueryEngine", text: str, *, variables: Optional[Dict[str, Any]],
                             dry_run: bool, explain: bool, data_source: Optional[str], conformance: Any) -> "SlayerResponse":
    """Run statement ``text`` as its native query; the response carries the statement's result columns."""
    conversion = await convert(engine, text, conformance=conformance, data_source=data_source)
    queries: List[SlayerQuery | dict] = list(conversion.queries)
    source = conversion.data_source or data_source
    if not (dry_run or explain):
        await _check_guards(engine, conversion, variables=variables, data_source=source)
    response = await engine.execute(queries, variables=variables, dry_run=dry_run, explain=explain, data_source=source)
    if conversion.warnings:
        response = response.model_copy(update={"warnings": [*response.warnings, *conversion.warnings]})
    if explain:
        return response
    columns = [c.name for c in conversion.columns]
    native = list(response.columns or [])
    keys = {c.name: native[c.position] for c in conversion.columns}
    data = [{c.name: row.get(keys[c.name]) for c in conversion.columns} for row in response.data]
    meta = response.attributes
    by_key = {**meta.dimensions, **meta.metrics}

    def renamed(*, metric: bool) -> Dict[str, Any]:
        return {c.name: by_key[keys[c.name]] for c in conversion.columns if c.metric is metric and keys[c.name] in by_key}

    attributes = meta.model_copy(update={"dimensions": renamed(metric=False), "metrics": renamed(metric=True)})
    return response.model_copy(update={"data": data, "columns": columns, "attributes": attributes})
