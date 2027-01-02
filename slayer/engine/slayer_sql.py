"""SLayer SQL through the engine: the catalog read from storage, and a statement run as the native query it lowers to."""

from __future__ import annotations

import contextlib
import json
import warnings as _python_warnings
from collections.abc import Generator
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, ValidationError

from slayer.core.composite import Resolution, is_composite, member_fields, resolve, table_of, table_paths
from slayer.core.enums import BUILTIN_AGGREGATIONS, CAST_TYPES, RESERVED_NAMES, Conformance, DataType, normalize_aggregation_name
from slayer.core.errors import (
    AmbiguousDatasetError, QueryTypeError, SlayerError, SlayerSqlSyntaxError, SlayerSqlValueError,
    StatementMismatchError, SubqueryCardinalityError, UnstorableStatementError,
)
from slayer.core.field_expression import portable_text
from slayer.core.keys import AggregateKey, TransformKey, walk_value_keys
from slayer.core.minting import mint
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.ossie_conformance import parse_sql_conformance
from slayer.core.deprecation import outside_stacklevel
from slayer.core.warnings import (
    AbsentValueWarning, ResponseTruncationWarning, SlayerAbsentValueWarning, SlayerWholeListWarning, WholeListWarning,
)
from slayer.core.query import DatasetExtension, SlayerQuery, query_list_entry
from slayer.core.relationship_walker import incident_dataset_names, neighbors, unobserved
from slayer.core.time_spine import TIME_SPINE_DATASET
from slayer.core.vocabulary import one_document
from slayer.core.syntax import (
    DottedRef, Ref, SqlDescribe, SqlQuery, bind_positionals, canonical_metric_text, map_refs, parse_expr,
    parse_statement, positional_uses, unbound_positionals,
)
from slayer.engine.binding import bind_dataset_expression, callable_names, unknown_function_error
from slayer.engine.extensions import naming_datasets
from slayer.engine.legacy_references import qualified_input, stage_naming_datasets
from slayer.engine.population.stage_reading import final_stage_names, stage_names
from slayer.ir.source_bundle import apply_extension_overlay
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import LIBRARY_FUNCTIONS
from slayer.storage.document_loading import DocumentLoadFailures
from slayer.lang import (
    CatalogDataset, CatalogField, CatalogMeasure, CatalogModel, CatalogRelationship, CatalogResolver, Conversion,
    ADDED_NAMES_KEY, STATEMENT_VALUES_KEY, WRITTEN_NAMES_KEY, OutputColumn, convert_statement, in_sql, respelled,
    suggested_syntax_error, to_slayer_sql, warning_in_sql, with_defaults,
)

if TYPE_CHECKING:
    from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
    from slayer.storage.base import StorageBackend


#: The calls writing a sort key's direction in an ``order_by=`` argument.
_SORT_KEYS = ("asc", "desc")


class StorageCatalog:
    """The catalog a statement names: every semantic model in ``storage`` and its datasets; ``engine`` types a
    query-backed dataset's columns from its final stage."""

    def __init__(self, storage: "StorageBackend", *, engine: Optional["SlayerQueryEngine"] = None) -> None:
        self.storage = storage
        self.engine = engine
        #: Each datasource read so far: its datasets by name, a query-backed dataset's columns read over its own.
        self.by_source: Dict[str, Dict[str, SlayerDataset]] = {}
        #: Every datasource's datasets read so far (the first's on a clash): a subquery's columns are read over them.
        self.datasets: Dict[str, SlayerDataset] = {}
        self._stage_columns: Dict[str, List[str]] = {}
        self._naming_datasets: Dict[str, Dict[str, SlayerDataset]] = {}

    async def models(self) -> List[CatalogModel]:
        """Each document with its datasets, plus per datasource an implicit model named like it holding the datasets no
        document declares (the document of that name holds them too when there is one), and an alias named like it
        holding all its datasets (a registered datasource's even with none: it names the time spine)."""
        documents = await self.storage.list_semantic_models()
        registered = set(await self.storage.list_datasources())
        out = []
        for data_source in sorted({*registered, *(ds for ds, _ in documents)}):
            names = [name for ds, name in documents if ds == data_source]
            held = await self._datasource_catalog(data_source, documents=names, registered=data_source in registered)
            out += held
            every = [d for m in held for d in m.datasets]
            if every or data_source in registered:
                out.append(CatalogModel(name=data_source, data_source=data_source, datasets=every, alias=True))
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
        if standalone:
            members.setdefault(data_source, []).extend(standalone)
        return [CatalogModel(name=name, data_source=data_source, datasets=held) for name, held in members.items()]

    async def dataset(self, *, model: CatalogModel, name: str) -> CatalogDataset:
        if model.alias:  # the same relation as through the model holding it
            owner = await self.storage.semantic_model_owner(name, model.data_source) or model.data_source
            model = CatalogModel(name=owner, data_source=model.data_source, datasets=[name])
        dataset, resolution = await self._reading(name=name, data_source=model.data_source)
        peers = await self._source_datasets(model.data_source)
        declared = await self.storage.semantic_model_owner(name, model.data_source) is not None
        scoped = [m for m in await self.storage.list_model_scoped_metrics(model.data_source)
                  if declared and m.semantic_model == model.name]
        found = catalog_dataset(dataset, model=model.name, data_source=model.data_source,
                                model_metrics=[m.name for m in scoped],
                                targets=await self._targets(dataset, data_source=model.data_source, peers=peers),
                                datasets=peers)
        texts = {m.name: portable_text(m.expression) for m in scoped}
        found = found.model_copy(update={"model_metric_expressions": {
            name: text for name, text in texts.items() if text is not None}})
        found = found.model_copy(update={"measures": await self._aggregating(dataset, found.measures, peers=peers)})
        if resolution is not None:
            heads = table_paths(resolution)
            return found.model_copy(update={"paths": [*found.paths, *heads], "members": heads,
                                            "member_fields": member_fields(resolution)})
        if not dataset.source_queries:
            return found
        return found.model_copy(update=await self._final_stage(dataset, names=found.fields, stored=found.listed))

    async def _aggregating(self, dataset: SlayerDataset, measures: Sequence[CatalogMeasure], *,
                           peers: Mapping[str, SlayerDataset]) -> List[CatalogMeasure]:
        """``measures`` of ``dataset``, each marked with whether its formula binds to an aggregate; one that has no
        portable formula, or does not bind, is taken to."""
        if not measures:
            return []
        config = await self.storage.get_datasource(dataset.data_source) if dataset.data_source else None
        dialect = dialect_for_ds_type(config.type if config is not None else None).sqlglot_name
        granularities = config.granularity_definitions if config is not None else {}
        out = []
        for measure in measures:
            aggregates = True
            if measure.expression is not None:
                try:
                    with unobserved():
                        aggregates = _aggregate_valued(bind_dataset_expression(
                            measure.expression, dataset=dataset, datasets=list(peers.values()), dialect=dialect,
                            granularities=granularities))
                except (ValueError, LookupError):  # a SlayerError included: refused where it is read
                    aggregates = True
            out.append(measure.model_copy(update={"aggregates": aggregates}))
        return out

    async def _targets(self, dataset: SlayerDataset, *, data_source: str,
                       peers: Mapping[str, SlayerDataset]) -> Dict[str, str]:
        """The semantic model of each dataset a relationship of ``dataset`` reaches, from either end."""
        with unobserved():
            related = incident_dataset_names(dataset=dataset, datasets_by_name=dict(peers))
        return {name: await self.storage.semantic_model_owner(name, data_source) or data_source
                for name in dict.fromkeys([*(r.to for r in dataset.relationships or []), *related])}

    async def _reading(self, *, name: str, data_source: str) -> Tuple[SlayerDataset, Optional[Resolution]]:
        """Dataset ``name`` as a statement reads it (a composite resolved), with its resolution if composite."""
        dataset = await self.storage.get_dataset(name, data_source=data_source)
        assert dataset is not None, f"{data_source}.{name} names a dataset storage does not hold"
        if not is_composite(dataset):
            return dataset, None
        resolution = await self._composite_resolution(dataset)
        return table_of(resolution), resolution

    async def _composite_resolution(self, dataset: SlayerDataset) -> Resolution:
        loaded = DocumentLoadFailures().skip(await self.storage.load_datasets(data_source=dataset.data_source))
        return resolve(dataset, peers={d.name: d for d in loaded})

    async def _source_datasets(self, data_source: str) -> Dict[str, SlayerDataset]:
        """``data_source``'s datasets by name, read once."""
        if data_source not in self.by_source:
            self.by_source[data_source] = await naming_datasets(self.storage, data_sources=[data_source])
            for name, peer in self.by_source[data_source].items():
                self.datasets.setdefault(name, peer)
        return self.by_source[data_source]

    async def _final_stage(self, dataset: SlayerDataset, *, names: List[str],
                           stored: List[CatalogField]) -> Dict[str, Any]:
        """A query-backed dataset's columns typed as its final stage's are (untyped when the stage does not plan),
        each keeping what its ``stored`` field says of it; a declared field keeps its declared type."""
        types: Dict[str, DataType] = {}
        if self.engine is not None:
            try:
                types = await self.engine.query_backed_column_types(dataset)
            except ValueError:  # SlayerError included: the dataset is listed, its columns untyped
                types = {}
        declared = {f.name: f.datatype for f in dataset.declared_fields}
        types = {**{n: t for n, t in types.items() if n not in declared},
                 **{n: t for n, t in declared.items() if t is not None}}
        held = {f.name: f for f in stored}
        fields = [held.get(n, CatalogField(name=n)) for n in names]
        return {"listed": [f.model_copy(update={"datatype": types[f.name].value if f.name in types else None})
                           for f in fields],
                "types": {n: CAST_TYPES[t] for n, t in types.items() if n in names and t in CAST_TYPES}}

    async def extended(self, *, dataset: CatalogDataset, extension: Dict[str, Any]) -> CatalogDataset:
        read, _ = await self._reading(name=dataset.name, data_source=dataset.data_source)
        native = DatasetExtension.model_validate(extension)
        peers = await self._source_datasets(dataset.data_source)
        extended = apply_extension_overlay(read, native)
        overlaid = catalog_dataset(extended, model=dataset.model, data_source=dataset.data_source,
                                   model_metrics=dataset.model_metrics,
                                   targets=await self._targets(extended, data_source=dataset.data_source, peers=peers),
                                   datasets=peers)
        heads = [r.name or r.to for r in native.relationships or []]
        return overlaid.model_copy(update={
            "paths": list(dict.fromkeys([*overlaid.paths, *dataset.paths, *heads])), "members": dataset.members,
            "member_fields": dataset.member_fields, "measures": await self._aggregating(extended, overlaid.measures,
                                                                                         peers=peers),
            "model_metric_expressions": dataset.model_metric_expressions})

    async def stage_columns(self, query: Dict[str, Any], *, stages: List[Dict[str, Any]],
                            data_source: Optional[str] = None) -> List[str]:
        key = json.dumps([query, stages, data_source], sort_keys=True, default=str)
        if key not in self._stage_columns:
            self._stage_columns[key] = await self._named_stage_columns(query, stages=stages, data_source=data_source)
        return list(self._stage_columns[key])

    async def _named_stage_columns(self, query: Dict[str, Any], *, stages: List[Dict[str, Any]],
                                   data_source: Optional[str]) -> List[str]:
        """``query``'s columns as the engine names them: each root-less stage under the population planning lends it,
        read over its populations' datasets."""
        entries = [*(query_list_entry(s) for s in stages), SlayerQuery.model_validate(query)]
        if self.engine is not None:
            entries = await self.engine.lent_stages(entries, data_source=data_source)
        loaded = await self._naming(entries, data_source=data_source)
        *among, stage = entries
        assert isinstance(stage, SlayerQuery)
        # Its populations' own datasets win over a same-named one another datasource's read cached first.
        return list(stage_names(stage, among=among, datasets={**self.datasets, **loaded}, data_source=None).outputs)

    async def _naming(self, entries: Sequence[Any], *, data_source: Optional[str]) -> Dict[str, SlayerDataset]:
        """The datasets ``entries``' names are read over, loaded once per set of populations."""
        queries = [e for e in entries if isinstance(e, SlayerQuery)]
        key = json.dumps([[q.population for q in queries], sorted(q.name for q in queries if q.name), data_source],
                         sort_keys=True, default=str)
        if key not in self._naming_datasets:
            self._naming_datasets[key] = await stage_naming_datasets(self.storage, queries, data_source=data_source)
        return self._naming_datasets[key]

    async def bare_data_source(self, name: str) -> Optional[str]:
        try:
            identity = await self.storage.resolve_dataset_identity(name)
        except AmbiguousDatasetError:  # no priority chooses: the statement refuses it
            return None
        return identity[0] if identity is not None else None

    async def listed(self, dataset: CatalogDataset) -> CatalogDataset:
        types = await self.measure_types(dataset)
        measures = [m if m.datatype is not None else m.model_copy(update={"datatype": types.get(m.name)})
                    for m in dataset.measures]
        relationships = []
        for edge in dataset.relationships:
            target = await self.storage.get_dataset(edge.to, data_source=dataset.data_source)
            if target is not None and not target.hidden:
                relationships.append(edge)
        return dataset.model_copy(update={"measures": measures, "relationships": relationships})

    async def unlisted(self, model: CatalogModel) -> List[str]:
        loaded = await self._source_datasets(model.data_source)
        return [d for d in model.datasets if d not in loaded or loaded[d].hidden]

    async def check_call(self, name: str, *, data_source: Optional[str]) -> None:
        sources = [data_source] if data_source is not None else await self.storage.list_datasources()
        aggregations, granularities = set(BUILTIN_AGGREGATIONS), set()
        for source in sources:
            aggregations |= {a.name for d in (await self._source_datasets(source)).values() for a in d.aggregations or []}
            config = await self.storage.get_datasource(source)
            granularities |= set(config.granularity_definitions) if config is not None else set()
        known = {n.casefold() for n in (*callable_names(aggregations=aggregations, granularities=granularities),
                                         *RESERVED_NAMES, *LIBRARY_FUNCTIONS, *_SORT_KEYS)}
        if {name.casefold(), normalize_aggregation_name(name).casefold()} & known:
            return
        raise unknown_function_error(name, aggregations=aggregations, granularities=granularities)

    async def granularities(self, data_source: str) -> List[str]:
        config = await self.storage.get_datasource(data_source)
        return sorted(config.granularity_definitions) if config is not None else []

    async def aggregations(self, data_source: Optional[str]) -> List[str]:
        sources = [data_source] if data_source is not None else await self.storage.list_datasources()
        return sorted({a.name for source in sources for d in (await self._source_datasets(source)).values()
                       for a in d.aggregations or []})

    async def aggregate_valued(self, expressions: Sequence[str], *, query: Dict[str, Any],
                               stages: Sequence[Dict[str, Any]], data_source: Optional[str]) -> List[bool]:
        assert self.engine is not None, "the aggregate question is the engine's"
        held = list(query.get("metrics") or [])
        taken = {str(e.get("alias")) for e in held if isinstance(e, dict)}
        asked = [{"metric": text, "alias": mint(f"asked_{i}", taken=taken)} for i, text in enumerate(expressions)]
        with one_document():
            probe = [*(query_list_entry(s) for s in stages), SlayerQuery.model_validate({**query, "metrics": [*held, *asked]})]
        for entry in probe:
            if isinstance(entry, SlayerQuery):
                setattr(entry, STATEMENT_VALUES_KEY, True)
        with _python_warnings.catch_warnings():  # the statement's own run warns of what it reads
            _python_warnings.simplefilter("ignore")
            bound = await self.engine.bound_query(probe, data_source=data_source)
        assert bound is not None
        # An asked name that is a field of the population is read as a dimension, under no alias.
        keys = {dm.declared_name: dm.bound.value_key for dm in bound.declared_metrics if not dm.is_dimension}
        return [a["alias"] in keys and _aggregate_valued(keys[a["alias"]]) for a in asked]

    async def measure_types(self, dataset: CatalogDataset) -> Dict[str, str]:
        """Each measure of ``dataset`` stored without a datatype, typed as the query evaluating it is planned."""
        untyped = [m.name for m in dataset.measures if m.datatype is None]
        if self.engine is None or not untyped:
            return {}
        try:
            return await self._planned_types(dataset, untyped)
        except ValueError:  # SlayerError included: one measure does not plan, so each is typed alone
            found: Dict[str, str] = {}
            for name in untyped:
                try:
                    found.update(await self._planned_types(dataset, [name]))
                except ValueError:
                    continue
            return found

    async def _planned_types(self, dataset: CatalogDataset, measures: List[str]) -> Dict[str, str]:
        assert self.engine is not None
        metrics = [{"metric": canonical_metric_text(DottedRef(parts=(dataset.name, m), evaluated=True)),
                    "alias": f"m{i}"} for i, m in enumerate(measures)]
        types = await self.engine.planned_column_types({"population": dataset.name, "metrics": metrics},
                                                       data_source=dataset.data_source)
        return {m: t.value for m, t in zip(measures, types) if t is not None}


def _aggregate_valued(key: Any) -> bool:
    """Whether bound ``key`` aggregates over the query's groups: an aggregation with no partition of its own, a
    transform, or a window over one."""
    return any(isinstance(k, TransformKey) or (isinstance(k, AggregateKey) and k.written_grain is None)
               for k in walk_value_keys(key))


def _fields(dataset: SlayerDataset, *, datasets: Mapping[str, SlayerDataset]) -> List[str]:
    """The dataset's field names; a query-backed dataset's are its final stage's columns (read over ``datasets``), a
    set query's its first input's."""
    if not dataset.source_queries:
        return [f.name for f in dataset.fields]
    outputs = final_stage_names(dataset.source_queries, datasets=datasets, data_source=dataset.data_source).outputs
    return list(dict.fromkeys([*outputs, *(f.name for f in dataset.declared_fields)]))


def _listed(field: DatasetField, *, dataset: SlayerDataset) -> CatalogField:
    return CatalogField(name=field.name, datatype=field.datatype.value if field.datatype else None, label=field.label,
                        description=field.description, hidden=field.hidden,
                        primary_key=field.name in dataset.primary_key)


def _traversal(dataset: SlayerDataset, *, model: str, targets: Mapping[str, str],
               datasets: Mapping[str, SlayerDataset]) -> List[CatalogRelationship]:
    """Each declared relationship incident to ``dataset`` among ``datasets``, from either end, as the engine follows
    it: its pairs and cardinality oriented from ``dataset``."""
    with unobserved():
        edges = neighbors(dataset=dataset, datasets_by_name=dict(datasets))
    return [CatalogRelationship(
        name=e.name or e.to, to=e.to, model=targets.get(e.to, model), from_columns=[s for s, _ in e.column_pairs],
        to_columns=[t for _, t in e.column_pairs], cardinality=e.cardinality.value if e.cardinality else None,
        named=e.name is not None)
        for e in edges if e.product is None and e.lateral is None and e.to != TIME_SPINE_DATASET]


def catalog_dataset(dataset: SlayerDataset, *, model: str, data_source: str, model_metrics: Sequence[str] = (),
                    targets: Optional[Mapping[str, str]] = None,
                    datasets: Optional[Mapping[str, SlayerDataset]] = None) -> CatalogDataset:
    """``dataset`` of semantic model ``model`` as a relation; ``targets`` names the model of each dataset one of its
    relationships reaches (``model`` itself where it names none)."""
    relationships = dataset.relationships or []
    traversal = _traversal(dataset, model=model, targets=targets or {}, datasets=datasets or {})
    return CatalogDataset(
        traversal=traversal,
        model=model, name=dataset.name, data_source=data_source, fields=_fields(dataset, datasets=datasets or {}),
        listed=[_listed(f, dataset=dataset) for f in dataset.fields], description=dataset.description,
        hidden=dataset.hidden, view=dataset.source_query() is not None,
        relationships=[CatalogRelationship(
            name=r.name or r.to, to=r.to, model=(targets or {}).get(r.to, model), from_columns=list(r.from_columns),
            to_columns=list(r.to_columns), cardinality=r.cardinality.value if r.cardinality else None,
            description=r.description) for r in relationships],
        types={f.name: CAST_TYPES[f.datatype] for f in dataset.fields if f.datatype is not None
               and f.datatype in CAST_TYPES},
        measures=[CatalogMeasure(name=m.name, expression=portable_text(m.expression), label=m.label,
                                 description=m.description, datatype=m.datatype.value if m.datatype else None,
                                 hidden=m.hidden)
                  for m in dataset.metrics or []],
        paths=list(dict.fromkeys([*(r.to for r in relationships), *(r.name for r in relationships if r.name),
                                  *(n for e in traversal for n in (e.to, e.name))])),
        model_metrics=list(model_metrics),
    )


#: Receives the native query objects a statement converts to, before they run.
Observer = Callable[[List[Dict[str, Any]]], None]
_observer: ContextVar[Optional[Observer]] = ContextVar("slayer_sql_observer", default=None)
_placing: ContextVar[bool] = ContextVar("slayer_sql_placing", default=False)


def restates_warnings() -> bool:
    """Whether a statement being run raises its absent-value and whole-list warnings itself, in its terms."""
    return _placing.get()


@contextlib.contextmanager
def _restating_warnings() -> Generator[None]:
    token = _placing.set(True)
    try:
        yield
    finally:
        _placing.reset(token)


@contextlib.contextmanager
def observing(observe: Observer) -> Generator[None]:
    """Within the block, every statement run hands ``observe`` its native queries (a surface's usage reporting)."""
    token = _observer.set(observe)
    try:
        yield
    finally:
        _observer.reset(token)


async def _read(text: str, defaults: Mapping[str, str], *, resolver: CatalogResolver,
                data_source: Optional[str]) -> SqlQuery | SqlDescribe:
    """Statement ``text``, its outermost query read as though its settings carried each of ``defaults`` it does not
    carry itself; a keyword where a relation name stands refused with its suggestion over ``resolver``."""
    try:
        statement = parse_statement(text)
    except SlayerSqlSyntaxError as error:
        raise await suggested_syntax_error(error, resolver=resolver, data_source=data_source) from None
    return with_defaults(statement, defaults) if isinstance(statement, SqlQuery) and defaults else statement


async def convert(engine: "SlayerQueryEngine", text: str, *, conformance: Any, data_source: Optional[str],
                  parameters: Optional[Sequence[Any]] = None, unbound: bool = False,
                  catalog: Optional[CatalogResolver] = None, defaults: Optional[Mapping[str, str]] = None,
                  variables: Optional[Mapping[str, Any]] = None) -> Conversion:
    """``text`` read, its positional placeholders bound to ``parameters`` (read as NULL when ``unbound``) and
    lowered under ``conformance`` and the session ``defaults``, its names resolved in ``catalog`` (the engine's
    storage when none is given); refused with a ``SlayerSqlError`` before any database is read. A deprecated
    conformance spelling adds its warning to the conversion's."""
    chosen = parse_sql_conformance(conformance)
    deprecated = chosen.warnings()  # emitted before the statement is read, so a refused statement reports it too
    resolver = catalog if catalog is not None else StorageCatalog(engine.storage, engine=engine)
    statement = await _read(text, defaults or {}, resolver=resolver, data_source=data_source)
    statement = unbound_positionals(statement) if unbound else bind_positionals(statement, parameters)
    with _typed_values():
        conversion = await convert_statement(statement, resolver=resolver, conformance=chosen.conformance,
                                             data_source=data_source, variables=dict(variables or {}))
    if not deprecated:
        return conversion
    return conversion.model_copy(update={"warnings": [*conversion.warnings, *deprecated]})


class StoredStatement(BaseModel):
    """A statement as a save stores it: its text as given, and the JSON queries it converts to, stages first."""

    text: str
    queries: List[Dict[str, Any]]


#: A statement read as it is stored.
StatementQueries = Callable[[str], Awaitable[StoredStatement]]


async def stored_queries(engine: "SlayerQueryEngine", text: str) -> StoredStatement:
    """Statement ``text`` as it is stored; a positional parameter is refused, as a stored query has no value for it."""
    conversion = await convert(engine, text, conformance=Conformance.SLAYER, data_source=None, unbound=True)
    numbers = sorted({u.number for u in positional_uses(parse_statement(text))})
    if numbers:
        raise UnstorableStatementError(reason=(
            f"the positional parameter ${numbers[0]} has no value where the statement is stored; write the value "
            "into the statement, or use a {name} variable. The statement can still be run with `parameters`"))
    return StoredStatement(text=text, queries=[dict(q) for q in conversion.queries])


async def dataset_input(engine: "SlayerQueryEngine", data: Mapping[str, Any]) -> Dict[str, Any]:
    """A dataset's input ``data``, a statement given as ``source_queries`` (or as ``source_statement`` alone) read as
    the stages it stores as, its text as ``source_statement``."""
    given, text = data.get("source_queries"), data.get("source_statement")
    if isinstance(given, str):
        if text is not None and text != given:
            raise StatementMismatchError(dataset=str(data.get("name")), reason=(
                "source_statement differs from the statement given as source_queries; give the statement once"))
        text = given
    elif given is not None or not isinstance(text, str):
        return dict(data)
    stored = await stored_queries(engine, text)
    return {**data, "source_queries": stored.queries, "source_statement": stored.text}


def statement_queries(engine: "SlayerQueryEngine") -> StatementQueries:
    """``stored_queries`` over ``engine``, for the services that take a statement where they take a query."""
    async def read(text: str) -> StoredStatement:
        return await stored_queries(engine, text)

    return read


async def memory_query(storage: "StorageBackend", query: SlayerQuery, *,
                       deprecations_out: Optional[List[Any]] = None) -> SlayerQuery:
    """A memory's ``query`` as a save stores it."""
    [stored] = await qualified_input([query], storage=storage, data_source=None,
                                     deprecations_out=[] if deprecations_out is None else deprecations_out)
    return stored


async def as_stored(engine: "SlayerQueryEngine", queries: Sequence[Any], *, dataset: Optional[str],
                    data_source: Optional[str]) -> List[Any]:
    """``queries`` as a save stores them: dataset ``dataset``'s stages, read in ``data_source``, else a memory's query."""
    entries = [query_list_entry(q) for q in queries]
    if dataset is None:
        return [await memory_query(engine.storage, q) if isinstance(q, SlayerQuery) else q for q in entries]
    return await engine.stored_stages(entries, name=dataset, data_source=data_source)


def _dumped(queries: Sequence[Any]) -> List[Dict[str, Any]]:
    return [q.model_dump(mode="json") for q in queries]


async def statement_mismatch(engine: "SlayerQueryEngine", text: str, stored: Sequence[Any], *,
                             dataset: Optional[str], data_source: Optional[str]) -> Optional[str]:
    """Why stored ``text`` does not stand for its ``stored`` queries (``as_stored``'s arguments): it no longer
    converts, with its error, or it converts to a different query; ``None`` when it stands for them."""
    try:
        fresh = await as_stored(engine, (await stored_queries(engine, text)).queries, dataset=dataset,
                                data_source=data_source)
    except (ValueError, LookupError) as error:  # a SlayerError included
        return f"no longer converts: {error}"
    try:
        held = await as_stored(engine, stored, dataset=dataset, data_source=data_source)
    except (ValueError, LookupError):
        held = [query_list_entry(q) for q in stored]
    return None if _renamed_alike(held=_dumped(held), fresh=_dumped(fresh)) else "converts to a different query"


#: A native query's entry lists, each entry naming one column of its stage.
_ENTRY_LISTS = ("dimensions", "time_dimensions", "metrics")


class _Renaming(BaseModel):
    """How ``held`` queries become ``fresh`` ones: each stage's new name, and each stage's columns' (by new name)."""

    stages: Dict[str, str]
    columns: Dict[str, Dict[str, str]]

    def stage(self, name: str) -> str:
        return self.stages[name] if name in self.stages else name

    def column(self, relation: Optional[str], name: str) -> str:
        return self.columns.get(relation or "", {}).get(name, name)


def _renamed_alike(held: List[Dict[str, Any]], fresh: List[Dict[str, Any]]) -> bool:
    """Whether ``held`` becomes ``fresh`` by renaming its stages, and each stage's columns, one to one."""
    if held == fresh:
        return True
    if len(held) != len(fresh):
        return False
    stages = {h["name"]: f["name"] for h, f in zip(held, fresh) if h.get("name") and f.get("name")}
    columns: Dict[str, Dict[str, str]] = {}
    for h, f in zip(held, fresh):
        if not f.get("name"):
            continue
        if "inputs" in f:
            columns[f["name"]] = columns.get(f["inputs"][0], {}) if f["inputs"] else {}
            continue
        columns[f["name"]] = {he["alias"]: fe["alias"] for listed in _ENTRY_LISTS
                              for he, fe in zip(h.get(listed) or [], f.get(listed) or [])
                              if _aliased(he) and _aliased(fe)}
    if not all(_one_to_one(m) for m in (stages, *columns.values())):
        return False
    renaming = _Renaming(stages=stages, columns=columns)
    return all(_alike(held=h, fresh=f, renaming=renaming, query=f, path=()) for h, f in zip(held, fresh))


def _aliased(entry: Any) -> bool:
    return isinstance(entry, dict) and entry.get("alias") is not None


def _one_to_one(mapping: Mapping[str, str]) -> bool:
    return len(set(mapping.values())) == len(mapping)


#: The keys whose string values are native expressions, which may name a stage or a stage column.
_EXPRESSION_KEYS = frozenset({*_ENTRY_LISTS, "field", "metric", "filters", "main_time_dimension", "raw_expression",
                              "on", "unnest", "using", "order"})


def _alike(held: Any, fresh: Any, *, renaming: _Renaming, query: Dict[str, Any], path: tuple[str, ...]) -> bool:
    """Whether ``held``, at ``path`` of a query that becomes ``query``, becomes ``fresh`` under ``renaming``."""
    if isinstance(held, dict) and isinstance(fresh, dict):
        return held.keys() == fresh.keys() and all(
            _alike(held=held[k], fresh=fresh[k], renaming=renaming, query=query, path=(*path, k)) for k in held)
    if isinstance(held, list) and isinstance(fresh, list):
        return len(held) == len(fresh) and all(
            _alike(held=h, fresh=f, renaming=renaming, query=query, path=path) for h, f in zip(held, fresh))
    if not isinstance(held, str) or not isinstance(fresh, str) or path[:1] == ("variables",):
        return held == fresh
    if path[-1:] in (("name",), ("inputs",), ("dataset",)) or path == ("population",):
        return renaming.stage(held) == fresh
    if path[-1:] == ("alias",) and path[0] in _ENTRY_LISTS and query.get("name"):
        return renaming.column(relation=query["name"], name=held) == fresh
    if path[-1:] and path[-1] in _EXPRESSION_KEYS:
        return _expression_alike(held=held, fresh=fresh, renaming=renaming, query=query)
    return held == fresh


def _expression_alike(held: str, fresh: str, *, renaming: _Renaming, query: Dict[str, Any]) -> bool:
    """Whether native expression ``held`` reads as ``fresh`` once each stage and stage column it names is renamed."""
    try:
        held_tree, fresh_tree = parse_expr(held), parse_expr(fresh)
    except ValueError:
        return held == fresh
    relations = _relations(query.get("population"), into={})
    own = _own_relation(query)

    def renamed(ref: Any) -> Any:
        if isinstance(ref, Ref):
            return ref.model_copy(update={"name": renaming.column(relation=own, name=ref.name)})
        head = renaming.stage(ref.parts[0])
        if len(ref.parts) != 2:
            return ref.model_copy(update={"parts": (head, *ref.parts[1:])})
        leaf = renaming.column(relation=relations[head] if head in relations else head, name=ref.parts[1])
        return ref.model_copy(update={"parts": (head, leaf), "quoted_parts": (ref.quoted_at(0), False)})
    return canonical_metric_text(map_refs(node=held_tree, fn=renamed)) == canonical_metric_text(fresh_tree)


def _own_relation(query: Dict[str, Any]) -> Optional[str]:
    """The relation a bare reference of ``query`` reads: its population stage, else a set query's first input."""
    population = query.get("population")
    if isinstance(population, str):
        return population
    if query.get("inputs"):
        return query["inputs"][0]
    return query.get("name")


def _relations(population: Any, *, into: Dict[str, str]) -> Dict[str, str]:
    """Each alias of joined ``population`` (a nested one's included), by the dataset it reads."""
    if not isinstance(population, dict):
        return into
    if population.get("alias") and isinstance(population.get("dataset"), str):
        into[population["alias"]] = population["dataset"]
    for step in population.get("joins") or []:
        if isinstance(step.get("relation"), dict):
            _relations(step["relation"], into=into)
        elif step.get("alias") and isinstance(step.get("dataset"), str):
            into[step["alias"]] = step["dataset"]
    return into


def statement_warning(*, entity: str, reason: str) -> str:
    """The one-line warning for a stored statement of ``entity`` that does not stand for its stored query."""
    reason = "; ".join(line.strip() for line in reason.splitlines() if line.strip())
    return (f"{entity}: its stored statement {reason}. The stored query is what runs; save the statement again to "
            "store the query it converts to.")


async def checked_statement(engine: "SlayerQueryEngine", dataset: SlayerDataset) -> None:
    """Refuse a save of ``dataset`` whose ``source_statement`` does not convert to its (stored) ``source_queries``."""
    if dataset.source_statement is None or not dataset.source_queries:
        return
    reason = await statement_mismatch(engine, dataset.source_statement, dataset.source_queries, dataset=dataset.name,
                                      data_source=dataset.data_source)
    if reason is not None:
        raise StatementMismatchError(dataset=dataset.name, reason=(
            f"source_statement {reason} and does not stand for source_queries; remove source_statement to keep the "
            "JSON query, or give the statement alone to store the query it converts to"))


def printed_statement(query_or_stages: Any) -> Optional[str]:
    """A stored query or stage list as the one SLayer SQL statement it prints as; ``None`` when it does not print."""
    try:
        return to_slayer_sql(query_or_stages)
    except ValueError:  # a SlayerSqlError included
        return None


async def printed_on(engine: "SlayerQueryEngine", query_or_stages: Any) -> Optional[str]:
    """``printed_statement``, the names ``FROM`` would capture written out over ``engine``'s catalog."""
    try:
        return await to_slayer_sql(query_or_stages, catalog=StorageCatalog(engine.storage, engine=engine))
    except ValueError:  # a SlayerSqlError included
        return None


@contextlib.contextmanager
def _typed_values() -> Generator[None]:
    """A value the native query refuses (pydantic's ``ValidationError``) raised as ``SlayerSqlValueError``."""
    try:
        yield
    except ValidationError as error:
        raise SlayerSqlValueError.of(error) from None


@contextlib.contextmanager
def _refused_in_sql(conversion: Conversion) -> Generator[None]:
    """A refusal of ``conversion``'s native queries raised placed and fixed in the statement's terms."""
    try:
        yield
    except QueryTypeError as error:
        raise in_sql(error, conversion).with_traceback(error.__traceback__) from None
    except SlayerError as error:
        raise respelled(error, conversion).with_traceback(error.__traceback__) from None


async def _typed(engine: "SlayerQueryEngine", conversion: Conversion, *, data_source: Optional[str]) -> List[OutputColumn]:
    """``conversion``'s result columns, each with the datatype the final query's output has as a stage."""
    if conversion.rows is not None:
        return conversion.columns
    with _typed_values(), _refused_in_sql(conversion):
        types = await engine.planned_column_types(_engine_queries(conversion, conversion.queries),
                                                  data_source=conversion.data_source or data_source)
    return [c.model_copy(update={"datatype": types[c.position]}) for c in conversion.columns]


async def describe_slayer_sql(engine: "SlayerQueryEngine", text: str, *, data_source: Optional[str],
                              conformance: Any, catalog: Optional[CatalogResolver] = None,
                              parameter_types: Sequence[Optional[DataType]] = (),
                              defaults: Optional[Mapping[str, str]] = None) -> List[OutputColumn]:
    """Statement ``text``'s result columns, typed; no database is read and no part of the statement runs. An unbound
    positional placeholder is read as a NULL of its type: the one in ``parameter_types``, else the one the
    statement gives it, else text."""
    chosen = parse_sql_conformance(conformance).conformance
    resolver = catalog if catalog is not None else StorageCatalog(engine.storage, engine=engine)
    statement = await _read(text, defaults or {}, resolver=resolver, data_source=data_source)
    inferred = await _parameter_types(engine, statement, resolver=resolver, conformance=chosen, data_source=data_source)
    types = [given or found or DataType.STRING for given, found in zip(
        [*parameter_types, *[None] * len(inferred)], inferred)]
    with _typed_values():
        conversion = await convert_statement(
            unbound_positionals(statement, [CAST_TYPES.get(t) for t in types]), resolver=resolver, conformance=chosen,
            data_source=data_source)
    return await _typed(engine, conversion, data_source=data_source)


async def describe_slayer_sql_parameters(engine: "SlayerQueryEngine", text: str, *, data_source: Optional[str],
                                         conformance: Any, catalog: Optional[CatalogResolver] = None,
                                         defaults: Optional[Mapping[str, str]] = None) -> List[Optional[DataType]]:
    """The datatype of each positional placeholder of ``text``, in order: an integer for a row count, else the type
    of the value it is compared or combined with; ``None`` where the statement gives it none."""
    chosen = parse_sql_conformance(conformance).conformance
    resolver = catalog if catalog is not None else StorageCatalog(engine.storage, engine=engine)
    statement = await _read(text, defaults or {}, resolver=resolver, data_source=data_source)
    return await _parameter_types(engine, statement, resolver=resolver, conformance=chosen, data_source=data_source)


async def _parameter_types(engine: "SlayerQueryEngine", statement: Any, *, resolver: CatalogResolver, conformance: Any,
                           data_source: Optional[str]) -> List[Optional[DataType]]:
    chosen = conformance
    uses = positional_uses(statement)
    types: List[Optional[DataType]] = [None] * max((u.number for u in uses), default=0)
    for use in uses:
        if types[use.number - 1] is not None:
            continue
        if use.count:
            types[use.number - 1] = DataType.INTEGER
            continue
        probe = use.probe()
        if probe is None:
            continue
        try:
            conversion = await convert_statement(unbound_positionals(probe), resolver=resolver, conformance=chosen,
                                                 data_source=data_source)
            types[use.number - 1] = (await _typed(engine, conversion, data_source=data_source))[0].datatype
        except ValueError:  # SlayerError included: the operand does not stand alone, the placeholder stays untyped
            continue
    return types


async def _check_guards(engine: "SlayerQueryEngine", conversion: Conversion, *, variables: Optional[Dict[str, Any]],
                        data_source: Optional[str]) -> None:
    """Fail when a scalar subquery returns more than one row for a row its statement keeps, before any row returns."""
    for guard in conversion.guards:
        with _typed_values(), _refused_in_sql(conversion):
            checked = await engine.execute(_engine_queries(conversion, guard.queries), variables=variables,
                                           data_source=data_source)
        largest = checked.data[0].get("n") if checked.data else None
        if largest is not None and largest > 1:
            raise SubqueryCardinalityError(construct=guard.subquery)


def _capped(conversion: Conversion, row_cap: Optional[int]) -> Optional[int]:
    """The cap ``conversion``'s rows take: ``row_cap`` unless its final query sets its own row limit."""
    if row_cap is None or conversion.rows is not None:
        return row_cap
    return None if conversion.queries[-1].get("limit") is not None else row_cap


def _limited(conversion: Conversion, cap: Optional[int]) -> List[Dict[str, Any]]:
    """``conversion``'s queries, the final one limited to ``cap + 1`` rows so a cut is seen without reading more."""
    queries = list(conversion.queries)
    if cap is not None:
        queries[-1] = {**queries[-1], "limit": cap + 1}
    return queries


def _cut(response: "SlayerResponse", cap: Optional[int], *, uncut: bool) -> "SlayerResponse":
    """``response`` cut to ``cap`` rows, a cut carrying the truncation warning; ``uncut`` (a dry run, an explain plan)
    is never cut."""
    if cap is None or uncut or len(response.data) <= cap:
        return response
    warning = ResponseTruncationWarning(returned_rows=cap, hint="add a LIMIT to the statement for more rows")
    return response.model_copy(update={"data": response.data[:cap], "rows": response.rows[:cap],
                                       "warnings": [*response.warnings, warning]})


async def execute_slayer_sql(engine: "SlayerQueryEngine", text: str, *, variables: Optional[Dict[str, Any]],
                             parameters: Optional[Sequence[Any]], dry_run: bool, explain: bool,
                             data_source: Optional[str], conformance: Any,
                             catalog: Optional[CatalogResolver] = None,
                             observe: Optional[Observer] = None, defaults: Optional[Mapping[str, str]] = None,
                             row_cap: Optional[int] = None) -> "SlayerResponse":
    """Run statement ``text`` as its native query; the response carries the statement's result columns. Its names
    resolve in ``catalog`` (the engine's storage when none is given), ``observe`` (else the ``observing`` one) is
    handed the native queries before they run, and ``row_cap`` bounds the rows of a statement whose final query sets no row limit."""
    conversion = await convert(engine, text, conformance=conformance, data_source=data_source, parameters=parameters,
                               catalog=catalog, defaults=defaults, variables=variables)
    cap = _capped(conversion, row_cap)
    if conversion.rows is not None:
        answered = engine.rows_response(conversion.rows, columns={
            c.name: c.datatype or DataType.STRING for c in conversion.columns})
        if conversion.warnings:
            answered = answered.model_copy(update={"warnings": [*answered.warnings, *conversion.warnings]})
        return _cut(answered, cap, uncut=dry_run or explain)
    limited = _limited(conversion, cap)
    observer = observe or _observer.get()
    if observer is not None:
        observer(list(limited))
    source = conversion.data_source or data_source
    with _restating_warnings():
        if not (dry_run or explain):
            await _check_guards(engine, conversion, variables=variables, data_source=source)
        with _typed_values(), _refused_in_sql(conversion):
            queries = _engine_queries(conversion, limited)
            response = await engine.execute(queries, variables=variables, dry_run=dry_run, explain=explain,
                                            data_source=source)
    placed = [warning_in_sql(w, conversion) for w in response.warnings]
    for w in placed:
        if isinstance(w, AbsentValueWarning):
            _python_warnings.warn(SlayerAbsentValueWarning(w), stacklevel=outside_stacklevel())
        elif isinstance(w, WholeListWarning):
            _python_warnings.warn(SlayerWholeListWarning(w), stacklevel=outside_stacklevel())
    response = response.model_copy(update={"warnings": [*placed, *conversion.warnings]})
    if explain:
        return response
    return _cut(await _renamed(engine, conversion, response, data_source=data_source), cap, uncut=dry_run)


def _engine_queries(conversion: Conversion, entries: Sequence[Dict[str, Any]]) -> List[SlayerQuery | dict]:
    """``entries``, native queries of ``conversion``, as the engine runs them: each query object reading its
    placeholders as statement values, a stage with the written name of each column given a generated one; every
    other entry as it is."""
    out: List[SlayerQuery | dict] = []
    with one_document():
        for entry in entries:
            if "operation" in entry:
                out.append(entry)
                continue
            query = SlayerQuery.model_validate(entry)
            setattr(query, STATEMENT_VALUES_KEY, True)
            setattr(query, ADDED_NAMES_KEY, conversion.added_names(entry))
            setattr(query, WRITTEN_NAMES_KEY, dict(conversion.written_names.get(entry.get("name") or "", {})))
            out.append(query)
    return out


async def _renamed(engine: "SlayerQueryEngine", conversion: Conversion, response: "SlayerResponse", *,
                   data_source: Optional[str]) -> "SlayerResponse":
    """``response`` of the native queries, its columns, rows, attributes and types named as the statement's."""
    columns = [c.name for c in conversion.columns]
    native = list(response.columns or [])
    keys = {c.name: native[c.position] for c in conversion.columns}
    data = [{c.name: row.get(keys[c.name]) for c in conversion.columns} for row in response.data]
    meta = response.attributes
    by_key = {**meta.dimensions, **meta.metrics}

    def renamed(*, metric: bool) -> Dict[str, Any]:
        return {c.name: by_key[keys[c.name]] for c in conversion.columns if c.metric is metric and keys[c.name] in by_key}

    attributes = meta.model_copy(update={"dimensions": renamed(metric=False), "metrics": renamed(metric=True)})
    if all(keys[c.name] in response.column_types for c in conversion.columns):
        types = {c.name: response.column_types[keys[c.name]] for c in conversion.columns}
    else:  # an engine whose ``execute`` reports no types: the statement's columns are typed as described
        types = {c.name: c.datatype for c in await _typed(engine, conversion, data_source=data_source)
                 if c.datatype is not None}
    return response.model_copy(update={"data": data, "columns": columns, "attributes": attributes,
                                       "column_types": types,
                                       "measure_columns": [c.name for c in conversion.columns if c.measure]})
