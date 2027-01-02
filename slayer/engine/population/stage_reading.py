"""Stage-backed datasets as population inference reads them: each stage read statically, then built by the one
stage-to-dataset builder binding uses (engine P5)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import AbstractSet, Dict, FrozenSet, List, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict, Field, InstanceOf

from slayer.core.enums import DataType
from slayer.core.errors import AmbiguousRelationshipPathError
from slayer.core.errors import AmbiguousReferenceError, DatasetNotFoundError
from slayer.core.keys import FieldKey
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.names import match_name
from slayer.core.relationship_walker import follow
from slayer.core.query import FieldRef, SetQuery, SlayerQuery
from slayer.core.scope import StageDisplay, StageField, StageSchema
from slayer.engine.extensions import extension_fields, respelled, stage_entry_names, stage_view
from slayer.engine.stage_edges import inherited_edges, pass_through
from slayer.engine.stage_keys import key_basis
from slayer.engine.stage_ordering import set_stand_ins, stages_by_name
from slayer.engine.zone_state import output_time_zone, zoned_datatype
from slayer.ir.source_bundle import dataset_from_stage_schema
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type

__all__ = ["SiblingStage", "StageNames", "StageZones", "final_stage_names", "named_by_backing_query", "read_stage",
           "sibling_stand_in", "stage_names", "with_query_backed"]

#: A pass-through output: ``(output, route, field)``.
_Pass = Tuple[str, Tuple[str, ...], str]
#: A query-list entry as written.
_Entry = SlayerQuery | SetQuery


class StageNames(BaseModel):
    """A stage's output names as its compiled schema names them: per entry (positional), deduplicated, and its
    dimensions' and time dimensions'."""

    model_config = ConfigDict(frozen=True)

    entries: Tuple[str, ...] = ()
    outputs: Tuple[str, ...] = ()
    grain: Tuple[str, ...] = ()


class StageZones(BaseModel):
    """What the stages a statement reads convert timestamps by: the statement's zone (a stage's own wins), its
    datasource's default source zone and dialect, and the names its stage-backed datasets are read by."""

    model_config = ConfigDict(frozen=True)

    zone: Optional[str] = None
    datasource_zone: Optional[str] = None
    dialect: InstanceOf[SqlDialect] = Field(default_factory=lambda: dialect_for_ds_type(None))
    stages: FrozenSet[str] = frozenset()


class SiblingStage(BaseModel):
    """A sibling stage as written: its identity, its query, and the sibling stages it is written over (``named``;
    ``sets`` the set queries' identities, ``displays`` identities → names, ``naming`` the datasets its populations' names
    are read over); read once the datasets are known."""

    model_config = ConfigDict(frozen=True)

    identity: str
    stage: Optional[InstanceOf[SlayerQuery]] = None
    named: Dict[str, InstanceOf[SlayerQuery]] = Field(default_factory=dict)
    displays: Dict[str, str] = Field(default_factory=dict)
    sets: FrozenSet[str] = frozenset()
    naming: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)


class _Reading(BaseModel):
    """A stage read: its entries' names, outputs, keys and grain (``None``: raw rows or a set query) in their declared
    spelling, and the dataset it reads (a stored one, or its producer stage's as the builder builds it; in
    ``datasets``, the stage's extensions applied) with the outputs passing a field of it through, for the edges it
    inherits; ``failure`` when an entry, or a set query's first input, does not read."""

    entries: Tuple[str, ...] = ()
    outputs: Tuple[str, ...] = ()
    keys: Tuple[str, ...] = ()
    grain: Optional[Tuple[str, ...]] = None
    root: Optional[InstanceOf[SlayerDataset]] = None
    datasets: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)
    passes: Tuple[_Pass, ...] = ()
    zone: Optional[str] = None
    failure: Optional[InstanceOf[ValueError]] = None


def read_stage(
    identity: str, *, stage: Optional[SlayerQuery], named: Mapping[str, SlayerQuery], displays: Mapping[str, str],
    sets: AbstractSet[str] = frozenset(), naming: Optional[Mapping[str, SlayerDataset]] = None,
) -> SiblingStage:
    """Stage ``stage`` as inference holds it until its datasets are known."""
    return SiblingStage(identity=identity, stage=stage, named=dict(named), displays=dict(displays), sets=frozenset(sets),
                        naming=dict(naming or {}))


def _read(stage: SiblingStage, *, datasets: Dict[str, SlayerDataset], data_source: str, zones: StageZones,
          ) -> _Reading:
    return _reading(stage.identity, query=stage.stage, sibling=stage, datasets=datasets, data_source=data_source,
                    seen=frozenset(), zones=zones)


def _reading(
    identity: str, *, query: Optional[SlayerQuery], sibling: SiblingStage, datasets: Dict[str, SlayerDataset],
    data_source: str, seen: FrozenSet[str], zones: StageZones,
) -> _Reading:
    """``query`` read over the sibling stage it is written over, if any, in its zone; its grain follows the compiled
    rule whatever its population."""
    if query is None:
        return _Reading(datasets=datasets)
    population = query.population if isinstance(query.population, str) else None
    producer = _producer(population, sibling=sibling, datasets=datasets, data_source=data_source,
                         seen=seen | {identity}, zones=zones)
    keyed = identity not in sibling.sets and query.distinct_dimension_values
    if population is not None and not (query.dimensions or query.time_dimensions or query.metrics):
        return _stand_in(population, producer=producer, is_set=identity in sibling.sets, keyed=keyed,
                         datasets=datasets)
    datasets, root = _source(query, population=population, producer=producer, sibling=sibling, datasets=datasets,
                             data_source=data_source, zones=zones)
    respell = _Respeller(head=sibling.displays.get(population, population), root=root, datasets=datasets) \
        if population is not None and root is not None else None
    try:
        entries = _entries(query, respell=respell, sibling=sibling, datasets=datasets)
    except ValueError as failure:  # an unparseable entry is refused where it binds
        return _Reading(datasets=datasets, failure=failure)
    width = len(query.dimensions or []) + len(query.time_dimensions or [])
    outputs, keys = tuple(dict.fromkeys(entries)), tuple(dict.fromkeys(_grain_entries(query, entries=entries[:width])))
    named = _Reading(entries=entries, outputs=outputs, keys=keys, grain=keys if keyed else None, datasets=datasets,
                     zone=query.time_zone or zones.zone)
    if respell is None or not query.dimensions:
        return named
    return named.model_copy(update={"root": root, "passes": _passes(query, entries=entries, respell=respell)})


def _grain_entries(query: SlayerQuery, *, entries: Sequence[str]) -> List[str]:
    """The entries naming ``query``'s grain: one per distinct dimension or time dimension, as its compiled schema
    names each slot once."""
    seen: Set[str] = set()
    out: List[str] = []
    items = [*(d.field for d in query.dimensions or []),
             *(f"{t.field}|{t.granularity}" for t in query.time_dimensions or [])]
    for entry, item in zip(entries, items):
        if item not in seen:
            seen.add(item)
            out.append(entry)
    return out


def _stand_in(
    population: str, *, producer: Optional[_Reading], is_set: bool, keyed: bool, datasets: Dict[str, SlayerDataset],
) -> _Reading:
    """A set query's stand-in: its first input's outputs; a set over no stage of its list fails."""
    outputs = producer.outputs if producer is not None else ()
    failure = None
    if is_set:
        failure = producer.failure if producer is not None else DatasetNotFoundError(population)
    return _Reading(entries=outputs, outputs=outputs, grain=() if keyed else None, datasets=datasets, failure=failure)


def _producer(
    population: Optional[str], *, sibling: SiblingStage, datasets: Dict[str, SlayerDataset], data_source: str,
    seen: FrozenSet[str], zones: StageZones,
) -> Optional[_Reading]:
    """The sibling stage ``population`` names, read; ``None`` for none, or on a cycle."""
    if population is None or population not in sibling.named or population in seen:
        return None
    return _reading(population, query=sibling.named[population], sibling=sibling, datasets=datasets,
                    data_source=data_source, seen=seen, zones=zones)


def _entries(
    query: SlayerQuery, *, respell: Optional[_Respeller], sibling: SiblingStage, datasets: Dict[str, SlayerDataset],
) -> Tuple[str, ...]:
    """Each of ``query``'s entries' output name."""
    named_query = _named_population(query, displays=sibling.displays)
    return tuple(stage_entry_names(named_query, datasets={**sibling.naming, **datasets}, respell=respell))


def _source(
    query: SlayerQuery, *, population: Optional[str], producer: Optional[_Reading], sibling: SiblingStage,
    datasets: Dict[str, SlayerDataset], data_source: str, zones: StageZones,
) -> Tuple[Dict[str, SlayerDataset], Optional[SlayerDataset]]:
    """The datasets ``query`` reads over, its producer stage built among them and its own extensions applied, and the
    one it reads."""
    if population is None or (producer is None and population in sibling.named):
        return datasets, None
    if producer is not None:
        datasets = {**datasets, population: _built(
            producer, identity=population, names=producer.outputs, display=sibling.displays.get(population),
            data_source=data_source, zones=zones)}
    if query.extensions:
        datasets, _ = stage_view(query, stored=datasets, hosts={})
    return datasets, datasets.get(population) if producer is not None else _dataset(population, datasets=datasets)


def _dataset(name: str, *, datasets: Mapping[str, SlayerDataset]) -> Optional[SlayerDataset]:
    try:
        hit = match_name(name=name, declared=list(datasets), quoted=False)
    except AmbiguousReferenceError:
        return None  # the binder refuses it
    return datasets.get(hit) if hit is not None else None


class _Respeller(BaseModel):
    """A reference under ``head`` in the spelling ``root``'s relationships and fields declare; as written when it
    reaches none of them."""

    head: str
    root: InstanceOf[SlayerDataset]
    datasets: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)

    def heads(self, ref: FieldRef) -> bool:
        """Whether ``ref`` reads a field under ``head``."""
        return len(ref.parts) >= 2 and match_name(
            name=ref.parts[0], declared=[self.head], quoted=ref.quoted_parts[0]) is not None

    def __call__(self, ref: FieldRef) -> Tuple[str, ...]:
        parts = tuple(ref.parts)
        try:
            if not self.heads(ref):
                return parts
            return _declared_path(parts, quoted=ref.quoted_parts, root=self.root, datasets=self.datasets) or parts
        except AmbiguousReferenceError:
            return parts  # the binder refuses it


def _declared_path(
    parts: Tuple[str, ...], *, quoted: Tuple[bool, ...], root: SlayerDataset, datasets: Mapping[str, SlayerDataset],
) -> Optional[Tuple[str, ...]]:
    """``parts`` (headed by ``root``) followed through ``root``'s relationships to a field or saved metric, each in its
    declared spelling; ``None`` when they reach none."""
    current, out = root, [parts[0]]
    for hop, exact in zip(parts[1:-1], quoted[1:-1]):
        edges = {j.name or j.to: j for j in current.relationships}
        hit = match_name(name=hop, declared=list(edges), quoted=exact)
        if hit is None or (target := datasets.get(edges[hit].to)) is None:
            return None
        out.append(hit)
        current = target
    declared = [*(f.name for f in current.fields), *(m.name for m in current.metrics if m.name)]
    leaf = match_name(name=parts[-1], declared=declared, quoted=quoted[-1])
    return (*out, leaf) if leaf is not None else None


def _named_population(stage: SlayerQuery, *, displays: Mapping[str, str]) -> SlayerQuery:
    """``stage`` with a sibling population spelled by its name, as the stage's items read it."""
    population = stage.population
    if isinstance(population, str) and population in displays:
        return stage.model_copy(update={"population": displays[population]})
    return stage


def _passes(stage: SlayerQuery, *, entries: Sequence[str], respell: _Respeller) -> Tuple[_Pass, ...]:
    """``stage``'s dimensions passing a field of the dataset it reads through, aliased or not, each named by its
    positional entry name."""
    passes: List[_Pass] = []
    for output, dimension in zip(entries, stage.dimensions or []):
        ref = dimension.ref
        if ref is not None and respell.heads(ref):
            parts = respell(ref)
            passes.append((output, tuple(parts[1:-1]), parts[-1]))
    return tuple(passes)


def _schema(
    reading: _Reading, *, identity: str, fields: Sequence[Tuple[str, DataType]], zones: StageZones,
    display: Optional[str] = None,
) -> Optional[StageSchema]:
    """A stage's schema over ``fields``; ``None`` when its grain names a field it lacks."""
    root, datasets = reading.root if reading.passes else None, reading.datasets
    through = {output: FieldKey(path=route, leaf=leaf) for output, route, leaf in reading.passes} \
        if root is not None else {}
    outputs = [StageField(name=name, sql_alias=name, datatype=datatype) if name not in through or root is None
               else _passing(name, datatype=datatype, key=through[name], root=root, datasets=datasets,
                             zone=reading.zone, zones=zones)
               for name, datatype in fields]
    if reading.grain is not None and not set(reading.grain) <= {name for name, _ in fields}:
        return None
    grain = list(reading.grain) if reading.grain is not None else None
    basis = key_basis(fields=outputs, root=root, datasets_by_name=datasets) if grain is None else None
    return StageSchema(
        relation_name=identity, display=StageDisplay(name=display) if display is not None else None,
        fields=outputs, grain=grain, key_basis=basis,
        inherited_edges=inherited_edges(fields=outputs, grain=grain, root=root, datasets_by_name=datasets,
                                        keys=[k.fields for k in basis.keys] if basis is not None else ()))


def _passing(name: str, *, datatype: DataType, key: FieldKey, root: SlayerDataset,
             datasets: Mapping[str, SlayerDataset], zone: Optional[str], zones: StageZones) -> StageField:
    """Output ``name`` of ``datatype`` passing ``root``'s ``key`` through; read from a timestamp, typed and in its zone
    state in ``zone``, as the compiled stage holds it."""
    passes = pass_through(key=key, root=root, datasets_by_name=dict(datasets))
    source = _passed_field(key, root=root, datasets=datasets)
    kind = source.datatype if source is not None else None
    if kind is None or kind not in (DataType.DATETIME, DataType.DATETIME_TZ):
        return StageField(name=name, sql_alias=name, datatype=datatype, pass_through=passes)
    state = output_time_zone(key, root=root, datasets_by_name=datasets, zone=zone,
                             datasource_zone=zones.datasource_zone, stages=zones.stages, dialect=zones.dialect)
    return StageField(name=name, sql_alias=name, datatype=zoned_datatype(kind, state=state), time_zone=state,
                      pass_through=passes)


def _output_type(name: str, *, reading: _Reading) -> DataType:
    """The type of output ``name``: the field it passes through's, else opaque."""
    route = next(((r, leaf) for output, r, leaf in reading.passes if output == name), None)
    field = None if route is None or reading.root is None else _passed_field(
        FieldKey(path=route[0], leaf=route[1]), root=reading.root, datasets=reading.datasets)
    return field.datatype if field is not None and field.datatype is not None else DataType.OPAQUE


def _passed_field(key: FieldKey, *, root: SlayerDataset, datasets: Mapping[str, SlayerDataset],
                  ) -> Optional[DatasetField]:
    """The field ``key`` reads from ``root``; ``None`` when it reads none."""
    try:
        chain = follow(root=root, path=key.path, datasets_by_name=dict(datasets))
    except AmbiguousRelationshipPathError:
        return None
    if chain is None:
        return None
    owner = datasets.get(chain[-1].to) if chain else root
    return owner.get_field(key.leaf) if owner is not None else None


def sibling_stand_in(
    stage: SiblingStage, *, name: str, query: SlayerQuery, datasets: Dict[str, SlayerDataset], data_source: str,
    zones: StageZones,
) -> SlayerDataset:
    """Sibling ``stage`` (spelled ``name``) as ``query`` reads it: its outputs and those its extension relationships
    name, each ``OPAQUE`` but a timestamp it passes through, with its grain as a key and the edges it inherits."""
    reading = _read(stage, datasets=datasets, data_source=data_source, zones=zones)
    return _built(reading, identity=stage.identity, display=name, data_source=data_source, zones=zones,
                  names=[*reading.outputs, *extension_fields(stage.identity, query=query)])


def _built(
    reading: _Reading, *, identity: str, names: Sequence[str], display: Optional[str], data_source: str,
    zones: StageZones,
) -> SlayerDataset:
    """A stage read as the builder builds it over ``names``, each ``OPAQUE`` but a timestamp it passes through; its
    bare fields when it cannot be."""
    names = list(dict.fromkeys(names))
    schema = _schema(reading, identity=identity, fields=[(n, DataType.OPAQUE) for n in names], display=display,
                     zones=zones)
    try:
        if schema is not None:
            return dataset_from_stage_schema(name=identity, schema=schema, data_source=data_source)
    except ValueError:  # the binder refuses it
        pass
    bare = SlayerDataset.model_construct(name=identity, data_source=data_source, fields=[DatasetField(name=n) for n in names])
    return bare.with_spelling(display) if display is not None else bare


def with_query_backed(datasets: Mapping[str, SlayerDataset], *, zones: StageZones) -> Dict[str, SlayerDataset]:
    """``datasets`` with each stored query-backed one read as its final stage defines it, over the query-backed
    datasets it reads read alike: its stored fields, its grain as a key, its saved and inherited edges."""
    out = dict(datasets)
    building: Set[str] = set()

    def build(name: str) -> None:
        dataset = datasets[name]
        building.add(name)
        stage = _final_stage(dataset)
        root = _root_name(stage)
        found = _dataset(root, datasets=datasets) if root is not None else None
        if found is not None and found.source_queries and found.name not in building:
            build(found.name)
        out[name] = _query_backed(dataset, stage=stage, datasets=out, zones=zones)

    for name, dataset in datasets.items():
        if dataset.source_queries and name not in building:
            build(name)
    return out


def _root_name(stage: SiblingStage) -> Optional[str]:
    """The population ``stage``'s producer chain ends at."""
    query, seen = stage.stage, {stage.identity}
    while query is not None and isinstance(query.population, str):
        if query.population not in stage.named:
            return query.population
        if query.population in seen:
            return None
        seen.add(query.population)
        query = stage.named[query.population]
    return None


def _final_stage(dataset: SlayerDataset) -> SiblingStage:
    """``dataset``'s final stage, as written."""
    return _written(dataset.name, queries=list(dataset.source_queries or []))


def _written(identity: str, *, queries: Sequence[_Entry], datasets: Sequence[str] = ()) -> SiblingStage:
    """The final entry of ``queries`` (``identity`` when unnamed) among the entries before it, each set query read as
    its stand-in and each population naming a stage, else one of ``datasets``, spelled as it is declared; raises
    ``ValueError`` on an empty list."""
    if not queries:
        raise ValueError("A query list needs at least one entry.")
    *_, final = queries
    identity = final.name or identity
    entries, sets = set_stand_ins(list(queries))
    *before, last = entries
    declared = [q.name for q in before if q.name]
    *before, last = [respelled(q, tiers=[declared, datasets]) for q in [*before, last]]
    named = {q.name: q for q in before if q.name}
    identities = {n for n in sets if n and n != final.name} | ({identity} if isinstance(final, SetQuery) else set())
    return read_stage(identity, stage=last, named=named, displays={n: n for n in named}, sets=identities)


def stage_names(
    stage: _Entry, *, among: Sequence[_Entry], datasets: Mapping[str, SlayerDataset], data_source: Optional[str],
) -> StageNames:
    """``stage``'s output names as its compiled schema names them, read over ``datasets`` and the stages ``among`` it
    may be written over, in ``data_source`` (``None``: the one of the dataset its stages read); raises ``ValueError``
    when it does not read."""
    return final_stage_names([*among, stage], datasets=datasets, data_source=data_source)


def final_stage_names(
    queries: Sequence[_Entry], *, datasets: Mapping[str, SlayerDataset], data_source: Optional[str],
) -> StageNames:
    """``stage_names`` of the final entry of ``queries``, among the entries before it."""
    stages_by_name(list(queries))
    final = _written("", queries=queries, datasets=list(datasets))
    reading = _read(final, datasets=dict(datasets), data_source=data_source or _read_source(final, datasets=datasets),
                    zones=StageZones())
    if reading.failure is not None:
        raise reading.failure
    return StageNames(entries=reading.entries, outputs=reading.outputs, grain=reading.keys)


def named_by_backing_query(dataset: SlayerDataset, *, datasets: Mapping[str, SlayerDataset]) -> SlayerDataset:
    """Query-backed ``dataset`` read by name as its backing query defines it: a field per output column, typed where
    stored, beside its declared fields; as stored when its final stage does not read."""
    if not dataset.source_queries:
        return dataset
    try:
        outputs = final_stage_names(dataset.source_queries, datasets=datasets, data_source=dataset.data_source).outputs
    except ValueError:  # its final stage does not read
        return dataset
    declared = dataset.declared_fields
    taken = {f.name for f in declared}
    stored = {f.name: f for f in dataset.output_columns}
    named = [stored.get(n, DatasetField(name=n, datatype=None)) for n in outputs if n not in taken]
    return dataset.model_copy(update={"fields": [*named, *declared]})


def _read_source(stage: SiblingStage, *, datasets: Mapping[str, SlayerDataset]) -> str:
    """The datasource of the dataset ``stage``'s producer chain reads; empty when it reads none."""
    root = _root_name(stage)
    found = _dataset(root, datasets=datasets) if root is not None else None
    return found.data_source if found is not None else ""


def _query_backed(dataset: SlayerDataset, *, stage: SiblingStage, datasets: Dict[str, SlayerDataset],
                  zones: StageZones) -> SlayerDataset:
    """``dataset`` as its final ``stage`` defines it, over its stored fields or, holding no output column, the outputs
    its final stage shows; as stored when that cannot be read."""
    reading = _read(stage, datasets=datasets, data_source=dataset.data_source, zones=zones)
    fields = [(f.name, f.datatype or DataType.OPAQUE) for f in dataset.fields]
    if dataset.awaits_fields and reading.failure is None:
        taken = {name for name, _ in fields}
        fields = [*((n, _output_type(n, reading=reading)) for n in reading.outputs if n not in taken), *fields]
    schema = _schema(reading, identity=dataset.name, fields=fields, zones=zones)
    if schema is None:
        return dataset
    try:
        return dataset_from_stage_schema(name=dataset.name, schema=schema, data_source=dataset.data_source,
                                         saved=dataset)
    except ValueError:  # the binder refuses it
        return dataset
