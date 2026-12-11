"""Stage-backed datasets as population inference reads them: each stage read statically, then built by the one
stage-to-dataset builder binding uses (engine P5)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import AbstractSet, Dict, FrozenSet, List, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.enums import DataType
from slayer.core.errors import AmbiguousReferenceError
from slayer.core.keys import FieldKey
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.names import match_name
from slayer.core.query import FieldRef, SlayerQuery
from slayer.core.scope import StageDisplay, StageField, StageSchema
from slayer.engine.extensions import Respell, extension_fields, stage_grain_names, stage_output_names, stage_view
from slayer.engine.stage_edges import inherited_edges, pass_through
from slayer.engine.stage_ordering import set_stand_ins
from slayer.ir.source_bundle import dataset_from_stage_schema

__all__ = ["SiblingStage", "read_stage", "sibling_stand_in", "with_query_backed"]

#: A pass-through output: ``(output, route, field)``.
_Pass = Tuple[str, Tuple[str, ...], str]


class SiblingStage(BaseModel):
    """A sibling stage as written: its identity, its query, and the sibling stages it is written over (``named``;
    ``sets`` the set queries' identities, ``displays`` identities → names, ``naming`` the datasets its populations' names
    are read over); read once the datasets are known."""

    model_config = ConfigDict(frozen=True)

    identity: str
    stage: Optional[SlayerQuery] = None
    named: Dict[str, SlayerQuery] = Field(default_factory=dict)
    displays: Dict[str, str] = Field(default_factory=dict)
    sets: FrozenSet[str] = frozenset()
    naming: Dict[str, SlayerDataset] = Field(default_factory=dict)


class _Reading(BaseModel):
    """A stage read: its outputs and grain (``None``: raw rows or a set query) in their declared spelling, and the
    stored dataset it reads (in ``datasets``, its reader's extensions applied) with the outputs passing a field of it
    through, for the edges it inherits."""

    outputs: Tuple[str, ...] = ()
    grain: Optional[Tuple[str, ...]] = None
    root: Optional[SlayerDataset] = None
    datasets: Dict[str, SlayerDataset] = Field(default_factory=dict)
    passes: Tuple[_Pass, ...] = ()


def read_stage(
    identity: str, *, stage: Optional[SlayerQuery], named: Mapping[str, SlayerQuery], displays: Mapping[str, str],
    sets: AbstractSet[str] = frozenset(), naming: Optional[Mapping[str, SlayerDataset]] = None,
) -> SiblingStage:
    """Stage ``stage`` as inference holds it until its datasets are known."""
    return SiblingStage(identity=identity, stage=stage, named=dict(named), displays=dict(displays), sets=frozenset(sets),
                        naming=dict(naming or {}))


def _read(stage: SiblingStage, *, datasets: Dict[str, SlayerDataset]) -> _Reading:
    return _reading(stage.identity, query=stage.stage, sibling=stage, datasets=datasets, seen=frozenset())


def _reading(
    identity: str, *, query: Optional[SlayerQuery], sibling: SiblingStage, datasets: Dict[str, SlayerDataset],
    seen: FrozenSet[str],
) -> _Reading:
    """``query`` read through the sibling stages it is written over; its grain follows the compiled rule whatever its
    population."""
    if query is None:
        return _Reading(datasets=datasets)
    population = query.population if isinstance(query.population, str) else None
    producer = _reading(population, query=sibling.named[population], sibling=sibling, datasets=datasets,
                        seen=seen | {identity}) if population in sibling.named and population not in seen else None
    if population is not None and not (query.dimensions or query.time_dimensions or query.metrics):
        # A set query's stand-in: its first input's outputs.
        outputs = producer.outputs if producer is not None else ()
        grain = None if identity in sibling.sets or not query.distinct_dimension_values else ()
        return _Reading(outputs=outputs, grain=grain, datasets=datasets)
    root: Optional[SlayerDataset] = None
    if producer is not None:
        datasets, root = producer.datasets, producer.root
    elif population is not None and population not in sibling.named:
        if query.extensions:
            datasets, _ = stage_view(query, stored=datasets, hosts={})
        root = _dataset(population, datasets=datasets)
    head = sibling.displays.get(population, population) if population is not None else None
    respell = _respeller(head, producer=producer, root=None if producer is not None else root, datasets=datasets)
    named_query = _named_population(query, displays=sibling.displays)
    naming = {**sibling.naming, **datasets}
    try:
        outputs = tuple(stage_output_names(named_query, datasets=naming, respell=respell))
        grain = None if identity in sibling.sets or not query.distinct_dimension_values else tuple(
            stage_grain_names(named_query, datasets=naming, respell=respell))
    except ValueError:  # an unparseable entry is refused where it binds
        return _Reading(datasets=datasets)
    if head is None or root is None or not query.dimensions:
        return _Reading(outputs=outputs, grain=grain, datasets=datasets)
    return _Reading(outputs=outputs, grain=grain, root=root, datasets=datasets, passes=_passes(
        query, outputs=outputs, head=head, respell=respell, through=producer.passes if producer is not None else None))


def _dataset(name: str, *, datasets: Mapping[str, SlayerDataset]) -> Optional[SlayerDataset]:
    try:
        hit = match_name(name=name, declared=list(datasets), quoted=False)
    except AmbiguousReferenceError:
        return None  # the binder refuses it
    return datasets.get(hit) if hit is not None else None


def _respeller(
    head: Optional[str], *, producer: Optional[_Reading], root: Optional[SlayerDataset],
    datasets: Mapping[str, SlayerDataset],
) -> Respell:
    """A reference under ``head`` in the spelling its targets declare: a producer stage's outputs, or ``root``'s
    relationships and fields; as written when it reaches no target."""
    if head is None or (producer is None and root is None):
        return None

    def respell(ref: FieldRef) -> Tuple[str, ...]:
        parts, quoted = tuple(ref.parts), ref.quoted_parts
        try:
            if len(parts) < 2 or match_name(name=parts[0], declared=[head], quoted=quoted[0]) is None:
                return parts
            if producer is not None:
                hit = match_name(name=parts[1], declared=producer.outputs, quoted=quoted[1]) if len(parts) == 2 else None
                return (parts[0], hit) if hit is not None else parts
            assert root is not None
            return _declared_path(parts, quoted=quoted, root=root, datasets=datasets) or parts
        except AmbiguousReferenceError:
            return parts  # the binder refuses it

    return respell


def _declared_path(
    parts: Tuple[str, ...], *, quoted: Tuple[bool, ...], root: SlayerDataset, datasets: Mapping[str, SlayerDataset],
) -> Optional[Tuple[str, ...]]:
    """``parts`` (headed by ``root``) followed through ``root``'s relationships to a field, each in its declared
    spelling; ``None`` when they reach none."""
    current, out = root, [parts[0]]
    for hop, exact in zip(parts[1:-1], quoted[1:-1]):
        edges = {j.name or j.to: j for j in current.relationships}
        hit = match_name(name=hop, declared=list(edges), quoted=exact)
        if hit is None or (target := datasets.get(edges[hit].to)) is None:
            return None
        out.append(hit)
        current = target
    leaf = match_name(name=parts[-1], declared=[f.name for f in current.fields], quoted=quoted[-1])
    return (*out, leaf) if leaf is not None else None


def _named_population(stage: SlayerQuery, *, displays: Mapping[str, str]) -> SlayerQuery:
    """``stage`` with a sibling population spelled by its name, as the stage's items read it."""
    population = stage.population
    if isinstance(population, str) and population in displays:
        return stage.model_copy(update={"population": displays[population]})
    return stage


def _passes(
    stage: SlayerQuery, *, outputs: Sequence[str], head: str, respell: Respell, through: Optional[Sequence[_Pass]],
) -> Tuple[_Pass, ...]:
    """``stage``'s dimensions passing a stored field through, aliased or not: read under ``head``, or (``through``) a
    producer stage's output passing one through."""
    assert respell is not None
    produced = {output: (route, leaf) for output, route, leaf in through or ()}
    passes: List[_Pass] = []
    for output, dimension in zip(outputs, stage.dimensions or []):
        ref = dimension.ref
        if ref is None or len(ref.parts) < 2 or match_name(
                name=ref.parts[0], declared=[head], quoted=ref.quoted_parts[0]) is None:
            continue
        parts = respell(ref)
        if through is None:
            passes.append((output, tuple(parts[1:-1]), parts[-1]))
        elif len(parts) == 2 and parts[1] in produced:
            passes.append((output, *produced[parts[1]]))
    return tuple(passes)


def _schema(
    reading: _Reading, *, identity: str, fields: Sequence[Tuple[str, DataType]], display: Optional[str] = None,
) -> Optional[StageSchema]:
    """A stage's schema over ``fields``; ``None`` when its grain names a field it lacks."""
    root, datasets = reading.root if reading.passes else None, reading.datasets
    through = {output: (route, leaf) for output, route, leaf in reading.passes} if root is not None else {}
    outputs = [
        StageField(name=name, sql_alias=name, datatype=datatype, pass_through=pass_through(
            key=FieldKey(path=through[name][0], leaf=through[name][1]), root=root, datasets_by_name=datasets)
            if name in through else None)
        for name, datatype in fields
    ]
    if reading.grain is not None and not set(reading.grain) <= {name for name, _ in fields}:
        return None
    grain = list(reading.grain) if reading.grain is not None else None
    return StageSchema(
        relation_name=identity, display=StageDisplay(name=display) if display is not None else None,
        fields=outputs, grain=grain,
        inherited_edges=inherited_edges(fields=outputs, grain=grain, root=root, datasets_by_name=datasets))


def sibling_stand_in(
    stage: SiblingStage, *, name: str, query: SlayerQuery, datasets: Dict[str, SlayerDataset], data_source: str,
) -> SlayerDataset:
    """Sibling ``stage`` (spelled ``name``) as ``query`` reads it: its outputs and those its extension relationships
    name, each ``OPAQUE``, with its grain as a key and the edges it inherits."""
    reading = _read(stage, datasets=datasets)
    names = list(dict.fromkeys([*reading.outputs, *extension_fields(stage.identity, query=query)]))
    schema = _schema(reading, identity=stage.identity, fields=[(n, DataType.OPAQUE) for n in names], display=name)
    try:
        if schema is not None:
            return dataset_from_stage_schema(name=stage.identity, schema=schema, data_source=data_source)
    except ValueError:  # the binder refuses it
        pass
    return SlayerDataset.model_construct(
        name=stage.identity, data_source=data_source, fields=[DatasetField(name=n) for n in names]).with_spelling(name)


def with_query_backed(datasets: Mapping[str, SlayerDataset]) -> Dict[str, SlayerDataset]:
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
        out[name] = _query_backed(dataset, stage=stage, datasets=out)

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
    entries, sets = set_stand_ins(list(dataset.source_queries or []))
    named = {q.name: q for q in entries[:-1] if q.name}
    identities = {n for n in sets if n} | ({dataset.name} if None in sets else set())
    return read_stage(dataset.name, stage=entries[-1], named=named, displays={n: n for n in named}, sets=identities)


def _query_backed(dataset: SlayerDataset, *, stage: SiblingStage, datasets: Dict[str, SlayerDataset]) -> SlayerDataset:
    """``dataset`` as its final ``stage`` defines it; as stored when that cannot be read."""
    fields = [(f.name, f.datatype or DataType.OPAQUE) for f in dataset.fields]
    schema = _schema(_read(stage, datasets=datasets), identity=dataset.name, fields=fields)
    if schema is None:
        return dataset
    try:
        return dataset_from_stage_schema(name=dataset.name, schema=schema, data_source=dataset.data_source,
                                         saved=dataset)
    except ValueError:  # the binder refuses it
        return dataset
