"""Stage-backed datasets as population inference reads them: each stage read statically, then built by the one
stage-to-dataset builder binding uses (engine P5)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import AbstractSet, Dict, FrozenSet, List, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.errors import AmbiguousReferenceError
from slayer.core.keys import FieldKey
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.names import match_name
from slayer.core.query import SlayerQuery
from slayer.core.scope import StageDisplay, StageField, StageSchema
from slayer.engine.extensions import extension_columns, stage_grain_names, stage_output_names
from slayer.engine.stage_edges import inherited_edges, pass_through
from slayer.engine.stage_ordering import set_stand_ins
from slayer.ir.source_bundle import dataset_from_stage_schema

__all__ = ["SiblingStage", "read_stage", "sibling_stand_in", "with_query_backed"]

#: A pass-through output: ``(column, route, field)``.
_Pass = Tuple[str, Tuple[str, ...], str]


class SiblingStage(BaseModel):
    """A stage read statically: its identity, its output columns, its grain (``None``: raw rows or a set query), and the
    stored dataset it reads with the outputs passing a field of it through, for the edges it inherits."""

    model_config = ConfigDict(frozen=True)

    identity: str
    columns: Tuple[str, ...] = ()
    population: Optional[str] = None
    passes: Tuple[_Pass, ...] = ()
    grain: Optional[Tuple[str, ...]] = None


def read_stage(
    identity: str, *, stage: Optional[SlayerQuery], named: Mapping[str, SlayerQuery], displays: Mapping[str, str],
    sets: AbstractSet[str] = frozenset(), seen: FrozenSet[str] = frozenset(),
) -> SiblingStage:
    """Stage ``stage`` read statically, through the sibling stages it is written over (``named``; ``sets`` the set
    queries' identities, ``displays`` identities → names); its grain follows the compiled rule whatever its population."""
    columns = _stage_columns(stage, named=named, displays=displays)
    grain = _grain(stage, displays=displays) if identity not in sets else None
    population = stage.population if stage is not None and isinstance(stage.population, str) else None
    plain = SiblingStage(identity=identity, columns=tuple(columns), grain=grain)
    if stage is None or population is None or not stage.dimensions:
        return plain
    through: Optional[Dict[str, Tuple[Tuple[str, ...], str]]] = None
    root, head = population, population
    if population in named:
        if stage.population_inferred or population in seen:
            return plain
        producer = read_stage(population, stage=named[population], named=named, displays=displays, sets=sets,
                              seen=seen | {identity})
        if producer.population is None:
            return plain
        through = {column: (route, leaf) for column, route, leaf in producer.passes}
        root, head = producer.population, displays.get(population, population)
    return plain.model_copy(update={
        "population": root, "passes": _passes(stage, columns=columns, head=head, through=through)})


def _grain(stage: Optional[SlayerQuery], *, displays: Mapping[str, str]) -> Optional[Tuple[str, ...]]:
    """The dimension and time-dimension columns of a distinct stage."""
    if stage is None or not stage.distinct_dimension_values:
        return None
    try:
        return tuple(stage_grain_names(_named_population(stage, displays=displays)))
    except ValueError:  # an unparseable entry is refused where it binds
        return None


def _named_population(stage: SlayerQuery, *, displays: Mapping[str, str]) -> SlayerQuery:
    """``stage`` with a sibling population spelled by its name, as the stage's items read it."""
    population = stage.population
    if isinstance(population, str) and population in displays:
        return stage.model_copy(update={"population": displays[population]})
    return stage


def _passes(
    stage: SlayerQuery, *, columns: Sequence[str], head: str, through: Optional[Mapping[str, Tuple[Tuple[str, ...], str]]],
) -> Tuple[_Pass, ...]:
    """``stage``'s dimensions passing a stored field through, aliased or not: read under ``head``, or (``through``) a
    producer stage's column passing one through."""
    passes: List[_Pass] = []
    for column, dimension in zip(columns, stage.dimensions or []):
        ref = dimension.ref
        if ref is None or len(ref.parts) < 2 or match_name(
                name=ref.parts[0], declared=[head], quoted=bool(ref.quoted and ref.quoted[0])) is None:
            continue
        if through is None:
            passes.append((column, tuple(ref.parts[1:-1]), ref.parts[-1]))
        elif len(ref.parts) == 2 and ref.parts[1] in through:
            passes.append((column, *through[ref.parts[1]]))
    return tuple(passes)


def _stage_columns(
    stage: Optional[SlayerQuery], *, named: Mapping[str, SlayerQuery], displays: Mapping[str, str],
) -> List[str]:
    """Stage ``stage``'s output columns; a set query's stand-in (no items) has its first input's."""
    seen: Set[int] = set()
    while stage is not None and id(stage) not in seen:
        seen.add(id(stage))
        population = stage.population
        if stage.dimensions or stage.time_dimensions or stage.metrics or not isinstance(population, str):
            try:
                return stage_output_names(_named_population(stage, displays=displays))
            except ValueError:  # an unparseable entry is refused where it binds
                return []
        stage = named.get(population)
    return []


def _root(stage: SiblingStage, *, datasets: Mapping[str, SlayerDataset]) -> Optional[SlayerDataset]:
    """The stored dataset ``stage`` passes fields of through."""
    if stage.population is None or not stage.passes:
        return None
    try:
        name = match_name(name=stage.population, declared=list(datasets), quoted=False)
    except AmbiguousReferenceError:
        return None  # the binder refuses it
    return datasets.get(name) if name is not None else None


def _schema(
    stage: SiblingStage, *, fields: Sequence[Tuple[str, DataType]], datasets: Dict[str, SlayerDataset],
    display: Optional[str] = None,
) -> Optional[StageSchema]:
    """``stage``'s schema over ``fields``; ``None`` when its grain names a field it lacks."""
    root = _root(stage, datasets=datasets)
    through = {column: (route, leaf) for column, route, leaf in stage.passes} if root is not None else {}
    columns = [
        StageField(name=name, sql_alias=name, datatype=datatype, pass_through=pass_through(
            key=FieldKey(path=through[name][0], leaf=through[name][1]), root=root, datasets_by_name=datasets)
            if name in through else None)
        for name, datatype in fields
    ]
    if stage.grain is not None and not set(stage.grain) <= {name for name, _ in fields}:
        return None
    grain = list(stage.grain) if stage.grain is not None else None
    return StageSchema(
        relation_name=stage.identity, display=StageDisplay(name=display) if display is not None else None,
        fields=columns, grain=grain,
        inherited_edges=inherited_edges(fields=columns, grain=grain, root=root, datasets_by_name=datasets))


def sibling_stand_in(
    stage: SiblingStage, *, name: str, query: SlayerQuery, datasets: Dict[str, SlayerDataset], data_source: str,
) -> SlayerDataset:
    """Sibling ``stage`` (spelled ``name``) as ``query`` reads it: its columns and those its extension relationships
    name, each ``OPAQUE``, with its grain as a key and the edges it inherits."""
    names = list(dict.fromkeys([*stage.columns, *extension_columns(stage.identity, query=query)]))
    schema = _schema(stage, fields=[(n, DataType.OPAQUE) for n in names], datasets=datasets, display=name)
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
        root = _root(stage, datasets=out)
        if root is not None and root.name in datasets and datasets[root.name].source_queries \
                and root.name not in building:
            build(root.name)
        out[name] = _query_backed(dataset, stage=stage, datasets=out)

    for name, dataset in datasets.items():
        if dataset.source_queries and name not in building:
            build(name)
    return out


def _final_stage(dataset: SlayerDataset) -> SiblingStage:
    """``dataset``'s final stage read statically."""
    entries, sets = set_stand_ins(list(dataset.source_queries or []))
    named = {q.name: q for q in entries[:-1] if q.name}
    identities = {n for n in sets if n} | ({dataset.name} if None in sets else set())
    return read_stage(dataset.name, stage=entries[-1], named=named, displays={n: n for n in named}, sets=identities)


def _query_backed(dataset: SlayerDataset, *, stage: SiblingStage, datasets: Dict[str, SlayerDataset]) -> SlayerDataset:
    """``dataset`` as its final ``stage`` defines it; as stored when that cannot be read."""
    fields = [(f.name, f.datatype or DataType.OPAQUE) for f in dataset.fields]
    schema = _schema(stage, fields=fields, datasets=datasets)
    if schema is None:
        return dataset
    try:
        return dataset_from_stage_schema(name=dataset.name, schema=schema, data_source=dataset.data_source,
                                         saved=dataset)
    except ValueError:  # the binder refuses it
        return dataset
