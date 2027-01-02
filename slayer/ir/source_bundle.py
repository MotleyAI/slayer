"""ResolvedSourceBundle: eagerly resolved query inputs (P11).
The orchestrator builds this once at execute start; the binder reads it purely.
"""

from __future__ import annotations

from datetime import datetime
from typing import AbstractSet, Any, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, InstanceOf, ConfigDict, Field

from slayer.core.keys import FillMemberKey, KeyPath
from slayer.core.aggregation_eligibility import AggregationEligibility
from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.granularity import CustomGranularity
from slayer.core.relationship_edges import EdgeMerge
from slayer.core.relationship_walker import with_list_children
from slayer.core.models import (
    authored,
    DatasetField,
    DatasetRelationship,
    SlayerDataset,
    _check_field_metric_namespace,
    _check_relationship_keys,
    check_range_keys,
)
from slayer.core.query import DatasetExtension, JoinedRelation, SlayerQuery, SourceSpec
from slayer.core.scope import CarriedAlias, DatasetScope, StageDisplay, StageField, StageSchema
from slayer.core.source_measures import MeasureRelationColumn
from slayer.core.stage_keys import StageKey
from slayer.core.statement_memo import memoised

__all__ = [
    "InnerRestriction",
    "LinkageAnchor",
    "absorb_inherited",
    "anchor_display",
    "linkage_sources",
    "resolve_scope",
    "ResolvedSourceBundle",
    "apply_extension_overlay",
    "follow_sibling_chain",
    "dataset_from_stage_schema",
    "overlay_metrics",
    "source_name_if_sibling",
    "stage_bundle_with_siblings",
    "without_inherited",
]


class InnerRestriction(BaseModel):
    """A query-declared INNER join: the field filter ``<dataset>.<token>.<key> IS NOT NULL``."""

    model_config = ConfigDict(frozen=True)

    dataset: str
    token: str
    key: str
    # How messages name the declaration.
    label: str

    @property
    def parts(self) -> Tuple[str, str, str]:
        """The filter's reference, anchored at the declaring dataset."""
        return (self.dataset, self.token, self.key)


class RowSupply(BaseModel):
    """An inferred stage's rows (semantics 12.4): a supply of their own (built when it compiles), else its host's."""

    #: The rows are the union of the supply's branches, not the host's grouped rows.
    supplied: bool = False
    #: No dimensions: exactly one row.
    unit: bool = False
    #: The population is one group of a product anchor; the other groups' dimensions read across ``×``.
    product: bool = False
    #: The dimension anchor when it is one dataset: the stage's column names drop its name, whatever hosts the stage.
    anchor: Optional[str] = None


class LinkageAnchor(BaseModel):
    """A connected dimension group no dataset determines (semantics 12.2): the member-value tuples its join path links,
    read from ``reader`` with every branch of the path matched."""

    model_config = ConfigDict(frozen=True)

    reader: str
    #: The path's datasets, sorted.
    datasets: Tuple[str, ...]
    #: Each branch from the reader: its route and the key its last hop reaches, non-NULL iff the branch matched.
    branches: Tuple[Tuple[KeyPath, str], ...] = ()

    @property
    def display(self) -> str:
        return " join ".join(self.datasets)


def anchor_display(datasets: Sequence[str], linkages: Sequence[LinkageAnchor], *, factor: bool = False) -> str:
    """An anchor's factors joined by ``×``, a linkage parenthesized beside another factor (``factor``: beside the
    spine)."""
    by_reader = {linkage.reader: linkage for linkage in linkages}
    product = factor or len(datasets) > 1
    return " × ".join(
        d if (linkage := by_reader.get(d)) is None else f"({linkage.display})" if product else linkage.display
        for d in datasets)


def linkage_sources(datasets: Iterable[str], linkages: Sequence[LinkageAnchor]) -> Tuple[str, ...]:
    """``datasets`` with each linkage reader standing for its path's datasets."""
    by_reader = {linkage.reader: linkage.datasets for linkage in linkages}
    return tuple(s for d in datasets for s in by_reader.get(d, (d,)))


class StageAnchor(BaseModel):
    """An inferred stage's dimension anchor (semantics 12.2), its error raised only where it is needed, and the host it
    is bound under. A linkage factor is listed by its reader."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    datasets: Tuple[str, ...] = ()
    linkages: Tuple[LinkageAnchor, ...] = ()
    error: Optional[Exception] = None
    host: Optional[str] = None

    def required(self) -> Tuple[str, ...]:
        if self.error is not None:
            raise self.error
        return self.datasets

    @property
    def single(self) -> Optional[str]:
        """The anchor when it is one dataset."""
        return self.datasets[0] if len(self.datasets) == 1 and not self.linkages else None


#: ``ResolvedSourceBundle.row_supplies`` key of an unnamed stage.
ROOT_STAGE = ""


class ResolvedSourceBundle(BaseModel):
    """Eagerly resolved inputs to one query execution (P11)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: Optional[InstanceOf[SlayerDataset]] = None
    referenced_datasets: List[InstanceOf[SlayerDataset]] = Field(default_factory=list)
    named_queries: Dict[str, InstanceOf[SlayerQuery]] = Field(default_factory=dict)
    # The root query as resolved; with ``named_queries``, the stages the planner reads.
    query: Optional[InstanceOf[SlayerQuery]] = None
    # Per-named-stage source dataset (sibling-sourced stages omitted).
    stage_source_datasets: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)
    # Per-named-stage variable layers (outer, stage, runtime) every dataset the stage reads binds under.
    stage_variable_layers: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    query_variables: Dict[str, Any] = Field(default_factory=dict)
    # The query's own variable layers (outer, stage, runtime), without any dataset's defaults.
    variable_layers: Dict[str, Any] = Field(default_factory=dict)
    # Each dataset as stored, before its Mode-A surfaces were bound; a spliced stage rebinds under its own layers.
    unbound_datasets: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)
    # Once the datasets are resolved for the datasource: each one's live source-column types and its bound form
    # before resolution, so a dataset rebound from its stored definition resolves the same way, among bound peers.
    live_source_types: Optional[Dict[str, Dict[str, DataType]]] = None
    unresolved_datasets: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)
    # Each measure-relation dataset's columns, as its engine's catalog describes them, by dataset name.
    measure_columns: Dict[str, Tuple[MeasureRelationColumn, ...]] = Field(default_factory=dict)
    datasource_hint: Optional[str] = None
    dialect: str  # sqlglot dialect the query renders in
    # The datasource's type: picks its own dialect where several share a sqlglot name (MariaDB / MySQL).
    datasource_type: Optional[str] = None
    # Minted stage identity → its user-facing spelling.
    stage_displays: Dict[str, StageDisplay] = Field(default_factory=dict)
    # Stored query-backed datasets the statement may splice, including relationships to query results.
    query_backed: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)
    # Query-backed datasets whose stages are being planned, outermost first.
    splice_chain: Tuple[str, ...] = ()
    runtime_variables: Dict[str, Any] = Field(default_factory=dict)
    # Query-backed datasets this stage reads that could not be spliced, with the cause.
    splice_failures: Dict[str, Exception] = Field(default_factory=dict)
    # The one clock reading every time point in this execution resolves against, as this stage's wall clock.
    now: datetime = Field(default_factory=datetime.now)
    # That reading as taken (aware, or naive host-local): each stage's ``now`` derives from it.
    clock_reading: Optional[datetime] = None
    # The stage's effective time zone (its own, else the query's); ``None``: no conversion.
    time_zone: Optional[str] = None
    # The datasource's default source zone of its ``DateTime`` fields.
    datasource_time_zone: Optional[str] = None
    # The datasource's custom granularities, keyed by ``granularity_key``.
    granularities: Dict[str, CustomGranularity] = Field(default_factory=dict)
    # A stored dataset shadows the built-in ``time_spine``.
    spine_clash: bool = False
    # The datasource's dataset names and stored edge names (what a query-local edge must not be named).
    datasource_dataset_names: FrozenSet[str] = frozenset()
    datasource_edge_names: FrozenSet[str] = frozenset()
    # The stage's query-declared INNER joins, read as population filters.
    inner_restrictions: Tuple[InnerRestriction, ...] = ()
    # Each inferred stage's row supply, keyed by stage name (``ROOT_STAGE`` when unnamed).
    row_supplies: Dict[str, RowSupply] = Field(default_factory=dict)
    # Each inferred stage whose rows its metrics plan, keyed like ``row_supplies``.
    stage_anchors: Dict[str, StageAnchor] = Field(default_factory=dict)
    # Each stored inferred stage of a query-backed dataset, keyed by (dataset, stage name or ``ROOT_STAGE``), and its
    # anchor when its metrics plan its rows.
    stored_supplies: Dict[Tuple[str, str], RowSupply] = Field(default_factory=dict)
    stored_anchors: Dict[Tuple[str, str], StageAnchor] = Field(default_factory=dict)
    #: Each stored query-backed dataset's stage identities, by stage name, minted once for the statement.
    stored_identities: Dict[str, Dict[str, str]] = Field(default_factory=dict)
    # The row supply of the stage being planned (its producers inherit it), and its anchor when its metrics plan it.
    row_supply: Optional[RowSupply] = None
    stage_anchor: Optional[StageAnchor] = None
    # The filled dimensions of the stage being planned: a transform's domain over them is filled (semantics 11.6).
    dimension_fills: Tuple[FillMemberKey, ...] = ()
    # Each dataset's aggregation gates once built, by the dataset's identity; shared by this bundle's copies.
    aggregation_gates: Dict[int, Tuple[InstanceOf[SlayerDataset], InstanceOf[AggregationEligibility]]] = Field(
        default_factory=dict, exclude=True, repr=False)

    def definition_view(self) -> "ResolvedSourceBundle":
        """This bundle as stored definitions see it: without anything a query extension added."""
        datasets = [*([self.population] if self.population is not None else []), *self.referenced_datasets]
        if not any(m.extended for m in datasets):
            return self
        return self.model_copy(update={
            "population": self.population.definition_view() if self.population is not None else None,
            "referenced_datasets": [m.definition_view() for m in self.referenced_datasets],
        })

    def get_referenced_dataset(self, name: str) -> Optional[SlayerDataset]:
        """Linear lookup by name (list is small, O(n) scan is fine); a list child resolves through its parent."""
        for m in self.referenced_datasets:
            if m.name == name:
                return m
        child = self.datasets_by_name.get(name)
        return child if child is not None and child.list_of is not None else None

    def factor_free(self, dataset: SlayerDataset) -> SlayerDataset:
        """``dataset`` as stored: a population without its product hops; a singleton it meets is a to-one read, never a
        product, and stays (semantics Axiom 3.1)."""
        if dataset.unrelated_datasets:
            universe = self.datasets_by_name
            dataset = dataset.with_unrelated(frozenset(
                n for n in dataset.unrelated_datasets if n in universe and universe[n].singleton))
        return dataset.as_population_factor(False) if dataset.population_spine else dataset

    def rerooted(self, new_source: SlayerDataset, *, replacing: Sequence[SlayerDataset] = ()) -> "ResolvedSourceBundle":
        """Re-root at ``new_source``, keeping the former source in the universe
        (a reverse hop can target it — the map must not shrink); a producer never
        sees a spine population's product hop. ``replacing`` swaps same-named datasets in."""
        new_source = self.factor_free(new_source)
        refs = self.referenced_datasets
        old = self.population
        if old is not None and self.get_referenced_dataset(old.name) is None:
            refs = [*refs, old]
        swaps = {d.name: d for d in replacing}
        refs = [swaps.get(m.name, m) for m in refs]
        return self.model_copy(
            update={"population": new_source, "referenced_datasets": refs},
        )

    def unbound_dataset(self, name: str) -> Optional[SlayerDataset]:
        """``name`` as stored, before the statement bound its variables."""
        return self.unbound_datasets.get(name) or self.datasets_by_name.get(name)

    @property
    def datasets_by_name(self) -> Dict[str, SlayerDataset]:
        """The host-inclusive dataset map every walker and scanner consumes: the
        source dataset first (so a source→host reverse hop resolves deterministically,
        not incidentally), then the referenced datasets, de-duplicated by name with
        the source winning. Production bundles already list the source among
        ``referenced_datasets``; a hand-built bundle that omits it still exposes it."""
        datasets = (self.population, *self.referenced_datasets)
        return dict(memoised(("datasets_by_name", *map(id, datasets)), holds=datasets,
                             build=lambda: self._datasets_by_name()))

    def _datasets_by_name(self) -> Dict[str, SlayerDataset]:
        out: Dict[str, SlayerDataset] = {}
        if self.population is not None:
            out[self.population.name] = self.population
        for m in self.referenced_datasets:
            out.setdefault(m.name, m)
        return with_list_children(out)


def overlay_metrics(base: SlayerDataset, ext: DatasetExtension) -> SlayerDataset:
    """``base`` with ``ext``'s metrics, marked query-local."""
    metrics = list(ext.metrics or [])
    if not metrics:
        return base
    merged = base.model_copy(update={"metrics": [*base.metrics, *metrics]}).with_query_local(
        base.query_local_names | {m.name for m in metrics if m.name})
    if not merged.source_queries:
        _check_field_metric_namespace(dataset_name=merged.name, fields=merged.fields, metrics=merged.metrics)
    return merged


def apply_extension_overlay(base: SlayerDataset, ext: DatasetExtension) -> SlayerDataset:
    """``base`` extended by ``ext`` alone: its relationships merged with ``base``'s own edges."""
    merge = EdgeMerge(datasets={base.name: overlay_metrics(base, ext)})
    for relationship in ext.relationships or []:
        merge.add(declaring=base.name, relationship=relationship)
    return merge.datasets[base.name]


def source_name_if_sibling(
    spec: SourceSpec | JoinedRelation | None, sibling_names: "set[str] | Dict[str, Any]"
) -> Optional[str]:
    """The sibling stage a bare-name spec reads from, else ``None``."""
    return spec if isinstance(spec, str) and spec in sibling_names else None


def follow_sibling_chain(
    spec: SourceSpec | JoinedRelation | None, named_queries: Dict[str, SlayerQuery]
) -> SourceSpec | None:
    """Resolve a sibling-pointing ``population`` to the real base spec (cycle raises ``ValueError``); a joined
    relation's base is its first stored operand's, else its first operand's."""
    seen: List[str] = []
    while True:
        if isinstance(spec, JoinedRelation):
            operands = spec.operands()
            spec = next((o for o in operands if o not in named_queries), operands[0])
        sib = source_name_if_sibling(spec, named_queries)
        if sib is None:
            return spec
        if sib in seen:
            chain = " -> ".join([*seen, sib])
            raise ValueError(
                f"Circular reference detected in source_queries DAG: {chain}"
            )
        seen.append(sib)
        spec = named_queries[sib].population


def _stage_field(field: DatasetField, *, native: Optional[str]) -> DatasetField:
    """A stage output field; ``native`` is the output column it reads when that is not its name."""
    return field if native is None else field.with_native(native)


def without_inherited(dataset: SlayerDataset) -> Tuple[SlayerDataset, List[DatasetRelationship]]:
    """``dataset`` without its inherited edges, and those edges."""
    inherited = [j for j in dataset.relationships if j.inherited_from is not None]
    if not inherited:
        return dataset, []
    return dataset.model_copy(update={
        "relationships": [j for j in dataset.relationships if j.inherited_from is None]}), inherited


def _absorbs(declared: DatasetRelationship, inherited: DatasetRelationship, *, reverse: bool) -> bool:
    pairs = _pair_set(declared.column_pairs)
    if reverse:
        pairs = frozenset((t, s) for s, t in pairs)
    return pairs == _pair_set(inherited.column_pairs) and (
        declared.name == inherited.name or None in (declared.name, inherited.name))


def absorb_inherited(datasets: Mapping[str, SlayerDataset]) -> Dict[str, SlayerDataset]:
    """Declared edges win: an identical one absorbs an inherited edge (an inherited name it lacks becomes its alias), a
    same-named one on other keys replaces it; differently named edges on the same keys stay parallel."""
    out = dict(datasets)
    for name, dataset in datasets.items():
        absorbed = _absorb_into(name=name, dataset=dataset, datasets=datasets)
        if absorbed is not None:
            out[name] = absorbed
    return out


def _absorb_into(
    *, name: str, dataset: SlayerDataset, datasets: Mapping[str, SlayerDataset],
) -> Optional[SlayerDataset]:
    """``dataset`` with its absorbed inherited edges dropped; ``None`` when none is."""
    declared = [j for j in dataset.relationships if j.inherited_from is None]
    aliases: Dict[int, List[str]] = {}
    dropped: set = set()
    for j in dataset.relationships:
        if j.inherited_from is None:
            continue
        hit = next((d for d in declared if d.to == j.to and _absorbs(d, j, reverse=False)), None)
        if hit is not None and j.name is not None and hit.name is None:
            aliases.setdefault(id(hit), []).append(j.name)
        if hit is not None or _declared_back(j, name=name, datasets=datasets) or any(
                d.name is not None and d.name == (j.name or j.to) for d in declared):
            dropped.add(id(j))
    if not dropped:
        return None
    return dataset.model_copy(update={"relationships": [
        j.with_aliases(tuple(dict.fromkeys((*j.aliases, *aliases[id(j)])))) if id(j) in aliases else j
        for j in dataset.relationships if id(j) not in dropped
    ]})


def _declared_back(inherited: DatasetRelationship, *, name: str, datasets: Mapping[str, SlayerDataset]) -> bool:
    """Whether ``inherited``'s target declares the identical edge back to ``name``."""
    target = datasets.get(inherited.to)
    return target is not None and any(
        d.to == name and d.inherited_from is None and _absorbs(d, inherited, reverse=True)
        for d in target.relationships)


def _pair_set(pairs: Iterable[Sequence[str]]) -> FrozenSet[Tuple[str, str]]:
    return frozenset((p[0], p[1]) for p in pairs)


def _dataset_field_of(c: StageField) -> DatasetField:
    field = DatasetField(
        name=c.name,
        datatype=c.datatype,
        time_zone=c.time_zone if c.datatype is DataType.DATETIME else None,
        element_type=(c.element_type or DataType.OPAQUE) if c.datatype is DataType.ARRAY else None,
        granularity=c.granularity.name if isinstance(c.granularity, CustomGranularity) else c.granularity,
        dimension=c.dimension,
        label=c.label,
        format=c.format,
        description=c.description,
        hidden=c.hidden,
    ).with_respellings(c.respellings).exactly_spelled()
    return field if c.written is None else field.written_as(*c.written)


def _read_fields(columns: List[DatasetField], *, saved: Optional[SlayerDataset]) -> List[DatasetField]:
    """A stage's output ``columns``, each carrying what ``saved`` annotates it with, then the declared fields of
    ``saved``, each unresolved and in place of a column of its name."""
    derived = [f.unresolved() for f in saved.declared_fields] if saved is not None else []
    annotations = {f.name: authored(f) for f in saved.annotated_columns} if saved is not None else {}
    shadowed = {f.name for f in derived}
    return [*(f.model_copy(update=annotations[f.name]) if f.name in annotations else f
              for f in columns if f.name not in shadowed), *derived]


def dataset_from_stage_schema(
    *,
    name: str,
    schema: "StageSchema",
    data_source: str,
    sql: Optional[str] = None,
    field_sql: Optional[Dict[str, str]] = None,
    default_time_dimension: Optional[str] = None,
    saved: Optional[SlayerDataset] = None,
    declared_names: AbstractSet[str] = frozenset(),
) -> SlayerDataset:
    """The dataset a stage's output is read as: over its CTE (``sql=None``) or over ``sql``, with its inherited edges
    and the declared fields, relationships and filters of ``saved``, the stored query-backed dataset it reads as
    (declared edges win). A declared field is unresolved, and stands in place of an output column of its name.

    A single-field grain is a one-field unique key; a composite grain the primary key; each derived key a unique key;
    none with a member a declared field of ``saved`` or in ``declared_names`` takes the name of.
    """
    taken = {*declared_names, *(f.name for f in saved.declared_fields)} if saved is not None else set(declared_names)
    grain, derived = _stage_key_sets(schema, taken=taken)
    field_sql = field_sql or {}
    dataset = SlayerDataset(
        name="_stage",
        data_source=data_source,
        source="_stage" if sql is None else sql,
        primary_key=grain if len(grain) > 1 else [],
        unique_keys=[*([grain] if len(grain) == 1 else []), *(list(k.fields) for k in derived)],
        fields=[_stage_field(_dataset_field_of(c), native=field_sql.get(c.name)) for c in schema.fields],
    )
    declared = list(saved.relationships) if saved is not None else []
    fields = _read_fields(dataset.fields, saved=saved)
    # Relationships attach after the rename (validators skip model_copy), so check their keys here.
    _check_relationship_keys(dataset_name=name, fields=fields, relationships=declared)
    names = {f.name for f in fields}
    # A declared edge named like a carried alias is read in its place.
    named = {r.name for r in declared if r.name}
    carried = [_carried_edge(c) for c in schema.carried_aliases if c.alias not in named]
    # A minted stage identity carries the reserved prefix the name validator rejects.
    out = dataset.model_copy(update={
        "name": name, "source": name if sql is None else sql, "fields": fields,
        "default_time_dimension": default_time_dimension or schema.default_time_dimension,
        "relationships": [*declared, *carried, *(e.as_relationship() for e in schema.inherited_edges)],
        "filters": list(saved.filters) if saved is not None else [],
        "range_keys": list(saved.range_keys) if saved is not None else [],
        # A query-backed dataset's metrics are measures over its final stage's rows; a raw-row stage carries its
        # population's.
        "metrics": [*(saved.metrics if saved is not None else []),
                    *(m for m in schema.carried_metrics if m.name not in names)],
        "aggregations": [*(saved.aggregations if saved is not None else []),
                         *(a for a in schema.aggregations if saved is None or all(
                             s.name.casefold() != a.name.casefold() for s in saved.aggregations))],
    }).with_spelling(schema.display_name if schema.display_name != name else None).with_restricted_rows(
        schema.restricted).with_constructed_keys([grain]).with_derived_keys(
        [(k.fields, k.trusted) for k in derived], basis=schema.key_basis).with_carried(
        aliases=tuple(c.alias for c in schema.carried_aliases), rows=tuple(c.rows for c in schema.carried_aliases),
        fields={c.alias: (c.identity, c.fields) for c in schema.carried_aliases},
        shadowed=frozenset(m.name for m in schema.carried_metrics if m.name in names),
        metrics=frozenset(m.name for m in schema.carried_metrics if m.name), presence=schema.presence,
        columns=frozenset(c.name for c in schema.fields if c.hidden)).with_repeated_rows(schema.repeated)
    check_range_keys(out)
    return _finished_stage(out, schema=schema, cte=name if sql is None else None)


def _stage_key_sets(schema: "StageSchema", *, taken: AbstractSet[str]) -> Tuple[List[str], List[StageKey]]:
    """``schema``'s grain and its derived keys but that grain, none over a field the stage does not show or whose name
    a declared field takes (``taken``)."""
    grain = list(schema.grain or [])
    if not all(any(c.name == g for c in schema.fields) for g in grain) or taken & set(grain):
        grain = []  # a key over fields the stage does not show, or a declared field rewrites, proves nothing
    return grain, [k for k in schema.keys if (len(grain) != 1 or list(k.fields) != grain) and not taken & set(k.fields)]


def _finished_stage(dataset: SlayerDataset, *, schema: "StageSchema", cte: str | None) -> SlayerDataset:
    """``dataset`` a singleton when its grain is empty, its inherited edges absorbed; reading CTE ``cte`` by its exact
    name, never re-read by Ossie's identifier rule."""
    out = dataset.as_singleton() if schema.grain == [] else dataset
    out = absorb_inherited({out.name: out})[out.name] if schema.inherited_edges else out
    return out.read_on(None, table=cte) if cte is not None else out


def _carried_edge(carried: CarriedAlias) -> DatasetRelationship:
    """A stage's to-one edge to a carried alias's rows, on its identity."""
    return DatasetRelationship(
        to="_rows", from_columns=["_identity"], to_columns=["_identity"], join_type=JoinType.LEFT,
        cardinality=RelationshipCardinality.MANY_TO_ONE, trusted=True,
    ).model_copy(update={"to": carried.rows.name, "from_columns": [carried.identity], "to_columns": [carried.key],
                         "name": carried.alias})


def stage_bundle_with_siblings(
    *,
    bundle: ResolvedSourceBundle,
    source_dataset: SlayerDataset,
    sibling_schemas: Dict[str, "StageSchema"],
    data_source: str,
) -> ResolvedSourceBundle:
    """Per-stage bundle: ``population`` is the stage's own host; synthetic
    sibling datasets (one per emitted ``StageSchema``) are threaded into
    ``referenced_datasets`` so a relationship / cross-dataset ref to a sibling resolves.

    Order: host first, then synthetic siblings, then the original bundle's
    referenced datasets minus the host's own entry. A sibling identity meeting a
    referenced dataset is an invariant violation (identities are minted unique).
    """
    synths = [
        dataset_from_stage_schema(
            name=n, schema=s, data_source=data_source, saved=bundle.query_backed.get(n),
        )
        for n, s in sibling_schemas.items()
    ]
    clashes = sorted({s.name for s in synths} & {m.name for m in bundle.referenced_datasets})
    if clashes:
        raise ValueError(
            f"Stage identities {clashes} collide with datasets in the source bundle; "
            f"stage identities must be minted apart from dataset names."
        )
    carried = list({r.name: r for d in (source_dataset, *synths) for r in d.all_carried_rows}.values())
    own = {source_dataset.name, *(r.name for r in carried)}
    referenced = (
        [source_dataset]
        + synths
        + carried
        + [m for m in bundle.referenced_datasets if m.name not in own]
    )
    # A stage's inherited edge yields to an identical edge its target declares back.
    absorbed = absorb_inherited({m.name: m for m in referenced})
    referenced = [absorbed.get(m.name, m) for m in referenced]
    return bundle.model_copy(
        update={"population": referenced[0], "referenced_datasets": referenced}
    )


def resolve_scope(*, bundle: "ResolvedSourceBundle") -> DatasetScope:
    """The anchored scope a query binds against: the bundle's population, a sibling stage's dataset included."""
    return DatasetScope(population=bundle.population, anchored=True)
