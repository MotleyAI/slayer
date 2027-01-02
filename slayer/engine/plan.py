"""Planning orchestration: elaborate → compile.

``plan_query`` is the planning door — it elaborates (bind + type + typing
environment) and compiles the result; ``plan_stages`` orders and threads a
multi-stage DAG through it, splicing the stored query-backed datasets its stages read.
"""

from __future__ import annotations

import contextlib
import itertools
from functools import partial
from typing import (
    AbstractSet, Any, Dict, Generator, Hashable, List, Mapping, NoReturn, Optional, Sequence, Set, Tuple,
)

from pydantic import BaseModel, Field

from slayer.core.minting import mint
from slayer.core.errors import (
    QueryBackedCycleError, UnresolvableDimensionRelationshipError, UnsafeRelationshipInputError, staged_refusals,
)
from slayer.core.names import match_name
from slayer.core.relationship_walker import observe_traversals, unobserved
from slayer.core.statement_memo import memoised
from slayer.core.models import DatasetMetric, SlayerDataset
from slayer.core.enums import DataType, TypeKind
from slayer.core.warnings import AbsentValueWarning, stage_label
from slayer.core.keys import FieldKey, KeyPath, LiteralKey
from slayer.core.errors import SetOperationError, UnknownReferenceError
from slayer.core.query import (
    JoinedRelation, QueryDimension, SetQuery, SlayerQuery, extension_dataset_names, extension_variable_refs,
    extract_placeholder_names, population_operands, query_stages,
)
from slayer.core.syntax import DottedRef, canonical_metric_text, text_paths
from slayer.core.time_spine import is_spine_query, query_host
from slayer.core.time_zones import wall_clock
from slayer.core.scope import (
    StageDisplay, StageSchema, collect_metric_reads, collect_stale_spellings, stale_spelling_stage,
)
from slayer.engine.compile import compile_query, row_supply
from slayer.engine.compile import stages as compile_stages
from slayer.engine.definitions import Reading, resolved_dataset
from slayer.engine.elaborate import bind_inferred_stage, bind_stage, check_inferred_stage, elaborate_query
from slayer.engine.extensions import apply_query_extensions, query_reference_parts, with_own_extension
from slayer.engine.field_dependency import row_read_closure
from slayer.engine.key_metadata import bundle_dialect
from slayer.engine.joined import (
    JoinedPopulation, carried_aliases, carried_fields, carried_stages, free_name, host_field, joint_alias_sets,
    joined_population,
)
from slayer.engine.normalization import normalize_query
from slayer.engine.relationship_conditions import resolved_conditions
from slayer.engine.repeated_rows import refuse_or_warn, repeated_reads, set_repeated
from slayer.engine.cardinality.unrelated import stamp_unrelated
from slayer.engine.stage_ordering import (
    localize_stages,
    stage_sibling_reads,
    stages_in_read_order,
    topologically_order_stages,
)
from slayer.ir.planned import PlannedQuery, PlannedRowBranch, PlannedSetRelation, SetRelationInput
from slayer.ir.prebound import PreboundQuery
from slayer.ir.source_bundle import (
    ROOT_STAGE,
    ResolvedSourceBundle,
    RowSupply,
    StageAnchor,
    follow_sibling_chain,
    dataset_from_stage_schema,
    source_name_if_sibling,
    stage_bundle_with_siblings,
)
from slayer.ir.variables import (
    apply_variables_to_query,
    dataset_placeholder_names,
    metric_placeholder_names,
    bind_dataset_metrics,
    bind_extension_metrics,
    portable_placeholder_names,
    substitute_dataset_sql_surfaces,
)
from slayer.sql.dialects import dialect_for_ds_type, get_dialect
from slayer.sql.mode_a_variables import bind_mode_a
from slayer.engine.compile.regroup import AttachTable

__all__ = [
    "plan_query",
    "plan_stages",
    "bind_root",
]


def plan_query(
    *,
    query: SlayerQuery,
    bundle: ResolvedSourceBundle,
    stage_schemas: Optional[Dict[str, StageSchema]] = None,
    prebound: Optional[PreboundQuery] = None,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]] = None,
    attaches: Optional[AttachTable] = None,
) -> PlannedQuery:
    """Plan one user-authored query stage: elaborate, then compile (its attached values in its statement's
    ``attaches``)."""
    elaborated = elaborate_query(
        query=query,
        bundle=bundle,
        stage_schemas=stage_schemas,
        prebound=prebound,
    )
    planned = compile_query(
        elaborated=elaborated,
        producer_registry=producer_registry,
        attaches=attaches,
    )
    prebound = elaborated.prebound
    update: Dict[str, Any] = {k: v for k, v in (("granularity_conflicts", prebound.granularity_conflicts),
                                ("whole_list_reads", prebound.whole_list_reads),
                                ("date_only_notices", prebound.date_only_notices),
                                ("absent_values", prebound.absent_values)) if v}
    if elaborated.bundle is not bundle:
        update["stage_bundle"] = elaborated.bundle  # extended by the query's windowed columns
    return planned.model_copy(update=update) if update else planned


def _stage_bundle(
    *,
    query: SlayerQuery,
    bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema],
    data_source: str,
    stage_dataset: Optional[SlayerDataset],
    placeholders: List[SlayerDataset],
    reads: Set[str],
) -> ResolvedSourceBundle:
    """One DAG stage's bundle; each stage binds against its OWN source, with the sibling synthetic datasets it
    ``reads`` threaded in."""
    sb = _stage_bundle_unframed(
        query=query, bundle=bundle, stage_schemas=stage_schemas, data_source=data_source,
        stage_dataset=stage_dataset, reads=reads,
    )
    return _framed(query=query, bundle=apply_query_extensions(query=query, bundle=sb), placeholders=placeholders)


def _framed(
    *, query: SlayerQuery, bundle: ResolvedSourceBundle, placeholders: List[SlayerDataset],
) -> ResolvedSourceBundle:
    """The frame's population stamped with the unrelated datasets ``query`` names (unspliced
    placeholders included, so a product hop to one is walked)."""
    host = bundle.population
    if host is None:
        return bundle
    stamped = stamp_unrelated(query=query, bundle=bundle, host=host, extra=placeholders)
    return bundle if stamped is host else bundle.model_copy(update={"population": stamped})


def _stage_bundle_unframed(
    *,
    query: SlayerQuery,
    bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema],
    data_source: str,
    stage_dataset: Optional[SlayerDataset],
    reads: Set[str],
) -> ResolvedSourceBundle:
    src = query.population
    # Only the siblings the stage reads enter its graph; a spliced stored dataset is a dataset, not a sibling.
    reads = reads | _inherited_targets(start={*reads, src} if isinstance(src, str) else reads, stage_schemas=stage_schemas)
    named = {n: s for n, s in stage_schemas.items() if (n in reads or n in bundle.query_backed) and n != src}
    if isinstance(src, str) and src in stage_schemas:
        # A sibling population is read as the dataset its schema defines.
        source = query_host(dataset_from_stage_schema(
            name=src, schema=stage_schemas[src], data_source=data_source,
            saved=bundle.query_backed.get(src),
        ), query=query)
    else:
        assert stage_dataset is not None
        source = stage_dataset
    built = stage_bundle_with_siblings(
        bundle=bundle, source_dataset=source, sibling_schemas=named, data_source=data_source,
    )
    return _declarations_resolved(built, stage_schemas=stage_schemas)


def read_query_backed(dataset: SlayerDataset, *, schema: StageSchema, bundle: ResolvedSourceBundle) -> SlayerDataset:
    """Spliced query-backed ``dataset`` with its declared fields resolved over ``schema``'s output columns, as a
    table dataset's are over its source columns, under its own defaults and ``bundle``'s variable layers."""
    if all(f.resolved or f.expression is None for f in dataset.fields):
        return dataset
    saved = bundle.query_backed.get(dataset.name)
    defaults = (saved.query_variables if saved is not None else None) or {}
    return resolved_dataset(dataset, ds_type=bundle.datasource_type, datasets=_definition_peers(bundle),
                            live={c.name: c.datatype for c in schema.fields},
                            reading=Reading(closed=True, variables={**defaults, **bundle.variable_layers},
                                            now=bundle.now, units=bundle.granularities))


def _declarations_resolved(
    bundle: ResolvedSourceBundle, *, stage_schemas: Mapping[str, StageSchema],
) -> ResolvedSourceBundle:
    """``bundle`` with each spliced query-backed dataset read through ``read_query_backed``."""
    done: Dict[str, SlayerDataset] = {}
    for dataset in bundle.referenced_datasets:
        if dataset.name in bundle.query_backed and dataset.name in stage_schemas:
            read = read_query_backed(dataset, schema=stage_schemas[dataset.name], bundle=bundle)
            if read is not dataset:
                done[dataset.name] = read
    if not done:
        return bundle
    population = bundle.population
    return bundle.model_copy(update={
        "population": None if population is None else done.get(population.name, population),
        "referenced_datasets": [done.get(d.name, d) for d in bundle.referenced_datasets]})


def _has_hops(query: SlayerQuery) -> bool:
    return any(len(parts) > 2 for parts in query_reference_parts(query))


def _inherited_targets(*, start: Set[str], stage_schemas: Mapping[str, StageSchema]) -> Set[str]:
    """The siblings the inherited edges of ``start``'s stages target, transitively."""
    seen: Set[str] = set()
    frontier = [n for n in start if n in stage_schemas]
    while frontier:
        for edge in stage_schemas[frontier.pop()].inherited_edges:
            if edge.to in stage_schemas and edge.to not in seen and edge.to not in start:
                seen.add(edge.to)
                frontier.append(edge.to)
    return seen


#: A restricted stage's presence column, suffixed when a column of the stage has the name.
PRESENCE = "_present"


class _Splice(BaseModel):
    """One spliced stored query-backed dataset: its stage identities and variable context."""

    dataset: str
    identities: List[str] = Field(default_factory=list)
    context: Dict[str, Any] = Field(default_factory=dict)
    footprint: Set[str] = Field(default_factory=set)
    children: List[str] = Field(default_factory=list)


class _State(BaseModel):
    """The mutable planning state a failed speculative splice rolls back."""

    planned: List[PlannedQuery] = Field(default_factory=list)
    schemas: Dict[str, StageSchema] = Field(default_factory=dict)
    displays: Dict[str, StageDisplay] = Field(default_factory=dict)
    spliced: Dict[str, _Splice] = Field(default_factory=dict)

    def snapshot(self) -> "_State":
        return _State(
            planned=list(self.planned), schemas=dict(self.schemas),
            displays=dict(self.displays),
            spliced={n: s.model_copy(deep=True) for n, s in self.spliced.items()},
        )


class _Rows(BaseModel):
    """How an inferred stage's rows are planned: its supply flags, and its anchor when its metrics plan them."""

    supply: Optional[RowSupply] = None
    anchor: Optional[StageAnchor] = None


def _stage_supply(rows: _Rows, *, plan: row_supply.RowPlan) -> RowSupply:
    """``rows``' supply flags as ``plan`` sets them."""
    return (rows.supply or RowSupply()).model_copy(update={
        "supplied": plan.supplied, "product": plan.product, "anchor": plan.anchor})


class _StagePlanner:
    """Plans a stage list, splicing each stored query-backed dataset a stage reads
    before that stage (design decision 6): a stage is planned in attempts, and an
    attempt whose traversals touched an unspliced placeholder splices it and retries."""

    def __init__(
        self, *, bundle: ResolvedSourceBundle, outer_variables: Dict[str, Any], time_zone: Optional[str] = None,
    ) -> None:
        self.bundle = _statement_bundle(bundle)
        self.outer_variables = outer_variables
        # The query's zone (its final stage's): every stage without its own takes it (D9).
        self.time_zone = time_zone
        self.state = _State(displays=dict(bundle.stage_displays))
        # One attach table per statement: every stage's attached values get ids distinct from the others'.
        self.attaches = AttachTable()
        self.inert: Set[str] = set()
        # A merely touched dataset that failed to splice: its error, raised if it is read.
        self.failures: Dict[str, Exception] = {}
        self.data_source = (
            (bundle.population.data_source if bundle.population else None) or "_stage"
        )
        # Each joined stage's relation and alias stages, read beside what the stage names.
        self.joined_reads: Dict[str, List[str]] = {}
        # Each joined stage's committed build, with the planner's bundle before it.
        self._joined_builds: Dict[str, Tuple[JoinedPopulation, ResolvedSourceBundle]] = {}
        # Each planned stage's dataset, by its schema.
        self._stage_datasets: Dict[int, Tuple[StageSchema, SlayerDataset]] = {}

    def sibling_reads(
        self, query: "SlayerQuery | SetQuery", *, siblings: AbstractSet[str] = frozenset(),
    ) -> Set[str]:
        """The stages ``query`` reads among the planned ones and ``siblings``, its hops judged against the schemas
        planned so far."""
        if not (isinstance(query, SlayerQuery) and _has_hops(query)):
            return stage_sibling_reads(query=query, siblings={*siblings, *self.state.schemas},
                                       displays=self.state.displays)
        datasets, stages = self._known_datasets()
        return stage_sibling_reads(query=query, siblings={*siblings, *self.state.schemas},
                                   displays=self.state.displays, datasets=datasets, stages=stages)

    def _known_datasets(self) -> Tuple[Dict[str, SlayerDataset], Dict[str, SlayerDataset]]:
        """The statement's datasets, a spliced stored one included, and each planned stage's."""
        datasets = dict(self.bundle.datasets_by_name)
        stages: Dict[str, SlayerDataset] = {}
        for name, schema in self.state.schemas.items():
            if name in self.bundle.datasets_by_name:
                raise _two_forms(name)
            cached = self._stage_datasets.get(id(schema))
            if cached is None or cached[1].name != name:
                built = dataset_from_stage_schema(
                    name=name, schema=schema, data_source=self.data_source, saved=self.bundle.query_backed.get(name))
                cached = self._stage_datasets[id(schema)] = (
                    schema, read_query_backed(built, schema=schema, bundle=self.bundle))
            (datasets if name in self.bundle.query_backed else stages)[name] = cached[1]
        return datasets, stages

    # -- stages ---------------------------------------------------------------
    def plan_stage(
        self, query: SlayerQuery, *, chain: Tuple[str, ...], stage_dataset: Optional[SlayerDataset],
        single: bool = False, owner: Optional[str] = None, row_supply: Optional[RowSupply] = None,
        anchor: Optional[StageAnchor] = None, variables: Optional[Dict[str, Any]] = None,
        bind_only: bool = False,
    ) -> None:
        """Plan ``query`` after every query-backed dataset it names or reads is spliced; an inferred stage's
        ``row_supply`` rides its bundle, and with its ``anchor`` its rows are planned from its metrics. With
        ``variables`` (a stage's own layers), every dataset the stage reads is bound under them. The stage plans in its
        effective zone. With ``bind_only`` it is bound and not planned: ``_Bound`` carries its bound inputs out."""
        statement = self.bundle
        zoned = zoned_bundle(statement, zone=query.time_zone or self.time_zone)
        self.bundle = zoned if variables is None else bind_read_datasets(zoned, layers=variables)
        try:
            rows = _Rows(supply=row_supply, anchor=anchor)
            self._plan_stage(query, chain=chain, stage_dataset=stage_dataset, single=single, owner=owner, rows=rows,
                             bind_only=bind_only)
            index = len(self.state.planned) - 1
            if query.name and not single and query.distinct_dimension_values is False:
                self._carry(query, chain=chain, stage_dataset=stage_dataset, owner=owner, rows=rows)
            self._repeated(query, index=index, owner=owner)
        finally:
            self.bundle = statement

    def _repeated(self, query: SlayerQuery, *, index: int, owner: Optional[str]) -> None:
        """The stage at ``index``'s warnings for its duplicate-sensitive aggregations over rows a join may have
        repeated, refused under ``to_many_handling: "error"``; a stored query-backed dataset's stages remember no
        repeated rows (queries/joined-relations)."""
        planned = self.state.planned[index]
        schema = planned.stage_schema
        if owner is not None:
            if schema is not None and schema.repeated:
                cleared = schema.model_copy(update={"repeated": {}})
                self.state.planned[index] = planned.model_copy(update={"stage_schema": cleared})
                self.state.schemas[schema.relation_name] = cleared
            return
        source = self.state.schemas.get(query.population) if isinstance(query.population, str) else None
        if source is None or not source.repeated:
            return
        spelling = source.display.name if source.display is not None else source.relation_name
        warnings = refuse_or_warn(repeated_reads(query, population=spelling, fields=source.repeated),
                                  mode=query.to_many_handling)
        if warnings:
            self.state.planned[index] = planned.model_copy(update={"repeated_rows": warnings})

    def _carry(self, query: SlayerQuery, *, chain: Tuple[str, ...], stage_dataset: Optional[SlayerDataset],
               owner: Optional[str], rows: "_Rows") -> None:
        """A raw-row stage re-planned to carry its population's metrics, and the aliases of a joined population it
        reads, through hidden columns (queries/multi-stage › a raw-row stage carries its population's measures); a
        restricted one marks its rows present, each carried metric counting only the rows associated with them
        (semantics Axiom 14)."""
        planned = self.state.planned[-1]
        schema, bundle = planned.stage_schema, planned.stage_bundle
        if schema is None or bundle is None or bundle.population is None or planned.grain is not None:
            return
        # A host field only a pass-through column holds; any other output name is merely taken.
        public = {held: f.name for f in reversed(schema.fields) if f.pass_through is not None
                  and (held := host_field(bundle.population, f.pass_through)) is not None}
        taken = {f.name for f in schema.fields}
        carried = carried_fields(bundle.population, public=public, taken=taken, bundle=bundle)
        if not carried.dimensions and not carried.metrics:
            return
        presence = None
        if schema.restricted and carried.metrics:
            presence = free_name(PRESENCE, taken={*taken, *carried.names})
        self.state.planned.pop()
        self.state.schemas.pop(query.name or "", None)
        self._discard_joined(query.name or "")
        dimensions = [*(query.dimensions or []), *carried.dimensions]
        if presence is not None:
            dimensions.append(QueryDimension(field="1", alias="_p").model_copy(update={"alias": presence}))
        widened = query.model_copy(update={"dimensions": dimensions})
        self._plan_stage(widened, chain=chain, stage_dataset=stage_dataset, single=False, owner=owner, rows=rows)
        planned = self.state.planned[-1]
        assert planned.stage_schema is not None and planned.stage_bundle is not None
        relation = planned.stage_schema.relation_name
        hidden = {*carried.names, *([presence] if presence is not None else [])}
        aliases = carried_aliases(carried, relation=relation, data_source=self.data_source)
        schema = planned.stage_schema.model_copy(update={
            "fields": [f.model_copy(update={"hidden": True}) if f.name in hidden else f
                       for f in planned.stage_schema.fields],
            "carried_metrics": tuple(carried.metrics), "carried_aliases": tuple(aliases), "presence": presence,
        })
        self.state.planned[-1] = planned.model_copy(update={"stage_schema": schema})
        self.state.schemas[relation] = schema
        self.state.planned.extend(carried_stages(aliases, relation=relation, bundle=planned.stage_bundle))

    def _build_joined(self, query: SlayerQuery) -> Tuple[SlayerQuery, JoinedPopulation]:
        """``query``'s joined relation built over the attempt's universe, changing no planner state: the stage hosted
        at it, and the build."""
        relation = query.population
        assert isinstance(relation, JoinedRelation)
        datasets, stages = self._known_datasets()
        spliced = [d for n, d in datasets.items() if n in self.bundle.query_backed]
        extended = apply_query_extensions(query=query, bundle=self.bundle.model_copy(update={
            "referenced_datasets": [*self.bundle.referenced_datasets, *spliced]}))
        universe = _one_form({p.name: p for p in self._placeholders()}, extended.datasets_by_name)
        operands = _one_form(universe, stages)
        index = sum(1 for p in self.state.planned if p.relation is not None and p.relation.kind == "joined")
        taken = {*self.bundle.datasets_by_name, *self.bundle.query_backed, *self.state.schemas, *self.state.displays,
                 *relation.aliases()}
        name = mint(f"joined_{index}", taken=taken)
        taken.add(name)

        def alias_name(alias: str) -> str:
            minted = mint(f"joined_{index}__{alias}", taken=taken)
            taken.add(minted)
            return minted

        joined = joined_population(
            relation=relation, name=name, alias_names=alias_name,
            lookup=operands.get,
            sibling=lambda operand: operand in self.state.schemas, bundle=extended, universe=universe,
            data_source=self.data_source, variables=query.bound_variables, joints=joint_alias_sets(query),
        )
        return query.model_copy(update={"population": name}), joined

    def _with_joined(self, joined: JoinedPopulation) -> ResolvedSourceBundle:
        """The planner's bundle holding ``joined``'s relation and alias datasets."""
        known = {m.name for m in self.bundle.referenced_datasets}
        return self.bundle.model_copy(update={"referenced_datasets": [
            *self.bundle.referenced_datasets, *(m for m in [joined.dataset, *joined.aliases] if m.name not in known)]})

    def _commit_joined(self, joined: JoinedPopulation, *, key: str, before: ResolvedSourceBundle) -> None:
        """``joined``'s relation stages planned ahead of the stage ``key`` it hosts, read beside what it names."""
        self.state.planned.extend(joined.planned)
        self.joined_reads[key] = [*joined.reads, *(p.source_relation for p in joined.planned)]
        self._joined_builds[key] = (joined, before)

    def _discard_joined(self, key: str) -> None:
        """Undo the committed build of stage ``key``'s joined relation, so a re-plan rebuilds it under its names."""
        found = self._joined_builds.pop(key, None)
        if found is None:
            return
        joined, before = found
        stale = {id(p) for p in joined.planned}
        self.state.planned = [p for p in self.state.planned if id(p) not in stale]
        self.joined_reads.pop(key, None)
        self.bundle = before

    def plan_set(self, query: SetQuery, *, chain: Tuple[str, ...], owner: Optional[str] = None) -> None:
        """Plan set query ``query``: its inputs' rows combined as a typed set relation, read whole by a raw-row stage
        under the query's name, ordered and limited."""
        schemas = []
        for name in query.inputs:
            schema = self.state.schemas.get(name)
            if schema is None:
                spelled = sorted(self.state.displays[n].name if n in self.state.displays else n for n in self.state.schemas)
                raise UnknownReferenceError(
                    self.state.displays[name].name if name in self.state.displays else name, scope_kind="set query",
                    scope_summary=f"an input names another entry of the query list ({', '.join(spelled) or 'none'})")
            schemas.append(schema)
        relation = f"{query.name}__set" if query.name else mint("set", taken={
            *self.bundle.datasets_by_name, *self.bundle.query_backed, *self.state.schemas, *self.state.displays})
        public = [[f for f in s.fields if not f.hidden] for s in schemas]
        types = _set_types(query, fields=public, null_only=[self._null_fields(s) for s in schemas])
        fields = [f.model_copy(update={"datatype": t, "granularity": f.granularity if all(
            c[i].granularity == f.granularity for c in public) else None}) for i, (f, t) in enumerate(zip(public[0], types))]
        display = self._set_display(query)
        self.state.displays[relation] = display
        repeated = set_repeated([(s.repeated, [f.name for f in c], s.grain is not None) for s, c in zip(schemas, public)],
                                fields=[f.name for f in fields], operation=query.operation, keeps_all=bool(query.all))
        self.state.schemas[relation] = StageSchema(relation_name=relation, fields=fields, grain=None, display=display,
                                                   repeated=repeated)
        wrapper = SlayerQuery(
            population=relation, distinct_dimension_values=False,
            dimensions=[QueryDimension(field=canonical_metric_text(DottedRef(parts=(display.name, f.name))),
                                       alias=f.name) for f in fields],
            order=query.order, limit=query.limit, offset=query.offset,
        ).model_copy(update={"name": query.name})  # a minted identity bypasses the name validator
        self.plan_stage(wrapper, chain=chain, stage_dataset=None, owner=owner)
        set_relation = PlannedSetRelation(
            name=relation, operation=query.operation, all=query.all, columns=[f.name for f in fields], types=types,
            inputs=[SetRelationInput(relation=s.relation_name, columns=[f.name for f in c]) for s, c in zip(schemas, public)],
        )
        planned = self.state.planned[-1]
        # The wrapper is the set query, which derives no keys.
        unkeyed = planned.stage_schema.model_copy(update={"key_basis": None}) if planned.stage_schema else None
        self.state.planned[-1] = planned.model_copy(update={"set_relation": set_relation, "stage_schema": unkeyed})
        if query.name and unkeyed is not None:
            self.state.schemas[query.name] = unkeyed

    def _null_fields(self, schema: StageSchema) -> Set[str]:
        """The public fields of stage ``schema`` that are NULL in every row: a NULL literal it projects."""
        planned = next((p for p in self.state.planned
                        if p.stage_schema is not None and p.stage_schema.relation_name == schema.relation_name), None)
        if planned is None:
            return set()
        slots = {s.id: s for s in planned.slots}
        public = [f.name for f in schema.fields if not f.hidden]
        keys = [slots[sid].key for sid in planned.projection if sid in slots]
        upstream = self.state.schemas.get(planned.source_relation)
        through = self._null_fields(upstream) if upstream is not None and upstream is not schema else set()
        return {name for name, key in zip(public, keys)
                if (isinstance(key, LiteralKey) and key.value is None)
                or (isinstance(key, FieldKey) and not key.path and key.leaf in through)}

    def _set_display(self, query: SetQuery) -> StageDisplay:
        """How the stage reading a set relation spells it: after the set query, unique among its group's stages."""
        own = self.state.displays.get(query.name) if query.name else None
        group = own.dataset if own is not None else None
        taken = [d.name for d in self.state.displays.values() if d.dataset == group]
        name = f"{own.name if own is not None else query.name or 'result'}_set"
        while match_name(name=name, declared=taken, quoted=False) is not None:
            name += "_"
        return StageDisplay(name=name, dataset=group)

    def _plan_stage(
        self, query: SlayerQuery, *, chain: Tuple[str, ...], stage_dataset: Optional[SlayerDataset],
        single: bool, owner: Optional[str], rows: "_Rows", bind_only: bool = False,
    ) -> None:
        for name in self._explicit_demands(query, chain=chain):
            self.ensure(name, chain=chain, explicit=True)
        for name in self._spine_demands(query):
            self.ensure(name, chain=chain, explicit=False)
        base = self.bundle
        while True:
            self.bundle = base
            with collect_metric_reads() as metrics:
                planned, failure, seen, stamped, hosted, joined = self._attempt(
                    query, stage_dataset=stage_dataset, single=single and not self.state.schemas, rows=rows,
                    bind_only=bind_only,
                )
            built, self.bundle = self.bundle, base
            seen = self._row_closed(seen, stamped=stamped)
            if self._splice_demand(seen, chain=chain):
                continue
            on_chain = sorted(n for n, strict in seen.items() if strict and n in chain)
            unspliceable = sorted(n for n, strict in seen.items() if strict and n in self.failures)
            if failure is not None:
                self._raise_failure(failure, on_chain=on_chain, unspliceable=unspliceable, chain=chain)
            assert planned is not None
            self.bundle = built
            if joined is not None:
                self._commit_joined(joined, key=query.name or "", before=base)
            if owner in self.state.spliced:
                self.state.spliced[owner].footprint |= self._read_placeholders(seen, planned=planned, metrics=metrics)
            self._record(hosted, planned=planned, stamped=stamped, seen=seen, chain=chain,
                         raw=[*on_chain, *unspliceable], owner=owner)
            return

    def _attempt(
        self, query: SlayerQuery, *, stage_dataset: Optional[SlayerDataset], single: bool, rows: "_Rows",
        bind_only: bool = False,
    ) -> "Tuple[Optional[PlannedQuery], Optional[Exception], Dict[str, bool], ResolvedSourceBundle, SlayerQuery, Optional[JoinedPopulation]]":
        """One planning attempt over the placeholders: its result or failure, what it traversed, the stage as
        hosted, and its joined relation's build (left in ``self.bundle``). An inferred stage whose metrics plan its
        rows is bound once under its host; its statement is emitted from the base its row plan picks (semantics
        Law 6)."""
        failure: Optional[Exception] = None
        planned: Optional[PlannedQuery] = None
        joined: Optional[JoinedPopulation] = None
        stamped: Optional[ResolvedSourceBundle] = None
        universe = None if isinstance(query.population, JoinedRelation) else self._universe(
            query, stage_dataset=stage_dataset, single=single)
        with observe_traversals() as seen:
            try:
                if universe is None:
                    query, joined = self._build_joined(query)
                    self.bundle = self._with_joined(joined)
                    with unobserved():
                        universe = self._universe(query, stage_dataset=joined.dataset, single=single)
                stamped = universe.model_copy(update={"row_supply": rows.supply, "stage_anchor": rows.anchor})
                if bind_only:  # bound as planning binds it: an inferred stage defers what its host cannot route
                    hosted = self._with_placeholders(stamped)
                    raise _Bound(bind_stage(query=query, bundle=hosted) if rows.anchor is None
                                 else bind_inferred_stage(query=query, bundle=hosted)[0])
                if rows.anchor is None:
                    planned = self._plan_once(query, bundle=self._with_placeholders(stamped), single=single)
                else:
                    stamped, planned = self._plan_inferred(query, bundle=stamped, single=single, rows=rows)
            except Exception as exc:  # noqa: BLE001 — a miss may be a missing splice; retried by the caller
                failure = exc
        if stamped is None:  # the joined relation failed to build
            stamped = self.bundle.model_copy(update={"population": None})
        return planned, failure, seen, stamped, query, joined

    def _plan_inferred(
        self, query: SlayerQuery, *, bundle: ResolvedSourceBundle, single: bool, rows: "_Rows",
    ) -> Tuple[ResolvedSourceBundle, PlannedQuery]:
        """An inferred stage bound once under its host and planned from the base its row plan picks: its bundle and
        its plan."""
        with self._spelled(query, single=single) as spellings:
            bundle, planned = self._bound_and_planned(query, bundle=bundle, single=single, rows=rows)
        return bundle, planned.model_copy(update={"stale_spellings": spellings,
                                                  "absent_values": self._staged_absent_values(planned, query=query)})

    def _bound_and_planned(
        self, query: SlayerQuery, *, bundle: ResolvedSourceBundle, single: bool, rows: "_Rows",
    ) -> Tuple[ResolvedSourceBundle, PlannedQuery]:
        assert rows.anchor is not None
        hosted = self._with_placeholders(bundle)
        host = hosted.population
        assert host is not None
        prebound, windowed, homes = bind_inferred_stage(query=query, bundle=hosted)
        plan = row_supply.stage_row_plan(windowed, homes=homes, host=host, bundle=hosted, anchor=rows.anchor,
                                         lower=compile_stages.LOWER_SINGLE_HOME)
        lowered = None if plan.supplied or plan.base == host.name else self._lowered(
            query, prebound=prebound, base=plan.base, host=hosted, single=single,
            frame=row_supply.stage_cells_frame(windowed, homes=homes, host=host, bundle=hosted, anchor=rows.anchor))
        if lowered is not None:
            supply = _stage_supply(rows, plan=plan)
            base_query, base_bundle, read = lowered
            emitted = base_bundle.model_copy(update={"row_supply": supply, "stage_anchor": rows.anchor})
            try:
                planned = self._planned(base_query, bundle=self._with_placeholders(emitted), single=single,
                                        prebound=read)
            except UnsafeRelationshipInputError:
                pass  # a reading the base reaches only across a fan-out
            else:
                return (bundle.model_copy(update={"row_supply": supply}),
                        planned.model_copy(update={"emitted_bundle": emitted}))
        if not plan.supplied and plan.base != host.name:
            # A base that cannot read every reference: the general row supply (semantics Law 6).
            plan = row_supply.stage_row_plan(windowed, homes=homes, host=host, bundle=hosted, anchor=rows.anchor,
                                             lower=False)
        if prebound.unrouted and row_supply.stage_reads_host_rows(
                windowed, plan=plan, homes=homes, host=host, bundle=hosted, anchor=rows.anchor):
            error: UnresolvableDimensionRelationshipError = next(iter(prebound.unrouted.values()))
            raise error
        bundle = bundle.model_copy(update={"row_supply": _stage_supply(rows, plan=plan)})
        return bundle, self._planned(query, bundle=self._with_placeholders(bundle), single=single, prebound=prebound)

    def _lowered(
        self, query: SlayerQuery, *, prebound: PreboundQuery, base: str, frame: Optional[KeyPath],
        host: ResolvedSourceBundle, single: bool,
    ) -> Optional[Tuple[SlayerQuery, ResolvedSourceBundle, PreboundQuery]]:
        """``query`` emitted from ``base``: hosted there, its universe, and its bound keys as ``base`` reads them;
        ``None`` when ``base`` cannot read one."""
        dataset = self.bundle.datasets_by_name.get(base)
        hosted = query.model_copy(update={"population": base})
        universe = self._universe(
            hosted, single=single,
            stage_dataset=None if dataset is None else query_host(self.bundle.factor_free(dataset), query=query))
        emitted = universe.population
        assert host.population is not None and emitted is not None
        read = row_supply.read_at_base(prebound, base=emitted, host=host.population,
                                       datasets_by_name=host.datasets_by_name, frame=frame)
        return None if read is None else (hosted, universe, read)

    def _row_closed(self, seen: Dict[str, bool], *, stamped: ResolvedSourceBundle) -> Dict[str, bool]:
        """``seen`` with every dataset the row definitions of the stage's host and strict reads read, as strict
        reads, resolved in the stage's universe."""
        universe = self._with_placeholders(stamped)
        datasets = universe.datasets_by_name
        seeds = [d for d in (universe.population, *(datasets.get(n) for n, strict in seen.items() if strict))
                 if d is not None]
        reads = row_read_closure(seeds, reachable=datasets, dialect=bundle_dialect(universe))
        return {**seen, **dict.fromkeys(sorted(reads), True)}

    def _with_placeholders(self, bundle: ResolvedSourceBundle) -> ResolvedSourceBundle:
        return bundle.model_copy(update={"referenced_datasets": [*bundle.referenced_datasets, *self._placeholders()]})

    def _read_placeholders(
        self, seen: Dict[str, bool], *, planned: PlannedQuery, metrics: List[DatasetMetric],
    ) -> Set[str]:
        """The ``{var}`` a stage depends on: the Mode-A surfaces of every stored dataset it reads (its joined datasets
        and cells' sources) and the saved metrics it reads. A splice reused under other values of them conflicts."""
        cells = {name for b in (planned.row_supply.branches if planned.row_supply else ())
                 for name in _cells_sources(b)}
        names = {n for n, strict in seen.items() if strict} | cells
        out: Set[str] = set().union(*(metric_placeholder_names(m) for m in metrics))
        for name in names:
            stored = None if name in self.bundle.query_backed else self.bundle.unbound_dataset(name)
            if stored is not None:
                out |= dataset_placeholder_names(stored, metrics=False)
        return out

    def _splice_demand(self, seen: Dict[str, bool], *, chain: Tuple[str, ...]) -> bool:
        """Splice every unspliced query-backed dataset an attempt touched; ``True`` if any was."""
        demand = sorted(
            n for n in seen
            if n in self.bundle.query_backed and n not in chain
            and n not in self.state.spliced and n not in self.inert
        )
        progressed = False
        for n in demand:
            progressed = self.ensure(n, chain=chain, explicit=False) or progressed
        return progressed

    def _raise_failure(
        self, failure: Exception, *, on_chain: List[str], unspliceable: List[str],
        chain: Tuple[str, ...],
    ) -> NoReturn:
        if unspliceable:
            # The stage reads a query-backed dataset that cannot be spliced: its error is the cause.
            raise self.failures[unspliceable[0]] from failure
        if on_chain:
            failure.add_note(
                f"(it reads query-backed dataset(s) {on_chain} still being planned: "
                f"{' -> '.join(chain)})"
            )
        raise failure

    def _plan_once(
        self, query: SlayerQuery, *, bundle: ResolvedSourceBundle, single: bool,
    ) -> PlannedQuery:
        with self._spelled(query, single=single) as spellings:
            planned = self._planned(query, bundle=bundle, single=single)
        return planned.model_copy(update={"stale_spellings": spellings,
                                          "absent_values": self._staged_absent_values(planned, query=query)})

    def _staged_absent_values(self, planned: PlannedQuery, *, query: SlayerQuery) -> List[AbsentValueWarning]:
        """``planned``'s absent-value warnings, each one not yet placed at a stage placed at ``query``'s."""
        stage = self._refusal_stage(query)
        return [w.model_copy(update={"part": w.part.model_copy(update={"stage": stage})})
                if w.part is not None and w.part.stage is None else w for w in planned.absent_values]

    @contextlib.contextmanager
    def _spelled(self, query: SlayerQuery, *, single: bool) -> Generator[List[Any], None, None]:
        """The stale spellings met while planning ``query``, each labelled by its stage."""
        display = self.state.displays.get(query.name) if query.name else None
        label = display.label if display else stage_label(name=query.name, index=len(self.state.planned))
        with collect_stale_spellings() as spellings, staged_refusals(self._refusal_stage(query)):
            if single:
                yield spellings
            else:
                with stale_spelling_stage(label):
                    yield spellings

    def _planned(
        self, query: SlayerQuery, *, bundle: ResolvedSourceBundle, single: bool,
        prebound: Optional[PreboundQuery] = None,
    ) -> PlannedQuery:
        if prebound is not None:
            check_inferred_stage(prebound, bundle=bundle)
        return plan_query(query=query, bundle=bundle, stage_schemas=None if single else self.state.schemas,
                          attaches=self.attaches, prebound=prebound)

    def _refusal_stage(self, query: SlayerQuery) -> Optional[str]:
        """The stage a refusal of ``query`` names: as the query list spells it; a spliced stored stage by its label."""
        display = self.state.displays.get(query.name) if query.name else None
        if display is None:
            return query.name
        return display.name if display.dataset is None else display.label

    def _universe(
        self, query: SlayerQuery, *, stage_dataset: Optional[SlayerDataset], single: bool,
    ) -> ResolvedSourceBundle:
        base = self.bundle.model_copy(update={"stage_displays": dict(self.state.displays)})
        if single:
            if stage_dataset is not None:
                base = _hosted(base, stage_dataset)
            return resolved_conditions(_framed(query=query, bundle=apply_query_extensions(query=query, bundle=base),
                                               placeholders=self._placeholders()))
        return resolved_conditions(_stage_bundle(
            query=query, bundle=base, stage_schemas=self.state.schemas,
            data_source=self.data_source,
            stage_dataset=stage_dataset or self.bundle.population,
            placeholders=self._placeholders(), reads=self.sibling_reads(query),
        ))

    def _placeholders(self) -> List[SlayerDataset]:
        return [
            m for n, m in self.bundle.query_backed.items()
            if n not in self.state.spliced and n not in self.state.schemas
        ]

    def _record(
        self, query: SlayerQuery, *, planned: PlannedQuery, stamped: ResolvedSourceBundle,
        seen: Dict[str, bool], chain: Tuple[str, ...], raw: List[str],
        owner: Optional[str],
    ) -> None:
        position = {
            p.stage_schema.relation_name: i
            for i, p in enumerate(self.state.planned) if p.stage_schema is not None
        }
        reads = self._stage_reads(query, seen=seen)
        # A set relation renders just before the stage reading it.
        position.update({n: len(self.state.planned) for n in reads if n not in position})
        def stamp(universe: ResolvedSourceBundle) -> ResolvedSourceBundle:
            # A read of a dataset still in flight, or one that failed to splice, stays in the
            # universe in stored form so its emission raises the cause.
            return universe.model_copy(update={
                "referenced_datasets": [*universe.referenced_datasets, *(self.bundle.query_backed[n] for n in raw)],
                "splice_chain": chain,
                "splice_failures": {n: self.failures[n] for n in raw if n in self.failures},
            })

        update: Dict[str, Any] = {"stage_reads": sorted(reads, key=position.__getitem__), "stage_bundle": stamp(stamped)}
        if planned.emitted_bundle is not None:
            update["emitted_bundle"] = stamp(planned.emitted_bundle)
        if planned.stage_schema is not None:
            update["stage_schema"] = self._stamped_schema(planned.stage_schema, query=query, owner=owner)
        planned = planned.model_copy(update=update)
        self.state.planned.append(planned)
        if query.name and planned.stage_schema is not None:
            self.state.schemas[query.name] = planned.stage_schema

    def _stage_reads(self, query: SlayerQuery, *, seen: Dict[str, bool]) -> Set[str]:
        """The stages ``query`` reads: its siblings, strictly seen splices, joined operands and their carried rows."""
        reads = self.sibling_reads(query)
        reads |= {
            n for n, strict in seen.items()
            if strict and (n in self.state.spliced or n in self.state.schemas)
        }
        reads |= set(self.joined_reads.get(query.name or "", ()))
        reads |= {r.name for n in reads if n in self.state.schemas
                  for c in self.state.schemas[n].carried_aliases for r in (c.rows, *c.rows.all_carried_rows)}
        return reads

    def _stamped_schema(self, schema: StageSchema, *, query: SlayerQuery, owner: Optional[str]) -> StageSchema:
        """``schema`` with ``query``'s display and, for the ``owner`` stage, its base time dimension."""
        update: Dict[str, Any] = {}
        display = self.state.displays.get(query.name) if query.name else None
        if display is not None:
            update["display"] = display
        if owner is not None and query.name == owner:
            update["default_time_dimension"] = self._base_time_dimension(owner)
        return schema.model_copy(update=update) if update else schema

    # -- splicing -------------------------------------------------------------
    def _explicit_demands(self, query: SlayerQuery, *, chain: Tuple[str, ...]) -> List[str]:
        names = [*population_operands(query.population), *extension_dataset_names(query)]
        return [n for n in dict.fromkeys(names) if n in chain or n in self.bundle.query_backed]

    def _spine_demands(self, query: SlayerQuery) -> List[str]:
        """Query-backed datasets a spine query names: the spine reaches them through their axes,
        known only once spliced."""
        if not is_spine_query(query):
            return []
        texts = [
            *(m.metric for m in query.metrics or []), *query.filter_conditions,
            *(d.field for d in query.dimensions or []),
        ]
        heads = {path[0] for t in texts for path in text_paths(t, root=None) if len(path) > 1}
        return [n for n in self.bundle.query_backed if n in heads]

    def ensure(self, name: str, *, chain: Tuple[str, ...], explicit: bool) -> bool:
        """Splice query-backed dataset ``name`` under ``chain``; ``False`` if it stays a placeholder."""
        if name in chain:
            if explicit:
                raise QueryBackedCycleError(path=[*chain[chain.index(name):], name])
            return False
        if chain and chain[-1] in self.state.spliced:
            self.state.spliced[chain[-1]].children.append(name)
        context = self._context(chain=(*chain, name))
        spliced = self.state.spliced.get(name)
        if spliced is not None:
            self._check_context(spliced, context)
            return True
        dataset = self.bundle.query_backed.get(name)
        if name in self.inert or dataset is None:
            return False
        if dataset.data_source and dataset.data_source != self.data_source:
            if explicit:
                raise ValueError(
                    f"Query-backed dataset {name!r} is in datasource {dataset.data_source!r}; "
                    f"a statement reads one datasource ({self.data_source!r})."
                )
            self.inert.add(name)
            return False
        before = self.state.snapshot()
        try:
            self._splice(name, dataset=dataset, chain=(*chain, name), context=context)
        except Exception as exc:
            if explicit:
                raise
            self.state = before
            self.inert.add(name)
            self.failures[name] = exc
            return False
        return True

    def _splice(
        self, name: str, *, dataset: SlayerDataset, chain: Tuple[str, ...], context: Dict[str, Any],
    ) -> None:
        stored = topologically_order_stages(list(dataset.source_queries or []))
        stages, displays = localize_stages(stored, dataset=name, identities=self.bundle.stored_identities.get(name),
                                           taken={*self.bundle.datasets_by_name, *self.bundle.query_backed})
        self.state.displays.update(displays)
        record = _Splice(
            dataset=name, context=context, identities=[q.name for q in stages if q.name],
            footprint=set().union(*(extract_placeholder_names(q) | extension_variable_refs(q) for q in query_stages(stages))),
        )
        self.state.spliced[name] = record
        own = {q.name for q in stages if q.name}
        localized = {stage.name: (original, stage) for original, stage in zip(stored, stages) if stage.name}
        order = stages_in_read_order(
            names=[q.name for q in stages[:-1] if q.name], root=stages[-1].name, displays=self.state.displays,
            reads=lambda ident: self.sibling_reads(localized[ident][1], siblings=own),
        )
        # Lazy: the order asks each stage's reads again once the stage before it is planned.
        for original, stage in itertools.chain((localized[ident] for ident in order), [(stored[-1], stages[-1])]):
            if isinstance(stage, SetQuery):
                self.plan_set(stage, chain=chain, owner=name)
                continue
            key = (name, original.name or ROOT_STAGE)
            anchor = self.bundle.stored_anchors.get(key)
            if anchor is not None and anchor.host is not None:
                stage = stage.model_copy(update={"population": anchor.host})
            prepared, source, placeholders, _variables = self._prepare(stage, chain=chain, private=own)
            record.footprint |= placeholders
            self.plan_stage(prepared, chain=chain, stage_dataset=source, owner=name,
                            variables=self._stage_layers(prepared, chain=chain),
                            row_supply=self.bundle.stored_supplies.get(key), anchor=anchor)
        for child in record.children:
            if child in self.state.spliced:
                record.footprint |= self.state.spliced[child].footprint
        record.context = self._context(chain=chain)

    def _prepare(
        self, stage: SlayerQuery, *, chain: Tuple[str, ...], private: Set[str],
    ) -> "Tuple[SlayerQuery, Optional[SlayerDataset], Set[str], Dict[str, Any]]":
        """A spliced stage, normalized and with its lexically layered variables
        substituted; its own source dataset with its Mode-A surfaces substituted
        (``None`` when it reads a sibling or a joined relation); the placeholders that source reads; and those
        variables."""
        base_name = stage.population_name
        source = None
        if not isinstance(stage.population, JoinedRelation) and base_name not in private \
                and base_name not in self.bundle.query_backed and base_name not in chain:
            source = self._resolve_stage_dataset(stage.population)
            source = query_host(source, query=stage) if source is not None else None
        norm = normalize_query(stage, dataset=with_own_extension(source, stage))
        stage = norm.query if norm.query is not None else stage
        variables = {
            **((source.query_variables if source is not None else None) or {}),
            **self._chain_variables(chain),
            **self.outer_variables,
            **(stage.variables or {}),
            **self.bundle.runtime_variables,
        }
        stage = bind_extension_metrics(
            query=apply_variables_to_query(query=stage, variables=variables), variables=variables,
        )
        if source is None:
            return stage, None, set(), variables
        layers = self._stage_layers(stage, chain=chain)
        bound = bind_dataset(source, layers=layers, bundle=self.bundle)
        if source.name in self.bundle.unbound_datasets:
            # Rebuilt from its stored definition: resolved as the statement's datasets were, among this stage's peers.
            bound = resolve_rebound(bound, bundle=bind_read_datasets(self.bundle, layers=layers), layers=layers)
        return stage, bound, dataset_placeholder_names(source, metrics=False), variables

    def _stage_layers(self, stage: SlayerQuery, *, chain: Tuple[str, ...]) -> Dict[str, Any]:
        """A spliced stage's own variable layers, without any dataset's defaults."""
        return {**self._chain_variables(chain), **self.outer_variables, **(stage.variables or {}),
                **self.bundle.runtime_variables}

    def _resolve_stage_dataset(self, spec) -> Optional[SlayerDataset]:
        """A spliced stage's own source dataset; ``None`` when it reads a sibling."""
        if source_name_if_sibling(spec=spec, sibling_names=set(self.state.schemas)) is not None:
            return None
        base = self.bundle.unbound_dataset(spec) if isinstance(spec, str) else None
        if base is None or base.source_queries:
            raise ValueError(f"Dataset {spec!r} not found")
        return base

    def _base_time_dimension(self, name: str) -> Optional[str]:
        dataset = self.bundle.query_backed[name]
        private = {q.name: q for q in query_stages(dataset.source_queries or []) if q.name}
        stages = topologically_order_stages(list(dataset.source_queries or []))
        if not stages or isinstance(stages[-1], SetQuery):
            return None
        spec = follow_sibling_chain(spec=stages[-1].population, named_queries=private)
        base = self.bundle.datasets_by_name.get(spec) if isinstance(spec, str) else None
        return base.effective_default_time_dimension if base is not None else None

    def _chain_variables(self, chain: Tuple[str, ...]) -> Dict[str, Any]:
        """The enclosing query-backed datasets' variables, outer ones overriding inner."""
        out: Dict[str, Any] = {}
        for name in reversed(chain):
            dataset = self.bundle.query_backed.get(name)
            out.update(dataset.query_variables if dataset is not None else {})
        return out

    def _context(self, *, chain: Tuple[str, ...]) -> Dict[str, Any]:
        return {**self._chain_variables(chain), **self.outer_variables, **self.bundle.runtime_variables}

    def _check_context(self, spliced: _Splice, context: Dict[str, Any]) -> None:
        """A dataset spliced once must not be reached under disagreeing variables."""
        differing = sorted(
            k for k in spliced.footprint if spliced.context.get(k) != context.get(k)
        )
        if not differing:
            return
        message = (
            f"Query-backed dataset {spliced.dataset!r} is read under conflicting values of "
            f"variable(s) {differing}; one statement splices it once."
        )
        self.state.planned = [
            p.model_copy(update={"splice_conflict": message})
            if p.stage_schema is not None and p.stage_schema.relation_name in spliced.identities
            else p
            for p in self.state.planned
        ]


def zoned_bundle(bundle: ResolvedSourceBundle, *, zone: Optional[str]) -> ResolvedSourceBundle:
    """``bundle`` for a stage in ``zone``: its "now" is the execution's one clock reading taken there."""
    if zone == bundle.time_zone:
        return bundle
    reading = bundle.clock_reading if bundle.clock_reading is not None else bundle.now
    return bundle.model_copy(update={"time_zone": zone, "now": wall_clock(reading, zone)})


def bind_dataset(
    dataset: SlayerDataset, *, layers: Mapping[str, Any], bundle: ResolvedSourceBundle,
) -> SlayerDataset:
    """``dataset``'s ``{var}`` bound under its own defaults and the query's ``layers`` (never another dataset's
    defaults): a query-backed dataset's saved metrics only, a rendered dataset unchanged. A block-bearing dataset
    always runs, so its ``{? ?}`` collapse; a portable field expression is bound where it is resolved."""
    if dataset.source_dataset_origin is not None:
        return dataset
    key = ("bind_dataset", id(dataset), tuple(sorted((k, repr(v)) for k, v in layers.items())),
           bundle.datasource_type, bundle.dialect)
    return memoised(key, holds=(dataset,), build=lambda: _bind_dataset(
        dataset, layers=layers, datasource_type=bundle.datasource_type, dialect_name=bundle.dialect))


def _bind_dataset(dataset: SlayerDataset, *, layers: Mapping[str, Any], datasource_type: Optional[str],
                  dialect_name: str) -> SlayerDataset:
    variables = {**(dataset.query_variables or {}), **layers}
    if dataset.source_queries:
        return bind_dataset_metrics(dataset, variables=variables)
    dialect = dialect_for_ds_type(datasource_type) if datasource_type else get_dialect(dialect_name)
    return substitute_dataset_sql_surfaces(
        dataset=dataset, variables=variables, bind_mode_a=partial(bind_mode_a, dialect=dialect),
        runs=dialect.sqlglot_name,
    )


def resolve_rebound(
    dataset: SlayerDataset, *, bundle: ResolvedSourceBundle, layers: Mapping[str, Any],
) -> SlayerDataset:
    """``dataset``, freshly bound from its stored definition, resolved for the datasource like the statement's
    datasets, among its peers' bound forms before resolution, its portable expressions bound under ``layers``;
    unchanged before the bundle is resolved."""
    if bundle.live_source_types is None or dataset.source_queries:
        return dataset
    return resolved_dataset(dataset, ds_type=bundle.datasource_type, datasets=_definition_peers(bundle),
                            live=bundle.live_source_types.get(dataset.name, {}),
                            reading=Reading(variables={**(dataset.query_variables or {}), **layers}, now=bundle.now,
                                            units=bundle.granularities))


def _definition_peers(bundle: ResolvedSourceBundle) -> List[SlayerDataset]:
    """The datasets a row definition binds against: each as bound before resolution, a query-backed one not yet
    spliced as stored."""
    held = {d.name for d in bundle.referenced_datasets}
    peers = [bundle.unresolved_datasets.get(d.name, d) for d in bundle.referenced_datasets]
    return [*peers, *(d for n, d in bundle.query_backed.items() if n not in held)]


def bind_read_datasets(bundle: ResolvedSourceBundle, *, layers: Mapping[str, Any]) -> ResolvedSourceBundle:
    """``bundle`` with its population and every dataset it reads, query-backed ones included, bound under ``layers``
    from their unbound definitions, which it keeps for a stage that rebinds under its own. A Mode-A surface or saved
    metric lacking a value carries its ``binding_error`` to where it is read; the population's own ``sql`` and
    ``filters`` raise here. A portable field expression is bound where it is resolved."""
    unbound = dict(bundle.unbound_datasets)
    rebuilt: Dict[str, SlayerDataset] = {}

    def bound(dataset: SlayerDataset) -> SlayerDataset:
        return _bound_read(dataset, layers=layers, bundle=bundle, unbound=unbound, rebuilt=rebuilt)

    population = None if bundle.population is None else bound(bundle.population)
    if population is not None and population.binding_error is not None:
        raise population.binding_error

    def read(dataset: SlayerDataset) -> SlayerDataset:
        return population if population is not None and dataset.name == population.name else bound(dataset)

    referenced = [read(m) for m in bundle.referenced_datasets]
    query_backed = {n: read(d) for n, d in bundle.query_backed.items()}
    out = bundle.model_copy(update={
        "population": population, "referenced_datasets": referenced, "unbound_datasets": unbound,
        "query_backed": query_backed, "variable_layers": dict(layers),
        "unresolved_datasets": {**bundle.unresolved_datasets, **rebuilt},
    })
    return _resolve_rebuilt(out, rebuilt=rebuilt, layers=layers) if rebuilt else out


def _bound_read(
    dataset: SlayerDataset, *, layers: Mapping[str, Any], bundle: ResolvedSourceBundle,
    unbound: Dict[str, SlayerDataset], rebuilt: Dict[str, SlayerDataset],
) -> SlayerDataset:
    """``dataset`` bound under ``layers`` from its unbound definition, recorded in ``unbound`` and ``rebuilt``."""
    stored = unbound.get(dataset.name)
    base = dataset if stored is None else stored
    out = bind_dataset(base, layers=layers, bundle=bundle)
    if out is not base or portable_placeholder_names(base):
        unbound.setdefault(dataset.name, base)
    if stored is not None:
        rebuilt[dataset.name] = out
    return out


def _resolve_rebuilt(
    bundle: ResolvedSourceBundle, *, rebuilt: Mapping[str, SlayerDataset], layers: Mapping[str, Any],
) -> ResolvedSourceBundle:
    """``bundle`` with the ``rebuilt`` datasets (bound from their stored definitions) resolved as the statement's
    datasets were, among its bound peers, under ``layers``."""
    resolved = {name: resolve_rebound(d, bundle=bundle, layers=layers) for name, d in rebuilt.items()}
    population = bundle.population
    return bundle.model_copy(update={
        "population": None if population is None else resolved.get(population.name, population),
        "referenced_datasets": [resolved.get(d.name, d) for d in bundle.referenced_datasets],
    })


def _cells_sources(branch: PlannedRowBranch) -> Set[str]:
    """The datasets a supply branch's cells (and its restrictions') are read from."""
    out: Set[str] = set()
    pending = [branch]
    while pending:
        b = pending.pop()
        own = b.cells.stage_bundle.population if b.cells.stage_bundle is not None else None
        out |= {own.name} if own is not None else set()
        pending.extend(b.restrict)
    return out


def _statement_bundle(bundle: ResolvedSourceBundle) -> ResolvedSourceBundle:
    """``bundle`` holding no query-backed dataset in stored form, its population included: each is read once
    spliced."""
    population = bundle.population
    return bundle.model_copy(update={
        "population": None if population is not None and population.name in bundle.query_backed else population,
        "referenced_datasets": [m for m in bundle.referenced_datasets if m.name not in bundle.query_backed]})


def _two_forms(name: str) -> RuntimeError:
    return RuntimeError(f"dataset {name!r} reaches the stage planner in two forms")


def _one_form(*maps: Mapping[str, SlayerDataset]) -> Dict[str, SlayerDataset]:
    """``maps`` merged; a name two of them hold is refused."""
    out: Dict[str, SlayerDataset] = {}
    for found in maps:
        for name, dataset in found.items():
            if name in out:
                raise _two_forms(name)
            out[name] = dataset
    return out


def _hosted(bundle: ResolvedSourceBundle, dataset: SlayerDataset) -> ResolvedSourceBundle:
    """``bundle`` hosted at ``dataset``, the former host kept in its universe."""
    refs = bundle.referenced_datasets
    old = bundle.population
    if old is not None and bundle.get_referenced_dataset(old.name) is None:
        refs = [*refs, old]
    return bundle.model_copy(update={"population": dataset, "referenced_datasets": refs})


def plan_stages(
    *,
    queries: "Sequence[SlayerQuery | SetQuery]",
    bundle: ResolvedSourceBundle,
) -> List[PlannedQuery]:
    """Plan a multi-stage DAG: topo sort, then plan each stage against its own resolved
    source + already-planned siblings' synthetic datasets, splicing every stored
    query-backed dataset a stage reads before it; each plan records its sibling reads
    and is stamped with its per-stage bundle. A named stage reads its datasets bound under its own layers."""
    return _planned_stages(queries=queries, bundle=bundle)


class _Bound(Exception):
    """A stage bound and not planned: its bound inputs."""

    def __init__(self, prebound: PreboundQuery) -> None:
        super().__init__("bound, not planned")
        self.prebound = prebound


def bind_root(*, queries: "Sequence[SlayerQuery | SetQuery]", bundle: ResolvedSourceBundle) -> Optional[PreboundQuery]:
    """The root of ``queries`` bound over its sibling stages as planned, unchecked and unplanned; ``None`` for a set
    query."""
    try:
        _planned_stages(queries=queries, bundle=bundle, bind_root=True)
    except _Bound as bound:
        return bound.prebound
    return None


def _planned_stages(
    *, queries: "Sequence[SlayerQuery | SetQuery]", bundle: ResolvedSourceBundle, bind_root: bool = False,
) -> List[PlannedQuery]:
    """``plan_stages``; with ``bind_root`` the root stage is bound and not planned (``_Bound``)."""
    ordered = topologically_order_stages(list(queries), displays=bundle.stage_displays)
    root = ordered[-1]
    planner = _StagePlanner(bundle=bundle, outer_variables=dict(root.variables or {}) if isinstance(root, SlayerQuery) else {},
                            time_zone=root.time_zone if isinstance(root, SlayerQuery) else None)
    named_stages = {q.name: q for q in ordered if q.name}
    # A hop into a sibling is a read known only once the stages before it are planned.
    order = stages_in_read_order(
        names=[q.name for q in ordered[:-1] if q.name], root=root.name, displays=bundle.stage_displays,
        reads=lambda name: planner.sibling_reads(named_stages[name], siblings=set(named_stages)),
    )
    for q in itertools.chain((named_stages[name] for name in order), [root]):
        _plan_entry(planner, q, bundle=bundle, single=len(ordered) == 1, root=q is root, bind_only=bind_root)
    table = planner.attaches.resolved()
    return [p.model_copy(update={"attached_types": table}) for p in planner.state.planned]


def _plan_entry(planner: _StagePlanner, q: "SlayerQuery | SetQuery", *, bundle: ResolvedSourceBundle, single: bool,
                root: bool, bind_only: bool) -> None:
    """Plan one stage ``q`` of ``planner``'s query; the root is only bound under ``bind_only``."""
    if isinstance(q, SetQuery):
        planner.plan_set(q, chain=bundle.splice_chain)
        return
    named = q.name if not root else None
    planner.plan_stage(
        q, chain=bundle.splice_chain, single=single,
        stage_dataset=bundle.stage_source_datasets.get(named) if named else None,
        row_supply=bundle.row_supplies.get(q.name or ROOT_STAGE),
        anchor=bundle.stage_anchors.get(q.name or ROOT_STAGE),
        variables=bundle.stage_variable_layers.get(named) if named else None,
        bind_only=bind_only and root,
    )


_NUMERIC_ORDER = (DataType.INTEGER, DataType.DECIMAL, DataType.FLOAT)


def _common_type(types: List[DataType]) -> Optional[DataType]:
    """The one type every one of ``types`` converts to, NULL-only (opaque) inputs taking the others'; ``None`` when
    there is none."""
    known = [t for t in dict.fromkeys(types) if t is not DataType.OPAQUE] or [DataType.OPAQUE]
    if len(known) == 1:
        return known[0]
    if all(t in _NUMERIC_ORDER for t in known):
        return max(known, key=_NUMERIC_ORDER.index)
    if all(t.kind in (TypeKind.DATE, TypeKind.TIMESTAMP) for t in known):
        stamps = [t for t in known if t.kind is TypeKind.TIMESTAMP]
        return stamps[0] if len(set(stamps)) == 1 else None
    return None


def _set_types(query: SetQuery, *, fields: List[List[Any]], null_only: List[Set[str]]) -> List[DataType]:
    """Each result column's type, the common type of its inputs' columns, a column NULL in every row of its input
    taking the others' type; mismatched counts or types refused."""
    width = len(fields[0])
    if any(len(c) != width for c in fields):
        counts = ", ".join(str(len(c)) for c in fields)
        raise SetOperationError(construct=query.operator, position=None,
                                reason=f"its inputs have different column counts ({counts})")
    out = []
    for i in range(width):
        types = [DataType.OPAQUE if c[i].name in nulls else c[i].datatype for c, nulls in zip(fields, null_only)]
        common = _common_type(types)
        if common is None:
            shown = ", ".join(t.value for t in types)
            raise SetOperationError(construct=query.operator, position=i + 1,
                                    reason=f"its inputs' column {i + 1} types ({shown}) have no common type")
        out.append(common)
    return out
