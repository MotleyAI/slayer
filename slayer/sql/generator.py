"""SQL generator — converts a ``PlannedQuery`` to SQL via sqlglot AST."""

import logging
import re
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import (
    AbstractSet,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Mapping,
    Literal,
    Optional,
    Set,
    Tuple,
    cast,
)

from datetime import date, datetime, timedelta
from decimal import Decimal
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression
from sqlglot.optimizer.scope import Scope, traverse_scope

from slayer.core.enums import (
    BUILTIN_AGGREGATIONS,
    BUILTIN_AGGREGATION_PARAM_ORDER,
    DataType,
    JoinType,
    TimeGranularity,
)
from pydantic import BaseModel, ConfigDict, Field, InstanceOf

from slayer.core.errors import (
    AggregationNotAllowedError,
    MaterialisationStageError,
    RenderContextMissingFacilityError,
    DatasetFieldCycleError,
    DatasetFilterCycleError,
    QueryBackedCycleError,
    VariableError,
    UnknownReferenceError,
    UnsupportedJoinError,
)
from slayer.core.enums import RANK_FAMILY_TRANSFORMS
from slayer.core.field_expression import portable_text
from slayer.core.granularity import CustomGranularity, Granularity, granularity_parts, nests_into
from slayer.core.granularity import bucket_type as granularity_bucket_type
from slayer.core.time_spine import TIME_SPINE_FIELD, is_spine, spine_field
from slayer.core.time_bounds import is_frame_bound
from slayer.core.time_zones import CIVIL
from slayer.core.keys import PathToken, CORRELATION_PATH, KeyPath, path_order, split_top_level_and, filters_rows, restricts_own_rows, BOOL_CONNECTIVE_OPS, KIND_POLICY, REGROUP_LEAF_PREFIX, is_slot_composite, is_query_window, TEMPORAL_TYPES, VALUE_KEY_TYPES, AggregateKey, SourceMeasureKey, AttachedKey, ArithmeticKey, CastKey, FieldKey, FieldSqlKey, FieldTypeFn, InKey, ListSetKey, LiteralKey, Phase, ScalarCallKey, StarKey, TimePointCmpKey, TimeTruncKey, TransformKey, TRANSFORM_KINDS, ValueKey, WindowKey, aggregation_source_type, display_token, is_ranked, field_path, date_add_type, is_boolean_shaped, parameter_row_leaves, shift_offset_of, source_anchor_path, substitute_value_keys, list_valued, literal_type, value_type, walk_value_keys, TEXT_RESULT_SCALARS
from slayer.core.relationship_walker import (
    OrientedRelationship,
    aggregation_owner,
    follow,
    instant_sources,
    is_lateral_edge,
    is_unrelated_edge,
    relationship_key_fields,
    dataset_field_type,
    provably_to_one,
    resolved_terminal,
    trusted_to_one,
)
from slayer.core.models import (
    declared_columns,
    DatasetField, EmptyList, EmptyValue, aggregation_definition, empty_value, rendered_expression,
)
from slayer.core.refs import EXPRESSION_SOURCE_KINDS as _EXPRESSION_SOURCE_KINDS, key_display
from slayer.core.window_duration import WINDOW_UNIT_GRANULARITY
from slayer.sql.field_expansion import (
    is_trivial_base,
    collect_root_scope_joined_paths,
    expand_field_definition_parts_ast,
    wrap_field_filter_ast,
)
from slayer.sql.zoned_read_check import maybe_check_zoned_reads
from slayer.sql.zoned_reads import (
    STORED, VALUE, Context, ReadSite, apply_reads, field_for_column, is_list_position, mark_read, read_column,
    source_zone, zone_setting,
)
from slayer.ir.planned import (
    PlannedFill,
    slots_in_phase,
    plan_value_keys,
    JoinedOperand,
    JoinedTree,
    PlannedAliasRelation,
    PlannedJoinedRelation,
    AssociationProducerKernel,
    AttachedType,
    DerivedKey,
    WindowedKey,
    derived_key,
    EntityDedup,
    MaskTyping,
    PlannedQuery,
    PlannedRowBranch,
    PlannedSetRelation,
    PopulationWindows,
    window_field,
    RankedGrainMember,
    RankedProducerKernel,
    RegroupAttachPlan,
    RegroupSubstitution,
    SemiJoinFilter,
    SemiJoinHop,
    SetRelationInput,
    SingleValueProducerKernel,
    SpineFactor,
    StageKind,
    TrailingWindowProducerKernel,
    ValueSlot,
    is_spliced,
    regroup_producer_identity,
    validate_grain_determination,
)
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql._identifier_fit import fit_identifier, overlimit_tokens
from slayer.sql import staged_plan
from slayer.sql.staged_plan import sole_aggregate_slot
from slayer.sql.dialects import SqlDialect, get_dialect
from slayer.sql.dialects.base import (
    COMPARISON_NODES, LIST_POSITION, LIST_VALUE, ArrayAggOrder, CorrelatedReads, bare_comparands, stating_nulls,
)
from slayer.sql.untrusted_projection import mark_carried, mark_untrusted, project_untrusted_hops
from slayer.sql.conditioned_joins import (
    HopSide, RenderedCondition, bounded_condition, conditioned_hops, native_match, rendered_condition,
    stamp_conditioned,
)
from slayer.sql.naming import (
    OUTER_WRAP_ALIAS,
    base_identifier,
    windowed_column,
    AliasAllocator,
    identified_datasets,
    canonical_aggregate_alias,
    cte_name_from_alias,
    dialect_folds_case,
    expression_source_leaf,
    flat_name,
    key_identifier,
    maybe_quote_ident,
    nested_window_columns,
    internal_result_key,
    next_slot_result_key,
    result_key_from_alias,
    quote_mixed_case_identifiers,
    relation_column,
)
from slayer.sql.render.cte_assembly import (
    CteEntry,
    assemble_with_chain,
    cte_entry,
    reachable_cte_entries,
    rename_embedded_ctes,
    share_relations,
)
from slayer.sql.render.nodes import Node, NodePhase, fusion_blockers
from slayer.sql.render.joins import (
    AttachedValue,
    GrainPair,
    build_grain_joinback_condition,
    temporal_sides,
    grain_alias_field,
)
from slayer.sql.render.order_terms import (
    HOST_BASE_SCOPES,
    OrderEnv,
    OrderScope,
    OrderSlotNotMaterialisedError,
    ScopedOrder,
    resolve_order_term,
)
from slayer.sql.render.ranked import (
    RANK_KEY_FIELD,
    RANK_PASS_FIELD,
    RANK_VALUE_FIELD,
    RANKED_SOURCE_ALIAS,
    RankedGrainProjection,
    build_rank_field,
    build_rank_key,
    build_ranked_cte_select,
    build_ranked_pick,
    ranked_ordered,
)
from slayer.sql.render.aggregates import (
    AggregateSpec,
    aggregate_input,
    apply_aggregate,
    is_builtin_agg,
    render_aggregate,
    resolve_agg_entry,
)
from slayer.sql.render.parse import apply_ast_rewrites, parse_expression, parse_predicate, parse_table
from slayer.sql.sql_template import SqlTemplate, SqlTemplateError, sql_template
from slayer.sql.render.row_expr import _literal, bucket_operand, render_bucket, slot_cast_type
from slayer.sql.render.value_expr import (
    AliasFacilities,
    CompositeFacilities,
    FilterFacilities,
    RenderContext,
    _ranked_value_cast_type,
    _wrap_cast_for_type,
    contains_aggregate,
    keeps_native_type,
    render_value_key,
    rewrite_log_alias,
)
from slayer.sql.scope import ScopeFrame, with_attached_types
from slayer.sql.scope_check import maybe_validate_scopes
from slayer.sql.minted_columns import collecting_minted, record_minted
from slayer.ir.bound import BoundExpr
from slayer.sql.type_probe import TypeProbe, mint_type_probe
from slayer.sql.stage_wrapper import (
    build_flat_rename_wrapper,
    unmangle_dotted_table_refs,
)
from slayer.core.models import SlayerDataset

def _always() -> Expression:
    """The keyless join condition: every row meets every row of the other side."""
    return exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(1))


#: A combined join-back member: ``(host alias, producer column, producer type, host key)``.
_JoinbackPair = Tuple[str, str, Optional[DataType], Any]


def _joins_in_dependency_order(
    joinbacks: Sequence[Tuple[str, List[_JoinbackPair]]], *,
    reads: Callable[[List[_JoinbackPair]], Set[str]],
) -> List[Tuple[str, List[_JoinbackPair]]]:
    """``joinbacks`` stably ordered so each CTE joins after the CTEs its join members ``reads``."""
    pending, out, joined = list(joinbacks), [], set()
    while pending:
        ready = [j for j in pending if reads(j[1]) - {j[0]} <= joined]
        if not ready:
            raise RuntimeError(f"Combined join-backs read each other: {[j[0] for j in pending]!r}.")
        out.extend(ready)
        joined.update(j[0] for j in ready)
        pending = [j for j in pending if j not in ready]
    return out


class ResolvedAggKwarg(BaseModel):
    """A parameter value resolved to SQL (a literal, or a key rendered through a scope)."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    kind: Literal["expr"] = "expr"
    value: Expression
    input_type: DataType | None


class AggRenderSpec(BaseModel):
    """Typed input record for the dialect-aware aggregation builders; ``expression`` is
    the rendered template (``None``: a built-in builder), never the definition."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    sql: str | None

    name: str

    dataset_name: str

    aggregation: str

    alias: str

    expression: Optional[str] = None

    agg_kwargs: Dict[str, ResolvedAggKwarg] = {}

    time_field: Optional[str] = None

    type: Optional[DataType] = None

    field_type: Optional[DataType] = None

    #: The aggregated value's type as the aggregation reads it (a BOOLEAN is lowered to its integer).
    input_type: Optional[DataType] = None

    #: An expression source's rendered value, never re-parsed from text.
    value: Optional[Expression] = None

    #: The engine's ``AGG`` of a source measure (``SourceMeasureKey``).
    measure: bool = False

    #: A list aggregation's element type (the input's type).
    element_type: Optional[DataType] = None

    #: ``ARRAY_AGG``'s ``DISTINCT``, rendered ``ORDER BY`` keys and ``FILTER`` condition, and its value as written.
    distinct: bool = False
    order: Tuple[ArrayAggOrder, ...] = ()
    mask: Optional[Expression] = None
    argument: Optional[str] = None


def _derived_fill(fill: PlannedFill, *, fills: Sequence[PlannedFill], slot_of: Callable[[str], ValueSlot]) -> bool:
    """``fill``'s member is a coarser bucket of another filled member's column: derived from it, never crossed."""
    member = slot_of(fill.column).key
    return isinstance(member, TimeTruncKey) and any(
        isinstance(other, TimeTruncKey) and other != member and other.source == member.source
        and nests_into(other.granularity, member.granularity)
        for other in (slot_of(f.column).key for f in fills if f is not fill))


def _crossed(union: Expression, *, columns: Sequence[str], filled: Mapping[str, Expression],
             sources: Sequence[Expression]) -> exp.Select:
    """Each filled column's values crossed with ``union``'s distinct tuples of the other columns; with no other
    column, with the unit, even over no rows."""
    crossed = exp.Select().select(*(
        (filled[c] if c in filled else relation_column(c, relation="_tuples")).as_(c, quoted=True)
        for c in columns)).distinct()
    rest = list(sources)
    if all(c in filled for c in columns):
        crossed = crossed.from_(rest.pop(0))
    else:
        crossed = crossed.from_(exp.Subquery(this=union.copy(), alias=exp.TableAlias(this=exp.to_identifier("_tuples"))))
    for source in rest:
        crossed = crossed.join(source, join_type="CROSS")
    return crossed


def _supply_union(branches: Sequence[Expression], *, keyed: bool) -> Expression:
    """A row supply's keys: its branches' distinct union; a dimensionless stage's, the unit's one row (semantics
    Axiom 12.4)."""
    if not branches:
        if keyed:
            raise ValueError("a row supply with dimensions has no branch")
        return exp.select(exp.alias_("1", "__unit", quoted=True))
    union = branches[0]
    for b in branches[1:]:
        union = exp.union(union, b, distinct=True)
    return union


def _keys_joined_to_host(wrapped: exp.Select, *, host: str, on: Optional[Expression]) -> exp.Select:
    """The keys left-joined to the host's base; the unit's one row survives a host base with none."""
    if not wrapped.expressions:
        wrapped = wrapped.select(exp.alias_(exp.Literal.number(1), "_placeholder"))
    return wrapped.join(host, on=on if on is not None else exp.EQ(
        this=exp.Literal.number(1), expression=exp.Literal.number(1)), join_type="LEFT")


def _is_spine_bucket(key: Any, *, spine: SpineFactor) -> bool:
    """A bucket of the spine field, as a spine stage's host reads it."""
    return isinstance(key, TimeTruncKey) and isinstance(key.source, FieldKey) \
        and key.source.leaf == TIME_SPINE_FIELD and source_anchor_path(key.source) in ((), spine.path)


#: Window transforms stepping along the time axis one value per cell.
_ROW_STEP_TRANSFORMS = frozenset({"cumsum", "lag", "lead"})
#: What an aggregation reads per row besides a field: an expression, or an attached value (a query window).
_AGGREGATED_EXPRESSIONS = (*_EXPRESSION_SOURCE_KINDS, AttachedKey)


def _key_equality(left: Expression, right: Expression) -> exp.EQ:
    left, right = bare_comparands(left, right)
    return exp.EQ(this=left, expression=right)


def _strip_declared_cast(expr: Expression) -> Expression:
    """Unwrap one declared-type ``CAST`` a derived-field expansion added."""
    return expr.this if isinstance(expr, exp.Cast) else expr


class _WindowedEmission(BaseModel):
    """Renderer-internal field bundle for one trailing-window emission"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    aggregate_slot_id: str
    agg: str
    window_parts: List[Tuple[int, str]]
    window_granularity: Granularity
    window_time_dimension_slot_id: str
    dimension_slot_ids: List[str]
    other_time_dimension_slot_ids: List[str]
    grain_slot_ids: List[str]
    where_filter_ids: List[str]
    #: Set for a windowed first/last: the interval-row ranking key (_w_rank).
    ranking_time_key: Any = None
    #: Reference-bearing parameters read per interval row as _src._w_p<i>.
    picked_params: List[Any] = []
    #: Over an operand's cells: each cell's window time (its bucket start).
    cell_time: Any = None


class _StageRows(BaseModel):
    """An inferred stage's row-supply relation and its column per grain key."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    relation: str
    columns: Dict[Any, str]


def _check_stage_rows_named(stage_rows: Optional[_StageRows], *, key_names: Dict[str, str],
                            slots_by_id: Dict[str, ValueSlot]) -> None:
    """Refuse a stage's rows whose columns are named apart from its base's dimension columns."""
    if stage_rows is not None and any(stage_rows.columns.get(slots_by_id[sid].key) != name
                                      for sid, name in key_names.items()):
        raise ValueError("the stage's rows were named apart from its base's dimension columns")


class _WindowRows(BaseModel):
    """A windowed producer's cells read from its stage's rows: the relation and its column per producer slot."""

    model_config = ConfigDict(frozen=True)

    relation: str
    columns: Dict[str, str]


class _AttachedCte(BaseModel):
    """A rendered row-attached value: its producer CTE, the answer column and each grain slot's column and type."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    cte_name: str
    answer: AttachedValue
    grain: Dict[str, Tuple[str, Optional[DataType]]]


def _attached_names(keys: Iterable[ValueKey]) -> Set[str]:
    return {k.attach for key in keys for k in walk_value_keys(key) if isinstance(k, AttachedKey)}


def _joined_in_semi_join(key: AttachedKey) -> bool:
    """A semi-join joins an attached value itself when a member lies across its hops; one on the outer row only is
    the outer row's own."""
    return any(isinstance(r, (FieldKey, FieldSqlKey)) and r.path for m in key.members for r in walk_value_keys(m))


def _grain_dependency_order(keys: Iterable[AttachedKey]) -> List[AttachedKey]:
    """``keys`` deduplicated, each after every attached value its grain members read."""
    ordered: Dict[AttachedKey, None] = {}

    def visit(key: AttachedKey) -> None:
        if key in ordered:
            return
        for _slot, member in key.on:
            for inner in walk_value_keys(member):
                if isinstance(inner, AttachedKey) and inner != key:
                    visit(inner)
        ordered[key] = None

    for key in keys:
        visit(key)
    return list(ordered)


def _row_attaches(planned_query: PlannedQuery) -> List[RegroupAttachPlan]:
    """The plan's row attaches, each after those whose values its join keys read; plan order breaks ties."""
    attaches = [a for a in planned_query.regroup_attach_plans if a.attach_phase == "row"]
    by_value = {s.placeholder.attach: a for a in attaches for s in a.substitutions
                if isinstance(s.placeholder, AttachedKey)}
    ordered: Dict[int, RegroupAttachPlan] = {}

    def visit(attach: RegroupAttachPlan) -> None:
        if id(attach) in ordered:
            return
        for name in sorted(_attached_names(hk for hk, _ in attach.join_pairs)):
            dep = by_value.get(name)
            if dep is not None and dep is not attach:
                visit(dep)
        ordered[id(attach)] = attach

    for attach in attaches:
        visit(attach)
    return list(ordered.values())


def _semi_join_only_attaches(planned_query: PlannedQuery) -> Set[str]:
    """The attached values only a pushed semi-join conjunct reads, each across its hops: never joined to the plan's own
    rows."""
    semi_reads = [k for g in planned_query.semi_join_filters for c in g.conjuncts
                  for k in walk_value_keys(c) if isinstance(k, AttachedKey)]
    in_semi = {k.attach for k in semi_reads} - {k.attach for k in semi_reads if not _joined_in_semi_join(k)}
    if not in_semi:
        return set()
    read_ids = {
        *planned_query.projection, *(m.slot_id for m in planned_query.masks),
        *(o.slot_id for o in planned_query.order), *(planned_query.grain or ()),
    }
    # A hidden row slot nothing reads is dead: a pushed conjunct's interior.
    live = [s.key for s in slots_in_phase(planned_query.slots, phase=Phase.ROW) if s.id in read_ids or not s.hidden]
    outside = _attached_names([
        *live, *(s.key for s in (*slots_in_phase(planned_query.slots, phase=Phase.AGGREGATE),
                                 *slots_in_phase(planned_query.slots, phase=Phase.POST))),
        *(hk for a in planned_query.regroup_attach_plans if a.attach_phase != "row" for hk, _ in a.join_pairs),
    ])
    # Least fixed point: an attach joining the plan's rows makes its join keys' attached values join them too.
    pending = [a for a in planned_query.regroup_attach_plans if a.attach_phase == "row"]
    while True:
        joining = [a for a in pending if _joins_plan_rows(a, semi_join_only=in_semi - outside)]
        if not joining:
            return in_semi - outside
        pending = [a for a in pending if all(a is not j for j in joining)]
        outside |= _attached_names(hk for a in joining for hk, _ in a.join_pairs)


def _joins_plan_rows(attach: RegroupAttachPlan, *, semi_join_only: Set[str]) -> bool:
    """Whether a row attach joins the plan's own rows, i.e. yields a join spec: not when only a semi-join reads it."""
    return not all(isinstance(s.placeholder, AttachedKey) and s.placeholder.attach in semi_join_only
                   for s in attach.substitutions)


def _driving_relation(planned_query, *, regroup_join_specs) -> Optional[str]:
    """The CTE of the row attach whose rows a producer reads as its own (a re-aggregation's operand), if any."""
    semi_join_only = _semi_join_only_attaches(planned_query)
    joined = [a for a in _row_attaches(planned_query) if _joins_plan_rows(a, semi_join_only=semi_join_only)]
    return next((spec[0] for a, spec in zip(joined, regroup_join_specs or []) if a.drives), None)


def _windowed_emission_from_kernel(*, planned_query, kernel) -> _WindowedEmission:
    """Derive the windowed emission from a trailing-window kernel producer."""
    agg_slot = sole_aggregate_slot(planned_query)
    if (
        any(
            r.attach_phase != "row" for r in planned_query.regroup_attach_plans
        )
        or slots_in_phase(planned_query.slots, phase=Phase.POST)
        or planned_query.transform_layers
        or any(m.typing == MaskTyping.METRIC for m in planned_query.masks)
        or planned_query.order
        or planned_query.limit is not None
        or planned_query.offset is not None
    ):
        raise RuntimeError(
            "Trailing-window kernel producer carries structure beyond its "
            "grain + windowed aggregate; synthesis and rendering disagree."
        )
    bucket_sid = kernel.bucket_slot_id
    key_by_id = {s.id: s.key for s in slots_in_phase(planned_query.slots, phase=Phase.ROW)}
    dims: List[str] = []
    other_tds: List[str] = []
    for sid in planned_query.grain or ():
        if sid == bucket_sid:
            continue
        if isinstance(key_by_id[sid], TimeTruncKey):
            other_tds.append(sid)
        else:
            dims.append(sid)
    grain = [*dims, bucket_sid, *other_tds]
    if set(grain) != set(planned_query.grain or ()) or set(planned_query.projection) != {
        *grain, agg_slot.id,
    }:
        raise RuntimeError(
            "Trailing-window kernel producer's grain does not match its "
            "projection."
        )
    assert isinstance(agg_slot.key, AggregateKey)
    return _WindowedEmission(
        aggregate_slot_id=agg_slot.id,
        agg=agg_slot.key.agg,
        window_parts=kernel.window_parts,
        window_granularity=kernel.window_granularity,
        window_time_dimension_slot_id=bucket_sid,
        dimension_slot_ids=dims,
        other_time_dimension_slot_ids=other_tds,
        grain_slot_ids=grain,
        where_filter_ids=list(kernel.src_where_filter_ids),
        ranking_time_key=kernel.ranking_time_key,
        picked_params=list(kernel.picked_params),
        cell_time=kernel.cell_time,
    )


class _RankedEmission(BaseModel):
    """Renderer-internal field bundle for one ranked (first/last) emission"""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    aggregate_slot_id: str
    agg: str
    ranking_time_key: Any
    grain: List[RankedGrainMember]
    where_filter_ids: List[str]


def _ranked_emission_from_kernel(*, planned_query, kernel) -> _RankedEmission:
    """Derive the ranked emission from a ranked-kernel producer."""
    agg_slot = sole_aggregate_slot(planned_query)
    if (
        any(
            r.attach_phase != "row" for r in planned_query.regroup_attach_plans
        )
        or slots_in_phase(planned_query.slots, phase=Phase.POST)
        or planned_query.transform_layers
        or any(m.typing == MaskTyping.METRIC for m in planned_query.masks)
        or planned_query.order
        or planned_query.limit is not None
        or planned_query.offset is not None
    ):
        raise RuntimeError(
            "Ranked kernel producer carries structure beyond its grain + "
            "ranked aggregate; synthesis and rendering disagree."
        )
    key_by_id = {s.id: s.key for s in slots_in_phase(planned_query.slots, phase=Phase.ROW)}
    grain = [
        RankedGrainMember(host_slot_id=sid, ranked_key=key_by_id[sid])
        for sid in planned_query.grain or ()
    ]
    if list(planned_query.projection) != [
        *[m.host_slot_id for m in grain], agg_slot.id,
    ]:
        raise RuntimeError(
            "Ranked kernel producer's grain does not match its projection."
        )
    return _RankedEmission(
        aggregate_slot_id=agg_slot.id,
        agg=kernel.agg,
        ranking_time_key=kernel.ranking_time_key,
        grain=grain,
        where_filter_ids=[
            e.id for e in _lower_positions(planned_query).filters
            if e.phase == Phase.ROW
        ],
    )


# ---------------------------------------------------------------------------
# Mask / order lowering: the plan carries typed masks and scopeless
# order entries; placement (base WHERE / HAVING / outer WHERE / post wrapper)
# and the order scope are pure emission decisions reconstructed here.
# ---------------------------------------------------------------------------


#: Test hook: force metric masks onto the general materialize-and-filter path
#: (outer WHERE over hidden columns) instead of the HAVING lowering.
_FORCE_MASK_FALLBACK = False


class _LoweredFilter(BaseModel):
    """One mask with its render placement."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    id: str
    phase: Phase
    expression: BoundExpr


class _LoweredPositions(BaseModel):
    """Per-plan lowering output: placed filter entries + scoped order entries."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    filters: List["_LoweredFilter"]
    #: Metric masks that resolve only after attachment (combined placeholders) —
    #: rendered at the outer WHERE, never HAVING in a ``_cm_*`` CTE (the LEFT JOIN
    #: would resurface a NULL-aggregate host row).
    outer_where_ids: List[str]
    order: List[ScopedOrder]


def _combined_attached_slot_ids(planned_query, slot_id_by_key) -> Set[str]:
    """Slot ids the combined SELECT reads from an attached producer CTE — an
    attach-plan fact, not a key-shape walk. Includes a dual-role placeholder
    (also row-attached, so BASE-staged: ``_base`` is the earliest relation it
    materialises in, but combined-level consumers read the producer CTE)."""
    out: Set[str] = set()
    for attach in planned_query.regroup_attach_plans:
        if attach.attach_phase != "combined":
            continue
        for sub in attach.substitutions:
            sid = slot_id_by_key.get(sub.placeholder)
            if sid is not None:
                out.add(sid)
    return out


def _lower_positions(planned_query) -> _LoweredPositions:
    """Placement from the planner stage (D5): field → base WHERE; metric →
    HAVING at BASE, the combined outer WHERE at PRODUCER / COMBINED (or reading
    a combined-attached dual-role value), the outer wrapper at DERIVED or when
    any transform is present."""
    slots_by_id = {s.id: s for s in planned_query.slots}
    slot_id_by_key = {s.key: s.id for s in slots_by_id.values()}
    combined_attached = _combined_attached_slot_ids(planned_query, slot_id_by_key)
    outer_ids: List[str] = []
    # A HAVING would shrink the series every transform reads (Axiom 14).
    has_transform = any(
        s.stage is not None and s.stage.kind is StageKind.DERIVED
        for s in slots_by_id.values()
    )
    # The row supply's LEFT JOIN onto the host would resurface a key the host's HAVING removed.
    supplied = planned_query.row_supply is not None

    def _lower_mask(mask) -> _LoweredFilter:
        slot = slots_by_id[mask.slot_id]
        stage_kind = slot.stage.kind if slot.stage is not None else None
        if mask.typing == MaskTyping.FIELD:
            phase = Phase.ROW
        elif stage_kind is StageKind.DERIVED or has_transform:
            phase = Phase.POST
        else:
            phase = Phase.AGGREGATE
            outer = supplied or stage_kind in (
                StageKind.PRODUCER, StageKind.COMBINED,
            ) or any(
                slot_id_by_key.get(k) in combined_attached
                for k in walk_value_keys(slot.key)
            )
            if (outer or _FORCE_MASK_FALLBACK) and mask.slot_id not in outer_ids:
                outer_ids.append(mask.slot_id)
        return _LoweredFilter(
            id=mask.slot_id, phase=phase,
            expression=BoundExpr(value_key=slot.key),
        )

    entries = [_lower_mask(m) for m in planned_query.masks]

    order = _lower_order_entries(
        planned_query=planned_query,
        slots_by_id=slots_by_id,
        combined_attached=combined_attached,
    )
    return _LoweredPositions(
        filters=entries, outer_where_ids=outer_ids, order=order,
    )


def _lower_order_entries(
    planned_query,
    *,
    slots_by_id: Dict[str, ValueSlot],
    combined_attached: Set[str],
) -> List[ScopedOrder]:
    order: List[ScopedOrder] = []
    outer_composite_ids = staged_plan.combined_composite_slot_ids(planned_query)
    for entry in planned_query.order:
        slot = slots_by_id.get(entry.slot_id)
        if slot is None:
            raise OrderSlotNotMaterialisedError(
                f"ORDER BY references slot id={entry.slot_id!r}, which this "
                f"plan did not materialise (it carries "
                f"{sorted(slots_by_id)}).",
            )
        order.append(ScopedOrder(
            slot_id=entry.slot_id,
            direction=entry.direction,
            scope=_classify_order_scope(
                slot=slot,
                combined_attached=combined_attached,
                outer_composite_ids=outer_composite_ids,
                public_projection=list(planned_query.projection),
            ),
            nulls=entry.nulls,
        ))
    return order


def _classify_order_scope(
    *,
    slot: ValueSlot,
    combined_attached: Set[str],
    outer_composite_ids: Set[str],
    public_projection: List[str],
) -> OrderScope:
    """Name the scope that PRODUCES ``slot``'s value, from its planner stage plus the
    attach facts; a composite is OUTER_COMPOSITE exactly where the planner places it."""
    if slot.id in combined_attached:
        return OrderScope.CROSS_DATASET_CTE
    stage_kind = slot.stage.kind if slot.stage is not None else None
    if stage_kind is StageKind.PRODUCER:
        if isinstance(slot.key, AggregateKey) and any(
            kw == "window" for kw, _ in slot.key.kwargs
        ):
            return OrderScope.WINDOWED_CTE
        return OrderScope.CROSS_DATASET_CTE
    if isinstance(slot.key, TRANSFORM_KINDS):
        return OrderScope.TRANSFORM_STEP
    if slot.id in outer_composite_ids:
        return OrderScope.OUTER_COMPOSITE
    if slot.hidden or slot.id not in public_projection:
        return OrderScope.HOST_BASE_HIDDEN
    return OrderScope.HOST_BASE


def _layer_batches_at_level(
    planned_query,
    *,
    slots_by_id: Dict[str, Any],
    level: int,
) -> Tuple[list, list, list]:
    """Restrict each transform layer to its slots staged at ``level``, split as
    (window, time_shift, consecutive_periods) batches in transform_layers order."""
    ready_window: list = []
    ready_time_shift: list = []
    ready_cp: list = []
    for layer in planned_query.transform_layers:
        slot_ids = [
            sid for sid in layer.slot_ids
            if slots_by_id[sid].stage.level == level
        ]
        if not slot_ids:
            continue
        batch = (
            layer if len(slot_ids) == len(layer.slot_ids)
            else layer.model_copy(update={"slot_ids": slot_ids})
        )
        if layer.op == "time_shift":
            ready_time_shift.append(batch)
        elif layer.op == "consecutive_periods":
            ready_cp.append(batch)
        else:
            ready_window.append(batch)
    return ready_window, ready_time_shift, ready_cp



logger = logging.getLogger(__name__)

#: Whether a pure as-of hop may use the native as-of join; off for a statement reading such a hop's end.
_NATIVE_ASOF: ContextVar[bool] = ContextVar("slayer_native_asof", default=True)
#: Meta key on a native as-of join's relation: ``(alias, column)`` of the windowed end it does not materialise.
_NATIVE_ASOF_END = "slayer_native_asof_end"

# Consumer policy from the kind registry (core/keys.KIND_POLICY records intent).
_MATERIALISED_ORDER_KINDS = tuple(
    k for k in VALUE_KEY_TYPES if KIND_POLICY[k].materialised_order
)

_BUILTIN_BAREARG_AGGS_LOCAL_SLICE: frozenset[str] = BUILTIN_AGGREGATIONS

# sqlglot rewrites log10/log2 into 2-arg LOG(base,x), breaking dialects lacking 2-arg LOG; rewrite back to Anonymous.


def _over_members(key: ValueKey, *, members: AbstractSet[Any]) -> bool:
    """``key`` is a row-level combination of ``members`` and literals."""
    if key in members or isinstance(key, LiteralKey):
        return True
    return is_slot_composite(key) and all(_over_members(c, members=members) for c in key.children())


def _nests_over(member: Any, key: TimeTruncKey) -> bool:
    """``member`` is a bucket of ``key``'s source whose granularity nests into ``key``'s."""
    return isinstance(member, TimeTruncKey) and member.source == key.source and nests_into(
        member.granularity, key.granularity)


def _grand_total_value(value: Expression) -> Expression:  # pyright: ignore[reportPrivateImportUsage]
    """``value`` as an aggregate over the whole population: one row, even when empty."""
    always = exp.GTE(this=exp.Count(this=exp.Star()), expression=exp.Literal.number(0))
    return exp.Case(ifs=[exp.If(this=always, true=value)])


def _grouped(predicate: Expression) -> Expression:  # pyright: ignore[reportPrivateImportUsage]
    """``predicate`` parenthesised when it is an ``AND`` / ``OR`` (safe as a conjunct)."""
    return exp.Paren(this=predicate) if isinstance(predicate, (exp.And, exp.Or)) else predicate


def _point_comparison(
    conjunct: ValueKey, *, frame_fields: FrozenSet[ValueKey],
) -> Optional[Tuple[FieldKey, datetime, str]]:
    """``conjunct`` as ``field op point`` (operands flipped as needed) when it compares a field with a time point and
    is no frame bound."""
    if not isinstance(conjunct, ArithmeticKey) or conjunct.op not in _PREFILTER_OPS or len(conjunct.operands) != 2:
        return None
    if is_frame_bound(key=conjunct, time_fields=frame_fields):
        return None
    left, right = conjunct.operands
    field_key, point, op = (left, right, conjunct.op) if isinstance(right, LiteralKey) else (
        right, left, _FLIPPED_OPS.get(conjunct.op, conjunct.op))
    if not isinstance(field_key, FieldKey) or not isinstance(point, LiteralKey) or not isinstance(point.value, date):
        return None
    value = point.value if isinstance(point.value, datetime) else datetime.combine(point.value, datetime.min.time())
    return field_key, value, op


def _conjunction(parts: Sequence[Expression]) -> Optional[Expression]:  # pyright: ignore[reportPrivateImportUsage]
    """The ``AND`` of already-grouped ``parts``; ``None`` when empty."""
    if not parts:
        return None
    out = parts[0]
    for part in parts[1:]:
        out = exp.And(this=out, expression=part)
    return out

# Parameter values rendered through a scope; scalars render as literals, markers never.
def _is_row_param(value: object) -> bool:
    """A row-valued aggregation parameter: a row-level key carrying no aggregate or transform."""
    return isinstance(value, VALUE_KEY_TYPES) and not any(
        isinstance(k, (AggregateKey, TransformKey, StarKey)) for k in walk_value_keys(cast(ValueKey, value))
    )

# Shift units whose whole-unit offsets map each bucket start onto another, making the outer re-trunc a per-row no-op.
_BUCKET_ALIGNED_SHIFT_UNITS: dict[str, frozenset[str]] = {
    "month": frozenset({"month", "quarter", "year"}),
    "quarter": frozenset({"quarter", "year"}),
    "year": frozenset({"year"}),
    "week": frozenset({"week", "week_sunday"}),
    "week_sunday": frozenset({"week", "week_sunday"}),
    "day": frozenset({"day", "week", "week_sunday", "month", "quarter", "year"}),
    "hour": frozenset({"hour", "day", "week", "week_sunday", "month", "quarter", "year"}),
    "minute": frozenset({"minute", "hour", "day", "week", "week_sunday",
                         "month", "quarter", "year"}),
    "second": frozenset({"second", "minute", "hour", "day", "week", "week_sunday",
                         "month", "quarter", "year"}),
}


def _no_field_type(_key: Any) -> Optional[DataType]:
    return None


def _shift_preserves_bucket_starts(*, bucket: Granularity, shift: Granularity) -> bool:
    """A built-in shift that maps every built-in bucket start onto a bucket start (a custom one re-buckets)."""
    if isinstance(bucket, CustomGranularity) or isinstance(shift, CustomGranularity):
        return False
    return shift.value in _BUCKET_ALIGNED_SHIFT_UNITS.get(bucket.value, frozenset())


def _is_host_grain(key) -> bool:
    """True for an ``AggregateKey`` marked ``locus="host"``."""
    return getattr(key, "locus", "target") == "host"


# --- Transform-input shape classification for the consecutive_periods emitter. ---

#: Argument-less rank-family window functions (``ntile`` carries its bucket count).
_RANK_WINDOW_FNS = {"rank": exp.Rank, "dense_rank": exp.DenseRank, "percent_rank": exp.PercentRank}

# Real ValueKey args (a ScalarCallKey / iif may also carry raw scalar literals).
_COMPOUND_VALUE_KEYS = (
    FieldKey, FieldSqlKey, TimeTruncKey, StarKey,
    AggregateKey, TransformKey, ArithmeticKey, ScalarCallKey, InKey, CastKey, ListSetKey,
)


def _validate_consecutive_periods_input(*, op: str, inner) -> None:
    """Enforce the ``consecutive_periods`` predicate typing contract: a top-level string-valued
    scalar call has no truthiness, and ``and`` / ``or`` / ``not`` take boolean-shaped operands
    (a boolean anywhere a number is needed is its integer)."""
    if (
        isinstance(inner, ScalarCallKey)
        and inner.name.lower() in TEXT_RESULT_SCALARS
    ):
        raise ValueError(
            f"{op!r} cannot use a string-valued predicate ({inner.name}(...)): a "
            f"string has no truthiness. Compare it explicitly (e.g. "
            f"`length(...) > 0`) to form a predicate."
        )
    _walk_cp_predicate(op=op, key=inner, connective_operand=False)


def _walk_cp_predicate(*, op: str, key, connective_operand: bool) -> None:
    """Recursively require boolean-shaped operands under ``and`` / ``or`` / ``not``."""
    if connective_operand and not is_boolean_shaped(key):
        raise ValueError(
            f"{op!r}: 'and' / 'or' / 'not' require boolean-shaped operands (a "
            f"comparison, a null test, IN, or another connective); got "
            f"{type(key).__name__}."
        )
    if isinstance(key, ArithmeticKey):
        for o in key.operands:
            _walk_cp_predicate(op=op, key=o, connective_operand=key.op in BOOL_CONNECTIVE_OPS)
    elif isinstance(key, ScalarCallKey):
        for a in key.args:
            if isinstance(a, _COMPOUND_VALUE_KEYS):
                _walk_cp_predicate(op=op, key=a, connective_operand=False)
    elif isinstance(key, InKey):
        _walk_cp_predicate(op=op, key=key.field, connective_operand=False)
    elif isinstance(key, (CastKey, ListSetKey)):
        _walk_cp_predicate(op=op, key=key.source, connective_operand=False)


# A bare-identifier DatasetField.sql renames a physical column; dots are rejected (a dotted ref is a crossing, not a column
# here).


def _cte_table(name: str) -> exp.Table:
    """A reference to the sibling CTE ``name``."""
    return exp.Table(this=exp.to_identifier(name))


def _apply_joins(*, select: exp.Select, joins) -> exp.Select:
    """Apply ``(join_expr, on_expr, join_type)`` triples to ``select`` in order (``ARRAY``: ClickHouse's ARRAY JOIN; a
    built ``exp.Join`` as it stands)."""
    for join_expr, on_expr, join_type in joins:
        if join_type == "ARRAY":
            select = select.copy()
            select.append("joins", exp.Join(this=join_expr, kind="ARRAY"))
            continue
        if isinstance(join_expr, exp.Join):
            select = select.copy()
            select.append("joins", join_expr)
            continue
        select = select.join(join_expr, on=on_expr, join_type=join_type)
    return select


def _cycle_public_aliases_in_projection_order(
    *, planned_query, slots_by_id, aliases_by_slot_id,
):
    """Public projection aliases in query order, cycling each slot's alias list"""
    public_aliases: list[str] = []
    outer_alias_index: Dict[str, int] = {}
    for sid in planned_query.projection:
        slot = slots_by_id[sid]
        if slot.hidden:
            continue
        all_aliases = aliases_by_slot_id.get(sid, [])
        if not all_aliases:
            raise ValueError(
                f"public slot {sid!r} ({type(slot.key).__name__}) rendered no "
                f"column; it would be silently dropped from the result",
            )
        idx = outer_alias_index.setdefault(sid, 0)
        alias = (
            all_aliases[idx] if idx < len(all_aliases) else all_aliases[-1]
        )
        outer_alias_index[sid] = idx + 1
        public_aliases.append(alias)
    return public_aliases


class _PlacedHop(BaseModel):
    """One hop where it is joined: its edge, its two datasets at their aliases, and the path its keys are read at."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    edge: OrientedRelationship
    source: InstanceOf[SlayerDataset]
    target: InstanceOf[SlayerDataset]
    source_alias: str
    alias: str
    path: KeyPath = ()


def _placed_chain(
    chain: Sequence[Tuple[OrientedRelationship, SlayerDataset]], *, root: SlayerDataset, path: KeyPath,
    alias_at: Callable[[KeyPath], str], read_paths: bool = True,
) -> List[_PlacedHop]:
    """``chain``, the hops of ``path`` from ``root``, each at ``alias_at`` of its prefix; keys read at their prefix
    path when ``read_paths``."""
    placed: List[_PlacedHop] = []
    source = root
    for i, (edge, target) in enumerate(chain):
        placed.append(_PlacedHop(edge=edge, source=source, target=target, source_alias=alias_at(tuple(path[:i])),
                                 alias=alias_at(tuple(path[: i + 1])), path=tuple(path[: i + 1]) if read_paths else ()))
        source = target
    return placed


def _windows_read(node: Expr, *, dataset: SlayerDataset, alias: str) -> Set[str]:
    """The windowed fields of ``dataset`` whose columns ``node`` reads at ``alias``."""
    columns = {windowed_column(f.name, dataset=dataset): f.name for f in dataset.fields if f.windowed}
    return {columns[c.name] for c in node.find_all(exp.Column) if c.table == alias and c.name in columns}


class _SemiJoinOps:
    """Alias / column / table callbacks of one semi-join EXISTS; a list hop is its parent row's elements."""

    def __init__(
        self, *, alias: Callable[[KeyPath], str],
        col: Callable[[str, str, bool], Expression],  # (table, name, quoted)
        table: Callable[[Any, bool], Tuple[Expression, str]],  # pyright: ignore[reportPrivateImportUsage] — sqlglot exports it
        attached: Set[KeyPath],
        computed: Callable[[str, DerivedKey], Expression],  # (table, a derived key)
        condition: Optional[Callable[[SemiJoinHop], Expr]] = None,
    ) -> None:
        self.alias = alias
        self.col = col
        self.table = table
        self.attached = attached
        self.computed = computed
        self.condition = condition

    def key(self, *, table: str, name: str, quoted: bool, computed: Optional[DerivedKey]) -> Expression:
        """One side's key read from ``table``: its column, or a derived key's read."""
        return self.col(table, name, quoted) if computed is None else self.computed(table, computed)

    def is_attached(self, hop: SemiJoinHop) -> bool:
        return tuple(hop.node_path) in self.attached

    def eqs(self, *, hop: SemiJoinHop, parent: str, parent_name=None) -> List[Any]:
        """``parent_name`` maps a parent key and its quoting to the spine column projecting it."""
        alias = self.alias(tuple(hop.node_path))
        eqs: List[Expr] = [
            exp.EQ(this=(self.col(parent, parent_name(pc, pq), pq) if parent_name
                         else self.key(table=parent, name=pc, quoted=pq, computed=pk)),
                   expression=self.key(table=alias, name=hc, quoted=hq, computed=hk))
            for (pc, hc), (pq, hq), (pk, hk) in zip(hop.join_pairs, _hop_quoting(hop), _hop_computed(hop))
        ]
        if hop.edge is not None and self.condition is not None:
            # The condition reads the parent node's own row; a spine rebinds its outer reads.
            eqs.append(self.condition(hop))
        return eqs

    def join(self, *, inner: exp.Select, hop: SemiJoinHop, eqs: List[Any]) -> exp.Select:
        relation, kind = self.table(hop, False)
        if hop.lateral is not None:
            return _apply_joins(select=inner, joins=[(relation, None, kind)])
        # A keyless hop (a singleton's) meets every row.
        on = exp.and_(*eqs) if eqs else exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(1))
        return inner.join(relation, on=on, join_type="left" if hop.null_extended else "inner")


def _hop_quoting(hop: SemiJoinHop) -> List[Tuple[bool, bool]]:
    """Per key pair, whether each side's stored SQL quotes it."""
    return list(hop.quoted) or [(False, False)] * len(hop.join_pairs)


def _hop_computed(hop: SemiJoinHop) -> List[Tuple[Optional[DerivedKey], Optional[DerivedKey]]]:
    """Per key pair, each side's derived key (``None``: a column)."""
    return list(hop.computed) or [(None, None)] * len(hop.join_pairs)


def _spine_projection(*, ops: _SemiJoinOps, hops: Sequence[SemiJoinHop]):
    """The spine's distinct outer correlation columns: ``{(parent, col, quoted): name}``
    and their projection list; a column's alias is quoted as its key is."""
    spine_cols: Dict[Tuple[str, str, bool], str] = {}
    projection: List[Any] = []
    for hop in hops:
        if not ops.is_attached(hop):
            continue
        parent_path = tuple(hop.node_path[:-1])
        parent = ops.alias(parent_path)
        prefix = f"{parent}__" if parent_path else ""
        for (parent_col, _hop_col), (quoted, _), (computed, _) in zip(
                hop.join_pairs, _hop_quoting(hop), _hop_computed(hop)):
            if (parent, parent_col, quoted) in spine_cols:
                continue
            spine_cols[(parent, parent_col, quoted)] = prefix + parent_col
            projection.append(exp.alias_(ops.key(table=parent, name=parent_col, quoted=quoted, computed=computed),
                                         key_identifier(prefix + parent_col, quoted=quoted)))
    return spine_cols, projection


def _semi_join_spine(
    *, ops: _SemiJoinOps, hops: Sequence[SemiJoinHop], inner: exp.Select, outer_reads: Sequence[Any] = (),
    carries_outer_keys: bool, allocator: AliasAllocator,
) -> exp.Select:
    """Spine shape: FROM a one-row derived table projecting the outer correlation
    keys, ``outer_reads`` and the outer-row columns the hops' conditions read; attached hops LEFT/INNER join ON it,
    deeper hops ON their parent. Without ``carries_outer_keys`` it projects a constant and attached hops join ON the
    outer row."""
    spine_alias = ops.alias(CORRELATION_PATH)
    spine_cols, projection = _spine_projection(ops=ops, hops=hops)
    if not carries_outer_keys:
        projection, outer_reads = [exp.Literal.number(1)], ()
    joined: List[Tuple[SemiJoinHop, List[Any]]] = []
    for hop in hops:
        parent = ops.alias(tuple(hop.node_path[:-1]))
        if ops.is_attached(hop) and carries_outer_keys:
            eqs = ops.eqs(
                hop=hop, parent=spine_alias,
                parent_name=lambda c, q, p=parent: spine_cols[(p, c, q)],
            )
        else:
            eqs = ops.eqs(hop=hop, parent=parent)
        joined.append((hop, eqs))
    if carries_outer_keys and any(h.edge is not None for h in hops):
        # A non-inner join's ON cannot correlate, so a condition's outer reads are spine columns too.
        allocator.reserve(*spine_cols.values())
        flat = [eq for _, eqs in joined for eq in eqs]
        rebound, condition_reads = _spine_outer_reads(
            ons=flat, spine=spine_alias, allocator=allocator,
            inner_aliases={spine_alias, *(ops.alias(tuple(h.node_path)) for h in hops)})
        outer_reads = [*outer_reads, *condition_reads]
        at = iter(rebound)
        joined = [(hop, [next(at) for _ in eqs]) for hop, eqs in joined]
    inner = inner.from_(exp.Subquery(
        this=exp.select(*projection, *outer_reads), alias=exp.to_identifier(spine_alias),
    ))
    for hop, eqs in joined:
        inner = ops.join(inner=inner, hop=hop, eqs=eqs)
    return inner


def _spine_outer_reads(
    *, ons: Sequence[Optional[Expression]], spine: str, inner_aliases: Set[str], allocator,
) -> Tuple[List[Optional[Expression]], List[Any]]:
    """``ons`` with each outer-row column they read rebound to a spine column, and those columns' spine projection; a
    relation an ``ON`` itself defines is never outer."""
    names: Dict[str, str] = {}
    projection: List[Any] = []
    local: Set[str] = set()

    def rebind(node: Expression) -> Expression:
        if not isinstance(node, exp.Column) or not node.table or node.table in inner_aliases | local:
            return node
        read = node.sql()
        if read not in names:
            names[read] = allocator.allocate("_sj_outer")
            projection.append(exp.alias_(node.copy(), exp.to_identifier(names[read], quoted=True)))
        return exp.column(exp.to_identifier(names[read], quoted=True), table=exp.to_identifier(spine))

    def rebound(on: Optional[Expression]) -> Optional[Expression]:
        if on is None:
            return None
        local.clear()
        local.update(a.name for a in on.find_all(exp.TableAlias))
        return on.copy().transform(rebind)

    return [rebound(on) for on in ons], projection


def _leaf_list_predicates(
    *, group, conjuncts: List[Expression], alias, pinned: Sequence[Optional[Expression]] = (),
) -> Tuple[List[Tuple[Any, List[Expression]]], List[Expression]]:
    """The group's leaf list hops, each with the conjuncts that read its elements, and the other conjuncts.

    A conjunct reading two leaf lists keeps every list hop in the subquery's FROM; a hop ``pinned`` reads stays too."""
    parents = {tuple(h.node_path[:-1]) for h in group.hops}
    held = {c.table for p in pinned if p is not None for c in p.find_all(exp.Column)}
    leaves = [h for h in group.hops
              if h.lateral is not None and not h.null_extended and tuple(h.node_path) not in parents
              and alias(h.node_path) not in held]
    names = {alias(h.node_path): h for h in leaves}
    by_hop: Dict[KeyPath, List[Expression]] = {tuple(h.node_path): [] for h in leaves}
    plain: List[Expression] = []
    for conjunct in conjuncts:
        read = {tuple(names[c.table].node_path) for c in conjunct.find_all(exp.Column) if c.table in names}
        if len(read) > 1:
            return [], conjuncts
        if read:
            by_hop[next(iter(read))].append(conjunct)
        else:
            plain.append(conjunct)
    return [(h, by_hop[tuple(h.node_path)]) for h in leaves], plain


def _semi_join_flat(*, ops: _SemiJoinOps, hops, inner) -> Tuple[exp.Select, List[Any]]:
    """Flat shape: FROM the first attached hop, further attached hops CROSS-joined, deeper hops ON their parent; and
    the attached hops' correlations, for WHERE."""
    correlation: List[Any] = []
    first_seen = False
    for hop in hops:
        eqs = ops.eqs(hop=hop, parent=ops.alias(tuple(hop.node_path[:-1])))
        if not ops.is_attached(hop):
            inner = ops.join(inner=inner, hop=hop, eqs=eqs)
            continue
        table, kind = ops.table(hop, not first_seen)
        if first_seen:
            inner = _apply_joins(select=inner, joins=[(table, None, kind if hop.lateral else "CROSS")])
        else:
            inner = inner.from_(table)
        first_seen = True
        correlation.extend(eqs)
    return inner, correlation


#: The form a to-many restriction is emitted in.
SemiJoinForm = Literal["flat", "spine", "constant_spine", "keyed"]


class _SemiJoinParts(BaseModel):
    """One restriction rendered at a root alias: its hops, its conjuncts, the attached values it joins, and the
    to-one paths above its hops it reads."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    ops: InstanceOf[_SemiJoinOps]
    hops: List[SemiJoinHop]
    conditions: List[Any]
    attach_joins: List[Tuple[Any, Optional[Any]]] = Field(default_factory=list)
    #: ``attach_joins``' ``ON``s with their outer reads rebound to spine columns, and those columns.
    rebound: List[Optional[Any]] = Field(default_factory=list)
    outer_reads: List[Any] = Field(default_factory=list)
    root_paths: List[KeyPath] = Field(default_factory=list)
    #: The ``root_paths`` whose rows the root row does not determine: joined back on, as the outer row joins them.
    unbound_paths: List[KeyPath] = Field(default_factory=list)
    #: The dataset joined at an alias.
    dataset_at: Callable[[str], Optional[SlayerDataset]] = lambda _alias: None

    def needs_spine(self) -> bool:
        """Whether it holds on a null-extended row or reads the outer row inside its joins."""
        return bool(self.outer_reads) or any(
            h.null_extended and (self.ops.is_attached(h) or h.edge is not None) for h in self.hops)


class _KeyedRestriction(BaseModel):
    """A restriction of a root's rows: ``relation`` holds the distinct values of the root columns it reads."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    relation: InstanceOf[exp.Select]
    reads: List[Tuple[str, str, bool, str]]  # (outer alias, column, quoted, projected name)
    #: Joined after the body's joins (a list child's rows are its parent's joined to its list), not to its FROM.
    after_joins: bool = False


def _root_columns(select: exp.Select, *, root: str) -> List[Tuple[str, bool]]:
    """The distinct columns of ``root`` that ``select`` reads, in reading order."""
    seen: Dict[str, Tuple[str, bool]] = {}
    for column in select.find_all(exp.Column):
        if column.table == root and not isinstance(column.this, exp.Star):
            seen.setdefault(column.name, (column.name, bool(column.this.args.get("quoted"))))
    return list(seen.values())


def _unique_names(names: Sequence[str]) -> List[str]:
    """``names``, each repeat suffixed ``_2``, ``_3``, …, never onto another of them."""
    taken = {n.lower() for n in names}
    out: List[str] = []
    for name in names:
        candidate, suffix = name, 2
        while candidate.lower() in {o.lower() for o in out} or (candidate != name and candidate.lower() in taken):
            candidate, suffix = f"{name}_{suffix}", suffix + 1
        out.append(candidate)
    return out


def _realiased(relation: Expression, *, alias: str) -> Expression:
    """A second read of ``relation`` at ``alias``."""
    read = relation.copy()
    read.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))
    return read


def _globalized(select: exp.Select) -> exp.Select:
    """``select`` with each keyed join ``GLOBAL``: run once on the initiator, exact over shards."""
    for join in select.args.get("joins") or []:
        if join.args.get("on") is not None and "ARRAY" not in str(join.args.get("kind") or ""):
            join.set("global_", True)
            if not join.args.get("side") and not join.args.get("kind"):
                join.set("kind", "INNER")
    return select


class RenderState(BaseModel):
    """Frozen per-render constants threaded through the transform-chain emitters"""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    planned_query: Any
    bundle: Any
    regroup_env: Any = None
    regroup_join_specs: Any = None


class ChainState(BaseModel):
    """Per-chain-layer accumulators + the layer's source root."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    ctes: Any
    cte_allocator: Any
    slots_by_id: Any
    slot_id_by_key: Any
    available_alias_by_slot_id: Any
    aliases_by_slot_id: Any
    source_dataset: Any
    source_relation: Any


class SQLGenerator:
    """Generates SQL from a typed ``PlannedQuery`` (from ``stage_planner``)."""

    def __init__(
        self, dialect: "str | SqlDialect" = "postgres",
        force_unfused: bool = False,
        force_association_filters: bool = False,
    ):
        if isinstance(dialect, SqlDialect):
            self._dialect: SqlDialect = dialect
        else:
            self._dialect = get_dialect(dialect)
        # Synthetic fusion blocker for lowering-soundness parity tests.
        self._force_unfused = force_unfused
        # Never inline a dataset filter's joined reads (lowering-soundness parity tests).
        self._force_association_filters = force_association_filters
        # Datasets whose filtered datasets are being emitted (innermost last).
        self._gen_filter_stack: Tuple[str, ...] = ()
        self._gen_allocator: Optional[AliasAllocator] = None
        self._gen_rendered_producers: Optional[
            Dict[Any, Tuple[str, Dict[str, str]]]
        ] = None
        self._gen_split_consumers: List[str] = []
        self._gen_reuse_deps: Dict[str, Set[str]] = {}
        #: Each row-attached value rendered so far, by name: what a semi-join reading it joins.
        self._gen_attached_ctes: Dict[str, _AttachedCte] = {}
        #: Statement-scoped CTE-dependency registry (sql P6): a stack of
        #: {cte name -> declared deps}, one per statement being rendered, so a
        #: later split recovers a hoisted producer's edges (never AST-scanned).
        self._gen_dep_stack: List[Dict[str, List[str]]] = []
        #: Field-type resolvers of the planned queries being rendered (innermost last).
        self._gen_field_types: List[FieldTypeFn] = []
        #: The rendered statement's attached values' types, by attach id.
        self._gen_attached_types: Dict[str, AttachedType] = {}
        #: Multi-stage statement state: every stage relation, the current
        #: statement's declared reads and its in-flight splice chain.
        # Spine factors of the plans being rendered; the innermost reads its spine relation.
        self._gen_spines: List[SpineFactor] = []
        # Per planned query: its population relation and the windows computed beneath it, if any.
        self._gen_population_windows: List[Optional[Tuple[str, PopulationWindows]]] = []
        # CTEs a rendered spine series reads (a recursive integer sequence), awaiting ``_base``.
        self._gen_spine_ctes: List[CteEntry] = []
        # Handed to the next kernel producer body only: a windowed attach's cells read from its stage's rows.
        self._gen_window_rows: Optional[_WindowRows] = None
        self._gen_stage_relations: FrozenSet[str] = frozenset()
        self._gen_stage_reads: FrozenSet[str] = frozenset()
        #: Each stage relation named like a stored table the statement reads, to the datasets reading that table.
        self._gen_shadowed_tables: Dict[str, FrozenSet[str]] = {}
        self._gen_splice_chain: Tuple[str, ...] = ()
        self._gen_splice_failures: Dict[str, Exception] = {}
        # Rendering a stage a later stage reads: its hidden grain columns stay in its relation.
        self._gen_keep_stage_keys = False

    def install_generation(self, *, reserve: "Iterable[str]" = ()) -> None:
        """Open one generation scope spanning SEVERAL ``reuse_allocator=True``"""
        allocator = self._new_allocator()
        allocator.reserve(*reserve)
        self._gen_allocator = allocator
        self._gen_rendered_producers = {}
        self._gen_split_consumers = []
        self._gen_reuse_deps = {}
        self._gen_dep_stack = []

    @property
    def dialect(self) -> str:
        """The sqlglot dialect name. Read-only — derived from"""
        return self._dialect.sqlglot_name

    def _typed_dimension(self, expr: Expression, *, slot: ValueSlot) -> Expression:
        """Computed dimension ``slot``'s value as grouped, displayed and joined back: cast to its type (a cast
        dimension already is its declared type, and a wide unsigned target must stay wide)."""
        if isinstance(slot.key, CastKey):
            return expr
        return _wrap_cast_for_type(dialect=self._dialect, expr=expr, dt=slot_cast_type(slot, dialect=self._dialect))

    def _field_cast_type(self, col: DatasetField) -> Optional[DataType]:
        """The CAST target for derived field ``col``; none when it keeps its native type."""
        if keeps_native_type(col=col, dialect=self._dialect):
            return None
        return self._dialect.declared_cast_type(col.datatype)

    def _new_allocator(self) -> AliasAllocator:
        """Build an ``AliasAllocator`` carrying this generator's dialect"""
        allocator = AliasAllocator(folds_case=dialect_folds_case(self.dialect))
        # Reserve the hardcoded base CTE names so a hoisted producer's renamed base never lands on the consumer's _base.
        allocator.reserve("_base", "base")
        return allocator

    def _join_alias(self, *, root: str, path: KeyPath) -> str:
        """Mint the internal JOIN alias for cumulative ``path`` under ``root``"""
        alloc = self._gen_allocator
        if alloc is None:
            return root if not path else "__".join(display_token(t) for t in path)
        return alloc.alias_for(
            root=root, path=path, limit=self._dialect.max_identifier_bytes,
        )

    def _join_alias_resolver(self, root: str) -> "Callable[[KeyPath], str]":
        """A root-bound alias resolver for ``expand_derived_refs_sync`` so a"""
        return lambda path: self._join_alias(root=root, path=path)

    def _read(
        self, column: Expression, *, field: Optional[DatasetField], dataset: SlayerDataset, bundle,
        path: KeyPath = (), context: Context = VALUE, reads_naive: bool = True,
    ) -> Expression:
        """``column``, a read of ``dataset``'s source column, through the one read path (a non-column is a definition
        whose reads went through it already, read by its database type)."""
        if not isinstance(column, exp.Column):
            if field is None:
                return column
            return self._dialect.read_field(value=column, money=self._dialect.is_money_db_type(field.db_type))
        site = ReadSite(dataset=dataset, field=field, column=column.name, path=tuple(path), context=context,
                        reads_naive=reads_naive)
        return read_column(column, site=site, dialect=self._dialect, setting=zone_setting(bundle))


    def _key_read(
        self, *, table: str, name: str, quoted: bool, dataset: Optional[SlayerDataset], bundle,
        context: Context = VALUE,
    ) -> Expression:
        """A semi-join key column ``table.name``: a dataset's source column through the read path, a derived table's
        column as is."""
        column = exp.Column(this=key_identifier(name, quoted=quoted), table=exp.to_identifier(table))
        if dataset is None:
            return column
        return self._read(column, field=field_for_column(dataset, name), dataset=dataset, bundle=bundle,
                          context=context, reads_naive=False)

    def _derived_read(self, expr: Expression, *, declared: Optional[DatasetField]) -> Expression:
        """A derived field's value: without a zone, a ``DateTimeTz`` one reads as the dialect's naive type."""
        instant = declared is not None and self._dialect.holds_instant(datatype=declared.datatype,
                                                                       db_type=declared.db_type)
        return self._dialect.read_column(expr, zoned=instant and self._dialect.time_zone is None)

    def _scope_frame(self, *, dataset, relation, bundle, allocator, attached_fields=None, node_datasets=None):
        """Build a ``ScopeFrame`` rooted at ``dataset`` / ``relation`` on the"""
        return ScopeFrame(
            node_datasets=dict(node_datasets or {}),
            scope_id=allocator.next_scope_id(relation),
            root_dataset=dataset,
            root_relation=relation,
            bundle=bundle,
            dialect=self._dialect,
            allocator=allocator,
            attached_fields=dict(attached_fields or {}),
            attached_types=self._gen_attached_types,
        )

    def _current_field_types(self) -> Optional[FieldTypeFn]:
        """The active ``generate()`` call's field types; ``None`` outside one (untyped)."""
        return self._gen_field_types[-1] if self._gen_field_types else None

    def _alias_render_ctx(self, *, slot_id_by_key, available_alias_by_slot_id):
        """RenderContext carrying only the plain slot-alias facilities."""
        return RenderContext(
            dialect=self._dialect,
            field_type=self._current_field_types(),
            aliases=AliasFacilities(
                slot_id_by_key=slot_id_by_key,
                available_alias_by_slot_id=available_alias_by_slot_id,
            ),
        )

    def _outer_wrapper_render_ctx(
        self, *, slot_by_key, cross_dataset_agg_slot_to_cm, aliases_by_slot_id,
    ):
        """RenderContext for the outer-wrapper composite/filter render pass."""
        return RenderContext(
            dialect=self._dialect,
            field_type=self._current_field_types(),
            aliases=self._outer_wrapper_alias_facilities(
                slot_by_key=slot_by_key,
                cross_dataset_agg_slot_to_cm=cross_dataset_agg_slot_to_cm,
                aliases_by_slot_id=aliases_by_slot_id,
            ),
            filters=FilterFacilities(paren_comparison_operands=True),
        )

    @staticmethod
    def _reserve_dataset_field_names(allocator: AliasAllocator, dataset: SlayerDataset) -> None:
        """Reserve every name a ``<relation>.*`` projection of ``dataset`` can"""
        names: List[str] = []
        for c in dataset.fields:
            names.append(c.name)
            if c.is_base and c.physical_name != c.name:
                names.append(c.physical_name)
        allocator.reserve(*names)

    @staticmethod
    def _maybe_quote_ident(ident: Optional[Expression]) -> None:
        """Thin delegator to :func:`slayer.sql.naming.maybe_quote_ident`"""
        maybe_quote_ident(ident)

    @staticmethod
    def _quote_mixed_case_identifiers(node: Expression) -> Expression:
        """Thin delegator to"""
        return quote_mixed_case_identifiers(node)

    def _to_ident(self, name: str) -> exp.Identifier:
        """Build a column/table-name identifier, quoting it when mixed-case"""
        ident = exp.to_identifier(name)
        self._maybe_quote_ident(ident)
        return ident

    def _to_table(self, name: str, alias: Optional[str] = None) -> Expression:
        """A (possibly qualified) table reference read with this dialect's identifier rules."""
        table = parse_table(name=name, dialect=self._dialect)
        if alias is not None:
            table.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))
        return table

    def _parse(self, sql: str, *, dialect: Optional[str] = None) -> Expression:
        """Parse ``sql`` via sqlglot, applying SLayer-specific AST rewrites."""
        return parse_expression(
            sql=sql, target_dialect=self._dialect, parse_dialect=self._parse_dialect(dialect),
        )

    def _parse_predicate(self, sql: str, *, dialect: Optional[str] = None) -> Expression:
        """Parse a bare WHERE/HAVING predicate expression."""
        return parse_predicate(
            sql=sql, target_dialect=self._dialect, parse_dialect=self._parse_dialect(dialect),
        )

    def _parse_dialect(self, dialect: Optional[str]) -> SqlDialect:
        return self._dialect if dialect in (None, self.dialect) else get_dialect(dialect)




    def _embed_dataset_sql(self, *, sql: str, alias: str) -> Expression:
        """A dataset's own ``sql`` as an aliased subquery, its CTEs renamed through the
        generation allocator so a later hoist never meets another statement's names."""
        statement = self._parse(sql)
        allocator = self._gen_allocator or self._new_allocator()
        limit = self._dialect.max_identifier_bytes
        rename_embedded_ctes(statement, allocate=lambda name: allocator.allocate_cte(
            fit_identifier(name=f"_w_{name}", limit=limit),
        ))
        return exp.Subquery(this=statement, alias=exp.to_identifier(alias))

    def _quote_ident(self, name: str) -> str:
        """Render ``name`` as ONE dialect-quoted identifier string."""
        return exp.to_identifier(name, quoted=True).sql(dialect=self.dialect)

    @staticmethod
    def _carry_aliases_in_plan_order(
        aliases_by_slot_id: Dict[str, List[str]],
    ) -> List[str]:
        """Aliases an inner stage carries forward, in PLAN order (B8)."""
        out: List[str] = []
        owner_of: Dict[str, str] = {}
        for sid, aliases in aliases_by_slot_id.items():
            for alias in aliases:
                owner = owner_of.get(alias)
                if owner == sid:
                    raise ValueError(
                        f"slot {sid!r} renders the alias {alias!r} more than "
                        f"once; an inner stage cannot carry the same output "
                        f"name twice",
                    )
                if owner is not None:
                    raise ValueError(
                        f"slots {owner!r} and {sid!r} both render the alias "
                        f"{alias!r}; an inner stage cannot carry the same "
                        f"output name twice",
                    )
                owner_of[alias] = sid
                out.append(alias)
        return out





    def _date_offset(
        self, expr: Expression, *, count: int, unit: TimeGranularity, operand: Optional[DataType],
    ) -> Expression:
        """``expr`` moved by ``count`` ``unit``s through the dialect's one date-arithmetic primitive."""
        typed = DataType.DATETIME if operand is None or operand not in TEMPORAL_TYPES else operand
        return self._dialect.build_date_add(
            expr=expr, count=exp.Literal.number(count), unit=unit, operand=typed,
        )

    def _calendar_offset_bucket(
        self, *, bucket_expr: Expression, bucket_type: DataType, periods: int, shift_granularity: Granularity,
        bucket_granularity: Granularity,
    ) -> Tuple[Expression, DataType]:
        """The bucket ``periods`` steps of ``shift_granularity`` from ``bucket_expr`` (a ``bucket_type``), and its
        type."""
        base = granularity_parts(shift_granularity)[0]
        shifted = self._dialect.bucket_step(
            bucket=bucket_expr, count=int(periods), unit=shift_granularity, operand=bucket_type,
        )
        shifted_type = date_add_type(bucket_type, base)
        if _shift_preserves_bucket_starts(bucket=bucket_granularity, shift=shift_granularity):
            return shifted, shifted_type
        rebucketed = self._dialect.build_bucket(
            col_expr=shifted, granularity=bucket_granularity, operand=shifted_type,
        )
        return rebucketed, granularity_bucket_type(shifted_type, bucket_granularity)

    def _temporal_operands(
        self, time: Expression, time_type: DataType, bound: Expression, bound_type: DataType,
    ) -> Dict[str, Expression]:
        """A comparison's two temporal operands as the dialect compares them."""
        left, right = temporal_sides((time, time_type, bound, bound_type), dialect=self._dialect)
        return {"this": left, "expression": right}

    def _build_date_trunc(self, *, col_expr: Expression, key: TimeTruncKey) -> Expression:
        """The bucket ``key`` of ``col_expr`` (its rendered source), through the dialect strategy."""
        return render_bucket(key=key, source=col_expr, dialect=self._dialect, field_type=self._field_types())

    def _bucket_type(self, key: TimeTruncKey) -> DataType:
        """The logical type of bucket ``key`` under the active root's column types."""
        return granularity_bucket_type(bucket_operand(key, field_type=self._field_types()), key.granularity)

    def _rewrite_log_aliases(self, node: Expression) -> Expression:
        """Thin delegator to the shared log-alias policy in"""
        return rewrite_log_alias(node, dialect=self._dialect)

    def _resolve_sql(
        self,
        sql: Optional[str],
        name: str,
        dataset_name: str,
        type: Optional[DataType] = None,
        field: Optional[DatasetField] = None,
    ) -> Expression:
        """Resolve an enriched SQL expression to a sqlglot AST node; a base ``field``'s column as it is spelled."""
        if field is not None and field.is_base:
            return exp.Column(this=field.column(self._dialect), table=exp.to_identifier(dataset_name))
        if sql is None:
            return exp.Column(this=self._to_ident(name), table=exp.to_identifier(dataset_name))
        if sql.isidentifier():
            return exp.Column(this=self._to_ident(sql), table=exp.to_identifier(dataset_name))
        return _wrap_cast_for_type(
            dialect=self._dialect, expr=self._parse(sql), dt=self._dialect.declared_cast_type(type),
        )

    def _resolve_value_ast(self, spec: AggRenderSpec) -> Expression:
        """The spec's value: its rendered AST, else ``spec.sql`` (or ``spec.name``) resolved."""
        if spec.value is not None:
            return spec.value.copy()
        return self._resolve_sql(
            sql=spec.sql,
            name=spec.name,
            dataset_name=spec.dataset_name,
            type=spec.field_type,
        )

    def _build_agg(
        self,
        spec: "AggRenderSpec | None" = None,
    ) -> tuple[Expression, bool]:
        """Build an aggregation expression from an ``AggRenderSpec`` through the shared dispatch."""
        if spec is None:  # pragma: no cover — defensive
            raise ValueError("_build_agg requires a 'spec'.")
        if not spec.aggregation:
            return self._resolve_value_ast(spec), False
        return render_aggregate(self._aggregate_spec(spec), dialect=self._dialect), True

    def _aggregate_spec(self, spec: AggRenderSpec) -> AggregateSpec:
        """``spec`` fully resolved: its value AST (``None`` for a star) and its parameters' SQL."""
        custom = not is_builtin_agg(spec.aggregation) or bool(spec.expression)
        unvalued = spec.sql is None and spec.value is None
        is_star = unvalued and (not spec.name if custom else spec.aggregation == "count")
        return AggregateSpec(
            aggregation=spec.aggregation,
            value=None if is_star else self._resolve_value_ast(spec),
            # A parameter is read like the aggregated value (a boolean as its integer).
            bindings={
                name: aggregate_input(value=kwarg.value, aggregation=spec.aggregation, input_type=kwarg.input_type,
                                      dialect=self._dialect)
                for name, kwarg in spec.agg_kwargs.items()
            },
            input_type=spec.input_type,
            element_type=spec.element_type,
            expression=spec.expression,
            distinct=spec.distinct,
            order=spec.order,
            mask=spec.mask,
            argument=spec.argument,
            measure=spec.measure,
        )

    def _build_median(self, inner: Expression) -> Expression:
        return self._dialect.build_median(inner=inner)

    def _build_percentile(self, spec: AggRenderSpec) -> Expression:
        return render_aggregate(self._aggregate_spec(spec), dialect=self._dialect)

    def _empty_value_expr(self, empty: EmptyValue) -> Optional[Expression]:
        """An aggregate's empty value as SQL (``None``: NULL)."""
        if isinstance(empty, EmptyList):
            return self._dialect.empty_list()
        return None if empty is None else exp.Literal.number(empty)

    def _pick_once(self, value: Expression, *, input_type: Optional[DataType]) -> Expression:
        """An association producer's per-entity pick of a constant ``value`` (MAX)."""
        return apply_aggregate(
            entry=resolve_agg_entry("max"), value=value, input_type=input_type, dialect=self._dialect,
        )

    def _expression_template(self, *, agg_name: str, expression: str) -> SqlTemplate:
        try:
            return sql_template(text=expression, dialect=self.dialect)
        except SqlTemplateError as e:
            raise SqlTemplateError(f"Aggregation '{agg_name}': {e}") from e

    def generate_from_planned(self, planned_query, *, bundle) -> str:
        """Render a typed ``PlannedQuery`` to finished SQL (public entry)."""
        self._gen_attached_types = planned_query.attached_types
        with collecting_minted() as minted:
            statement = _native_asof_retried(lambda: self._build_from_planned(planned_query, bundle=bundle))
        return _finish_statement(
            statement, dialect=self._dialect, exempt=_user_authored_exemptions(bundle=bundle, dialect=self._dialect),
            minted=minted,
        )

    def _build_from_planned(
        self, planned_query, *, bundle, as_cte_body: bool = False,
        reuse_allocator: bool = False, producer_kernel=None,
    ) -> exp.Select:
        """Compose a typed ``PlannedQuery`` as AST, in a fresh generation scope unless ``reuse_allocator``."""
        self._assert_projection_is_public(planned_query)
        if reuse_allocator and self._gen_allocator is not None:
            return self._generate_from_planned_impl(
                planned_query, bundle=bundle, as_cte_body=as_cte_body,
                producer_kernel=producer_kernel,
            )
        else:
            prev_allocator = getattr(self, "_gen_allocator", None)
            prev_rendered = getattr(self, "_gen_rendered_producers", None)
            prev_split_consumers = self._gen_split_consumers
            prev_reuse_deps = self._gen_reuse_deps
            prev_dep_stack = self._gen_dep_stack
            self._gen_allocator = self._new_allocator()
            self._gen_rendered_producers = {}
            self._gen_split_consumers = []
            self._gen_reuse_deps = {}
            self._gen_dep_stack = []
            try:
                return self._generate_from_planned_impl(
                    planned_query, bundle=bundle, as_cte_body=as_cte_body,
                    producer_kernel=producer_kernel,
                )
            finally:
                self._gen_allocator = prev_allocator
                self._gen_rendered_producers = prev_rendered
                self._gen_split_consumers = prev_split_consumers
                self._gen_reuse_deps = prev_reuse_deps
                self._gen_dep_stack = prev_dep_stack

    @staticmethod
    def _assert_projection_is_public(planned_query) -> None:
        """The renderer-side belt for the public-projection invariant (§5.2)."""
        slots = {
            slot.id: slot
            for slot in planned_query.slots
        }
        for sid in planned_query.projection:
            slot = slots.get(sid)
            if slot is not None and slot.hidden:
                raise ValueError(
                    f"hidden slot {sid!r} reached the public projection; the "
                    f"plan's projection must contain only public slots "
                    f"(a model_copy that skips validation is the usual cause)",
                )

    def _generate_from_planned_impl(
        self, planned_query, *, bundle: ResolvedSourceBundle, as_cte_body: bool = False, producer_kernel=None,
    ) -> exp.Select:
        """Compose one planned query with its root's field types in reach of alias-mode renders."""
        source_dataset = bundle.population
        if source_dataset is None:
            raise ValueError(
                "generate_from_planned requires bundle.source_model to be set",
            )
        layer = planned_query.population_windows
        if layer is not None:
            source_dataset = layer.extended(source_dataset, zone=bundle.time_zone)
            bundle = bundle.rerooted(source_dataset, replacing=[source_dataset])
        self._gen_population_windows.append(None if layer is None else (planned_query.source_relation, layer))
        dataset_types = dataset_field_type(dataset=source_dataset, datasets_by_name=bundle.datasets_by_name)
        self._gen_field_types.append(with_attached_types(dataset_types, table=self._gen_attached_types))
        outer_attached, self._gen_attached_ctes = self._gen_attached_ctes, {}
        # The outermost spine render declares every sequence CTE rendered within it (nested producers included).
        owns_spine = planned_query.spine is not None and not self._gen_spines
        outer_spine_ctes = self._gen_spine_ctes
        if planned_query.spine is not None:
            self._gen_spines.append(planned_query.spine)
        if owns_spine:
            self._gen_spine_ctes = []
        try:
            out = self._generate_from_planned_body(
                planned_query, bundle=bundle, as_cte_body=as_cte_body,
                producer_kernel=producer_kernel,
            )
            if owns_spine and self._gen_spine_ctes:
                raise ValueError("a spine sequence CTE was rendered but never declared")
            return out
        finally:
            self._gen_attached_ctes = outer_attached
            self._gen_field_types.pop()
            self._gen_population_windows.pop()
            if planned_query.spine is not None:
                self._gen_spines.pop()
            if owns_spine:
                self._gen_spine_ctes = outer_spine_ctes

    def _generate_from_planned_body(  # NOSONAR(S3776) — top-level dispatch over cross-dataset / transform-chain / plain branches plus the conditional outer-trim wrap. Each branch is a coherent compilation strategy; extracting would scatter the shared planned_query / slots_by_id / aliases_by_slot_id state across helpers without simplifying anything.
        self,
        planned_query,
        *,
        bundle: ResolvedSourceBundle,
        as_cte_body: bool = False,
        producer_kernel=None,
    ) -> exp.Select:
        """Compose a typed ``PlannedQuery`` as one statement AST."""

        source_dataset = bundle.population
        source_relation = planned_query.source_relation
        spine_mark = len(self._gen_spine_ctes)

        _row_attaches = [
            r for r in planned_query.regroup_attach_plans
            if r.attach_phase == "row"
        ]
        _combined_attaches = [
            r for r in planned_query.regroup_attach_plans
            if r.attach_phase == "combined"
        ]
        # One hoisted gate: above the kernel-body / combined-attaches early
        # returns so every render path raises the same shape error.
        self._validate_transform_input_shapes(planned_query=planned_query)
        # Belts against a model_copy that bypassed the plan-time validators.
        self._assert_stages_assigned(planned_query=planned_query)
        validate_grain_determination(planned_query)

        if (
            as_cte_body
            and producer_kernel is not None
            and producer_kernel.kind not in ("plain", "single_value")
        ):
            window_rows, self._gen_window_rows = self._gen_window_rows, None
            return self._render_kernel_producer_body(
                planned_query=planned_query, bundle=bundle,
                kernel=producer_kernel, window_rows=window_rows,
            )

        if _combined_attaches or planned_query.row_supply is not None:
            return self._render_with_combined_attaches(
                planned_query=planned_query, bundle=bundle, spine_mark=spine_mark,
            )

        slots_by_id = {
            s.id: s
            for s in planned_query.slots
        }

        # _base projects every BASE ∧ needs_field value in plan order;
        # this path carries no combined attaches, so nothing is isolated.
        base_render_order = staged_plan.base_render_order(planned_query)

        regroup_ctes, regroup_env, regroup_join_specs, reused_row_ctes = (
            self._prepare_regroup_attaches(planned_query=planned_query, bundle=bundle)
            if _row_attaches
            else ([], {}, [], [])
        )

        (
            base_select,
            aliases_by_slot_id,
            has_aggregation,
            group_by_keys,
            dimension_values,
        ) = self._build_base_select_for_planned(
            planned_query=planned_query,
            bundle=bundle,
            source_dataset=source_dataset,
            source_relation=source_relation,
            base_render_order=base_render_order,
            slots_by_id=slots_by_id,
            regroup_env=regroup_env,
            regroup_join_specs=regroup_join_specs,
        )

        where_clause, having_clause = self._build_where_having_from_planned(
            planned_query=planned_query,
            source_relation=source_relation,
            source_dataset=source_dataset,
            bundle=bundle,
            aliases_by_slot_id=aliases_by_slot_id,
            regroup_env=regroup_env,
            dimension_values=dimension_values,
        )

        if where_clause is not None:
            base_select = base_select.where(where_clause)
        base_select = self._semi_join_restricted(
            base_select, planned_query=planned_query, source_dataset=source_dataset,
            source_relation=source_relation, bundle=bundle,
        )

        # dim-only dedup emits GROUP BY before LIMIT so unique dim tuples aren't dropped past row N;
        # raw-row mode opts out.
        dim_only_dedup = (
            planned_query.grain is not None
            and bool(group_by_keys)
            and not has_aggregation
        )
        needs_group_by = has_aggregation or dim_only_dedup
        if needs_group_by and group_by_keys:
            for gb in group_by_keys.values():
                base_select = base_select.group_by(gb)

        if having_clause is not None:
            base_select = base_select.having(having_clause)
        prelude = [*self._take_spine_ctes(since=spine_mark), *regroup_ctes]

        # With no blocker the pipeline collapses to one SELECT; the only blocker here is materialised hidden
        # order/filter slots, forcing an outer trim wrap.
        if not planned_query.transform_layers:
            public_slot_ids = set(planned_query.projection)
            blockers = fusion_blockers(
                has_combined_phase=False,
                has_transform_steps=False,
                trims_hidden_fields=any(
                    sid not in public_slot_ids for sid in base_render_order
                ),
            )
            if self._force_unfused:
                blockers.append("forced unfused (test seam)")
            if blockers:
                final_select = self._build_outer_trim_wrap_select(
                    base_select=base_select,
                    planned_query=planned_query,
                    source_relation=source_relation,
                    aliases_by_slot_id=aliases_by_slot_id,
                    slots_by_id=slots_by_id,
                    bundle=bundle,
                )
            else:
                final_select = self._apply_planned_order_limit(
                    select=base_select,
                    planned_query=planned_query,
                    source_relation=source_relation,
                    slots_by_id=slots_by_id,
                    source_dataset=source_dataset,
                    bundle=bundle,
                    aliases_by_slot_id=aliases_by_slot_id,
                )
            if prelude:
                final_select = self._assemble_with_chain(
                    entries=prelude, final=final_select,
                    external_names=self._external_cte_names(),
                )
            return final_select

        # Chain bodies stay exp.Select end-to-end: render-to-text-and-reparse would mis-split the dotted
        # <relation>.<alias> names on dot-path dialects.
        return self._render_steps_and_post(
            prelude_nodes=prelude,
            tail_select=base_select,
            tail_schema=aliases_by_slot_id,
            tail_phase="base",
            planned_query=planned_query,
            bundle=bundle,
            source_dataset=source_dataset,
            source_relation=source_relation,
            slots_by_id=slots_by_id,
            regroup_env=regroup_env,
            regroup_join_specs=regroup_join_specs,
            reserve_bare_aliases=True,
            reused_names=reused_row_ctes,
        )


    def _run_transform_chain(
        self,
        *,
        chain: ChainState,
        render: RenderState,
        chain_tail: str,
    ) -> str:
        """The one driver for the transform-step phase: level-ascending batches,
        then the fused trailing derived-composite step (D8)."""
        planned_query = render.planned_query
        # Batches by planner-assigned derived level, ascending (D8): within a
        # level, window batch, then time_shift, then cp, in transform_layers
        # order — the exact sequence the retired Kahn readiness rounds produced.
        levels = sorted({
            chain.slots_by_id[sid].stage.level
            for layer in planned_query.transform_layers
            for sid in layer.slot_ids
        })
        step_num = 0
        for level in levels:
            ready_window, ready_time_shift, ready_cp = _layer_batches_at_level(
                planned_query, slots_by_id=chain.slots_by_id, level=level,
            )
            if ready_window:
                chain_tail, step_num = self._emit_window_batch_step(
                    ready_window=ready_window,
                    ctes=chain.ctes,
                    chain_tail=chain_tail,
                    cte_allocator=chain.cte_allocator,
                    step_num=step_num,
                    slots_by_id=chain.slots_by_id,
                    slot_id_by_key=chain.slot_id_by_key,
                    available_alias_by_slot_id=chain.available_alias_by_slot_id,
                    aliases_by_slot_id=chain.aliases_by_slot_id,
                    source_relation=chain.source_relation,
                    planned_query=planned_query,
                )
            chain_tail = self._emit_time_shift_layers(
                ready_time_shift=ready_time_shift,
                chain=chain,
                render=render,
                chain_tail=chain_tail,
            )
            chain_tail = self._emit_cp_layers(
                ready_cp=ready_cp,
                chain=chain,
                render=render,
                chain_tail=chain_tail,
            )

        chain_tail, step_num = self._emit_unmaterialised_post_phase_step(
            ctes=chain.ctes,
            chain_tail=chain_tail,
            cte_allocator=chain.cte_allocator,
            step_num=step_num,
            slot_id_by_key=chain.slot_id_by_key,
            available_alias_by_slot_id=chain.available_alias_by_slot_id,
            aliases_by_slot_id=chain.aliases_by_slot_id,
            source_relation=chain.source_relation,
            planned_query=planned_query,
        )
        return chain_tail

    def _render_steps_and_post(
        self,
        *,
        prelude_nodes: List["CteEntry"],
        tail_select: exp.Select,
        tail_schema: Dict[str, List[str]],
        tail_phase: NodePhase,
        planned_query,
        bundle,
        source_dataset,
        source_relation: str,
        slots_by_id: Dict[str, Any],
        regroup_env: Optional[Dict[Any, Expression]] = None,
        regroup_join_specs: Optional[List[Tuple[str, List[Tuple[Any, str, Optional[DataType]]]]]] = None,
        reserve_bare_aliases: bool = False,
        reused_names: Sequence[str] = (),
    ) -> exp.Select:
        """Steps + post phases over a built relation tail (D1) — shared by the"""
        # The base relation joins the prelude producers AND any reused producer its
        # tail_select reads (a dual-role producer shared with the combined/row phase);
        # both are declared so the split re-keys the edge onto the hoisted base (P6).
        base_node = Node(
            name="base",
            phase=tail_phase,
            query=tail_select,
            depends_on=[*[e.name for e in prelude_nodes], *reused_names],
            schema_by_slot={sid: list(a) for sid, a in tail_schema.items()},
        )
        ctes: List[CteEntry] = [*prelude_nodes, base_node]
        cte_allocator = self._gen_allocator or self._new_allocator()
        cte_allocator.reserve(*(entry.name for entry in ctes))
        if reserve_bare_aliases:
            _alias_prefix = f"{source_relation}."
            cte_allocator.reserve(*(
                a[len(_alias_prefix):] if a.startswith(_alias_prefix) else a
                for aliases in base_node.schema_by_slot.values()
                for a in aliases
            ))
        aliases_by_slot_id: Dict[str, List[str]] = {
            sid: list(a) for sid, a in base_node.schema_by_slot.items()
        }
        slot_id_by_key: Dict[Any, str] = {
            s.key: s.id for s in slots_by_id.values()
        }
        available_alias_by_slot_id: Dict[str, str] = {
            sid: aliases[0]
            for sid, aliases in aliases_by_slot_id.items()
            if aliases
        }
        chain_state = ChainState(
            ctes=ctes,
            cte_allocator=cte_allocator,
            slots_by_id=slots_by_id,
            slot_id_by_key=slot_id_by_key,
            available_alias_by_slot_id=available_alias_by_slot_id,
            aliases_by_slot_id=aliases_by_slot_id,
            source_dataset=source_dataset,
            source_relation=source_relation,
        )
        render_state = RenderState(
            planned_query=planned_query, bundle=bundle,
            regroup_env=regroup_env, regroup_join_specs=regroup_join_specs,
        )
        chain_tail = self._run_transform_chain(
            chain=chain_state,
            render=render_state,
            chain_tail=base_node.name,
        )
        return self._finalize_planned_transform_chain(
            ctes=ctes,
            chain_tail=chain_tail,
            slots_by_id=slots_by_id,
            slot_id_by_key=slot_id_by_key,
            available_alias_by_slot_id=available_alias_by_slot_id,
            aliases_by_slot_id=aliases_by_slot_id,
            planned_query=planned_query,
        )

    def _emit_step_cte(
        self,
        *,
        ctes: List["CteEntry"],
        chain_tail: str,
        step_num: int,
        cte_allocator,
        aliases_by_slot_id: Dict[str, List[str]],
        available_alias_by_slot_id: Dict[str, str],
        source_relation: str,
        slot_entries: Iterable[Tuple[str, ValueSlot]],
        render: Callable[[ValueSlot], Expression],
    ) -> Tuple[str, int]:
        """Emit one transform-chain step CTE and advance the chain."""
        step_num += 1
        step_name = cte_allocator.allocate_cte(f"step{step_num}")
        prev_cte = chain_tail
        carry_aliases = self._carry_aliases_in_plan_order(aliases_by_slot_id)
        step_parts: List[Expr] = [exp.column(a, quoted=True) for a in carry_aliases]
        # Siblings render against prev_cte only: a step's own aliases publish after its SELECT.
        published: List[Tuple[str, str]] = []
        for map_key, slot in slot_entries:
            names = list(slot.public_aliases) or [slot.declared_name]
            rendered = render(slot)
            if slot.type is not None:
                rendered = _wrap_cast_for_type(dialect=self._dialect, expr=rendered, dt=slot_cast_type(slot, dialect=self._dialect))
            # One column per declared name (C13); as_ copies its child, so the rendered node is safely reused.
            for alias in names:
                full_alias = (result_key_from_alias(source_relation=source_relation, alias=alias) if slot.public_aliases
                              else internal_result_key(source_relation=source_relation, name=alias))
                step_parts.append(rendered.as_(full_alias, quoted=True))
                published.append((map_key, full_alias))
        for map_key, full_alias in published:
            aliases_by_slot_id.setdefault(map_key, []).append(full_alias)
            available_alias_by_slot_id.setdefault(map_key, full_alias)
        ctes.append(CteEntry(
            name=step_name,
            query=exp.Select().select(*step_parts).from_(prev_cte),
            depends_on=[prev_cte],
        ))
        return step_name, step_num

    @staticmethod
    def _unmaterialised_post_slots(
        planned_query: PlannedQuery, aliases_by_slot_id: Dict[str, List[str]],
    ) -> List[ValueSlot]:
        """DERIVED composite slots needing a column, not yet materialised —
        every level fused into the one trailing step (D8, sql P11). A mask-only
        value has ``needs_field=False`` and renders as a predicate."""
        return [
            cslot
            for cslot in slots_in_phase(planned_query.slots, phase=Phase.POST)
            if is_slot_composite(cslot.key)
            and cslot.id not in aliases_by_slot_id
            and cslot.needs_field
            and cslot.stage is not None
            and cslot.stage.kind is StageKind.DERIVED
        ]

    def _emit_window_batch_step(
        self,
        *,
        ready_window,
        ctes,
        chain_tail,
        cte_allocator,
        step_num,
        slots_by_id,
        slot_id_by_key,
        available_alias_by_slot_id,
        aliases_by_slot_id,
        source_relation,
        planned_query,
    ) -> tuple:
        """One ``step<n>`` CTE for a Kahn batch of window layers, carrying every"""
        window_entries = [
            (slot_id, slots_by_id[slot_id])
            for layer in ready_window
            for slot_id in layer.slot_ids
        ]
        return self._emit_step_cte(
            ctes=ctes,
            chain_tail=chain_tail,
            step_num=step_num,
            cte_allocator=cte_allocator,
            aliases_by_slot_id=aliases_by_slot_id,
            available_alias_by_slot_id=available_alias_by_slot_id,
            source_relation=source_relation,
            slot_entries=window_entries,
            render=lambda slot: self._render_window_transform_sql(
                slot=slot,
                slots_by_id=slots_by_id,
                slot_id_by_key=slot_id_by_key,
                available_alias_by_slot_id=available_alias_by_slot_id,
                planned_query=planned_query,
            ),
        )

    def _emit_time_shift_layers(
        self,
        *,
        ready_time_shift,
        chain: ChainState,
        render: RenderState,
        chain_tail,
    ):
        """Emit the ``shifted_`` + ``sjoin_`` CTE pair for each ready"""
        for layer in ready_time_shift:
            for slot_id in layer.slot_ids:
                slot = chain.slots_by_id[slot_id]
                chain_tail = self._emit_time_shift_ctes_for_planned(
                    slot=slot,
                    chain=chain,
                    render=render,
                    chain_tail=chain_tail,
                )
        return chain_tail

    def _emit_cp_layers(
        self,
        *,
        ready_cp,
        chain: ChainState,
        render: RenderState,
        chain_tail,
    ):
        """Emit the ``cp_reset_`` + ``cp_value_`` CTE pair for each ready"""
        for layer in ready_cp:
            for slot_id in layer.slot_ids:
                slot = chain.slots_by_id[slot_id]
                chain_tail = self._emit_consecutive_periods_ctes_for_planned(
                    slot=slot,
                    chain=chain,
                    render=render,
                    chain_tail=chain_tail,
                )
        return chain_tail

    def _emit_unmaterialised_post_phase_step(
        self,
        *,
        ctes,
        chain_tail,
        cte_allocator,
        step_num,
        slot_id_by_key,
        available_alias_by_slot_id,
        aliases_by_slot_id,
        source_relation,
        planned_query,
    ) -> tuple:
        """Materialise projected POST-phase composite (``is_slot_composite``) slots"""
        unmaterialised = self._unmaterialised_post_slots(
            planned_query, aliases_by_slot_id,
        )
        if not unmaterialised:
            return chain_tail, step_num
        return self._emit_step_cte(
            ctes=ctes,
            chain_tail=chain_tail,
            step_num=step_num,
            cte_allocator=cte_allocator,
            aliases_by_slot_id=aliases_by_slot_id,
            available_alias_by_slot_id=available_alias_by_slot_id,
            source_relation=source_relation,
            slot_entries=[(cslot.id, cslot) for cslot in unmaterialised],
            render=lambda cslot: render_value_key(
                key=cslot.key,
                ctx=self._alias_render_ctx(
                    slot_id_by_key=slot_id_by_key,
                    available_alias_by_slot_id=available_alias_by_slot_id,
                ),
            ),
        )

    def _finalize_planned_transform_chain(
        self,
        *,
        ctes,
        chain_tail,
        slots_by_id,
        slot_id_by_key,
        available_alias_by_slot_id,
        aliases_by_slot_id,
        planned_query,
    ) -> exp.Select:
        """The ``WITH`` chain whose final select (POST filters as its ``WHERE``) sits under the public outer wrap."""
        projected = self._carry_aliases_in_plan_order(aliases_by_slot_id)
        final_select = exp.Select().select(
            *(exp.column(a, quoted=True) for a in projected),
        ).from_(chain_tail)
        post_where = _conjunction(self._render_post_phase_filter_conditions(
            planned_query=planned_query,
            slot_id_by_key=slot_id_by_key,
            available_alias_by_slot_id=available_alias_by_slot_id,
        ))
        if post_where is not None:
            final_select = final_select.where(post_where)
        chain = self._assemble_with_chain(
            entries=ctes, final=final_select,
            external_names=self._external_cte_names(),
        )
        return self._public_outer_wrap(
            inner=chain,
            public_aliases=_cycle_public_aliases_in_projection_order(
                planned_query=planned_query,
                slots_by_id=slots_by_id,
                aliases_by_slot_id=aliases_by_slot_id,
            ),
            order_terms=self._planned_order_terms(
                planned_query=planned_query,
                slots_by_id=slots_by_id,
                available_alias_by_slot_id=available_alias_by_slot_id,
            ),
            planned_query=planned_query,
            stage_keys=self._stage_key_columns(planned_query, aliases_by_slot_id=aliases_by_slot_id),
        )


    @staticmethod
    def _assert_stages_assigned(*, planned_query) -> None:
        """Refuse a plan any of whose values is unstaged; the
        plan-time validator already enforces this, but ``model_copy`` bypasses it."""
        for slot in planned_query.slots:
            if slot.stage is None:
                raise MaterialisationStageError(
                    f"value {slot.id!r} reached SQL generation unstaged; the "
                    f"generator refuses a plan the staging pass has not run over.",
                )

    @staticmethod
    def _validate_transform_input_shapes(*, planned_query) -> None:
        """Reject unsupported ``consecutive_periods`` input shapes before any
        render path branches (``time_shift`` inputs are checker-typed at plan
        time — engine P9)."""
        slots_map = {
            s.id: s
            for s in planned_query.slots
        }
        for layer in planned_query.transform_layers:
            if layer.op != "consecutive_periods":
                continue
            for sid in layer.slot_ids:
                slot = slots_map.get(sid)
                if slot is None or not isinstance(slot.key, TransformKey):
                    continue
                _validate_consecutive_periods_input(
                    op=layer.op, inner=slot.key.input,
                )

    def _resolve_agg_inputs_via_scope(  # NOSONAR(S3776) — one cohesive Law-1 discovery pass: three ordered sub-passes (DatasetField.filter → source → kwargs) over the local aggregates via small closures sharing scope/resolved. Extracting them would scatter the ordered-registration contract that keeps the base FROM byte-identical.
        self, *, base_render_order, slots_by_id, scope: ScopeFrame,
        skip_cross_dataset_aggs: bool = False,
    ) -> "Dict[Any, Dict[str, ResolvedAggKwarg]]":
        """Resolve every LOCAL aggregate's relationship-crossing inputs through the host"""

        resolved: "Dict[Any, Dict[str, ResolvedAggKwarg]]" = {}

        def _walk(key, fn) -> None:
            if isinstance(key, AggregateKey):
                # A host-grain aggregate renders inline and must register its source relationship path (Law 1) — but
                # not when a _cm_ CTE owns it (would add an unused, cardinality-changing join).
                if not source_anchor_path(key.source) or (
                    _is_host_grain(key) and not skip_cross_dataset_aggs
                ):
                    fn(key)
            elif isinstance(key, ArithmeticKey):
                for o in key.operands:
                    _walk(o, fn)
            elif isinstance(key, ScalarCallKey):
                for a in key.args:
                    _walk(a, fn)
            elif isinstance(key, (CastKey, ListSetKey)):
                _walk(key.source, fn)

        def _for_each_local_agg(fn) -> None:
            for sid in base_render_order:
                slot = slots_by_id.get(sid)
                if slot is not None and slot.phase == Phase.AGGREGATE:
                    _walk(slot.key, fn)

        def _resolve_source(key) -> None:
            # Expression sources resolve too: a FieldSqlKey operand
            # whose derived SQL crosses relationships must register them (Law 1).
            if isinstance(
                key.source, (FieldSqlKey, *_AGGREGATED_EXPRESSIONS),
            ) or source_anchor_path(key.source):
                assert not isinstance(key.source, TimePointCmpKey)  # lowered by the checker before planning
                scope.resolve(key.source)

        def _resolve_kwargs(key) -> None:
            kw = self._resolve_agg_kwargs_for_key(key=key, scope=scope)
            if kw:
                resolved[key] = kw

        def _resolve_first_last_time_arg(key) -> None:
            arg = self._explicit_time_arg_of(key)
            if arg is None:
                return
            # A path-bearing derived time arg is a hop past the target; skip it — anchoring against source_relation
            # would register a bogus relationship path.
            if isinstance(arg, FieldSqlKey) and arg.path:
                return
            scope.resolve(arg)

        def _resolve_filter(key) -> None:
            if key.filter is not None:
                scope.resolve(key.filter)
            for o in key.order:
                scope.resolve(o)

        _for_each_local_agg(_resolve_source)
        _for_each_local_agg(_resolve_kwargs)
        _for_each_local_agg(_resolve_first_last_time_arg)
        _for_each_local_agg(_resolve_filter)
        return resolved

    def _throwaway_frame(
        self, *, dataset, relation: str, bundle, attached_fields=None,
    ) -> ScopeFrame:
        """A target-rooted ``ScopeFrame`` built purely to reproduce an anchored"""
        # The generation allocator: its join aliases must match FROM's.
        allocator = self._gen_allocator or self._new_allocator()
        return ScopeFrame(
            scope_id=allocator.next_scope_id(relation),
            root_dataset=dataset,
            root_relation=relation,
            bundle=bundle,
            dialect=self._dialect,
            allocator=allocator,
            attached_fields=dict(attached_fields or {}),
            attached_types=self._gen_attached_types,
        )

    @staticmethod
    def _resolve_plain_row_fields(
        *, render_slot_ids: Iterable[str], order_slot_ids: Iterable[str], slots_by_id: Dict[str, Any],
        scope: ScopeFrame,
    ) -> Dict[str, Expression]:
        """Resolve ROW slots' plain fields (a ``TimeTruncKey``'s untruncated source) through ``scope``;
        order-only slots, which the base select does not read, register their relationship path only."""

        def _plain(sid: str) -> Optional[FieldKey | AttachedKey]:
            slot = slots_by_id.get(sid)
            if slot is None or slot.phase != Phase.ROW:
                return None
            field = slot.key.source if isinstance(slot.key, TimeTruncKey) else slot.key
            return field if isinstance(field, (FieldKey, AttachedKey)) else None

        out: Dict[str, Expression] = {}
        for sid in render_slot_ids:
            field = _plain(sid)
            if field is not None and sid not in out:
                out[sid] = scope.resolve(field)
        for sid in order_slot_ids:
            field = _plain(sid)
            if isinstance(field, FieldKey) and sid not in out:
                scope.register_path_prefixes(field.path)
        return out

    def _render_computed_dims_via_scope(
        self, *, base_render_order, slots_by_id, scope, carried: AbstractSet[str] = frozenset(),
    ) -> Dict[str, Expression]:
        """Render ROW-phase computed (expression) dimensions, and the carried values grouped as they are, through
        the HOST"""

        out: Dict[str, Expression] = {}
        for sid in base_render_order:
            slot = slots_by_id[sid]
            if (
                slot.phase == Phase.ROW
                and (slot.is_dimension or sid in carried)
                and is_slot_composite(slot.key)
            ):
                out[sid] = render_value_key(
                    key=slot.key,
                    ctx=RenderContext(scope=scope, dialect=self._dialect),
                )
        return out

    def _resolve_regroup_attach_conditions(
        self, *, regroup_join_specs, scope,
    ) -> List[Tuple[str, Optional[Expression]]]:
        """One ``(cte_name, condition)`` per regroup producer. Each host"""
        out: List[Tuple[str, Optional[Expression]]] = []
        for cte_name, pairs in (regroup_join_specs or []):
            operands = self._keyed_pairs([
                (
                    render_value_key(
                        key=host_key,
                        ctx=RenderContext(scope=scope, dialect=self._dialect),
                    ),
                    grain_alias_field(alias=producer_alias, table=cte_name),
                    host_key,
                )
                for host_key, producer_alias, _ in pairs
            ], right_types=[producer_type for _, _, producer_type in pairs])
            out.append((
                cte_name,
                build_grain_joinback_condition(pairs=operands, dialect=self._dialect),
            ))
        return out

    def _resolve_agg_kwargs_for_key(
        self, *, key, scope: ScopeFrame,
    ) -> "Optional[Dict[str, ResolvedAggKwarg]]":
        """Resolve a LOCAL aggregate's row-valued parameters through ``scope``, registering
        the relationship paths they cross (a row-attached placeholder resolves to its producer column)."""
        resolved = {
            kname: ResolvedAggKwarg(
                value=scope.resolve(kval),
                input_type=aggregation_source_type(kval, field_type=scope.field_type),
            )
            for kname, kval in getattr(key, "kwargs", ())
            if _is_row_param(kval)
        }
        return resolved or None

    def _build_base_select_for_planned(  # NOSONAR(S3776) — relationship-path collection and derived-dim expansion are extracted to helpers; the residual is the one cohesive per-slot ROW/AGGREGATE projection + GROUP-BY assembly pass.
        self,
        *,
        planned_query,
        bundle,
        source_dataset,
        source_relation: str,
        base_render_order: List[str],
        slots_by_id: Dict[str, Any],
        skip_cross_dataset_aggs: bool = False,
        skip_filter_ids: Optional[Set[str]] = None,
        regroup_env: Optional[Dict[Any, Expression]] = None,
        regroup_join_specs: Optional[List[Tuple[str, List[Tuple[Any, str, Optional[DataType]]]]]] = None,
    ):
        """Build the base SELECT (sqlglot ``Select``) for ``generate_from_planned``."""

        # Every relationship-crossing ref registers its path into host_scope.relationship_paths as it resolves (Law 1);
        # plain row fields resolve first, so first-seen order keeps the FROM stable.
        host_allocator = self._gen_allocator or self._new_allocator()
        host_scope = self._scope_frame(
            dataset=source_dataset, relation=source_relation,
            bundle=bundle, allocator=host_allocator,
            attached_fields=regroup_env,
        )
        plain_expr_by_sid = self._resolve_plain_row_fields(
            render_slot_ids=base_render_order,
            order_slot_ids=[e.slot_id for e in planned_query.order],
            slots_by_id=slots_by_id, scope=host_scope,
        )
        derived_expr_by_sid = self._expand_derived_row_dims(
            base_render_order=base_render_order, slots_by_id=slots_by_id,
            source_relation=source_relation, source_dataset=source_dataset,
            bundle=bundle, scope=host_scope,
            order_slot_ids=[e.slot_id for e in planned_query.order],
        )
        # Pre-render computed dimensions through the host scope so a relationship their expression crosses registers
        # before the FROM is built.
        carried_ids = frozenset(planned_query.carried)
        computed_dim_expr_by_sid = self._render_computed_dims_via_scope(
            base_render_order=base_render_order,
            slots_by_id=slots_by_id,
            scope=host_scope,
            carried=carried_ids,
        )
        # A row-level order expression reads its relationships from the host rows, so they join before the FROM is built.
        for entry in planned_query.order:
            slot = slots_by_id.get(entry.slot_id)
            if slot is not None and slot.phase == Phase.ROW and is_slot_composite(slot.key) \
                    and entry.slot_id not in computed_dim_expr_by_sid \
                    and not any(isinstance(k, AttachedKey) for k in walk_value_keys(slot.key)):
                render_value_key(key=slot.key, ctx=RenderContext(scope=host_scope, dialect=self._dialect))
        regroup_attach_conditions = self._resolve_regroup_attach_conditions(
            regroup_join_specs=regroup_join_specs, scope=host_scope,
        )
        # WHERE filters register their relationship paths too; skip those routed to a _cm_ CTE (registering here would
        # add an unused, cardinality-changing LEFT JOIN).
        self._resolve_where_filter_relationships_via_scope(
            planned_query=planned_query, scope=host_scope,
            skip_filter_ids=skip_filter_ids,
        )
        resolved_agg_kwargs = self._resolve_agg_inputs_via_scope(
            base_render_order=base_render_order,
            slots_by_id=slots_by_id,
            scope=host_scope,
            skip_cross_dataset_aggs=skip_cross_dataset_aggs,
        )
        from_clause, base_joins = self._build_from_and_joins(
            source_dataset=source_dataset,
            source_relation=source_relation,
            joined_paths=host_scope.relationship_paths.as_list(),
            bundle=bundle,
        )

        select_columns: list[Expr] = []
        group_by_keys: Dict[str, Expression] = {}
        # A grouped dimension's value where it differs from its GROUP BY key.
        display_by_sid: Dict[str, Expression] = {}
        has_aggregation = False
        alias_index: Dict[str, int] = {}
        aliases_by_slot_id: Dict[str, List[str]] = {}
        # Non-dimension composites render once every GROUP BY expression is known.
        deferred_composites: List[Tuple[int, Any, str]] = []

        def _record_alias(sid: str, full_alias: str) -> None:
            aliases_by_slot_id.setdefault(sid, []).append(full_alias)

        def _defer_composite(sid: str, slot, full_alias: str) -> None:
            deferred_composites.append((len(select_columns), slot, full_alias))
            select_columns.append(exp.null())
            _record_alias(sid, full_alias)

        for sid in base_render_order:
            slot = slots_by_id[sid]
            # Joined ROW slots project the full dotted result key, not the planner's flat declared_name, per the
            # result-key contract.
            full_alias = self._full_alias_for_slot(
                slot=slot,
                source_relation=source_relation,
                alias_index=alias_index,
            )

            if slot.phase == Phase.ROW:
                key = slot.key
                if isinstance(key, (FieldKey, AttachedKey)):
                    col_expr = plain_expr_by_sid[sid]
                    select_columns.append(col_expr.copy().as_(full_alias, quoted=True))
                    group_by_keys.setdefault(sid, col_expr)
                    _record_alias(sid, full_alias)
                elif isinstance(key, TimeTruncKey) and not is_slot_composite(key):
                    # A carried coarser bucket re-buckets the member bucket it nests over, so a spine cell carries it.
                    member = next((group_by_keys[g] for g in group_by_keys if sid in carried_ids and _nests_over(
                        slots_by_id[g].key, key)), None)
                    col_expr = member or plain_expr_by_sid.get(sid) or derived_expr_by_sid.get(sid) or self._raw_time_col_expr_for_planned(
                        time_field=key.source,
                        source_dataset=source_dataset,
                        source_relation=source_relation,
                        bundle=bundle,
                        scope=host_scope,
                    )
                    trunc_expr = self._build_date_trunc(col_expr=col_expr.copy(), key=key)
                    select_columns.append(trunc_expr.copy().as_(full_alias, quoted=True))
                    group_by_keys.setdefault(sid, trunc_expr)
                    _record_alias(sid, full_alias)
                elif isinstance(key, FieldSqlKey):
                    col_expr = derived_expr_by_sid.get(sid)
                    if col_expr is None:
                        col_expr = self._dim_field_expr_from_planned(
                            source_dataset=source_dataset,
                            source_relation=source_relation,
                            leaf=key.field_name,
                            bundle=bundle,
                        )
                    select_columns.append(col_expr.copy().as_(full_alias, quoted=True))
                    group_by_keys.setdefault(sid, col_expr)
                    _record_alias(sid, full_alias)
                elif is_slot_composite(key) and (slot.is_dimension or sid in carried_ids):
                    # Grouped as displayed: MySQL refuses a SELECT CAST(e) grouped by e.
                    dim_expr = self._typed_dimension(computed_dim_expr_by_sid[sid], slot=slot)
                    select_columns.append(self._grouped_display(dim_expr, key=key).as_(full_alias, quoted=True))
                    group_by_keys.setdefault(sid, self._grain_key(dim_expr, key=key))
                    display_by_sid[sid] = dim_expr
                    _record_alias(sid, full_alias)
                elif isinstance(key, LiteralKey) and slot.is_dimension:
                    # A constant needs no GROUP BY entry (a constant one is refused or read as a position).
                    shown = _wrap_cast_for_type(
                        dialect=self._dialect, expr=_literal(key.value, dialect=self._dialect),
                        dt=slot_cast_type(slot, dialect=self._dialect),
                    )
                    select_columns.append(shown.as_(full_alias, quoted=True))
                    _record_alias(sid, full_alias)
                elif is_slot_composite(key) or (
                    isinstance(key, LiteralKey) and not slot.is_dimension
                ):
                    _defer_composite(sid, slot, full_alias)
                else:
                    raise NotImplementedError(
                        f"row-phase key type "
                        f"{type(key).__name__} not supported in the "
                        f"local-only / time-dim slice."
                    )

            elif slot.phase == Phase.AGGREGATE:
                key = slot.key
                if not isinstance(key, AggregateKey):
                    has_aggregation = has_aggregation or contains_aggregate(key)
                    _defer_composite(sid, slot, full_alias)
                    continue
                agg_path = source_anchor_path(key.source)
                if agg_path:
                    if skip_cross_dataset_aggs:
                        continue
                    if not _is_host_grain(key):
                        raise NotImplementedError(
                            f"cross-dataset aggregate (source.path={agg_path!r}) "
                            f"reached the local base SELECT path; the regroup "
                            f"desugar should have isolated it into a producer "
                            f"CTE."
                        )
                synth = self._build_agg_render_spec_from_planned(
                    slot=slot,
                    key=key,
                    source_dataset=source_dataset,
                    source_relation=source_relation,
                    full_alias=full_alias,
                    bundle=bundle,
                    resolved_agg_kwargs=resolved_agg_kwargs.get(key),
                    scope=host_scope,
                )
                agg_expr, is_agg = self._build_agg(synth)
                if is_agg:
                    agg_expr = _wrap_cast_for_type(dialect=self._dialect, expr=agg_expr, dt=slot_cast_type(slot, dialect=self._dialect))
                    has_aggregation = True
                select_columns.append(agg_expr.copy().as_(full_alias, quoted=True))
                _record_alias(sid, full_alias)
            else:
                raise MaterialisationStageError(
                    f"value {sid!r} (phase {slot.phase!r}) reached the base "
                    f"SELECT; a BASE-staged value is ROW or AGGREGATE by "
                    f"construction.",
                )

        carried_aliases = {a for sid in planned_query.carried for a in aliases_by_slot_id.get(sid, ())}
        for sid in planned_query.carried:
            if sid in group_by_keys:
                mark_carried(group_by_keys[sid])
        for col in select_columns:
            if col.alias in carried_aliases:
                mark_carried(col)
        dimension_values = {slots_by_id[sid].key: display_by_sid.get(sid, gb) for sid, gb in group_by_keys.items()}
        # No dimension and no aggregate: every metric is the single grand-total cell.
        grand_total = not group_by_keys and not has_aggregation and bool(deferred_composites)
        for idx, slot, full_alias in deferred_composites:
            composite = render_value_key(
                key=slot.key,
                ctx=RenderContext(
                    dialect=self._dialect,
                    field_type=host_scope.field_type,
                    dimension_values=dimension_values,
                    composites=CompositeFacilities(
                        agg_builder=self._composite_agg_builder(
                            slot=slot,
                            source_dataset=source_dataset,
                            source_relation=source_relation,
                            bundle=bundle,
                            resolved_agg_kwargs=resolved_agg_kwargs,
                            scope=host_scope,
                        ),
                    ),
                ),
            )
            if contains_aggregate(slot.key):
                composite = _wrap_cast_for_type(dialect=self._dialect, expr=composite, dt=slot_cast_type(slot, dialect=self._dialect))
            elif grand_total:
                composite = _grand_total_value(composite)
            select_columns[idx] = composite.as_(full_alias, quoted=True)
        has_aggregation = has_aggregation or grand_total

        base_select = exp.Select()
        for col in select_columns:
            base_select = base_select.select(col)
        base_select = base_select.from_(from_clause)
        base_select = _apply_joins(select=base_select, joins=base_joins)
        # Attach each regroup producer on its partition grain (null-safe LEFT, or CROSS for a grand total);
        # cardinality-preserving.
        for cte_name, condition in regroup_attach_conditions:
            if condition is None:
                base_select = base_select.join(
                    _cte_table(cte_name), join_type="CROSS",
                )
            else:
                base_select = base_select.join(
                    _cte_table(cte_name), on=condition, join_type="LEFT",
                )
        # A regroup value carrying a dotted producer alias (`_cm_x.`a.b``) round-trips
        # through `_resolve_sql` and BigQuery/T-SQL re-parse it as `_cm_x.a.b`; repair
        # it here, where the base select's FROM/JOIN sources are complete.
        unmangle_dotted_table_refs(base_select)
        return (
            base_select, aliases_by_slot_id, has_aggregation, group_by_keys,
            dimension_values,
        )

    @staticmethod
    def _explicit_time_arg_of(key):
        """The explicit positional ranking-time arg of a ``first`` / ``last``"""

        if key.agg not in ("first", "last"):
            return None
        for a in key.args:
            return a if isinstance(a, (FieldKey, FieldSqlKey)) else None
        return None

    def _composite_agg_builder(
        self, *, slot, source_dataset, source_relation: str, bundle,
        resolved_agg_kwargs, scope: ScopeFrame,
    ):
        """The AGGREGATE-phase composite seam: render one"""

        def build(agg_key) -> Expression:
            if source_anchor_path(agg_key.source):
                # Internal invariant: cross-dataset operands desugar to regroup
                # placeholders before phase classification, so none reaches
                # this seam.
                raise RuntimeError(
                    f"cross-dataset aggregate operand {agg_key!r} reached the "
                    f"AGGREGATE-phase composite seam; the regroup desugar "
                    f"should have replaced it with a placeholder."
                )
            synth = self._build_agg_render_spec_from_planned(
                slot=slot, key=agg_key, source_dataset=source_dataset,
                source_relation=source_relation, full_alias="__op__",
                bundle=bundle,
                resolved_agg_kwargs=(resolved_agg_kwargs or {}).get(agg_key),
                scope=scope,
            )
            agg_expr, _is_agg = self._build_agg(synth)
            return agg_expr

        return build

    def _render_window_metric_cte_from_planned(  # NOSONAR(S3776) — one cohesive host-rooted range-join CTE build: ``_src`` projection (dims / other-time-dims / raw-window-time / value) with Law-1 relationship-path discovery, WHERE inheritance minus date_range, and the ``_base LEFT JOIN _src`` interval range join. Splitting scatters the shared scope / grain-alias / join-eq state.
        self,
        *,
        plan,
        agg_slot: ValueSlot,
        source_dataset,
        source_relation: str,
        bundle,
        planned_query,
        slots_by_id: Dict[str, Any],
        aliases_by_slot_id: Dict[str, List[str]],
        full_agg_alias: str,
        base_relation: Optional[Expression] = None,
        regroup_env: Optional[Dict[Any, Expression]] = None,
        regroup_join_specs: Optional[List[Tuple[str, List[Tuple[Any, str, Optional[DataType]]]]]] = None,
        association: Optional[EntityDedup] = None,
    ) -> Tuple[exp.Select, List[str]]:
        """Render one duration-windowed-metric CTE; associating, each frame counts an entity once."""

        key = agg_slot.key
        assert isinstance(key, AggregateKey)

        allocator = self._gen_allocator or self._new_allocator()
        src_scope = self._scope_frame(
            dataset=source_dataset, relation=source_relation,
            bundle=bundle, allocator=allocator,
            attached_fields=regroup_env,
        )

        def _base_col(alias: str) -> exp.Column:
            return exp.Column(
                this=exp.to_identifier(alias, quoted=True),
                table=exp.to_identifier("_base"),
            )

        def _src_col(name: str) -> exp.Column:
            return exp.Column(
                this=exp.to_identifier(name), table=exp.to_identifier("_src"),
            )

        def _alias_of(sid: str) -> str:
            al = aliases_by_slot_id.get(sid) or []
            return al[0] if al else sid

        src_cols: List[Expr] = []
        grain_pairs: List[GrainPair] = []
        grain_aliases: List[str] = []
        grain_keys: Dict[str, Any] = {}

        for idx, sid in enumerate(plan.dimension_slot_ids):
            dslot = slots_by_id.get(sid)
            assert dslot is not None
            base_alias = _alias_of(sid)
            expr = render_value_key(
                key=dslot.key,
                ctx=RenderContext(scope=src_scope, dialect=self._dialect),
            )
            src_cols.append(expr.as_(f"_w_dim_{idx}"))
            grain_pairs.extend(self._keyed_pairs([(_src_col(f"_w_dim_{idx}"), _base_col(base_alias), dslot.key)]))
            grain_aliases.append(base_alias)
            grain_keys[base_alias] = dslot.key

        # Non-window time dimensions are equality-joined so the trailing window doesn't fan out across their values.
        for idx, sid in enumerate(plan.other_time_dimension_slot_ids):
            tslot = slots_by_id.get(sid)
            assert tslot is not None
            base_alias = _alias_of(sid)
            raw = self._bucket_source_expr(
                source=tslot.key.source, scope=src_scope, source_dataset=source_dataset,
                source_relation=source_relation, bundle=bundle,
            )
            trunc = self._build_date_trunc(col_expr=raw, key=tslot.key)
            src_cols.append(trunc.as_(f"_w_td_{idx}"))
            grain_pairs.extend(self._keyed_pairs([(_src_col(f"_w_td_{idx}"), _base_col(base_alias), tslot.key)]))
            grain_aliases.append(base_alias)

        wtd_slot = slots_by_id.get(plan.window_time_dimension_slot_id)
        assert wtd_slot is not None
        wtd_alias = _alias_of(plan.window_time_dimension_slot_id)
        # Over an operand's cells a row's time is its cell's bucket start, else the bucketed field's raw value.
        bucket_key = wtd_slot.key if plan.cell_time is None else plan.cell_time.bucket
        raw_time = self._bucket_source_expr(
            source=wtd_slot.key.source, scope=src_scope, source_dataset=source_dataset,
            source_relation=source_relation, bundle=bundle,
        ) if plan.cell_time is None else render_value_key(
            key=plan.cell_time.time, ctx=RenderContext(scope=src_scope, dialect=self._dialect),
        )
        src_cols.append(raw_time.copy().as_("_w_time"))
        grain_aliases.append(wtd_alias)

        # A DatasetField.filter on the source is baked into its FieldSqlKey (CASE WHEN),
        # so a first/last picked value is masked while ranking spans all rows:
        # the latest row's value may be NULL if it fails the filter.
        # ``count(*)`` projects a literal so the outer COUNT(_w_value) counts interval
        # rows (0, not 1, on an empty interval) — the star never enters resolve.
        # The custom-aggregation definition lives on the source's owning dataset,
        # which a parameter may widen the home above (D4) — resolve it there.
        definition = self._resolve_aggregation_def(
            key=key,
            source_dataset=(
                self._walk_relationship_path_dataset(
                    source_dataset=source_dataset,
                    path=source_anchor_path(key.source), bundle=bundle,
                ) or source_dataset
            ),
            src_leaf="_w_value",
        )
        expression = rendered_expression(agg=key.agg, definition=definition)
        if isinstance(key.source, StarKey):
            # ``*`` is only legal with count (as in the plain path); any other
            # aggregation over the star would silently become ``<agg>(1)``.
            if key.agg != "count":
                raise ValueError(
                    f"Aggregation {key.agg!r} not allowed with metric "
                    f"'*' — use 'count(<dataset>.*)' for COUNT(*)."
                )
            # ``count(*)`` takes no inputs but its own ``window=`` (plain-path guard);
            # a stray arg/kwarg would otherwise be projected and silently ignored.
            extra_kwargs = [(k, v) for k, v in key.kwargs if k != "window"]
            if key.args or (extra_kwargs and not expression):
                raise ValueError(
                    f"'count(*)' takes no args or kwargs other than window; got "
                    f"args={key.args!r}, kwargs={extra_kwargs!r}."
                )
            src_cols.append(exp.Literal.number("1").as_("_w_value"))
        else:
            # Sources are row-level here; a row-level window is a windowed column by now.
            assert not isinstance(key.source, (AggregateKey, TransformKey, TimePointCmpKey, WindowKey))
            src_cols.append(src_scope.resolve(key.source).as_("_w_value"))

        # Reference-bearing parameters read per interval row (D4): each _w_p<i> is
        # rendered through the _src scope so its relationship paths register for discovery.
        picked_kwarg_exprs: Dict[str, ResolvedAggKwarg] = {}
        for _i, _pp in enumerate(plan.picked_params):
            _p_alias = f"_w_p{_i}"
            _picked = render_value_key(
                key=_pp.key, ctx=RenderContext(scope=src_scope, dialect=self._dialect),
            )
            src_cols.append(_picked.as_(_p_alias))
            picked_kwarg_exprs[_pp.name] = ResolvedAggKwarg(
                value=_src_col(_p_alias),
                input_type=aggregation_source_type(_pp.key, field_type=src_scope.field_type),
            )

        # A windowed first/last ranks the interval rows by this key, projected as
        # _w_rank (uncast, like the plain ranked path).
        if plan.ranking_time_key is not None:
            src_cols.append(self._ranked_scope_expr(
                key=plan.ranking_time_key, root_dataset=source_dataset,
                root_relation=source_relation, bundle=bundle, scope=src_scope,
                cast_derived=False,
            ).as_("_w_rank"))
        n_entity_keys = 0 if association is None else len(association.entity_keys)
        for i, ekey in enumerate(association.entity_keys if association is not None else []):
            src_cols.append(render_value_key(
                key=ekey, ctx=RenderContext(scope=src_scope, dialect=self._dialect),
            ).as_(f"_w_ek{i}"))
        # A carried FILTER restricts the interval rows (an operand's cells) every input is read from.
        carried = None if key.filter is None else render_value_key(
            key=key.filter, ctx=RenderContext(scope=src_scope, dialect=self._dialect),
        )

        driving = _driving_relation(planned_query, regroup_join_specs=regroup_join_specs)
        if driving is not None:
            # A re-aggregation reads its operand's cells as its own rows (semantics Axiom 2.4).
            src_select = exp.Select().select(*src_cols).from_(_cte_table(driving))
        else:
            src_select = self._window_src_rows(
                src_cols=src_cols, plan=plan, planned_query=planned_query, scope=src_scope,
                source_dataset=source_dataset, source_relation=source_relation, bundle=bundle,
                regroup_join_specs=regroup_join_specs, regroup_env=regroup_env,
            )
        if carried is not None:
            src_select = src_select.where(carried)
        src_subq = exp.Subquery(
            this=src_select, alias=exp.TableAlias(this=exp.to_identifier("_src")),
        )

        # Trailing-window range: _src._w_time in [bucket_end - window, bucket_end), bucket_end being the host bucket's
        # exclusive upper edge.
        # Calendar parts apply one by one in written order, clamping like date_add.
        assert wtd_slot is not None
        time_type = bucket_operand(bucket_key, field_type=src_scope.field_type)
        operand = granularity_bucket_type(time_type, bucket_key.granularity)
        if plan.cell_time is not None:
            time_type = operand
        unit, step, _ = granularity_parts(plan.window_granularity)
        bucket_end = self._date_offset(_base_col(wtd_alias), count=step, unit=unit, operand=operand)
        lower_bound, operand = bucket_end, date_add_type(operand, unit)
        end_type = operand
        for amount, letter in plan.window_parts:
            unit = WINDOW_UNIT_GRANULARITY[letter]
            lower_bound = self._date_offset(lower_bound, count=-amount, unit=unit, operand=operand)
            operand = date_add_type(operand, unit)
        # The frame bounds are dialect-built timestamps; the source time operand is
        # normalised to the same type by the dialect (identity except SQLite, whose
        # bare-date affinity would leak the exclusive bucket_end row — sql P2).
        src_w_time = self._dialect.frame_time_operand(_src_col("_w_time"))
        # An empty grain yields None here, but the range predicates still correlate the sides, so this stays a LEFT
        # JOIN, not a CROSS JOIN.
        grain_condition = build_grain_joinback_condition(
            pairs=grain_pairs, dialect=self._dialect,
        )
        on_range = exp.and_(
            *([grain_condition] if grain_condition is not None else []),
            exp.GTE(**self._temporal_operands(src_w_time, time_type, lower_bound, operand)),
            exp.LT(**self._temporal_operands(src_w_time.copy(), time_type, bucket_end.copy(), end_type)),
        )

        base_from = (
            base_relation if base_relation is not None
            else exp.Table(this=exp.to_identifier("_base"))
        )
        value_type = aggregation_source_type(key.source, field_type=src_scope.field_type)
        # Association's level 1: one framed row per (bucket, cell, entity); the reducer runs over those.
        entity_rows: Optional[exp.Subquery] = None
        if association is not None:
            picked: List[Tuple[str, Optional[DataType]]] = [
                ("_w_value", value_type),
                *((f"_w_p{i}", picked_kwarg_exprs[pp.name].input_type) for i, pp in enumerate(plan.picked_params)),
            ]
            if plan.ranking_time_key is not None:
                picked.append(("_w_rank", None))
            picked.append(("_w_time", time_type))
            entity_rows = self._window_entity_rows(
                framed=exp.Select().from_(base_from).join(src_subq, on=on_range, join_type="LEFT"),
                grain_aliases=grain_aliases, grain_keys=grain_keys,
                n_entity_keys=n_entity_keys, picked=picked,
            )

        def _framed(select: exp.Select) -> exp.Select:
            if entity_rows is None:
                return select.from_(base_from).join(src_subq, on=on_range, join_type="LEFT")
            return select.from_(entity_rows.copy())

        def grain_col(alias: str) -> exp.Column:
            return _base_col(alias) if entity_rows is None else relation_column(alias, relation="_src")

        # first/last: rank the range-joined interval rows and pick rank 1 per bucket
        # through the one ranked shape — the LEFT JOIN's NULL row of an empty
        # interval ranks 1 and yields NULL, matching sum (D3).
        if plan.ranking_time_key is not None:
            rank_inner = exp.Select()
            for ga in grain_aliases:
                rank_inner = rank_inner.select(
                    grain_col(ga).as_(exp.to_identifier(ga, quoted=True)))
            rank_inner = rank_inner.select(_src_col("_w_value").as_("_w_value"))
            rank_inner = rank_inner.select(build_rank_key(_src_col("_w_rank")))
            rank_inner = rank_inner.select(build_rank_field(
                partition_by=[grain_col(ga) for ga in grain_aliases],
                ranking_time=ranked_ordered(
                    ranking_time=_src_col("_w_rank"), agg=plan.agg,
                    native_nulls_first=self._dialect.native_nulls_first(
                        descending=plan.agg == "last",
                    ),
                ),
            ))
            rank_inner = _framed(rank_inner)
            pick = _wrap_cast_for_type(
                dialect=self._dialect, expr=build_ranked_pick(
                    value_ref=exp.Column(
                        this=exp.to_identifier("_w_value"),
                        table=exp.to_identifier(RANKED_SOURCE_ALIAS),
                    ),
                    input_type=value_type,
                    dialect=self._dialect,
                ),
                dt=_ranked_value_cast_type(slot_cast_type(agg_slot, dialect=self._dialect)),
            )
            grain_proj = [
                RankedGrainProjection(
                    output_alias=ga,
                    inner_ref=exp.Column(
                        this=exp.to_identifier(ga, quoted=True),
                        table=exp.to_identifier(RANKED_SOURCE_ALIAS),
                    ),
                )
                for ga in grain_aliases
            ]
            outer, _ = build_ranked_cte_select(
                inner=rank_inner, grain=grain_proj, pick=pick,
                agg_alias=full_agg_alias,
            )
            return outer, grain_aliases

        # Every other aggregation renders through the one aggregate builder over
        # the _src value column (sql P5) — no per-name branch (engine P6). ``count``
        # names _w_value (COUNT(*) would count an empty interval's unmatched grain
        # row as 1); picked parameters read _src._w_p<i> (D2, D4).
        level2_spec = AggRenderSpec(
            name="_w_value",
            sql="_w_value" if plan.agg == "count" else None,
            aggregation=plan.agg,
            alias=full_agg_alias,
            dataset_name="_src",
            type=agg_slot.type,
            expression=expression,
            agg_kwargs=self._agg_param_exprs(
                key=key, expression=expression, resolved=picked_kwarg_exprs, scope=src_scope,
            ),
            input_type=value_type,
            # An ARRAY_AGG (its window= form takes no DISTINCT or ORDER BY) reads only the interval's rows: an empty
            # interval's unmatched row is no NULL element.
            **({"argument": key_display(key.source),
                "mask": exp.Not(this=exp.Is(this=_src_col("_w_time"), expression=exp.Null()))}
               if filters_rows(key) else {}),
        )
        agg_expr, _ = self._build_agg(level2_spec)
        if definition is not None and definition.expression is not None:
            # A defined aggregation's empty value is NULL (semantics Axiom 4), whatever its expression yields.
            agg_expr = exp.Case(ifs=[exp.If(
                this=exp.EQ(this=exp.Count(this=_src_col("_w_time")), expression=exp.Literal.number(0)),
                true=exp.Null(),
            )], default=agg_expr)
        agg_expr = _wrap_cast_for_type(
            dialect=self._dialect, expr=agg_expr, dt=slot_cast_type(agg_slot, dialect=self._dialect),
        )

        outer = exp.Select()
        for ga in grain_aliases:
            shown = self._grouped_display(grain_col(ga), key=grain_keys.get(ga))
            outer = outer.select(shown.as_(exp.to_identifier(ga, quoted=True)) if isinstance(shown, exp.AnyValue)
                                 else shown)
        outer = outer.select(agg_expr.as_(exp.to_identifier(full_agg_alias, quoted=True)))
        outer = _framed(outer)
        for ga in grain_aliases:
            outer = outer.group_by(self._grain_key(grain_col(ga), key=grain_keys.get(ga)))

        # Return AST: rendering here and re-parsing later would re-introduce the dotted-alias corruption on BigQuery.
        return outer, grain_aliases

    def _window_src_rows(
        self, *, src_cols: List[Expr], plan: _WindowedEmission, planned_query, scope: ScopeFrame,
        source_dataset, source_relation: str, bundle, regroup_join_specs, regroup_env=None,
    ) -> exp.Select:
        """A windowed producer's interval rows over its source dataset: its row attaches joined, its row filters minus
        their frame bounds applied."""
        skip_for_src = {fp.id for fp in _lower_positions(planned_query).filters} - set(plan.where_filter_ids)
        self._resolve_where_filter_relationships_via_scope(
            planned_query=planned_query, scope=scope, skip_filter_ids=skip_for_src,
        )
        src_where, _src_having = self._build_where_having_from_planned(
            planned_query=planned_query, source_relation=source_relation,
            source_dataset=source_dataset, bundle=bundle,
            skip_filter_ids=skip_for_src, regroup_env=regroup_env,
        )
        regroup_attach_conditions = self._resolve_regroup_attach_conditions(
            regroup_join_specs=regroup_join_specs, scope=scope,
        )
        from_expr, src_joins = self._build_from_and_joins(
            source_dataset=source_dataset, source_relation=source_relation,
            joined_paths=scope.relationship_paths.as_list(), bundle=bundle,
        )
        src_select = exp.Select().select(*src_cols).from_(from_expr)
        src_select = _apply_joins(select=src_select, joins=src_joins)
        for _cte_name, _condition in regroup_attach_conditions:
            if _condition is None:
                src_select = src_select.join(_cte_table(_cte_name), join_type="CROSS")
            else:
                src_select = src_select.join(_cte_table(_cte_name), on=_condition, join_type="LEFT")
        if src_where is not None:
            src_select = src_select.where(src_where)
        src_select = self._semi_join_restricted(
            src_select, planned_query=planned_query, source_dataset=source_dataset,
            source_relation=source_relation, bundle=bundle,
        )
        return src_select

    def _window_entity_rows(
        self, *, framed: exp.Select, grain_aliases: Sequence[str], grain_keys: Mapping[str, Any],
        n_entity_keys: int, picked: Sequence[Tuple[str, Optional[DataType]]],
    ) -> exp.Subquery:
        """The range-joined rows as ``_src``, one per (bucket, cell, entity), each ``picked`` column read once; an
        empty frame's NULL row stays one entity-less row."""
        def base(alias: str) -> exp.Column:
            return relation_column(alias, relation="_base")

        def src(name: str) -> exp.Column:
            return exp.Column(this=exp.to_identifier(name), table=exp.to_identifier("_src"))

        select = framed
        for ga in grain_aliases:
            shown = self._grouped_display(base(ga), key=grain_keys.get(ga))
            select = select.select(shown.as_(exp.to_identifier(ga, quoted=True)))
        for name, input_type in picked:
            select = select.select(self._pick_once(src(name), input_type=input_type).as_(exp.to_identifier(name)))
        for ga in grain_aliases:
            select = select.group_by(self._grain_key(base(ga), key=grain_keys.get(ga)))
        for i in range(n_entity_keys):
            select = select.group_by(src(f"_w_ek{i}"))
        return exp.Subquery(this=select, alias=exp.TableAlias(this=exp.to_identifier("_src")))

    def _ranked_scope_expr(
        self,
        *,
        key,
        root_dataset,
        root_relation: str,
        bundle,
        scope: ScopeFrame,
        cast_derived: bool = True,
    ) -> Expression:
        """One value expression anchored in a ranked CTE's own scope."""
        if isinstance(key, TimeTruncKey):
            if isinstance(key.source, (FieldKey, FieldSqlKey)):
                raw = self._raw_time_col_expr_for_planned(
                    time_field=key.source, source_dataset=root_dataset,
                    source_relation=root_relation, bundle=bundle, scope=scope,
                )
                self._register_ranked_paths(
                    raw, field_path(key.source), root_dataset=root_dataset, root_relation=root_relation,
                    bundle=bundle, scope=scope,
                )
            else:
                raw = self._ranked_scope_expr(
                    key=key.source, root_dataset=root_dataset, root_relation=root_relation,
                    bundle=bundle, scope=scope, cast_derived=False,
                )
            return self._build_date_trunc(col_expr=raw, key=key)
        if isinstance(key, (FieldKey, AttachedKey)):
            return scope.resolve(key)
        if isinstance(key, FieldSqlKey):
            return self._ranked_derived_field_expr(
                key=key, root_dataset=root_dataset, root_relation=root_relation, bundle=bundle, scope=scope,
                cast_derived=cast_derived,
            )
        if is_slot_composite(key) or isinstance(key, LiteralKey):
            return render_value_key(key=key, ctx=RenderContext(scope=scope, dialect=self._dialect))
        raise RuntimeError(
            f"Ranked CTE anchors a {type(key).__name__}; its grain and ranking key are row values by planning.",
        )

    def _ranked_derived_field_expr(
        self, *, key: FieldSqlKey, root_dataset, root_relation: str, bundle, scope: ScopeFrame, cast_derived: bool,
    ) -> Expression:
        expr = self._derived_field_expr(
            key=key, source_dataset=root_dataset,
            source_relation=root_relation, bundle=bundle,
        )
        if expr is None:
            raise ValueError(
                f"Derived field {key.field_name!r} on dataset "
                f"{key.path[-1] if key.path else root_dataset.name!r} is not "
                f"in the resolved source bundle.",
            )
        self._register_ranked_paths(
            expr, key.path, root_dataset=root_dataset, root_relation=root_relation, bundle=bundle, scope=scope,
        )
        return expr if cast_derived else _strip_declared_cast(expr)

    def _register_ranked_paths(
        self, expr: Expression, path: KeyPath, *, root_dataset, root_relation: str, bundle, scope: ScopeFrame,
    ) -> None:
        """Record the relationship paths ``expr`` reads (``path`` included) in the ranked CTE's scope."""
        if path:
            scope.relationship_paths.add(path)
        for p in self._joined_paths_in_sql(
            sql_expr=expr, source_relation=root_relation,
            source_dataset=root_dataset, bundle=bundle,
        ):
            scope.relationship_paths.add(p)

    def _ranked_value_expr(
        self, *, key, root_dataset: SlayerDataset, root_relation: str, bundle, scope: ScopeFrame,
    ) -> Expression:
        """The value a ranked aggregate picks, anchored in its own scope."""

        source = key.source
        if isinstance(source, StarKey):
            raise ValueError(
                f"Aggregation {key.agg!r} not allowed with metric "
                f"'*' — use 'count(<dataset>.*)' for COUNT(*)."
            )
        if not isinstance(source, (FieldKey, FieldSqlKey)):
            # An expression (a mixed one's attached values row-attached in ``scope``).
            return render_value_key(key=source, ctx=RenderContext(scope=scope, dialect=self._dialect))
        leaf = (
            source.leaf if isinstance(source, FieldKey) else source.field_name
        )
        col = next((c for c in root_dataset.fields if c.name == leaf), None)
        if col is None:
            raise ValueError(
                f"Aggregate source field {leaf!r} not found on dataset "
                f"{root_dataset.name!r}",
            )
        if isinstance(source, FieldSqlKey):
            # The value (and any DatasetField.filter CASE) with its type CAST baked in.
            expr = self._expand_derived_field_ast(
                source_dataset=root_dataset, source_relation=root_relation,
                field_name=col.name, bundle=bundle,
            )
        else:
            expr = self._read(self._resolve_sql(
                sql=col.definition_sql, name=col.name,
                dataset_name=root_relation, type=col.datatype, field=col,
            ), field=col, dataset=root_dataset, bundle=bundle)
        for p in self._joined_paths_in_sql(
            sql_expr=expr, source_relation=root_relation,
            source_dataset=root_dataset, bundle=bundle,
        ):
            scope.relationship_paths.add(p)
        return expr

    def _render_ranked_cte_from_planned(  # NOSONAR(S3776) — single linear ranked-CTE assembly (src → ROW_NUMBER → collapse); the branches are sequential dialect/shape guards, not nested logic
        self,
        *,
        plan: "_RankedEmission",
        agg_slot,
        bundle,
        planned_query,
        slots_by_id: Dict[str, Any],
        host_source_dataset,
        host_source_relation: str,
        full_agg_alias: str,
        regroup_env: Optional[Dict[Any, Expression]] = None,
        regroup_join_specs: Optional[List[Tuple[str, List[Tuple[Any, str, Optional[DataType]]]]]] = None,
        association: Optional[EntityDedup] = None,
    ) -> Tuple[exp.Select, List[str]]:
        """Render one ranked (``first`` / ``last``) CTE; associating, it ranks the deduplicated entity rows."""

        key = agg_slot.key
        if not isinstance(key, AggregateKey):
            raise RuntimeError(
                f"Ranked emission {plan.aggregate_slot_id!r} references a "
                f"non-aggregate slot.",
            )

        root_dataset = host_source_dataset
        root_relation = host_source_relation

        allocator = self._gen_allocator or self._new_allocator()
        self._reserve_dataset_field_names(allocator, root_dataset)

        def _frame(*, attached=None) -> ScopeFrame:
            return self._scope_frame(
                dataset=root_dataset, relation=root_relation,
                bundle=bundle, allocator=allocator, attached_fields=attached,
            )

        ranked_scope = _frame(attached=regroup_env)
        cte_scope = _frame()

        local_key = key

        grain: List[RankedGrainProjection] = []
        partition_by: List[Expression] = []
        for member in plan.grain:
            host_slot = slots_by_id.get(member.host_slot_id)
            if host_slot is None:
                raise RuntimeError(
                    f"Ranked emission grain references host slot "
                    f"{member.host_slot_id!r}, which this plan does not carry.",
                )
            if is_slot_composite(member.ranked_key) or isinstance(
                member.ranked_key, (*TRANSFORM_KINDS, AttachedKey),
            ):
                expr = render_value_key(
                    key=member.ranked_key,
                    ctx=RenderContext(scope=ranked_scope, dialect=self._dialect),
                )
                if is_slot_composite(member.ranked_key) and host_slot.is_dimension:
                    # The join-back key equals the host's grain value.
                    expr = self._typed_dimension(expr, slot=host_slot)
            else:
                expr = self._ranked_scope_expr(
                    key=member.ranked_key, root_dataset=root_dataset,
                    root_relation=root_relation, bundle=bundle, scope=ranked_scope,
                )
            # PARTITION BY takes the raw expression (evaluated in the ranked scope where its joins bind); the outer
            # SELECT takes the materialised alias.
            partition_by.append(expr.copy())
            grain.append(RankedGrainProjection(
                output_alias=self._full_alias_for_slot(
                    slot=host_slot,
                    source_relation=host_source_relation,
                    alias_index={},
                ),
                inner_ref=ranked_scope.materialize_for(
                    expr, consumer=cte_scope,
                ),
            ))

        value_expr = self._ranked_value_expr(
            key=local_key, root_dataset=root_dataset,
            root_relation=root_relation, bundle=bundle, scope=ranked_scope,
        )
        # A FILTER ranks the passing rows first and picks only a passing row's value.
        passing_first: List[exp.Ordered] = []
        if local_key.filter is not None:
            value_expr = self._passing_value(local_key.filter, value=value_expr, scope=ranked_scope)
            passing_first.append(exp.Ordered(this=exp.Case(
                ifs=[exp.If(this=value_expr.args["ifs"][0].this.copy(), true=exp.Literal.number(0))],
                default=exp.Literal.number(1),
            )))
        value_ref = ranked_scope.materialize_for(value_expr, consumer=cte_scope)
        ranking_time = self._ranked_scope_expr(
            key=plan.ranking_time_key, root_dataset=root_dataset,
            root_relation=root_relation, bundle=bundle, scope=ranked_scope,
            cast_derived=False,
        )

        where_parts = self._ranked_cte_where(
            plan=plan, planned_query=planned_query,
            bundle=bundle, root_dataset=root_dataset, root_relation=root_relation,
            scope=ranked_scope,
        )

        regroup_attach_conditions = self._resolve_regroup_attach_conditions(
            regroup_join_specs=regroup_join_specs, scope=ranked_scope,
        )
        entity_exprs = [
            render_value_key(key=ek, ctx=RenderContext(scope=ranked_scope, dialect=self._dialect))
            for ek in (association.entity_keys if association is not None else [])
        ]
        entity_refs = [ranked_scope.materialize_for(e, consumer=cte_scope) for e in entity_exprs]

        from_expr, joins = self._build_from_and_joins(
            source_dataset=root_dataset, source_relation=root_relation,
            joined_paths=ranked_scope.relationship_paths.as_list(), bundle=bundle,
        )
        inner = exp.Select()
        # A named projection list, never <relation>.*: the projection boundary keeps the rank column's name private.
        ranked_scope.apply_materializations(inner)
        inner = inner.select(build_rank_key(ranking_time))
        if association is not None:
            if passing_first:
                inner = inner.select(passing_first[0].this.copy().as_(RANK_PASS_FIELD))
        else:
            inner = inner.select(build_rank_field(
                partition_by=partition_by,
                ranking_time=ranked_ordered(
                    ranking_time=ranking_time,
                    agg=plan.agg,
                    native_nulls_first=self._dialect.native_nulls_first(
                        descending=plan.agg == "last",
                    ),
                ),
                leading=passing_first,
            ))
        inner = inner.from_(from_expr)
        inner = _apply_joins(select=inner, joins=joins)
        for _cte_name, _condition in regroup_attach_conditions:
            if _condition is None:
                inner = inner.join(
                    _cte_table(_cte_name), join_type="CROSS",
                )
            else:
                inner = inner.join(
                    _cte_table(_cte_name), on=_condition, join_type="LEFT",
                )
        if where_parts:
            inner = inner.where(
                exp.and_(*where_parts) if len(where_parts) > 1 else where_parts[0],
            )
        inner = self._semi_join_restricted(
            inner, planned_query=planned_query, source_dataset=root_dataset, source_relation=root_relation,
            bundle=bundle,
        )
        value_type = aggregation_source_type(local_key.source, field_type=ranked_scope.field_type)
        if association is not None:
            for e in entity_exprs:
                inner = inner.where(exp.Not(this=exp.Is(this=e.copy(), expression=exp.Null())))
            inner, value_ref = self._ranked_entity_rows(
                inner=inner, plan=plan, grain=grain, entity_refs=entity_refs, value_ref=value_ref,
                value_type=value_type, passing=bool(passing_first),
            )

        # A first/last value is the raw picked column, so its temporal type needs no CAST (SQLite would give numeric
        # affinity, truncating a date to its year).
        pick = _wrap_cast_for_type(
            dialect=self._dialect, expr=build_ranked_pick(
                value_ref=value_ref, dialect=self._dialect, input_type=value_type,
            ),
            dt=_ranked_value_cast_type(slot_cast_type(agg_slot, dialect=self._dialect)),
        )
        return build_ranked_cte_select(
            inner=inner, grain=grain, pick=pick, agg_alias=full_agg_alias,
        )

    def _ranked_entity_rows(
        self, *, inner: exp.Select, plan, grain: Sequence[RankedGrainProjection], entity_refs: Sequence[Expression],
        value_ref: Expression, value_type: Optional[DataType], passing: bool,
    ) -> Tuple[exp.Select, Expression]:
        """Association's level 1 under ``first``/``last``: one row per (cell, entity) picking its value, ranking key
        and FILTER pass once, then ranked per cell; returns the ranked select and its value column."""
        ent = exp.to_identifier("_ranked_ent")
        members: Dict[str, Any] = {}
        for g, member in zip(grain, plan.grain):
            members.setdefault(g.inner_ref.name, member.ranked_key)
        cols = [self._grouped_display(exp.column(n), key=k).as_(n) for n, k in members.items()]
        cols.append(self._pick_once(value_ref.copy(), input_type=value_type).as_(RANK_VALUE_FIELD))
        cols.append(exp.Max(this=exp.column(RANK_KEY_FIELD)).as_(RANK_KEY_FIELD))
        if passing:
            cols.append(exp.Min(this=exp.column(RANK_PASS_FIELD)).as_(RANK_PASS_FIELD))
        deduped = exp.Select().select(*cols).from_(exp.Subquery(this=inner, alias=exp.TableAlias(this=ent)))
        for n, k in members.items():
            deduped = deduped.group_by(self._grain_key(exp.column(n), key=k))
        for ref in entity_refs:
            deduped = deduped.group_by(ref.copy())
        rank_key = exp.column(RANK_KEY_FIELD)
        ranked = exp.Select().select(
            *(exp.column(n) for n in members), exp.column(RANK_VALUE_FIELD), rank_key.copy(),
            build_rank_field(
                partition_by=[self._grain_key(exp.column(n), key=k) for n, k in members.items()],
                ranking_time=ranked_ordered(
                    ranking_time=rank_key, agg=plan.agg,
                    native_nulls_first=self._dialect.native_nulls_first(descending=plan.agg == "last"),
                ),
                leading=[exp.Ordered(this=exp.column(RANK_PASS_FIELD))] if passing else (),
            ),
        ).from_(exp.Subquery(this=deduped, alias=exp.TableAlias(this=ent.copy())))
        return ranked, exp.column(RANK_VALUE_FIELD)

    def _ranked_cte_where(
        self,
        *,
        plan,
        planned_query,
        bundle,
        root_dataset,
        root_relation: str,
        scope: ScopeFrame,
    ) -> List[Expression]:
        """Every predicate a ranked CTE applies to the rows it ranks.

        A ``DatasetField.filter`` on the ranked field is NOT a WHERE here — it masks the
        picked value (baked into the source's FieldSqlKey CASE), so ranking spans
        every row and the latest row's value may be NULL."""
        parts: List[Expression] = []
        skip_ids = {
            fp.id for fp in _lower_positions(planned_query).filters
        } - set(plan.where_filter_ids)
        self._resolve_where_filter_relationships_via_scope(
            planned_query=planned_query, scope=scope,
            skip_filter_ids=skip_ids,
        )
        routed, _having = self._build_where_having_from_planned(
            planned_query=planned_query,
            source_relation=root_relation,
            source_dataset=root_dataset,
            bundle=bundle,
            skip_filter_ids=skip_ids,
            regroup_env=scope.attached_fields,
        )
        if routed is not None:
            parts.append(routed)
        return parts

    def _render_kernel_producer_body(
        self, *, planned_query, bundle: ResolvedSourceBundle, kernel, window_rows: Optional[_WindowRows] = None,
    ) -> exp.Select:
        """The aggregate phase of a ranked / trailing-window kernel producer; a windowed one's cells are
        ``window_rows`` when given."""
        source_dataset = bundle.population
        source_relation = planned_query.source_relation
        slots_by_id = {
            s.id: s
            for s in (
                *slots_in_phase(planned_query.slots, phase=Phase.ROW),
                *slots_in_phase(planned_query.slots, phase=Phase.AGGREGATE),
            )
        }
        regroup_ctes, regroup_env, regroup_join_specs, _ = (
            self._prepare_regroup_attaches(planned_query=planned_query, bundle=bundle)
            if any(r.attach_phase == "row" for r in planned_query.regroup_attach_plans)
            else ([], {}, [], [])
        )

        if kernel.kind == "association":
            body = self._render_association_producer_body(
                planned_query=planned_query, bundle=bundle, kernel=kernel,
                source_dataset=source_dataset, source_relation=source_relation,
                slots_by_id=slots_by_id, regroup_env=regroup_env,
                regroup_join_specs=regroup_join_specs,
            )
        elif kernel.kind == "ranked":
            plan = _ranked_emission_from_kernel(
                planned_query=planned_query, kernel=kernel,
            )
            agg_slot = slots_by_id[plan.aggregate_slot_id]
            body, _grain_aliases = self._render_ranked_cte_from_planned(
                plan=plan,
                agg_slot=agg_slot,
                bundle=bundle,
                planned_query=planned_query,
                slots_by_id=slots_by_id,
                host_source_dataset=source_dataset,
                host_source_relation=source_relation,
                full_agg_alias=self._full_alias_for_slot(
                    slot=agg_slot, source_relation=source_relation, alias_index={},
                ),
                regroup_env=regroup_env, regroup_join_specs=regroup_join_specs,
                association=kernel.association,
            )
        else:
            plan = _windowed_emission_from_kernel(
                planned_query=planned_query, kernel=kernel,
            )
            agg_slot = slots_by_id[plan.aggregate_slot_id]
            aliases_by_slot_id = {
                s.id: [self._full_alias_for_slot(
                    slot=s, source_relation=source_relation, alias_index={},
                )]
                for s in slots_by_id.values()
            }
            if window_rows is not None:
                grain_base = self._window_rows_base(window_rows, plan=plan, aliases_by_slot_id=aliases_by_slot_id)
            elif kernel.endpoints is not None:
                grain_base = self._window_endpoints_base(
                    kernel=kernel, plan=plan, slots_by_id=slots_by_id,
                    aliases_by_slot_id=aliases_by_slot_id,
                )
            else:
                grain_base = self._build_windowed_grain_base(
                    planned_query=planned_query, plan=plan, slots_by_id=slots_by_id,
                    aliases_by_slot_id=aliases_by_slot_id, source_dataset=source_dataset,
                    source_relation=source_relation, bundle=bundle,
                    regroup_env=regroup_env, regroup_join_specs=regroup_join_specs,
                )
            base_subq = exp.Subquery(
                this=grain_base,
                alias=exp.TableAlias(this=exp.to_identifier("_base")),
            )
            body, _ = self._render_window_metric_cte_from_planned(
                plan=plan, agg_slot=agg_slot, source_dataset=source_dataset,
                source_relation=source_relation, bundle=bundle,
                planned_query=planned_query, slots_by_id=slots_by_id,
                aliases_by_slot_id=aliases_by_slot_id,
                full_agg_alias=self._full_alias_for_slot(
                    slot=agg_slot, source_relation=source_relation, alias_index={},
                ),
                base_relation=base_subq,
                regroup_env=regroup_env, regroup_join_specs=regroup_join_specs,
                association=kernel.association,
            )

        if regroup_ctes:
            body = self._assemble_with_chain(
                entries=regroup_ctes, final=body,
                external_names=self._external_cte_names(),
            )
        return body

    def _association_level_one_from_host(
        self, *, inner_cols: List[Expr], planned_query: PlannedQuery, scope: ScopeFrame, bundle, kernel,
        source_dataset, source_relation, entity_exprs: List[Expression], regroup_join_specs, regroup_env=None,
    ) -> exp.Select:
        """Level 1 of an association producer over its root's rows, every row attach joined on its grain."""
        self._resolve_where_filter_relationships_via_scope(
            planned_query=planned_query, scope=scope, skip_filter_ids=set(),
        )
        where, _having = self._build_where_having_from_planned(
            planned_query=planned_query, source_relation=source_relation,
            source_dataset=source_dataset, bundle=bundle, skip_filter_ids=set(), regroup_env=regroup_env,
        )
        regroup_attach_conditions = self._resolve_regroup_attach_conditions(
            regroup_join_specs=regroup_join_specs or [], scope=scope,
        )
        from_expr, joins = self._build_from_and_joins(
            source_dataset=source_dataset, source_relation=source_relation,
            joined_paths=scope.relationship_paths.as_list(), bundle=bundle,
        )
        inner = exp.Select().select(*inner_cols).from_(from_expr)
        inner = _apply_joins(select=inner, joins=joins)
        for _cte_name, _condition in regroup_attach_conditions:
            if _condition is None:
                inner = inner.join(_cte_table(_cte_name), join_type="CROSS")
            else:
                inner = inner.join(
                    _cte_table(_cte_name), on=_condition, join_type="LEFT",
                )
        if where is not None:
            inner = inner.where(where)
        # A host row with no associated entity (a NULL key from the LEFT JOIN) is
        # not a distinct entity — exclude it so ``count(*)`` never counts it. A
        # null-safe re-aggregation keeps a NULL grain cell as its own
        # cell instead.
        if not getattr(kernel, "null_safe", False):
            for eexpr in entity_exprs:
                inner = inner.where(
                    exp.Not(this=exp.Is(this=eexpr, expression=exp.Null())))
        inner = self._semi_join_restricted(
            inner, planned_query=planned_query, source_dataset=source_dataset,
            source_relation=source_relation, bundle=bundle,
        )
        return inner

    def _render_association_producer_body(  # NOSONAR(S3776) — one cohesive two-level association body: level-1 dedup SELECT (grain × entity key, picked value) wrapped as ``_base``, level-2 aggregate over the picked rows. The two arms share the grain-alias / scope state.
        self, *, planned_query: PlannedQuery, bundle, kernel, source_dataset, source_relation,
        slots_by_id, regroup_env=None, regroup_join_specs=None,
    ) -> exp.Select:
        """The distinct-entity association producer: level 1 groups by
        (grain × the root's entity key) picking each input once per entity; level
        2 aggregates over the picked rows per grain."""
        agg_slot = sole_aggregate_slot(planned_query)
        assert isinstance(agg_slot.key, AggregateKey)
        grain_slots = [
            slots_by_id[sid]
            for sid in planned_query.projection
            if sid != agg_slot.id
        ]
        alias_index: Dict[str, int] = {}
        grain_aliases = [
            self._full_alias_for_slot(
                slot=s, source_relation=source_relation, alias_index=alias_index,
            )
            for s in grain_slots
        ]
        agg_alias = self._full_alias_for_slot(
            slot=agg_slot, source_relation=source_relation, alias_index=alias_index,
        )
        allocator = self._gen_allocator or self._new_allocator()
        scope = self._scope_frame(
            dataset=source_dataset, relation=source_relation,
            bundle=bundle, allocator=allocator, attached_fields=regroup_env,
        )
        ctx = RenderContext(scope=scope, dialect=self._dialect)

        inner_cols: List[Expr] = []
        group: List[Expression] = []
        for slot, alias in zip(grain_slots, grain_aliases):
            expr = render_value_key(key=slot.key, ctx=ctx)
            inner_cols.append(self._grouped_display(expr, key=slot.key).as_(exp.to_identifier(alias, quoted=True)))
            group.append(self._grain_key(expr.copy(), key=slot.key))
        entity_exprs: List[Expression] = []
        for idx, ekey in enumerate(kernel.entity_keys):
            eexpr = render_value_key(key=ekey, ctx=ctx)
            ek_alias = f"_ek{idx}"
            inner_cols.append(eexpr.copy().as_(exp.to_identifier(ek_alias)))
            group.append(eexpr.copy())
            entity_exprs.append(eexpr.copy())

        # Level 1 picks each input once per entity (MAX is arbitrary-but-correct:
        # the input is root-determined, constant per entity); ``count(*)`` keeps no
        # value column — level 2 counts the entity rows.
        def pick(value: Expression, *, input_type: Optional[DataType]) -> Expression:
            return self._pick_once(value, input_type=input_type)

        is_star = isinstance(agg_slot.key.source, StarKey)
        null_safe = getattr(kernel, "null_safe", False)
        excludes_rows = filters_rows(agg_slot.key)
        if agg_slot.key.filter is not None and not null_safe and not excludes_rows:
            raise RuntimeError(
                f"{key_display(agg_slot.key)}: a key-carried FILTER reached an association producer; it renders "
                f"only on a local star count, a ranked pick or an operand's cells, and restricts a non-built-in's "
                f"producer rows.",
            )
        picked_alias = "_v"
        # Parameters the grain determines are picked once per cell as
        # _p<i> (below) and read by level 2 as _base._p<i>; the level-1 value pick
        # is the aggregate's own source, stripped of those parameters.
        picked_params = list(getattr(kernel, "picked_params", []) or [])
        picked_names = {pp.name for pp in picked_params}
        spec: Optional[AggRenderSpec] = None
        ranking_key = getattr(kernel, "ranking_key", None)
        value_type = aggregation_source_type(agg_slot.key.source, field_type=scope.field_type)
        # A FILTER over an operand's cells masks a built-in's picked inputs; it restricts the cells a ranked pick or
        # a non-built-in reads.
        cell_filter = agg_slot.key.filter
        masks = cell_filter is not None and agg_slot.key.builtin and ranking_key is None and not excludes_rows
        restriction = None if cell_filter is None or masks or excludes_rows else render_value_key(key=cell_filter,
                                                                                                  ctx=ctx)

        def masked(value: Expression) -> Expression:
            return self._passing_value(cell_filter, value=value, scope=scope) if masks else value

        if not is_star and null_safe:
            # Re-aggregation: the per-cell value is the carrier's
            # attached composite; render it through the scope (its placeholders
            # resolve to the carrier columns) and pick it once per cell.
            value_expr = masked(render_value_key(key=agg_slot.key.source, ctx=ctx))
            if ranking_key is None:
                expression = rendered_expression(agg=agg_slot.key.agg, definition=self._resolve_aggregation_def(
                    key=agg_slot.key, source_dataset=source_dataset, src_leaf=picked_alias,
                ))
                spec = AggRenderSpec(
                    name=picked_alias, sql=None, aggregation=agg_slot.key.agg,
                    alias=agg_alias, dataset_name="_base", type=agg_slot.type,
                    expression=expression,
                    agg_kwargs=self._agg_param_exprs(
                        key=agg_slot.key, expression=expression, scope=scope,
                        skip=frozenset(picked_names),
                    ),
                    input_type=value_type,
                )
            else:
                # A first / last over an aggregate: each cell's ranking key, picked once beside its value.
                inner_cols.append(exp.Alias(
                    this=pick(render_value_key(key=ranking_key, ctx=ctx),
                              input_type=aggregation_source_type(ranking_key, field_type=scope.field_type)),
                    alias=exp.to_identifier(RANK_KEY_FIELD),
                ))
            inner_cols.append(exp.Alias(
                this=pick(value_expr.copy(), input_type=value_type),
                alias=exp.to_identifier(picked_alias),
            ))
        elif not is_star:
            # Discovery runs over the FULL key so a parameter's relationship path (e.g.
            # weight=customers.regions.pop) is registered in the scope; the source
            # spec is built from the parameter-stripped key so a parameter path
            # that extends the source path is not rejected.
            resolved = self._resolve_agg_inputs_via_scope(
                base_render_order=[agg_slot.id], slots_by_id={agg_slot.id: agg_slot},
                scope=scope,
            )
            source_key = agg_slot.key.model_copy(update={
                "kwargs": tuple((k, v) for k, v in agg_slot.key.kwargs
                                if k not in picked_names),
            })
            spec = self._build_agg_render_spec_from_planned(
                slot=agg_slot, key=source_key, source_dataset=source_dataset,
                source_relation=source_relation, full_alias=picked_alias,
                bundle=bundle,
                resolved_agg_kwargs={
                    k: v for k, v in (resolved.get(agg_slot.key) or {}).items()
                    if k not in picked_names
                },
                scope=scope,
            )
            inner_cols.append(
                pick(self._resolve_value_ast(spec), input_type=spec.input_type).as_(
                    exp.to_identifier(picked_alias),
                ),
            )

        # Pick each legal parameter once per cell as _p<i>. A DatasetField.filter masks
        # only its own field (baked into that field's FieldSqlKey CASE), never
        # the source's filter.
        picked_kwarg_exprs: Dict[str, ResolvedAggKwarg] = {}
        for _i, _pp in enumerate(picked_params):
            _p_alias = f"_p{_i}"
            _picked = masked(render_value_key(key=_pp.key, ctx=ctx))
            _picked_type = aggregation_source_type(_pp.key, field_type=scope.field_type)
            inner_cols.append(exp.Alias(
                this=pick(_picked, input_type=_picked_type),
                alias=exp.to_identifier(_p_alias),
            ))
            picked_kwarg_exprs[_pp.name] = ResolvedAggKwarg(
                value=exp.Column(
                    this=exp.to_identifier(_p_alias),
                    table=exp.to_identifier("_base"),
                ),
                input_type=_picked_type,
            )

        array_parts = self._picked_array_agg_parts(
            agg_slot.key, ctx=ctx, field_type=scope.field_type, inner_cols=inner_cols, table="_base", prefix="_",
            pick=lambda value, input_type: pick(value, input_type=input_type),
        ) if excludes_rows else {}

        driving = _driving_relation(planned_query, regroup_join_specs=regroup_join_specs)
        if driving is not None:
            # A re-aggregation reads its operand's cells as its own rows (semantics Axiom 2.4).
            inner = exp.Select().select(*inner_cols).from_(_cte_table(driving))
        else:
            inner = self._association_level_one_from_host(
                inner_cols=inner_cols, planned_query=planned_query, scope=scope, bundle=bundle, kernel=kernel,
                source_dataset=source_dataset, source_relation=source_relation, entity_exprs=entity_exprs,
                regroup_join_specs=regroup_join_specs, regroup_env=regroup_env,
            )
        if restriction is not None:
            inner = inner.where(restriction)
        for g in group:
            inner = inner.group_by(g)

        base_subq = exp.Subquery(
            this=inner, alias=exp.TableAlias(this=exp.to_identifier("_base")),
        )
        grain_key_of = {alias: slot.key for slot, alias in zip(grain_slots, grain_aliases)}
        if ranking_key is not None:
            return self._ranked_pick_over_cells(
                base=base_subq, grain_key_of=grain_key_of, agg_slot=agg_slot, agg_alias=agg_alias,
                value_alias=picked_alias, value_type=value_type,
            )

        def _base_col(alias: str, *, quoted: bool = True) -> exp.Column:
            return exp.Column(
                this=exp.to_identifier(alias, quoted=quoted),
                table=exp.to_identifier("_base"),
            )

        # Level 2 aggregates over the picked rows per grain; ``count(*)`` counts
        # the entity rows (COUNT(*)), every other family runs over ``_v``.
        if is_star:
            expression = rendered_expression(
                agg=agg_slot.key.agg, definition=self._resolve_aggregation_def(
                    key=agg_slot.key, source_dataset=source_dataset, src_leaf="*",
                ))
            level2_spec = AggRenderSpec(
                name="", sql=None, aggregation=agg_slot.key.agg,
                alias=agg_alias, dataset_name="_base", type=agg_slot.type,
                expression=expression,
                agg_kwargs=self._agg_param_exprs(
                    key=agg_slot.key, expression=expression, resolved=picked_kwarg_exprs,
                    scope=scope,
                ),
            )
        else:
            assert spec is not None  # set in both non-star arms above
            level2_spec = AggRenderSpec(
                # ``count`` counts cells with a NON-NULL picked value (COUNT(_v)),
                # never the cells (COUNT(*)): a DatasetField.filter masks non-matching
                # rows to NULL, so a filtered association count must skip them.
                # Other families already read _base._v via the
                # sql=None branch, so only count must name _v here.
                name=picked_alias,
                sql=(
                    picked_alias
                    if getattr(kernel, "null_safe", False)
                    or agg_slot.key.agg == "count"
                    else None
                ),
                aggregation=agg_slot.key.agg,
                alias=agg_alias, dataset_name="_base", type=agg_slot.type,
                field_type=spec.field_type,
                input_type=spec.input_type,
                # A picked parameter reads from _base._p<i>, overriding its
                # explicit-kwarg / definition-default resolution.
                agg_kwargs={**spec.agg_kwargs, **picked_kwarg_exprs},
                expression=spec.expression,
                element_type=spec.element_type,
                **array_parts,
            )
        agg_expr, _ = self._build_agg(level2_spec)
        agg_expr = _wrap_cast_for_type(dialect=self._dialect, expr=agg_expr, dt=slot_cast_type(agg_slot, dialect=self._dialect))
        outer_cols: List[Expr] = [
            self._grouped_display(_base_col(alias), key=grain_key_of[alias]).as_(exp.to_identifier(alias, quoted=True))
            for alias in grain_aliases
        ]
        outer_cols.append(agg_expr.as_(exp.to_identifier(agg_alias, quoted=True)))
        outer = exp.Select().select(*outer_cols).from_(base_subq)
        for alias in grain_aliases:
            outer = outer.group_by(self._grain_key(_base_col(alias), key=grain_key_of[alias]))
        return outer

    @staticmethod
    def _window_rows_base(rows: _WindowRows, *, plan, aliases_by_slot_id) -> exp.Select:
        """The windowed producer's cells: its stage's rows at the producer's grain."""
        grain_sids = [
            *plan.dimension_slot_ids, *plan.other_time_dimension_slot_ids, plan.window_time_dimension_slot_id,
        ]
        missing = [sid for sid in grain_sids if sid not in rows.columns]
        if missing:
            raise ValueError(f"a windowed producer's grain slots {missing} are no columns of its stage's rows")
        return exp.select(*(
            relation_column(rows.columns[sid], relation=rows.relation).as_(
                exp.to_identifier(aliases_by_slot_id[sid][0], quoted=True))
            for sid in grain_sids
        )).distinct().from_(rows.relation)

    def _ranked_pick_over_cells(
        self, *, base: exp.Subquery, grain_key_of: Mapping[str, Any], agg_slot, agg_alias: str, value_alias: str,
        value_type: Optional[DataType],
    ) -> exp.Select:
        """A ``first`` / ``last`` over an aggregate: the operand cells ranked per grain group by their key
        (``ROW_NUMBER``, NULL keys last), the rank-1 cell's value picked."""
        agg = agg_slot.key.agg

        def col(alias: str) -> exp.Column:
            return exp.column(alias, quoted=True)

        ranked = exp.Select().select(
            *(col(a) for a in grain_key_of), exp.column(value_alias), exp.column(RANK_KEY_FIELD),
            build_rank_field(
                native_nulls_first=self._dialect.native_nulls_first(descending=False),
                partition_by=[self._grain_key(col(a), key=k) for a, k in grain_key_of.items()],
                ranking_time=ranked_ordered(
                    ranking_time=exp.column(RANK_KEY_FIELD), agg=agg,
                    native_nulls_first=self._dialect.native_nulls_first(descending=agg == "last"),
                ),
            ),
        ).from_(base)
        pick = _wrap_cast_for_type(
            dialect=self._dialect,
            expr=build_ranked_pick(value_ref=exp.column(value_alias), input_type=value_type, dialect=self._dialect),
            dt=_ranked_value_cast_type(slot_cast_type(agg_slot, dialect=self._dialect)),
        )
        outer = exp.Select().select(
            *(self._grouped_display(col(a), key=k).as_(exp.to_identifier(a, quoted=True))
              for a, k in grain_key_of.items()),
            pick.as_(exp.to_identifier(agg_alias, quoted=True)),
        ).from_(exp.Subquery(this=ranked, alias=exp.TableAlias(this=exp.to_identifier(RANKED_SOURCE_ALIAS))))
        for a, k in grain_key_of.items():
            outer = outer.group_by(self._grain_key(col(a), key=k))
        return outer

    def _window_endpoints_base(self, *, kernel, plan, slots_by_id, aliases_by_slot_id) -> exp.Select:
        """The windowed producer's cells: the population's, each named as the producer's grain column."""
        endpoints = kernel.endpoints
        inner = self._build_from_planned(endpoints, bundle=endpoints.stage_bundle, reuse_allocator=True)
        outputs = inner.named_selects
        grain_sids = [
            *plan.dimension_slot_ids, *plan.other_time_dimension_slot_ids, plan.window_time_dimension_slot_id,
        ]
        cols = [
            relation_column(outputs[kernel.endpoint_keys.index(slots_by_id[sid].key)], relation="_e").as_(
                exp.to_identifier(aliases_by_slot_id[sid][0], quoted=True),
            )
            for sid in grain_sids
        ]
        return exp.select(*cols).from_(exp.Subquery(this=inner, alias=exp.to_identifier("_e")))

    def _build_windowed_grain_base(
        self, *, planned_query, plan, slots_by_id, aliases_by_slot_id,
        source_dataset, source_relation, bundle,
        regroup_env=None, regroup_join_specs=None,
    ) -> exp.Select:
        """The grain-rows relation for a collapsed windowed producer: its source rows' cells, a re-aggregation's its
        operand's."""
        allocator = self._gen_allocator or self._new_allocator()
        scope = self._scope_frame(
            dataset=source_dataset, relation=source_relation,
            bundle=bundle, allocator=allocator, attached_fields=regroup_env,
        )
        cols: List[Expr] = []
        group: List[Expression] = []

        def _emit(slot, expr: Expression) -> None:
            alias = aliases_by_slot_id[slot.id][0]
            cols.append(self._grouped_display(expr, key=slot.key).as_(exp.to_identifier(alias, quoted=True)))
            group.append(self._grain_key(expr.copy(), key=slot.key))

        for sid in plan.dimension_slot_ids:
            dslot = slots_by_id[sid]
            _emit(dslot, render_value_key(
                key=dslot.key,
                ctx=RenderContext(scope=scope, dialect=self._dialect),
            ))
        for sid in (*plan.other_time_dimension_slot_ids,
                    plan.window_time_dimension_slot_id):
            tslot = slots_by_id[sid]
            if not isinstance(tslot.key, TimeTruncKey):
                # An operand's bucket column.
                _emit(tslot, render_value_key(key=tslot.key, ctx=RenderContext(scope=scope, dialect=self._dialect)))
                continue
            raw = self._bucket_source_expr(
                source=tslot.key.source, scope=scope, source_dataset=source_dataset,
                source_relation=source_relation, bundle=bundle,
            )
            _emit(tslot, self._build_date_trunc(col_expr=raw, key=tslot.key))
        driving = _driving_relation(planned_query, regroup_join_specs=regroup_join_specs)
        if driving is not None:
            base = exp.Select().select(*cols).from_(_cte_table(driving))
            for g in group:
                base = base.group_by(g)
            return base
        # ROW filters gate the visible grain; the trailing window in the _src join reaches rows before them via
        # plan.where_filter_ids (a strict subset).
        self._resolve_where_filter_relationships_via_scope(
            planned_query=planned_query, scope=scope, skip_filter_ids=set(),
        )
        where, _having = self._build_where_having_from_planned(
            planned_query=planned_query, source_relation=source_relation,
            source_dataset=source_dataset, bundle=bundle, skip_filter_ids=set(), regroup_env=regroup_env,
        )
        regroup_attach_conditions = self._resolve_regroup_attach_conditions(
            regroup_join_specs=regroup_join_specs, scope=scope,
        )
        from_expr, joins = self._build_from_and_joins(
            source_dataset=source_dataset, source_relation=source_relation,
            joined_paths=scope.relationship_paths.as_list(), bundle=bundle,
        )
        base = exp.Select().select(*cols).from_(from_expr)
        base = _apply_joins(select=base, joins=joins)
        for _cte_name, _condition in regroup_attach_conditions:
            if _condition is None:
                base = base.join(_cte_table(_cte_name), join_type="CROSS")
            else:
                base = base.join(
                    _cte_table(_cte_name), on=_condition, join_type="LEFT",
                )
        if where is not None:
            base = base.where(where)
        base = self._semi_join_restricted(
            base, planned_query=planned_query, source_dataset=source_dataset,
            source_relation=source_relation, bundle=bundle,
        )
        for g in group:
            base = base.group_by(g)
        return base

    def _render_with_combined_attaches(  # NOSONAR(S3776) — orchestration of host ``_base`` CTE + per-plan ``_cm_*`` CTEs + combined SELECT + transform-chain step CTEs + outer ORDER BY/LIMIT wrap. Each block is a coherent compilation stage sharing planned_query / slots_by_id / cma_slot_ids / seen_base_ids state; extracting per-stage helpers would scatter the cross-cutting state.
        self,
        *,
        planned_query,
        bundle: ResolvedSourceBundle,
        spine_mark: int,
    ) -> exp.Select:
        """Render a ``PlannedQuery`` that carries one or more COMBINED"""

        source_dataset = bundle.population
        source_relation = planned_query.source_relation

        slots_by_id = {
            s.id: s
            for s in planned_query.slots
        }


        # One lowering per render: filter placements + scoped order entries.
        lowered = _lower_positions(planned_query)
        slot_by_key = {s.key: s for s in slots_by_id.values()}
        stage_rows = self._stage_rows(
            planned_query=planned_query, slots_by_id=slots_by_id, source_relation=source_relation,
        )

        # Combined regroup producers render as _cm_ CTEs joined at the combined SELECT; prepared before the ROW
        # producers so a dual-role aggregate dedups onto them.
        (
            cm_regroup_ctes,
            regroup_placeholder_to_cm,
            regroup_placeholder_slot_ids,
            regroup_joinbacks,
            regroup_shift_specs,
            reused_combined_ctes,
        ) = self._prepare_combined_regroup_attaches(
            planned_query=planned_query, bundle=bundle,
            source_relation=source_relation, slot_by_key=slot_by_key, stage_rows=stage_rows,
        )

        _combined_attaches = [
            a for a in planned_query.regroup_attach_plans
            if a.attach_phase == "combined"
        ]
        keyless_rows = {name for a, (name, _) in zip(_combined_attaches, regroup_shift_specs) if a.keyless_rows}
        combined_dedup_index: Dict[Any, Any] = {}
        for _attach, (_cte_name, _grain_pairs) in zip(
            _combined_attaches, regroup_shift_specs,
        ):
            _okey_to_col = {
                sub.original_key: regroup_placeholder_to_cm[sub.placeholder].field_name
                for sub in _attach.substitutions
                if sub.placeholder in regroup_placeholder_to_cm
            }
            combined_dedup_index[self._regroup_attach_identity(_attach)] = (
                _cte_name, _okey_to_col, _grain_pairs,
            )

        row_regroup_ctes, row_regroup_env, row_regroup_join_specs, reused_cm_ctes = (
            self._prepare_regroup_attaches(
                planned_query=planned_query, bundle=bundle,
                dedup_producers=combined_dedup_index, stage_rows=stage_rows,
            )
            if any(r.attach_phase == "row" for r in planned_query.regroup_attach_plans)
            else ([], {}, [], [])
        )
        isolated_slot_ids = set(regroup_placeholder_slot_ids)
        outer_where_filter_ids: Set[str] = set(lowered.outer_where_ids)
        outer_where_filters: List = [
            fp for fp in lowered.filters
            if fp.id in outer_where_filter_ids
        ]
        # Placement is planner-owned: a COMBINED composite renders at
        # the combined SELECT; a DERIVED composite (transform-reading) renders in
        # the transform chain; a computed dimension groups in _base. Only COMBINED
        # composites route outward here.
        outer_composite_slot_ids: Set[str] = staged_plan.combined_composite_slot_ids(
            planned_query,
        )
        # _base projects every BASE ∧ needs_field value in plan order; a dual-role
        # placeholder joined at the combined SELECT is read from its _cm_ CTE.
        base_render_order = staged_plan.base_render_order(
            planned_query, isolated_slot_ids=isolated_slot_ids,
        )
        base_id_set = set(base_render_order)
        base_projection = [
            sid for sid in planned_query.projection if sid in base_id_set
        ]
        proj_set = set(planned_query.projection)
        order_target_ids = {e.slot_id for e in planned_query.order}
        order_only_local_ids = [
            sid for sid in base_render_order
            if sid not in proj_set and sid in order_target_ids
        ]

        # With no host rows or local aggs, _base is a one-row placeholder emitted WITHOUT the host FROM — a host FROM
        # would make it N rows and the scalar-_cm_ CROSS JOIN would duplicate the result N times.
        empty_base_plan = planned_query.empty_base_plan
        if empty_base_plan is not None:
            host_filter_ids = set(empty_base_plan.host_filter_ids)
            # A population semi-join gates the spine even with no field mask.
            host_gated = host_filter_ids or empty_base_plan.host_gated
            placeholder_skip_ids = {
                fp.id
                for fp in lowered.filters
                if fp.id not in host_filter_ids
            }
            if host_gated:
                # LIMIT 1 collapses the host to one row so the CROSS JOIN doesn't duplicate aggregates, while WHERE
                # and the correlated EXISTS still gate the whole result (no matching host row -> 0 rows).
                placeholder_allocator = self._gen_allocator or self._new_allocator()
                placeholder_scope = self._scope_frame(
                    dataset=source_dataset, relation=source_relation,
                    bundle=bundle, allocator=placeholder_allocator,
                )
                self._resolve_where_filter_relationships_via_scope(
                    planned_query=planned_query,
                    scope=placeholder_scope,
                    skip_filter_ids=placeholder_skip_ids,
                )
                assert source_dataset is not None
                placeholder_from, placeholder_joins = self._build_from_and_joins(
                    source_dataset=source_dataset,
                    source_relation=source_relation,
                    joined_paths=placeholder_scope.relationship_paths.as_list(),
                    bundle=bundle,
                )
                base_select = exp.Select().select(
                    exp.Alias(
                        this=exp.Literal.number("1"),
                        alias=exp.to_identifier("_placeholder"),
                    ),
                ).from_(placeholder_from)
                base_select = _apply_joins(select=base_select, joins=placeholder_joins)
                base_where, _base_having = self._build_where_having_from_planned(
                    planned_query=planned_query,
                    source_relation=source_relation,
                    source_dataset=source_dataset,
                    bundle=bundle,
                    skip_filter_ids=placeholder_skip_ids,
                )
                if base_where is not None:
                    base_select = base_select.where(base_where)
                base_select = self._semi_join_restricted(
                    base_select, planned_query=planned_query, source_dataset=source_dataset,
                    source_relation=source_relation, bundle=bundle,
                )
                base_select = base_select.limit(1)
            else:
                base_select = exp.Select().select(
                    exp.Alias(
                        this=exp.Literal.number("1"),
                        alias=exp.to_identifier("_placeholder"),
                    ),
                )
            aliases_by_slot_id: Dict[str, List[str]] = {}
            base_has_agg = False
            base_group_by: Dict[str, Expression] = {}
        else:
            # Skip only the host filters _base cannot apply: a _cm_ CTE is LEFT-joined on grain, so a predicate applied
            # only there blanks a row's metric instead of excluding the row; ROW-phase filters apply in both places.
            routed_ids: Set[str] = set(outer_where_filter_ids)
            (
                base_select,
                aliases_by_slot_id,
                base_has_agg,
                base_group_by,
                base_dimension_values,
            ) = self._build_base_select_for_planned(
                planned_query=planned_query,
                bundle=bundle,
                source_dataset=source_dataset,
                source_relation=source_relation,
                base_render_order=base_render_order,
                slots_by_id=slots_by_id,
                skip_cross_dataset_aggs=True,
                skip_filter_ids=routed_ids,
                regroup_env=row_regroup_env,
                regroup_join_specs=row_regroup_join_specs,
            )

            base_where, base_having = self._build_where_having_from_planned(
                planned_query=planned_query,
                source_relation=source_relation,
                source_dataset=source_dataset,
                bundle=bundle,
                skip_filter_ids=routed_ids,
                aliases_by_slot_id=aliases_by_slot_id,
                regroup_env=row_regroup_env,
                dimension_values=base_dimension_values,
            )
            if base_where is not None:
                base_select = base_select.where(base_where)
            base_select = self._semi_join_restricted(
                base_select, planned_query=planned_query, source_dataset=source_dataset,
                source_relation=source_relation, bundle=bundle,
            )
            base_dim_only_dedup = (
                planned_query.grain is not None
                and bool(base_group_by)
                and not base_has_agg
            )
            if (base_has_agg or base_dim_only_dedup) and base_group_by:
                for gb in base_group_by.values():
                    base_select = base_select.group_by(gb)
            if base_having is not None:
                base_select = base_select.having(base_having)



        proj_exprs: Dict[str, List[Expr]] = {}
        combined_aliases_by_slot_id: Dict[str, List[str]] = {}

        def _emit(sid: str, expr: Expr) -> None:
            proj_exprs.setdefault(sid, []).append(expr)
        host_combined_ids = (
            base_render_order
            if planned_query.transform_layers
            else base_projection
        )
        # Dedup by declared name: a C13 slot's alias list already has one entry per name, so visiting it twice and
        # emitting the whole list renders N^2 columns.
        _seen_host_ids: Set[str] = set()
        for sid in host_combined_ids:
            if sid in _seen_host_ids:
                continue
            _seen_host_ids.add(sid)
            aliases = aliases_by_slot_id.get(sid, [])
            for full_alias in aliases:
                _emit(sid, grain_alias_field(alias=full_alias, table="_base"))
            if aliases:
                combined_aliases_by_slot_id[sid] = list(aliases)
        outer_composite_order_alias_by_sid: Dict[str, str] = {}
        outer_composite_order_expressions: Dict[str, Expression] = {}
        if outer_composite_slot_ids:
            outer_composite_cm_map: Dict[str, AttachedValue] = {}
            for _ph_key, _cm in regroup_placeholder_to_cm.items():
                _ph_slot = slot_by_key.get(_ph_key)
                if _ph_slot is not None:
                    outer_composite_cm_map[_ph_slot.id] = _cm

            def _render_outer_composite(cslot: ValueSlot) -> Expression:
                rendered = render_value_key(
                    key=cslot.key,
                    ctx=self._outer_wrapper_render_ctx(
                        slot_by_key=slot_by_key,
                        cross_dataset_agg_slot_to_cm=outer_composite_cm_map,
                        aliases_by_slot_id=aliases_by_slot_id,
                    ),
                )
                if cslot.type is not None:
                    rendered = _wrap_cast_for_type(dialect=self._dialect, expr=rendered, dt=slot_cast_type(cslot, dialect=self._dialect))
                return rendered

            # Cycle public_aliases per projection occurrence: emitting public_aliases[0] twice would drop the second C13
            # name.
            outer_emission_count: Dict[str, int] = {}
            for sid in planned_query.projection:
                if sid not in outer_composite_slot_ids:
                    continue
                cslot = slots_by_id.get(sid)
                if cslot is None:
                    continue
                aliases_for_slot = list(cslot.public_aliases) or [
                    cslot.declared_name,
                ]
                idx = outer_emission_count.get(sid, 0)
                public_alias = (
                    aliases_for_slot[idx]
                    if idx < len(aliases_for_slot)
                    else aliases_for_slot[-1]
                )
                outer_emission_count[sid] = idx + 1
                full_alias = (result_key_from_alias(source_relation=source_relation, alias=public_alias)
                              if cslot.public_aliases
                              else internal_result_key(source_relation=source_relation, name=public_alias))
                _emit(
                    sid,
                    _render_outer_composite(cslot).as_(full_alias, quoted=True),
                )
                combined_aliases_by_slot_id.setdefault(sid, []).append(
                    full_alias,
                )
                outer_composite_order_alias_by_sid.setdefault(sid, full_alias)

            # Order-only outer composites render inline in the combined ORDER BY (not as a hidden column) so no
            # synthetic column leaks into the public projection.
            projection_set_for_outer = set(planned_query.projection)
            for entry in planned_query.order:
                sid = entry.slot_id
                if sid not in outer_composite_slot_ids:
                    continue
                if sid in projection_set_for_outer:
                    continue
                cslot = slots_by_id.get(sid)
                if cslot is None:
                    continue
                outer_composite_order_expressions[sid] = (
                    _render_outer_composite(cslot)
                )
        for _ph_key, _attached in regroup_placeholder_to_cm.items():
            ph_slot = slot_by_key.get(_ph_key)
            if ph_slot is None or ph_slot.id not in regroup_placeholder_slot_ids:
                continue
            _agg_col = _attached.field_name
            if ph_slot.hidden and planned_query.transform_layers:
                carried = self._hidden_carry_name(ph_slot=ph_slot, column=_agg_col, cte=_attached.cte_name,
                                                  source_relation=source_relation, taken=aliases_by_slot_id)
                _emit(ph_slot.id, _attached.value().as_(carried, quoted=True))
                combined_aliases_by_slot_id[ph_slot.id] = [carried]
                continue
            public_aliases = (
                []
                if ph_slot.hidden
                else self._public_aliases_for_cross_dataset_agg(
                    slot=ph_slot,
                    source_relation=source_relation,
                    canonical_alias=_agg_col,
                )
            )
            for pub in public_aliases:
                value = _attached.value()
                bare = pub == _agg_col and isinstance(value, exp.Column)
                _emit(ph_slot.id, value if bare else value.as_(pub, quoted=True))
            combined_aliases_by_slot_id[ph_slot.id] = list(public_aliases)

        # Both plan kinds join back on the shared grain null-safely (a NULL dim value keeps its aggregate); an empty
        # grain becomes a CROSS JOIN.
        # Every renderer consumes planned_query.projection verbatim; a slot appears once per declared name and each
        # occurrence consumes the next of its rendered columns.
        combined_select_exprs: List[Expr] = []
        consumed: Dict[str, int] = {}
        for sid in planned_query.projection:
            exprs = proj_exprs.get(sid)
            if not exprs:
                if planned_query.transform_layers:
                    continue  # rendered later in the transform chain
                raise ValueError(
                    f"public slot {sid!r} rendered no column at the combined "
                    f"SELECT; it would be silently dropped from the result",
                )
            idx = consumed.get(sid, 0)
            if idx >= len(exprs):
                raise ValueError(
                    f"slot {sid!r} appears {idx + 1} times in the public "
                    f"projection but rendered only {len(exprs)} column(s); the "
                    f"occurrence would be dropped from the result",
                )
            combined_select_exprs.append(exprs[idx])
            consumed[sid] = idx + 1
        # Carry only slots the projection never mentions; a leftover for a published slot means rendered columns and
        # declared names disagree — fail rather than emit an extra public column.
        for sid, exprs in proj_exprs.items():
            if sid not in consumed:
                combined_select_exprs.extend(exprs)
            elif consumed[sid] < len(exprs):
                raise ValueError(
                    f"slot {sid!r} rendered {len(exprs)} column(s) but the "
                    f"projection consumed only {consumed[sid]}; the plan's "
                    f"declared names and the rendered columns disagree",
                )

        combined_select = exp.Select().select(*combined_select_exprs)
        combined_select = combined_select.from_("_base")

        joined_cte_names: set = set()

        def read_cm(host_key: Any) -> Optional[AttachedValue]:
            """A dual-role placeholder's ``_cm_`` value: never projected by ``_base``."""
            ph_slot = slot_by_key.get(host_key)
            isolated = ph_slot is not None and ph_slot.id in isolated_slot_ids
            return regroup_placeholder_to_cm.get(host_key) if isolated else None

        def host_value(host: str, host_key: Any) -> Expression:
            attached = read_cm(host_key)
            return grain_alias_field(alias=host, table="_base") if attached is None else attached.value()

        def cm_reads(pairs: Any) -> set:
            attached = (read_cm(host_key) for *_, host_key in pairs)
            return {a.cte_name for a in attached if a is not None}

        for cte_name, joinback_pairs in _joins_in_dependency_order(  # Combined regroup producers
            regroup_joinbacks, reads=cm_reads,
        ):
            if cte_name in joined_cte_names:
                continue
            on_condition = build_grain_joinback_condition(
                pairs=self._keyed_pairs([
                    (host_value(host, host_key), grain_alias_field(alias=cte_col, table=cte_name), host_key)
                    for host, cte_col, _, host_key in joinback_pairs
                ], right_types=[producer_type for _, _, producer_type, _ in joinback_pairs]),
                dialect=self._dialect,
            )
            joined_cte_names.add(cte_name)
            if on_condition is None and cte_name in keyless_rows:
                combined_select = combined_select.join(cte_name, on=_always(), join_type="LEFT")
            elif on_condition is None:
                combined_select = combined_select.join(
                    cte_name, join_type="CROSS",
                )
            else:
                combined_select = combined_select.join(
                    cte_name, on=on_condition, join_type="LEFT",
                )

        if outer_where_filters:
            # Map every cross-dataset aggregate slot (filtered-local AND forward) to its _cm_ column: a mixed AGGREGATE
            # filter resolves both operands outer, so mapping only filtered-local ones makes the forward operand raise.
            cross_dataset_agg_slot_to_cm: Dict[str, AttachedValue] = {}
            for _ph_key, _cm in regroup_placeholder_to_cm.items():
                _ph_slot = slot_by_key.get(_ph_key)
                if _ph_slot is not None:
                    cross_dataset_agg_slot_to_cm[_ph_slot.id] = _cm
            for fp in outer_where_filters:
                rendered = render_value_key(
                    key=fp.expression.value_key,
                    ctx=self._outer_wrapper_render_ctx(
                        slot_by_key=slot_by_key,
                        cross_dataset_agg_slot_to_cm=cross_dataset_agg_slot_to_cm,
                        aliases_by_slot_id=aliases_by_slot_id,
                    ),
                )
                combined_select = combined_select.where(_grouped(rendered))

        base_deps = [*[e.name for e in row_regroup_ctes], *reused_cm_ctes,
                     *(e.name for e in self._gen_spine_ctes[spine_mark:])]
        supply_ctes: List[CteEntry] = []
        if planned_query.row_supply is not None:
            base_select, supply_ctes, base_deps = self._row_supply_base(
                planned_query=planned_query, base_select=base_select, aliases_by_slot_id=aliases_by_slot_id,
                slots_by_id=slots_by_id, bundle=bundle, base_deps=base_deps, stage_rows=stage_rows,
            )
        elif planned_query.domain is not None:
            base_select, supply_ctes, base_deps = self._domain_base(
                planned_query=planned_query, base_select=base_select, aliases_by_slot_id=aliases_by_slot_id,
                slots_by_id=slots_by_id, bundle=bundle, base_deps=base_deps,
                joinbacks=dict(regroup_joinbacks),
                cte_of={ph: attached.cte_name for ph, attached in regroup_placeholder_to_cm.items()},
            )
        spine_ctes = self._take_spine_ctes(since=spine_mark)
        if planned_query.transform_layers:
            return self._render_steps_and_post(
                prelude_nodes=[
                    *row_regroup_ctes,
                    *(Node(name=e.name, phase="base", query=e.query, depends_on=[], recursive=e.recursive)
                      for e in spine_ctes),
                    *(Node(name=e.name, phase="base", query=e.query, depends_on=list(e.depends_on),
                           recursive=e.recursive) for e in supply_ctes),
                    Node(
                        name="_base", phase="base", query=base_select,
                        depends_on=base_deps,
                        schema_by_slot=dict(aliases_by_slot_id),
                    ),
                    *cm_regroup_ctes,
                ],
                tail_select=combined_select,
                tail_schema=combined_aliases_by_slot_id,
                tail_phase="combined",
                reused_names=reused_combined_ctes,
                planned_query=planned_query,
                bundle=bundle,
                source_dataset=source_dataset,
                source_relation=source_relation,
                slots_by_id=slots_by_id,
                regroup_env={
                    **row_regroup_env,
                    **{
                        ph: attached.value()
                        for ph, attached in regroup_placeholder_to_cm.items()
                    },
                },
                regroup_join_specs=[
                    *row_regroup_join_specs, *regroup_shift_specs,
                ],
            )

        # WITH dependencies are declared, not discovered by scanning the statement; the assembler emits a stable
        # topological order with declaration order as tiebreak.
        cte_entries = [
            *spine_ctes,
            *supply_ctes,
            CteEntry(name="_base", query=base_select, depends_on=base_deps),
            *row_regroup_ctes,
        ]
        cte_entries += cm_regroup_ctes
        combined_statement = self._assemble_with_chain(
            entries=cte_entries, final=combined_select,
            external_names=self._external_cte_names(),
        )

        # Emit ORDER BY/LIMIT/OFFSET at the combined level through one resolver: naming a projected cross-dataset
        # aggregate by its CTE column picks the wrong column once two scopes project the same name.
        order_env = OrderEnv(dialect=self._dialect)
        for _ph_key, _attached in regroup_placeholder_to_cm.items():
            _ph_slot = slot_by_key.get(_ph_key)
            if _ph_slot is not None:
                order_env.cross_dataset_cte[_ph_slot.id] = _attached.value()
        for _sid, _alias in outer_composite_order_alias_by_sid.items():
            order_env.outer_composite[_sid] = exp.column(_alias, quoted=True)
        for _sid, _expr in outer_composite_order_expressions.items():
            order_env.outer_composite.setdefault(_sid, _expr)
        # An order-only local slot is named BARE: a _base. qualifier would dangle under the outer projection-trim
        # wrapper, while the bare name still resolves against _base.
        _local_bare_ids = set(order_only_local_ids)
        for entry in lowered.order:
            if entry.scope not in HOST_BASE_SCOPES:
                continue
            slot = slots_by_id.get(entry.slot_id)
            if slot is None:
                continue
            _full_alias = self._full_alias_for_slot(
                slot=slot, source_relation=source_relation, alias_index={},
            )
            getattr(order_env, entry.scope.value)[entry.slot_id] = (
                exp.column(_full_alias, quoted=True)
                if entry.slot_id in _local_bare_ids
                else grain_alias_field(alias=_full_alias, table="_base")
            )
        order_terms = [
            term for entry in lowered.order for term in resolve_order_term(entry=entry, env=order_env)
        ]
        if order_terms:
            combined_statement.set("order", exp.Order(expressions=order_terms))

        combined_statement = self._dialect.apply_pagination(
            combined_statement,
            limit=planned_query.limit,
            offset=planned_query.offset,
        )

        return combined_statement

    def _canonical_cross_dataset_alias(
        self,
        *,
        source_relation: str,
        key,
    ) -> str:
        """Build the canonical result-key alias for a cross-dataset"""
        # The kwarg suffix is part of the CTE name so two parametric aggregates (p=0.5 vs p=0.95) get distinct
        # names/aliases instead of colliding.
        alias = canonical_aggregate_alias(
            key, profile="cross_dataset_cte", source_relation=source_relation,
        )
        assert alias is not None  # the cross_dataset_cte profile never declines
        return alias

    @staticmethod
    def _hidden_carry_name(
        *, ph_slot: ValueSlot, column: str, cte: str, source_relation: str, taken: Mapping[str, List[str]],
    ) -> str:
        """A hidden regroup value's carried column: a dotted name, which never equals a (bare) query alias, and no
        other slot's — its producer column, else its placeholder's key, else the column under the population."""
        seed = re.sub(rf"^{re.escape(REGROUP_LEAF_PREFIX)}\d+__", "", ph_slot.declared_name)
        used = {a for sid, aliases in taken.items() if sid != ph_slot.id for a in aliases}
        for name in (column, seed, internal_result_key(source_relation=source_relation, name=column)):
            if "." in name and name not in used:
                return name
        return f"{cte}.{column}"

    def _public_aliases_for_cross_dataset_agg(
        self,
        *,
        slot,
        source_relation: str,
        canonical_alias: str,
    ) -> List[str]:
        """User-facing combined-SELECT aliases for this cross-dataset slot."""
        if not slot.public_aliases:
            return [canonical_alias]
        return [result_key_from_alias(source_relation=source_relation, alias=a) for a in slot.public_aliases]

    @staticmethod
    def _producer_render_bundle(attach: RegroupAttachPlan, bundle: ResolvedSourceBundle) -> ResolvedSourceBundle:
        """The bundle a producer renders against, rooted at its ``producer_root``."""
        # A home stamped with the datasets it meets as a product renders over its own bundle.
        base = attach.producer_plan.stage_bundle or bundle
        kernel = attach.kernel
        if isinstance(kernel, AssociationProducerKernel):
            entity_keys = kernel.entity_keys
        elif isinstance(kernel, (RankedProducerKernel, TrailingWindowProducerKernel)) and kernel.association:
            entity_keys = kernel.association.entity_keys
        else:
            entity_keys = None
        if entity_keys is None and base.population is not None and base.population.name == attach.producer_root:
            return base
        root = base.datasets_by_name.get(attach.producer_root)
        if root is None:
            raise RuntimeError(f"Regroup producer root {attach.producer_root!r} is absent from its render bundle.")
        if entity_keys is None:
            return base.rerooted(root)
        root, numbered = identified_datasets(root=root, entity_keys=entity_keys, datasets_by_name=base.datasets_by_name)
        return base.rerooted(root, replacing=numbered)

    def _assemble_with_chain(
        self, *, entries, final, external_names=frozenset(),
    ):
        """``assemble_with_chain`` recording each entry's declared deps into the
        top statement-scoped registry, so a later split recovers a hoisted
        producer's edges without AST-scanning (sql P6)."""
        if self._gen_dep_stack:
            top = self._gen_dep_stack[-1]
            for e in entries:
                deps = top.setdefault(e.name, [])
                for d in e.depends_on:
                    if d not in deps:
                        deps.append(d)
        return assemble_with_chain(
            entries=entries, final=final, external_names=external_names,
        )

    def _stage_rows(self, *, planned_query, slots_by_id: Dict[str, ValueSlot],
                    source_relation: str) -> Optional[_StageRows]:
        """An inferred stage's rows relation, named before the windowed producers reading it render."""
        if planned_query.row_supply is None or not any(
            isinstance(a.kernel, TrailingWindowProducerKernel) for a in planned_query.regroup_attach_plans
        ):
            return None
        allocator = self._gen_allocator or self._new_allocator()
        return _StageRows(relation=allocator.allocate("_keys"), columns={
            slots_by_id[sid].key: self._full_alias_for_slot(
                slot=slots_by_id[sid], source_relation=source_relation, alias_index={})
            for sid in planned_query.grain or []
        })

    def _window_rows(self, attach, *, stage_rows: Optional[_StageRows],
                     host_key_of: Callable[[Any], Any] = lambda k: k) -> Optional[_WindowRows]:
        """A windowed ``attach``'s cells: its stage's rows, its grain read through the join-back pairs."""
        if stage_rows is None or not isinstance(attach.kernel, TrailingWindowProducerKernel):
            return None
        columns = {}
        for key, sid in attach.join_pairs:
            col = stage_rows.columns.get(key) or stage_rows.columns.get(host_key_of(key))
            if col is not None:
                columns[sid] = col
        return _WindowRows(relation=stage_rows.relation, columns=columns)

    def _carried_from_cell(self, key: ValueKey, *, cell: Mapping[Any, Expression]) -> Optional[Expression]:
        """A carried value read from its cell's own keys, when the grain members alone give it: a coarser bucket of
        a member bucket, or a row-level combination of members (semantics Axiom 5); else ``None``."""
        if isinstance(key, TimeTruncKey):
            member = next((v for k, v in cell.items() if _nests_over(k, key)), None)
            return None if member is None else self._build_date_trunc(col_expr=member.copy(), key=key)
        if not (is_slot_composite(key) and _over_members(key, members=cell.keys())):
            return None
        return render_value_key(key=key, ctx=RenderContext(
            dialect=self._dialect, field_type=self._field_types(), dimension_values=dict(cell)))

    def _row_supply_local(
        self, slot: ValueSlot, *, column: Expression, carried: bool, cell: Mapping[Any, Expression],
        bundle: ResolvedSourceBundle,
    ) -> Expression:
        """A row-supply cell's local value: a carried one from the cell's keys where they give it, else the host's
        ``column`` (its empty value where absent)."""
        value = self._carried_from_cell(slot.key, cell=cell) if carried else None
        return value if value is not None else self._with_empty(column, slot=slot, bundle=bundle)

    def _row_supply_base(
        self, *, planned_query, base_select: exp.Select, aliases_by_slot_id: Dict[str, List[str]],
        slots_by_id: Dict[str, ValueSlot], bundle: ResolvedSourceBundle, base_deps: List[str],
        stage_rows: Optional[_StageRows] = None,
    ) -> Tuple[exp.Select, List[CteEntry], List[str]]:
        """``_base`` over an inferred stage's row supply: the null-safe union of its branches' cells (each cast to
        its dimension's type, never chained FULL JOINs), left-joined to the host's own base, a local aggregate
        absent from a cell reading its empty value (semantics 12.4, Axiom 4). Returns ``(base, ctes, base deps)``."""
        allocator = self._gen_allocator or self._new_allocator()
        dims = [sid for sid in planned_query.grain or [] if aliases_by_slot_id.get(sid)]
        key_names = {sid: aliases_by_slot_id[sid][0] for sid in dims}
        _check_stage_rows_named(stage_rows, key_names=key_names, slots_by_id=slots_by_id)
        # A cell plan spells a dimension by its alias, or by its field when it is a coarser grain's restriction.
        names = {
            name: sid for sid in dims
            for name in (slots_by_id[sid].declared_name, *slots_by_id[sid].public_aliases, slots_by_id[sid].public_name)
            if name
        }
        hoisted: List[CteEntry] = []

        def cells(plan, extra: Sequence[str] = ()) -> Tuple[Expression, Dict[str, str]]:
            """``plan`` as a derived table, and its column per main dimension slot (an agreement column per its own
            name)."""
            ctes, body = self._render_producer_split(producer=plan, bundle=plan.stage_bundle or bundle)
            hoisted.extend(ctes)
            cell_slots = {s.id: s for s in plan.slots}
            outputs = [e.alias_or_name for e in body.expressions]
            if len(outputs) != len(plan.projection):
                raise ValueError("a row-source plan projects other values than its dimensions")
            public = {sid: cell_slots[sid].public_name or cell_slots[sid].declared_name for sid in plan.projection}
            if any(public[sid] not in names and public[sid] not in extra for sid in plan.projection):
                raise ValueError("a row-source plan projects a column that is no dimension of its stage")
            return body, {names.get(public[sid], public[sid]): col for sid, col in zip(plan.projection, outputs)}

        # A spine stage's rows are every bucket × its tuples' union (semantics Axiom 15).
        spine_sids = [sid for sid in dims if planned_query.spine is not None
                      and _is_spine_bucket(slots_by_id[sid].key, spine=planned_query.spine)]
        tuple_sids = [sid for sid in dims if sid not in spine_sids]
        keys = stage_rows.relation if stage_rows is not None else allocator.allocate("_keys")
        # The cells read producers rendered elsewhere in this generation: the keys depend on them.
        self._gen_split_consumers.append(keys)
        try:
            branches = [
                self._row_supply_branch(index=i, branch=branch, cells=cells, dims=tuple_sids, key_names=key_names,
                                        slots_by_id=slots_by_id)
                for i, branch in enumerate(planned_query.row_supply.branches)
            ]
        finally:
            self._gen_split_consumers.pop()
        union = _supply_union(branches, keyed=bool(dims))
        series_mark = len(self._gen_spine_ctes)
        if spine_sids:
            union = self._spine_crossed(union=union, tuple_names=[key_names[sid] for sid in tuple_sids],
                                        buckets=[(key_names[sid], slots_by_id[sid].key) for sid in spine_sids])
        if planned_query.row_supply.fills:
            union = self._fill_crossed(
                union=union, columns=[key_names[sid] for sid in (*tuple_sids, *spine_sids)],
                fills=planned_query.row_supply.fills,
                slot_of=lambda column: slots_by_id[names[column]], key_names=key_names, names=names,
                bundle=bundle, hoisted=hoisted)
        series_ctes = [e.name for e in self._gen_spine_ctes[series_mark:]]
        host = allocator.allocate("_base_host")
        local = [
            (sid, alias) for sid, als in aliases_by_slot_id.items() if sid not in key_names for alias in als
        ]
        on = build_grain_joinback_condition(pairs=self._keyed_pairs([
            (relation_column(key_names[sid], relation=keys), relation_column(key_names[sid], relation=host),
             slots_by_id[sid].key)
            for sid in dims
        ]), dialect=self._dialect)
        key_values = {slots_by_id[sid].key: relation_column(key_names[sid], relation=keys) for sid in dims}
        base_select, locals_ = self._supplied_locals(
            local=local, base_select=base_select, host=host, cell=key_values, carried=planned_query.carried,
            slots_by_id=slots_by_id, bundle=bundle, allocator=allocator)
        wrapped = exp.Select().select(
            *(relation_column(key_names[sid], relation=keys).as_(alias, quoted=True)
              for sid in dims for alias in aliases_by_slot_id[sid]),
            *locals_,
        ).from_(keys)
        wrapped = _keys_joined_to_host(wrapped, host=host, on=on)
        ctes = [
            *hoisted,
            CteEntry(name=host, query=base_select, depends_on=list(base_deps)),
            CteEntry(name=keys, query=union, depends_on=[*(e.name for e in hoisted), *series_ctes,
                                                         *self._reuse_deps_of(keys)]),
        ]
        return wrapped, ctes, [host, keys]

    def _domain_base(
        self, *, planned_query, base_select: exp.Select, aliases_by_slot_id: Dict[str, List[str]],
        slots_by_id: Dict[str, ValueSlot], bundle: ResolvedSourceBundle, base_deps: List[str],
        joinbacks: Dict[str, List[_JoinbackPair]], cte_of: Dict[Any, str],
    ) -> Tuple[exp.Select, List[CteEntry], List[str]]:
        """``_base`` over a transform producer's domain: the union of its supplying constituents' cells (each cast to
        its dimension's type), left-joined to the host's own base (semantics Axiom 11.6). Returns ``(base, ctes, deps)``."""
        domain = planned_query.domain
        allocator = self._gen_allocator or self._new_allocator()
        dims = [sid for sid in planned_query.grain or [] if aliases_by_slot_id.get(sid)]
        key_names = {sid: aliases_by_slot_id[sid][0] for sid in dims}
        host, keys = allocator.allocate("_base_host"), allocator.allocate("_keys")

        def branch(table: str, key_of: Callable[[str], str]) -> exp.Select:
            return exp.Select().select(*(
                exp.Alias(
                    this=_wrap_cast_for_type(
                        dialect=self._dialect, expr=relation_column(key_of(sid), relation=table),
                        dt=self._dialect.declared_cast_type(slots_by_id[sid].type),
                    ),
                    alias=exp.to_identifier(key_names[sid], quoted=True),
                )
                for sid in dims
            )).from_(table)

        branches: List[exp.Select] = [branch(host, key_names.__getitem__)] if domain.host else []
        sources: List[str] = []
        for ph in domain.placeholders:
            cte = cte_of[ph]
            by_host = {pair[0]: pair[1] for pair in joinbacks[cte]}
            branches.append(branch(cte, lambda sid, by_host=by_host: next(
                by_host[a] for a in aliases_by_slot_id[sid] if a in by_host)))
            sources.append(cte)
        union: Expression = branches[0]
        for b in branches[1:]:
            union = exp.union(union, b, distinct=True)
        if len(branches) == 1:
            union = cast(exp.Select, union).distinct()
        # Over the spine the domain is its tuples × every bucket in range (Axiom 11.6).
        spine_sids = [sid for sid in dims if planned_query.spine is not None
                      and _is_spine_bucket(slots_by_id[sid].key, spine=planned_query.spine)]
        series_mark = len(self._gen_spine_ctes)
        if spine_sids:
            union = self._spine_crossed(
                union=union, tuple_names=[key_names[sid] for sid in dims if sid not in spine_sids],
                buckets=[(key_names[sid], slots_by_id[sid].key) for sid in spine_sids])
        sources.extend(e.name for e in self._gen_spine_ctes[series_mark:])
        local = [(sid, alias) for sid, als in aliases_by_slot_id.items() if sid not in key_names for alias in als]
        wrapped = exp.Select().select(
            *(relation_column(key_names[sid], relation=keys).as_(alias, quoted=True)
              for sid in dims for alias in aliases_by_slot_id[sid]),
            *(self._with_empty(relation_column(alias, relation=host), slot=slots_by_id[sid], bundle=bundle)
              .as_(alias, quoted=True) for sid, alias in local),
        ).from_(keys)
        keys_entry = CteEntry(name=keys, query=union, depends_on=[*([host] if domain.host else []), *sources])
        if not local and not domain.host:
            # The host contributes neither cells nor values.
            return wrapped, [keys_entry], [keys]
        on = build_grain_joinback_condition(pairs=self._keyed_pairs([
            (relation_column(key_names[sid], relation=keys), relation_column(key_names[sid], relation=host),
             slots_by_id[sid].key)
            for sid in dims
        ]), dialect=self._dialect)
        wrapped = wrapped.join(host, on=on, join_type="LEFT")
        return wrapped, [CteEntry(name=host, query=base_select, depends_on=list(base_deps)), keys_entry], [host, keys]

    def _row_supply_branch(
        self, *, index: Any, branch: PlannedRowBranch,
        cells: Callable[..., Tuple[Expression, Dict[str, str]]],
        dims: List[str], key_names: Dict[str, str], slots_by_id: Dict[str, ValueSlot],
    ) -> exp.Select:
        """One branch's cells, each dimension cast to its type, kept where every ``restrict`` branch has the cell
        (agreeing on every column they share); its agreement columns projected away after."""
        select, columns = self._row_branch_rows(index=index, branch=branch, cells=cells, keep=[*dims, *branch.extra],
                                                key_names=key_names, slots_by_id=slots_by_id, extra=())
        if set(dims) - set(columns):
            raise ValueError("a row-source plan does not project every dimension of its stage")
        if not branch.extra:
            return select
        rows = f"_rows{index}"
        return exp.Select().select(*(
            relation_column(key_names[sid], relation=rows).as_(key_names[sid], quoted=True) for sid in dims
        )).distinct().from_(exp.Subquery(this=select, alias=exp.TableAlias(this=exp.to_identifier(rows))))

    def _row_branch_rows(
        self, *, index: Any, branch: PlannedRowBranch, cells: Callable[..., Tuple[Expression, Dict[str, str]]],
        keep: Optional[Sequence[str]], key_names: Dict[str, str], slots_by_id: Dict[str, ValueSlot],
        extra: Sequence[str],
    ) -> Tuple[exp.Select, Dict[str, str]]:
        """A branch's restricted cells projecting ``keep`` (every column when ``None``): a dimension cast to its
        type and named as its stage names it, an agreement column (its own, or one of ``extra`` it agrees on) by its
        own name. Also each projected column's name by its identity (a slot id, else its own name)."""
        extra = [*extra, *branch.extra]
        body, by_col = cells(branch.cells, extra)
        alias = f"_cells{index}"
        order = list(by_col) if keep is None else [c for c in keep if c in by_col]
        columns = {col_id: key_names.get(col_id, col_id) for col_id in order}

        def projected(col_id: str) -> Expression:
            column = relation_column(by_col[col_id], relation=alias)
            if col_id not in slots_by_id:
                return column
            return _wrap_cast_for_type(dialect=self._dialect, expr=column,
                                       dt=self._dialect.declared_cast_type(slots_by_id[col_id].type))

        select = exp.Select().select(*(
            exp.Alias(this=projected(col_id), alias=exp.to_identifier(name, quoted=True))
            for col_id, name in columns.items()
        )).from_(exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier(alias))))
        for j, restrict in enumerate(branch.restrict):
            r_alias = f"_agree{index}_{j}"
            if restrict.restrict or restrict.extra:
                r_body, r_by = self._row_branch_rows(index=f"{index}_{j}", branch=restrict, cells=cells, keep=None,
                                                     key_names=key_names, slots_by_id=slots_by_id, extra=extra)
            else:
                r_body, r_by = cells(restrict.cells, extra)
            on = build_grain_joinback_condition(pairs=self._keyed_pairs([
                (relation_column(col, relation=r_alias), relation_column(by_col[col_id], relation=alias),
                 slots_by_id[col_id].key if col_id in slots_by_id else None)
                for col_id, col in r_by.items() if col_id in by_col
            ]), dialect=self._dialect)
            exists = exp.Select().select(exp.Literal.number(1)).from_(
                exp.Subquery(this=r_body, alias=exp.TableAlias(this=exp.to_identifier(r_alias))))
            select = select.where(exp.Exists(this=exists.where(on) if on is not None else exists))
        return select, columns

    def _fill_crossed(
        self, *, union: Expression, columns: List[str], fills: Sequence[PlannedFill], slot_of: Callable[[str], ValueSlot],
        key_names: Dict[str, str], names: Dict[str, str], bundle: ResolvedSourceBundle, hoisted: List[CteEntry],
    ) -> Expression:
        """``union`` with each filled member's column crossed with its fill set's values, the other columns' distinct
        tuples kept, each value cast to its member's type (semantics Axiom 15); ``union``'s own cells kept too."""
        filled: Dict[str, Expression] = {}
        sources: List[Expression] = []
        slots = {key_names[sid]: slot_of(name) for name, sid in names.items() if sid in key_names}
        for i, fill in enumerate(f for f in fills if not _derived_fill(f, fills=fills, slot_of=slot_of)):
            ctes, body = self._render_producer_split(producer=fill.cells, bundle=fill.cells.stage_bundle or bundle)
            hoisted.extend(ctes)
            alias = f"_fill{i}"
            column = key_names[names[fill.column]]
            value = relation_column(body.expressions[0].alias_or_name, relation=alias)
            slot = slot_of(fill.column)
            # A bucket member reads its values as its own bucket: one spelling of each instant (typed equality); a
            # coarser bucket of its column is derived from it, never crossed.
            if isinstance(slot.key, TimeTruncKey):
                member = slot.key
                for c in columns:
                    other = slots[c].key
                    if (c != column and c not in filled and isinstance(other, TimeTruncKey)
                            and other.source == member.source and nests_into(member.granularity, other.granularity)):
                        filled[c] = _wrap_cast_for_type(dialect=self._dialect, expr=self._build_date_trunc(
                            col_expr=value, key=other), dt=self._dialect.declared_cast_type(slots[c].type))
                value = self._build_date_trunc(col_expr=value, key=member)
            filled[column] = _wrap_cast_for_type(
                dialect=self._dialect, expr=value, dt=self._dialect.declared_cast_type(slot.type))
            sources.append(exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier(alias))))
        return exp.union(union, _crossed(union=union, columns=columns, filled=filled, sources=sources), distinct=True)

    def _spine_crossed(
        self, *, union: Expression, tuple_names: List[str], buckets: List[Tuple[str, Any]],
    ) -> exp.Select:
        """Each distinct tuple of ``union`` crossed with every bucket of the spine series."""
        tuples = exp.Subquery(this=union, alias=exp.TableAlias(this=exp.to_identifier("_tuples")))
        series = exp.Select().select(*(
            self._build_date_trunc(col_expr=relation_column(TIME_SPINE_FIELD, relation="_series"), key=key)
            .as_(name, quoted=True)
            for name, key in buckets
        )).distinct().from_(self._spine_relation(alias="_series"))
        if not tuple_names:
            # Every key is a spine bucket: the series is the whole supply.
            return series
        return exp.Select().select(
            *(relation_column(n, relation="_tuples").as_(n, quoted=True) for n in tuple_names),
            *(relation_column(n, relation="_buckets").as_(n, quoted=True) for n, _ in buckets),
        ).distinct().from_(tuples).join(
            exp.Subquery(this=series, alias=exp.TableAlias(this=exp.to_identifier("_buckets"))), join_type="CROSS")

    def _supplied_locals(
        self, local: Sequence[Tuple[str, str]], *, base_select: exp.Select, host: str, cell: Mapping[Any, Expression],
        carried: Any, slots_by_id: Dict[str, ValueSlot], bundle: ResolvedSourceBundle, allocator: Any,
    ) -> Tuple[exp.Select, List[Expression]]:
        """Each host value of a row-supply cell, read where the host has the cell, else as the cell's empty value; and
        the host's base, marking its cells present when a value needs it."""
        empties = {sid: e for sid, _ in local if (e := self._empty_cell_value(
            slot=slots_by_id[sid], cell=cell, bundle=bundle)) is not None}
        present = allocator.allocate("_present") if empties else ""
        if empties:
            base_select = base_select.select(exp.Literal.number(1).as_(present, quoted=True), copy=True)
        out: List[Expression] = []
        for sid, alias in local:
            value = self._row_supply_local(slot=slots_by_id[sid], column=relation_column(alias, relation=host),
                                           carried=sid in carried, cell=cell, bundle=bundle)
            if sid in empties:
                absent = exp.Is(this=relation_column(present, relation=host), expression=exp.Null())
                value = exp.Case(ifs=[exp.If(this=absent, true=empties[sid])], default=value)
            out.append(exp.Alias(this=value, alias=exp.to_identifier(alias, quoted=True)))
        return base_select, out

    def _empty_cell_value(
        self, slot: ValueSlot, *, cell: Mapping[Any, Expression], bundle: ResolvedSourceBundle,
    ) -> Optional[Expression]:
        """A constant or a composite over aggregates in a cell with no rows: evaluated over each aggregate's empty
        value and the cell's keys (semantics Axiom 4); ``None`` for any other slot, or one that does not render so."""
        key = slot.key
        if isinstance(key, AggregateKey) or slot.is_dimension or not (
                is_slot_composite(key) or isinstance(key, LiteralKey)):
            return None
        aggregates = [k for k in walk_value_keys(key) if isinstance(k, AggregateKey)]
        if any(isinstance(k, (TransformKey, WindowKey)) for k in walk_value_keys(key)):
            return None
        values: Dict[Any, Expression] = dict(cell)
        for agg in aggregates:
            owner = aggregation_owner(root=bundle.population, source=agg.source,
                                      datasets_by_name=bundle.datasets_by_name)
            empty = self._empty_value_expr(empty_value(agg=agg.agg, definition=aggregation_definition(
                owner=owner, agg=agg.agg)))
            values[agg] = exp.Null() if empty is None else empty
        try:
            rendered = render_value_key(key=key, ctx=RenderContext(
                dialect=self._dialect, field_type=self._current_field_types(), dimension_values=values))
        except RenderContextMissingFacilityError:
            return None
        return _wrap_cast_for_type(dialect=self._dialect, expr=rendered, dt=slot_cast_type(slot, dialect=self._dialect))

    def _with_empty(self, value: Expression, *, slot: ValueSlot, bundle: ResolvedSourceBundle) -> Expression:
        """``value`` with a missing cell read as the slot's empty value (Axiom 4)."""
        key = slot.key
        if not isinstance(key, AggregateKey):
            return value
        owner = aggregation_owner(root=bundle.population, source=key.source, datasets_by_name=bundle.datasets_by_name)
        empty = self._empty_value_expr(empty_value(
            agg=key.agg, definition=aggregation_definition(owner=owner, agg=key.agg),
        ))
        return value if empty is None else exp.Coalesce(this=value, expressions=[empty])

    def _render_producer_split(
        self, *, producer, bundle, kernel=None,
    ) -> Tuple[List[CteEntry], exp.Select]:
        """Render a regroup producer as AST, split into (hoisted CTEs, body) — D2.
        A pushed registry scope captures the producer statement's declared CTE
        deps for :meth:`_split_ast_ctes`."""
        self._gen_dep_stack.append({})
        try:
            return self._split_ast_ctes(self._build_from_planned(
                producer, bundle=bundle, as_cte_body=True,
                reuse_allocator=True, producer_kernel=kernel,
            ))
        finally:
            self._gen_dep_stack.pop()

    @contextmanager
    def _in_zone(self, bundle) -> Generator[None, None, None]:
        """Render a stage through the dialect carrying its zone and its wall-clock "now"."""
        base = self._dialect
        self._dialect = base.zoned(zone=getattr(bundle, "time_zone", None), now=getattr(bundle, "now", None))
        try:
            yield
        finally:
            self._dialect = base

    @contextmanager
    def _stage_scope(self, relation: Optional[str]) -> Generator[None, None, None]:
        """One multi-stage statement's dep-registry frame; a non-root stage is also a split consumer."""
        self._gen_dep_stack.append({})
        if relation is not None:
            self._gen_split_consumers.append(relation)
        try:
            yield
        finally:
            if relation is not None:
                self._gen_split_consumers.pop()
            self._gen_dep_stack.pop()

    def _split_ast_ctes(
        self, parsed: exp.Select, *, root: bool = False,
    ) -> Tuple[List[CteEntry], exp.Select]:
        """Split a composed statement into (hoisted CTE entries, de-WITHed body).

        Each entry's ``depends_on`` comes from the top statement-scoped registry
        (declared at assembly time), re-keyed through the ``_base`` rename map so
        an edge onto a renamed base still resolves. The multi-stage ``root`` is the
        outermost consumer: its own top-level CTEs keep their names. Fails closed if
        one CTE name appears in two ``WITH`` nodes of the statement."""
        top = parsed.args.get("with_") if root else None
        with_nodes = list(parsed.find_all(exp.With))
        if not with_nodes:
            return [], parsed
        allocator = self._gen_allocator or self._new_allocator()
        captured = self._gen_dep_stack[-1] if self._gen_dep_stack else {}
        entries: List[CteEntry] = []
        seen: Set[str] = set()
        for with_node in with_nodes:
            rename = {} if with_node is top else self._uniquify_producer_base_ctes(
                with_node=with_node, allocator=allocator,
            )
            reverse = {new: old for old, new in rename.items()}
            for cte in with_node.expressions:
                name = cast(str, cte.alias_or_name)
                if name in seen:
                    raise ValueError(
                        f"CTE name {name!r} appears in two WITH nodes of one "
                        f"producer statement; cannot order it deterministically",
                    )
                seen.add(name)
                orig = reverse.get(name, name)
                deps = [rename.get(d, d) for d in captured.get(orig, ())]
                entries.append(cte_entry(cte=cte, name=name, depends_on=deps))
            with_node.pop()
        return entries, parsed

    def _split_root_ctes(
        self, parsed: exp.Select,
    ) -> Tuple[List[CteEntry], exp.Select]:
        """Split the multi-stage ROOT statement into (its CTE entries, de-WITHed body)."""
        return self._split_ast_ctes(parsed, root=True)

    def _split_top_ctes(self, parsed: exp.Select) -> Tuple[List[CteEntry], exp.Select]:
        """``parsed``'s top-level CTE entries, deps from the top registry, and its de-WITHed body."""
        with_node = parsed.args.get("with_")
        if with_node is None:
            return [], parsed
        captured = self._gen_dep_stack[-1] if self._gen_dep_stack else {}
        entries = [
            cte_entry(cte=cte, name=cte.alias_or_name, depends_on=list(captured.get(cte.alias_or_name, ())))
            for cte in with_node.expressions
        ]
        with_node.pop()
        return entries, parsed

    @staticmethod
    def _uniquify_producer_base_ctes(*, with_node, allocator) -> Dict[str, str]:  # NOSONAR(S3776) — one rename pass; the collect / table-ref / column-qualifier / cte-alias rewrites share the rename map.
        """Rename a hoisted producer's hardcoded base CTE(s) (``_base``/``base``),
        returning the ``{old: new}`` rename map so a caller can re-key declared deps."""
        parsed = with_node.parent
        rename: Dict[str, str] = {}
        for cte in with_node.expressions:
            name = cte.alias_or_name
            if name in ("_base", "base") and name not in rename:
                rename[name] = allocator.allocate_cte(name)
        if not rename:
            return rename
        # A nested windowed producer aliases its inline grain subquery _base, shadowing a same-named hoisted CTE; the
        # CTE rename must skip refs bound to the local subquery.
        shadow: Dict[str, set] = {name: set() for name in rename}
        for subq in parsed.find_all(exp.Subquery):
            if subq.alias in rename and subq.parent_select is not None:
                shadow[subq.alias].add(id(subq.parent_select))

        def _shadowed(node, name: str) -> bool:
            sel = node.parent_select
            return sel is not None and id(sel) in shadow[name]

        for tbl in parsed.find_all(exp.Table):
            ident = tbl.this
            if (
                isinstance(ident, exp.Identifier)
                and tbl.name in rename
                and tbl.args.get("db") is None
                and not _shadowed(tbl, tbl.name)
            ):
                tbl.set("this", exp.to_identifier(
                    rename[tbl.name], quoted=ident.quoted,
                ))
        for col in parsed.find_all(exp.Column):
            tref = col.args.get("table")
            if (
                isinstance(tref, exp.Identifier)
                and tref.name in rename
                and not _shadowed(col, tref.name)
            ):
                col.set("table", exp.to_identifier(
                    rename[tref.name], quoted=tref.quoted,
                ))
        for cte in with_node.expressions:
            alias = cte.args.get("alias")
            ident = alias.this if isinstance(alias, exp.TableAlias) else None
            if isinstance(ident, exp.Identifier) and ident.name in rename:
                alias.set("this", exp.to_identifier(
                    rename[ident.name], quoted=ident.quoted,
                ))
        return rename

    def _prepare_combined_regroup_attaches(  # NOSONAR(S3776) — one cohesive combined-attach render (producer CTE → placeholder env → join-back); the phases share local state and reads clearer inline.
        self, *, planned_query: PlannedQuery, bundle, source_relation, slot_by_key,
        stage_rows: Optional[_StageRows] = None,
    ):
        """Render each combined regroup producer as a ``_cm_*`` CTE."""
        ctes: List[Node] = []
        placeholder_to_cm: Dict[Any, AttachedValue] = {}
        placeholder_slot_ids: Set[str] = set()
        joinbacks: List[Tuple[str, List[_JoinbackPair]]] = []
        shift_specs: List[Tuple[str, List[Tuple[Any, str, Optional[DataType]]]]] = []
        reused_cte_names: List[str] = []
        allocator = self._gen_allocator or self._new_allocator()
        # A combined attach carries the RAW grain key while the host slot carries the desugared one.
        row_desugar_map = {
            sub.original_key: sub.placeholder
            for a in planned_query.regroup_attach_plans
            if a.attach_phase == "row"
            for sub in a.substitutions
        }
        for attach in planned_query.regroup_attach_plans:
            if attach.attach_phase != "combined":
                continue
            window_rows = self._window_rows(
                attach, stage_rows=stage_rows,
                host_key_of=lambda k: substitute_value_keys(key=k, mapping=row_desugar_map) if row_desugar_map else k,
            )
            # A producer already rendered in any scope of this generation reuses its CTE; checked before minting so no
            # _cm_ suffix is burned. One reading its stage's rows is that stage's own.
            rendered_map = self._gen_rendered_producers
            ident = (
                self._producer_identity(attach, window_rows=window_rows)
                if rendered_map is not None else None
            )
            rec = rendered_map.get(ident) if rendered_map is not None else None
            if rec is not None:
                cte_name, col_by_sid = rec
                reused_cte_names.append(cte_name)
                self._record_reuse_edges(cte_name)
            else:
                seed_key = attach.substitutions[0].original_key
                cte_name = cte_name_from_alias(
                    prefix="_cm_",
                    alias=self._canonical_cross_dataset_alias(
                        source_relation=source_relation, key=seed_key,
                    ) if isinstance(seed_key, AggregateKey) else attach.alias_hint,
                    allocator=allocator, dialect=self.dialect,
                    limit=self._dialect.max_identifier_bytes,
                )
                entries, col_by_sid = self._producer_ctes(
                    attach=attach, bundle=bundle, cte_name=cte_name, window_rows=window_rows,
                )
                ctes.extend(entries)
                if rendered_map is not None:
                    rendered_map[ident] = (cte_name, col_by_sid)
            for sub in attach.substitutions:
                agg_col = col_by_sid.get(sub.producer_slot_id)
                if agg_col is None:
                    raise RuntimeError(
                        f"Combined regroup producer is missing aggregate slot "
                        f"{sub.producer_slot_id!r}.",
                    )
                placeholder_to_cm[sub.placeholder] = AttachedValue(
                    cte_name=cte_name, field_name=agg_col, empty=self._empty_value_expr(sub.empty_value),
                )
                ph_slot = slot_by_key.get(sub.placeholder)
                if ph_slot is not None:
                    placeholder_slot_ids.add(ph_slot.id)
            pairs: List[_JoinbackPair] = []
            shift_pairs: List[Tuple[Any, str, Optional[DataType]]] = []
            producer_types = self._producer_slot_types(attach)
            for host_key, producer_slot_id in attach.join_pairs:
                grain_alias = col_by_sid.get(producer_slot_id)
                host_slot = slot_by_key.get(host_key)
                if host_slot is None and row_desugar_map:
                    host_slot = slot_by_key.get(
                        substitute_value_keys(key=host_key, mapping=row_desugar_map),
                    )
                if grain_alias is None or host_slot is None:
                    raise RuntimeError(
                        "Combined regroup attach is missing a host / producer "
                        "grain slot for its join-back.",
                    )
                host_alias = self._full_alias_for_slot(
                    slot=host_slot, source_relation=source_relation, alias_index={},
                )
                producer_type = producer_types.get(producer_slot_id)
                pairs.append((host_alias, grain_alias, producer_type, host_slot.key))
                shift_pairs.append((host_slot.key, grain_alias, producer_type))
            joinbacks.append((cte_name, pairs))
            shift_specs.append((cte_name, shift_pairs))
        return (
            ctes, placeholder_to_cm, placeholder_slot_ids, joinbacks, shift_specs,
            reused_cte_names,
        )

    @staticmethod
    def _producer_identity(attach, *, window_rows: Optional[_WindowRows]) -> Any:
        """A producer's reuse identity; one reading its stage's rows is that stage's own."""
        ident = regroup_producer_identity(attach)
        if window_rows is None:
            return ident
        return ident, window_rows.relation, frozenset(window_rows.columns.items())

    def _record_reuse_edges(self, shared_cte: str) -> None:
        """A reuse under an active producer split: every enclosing"""
        for consumer in self._gen_split_consumers:
            self._gen_reuse_deps.setdefault(consumer, set()).add(shared_cte)

    def _reuse_deps_of(self, cte_name: str) -> List[str]:
        return sorted(self._gen_reuse_deps.get(cte_name, ()))

    def _external_cte_names(self) -> frozenset:
        """Shared producer CTE names of this generation — legal dependency"""
        if not self._gen_rendered_producers:
            return frozenset()
        return frozenset(
            name for name, _ in self._gen_rendered_producers.values()
        )

    @staticmethod
    def _regroup_attach_identity(attach: RegroupAttachPlan):
        """Structural identity of a regroup attach's producer: the values it answers, its join, and the rows it reads
        (a field-position and a measure-position producer of one key read different rows)."""
        plan = attach.producer_plan
        mask_ids = {m.slot_id for m in plan.masks}
        masks = frozenset(
            s.key for s in plan.slots
            if s.id in mask_ids
        )
        return (
            frozenset(sub.original_key for sub in attach.substitutions),
            frozenset(host_key for host_key, _ in attach.join_pairs),
            masks,
            frozenset(k for group in plan.semi_join_filters for k in group.conjuncts),
        )

    def _prepare_regroup_attaches(  # NOSONAR(S3776) — one linear pass over the planned regroup producers (dedup → render → hoist); splitting would thread the CTE registry through every helper
        self, *, planned_query: PlannedQuery, bundle, dedup_producers=None,
        stage_rows: Optional[_StageRows] = None,
    ):
        """Render each regroup producer as a ``_cm_*`` CTE."""
        dedup_producers = dedup_producers or {}
        ctes: List[CteEntry] = []
        attached_env: Dict[Any, Expression] = {}
        join_specs: List[Tuple[str, List[Tuple[Any, str, Optional[DataType]]]]] = []
        reused_cte_names: List[str] = []
        allocator = self._gen_allocator or self._new_allocator()
        semi_join_only = _semi_join_only_attaches(planned_query)

        def _joined(
            attach: RegroupAttachPlan, *, cte_name: str, pairs: List[Tuple[Any, str, Optional[DataType]]],
            field_of: Callable[[RegroupSubstitution], str],
        ) -> None:
            """Read ``attach``'s answers from ``cte_name``; join it to this plan's rows unless only a semi-join reads
            it (that one joins it itself)."""
            grain = {sid: (col, t) for (_, sid), (_, col, t) in zip(attach.join_pairs, pairs)}
            for sub in attach.substitutions:
                value = AttachedValue(
                    cte_name=cte_name, field_name=field_of(sub), empty=self._empty_value_expr(sub.empty_value),
                )
                attached_env[sub.placeholder] = value.value()
                if isinstance(sub.placeholder, AttachedKey):
                    self._gen_attached_ctes[sub.placeholder.attach] = _AttachedCte(
                        cte_name=cte_name, answer=value, grain=grain,
                    )
            if _joins_plan_rows(attach, semi_join_only=semi_join_only):
                join_specs.append((cte_name, pairs))

        for attach in _row_attaches(planned_query):
            dedup = dedup_producers.get(self._regroup_attach_identity(attach))
            if dedup is not None:
                dedup_cte, okey_to_col, grain_pairs = dedup
                by_host = {hk: (hk, col, t) for hk, col, t in grain_pairs}
                _joined(attach, cte_name=dedup_cte, pairs=[by_host[hk] for hk, _ in attach.join_pairs],
                        field_of=lambda sub, cols=okey_to_col: cols[sub.original_key])
                reused_cte_names.append(dedup_cte)
                continue
            window_rows = self._window_rows(attach, stage_rows=stage_rows)
            rendered_map = self._gen_rendered_producers
            ident = (
                self._producer_identity(attach, window_rows=window_rows)
                if rendered_map is not None else None
            )
            rec = rendered_map.get(ident) if rendered_map is not None else None
            if rec is not None:
                shared_cte, col_by_sid = rec
                self._record_reuse_edges(shared_cte)
                producer_types = self._producer_slot_types(attach)
                _joined(attach, cte_name=shared_cte, pairs=[
                    (host_key, col_by_sid[producer_slot_id], producer_types.get(producer_slot_id))
                    for host_key, producer_slot_id in attach.join_pairs
                ], field_of=lambda sub, cols=col_by_sid: cols[sub.producer_slot_id])
                reused_cte_names.append(shared_cte)
                continue
            cte_name = cte_name_from_alias(
                prefix="_cm_", alias=attach.alias_hint, allocator=allocator,
                dialect=self.dialect, limit=self._dialect.max_identifier_bytes,
            )
            producer = attach.producer_plan
            relation = producer.source_relation
            sub_slots = {
                s.id: s
                for s in producer.slots
            }
            def _flat(slot) -> str:
                return flat_name(
                    self._full_alias_for_slot(slot=slot, source_relation=relation, alias_index={}),
                    strip_relation=relation,
                )

            self._gen_split_consumers.append(cte_name)
            try:
                producer_hoisted, producer_body = self._render_window_aware_split(
                    attach=attach, bundle=bundle, window_rows=window_rows,
                )
            finally:
                self._gen_split_consumers.pop()
            expected = [
                _flat(sub_slots[sid]) for sid in producer.projection
                if sid in sub_slots
            ]
            wrapped = build_flat_rename_wrapper(
                stage=cte_name, source_relation=relation, inner=producer_body,
                expected_columns=expected, dialect=self.dialect, population=None,
            )
            for h in producer_hoisted:
                ctes.append(Node(
                    name=h.name, phase="producer", query=h.query,
                    depends_on=[*h.depends_on, *self._reuse_deps_of(h.name)],
                ))
            exposed_by_sid = {sid: _flat(slot) for sid, slot in sub_slots.items()}
            ctes.append(Node(
                name=cte_name, phase="producer", query=wrapped,
                depends_on=[
                    *[h.name for h in producer_hoisted],
                    *([window_rows.relation] if window_rows else []),
                    *self._reuse_deps_of(cte_name),
                ],
                schema_by_slot={sid: [col] for sid, col in exposed_by_sid.items()},
            ))
            missing = next((sub.producer_slot_id for sub in attach.substitutions
                            if sub.producer_slot_id not in sub_slots), None)
            if missing is not None:
                raise RuntimeError(f"Regroup producer is missing aggregate slot {missing!r}.")
            pairs: List[Tuple[Any, str, Optional[DataType]]] = []
            for host_key, producer_slot_id in attach.join_pairs:
                grain_slot = sub_slots.get(producer_slot_id)
                if grain_slot is None:
                    raise RuntimeError(
                        f"Regroup producer is missing grain slot "
                        f"{producer_slot_id!r}.",
                    )
                pairs.append((host_key, _flat(grain_slot), grain_slot.type))
            _joined(attach, cte_name=cte_name, pairs=pairs,
                    field_of=lambda sub, cols=exposed_by_sid: cols[sub.producer_slot_id])
            if rendered_map is not None:
                rendered_map[ident] = (cte_name, exposed_by_sid)
        return ctes, attached_env, join_specs, reused_cte_names

    @staticmethod
    def _producer_slot_types(attach: Any) -> Dict[str, Optional[DataType]]:
        """Each producer slot's recorded type."""
        plan = attach.producer_plan
        return {
            s.id: s.type
            for s in plan.slots
        }

    def _grain_key(self, expr: Expression, *, key: Any) -> Expression:
        """What grouping, partitioning and join-backs read of grain member ``key``: an element set's list key."""
        return self._dialect.build_list_key(expr.copy()) if isinstance(key, ListSetKey) else expr

    def _keyed_pairs(
        self, pairs: Sequence[Tuple[Expression, Expression, Any]], *,
        right_types: Optional[Sequence[Optional[DataType]]] = None,
    ) -> List[GrainPair]:
        """Grain join-back operands ``(left, right, member key)`` typed by the key (``right_types``: the right
        side's own recorded types, where known), an element set read through its list key."""
        out: List[GrainPair] = []
        for i, (left, right, k) in enumerate(pairs):
            left_type = self._key_type(k)
            right_type = right_types[i] if right_types is not None and right_types[i] is not None else left_type
            out.append((self._grain_key(left, key=k), left_type, self._grain_key(right, key=k), right_type))
        return out

    def _key_type(self, key: Any) -> Optional[DataType]:
        """``key``'s type under the active root's column types."""
        if key is None:
            return None
        return value_type(key, field_type=self._current_field_types() or _no_field_type)

    def _field_types(self) -> FieldTypeFn:
        """The active root's column types; rendering a bucket outside a ``generate()`` call is a wiring bug."""
        field_type = self._current_field_types()
        if field_type is None:
            raise RuntimeError("A bucket rendered outside a generate() call has no column types.")
        return field_type

    def _grouped_display(self, expr: Expression, *, key: Any) -> Expression:
        """A grouped member's projection: its value, any one of its cell's where its key is another expression."""
        if not isinstance(key, ListSetKey) or self._dialect.build_list_key(expr) is expr:
            return expr.copy()
        return exp.AnyValue(this=expr.copy())

    def _full_alias_for_slot(
        self,
        *,
        slot,
        source_relation: str,
        alias_index: Dict[str, int],
    ) -> str:
        """Build the SQL public alias for one ``ValueSlot``."""
        return next_slot_result_key(
            slot=slot, alias_index=alias_index, source_relation=source_relation,
        )

    def _oriented_hop_chain(
        self, *, source_dataset: SlayerDataset, path, bundle: ResolvedSourceBundle,
    ) -> List[Tuple[OrientedRelationship, SlayerDataset]]:
        """``(OrientedRelationship, next_dataset)`` hops of a bound (possibly composed) relationship ``path``;
        ``UnknownReferenceError`` when it does not resolve, ``AmbiguousRelationshipPathError`` on an ambiguous hop."""
        datasets_by_name = bundle.datasets_by_name
        datasets_by_name.setdefault(source_dataset.name, source_dataset)
        chain = follow(root=source_dataset, path=tuple(path), datasets_by_name=datasets_by_name)
        if chain is None:
            raise UnknownReferenceError(
                name=".".join(map(display_token, path)),
                scope_kind="SQLGenerator",
                scope_summary=f"relationship paths from dataset {source_dataset.name!r}",
                suggestion="A joined path must follow declared relationships from the dataset it starts at.",
            )
        failed = next((e.to for e in chain if e.to in self._gen_splice_failures), None)
        if failed is not None:
            raise self._gen_splice_failures[failed]
        return [(edge, datasets_by_name[edge.to]) for edge in chain]

    def _build_from_and_joins(
        self,
        *,
        source_dataset: SlayerDataset,
        source_relation: str,
        joined_paths: List[KeyPath],
        bundle: ResolvedSourceBundle,
    ):
        """Build ``(from_expr, joins)`` for a base SELECT; a list child root reads its parent's own rows."""
        joins: List = []
        emitted_aliases: set = {source_relation}
        if source_dataset.list_of is not None:
            parent_name, field = source_dataset.list_of
            parent = bundle.datasets_by_name[parent_name]
            parent_alias = self._join_alias(root=source_relation, path=(field,))
            base_from = self._emit_relation(dataset=parent, alias=parent_alias, bundle=bundle)
            joins.append(self._list_join(
                parent=parent, field=field, parent_alias=parent_alias, alias=source_relation, bundle=bundle,
                positioned=any(map(is_list_position, source_dataset.fields)),
            ))
            emitted_aliases.add(parent_alias)
        else:
            base_from = self._emit_relation(dataset=source_dataset, alias=source_relation, bundle=bundle)
            windows = self._gen_population_windows[-1] if self._gen_population_windows else None
            if windows is not None and windows[0] == source_relation:
                base_from = self._population_window_layers(
                    base_from, layer=windows[1], dataset=source_dataset, alias=source_relation, bundle=bundle)
        for path in joined_paths:
            self._append_path_joins(joins=joins, emitted_aliases=emitted_aliases, source_dataset=source_dataset,
                                    source_relation=source_relation, path=path, bundle=bundle)
        return base_from, joins

    def _append_path_joins(
        self,
        *,
        joins: List,
        emitted_aliases: set,
        source_dataset: SlayerDataset,
        source_relation: str,
        path: KeyPath,
        bundle: ResolvedSourceBundle,
    ) -> None:
        """Append to ``joins`` each hop of ``path`` whose alias is not yet in ``emitted_aliases``."""
        chain = self._oriented_hop_chain(source_dataset=source_dataset, path=path, bundle=bundle)
        placed = _placed_chain(chain, root=source_dataset, path=tuple(path),
                               alias_at=self._join_alias_resolver(source_relation))
        for hop_idx, hop in enumerate(placed):
            if hop.alias not in emitted_aliases:
                joins.append(self._hop_join(hops=placed[: hop_idx + 1], bundle=bundle, native=True))
                emitted_aliases.add(hop.alias)

    def _joined_stage(self, planned: PlannedQuery, *, bundle) -> exp.Select:
        """A joined population's relation, or one alias's distinct rows of it (semantics Axiom 16)."""
        relation = planned.relation
        if isinstance(relation, PlannedAliasRelation):
            return self._alias_rows(relation)
        assert isinstance(relation, PlannedJoinedRelation)
        host = bundle.get_referenced_dataset(planned.source_relation)
        assert host is not None, planned.source_relation
        owners: Dict[str, str] = {}
        select = self._joined_tree(relation.tree, host=host, bundle=bundle, owners=owners)
        joints = dict(relation.joints)

        def column(name: str) -> Expression:
            if name not in joints:
                return _qualified(name, table=owners[name])
            return exp.Window(this=exp.DenseRank(), order=exp.Order(expressions=[
                exp.Ordered(this=_qualified(i, table=owners[i])) for i in joints[name]]))

        return select.select(*(exp.alias_(column(c.name), c.name, quoted=True) for c in host.fields), append=False)

    def _joined_tree(self, tree: JoinedTree, *, host: SlayerDataset, bundle, owners: Dict[str, str]) -> exp.Select:
        """``SELECT FROM`` the tree's operands joined left to right; ``owners`` maps each column to its relation. A
        ``FULL JOIN`` the dialect lacks runs as its two outer halves (``dialects/``)."""
        select = exp.Select().from_(self._joined_operand(tree.first, bundle=bundle, owners=owners))
        identities = [tree.first.columns.identity]
        for step in tree.steps:
            inner: Dict[str, str] = {}
            if isinstance(step.right, JoinedOperand) and step.right.unnest is not None:
                select = self._joined_list(select, operand=step.right, kind=step.type, condition=step.condition,
                                           host=host, bundle=bundle, owners=owners)
                identities.append(step.right.columns.identity)
                continue
            right, right_ids = self._joined_right(step.right, host=host, bundle=bundle, owners=inner)
            condition = None if step.condition is None else self._joined_condition(
                step.condition, host=host, bundle=bundle, owners={**owners, **inner})
            if step.type == "full" and condition is not None and self._dialect.emulates_full_join(
                    equality=_holds_equality(condition, right=set(inner.values()))):
                select = self._emulated_full(select, left=owners, right=right, right_owners=inner,
                                             condition=condition, identities=identities)
            else:
                side = {"left": "LEFT", "right": "RIGHT", "full": "FULL"}.get(step.type)
                kind = "CROSS" if step.type == "cross" else None
                select.append("joins", exp.Join(this=right, on=condition, side=side, kind=kind))
                owners.update(inner)
            identities.extend(right_ids)
        return select

    def _joined_right(self, right: JoinedOperand | JoinedTree, *, host: SlayerDataset, bundle,
                      owners: Dict[str, str]) -> Tuple[Expression, List[str]]:
        """A join's right side as a relation, its columns' owners in ``owners``, and its aliases' identities."""
        if isinstance(right, JoinedOperand):
            return self._joined_operand(right, bundle=bundle, owners=owners), [right.columns.identity]
        inner: Dict[str, str] = {}
        body = self._joined_tree(right, host=host, bundle=bundle, owners=inner)
        name = self._joined_alias("nested")
        body = body.select(*(exp.alias_(_qualified(c, table=t), c, quoted=True) for c, t in inner.items()),
                           append=False)
        owners.update(dict.fromkeys(inner, name))
        return (exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier(name))),
                [o.columns.identity for o in right.operands()])

    def _emulated_full(self, select: exp.Select, *, left: Dict[str, str], right: Expression,
                       right_owners: Dict[str, str], condition: Expression, identities: List[str]) -> exp.Select:
        """``L FULL JOIN R ON c`` as ``L LEFT JOIN R ON c`` and, unioned, the rows of ``R`` no row of ``L`` matches;
        ``left`` becomes the union's columns."""
        name = self._joined_alias("left")
        body = select.select(*(exp.alias_(_qualified(c, table=t), c, quoted=True) for c, t in left.items()),
                             append=False)
        left_rel = exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier(name)))
        on = condition.copy()
        for column in list(on.find_all(exp.Column)):  # NOSONAR(S7504) — materialised before in-place edits
            if column.name in left:
                column.set("table", exp.to_identifier(name))
        columns = [*(_qualified(c, table=name) for c in left), *(_qualified(c, table=t) for c, t in right_owners.items())]
        projected = [exp.alias_(c, c.name, quoted=True) for c in columns]
        matched = exp.Select().select(*projected).from_(left_rel).join(right, on=on, join_type="LEFT")
        unmatched = exp.Select().select(*(p.copy() for p in projected)).from_(right.copy()).join(
            left_rel.copy(), on=on.copy(), join_type="LEFT").where(exp.and_(*(
                exp.Is(this=_qualified(i, table=name), expression=exp.Null()) for i in identities)))
        union = exp.union(matched, unmatched, distinct=False)
        full = self._joined_alias("full")
        left.clear()
        left.update({c.name: full for c in columns})
        return exp.Select().from_(exp.Subquery(this=union, alias=exp.TableAlias(this=exp.to_identifier(full))))

    def _joined_list(self, select: exp.Select, *, operand: JoinedOperand, kind: str, condition: Optional[ValueKey],
                     host: SlayerDataset, bundle, owners: Dict[str, str]) -> exp.Select:
        """``select`` joined to a list operand's elements per row, each numbered once per statement; ``owners``
        becomes the wrapping relation's."""
        source = operand.unnest
        assert source is not None
        name = self._joined_alias(operand.alias)
        relation = self._dialect.list_relation(
            _qualified(source.values, table=owners[source.values]), alias=exp.to_identifier(name),
            element=source.element, leading=False, positioned=True)
        (field,) = operand.fields
        column = operand.columns.fields[field]
        value = exp.column(LIST_VALUE, table=name)
        position = exp.column(LIST_POSITION, table=name)
        on = None
        if condition is not None:
            on = self._joined_condition(condition, host=host, bundle=bundle, owners={**owners, column: name}).transform(
                lambda n: value.copy() if isinstance(n, exp.Column) and n.name == column and n.table == name else n)
        if relation.join_kind == "ARRAY":
            if kind == "left":
                raise UnsupportedJoinError(construct="a left join of an `unnest` list",
                                           database=self._dialect.database_name)
            select.append("joins", exp.Join(this=relation.relation, kind="ARRAY"))
            select = select.where(on) if on is not None else select
        else:
            select.append("joins", exp.Join(this=relation.relation, on=on, side="LEFT" if kind == "left" else None,
                                            kind="CROSS" if kind == "cross" else None))
        rank = exp.Window(this=exp.DenseRank(), order=exp.Order(expressions=[
            exp.Ordered(this=_qualified(source.parent, table=owners[source.parent])), exp.Ordered(this=position.copy())]))
        identity = exp.Case(ifs=[exp.If(this=exp.Not(this=exp.Is(this=position.copy(), expression=exp.Null())),
                                        true=rank)])
        nullable = self._dialect.joined_operand_column
        compound = self._dialect.compound_type(source.element, None)
        body = select.select(
            *(exp.alias_(_qualified(c, table=t), c, quoted=True) for c, t in owners.items()),
            exp.alias_(nullable(value, compound=compound), column, quoted=True),
            exp.alias_(nullable(identity), operand.columns.identity, quoted=True), append=False)
        wrap = self._joined_alias("list")
        owners.update(dict.fromkeys([*owners, column, operand.columns.identity], wrap))
        return exp.Select().from_(exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier(wrap))))

    def _joined_alias(self, what: str) -> str:
        allocator = self._gen_allocator or self._new_allocator()
        return allocator.allocate_cte(f"_j_{what}")

    def _joined_operand(self, operand: JoinedOperand, *, bundle, owners: Dict[str, str]) -> Expression:
        """One alias's rows: its operand through the relation door, each field a column, numbered by its identity."""
        dataset = bundle.get_referenced_dataset(operand.dataset)
        assert dataset is not None, operand.dataset
        rows = self._joined_alias("rows")
        frame = self._throwaway_frame(dataset=dataset, relation=rows, bundle=bundle)
        values: Dict[str, Expression] = {}
        for name in operand.fields:
            field = dataset.get_field(name)
            assert field is not None, (operand.dataset, name)
            values[name] = frame.resolve(
                FieldSqlKey(dataset=dataset.name, field_name=name) if field.needs_expansion else FieldKey(leaf=name))
        paths = _prefix_closed(frame.relationship_paths.as_list())
        base, joins = self._build_from_and_joins(source_dataset=dataset, source_relation=rows, joined_paths=paths,
                                                 bundle=bundle)
        keyed = [values[n] for n in operand.identity] or [
            values[n] for n in operand.fields if _orderable(dataset.get_field(n))]
        number = exp.DenseRank() if operand.identity else exp.RowNumber()
        identity = exp.Window(this=number, order=exp.Order(expressions=[exp.Ordered(this=v.copy()) for v in keyed]))
        nullable = self._dialect.joined_operand_column
        compound = {n: self._dialect.compound_type(f.datatype, f.db_type) for n in values
                    if (f := dataset.get_field(n)) is not None}
        body = _apply_joins(select=exp.Select().from_(base), joins=joins).select(
            *(exp.alias_(nullable(v, compound=compound[n]), operand.columns.fields[n], quoted=True)
              for n, v in values.items()),
            exp.alias_(nullable(identity), operand.columns.identity, quoted=True),
        )
        name = self._joined_alias(operand.alias)
        owners.update(dict.fromkeys([*(operand.columns.fields[n] for n in values), operand.columns.identity], name))
        return exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier(name)))

    def _joined_condition(self, condition: ValueKey, *, host: SlayerDataset, bundle,
                          owners: Dict[str, str]) -> Expression:
        """A join condition over the joined relation's fields, read from the relations holding them."""
        reading = self._joined_alias("on")
        frame = self._throwaway_frame(dataset=host, relation=reading, bundle=bundle)
        ctx = RenderContext(scope=frame, dialect=self._dialect)
        parts: List[Expression] = []
        for conjunct in split_top_level_and(condition):
            if isinstance(conjunct, ArithmeticKey) and conjunct.op == "is not distinct from":
                # A join's null-safe key, spelled as the dialect joins on one.
                left, right = (render_value_key(key=o, ctx=ctx) for o in conjunct.operands)
                parts.append(self._dialect.build_null_safe_eq(*bare_comparands(left, right)))
            else:
                rendered = render_value_key(key=conjunct, ctx=ctx)
                # A disjunct conjunct is parenthesised, or ``AND`` binds into it.
                parts.append(exp.Paren(this=rendered) if isinstance(rendered, exp.Or) else rendered)
        rendered = _conjunction(parts)
        assert rendered is not None
        for column in list(rendered.find_all(exp.Column)):  # NOSONAR(S7504) — materialised before in-place edits
            if column.table == reading:
                column.set("table", exp.to_identifier(owners[column.name]))
        return rendered

    @staticmethod
    def _alias_rows(relation: PlannedAliasRelation) -> exp.Select:
        """``SELECT DISTINCT`` one alias's (or an alias set's) columns of its joined relation, keyed by its identity,
        where it is present."""
        source = exp.Table(this=exp.to_identifier(relation.source), alias=exp.TableAlias(
            this=exp.to_identifier("_rows")))
        identity = _qualified(relation.identity, table="_rows")
        present = exp.or_(*(exp.Not(this=exp.Is(this=_qualified(p, table="_rows"), expression=exp.Null()))
                            for p in relation.present or (relation.identity,)))
        return exp.Select(distinct=exp.Distinct()).select(
            exp.alias_(identity.copy(), relation.key, quoted=True),
            *(exp.alias_(_qualified(c, table="_rows"), f, quoted=True) for c, f in relation.columns),
        ).from_(source).where(present)

    def _list_relation(
        self, *, parent: SlayerDataset, field: str, parent_alias: str, alias: str, bundle, leading: bool,
        positioned: bool = False,
    ):
        """``parent``'s list ``field`` (read at ``parent_alias``) as its element relation ``alias``."""
        col = parent.get_field(field)
        assert col is not None and col.datatype is DataType.ARRAY, (parent.name, field)
        frame = self._throwaway_frame(dataset=parent, relation=parent_alias, bundle=bundle)
        values = frame.resolve(
            FieldSqlKey(dataset=parent.name, field_name=field) if col.needs_expansion else FieldKey(leaf=field),
        )
        return self._dialect.list_relation(
            values, alias=exp.to_identifier(alias), element=col.element_type, leading=leading, positioned=positioned,
        )

    def _list_join(
        self, *, parent, field: str, parent_alias: str, alias: str, bundle, positioned: bool = False,
    ):
        relation = self._list_relation(
            parent=parent, field=field, parent_alias=parent_alias, alias=alias, bundle=bundle, leading=False,
            positioned=positioned,
        )
        return relation.relation, None, relation.join_kind

    def _join_key(
        self, *, field: DatasetField, dataset: SlayerDataset, alias: str, bundle, context: Context = VALUE,
        path: KeyPath = (),
    ) -> Expression:
        # Table qualifiers are internal aliases.
        derived = derived_key(field)
        if derived is not None:
            return self._computed_key(key=derived, dataset=dataset, alias=alias, bundle=bundle, context=context,
                                      path=path)
        key = exp.Column(this=field.column(self._dialect), table=exp.to_identifier(alias))
        return self._read(key, field=field, dataset=dataset, bundle=bundle, context=context, path=path)

    def _computed_key(
        self, *, key: DerivedKey, dataset: Optional[SlayerDataset], alias: str, bundle, context: Context = VALUE,
        path: KeyPath = (),
    ) -> Expression:
        """A derived relationship key read from ``alias``: a windowed field's materialised column, or a computed key's
        expression over ``alias``'s source columns, each a dataset's read through the read path."""
        if isinstance(key, WindowedKey):
            assert dataset is not None  # a windowed key is a field of the dataset read
            return exp.column(windowed_column(key.field, dataset=dataset), table=exp.to_identifier(alias))
        parsed = self._parse(key.text)
        for column in list(parsed.find_all(exp.Column)):  # NOSONAR(S7504) — materialised before in-place column.replace
            if not column.table:
                column.set("table", exp.to_identifier(alias))
                if dataset is None:
                    continue
                read = self._read(column.copy(), field=field_for_column(dataset, column.name), dataset=dataset,
                                  bundle=bundle, context=context, reads_naive=False, path=path)
                if column is parsed:
                    return read
                column.replace(read)
        return parsed

    def _hop_join(
        self, *, hops: Sequence[_PlacedHop], bundle, windows: Optional[AbstractSet[str]] = None,
        context: Context = VALUE, native: bool = False,
    ) -> Tuple[Expression, Optional[Expr], str]:
        """``(join_expr, on_expr, join_type)`` for the last of ``hops`` (the path up to it), its target materialising
        ``windows`` (every windowed field when ``None``); an unrelated product hop is crossed only under a product
        anchor (semantics 12.2), else fails closed. ``native`` admits the native as-of join."""
        hop = hops[-1]
        edge, prev_dataset, next_dataset = hop.edge, hop.source, hop.target
        current_alias, next_alias, path = hop.source_alias, hop.alias, hop.path
        if is_unrelated_edge(edge):
            if bundle.row_supply is not None and bundle.row_supply.product:
                return self._emit_relation(
                    dataset=next_dataset, alias=next_alias, bundle=bundle, windows=windows), None, "CROSS"
            raise ValueError(f"The product hop {edge.source_dataset} × {edge.to} cannot be joined.")
        if edge.product == "singleton":
            # The empty key: every row meets the singleton's one row, or NULLs when it has none.
            return self._emit_relation(
                dataset=next_dataset, alias=next_alias, bundle=bundle, windows=windows), _always(), "LEFT"
        if edge.lateral is not None:
            if next_dataset.list_of is None:
                raise ValueError(f"The hop from list child {prev_dataset.name!r} back to its parent is its own row.")
            return self._list_join(
                parent=prev_dataset, field=edge.lateral, parent_alias=current_alias, alias=next_alias, bundle=bundle,
            )
        join_on_parts = [
            _key_equality(
                self._spine_side(self._join_key(field=src_col, dataset=prev_dataset, alias=current_alias, bundle=bundle,
                                                context=context, path=path[:-1]), dataset=prev_dataset, field=src_col,
                                 other=next_dataset),
                self._spine_side(self._join_key(field=tgt_col, dataset=next_dataset, alias=next_alias, bundle=bundle,
                                                context=context, path=path), dataset=next_dataset, field=tgt_col,
                                 other=prev_dataset),
            )
            for src_col, tgt_col in relationship_key_fields(
                edge=edge, source=prev_dataset, target=next_dataset,
            )
        ]
        if edge.condition is not None:
            return self._conditioned_join(hops=hops, bundle=bundle, windows=windows, context=context,
                                          pairs=join_on_parts, native=native)
        join_expr = self._emit_relation(dataset=next_dataset, alias=next_alias, bundle=bundle, windows=windows)
        if not join_on_parts:
            return join_expr, None, "CROSS"  # the population's product with its spine
        if provably_to_one(edge=edge, target_dataset=next_dataset) and not trusted_to_one(
                edge=edge, target_dataset=next_dataset):
            mark_untrusted(join_expr)
        on_expr = exp.and_(*join_on_parts) if len(join_on_parts) > 1 else join_on_parts[0]
        # Root-relative join type: LEFT keeps the querying root whole in the traversal
        # direction, INNER is symmetric; RIGHT is never emitted.
        return join_expr, on_expr, edge.join_type.value.upper()

    def _hop_condition(self, hops: Sequence[_PlacedHop], *, bundle, context: Context = VALUE) -> RenderedCondition:
        """The last of ``hops``'s condition read at its two aliases, its ``as_of()`` the instant the nearest earlier
        interval hop among ``hops`` binds (``queries/carried-instants``); one that failed its checks when resolved for
        the datasource is refused (the query-time backstop of the save-time checks)."""
        hop = hops[-1]

        def reader(dataset: SlayerDataset, alias: str, at: KeyPath) -> Callable[[DatasetField], Expression]:
            return lambda field: self._join_key(field=field, dataset=dataset, alias=alias, bundle=bundle,
                                                context=context, path=at)

        sources = instant_sources(chain=[h.edge for h in hops], root=hops[0].source,
                                  datasets_by_name=bundle.datasets_by_name)
        source = sources[-1]
        carried = None if source is None else self._hop_condition(
            hops[: source + 1], bundle=bundle, context=context).instant()
        return rendered_condition(
            edge=hop.edge, dialect=self._dialect, carried=carried,
            source=HopSide(dataset=hop.source, alias=hop.source_alias,
                           read=reader(hop.source, hop.source_alias, hop.path[:-1])),
            target=HopSide(dataset=hop.target, alias=hop.alias, read=reader(hop.target, hop.alias, hop.path)))

    def _native_asof_applies(self, *, edge: OrientedRelationship, rendered: RenderedCondition,
                             pairs: Sequence[Expression]) -> bool:
        """A pure as-of hop on a database with a native as-of join (sql/conditioned-joins)."""
        interval = rendered.interval
        spelling = self._dialect.native_asof
        return (interval is not None and spelling is not None and _NATIVE_ASOF.get() and edge.forward
                and interval.as_of_key and interval.pure and not interval.constant and not rendered.native
                and (bool(pairs) or not self._dialect.native_asof_needs_pairs)
                and (edge.join_type is JoinType.LEFT or spelling == "join_type"))

    def _conditioned_join(
        self, *, hops: Sequence[_PlacedHop], bundle, windows: Optional[AbstractSet[str]], context: Context,
        pairs: Sequence[Expression], native: bool,
    ) -> Tuple[Expression, Optional[Expr], str]:
        """A conditioned hop: one join on its pairs and condition, its target materialising the windows the condition
        reads beside ``windows``; or, for a pure as-of hop where admitted, the native as-of join reading no windowed
        end."""
        edge, next_dataset, next_alias = hops[-1].edge, hops[-1].target, hops[-1].alias
        rendered = self._hop_condition(hops, bundle=bundle, context=context)
        keyless = not pairs
        match = native_match(rendered, target=next_dataset, dialect=self._dialect) if (
            native and self._native_asof_applies(edge=edge, rendered=rendered, pairs=pairs)) else None
        if match is not None:
            interval = rendered.interval
            assert interval is not None
            end = interval.range_key.end
            demand = {f.name for f in next_dataset.fields if f.windowed} if windows is None else set(windows)
            relation = self._emit_relation(dataset=next_dataset, alias=next_alias, bundle=bundle,
                                           windows=demand - {end} | _windows_read(match, dataset=next_dataset,
                                                                                    alias=next_alias))
            relation.meta[_NATIVE_ASOF_END] = (next_alias, windowed_column(end, dataset=next_dataset))
            left = edge.join_type is JoinType.LEFT
            if self._dialect.native_asof == "match_condition":
                on = _conjunction(pairs)
                join = exp.Join(this=relation, on=on, method="ASOF", match_condition=stamp_conditioned(
                    match, edge=edge, keyless=keyless))
                return join, None, "JOINED"
            on = stamp_conditioned(exp.and_(*pairs, match), edge=edge, keyless=keyless)
            return relation, on, "ASOF LEFT" if left else "ASOF"
        condition = rendered.tree if rendered.native else bounded_condition(
            rendered, target=next_dataset, alias=next_alias, dialect=self._dialect)
        relation = self._emit_relation(dataset=next_dataset, alias=next_alias, bundle=bundle, windows=None if (
            windows is None) else set(windows) | _windows_read(condition, dataset=next_dataset, alias=next_alias))
        if provably_to_one(edge=edge, target_dataset=next_dataset) and not trusted_to_one(
                edge=edge, target_dataset=next_dataset):
            mark_untrusted(relation)
        parts = [*pairs, exp.Paren(this=condition) if isinstance(condition, exp.Or) else condition]
        on = stamp_conditioned(exp.and_(*parts) if len(parts) > 1 else parts[0], edge=edge, keyless=keyless)
        return relation, on, edge.join_type.value.upper()

    def _outer_hops(
        self, *, path: KeyPath, in_group: AbstractSet[KeyPath], source_dataset: SlayerDataset,
        alias_at: Callable[[KeyPath], str], bundle,
    ) -> List[_PlacedHop]:
        """The hops of ``path`` above a semi-join group, at the outer query's aliases."""
        prefix = next((path[:i] for i in range(len(path)) if path[: i + 1] in in_group), path)
        placed: List[_PlacedHop] = []
        source = source_dataset
        chain = self._oriented_hop_chain(source_dataset=source_dataset, path=prefix, bundle=bundle) if prefix else []
        for i, (edge, target) in enumerate(chain):
            placed.append(_PlacedHop(edge=edge, source=source, target=target, source_alias=alias_at(prefix[:i]),
                                     alias=alias_at(prefix[: i + 1]), path=prefix[: i + 1]))
            source = target
        return placed

    def _semi_join_condition(
        self, *, hop: SemiJoinHop, hops: Sequence[SemiJoinHop], alias_at: Callable[[KeyPath], str],
        dataset_at: Callable[[str], Optional[SlayerDataset]], bundle, context: Context = VALUE,
        outer: Callable[[KeyPath], List[_PlacedHop]] = lambda path: [],
    ) -> Expr:
        """A conditioned semi-join hop's condition, read at its parent node's alias and its own; its ``as_of()`` reads
        the instant of its nearest interval ancestor among ``hops`` and the ``outer`` hops above them."""
        path = tuple(hop.node_path)
        ancestry = sorted((h for h in hops if h.edge is not None and path[: len(h.node_path)] == tuple(h.node_path)),
                          key=lambda h: len(h.node_path))
        above = outer(path)
        placed: List[_PlacedHop] = [h for h in above if h.edge.condition is not None]
        above_at = {h.alias: h.target for h in above}
        for node in ancestry:
            assert node.edge is not None
            parent_alias, alias = alias_at(tuple(node.node_path[:-1])), alias_at(tuple(node.node_path))
            source, target = dataset_at(parent_alias) or above_at.get(parent_alias), dataset_at(alias)
            assert source is not None and target is not None, (parent_alias, alias)
            placed.append(_PlacedHop(edge=node.edge, source=source, target=target, source_alias=parent_alias,
                                     alias=alias))
        rendered = self._hop_condition(placed, bundle=bundle, context=context)
        last = placed[-1]
        condition = rendered.tree if rendered.native else bounded_condition(
            rendered, target=last.target, alias=last.alias, dialect=self._dialect)
        return stamp_conditioned(exp.Paren(this=condition) if isinstance(condition, exp.Or) else condition,
                                 edge=last.edge, keyless=not hop.join_pairs)

    def _spine_side(self, key: Expression, *, dataset: SlayerDataset, field: DatasetField,
                    other: SlayerDataset) -> Expression:
        """A dataset's key on its hop to the spine, as the series bucket containing it (one row per bucket)."""
        if is_spine(dataset) or not is_spine(other) or not self._gen_spines:
            return key
        granularity = self._gen_spines[-1].granularity
        if granularity == TimeGranularity.DAY and field.datatype is DataType.DATE:
            return key
        # Bucketed as the series is: a timestamp.
        instant = key if field.datatype is DataType.DATETIME else _wrap_cast_for_type(
            dialect=self._dialect, expr=key, dt=self._dialect.declared_cast_type(DataType.DATETIME))
        return self._dialect.build_bucket(col_expr=instant, granularity=granularity, operand=DataType.DATETIME)

    def _rank_family_window(
        self, *, fn: Expression, metric: Expression, partition_by: Iterable[Expression], descending: bool,
        later: Sequence[Expression] = (), ties: Sequence[Expression] = (),
    ) -> Expression:
        """``CASE WHEN v IS NULL THEN NULL ELSE fn OVER (PARTITION BY …, <v-is-null flag> ORDER BY v, <later>) END``: NULL
        first-key rows rank NULL, outside the others' window; ``later`` are the later sort keys' order items."""
        null_flag = exp.Case(
            ifs=[exp.If(this=exp.Is(this=metric.copy(), expression=exp.Null()), true=exp.Literal.number(1))],
            default=exp.Literal.number(0),
        )
        window = exp.Window(
            this=fn,
            partition_by=[*(c.copy() for c in partition_by), null_flag],
            order=exp.Order(expressions=[self._window_ordered(metric.copy(), descending=descending),
                                         *(o.copy() for o in later),
                                         *(self._window_ordered(t.copy()) for t in ties)]),
        )
        return exp.Case(
            ifs=[exp.If(this=exp.Is(this=metric.copy(), expression=exp.Null()), true=exp.Null())],
            default=window,
        )

    def _window_ordered(self, col: Expression, *, descending: bool = False) -> exp.Ordered:
        """One ``ORDER BY`` term INSIDE an ``OVER (…)`` clause."""
        args: Dict[str, Any] = {
            "this": col,
            "nulls_first": self._dialect.native_nulls_first(
                descending=descending,
            ),
        }
        if descending:
            args["desc"] = True
        return exp.Ordered(**args)

    @staticmethod
    def _transform_grain_slot_ids(*, planned_query, slots_by_id, axis: object = None) -> List[str]:
        """The transform auto-grain: every grain dimension, and every grain time dimension off the axis's field."""
        axis_field = axis.source if isinstance(axis, TimeTruncKey) else None
        combined_placeholders = {
            sub.placeholder
            for plan in planned_query.regroup_attach_plans
            if plan.attach_phase == "combined"
            for sub in plan.substitutions
        }
        return [
            sid for sid in planned_query.grain or ()
            if (slot := slots_by_id.get(sid)) is not None and slot.phase == Phase.ROW
            and slot.key not in combined_placeholders
            and SQLGenerator._in_transform_grain(slot=slot, axis_field=axis_field)
        ]

    @staticmethod
    def _in_transform_grain(*, slot, axis_field: object) -> bool:
        """A row slot's grain membership: a dimension, or a time dimension off the axis's field."""
        key = slot.key
        if isinstance(key, TimeTruncKey):
            return axis_field is not None and key.source != axis_field
        return isinstance(key, (FieldKey, FieldSqlKey, AttachedKey)) or slot.is_dimension

    def _render_window_transform_sql(  # NOSONAR(S3776) — one per-op dispatch over the window-transform vocabulary, sharing the resolved metric / frame / partition state every arm reads. Each arm is one line; splitting the dispatch scatters that state without simplifying it.
        self,
        *,
        slot,
        slots_by_id: Dict[str, Any],
        slot_id_by_key: Dict[Any, str],
        available_alias_by_slot_id: Dict[str, str],
        planned_query,
    ) -> Expression:
        """Render one window-transform slot as an ``OVER()`` expression."""

        key = slot.key
        if isinstance(key, WindowKey):
            # Its operands and keys are the cells' columns below; the window runs over them as written.
            return render_value_key(key=key, ctx=self._alias_render_ctx(
                slot_id_by_key=slot_id_by_key, available_alias_by_slot_id=available_alias_by_slot_id))
        if not isinstance(key, TransformKey):
            raise ValueError(
                f"_render_window_transform_sql expected TransformKey, "
                f"got {type(key).__name__}",
            )

        render_ctx = self._alias_render_ctx(
            slot_id_by_key=slot_id_by_key, available_alias_by_slot_id=available_alias_by_slot_id,
        )
        metric = render_value_key(key=key.input, ctx=render_ctx)
        # A later sort key's NULL sorts as the largest value (Ossie's default placement).
        later = [
            item for o, desc in zip(key.order, key.descending[1:], strict=True)
            for item in self._dialect.window_order_item(
                render_value_key(key=o, ctx=render_ctx), descending=desc, nulls_first=desc, range_frame=False,
                range_offset=False, label=key_display(o),
            )
        ]

        time_col: Optional[Expression] = None
        if key.time_key is not None:
            tk_sid = slot_id_by_key.get(key.time_key)
            if tk_sid is None or tk_sid not in available_alias_by_slot_id:
                raise RuntimeError(
                    f"transform time_key not materialised: "
                    f"slot id={slot.id!r}, op={key.op!r}, "
                    f"time_key={key.time_key!r}.",
                )
            time_col = exp.column(
                available_alias_by_slot_id[tk_sid], quoted=True,
            )

        # Explicit partition_keys win; otherwise auto-partition by query dimension slots (FieldKey row-phase), never
        # TimeTruncKey.
        partition_members: list[Tuple[str, Any]] = []
        if key.partition_keys:
            for pk in sorted(
                key.partition_keys, key=lambda k: repr(k),
            ):
                pk_sid = slot_id_by_key.get(pk)
                if pk_sid is None or pk_sid not in available_alias_by_slot_id:
                    raise RuntimeError(
                        f"transform partition_key not materialised: "
                        f"slot id={slot.id!r}, op={key.op!r}, "
                        f"partition_key={pk!r}.",
                    )
                partition_members.append((available_alias_by_slot_id[pk_sid], pk))
        elif key.op not in RANK_FAMILY_TRANSFORMS:
            for sid in self._transform_grain_slot_ids(
                planned_query=planned_query, slots_by_id=slots_by_id, axis=key.time_key,
            ):
                alias = available_alias_by_slot_id.get(sid)
                if alias is not None:
                    partition_members.append((alias, slots_by_id[sid].key))

        partition_by = [self._grain_key(exp.column(a, quoted=True), key=k) for a, k in partition_members]

        def _over(
            fn: Expression,
            *,
            order: Optional[exp.Order] = None,
            spec: Optional[exp.WindowSpec] = None,
        ) -> exp.Window:
            """``fn OVER (PARTITION BY … ORDER BY … <frame>)``."""
            args: Dict[str, Any] = {"this": fn}
            if partition_by:
                args["partition_by"] = [c.copy() for c in partition_by]
            if order is not None:
                args["order"] = order
            if spec is not None:
                args["spec"] = spec
            return exp.Window(**args)

        # A NULL time bucket has no position on the axis (Axiom 11.3): a series of its own.
        null_bucket = (
            exp.Case(ifs=[exp.If(this=exp.Is(this=time_col.copy(), expression=exp.Null()),
                                 true=exp.Literal.number(1))], default=exp.Literal.number(0))
            if time_col is not None else None
        )
        if null_bucket is not None and key.op in _ROW_STEP_TRANSFORMS:
            partition_by = [*partition_by, null_bucket]
        time_order = (
            exp.Order(expressions=[self._window_ordered(time_col.copy())])
            if time_col is not None
            else None
        )
        kwarg_map = dict(key.kwargs)
        op = key.op

        def _normalise_periods(raw: Any, *, kw: str = "periods") -> int:
            """Reject bool / non-integral periods; accept int / integral"""
            if isinstance(raw, bool):
                raise ValueError(
                    f"transform {op!r} kwarg {kw!r} must be an integer; "
                    f"got bool {raw!r}.",
                )
            if isinstance(raw, int):
                return int(raw)
            if isinstance(raw, Decimal):
                if raw != raw.to_integral_value():
                    raise ValueError(
                        f"transform {op!r} kwarg {kw!r} must be an "
                        f"integer; got {raw!r}.",
                    )
                return int(raw)
            raise ValueError(
                f"transform {op!r} kwarg {kw!r} must be an integer; "
                f"got {type(raw).__name__} {raw!r}.",
            )

        if op == "cumsum":
            return _over(self._dialect.build_sum(metric, data_type=slot.type), order=time_order)
        if op == "lag":
            n = abs(_normalise_periods(kwarg_map.get("periods", 1)))
            return _over(
                exp.Lag(this=metric, offset=exp.Literal.number(n)),
                order=time_order,
            )
        if op == "lead":
            n = abs(_normalise_periods(kwarg_map.get("periods", 1)))
            return _over(
                exp.Lead(this=metric, offset=exp.Literal.number(n)),
                order=time_order,
            )
        if op == "ntile":
            # Route through the shared normaliser (like lag/lead) so bool is rejected and a non-integral Decimal raises
            # rather than truncating; render-side defense.
            n = _normalise_periods(raw=kwarg_map.get("n"), kw="n")
            if n <= 0:
                raise ValueError(
                    f"ntile requires a positive integer n, got {n!r}",
                )
            # ntile splits ties: ordered by the cell too, so a cell's tile never depends on the plan.
            return self._rank_family_window(
                fn=exp.Ntile(this=exp.Literal.number(n)), metric=metric,
                partition_by=partition_by, descending=key.descending[0], later=later,
                ties=[exp.column(available_alias_by_slot_id[sid], quoted=True) for sid in planned_query.grain or ()
                      if sid in available_alias_by_slot_id and slots_by_id[sid].phase == Phase.ROW],
            )
        if op in _RANK_WINDOW_FNS:
            return self._rank_family_window(
                fn=_RANK_WINDOW_FNS[op](), metric=metric, partition_by=partition_by,
                descending=key.descending[0], later=later,
            )
        # Total-dispatch backstop: the 7 window ops above exhaust the vocabulary
        # minus the desugared change/change_pct and the two dedicated emitters.
        raise NotImplementedError(
            f"window-transform dispatch has no arm for op {op!r}.",
        )

    def _render_post_phase_filter_conditions(  # NOSONAR(S3776) — one cohesive walk of every POST-phase filter producing the outer-WHERE conditions: per-filter slot-id lookup, expr rebuild (Compare / BoolOp / UnaryOp / scalar wraps), alias resolution. Splitting hides the shared registry / alias-map state both wrap-CTE and outer-WHERE emission depend on.
        self,
        *,
        planned_query,
        slot_id_by_key: Dict[Any, str],
        available_alias_by_slot_id: Dict[str, str],
    ) -> List[Expression]:  # pyright: ignore[reportPrivateImportUsage]
        """Each POST-phase lowered mask as a grouped conjunct over the chain's carried aliases."""

        out: List[Expression] = []
        for fp in _lower_positions(planned_query).filters:
            if fp.phase != Phase.POST:
                continue
            rendered = render_value_key(
                key=fp.expression.value_key,
                ctx=self._alias_render_ctx(
                    slot_id_by_key=slot_id_by_key,
                    available_alias_by_slot_id=available_alias_by_slot_id,
                ),
            )
            out.append(_grouped(rendered))
        return out

    def _planned_order_terms(
        self,
        *,
        planned_query,
        slots_by_id: Dict[str, Any],
        available_alias_by_slot_id: Dict[str, str],
    ) -> List[exp.Ordered]:
        """ORDER BY terms for a plan whose sort keys resolve to CTE-chain"""
        env = OrderEnv.uniform(
            {
                sid: exp.column(alias, quoted=True)
                for sid, alias in available_alias_by_slot_id.items()
                if sid in slots_by_id
            },
            dialect=self._dialect,
        )
        return [
            term for entry in _lower_positions(planned_query).order
            for term in resolve_order_term(entry=entry, env=env)
        ]

    def _shifted_producer_cte(
        self, *, slot, chain: ChainState, render: RenderState, cte_name_alias: str,
    ) -> Tuple[str, str, List[Tuple[str, str]]]:
        """The slot's shifted relation: its shifted producer, rendered once per identity
        (a base producer it interns with is read as is)."""
        planned_query: PlannedQuery = render.planned_query
        attach = next(
            (a for a in planned_query.regroup_attach_plans
             if a.attach_phase == "shifted" and a.shift_of == slot.id),
            None,
        )
        if attach is None:
            raise RuntimeError(
                f"time_shift slot {slot.id!r} has no shifted producer attach.",
            )
        rendered_map = self._gen_rendered_producers
        ident = regroup_producer_identity(attach)
        rec = rendered_map.get(ident) if rendered_map is not None else None
        if rec is not None:
            cte_name, col_by_sid = rec
            self._record_reuse_edges(cte_name)
        else:
            cte_name = cte_name_from_alias(
                prefix="shifted_", alias=cte_name_alias,
                allocator=chain.cte_allocator, dialect=self.dialect,
                limit=self._dialect.max_identifier_bytes,
            )
            entries, col_by_sid = self._producer_ctes(
                attach=attach, bundle=render.bundle, cte_name=cte_name,
            )
            chain.ctes.extend(entries)
            if rendered_map is not None:
                rendered_map[ident] = (cte_name, col_by_sid)
        pairs: List[Tuple[str, str]] = []
        for host_key, producer_sid in attach.join_pairs:
            host_sid = chain.slot_id_by_key.get(host_key)
            host_alias = (
                chain.available_alias_by_slot_id.get(host_sid)
                if host_sid is not None else None
            )
            if host_alias is None or producer_sid not in col_by_sid:
                raise RuntimeError(
                    f"time_shift slot {slot.id!r}: shifted join-back grain member "
                    f"{host_key!r} is not materialised.",
                )
            pairs.append((host_alias, col_by_sid[producer_sid]))
        assert attach.answer_slot_id is not None
        return cte_name, col_by_sid[attach.answer_slot_id], pairs

    def _producer_ctes(
        self, *, attach, bundle, cte_name: str, window_rows: Optional[_WindowRows] = None,
    ) -> Tuple[List[Node], Dict[str, str]]:
        """Render ``attach``'s producer as ``cte_name`` after its hoisted CTEs, and map
        each producer slot id to its output column (sql P6: declared edges only)."""
        producer = attach.producer_plan
        self._gen_split_consumers.append(cte_name)
        try:
            hoisted, body = self._render_window_aware_split(attach=attach, bundle=bundle, window_rows=window_rows)
        finally:
            self._gen_split_consumers.pop()
        entries: List[Node] = [
            Node(name=h.name, phase="producer", query=h.query,
                 depends_on=[*h.depends_on, *self._reuse_deps_of(h.name)])
            for h in hoisted
        ]
        col_by_sid = {
            s.id: self._full_alias_for_slot(
                slot=s, source_relation=producer.source_relation, alias_index={},
            )
            for s in producer.slots
        }
        if isinstance(attach.kernel, SingleValueProducerKernel):
            body = self._single_valued(body, columns=[col_by_sid[sid] for sid in producer.projection],
                                       values={col_by_sid[sid] for sid in attach.kernel.value_slot_ids})
        entries.append(Node(
            name=cte_name, phase="producer", query=body,
            depends_on=[*[h.name for h in hoisted], *([window_rows.relation] if window_rows else []),
                        *self._reuse_deps_of(cte_name)],
        ))
        return entries, col_by_sid

    def _single_valued(self, body: exp.Select, *, columns: Sequence[str], values: AbstractSet[str]) -> exp.Select:
        """``body`` as one row per tuple of its non-``values`` columns, each of ``values`` NULL where the tuple holds
        several rows; a ``Decimal`` value stays carried as the dialect carries one."""
        keys = [c for c in columns if c not in values]
        carried = {s.alias_or_name for s in body.selects
                   if isinstance(read := s.unalias(), Expression) and self._dialect.carries_decimal(read)}
        rows = exp.Subquery(this=body, alias=exp.TableAlias(this=exp.to_identifier("_v")))
        single = exp.EQ(this=exp.Count(this=exp.Star()), expression=exp.Literal.number(1))

        def value(c: str) -> Expression:
            read = exp.Case(ifs=[exp.If(this=single.copy(), true=exp.AnyValue(this=relation_column(c, relation="_v")))])
            return self._dialect.carry_decimal(read) if c in carried else read

        return exp.Select().select(
            *(relation_column(c, relation="_v").as_(c, quoted=True) for c in keys),
            *(value(c).as_(c, quoted=True) for c in columns if c in values),
        ).from_(rows).group_by(*(relation_column(c, relation="_v") for c in keys))

    def _render_window_aware_split(
        self, *, attach, bundle, window_rows: Optional[_WindowRows],
    ) -> Tuple[List[CteEntry], exp.Select]:
        """``attach``'s producer split, a windowed one reading ``window_rows`` as its cells."""
        self._gen_window_rows = window_rows
        try:
            return self._render_producer_split(
                producer=attach.producer_plan,
                bundle=self._producer_render_bundle(attach=attach, bundle=bundle),
                kernel=attach.kernel,
            )
        finally:
            self._gen_window_rows = None

    def _emit_time_shift_ctes_for_planned(
        self,
        *,
        slot,
        chain: ChainState,
        render: RenderState,
        chain_tail: str,
    ) -> str:
        """Emit the shifted relation + ``sjoin_<alias>`` for one ``time_shift`` slot:
        each row reads the relation at the bucket containing ``bucket + offset``."""
        key = slot.key
        if not isinstance(key, TransformKey) or key.op != "time_shift":
            raise ValueError(
                f"expected time_shift TransformKey, got "
                f"{type(key).__name__} (op={getattr(key, 'op', None)!r})",
            )
        time_key = key.time_key
        if not isinstance(time_key, TimeTruncKey):
            raise ValueError(
                f"time_shift requires a TimeTruncKey time_key; got "
                f"{type(time_key).__name__} (slot id={slot.id!r}).",
            )
        periods, shift_gran = shift_offset_of(key)
        # Explicit granularity else the bucket's: a year shift over month buckets is YoY.
        shift_granularity = shift_gran or time_key.granularity
        time_sid = chain.slot_id_by_key.get(time_key)
        time_alias = (
            chain.available_alias_by_slot_id.get(time_sid)
            if time_sid is not None else None
        )
        if time_alias is None:
            raise RuntimeError(
                f"time_shift time_key not materialised in base CTE: "
                f"slot id={slot.id!r}, time_key={time_key!r}.",
            )
        # A hidden inner slot's declared_name repeats across offsets; allocate a unique alias.
        slot_aliases: List[str] = (
            list(slot.public_aliases) if slot.public_aliases
            else [chain.cte_allocator.allocate_cte(slot.declared_name)]
        )
        shifted_cte_name, value_alias, pairs = self._shifted_producer_cte(
            slot=slot, chain=chain, render=render, cte_name_alias=slot_aliases[0],
        )

        # Consumer-side lookup: total even when the calendar shift is many-to-one.
        time_type = self._bucket_type(time_key)
        lookup_expr, lookup_type = self._calendar_offset_bucket(
            bucket_expr=grain_alias_field(alias=time_alias, table=chain_tail), bucket_type=time_type,
            periods=periods, shift_granularity=shift_granularity,
            bucket_granularity=time_key.granularity,
        )
        key_by_alias = {chain.available_alias_by_slot_id.get(sid): k for k, sid in chain.slot_id_by_key.items()}
        sjoin_on = build_grain_joinback_condition(
            pairs=[
                (
                    lookup_expr, lookup_type,
                    grain_alias_field(alias=shifted, table=shifted_cte_name), time_type,
                ) if host == time_alias else self._keyed_pairs([(
                    grain_alias_field(alias=host, table=chain_tail),
                    grain_alias_field(alias=shifted, table=shifted_cte_name),
                    key_by_alias.get(host),
                )])[0]
                for host, shifted in pairs
            ],
            dialect=self._dialect,
        )
        source_relation = chain.source_relation
        slot_full_aliases = [result_key_from_alias(source_relation=source_relation, alias=a) for a in slot_aliases]
        sjoin_select = exp.Select().select(
            *[grain_alias_field(alias=a, table=chain_tail)
              for a in self._carry_aliases_in_plan_order(chain.aliases_by_slot_id)],
            *[grain_alias_field(alias=value_alias, table=shifted_cte_name).as_(
                full, quoted=True) for full in slot_full_aliases],
        ).from_(chain_tail).join(shifted_cte_name, on=sjoin_on, join_type="LEFT")
        sjoin_cte_name = cte_name_from_alias(
            prefix="sjoin_", alias=slot_aliases[0], allocator=chain.cte_allocator,
            dialect=self.dialect, limit=self._dialect.max_identifier_bytes,
        )
        chain.ctes.append(CteEntry(
            name=sjoin_cte_name, query=sjoin_select,
            depends_on=[chain_tail, shifted_cte_name],
        ))
        chain.aliases_by_slot_id.setdefault(slot.id, []).extend(slot_full_aliases)
        chain.available_alias_by_slot_id.setdefault(slot.id, slot_full_aliases[0])
        return sjoin_cte_name

    def _emit_consecutive_periods_ctes_for_planned(  # NOSONAR(S3776) — one cohesive per-slot consecutive_periods emission: predicate-shape decision, unique hidden alias plus collision-safe reset and value CTE names, the reset-group window layer, then the count-within-group window layer. Each block shares the slot registry and alias maps and cte_allocator; extracting helpers would scatter that contract without simplifying it.
        self,
        *,
        slot,
        chain: ChainState,
        render: RenderState,
        chain_tail: str,
    ) -> str:
        """Emit ``cp_prev_`` / ``cp_reset_`` / ``cp_value_<alias>`` CTEs for one slot."""
        ctes = chain.ctes
        cte_allocator = chain.cte_allocator
        slots_by_id = chain.slots_by_id
        slot_id_by_key = chain.slot_id_by_key
        available_alias_by_slot_id = chain.available_alias_by_slot_id
        aliases_by_slot_id = chain.aliases_by_slot_id
        source_relation = chain.source_relation
        planned_query = render.planned_query

        key = slot.key
        if not isinstance(key, TransformKey) or key.op != "consecutive_periods":
            raise ValueError(
                f"expected consecutive_periods TransformKey, got "
                f"{type(key).__name__} (op={getattr(key, 'op', None)!r})",
            )
        inner_key = key.input
        time_key = key.time_key
        if not isinstance(time_key, TimeTruncKey):
            raise ValueError(
                f"consecutive_periods requires a TimeTruncKey time_key; "
                f"got {type(time_key).__name__} (slot id={slot.id!r}).",
            )

        time_sid = slot_id_by_key.get(time_key)
        if time_sid is None or time_sid not in available_alias_by_slot_id:
            raise RuntimeError(
                f"consecutive_periods time_key not materialised: "
                f"slot id={slot.id!r}.",
            )
        time_alias = available_alias_by_slot_id[time_sid]

        # One render path for every input shape (the gate already rejected the
        # unsupported ones). A boolean-shaped tree IS the predicate; a
        # value-shaped tree drives the streak by non-NULL / non-zero truthiness.
        predicate_is_boolean = is_boolean_shaped(inner_key)
        rendered = render_value_key(
            key=inner_key,
            ctx=self._alias_render_ctx(
                slot_id_by_key=slot_id_by_key,
                available_alias_by_slot_id=available_alias_by_slot_id,
            ),
        )
        if predicate_is_boolean:
            predicate = rendered
        else:
            predicate = exp.And(
                this=exp.Is(this=rendered.copy(), expression=exp.Null()).not_(),
                expression=exp.NEQ(
                    this=rendered.copy(), expression=exp.Literal.number(0),
                ),
            )

        partition_aliases: list[str] = []
        for sid in self._transform_grain_slot_ids(
            planned_query=planned_query, slots_by_id=slots_by_id, axis=key.time_key,
        ):
            alias = available_alias_by_slot_id.get(sid)
            if alias is not None:
                partition_aliases.append(alias)

        if slot.public_aliases:
            slot_alias = slot.public_aliases[0]
        else:
            slot_alias = cte_allocator.allocate_cte(slot.declared_name)
        full_slot_alias = (result_key_from_alias(source_relation=source_relation, alias=slot_alias) if slot.public_aliases
                           else internal_result_key(source_relation=source_relation, name=slot_alias))
        cp_reset_alias = f"_cp_reset_{full_slot_alias}"
        cp_prev_alias = f"_cp_prev_{full_slot_alias}"

        carry_aliases = self._carry_aliases_in_plan_order(
            aliases_by_slot_id,
        )
        carry_cols = [exp.column(a, quoted=True) for a in carry_aliases]
        running_frame = exp.WindowSpec(
            kind="ROWS",
            start="UNBOUNDED", start_side="PRECEDING", end="CURRENT ROW",
        )

        def _window(*, this: Expression, partitions: List[str], **extra) -> exp.Window:
            args: Dict[str, Any] = {
                "this": this,
                "order": exp.Order(expressions=[
                    self._window_ordered(exp.column(time_alias, quoted=True)),
                ]),
                **extra,
            }
            if partitions:
                args["partition_by"] = [
                    exp.column(a, quoted=True) for a in partitions
                ]
            return exp.Window(**args)

        def _running_sum(
            *, condition: Expression, then: int, other: int, partitions: List[str],
        ) -> exp.Window:
            """``SUM(CASE WHEN <condition> THEN … ELSE … END)`` over the running frame."""
            return _window(
                this=exp.Sum(this=exp.Case(
                    ifs=[exp.If(this=condition, true=exp.Literal.number(then))],
                    default=exp.Literal.number(other),
                )),
                partitions=partitions, spec=running_frame.copy(),
            )

        # Previous present bucket of the series; a run continues only onto its calendar successor.
        cp_prev_cte_name = cte_allocator.allocate_cte(f"cp_prev_{slot_alias}")
        ctes.append(CteEntry(
            name=cp_prev_cte_name,
            query=exp.Select().select(
                *(c.copy() for c in carry_cols),
                _window(
                    this=exp.Lag(this=exp.column(time_alias, quoted=True)),
                    partitions=partition_aliases,
                ).as_(cp_prev_alias, quoted=True),
            ).from_(chain_tail),
            depends_on=[chain_tail],
        ))
        time_type = self._bucket_type(time_key)
        predecessor, predecessor_type = self._calendar_offset_bucket(
            bucket_expr=exp.column(time_alias, quoted=True), bucket_type=time_type, periods=-1,
            shift_granularity=time_key.granularity,
            bucket_granularity=time_key.granularity,
        )
        continues_run = exp.And(
            this=predicate.copy(),
            expression=exp.EQ(**self._temporal_operands(
                exp.column(cp_prev_alias, quoted=True), time_type, predecessor, predecessor_type,
            )),
        )

        cp_reset_cte_name = cte_allocator.allocate_cte(f"cp_reset_{slot_alias}")
        ctes.append(CteEntry(
            name=cp_reset_cte_name,
            query=exp.Select().select(
                *(c.copy() for c in carry_cols),
                _running_sum(
                    condition=continues_run, then=0, other=1,
                    partitions=partition_aliases,
                ).as_(cp_reset_alias, quoted=True),
            ).from_(cp_prev_cte_name),
            depends_on=[cp_prev_cte_name],
        ))

        value_outer_case = exp.Case(
            ifs=[exp.If(
                this=predicate.copy(),
                true=_running_sum(
                    condition=predicate.copy(), then=1, other=0,
                    partitions=partition_aliases + [cp_reset_alias],
                ),
            )],
            default=exp.Literal.number(0),
        )
        cp_value_cte_name = cte_allocator.allocate_cte(f"cp_value_{slot_alias}")
        output_aliases = [
            result_key_from_alias(source_relation=source_relation, alias=a) for a in slot.public_aliases
        ] or [full_slot_alias]
        ctes.append(CteEntry(
            name=cp_value_cte_name,
            query=exp.Select().select(
                *(c.copy() for c in carry_cols),
                *(value_outer_case.copy().as_(oa, quoted=True)
                  for oa in output_aliases),
            ).from_(cp_reset_cte_name),
            depends_on=[cp_reset_cte_name],
        ))

        for oa in output_aliases:
            aliases_by_slot_id.setdefault(slot.id, []).append(oa)
            available_alias_by_slot_id.setdefault(slot.id, oa)
        return cp_value_cte_name

    def _expand_derived_row_dims(  # NOSONAR(S3776) — one cohesive per-slot pass expanding derived ROW/TIME dimensions and registering the relationship paths they cross.
        self, *, base_render_order, slots_by_id, source_relation: str,
        source_dataset, bundle, scope: ScopeFrame,
        order_slot_ids: Optional[List[str]] = None,
    ) -> Dict[str, Expression]:
        """Pre-expand derived (``FieldSqlKey``) ROW dimensions and derived TIME"""

        def _add(path: KeyPath) -> None:
            if path:
                scope.relationship_paths.add(path)

        derived_expr_by_sid: Dict[str, Expression] = {}
        seen_sids: Set[str] = set()
        for sid in [*base_render_order, *(order_slot_ids or ())]:
            if sid in seen_sids:
                continue
            seen_sids.add(sid)
            slot = slots_by_id.get(sid)
            if slot is None or slot.phase != Phase.ROW:
                continue
            key = slot.key
            if isinstance(key, TimeTruncKey) and not isinstance(key.source, (FieldKey, FieldSqlKey)):
                # The bucket's untruncated value, its relationship paths registered before the FROM is built.
                derived_expr_by_sid[sid] = render_value_key(
                    key=key.source, ctx=RenderContext(scope=scope, dialect=self._dialect),
                )
                continue
            if isinstance(key, TimeTruncKey) and isinstance(key.source, FieldSqlKey):
                raw = self._raw_time_col_expr_for_planned(
                    time_field=key.source, source_dataset=source_dataset,
                    source_relation=source_relation, bundle=bundle, scope=scope,
                )
                _add(field_path(key.source))
                for p in self._joined_paths_in_sql(
                    sql_expr=raw, source_relation=source_relation,
                    source_dataset=source_dataset, bundle=bundle,
                ):
                    _add(p)
                continue
            if not isinstance(key, FieldSqlKey):
                continue
            # A cross-dataset derived dim expands rooted at the owning join's __ alias with is_root=False, so a
            # further-joined ref carries the full prefix (B reaching C -> B__C).
            crossed: Set[KeyPath] = set()
            expr = self._derived_field_expr(
                key=key, source_dataset=source_dataset,
                source_relation=source_relation, bundle=bundle,
                crossed_paths=crossed,
            )
            if expr is None:
                continue
            derived_expr_by_sid[sid] = expr
            _add(key.path)  # the relationship path to the owning dataset itself (cross-dataset)
            for p in sorted(crossed, key=lambda t: (len(t), path_order(t))):
                _add(p)
        return derived_expr_by_sid

    def _derived_field_expr(
        self, *, key: FieldSqlKey, source_dataset: SlayerDataset, source_relation: str, bundle: ResolvedSourceBundle,
        crossed_paths: "Optional[Set[KeyPath]]" = None,
    ) -> "Optional[Expression]":
        """The rendered expression for a derived (``FieldSqlKey``) field."""
        if key.path:
            owner_dataset = self._walk_relationship_path_dataset(
                source_dataset=source_dataset, path=key.path, bundle=bundle,
            )
            if owner_dataset is None:
                return None
            owner_relation = self._join_alias(root=source_relation, path=tuple(key.path))
        else:
            owner_dataset = source_dataset
            owner_relation = source_relation
        return self._expand_derived_field_ast(
            source_dataset=owner_dataset, source_relation=owner_relation,
            field_name=key.field_name, bundle=bundle,
            owner_path=tuple(key.path), root_relation=source_relation,
            crossed_paths=crossed_paths,
        )


    def _population_window_layers(
        self, relation: Expression, *, layer: PopulationWindows, dataset: SlayerDataset, alias: str, bundle,
    ) -> Expression:
        """``relation`` (the population's rows, aliased ``alias``) kept by ``layer``'s conjuncts, under one layer per
        dependency depth of its windows, each window a column (queries/window-functions)."""
        allocator = self._gen_allocator or self._new_allocator()
        columns = {w.key: w.column for w in layer.windows}
        nested = list(dict.fromkeys(reversed(
            [k for w in layer.windows for k in walk_value_keys(w.key) if is_query_window(k) and k not in columns])))
        columns.update(zip(nested, nested_window_columns(
            len(nested), taken=declared_columns(dataset) | set(columns.values()))))
        depth: Dict[ValueKey, int] = {}
        for k in sorted(columns, key=lambda w: len(list(walk_value_keys(w)))):
            depth[k] = 1 + max((depth[c] for c in walk_value_keys(k) if c is not k and c in columns), default=0)
        extended = dataset.model_copy(update={"fields": [*dataset.fields, *(
            window_field(c, datatype=self._key_type(k), zone=bundle.time_zone)
            for k, c in columns.items() if dataset.get_field(c) is None)]})
        rows = bundle.rerooted(extended, replacing=[extended])
        held = self._gen_population_windows
        self._gen_population_windows = []
        try:
            for level in range(1, max(depth.values()) + 1):
                frame = self._scope_frame(dataset=extended, relation=alias, bundle=rows, allocator=allocator)
                ctx = RenderContext(scope=frame, dialect=self._dialect)
                read: Dict[ValueKey, ValueKey] = {k: FieldKey(leaf=c) for k, c in columns.items() if depth[k] < level}
                select = exp.select(exp.Column(this=exp.Star(), table=exp.to_identifier(alias)), *(
                    render_value_key(key=k.map_children(lambda child, read=read: substitute_value_keys(child, read)),
                                     ctx=ctx).as_(base_identifier(extended.get_field(c), name=c, dialect=self._dialect))
                    for k, c in columns.items() if depth[k] == level))
                conditions, keyed = self._layer_restrictions(
                    layer, ctx=ctx, dataset=extended, alias=alias, bundle=rows, allocator=allocator,
                ) if level == 1 else ([], [])
                _, joins = self._build_from_and_joins(
                    source_dataset=extended, source_relation=alias, joined_paths=frame.relationship_paths.as_list(),
                    bundle=rows)
                select = _apply_joins(select=select.from_(relation), joins=joins)
                if conditions:
                    select = select.where(exp.and_(*conditions))
                if keyed:
                    select = self._restricted_root(select, alias=alias, keyed=keyed, allocator=allocator)
                relation = exp.Subquery(this=select, alias=exp.TableAlias(this=exp.to_identifier(alias)))
        finally:
            self._gen_population_windows = held
        return relation

    def _layer_restrictions(
        self, layer: PopulationWindows, *, ctx: RenderContext, dataset: SlayerDataset, alias: str, bundle,
        allocator: AliasAllocator,
    ) -> Tuple[List[Expression], List[_KeyedRestriction]]:
        """``layer``'s ``WHERE`` conjuncts, and the keyed restrictions of its root rows."""
        conditions: List[Expression] = [render_value_key(key=bf.value_key, ctx=ctx) for bf in layer.conjuncts]
        keyed: List[_KeyedRestriction] = []
        for group in layer.semi_joins:
            restriction = self._build_semi_join_exists(
                group=group, source_dataset=dataset, source_relation=alias, bundle=bundle, allocator=allocator)
            if isinstance(restriction, _KeyedRestriction):
                keyed.append(restriction)
            else:
                conditions.append(restriction)
        return conditions, keyed

    def _emit_relation(
        self, *, dataset: SlayerDataset, alias: str, bundle, windows: Optional[AbstractSet[str]] = None,
    ) -> Expression:
        """The one door a dataset reaches the SQL through (FROM, join target, semi-join hop, list parent), always as
        its filtered dataset (python.sql P13), materialising ``windows`` and what they read (every windowed field
        when ``None``)."""
        if is_spine(dataset):
            return self._spine_relation(alias=alias)
        windowed = _bound_windows(dataset=dataset, windows=windows)
        outer_alias, alias = alias, (dataset.name if windowed else alias)
        filters = list(dataset.filters or [])
        if not filters:
            relation = self._backing_relation(dataset=dataset, alias=alias)
        else:
            if dataset.name in self._gen_filter_stack:
                stack = self._gen_filter_stack
                raise DatasetFilterCycleError([*stack[stack.index(dataset.name):], dataset.name])
            allocator = self._gen_allocator or self._new_allocator()
            # Scoped to the derived table, so a filter naming its host (even in a subquery) reads this row.
            rows = dataset.name
            backing = self._backing_relation(dataset=dataset, alias=rows)
            self._gen_filter_stack = (*self._gen_filter_stack, dataset.name)
            try:
                relation = self._filtered_dataset(
                    dataset=dataset, filters=filters, backing=backing, rows=rows, alias=alias,
                    allocator=allocator, bundle=bundle,
                )
            finally:
                self._gen_filter_stack = self._gen_filter_stack[:-1]
        if dataset.source_table(self._dialect) not in self._gen_stage_relations:
            relation = _stamp_dataset(relation, dataset=dataset)
        if windowed:
            relation = self._materialised_windows(
                dataset=dataset, relation=relation, rows=alias, alias=outer_alias, fields=windowed, bundle=bundle,
                demand=windows,
            )
        row_id = next((c.name for c in dataset.fields if c.role is not None and c.role.kind == "row_identity"), None)
        if row_id is not None:
            unsafe = relation.meta.get(_UNSAFE_WINDOWS)
            relation = self._numbered_relation(relation, alias=outer_alias, row_id=row_id)
            if unsafe:
                relation.meta[_UNSAFE_WINDOWS] = unsafe
        return relation

    def _materialised_windows(
        self, *, dataset: SlayerDataset, relation: Expression, rows: str, alias: str, fields: List[DatasetField],
        bundle, demand: Optional[AbstractSet[str]] = None,
    ) -> Expression:
        """``relation`` (the filtered rows, aliased ``rows``) with each windowed field (``demand`` and what it reads,
        when given) a column: one ``(SELECT rows.*, <window> AS <column> FROM … AS rows [to-one joins]) AS rows`` per
        dependency depth."""
        allocator = self._gen_allocator or self._new_allocator()
        rendered: Dict[str, Tuple[Expression, List[KeyPath]]] = {}
        for f in fields:
            frame = self._scope_frame(dataset=dataset, relation=rows, bundle=bundle, allocator=allocator)
            window = frame.enter_expression(
                f.running_sql(self._dialect), location=f"definition of field {f.name!r} on dataset {dataset.name!r}",
            )
            if f.states_nulls:
                window = stating_nulls(window, dialect=self._dialect)
            rendered[f.name] = (window, _prefix_closed(frame.relationship_paths.as_list()))
        chains = {path: self._oriented_hop_chain(source_dataset=dataset, path=path, bundle=bundle)
                  for _, paths in rendered.values() for path in paths}
        reads = self._window_reads(rendered=rendered, chains=chains, rows=rows, dataset=dataset)
        reasons = {name: exc for name, (_, paths) in rendered.items()
                   if (exc := self._unemittable(name=name, paths=paths, chains=chains, dataset=dataset)) is not None}
        unsafe = {name: next(reasons[d] for d in sorted(_read_closure(reads, start={name})) if d in reasons)
                  for name in _read_closure(_reversed(reads), start=set(reasons))}
        keep = set(rendered) - set(unsafe) if demand is None else _read_closure(reads, start=demand)
        if keep & set(unsafe):
            raise _WindowRefused(unsafe[min(keep & set(unsafe))], windows=set(demand or ()) & set(unsafe))
        while True:
            try:
                layered = self._window_stack(relation, keep=keep, reads=reads, rendered=rendered, chains=chains,
                                             dataset=dataset, rows=rows, allocator=allocator, bundle=bundle)
                break
            except _WindowRefused as refused:
                keep = _refused_out(refused, demand=demand, keep=keep, reads=reads, unsafe=unsafe)
        layered.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))
        if unsafe:
            layered.meta[_UNSAFE_WINDOWS] = {windowed_column(name, dataset=dataset): _raiser(exc)
                                             for name, exc in unsafe.items()}
        return layered

    def _window_stack(
        self, relation: Expression, *, keep: Set[str], reads: Dict[str, Set[str]],
        rendered: Dict[str, Tuple[Expression, List[KeyPath]]],
        chains: Dict[KeyPath, List[Tuple[OrientedRelationship, SlayerDataset]]], dataset: SlayerDataset,
        rows: str, allocator: AliasAllocator, bundle,
    ) -> Expression:
        """``relation`` under one window layer per dependency depth of the ``keep`` windows."""
        for layer in _dependency_layers({n: d for n, d in reads.items() if n in keep}, dataset=dataset.name):
            select = exp.select(
                exp.Column(this=exp.Star(), table=exp.to_identifier(rows)),
                *(exp.Alias(this=rendered[name][0], alias=exp.to_identifier(windowed_column(name, dataset=dataset)))
                  for name in layer),
            ).from_(relation)
            joins = self._window_layer_joins(layer=layer, rendered=rendered, chains=chains, dataset=dataset, rows=rows,
                                             allocator=allocator, bundle=bundle)
            relation = exp.Subquery(this=_apply_joins(select=select, joins=joins),
                                    alias=exp.TableAlias(this=exp.to_identifier(rows)))
            relation.meta[_WINDOW_LAYER] = True
        return relation

    def _unemittable(
        self, *, name: str, paths: List[KeyPath],
        chains: Dict[KeyPath, List[Tuple[OrientedRelationship, SlayerDataset]]], dataset: SlayerDataset,
    ) -> Optional[Exception]:
        """Why window ``name`` cannot be materialised here: a hop not proven to-one, or one reaching a dataset whose
        filters are being rendered (a filter cycle); ``None`` when it can."""
        stack = self._gen_filter_stack
        for path in paths:
            chain = chains[path]
            if not _to_one_hop(chain):
                return ValueError(f"A windowed field of dataset {dataset.name!r} reads across a hop that is not a "
                                  f"proven to-one hop: {name!r}.")
            filtering = next((t.name for _, t in chain if t.name in stack), None)
            if filtering is not None:
                return DatasetFilterCycleError([*stack[stack.index(filtering):], dataset.name, filtering])
        return None

    def _window_reads(
        self, *, rendered: Dict[str, Tuple[Expression, List[KeyPath]]],
        chains: Dict[KeyPath, List[Tuple[OrientedRelationship, SlayerDataset]]], rows: str,
        dataset: SlayerDataset,
    ) -> Dict[str, Set[str]]:
        """Each window's sibling windows: those its definition reads and those keying its first hops."""
        columns = {windowed_column(name, dataset=dataset): name for name in rendered}
        return {
            name: {columns[c.name] for c in window.find_all(exp.Column) if c.table == rows and c.name in columns}
                  | {src.name for path in paths if len(path) == 1
                     for src, _ in self._hop_keys(chains[path], source=dataset) if src.name in rendered}
            for name, (window, paths) in rendered.items()
        }

    def _window_layer_joins(
        self, *, layer: List[str], rendered: Dict[str, Tuple[Expression, List[KeyPath]]],
        chains: Dict[KeyPath, List[Tuple[OrientedRelationship, SlayerDataset]]], dataset: SlayerDataset,
        rows: str, allocator: AliasAllocator, bundle,
    ) -> List[Tuple[Expression, Optional[Expr], str]]:
        """The LEFT to-one joins ``layer``'s windows read, each target materialising only the windows they read."""
        limit = self._dialect.max_identifier_bytes
        paths = list(dict.fromkeys(p for name in layer for p in rendered[name][1]))
        joins: List[Tuple[Expression, Optional[Expr], str]] = []
        for path in paths:
            chain = chains[path]
            _, target = chain[-1]
            next_alias = allocator.alias_for(root=rows, path=path, limit=limit)
            windowed = {windowed_column(f.name, dataset=target): f.name for f in target.fields if f.windowed}
            # What each window of the layer needs of the target; the hop's own target keys every user needs.
            needs = {name: {windowed[c.name] for c in rendered[name][0].find_all(exp.Column)
                            if c.table == next_alias and c.name in windowed}
                           | {src.name for p in rendered[name][1] if p[:-1] == path
                              for src, _ in self._hop_keys(chains[p], source=dataset)}
                     for name in layer if path in rendered[name][1]}
            common = {tgt.name for _, tgt in self._hop_keys(chain, source=dataset)}
            placed = _placed_chain(chain, root=dataset, path=path, read_paths=False,
                                   alias_at=lambda p: allocator.alias_for(root=rows, path=p, limit=limit))
            try:
                join, on, _kind = self._hop_join(
                    hops=placed, bundle=bundle, windows=set(windowed.values()) & (common | set().union(*needs.values())),
                )
            except _WindowRefused as refused:
                blamed = {n for n, need in needs.items() if need & refused.windows}
                raise _WindowRefused(refused.error, windows=set(needs) if common & refused.windows or not blamed
                                     else blamed) from None
            joins.append((join, on, "LEFT"))  # a row definition never drops its dataset's rows
        return joins

    @staticmethod
    def _hop_keys(
        chain: List[Tuple[OrientedRelationship, SlayerDataset]], *, source: SlayerDataset,
    ) -> List[Tuple[DatasetField, DatasetField]]:
        """The key fields of ``chain``'s last hop; none for a lateral or product hop."""
        edge, target = chain[-1]
        if is_lateral_edge(edge) or is_unrelated_edge(edge):
            return []
        return relationship_key_fields(edge=edge, source=chain[-2][1] if len(chain) > 1 else source, target=target)

    def _numbered_relation(self, relation: Expression, *, alias: str, row_id: str) -> Expression:
        """``(SELECT alias.*, <row number> AS row_id FROM relation) AS alias``: the filtered rows, each numbered once."""
        rows = exp.select(
            exp.Column(this=exp.Star(), table=exp.to_identifier(alias)),
            self._dialect.row_number().as_(exp.to_identifier(record_minted(row_id))),
        ).from_(relation)
        return exp.Subquery(this=rows, alias=exp.TableAlias(this=exp.to_identifier(alias)))

    def _backing_relation(self, *, dataset: SlayerDataset, alias: str) -> Expression:
        """``dataset``'s rows before its filters; a stage relation must be one the statement declared it reads."""
        if dataset.list_of is not None:
            raise ValueError(f"List child {dataset.name!r} is read inside its parent's rows, never as a relation.")
        table = dataset.source_table(self._dialect)
        if table is not None:
            if dataset.name in self._gen_shadowed_tables.get(table, ()):
                physical = self._to_table(table, alias=alias)
                physical.meta[_PHYSICAL_TABLE] = True
                return physical
            if table in self._gen_stage_relations and table not in self._gen_stage_reads:
                raise ValueError(
                    f"stage relation {table!r} is emitted by a statement that "
                    f"does not declare reading it (declared: {sorted(self._gen_stage_reads)})"
                )
            return self._to_table(table, alias=alias)
        query = dataset.source_query(self._dialect)
        if query is not None:
            return self._embed_dataset_sql(sql=query, alias=alias)
        if dataset.name in self._gen_splice_failures:
            raise self._gen_splice_failures[dataset.name]
        if dataset.name in self._gen_splice_chain:
            chain = self._gen_splice_chain
            raise QueryBackedCycleError(path=[*chain[chain.index(dataset.name):], dataset.name])
        raise ValueError(
            f"Dataset {dataset.name!r} has no source table or query: a query-backed "
            f"dataset reaches the renderer only as its spliced stages."
        )

    def _filtered_dataset(
        self, *, dataset, filters: List[str], backing: Expression, rows: str, alias: str,
        allocator: AliasAllocator, bundle,
    ) -> Expression:
        """``(SELECT rows.* FROM backing AS rows [joins] WHERE …) AS alias``: an entry crossing only
        proven to-one hops inlines its joins; the others restrict together by one correlated ``EXISTS``."""
        limit = self._dialect.max_identifier_bytes

        def path_alias(path: KeyPath) -> str:
            return allocator.alias_for(root=rows, path=path, limit=limit)

        inlined: Dict[KeyPath, list] = {}
        associated: Dict[KeyPath, list] = {}
        conditions: List[Expression] = []
        association: List[Expression] = []
        texts: List[str] = []

        def location(text: str) -> str:
            return f"dataset filter {text!r} on dataset {dataset.name!r}"

        for text in filters:
            frame = self._scope_frame(dataset=dataset, relation=rows, bundle=bundle, allocator=allocator)
            predicate = self._dialect.typed_comparisons(frame.enter_predicate(text, location=location(text)))
            paths = _prefix_closed(frame.relationship_paths.as_list())
            chains = {p: self._oriented_hop_chain(source_dataset=dataset, path=p, bundle=bundle) for p in paths}
            proven = all(
                not is_lateral_edge(edge) and trusted_to_one(edge=edge, target_dataset=target)
                for chain in chains.values() for edge, target in chain
            )
            if paths and (self._force_association_filters or not proven):
                associated.update(chains)
                association.append(_grouped(predicate))
                texts.append(text)
                continue
            inlined.update(chains)
            conditions.append(_grouped(predicate))

        def predicate_at(root: str) -> Expression:
            parts = association
            if root != rows:
                frame = self._scope_frame(dataset=dataset, relation=root, bundle=bundle, allocator=allocator)
                parts = [_grouped(self._dialect.typed_comparisons(frame.enter_predicate(t, location=location(t))))
                         for t in texts]
            predicate = _conjunction(parts)
            assert predicate is not None
            return predicate

        select = exp.select(exp.Column(this=exp.Star(), table=exp.to_identifier(rows))).from_(backing)
        if association:
            restriction = self._restriction(
                parts_at=lambda root, keyed: self._association_parts(
                    dataset=dataset, chains=associated, predicate=predicate_at(root), root=root, bundle=bundle,
                    allocator=allocator),
                root=rows, keyed_root=lambda root, _paths: (_realiased(backing, alias=root), []),
                allocator=allocator, spine_always=True,
            )
            if isinstance(restriction, _KeyedRestriction):
                select = self._join_keyed(select, keyed=restriction, allocator=allocator)
            else:
                conditions.append(restriction)
        joins = []
        for path, chain in inlined.items():
            joins.append(self._hop_join(
                hops=_placed_chain(chain, root=dataset, path=path, alias_at=path_alias, read_paths=False),
                bundle=bundle, context=STORED,
            ))
        select = _apply_joins(select=select, joins=joins).where(_conjunction(conditions))
        return exp.Subquery(this=select, alias=exp.to_identifier(alias))

    def _association_parts(
        self, *, dataset: SlayerDataset, chains: Dict[KeyPath, List[Tuple[OrientedRelationship, SlayerDataset]]],
        predicate: Expression, root: str, bundle, allocator: AliasAllocator,
    ) -> _SemiJoinParts:
        """A dataset filter's associated entries at ``root``: the null-extending joins they read."""
        limit = self._dialect.max_identifier_bytes

        def path_alias(path: KeyPath) -> str:
            return allocator.alias_for(root=root, path=path, limit=limit)

        hops = []
        for path, chain in chains.items():
            edge, target = chain[-1]
            if is_unrelated_edge(edge):
                raise ValueError(f"The product hop {edge.source_dataset} × {edge.to} cannot be joined.")
            prev = chain[-2][1] if len(chain) > 1 else dataset
            lateral = is_lateral_edge(edge)
            declared_left = edge.join_type is JoinType.LEFT
            keys = [] if lateral else relationship_key_fields(edge=edge, source=prev, target=target)
            hops.append(SemiJoinHop(
                to=target.name, node_path=path, declared_left=declared_left,
                null_extended=declared_left, lateral=edge.lateral if lateral else None,
                **SemiJoinHop.key_args(keys), edge=edge if edge.condition is not None else None,
            ))
        node_datasets = {(): dataset, **{p: chain[-1][1] for p, chain in chains.items()}}

        def table(hop, leading: bool) -> Tuple[Expression, str]:
            if hop.lateral is None:
                return self._emit_relation(
                    dataset=node_datasets[tuple(hop.node_path)], alias=path_alias(hop.node_path), bundle=bundle,
                ), "CROSS"
            parent_path = tuple(hop.node_path[:-1])
            relation = self._list_relation(
                parent=node_datasets[parent_path], field=hop.lateral, parent_alias=path_alias(parent_path),
                alias=path_alias(hop.node_path), bundle=bundle, leading=leading,
            )
            return relation.relation, relation.join_kind

        by_alias = {path_alias(p): d for p, d in node_datasets.items()}
        ops = _SemiJoinOps(
            alias=path_alias,
            col=lambda table_alias, name, quoted: self._key_read(
                table=table_alias, name=name, quoted=quoted, dataset=by_alias.get(table_alias), bundle=bundle,
                context=STORED),
            table=table,
            attached={tuple(h.node_path) for h in hops if len(h.node_path) == 1},
            computed=lambda table_alias, key: self._computed_key(
                key=key, dataset=by_alias[table_alias], alias=table_alias, bundle=bundle, context=STORED),
            condition=lambda hop: self._semi_join_condition(
                hop=hop, hops=hops, alias_at=path_alias, dataset_at=by_alias.get, bundle=bundle, context=STORED),
        )
        return _SemiJoinParts(ops=ops, hops=hops, conditions=[predicate], dataset_at=by_alias.get)

    def _semi_join_form(self, *, spine: bool, spine_always: bool) -> SemiJoinForm:
        """The form a restriction takes here (``spine``: it holds on a null-extended row or reads the outer row inside
        its joins; ``spine_always``: its correlated form is always a spine)."""
        reads = self._dialect.correlated_reads
        if reads == CorrelatedReads.NOWHERE:
            return "keyed"
        if not spine and (reads == CorrelatedReads.WHERE or not spine_always):
            return "flat"
        if reads == CorrelatedReads.WHERE:
            return "keyed"
        return "constant_spine" if reads == CorrelatedReads.JOIN_ON else "spine"

    def _restriction(
        self, *, parts_at: "Callable[[str, bool], _SemiJoinParts | Expression]", root: str,
        keyed_root: "Callable[[str, List[KeyPath]], Tuple[Expression, List[Any]]]", allocator: AliasAllocator,
        spine_always: bool = False, list_parent: "Callable[[str], str] | None" = None,
    ) -> "Expression | _KeyedRestriction":
        """A to-many restriction of ``root``'s rows in this dialect's form: a ``WHERE`` conjunct, or a keyed join.

        ``parts_at(alias, keyed)`` renders it at a root alias; ``keyed_root(alias, paths)`` is a second read of the
        root's rows at ``alias`` with the to-one ``paths`` joined; ``list_parent(alias)`` is a list child root's
        parent alias."""
        parts = parts_at(root, False)
        if not isinstance(parts, _SemiJoinParts):
            return parts
        form = self._semi_join_form(spine=parts.needs_spine(), spine_always=spine_always)
        if form != "keyed":
            return self._correlated(parts, form=form, allocator=allocator)
        rows = allocator.allocate("_sj_rows")
        keyed = parts_at(rows, True)
        assert isinstance(keyed, _SemiJoinParts)
        outer = {rows: root} if list_parent is None else {list_parent(rows): list_parent(root), rows: root}
        outer.update({keyed.ops.alias(path): parts.ops.alias(path) for path in keyed.unbound_paths})
        return self._keyed(keyed, outer=outer, source=keyed_root(rows, keyed.root_paths),
                           after_joins=list_parent is not None or bool(keyed.unbound_paths))

    def _correlated(self, parts: _SemiJoinParts, *, form: SemiJoinForm, allocator: AliasAllocator) -> Expression:
        """``EXISTS`` correlated to the outer row: ``flat`` in its ``WHERE``; a ``spine`` through a derived table of
        the outer keys; a ``constant_spine`` in its joins' ``ON``s."""
        ops, hops = parts.ops, parts.hops
        attach_joins = parts.attach_joins
        correlation: List[Any] = []
        inner = exp.select(exp.Literal.number(1))
        if form == "flat":
            inner, correlation = _semi_join_flat(ops=ops, hops=hops, inner=inner)
        else:
            carries = form == "spine"
            if carries and parts.attach_joins:
                attach_joins = [(table, on) for (table, _), on in zip(parts.attach_joins, parts.rebound)]
            inner = _semi_join_spine(ops=ops, hops=hops, inner=inner, outer_reads=parts.outer_reads,
                                     carries_outer_keys=carries, allocator=allocator)
        for table, on in attach_joins:
            inner = inner.join(table, on=on, join_type="LEFT")
        for eq in [*correlation, *parts.conditions]:
            inner = inner.where(eq)
        return exp.Exists(this=inner)

    def _keyed(
        self, parts: _SemiJoinParts, *, outer: Dict[str, str], source: Tuple[Expression, List[Any]],
        after_joins: bool = False,
    ) -> "Expression | _KeyedRestriction":
        """``SELECT DISTINCT`` of the columns ``parts`` reads of each relation ``outer`` maps to its outer alias, over
        ``source`` with every hop joined on its parent; a non-correlated ``EXISTS`` when it reads none."""
        relation, root_joins = source
        inner = _apply_joins(select=exp.select(exp.Literal.number(1)).from_(relation), joins=root_joins)
        for hop in parts.hops:
            eqs = parts.ops.eqs(hop=hop, parent=parts.ops.alias(tuple(hop.node_path[:-1])))
            inner = parts.ops.join(inner=inner, hop=hop, eqs=eqs)
        for table, on in parts.attach_joins:
            inner = inner.join(table, on=on, join_type="LEFT")
        for condition in parts.conditions:
            inner = inner.where(condition)
        self._nullable_pads(inner, parts=parts)
        if self._dialect.global_in_subqueries:
            inner = _globalized(inner)
        columns = [(table, name, quoted) for table in outer for name, quoted in _root_columns(inner, root=table)]
        if not columns:
            return exp.Exists(this=inner)
        projected = _unique_names([name for _, name, _ in columns])
        inner.set("expressions", [
            exp.alias_(exp.Column(this=exp.to_identifier(name, quoted=quoted), table=exp.to_identifier(table)),
                       exp.to_identifier(out, quoted=quoted))
            for (table, name, quoted), out in zip(columns, projected)
        ])
        inner.set("distinct", exp.Distinct())
        return _KeyedRestriction(relation=inner, after_joins=after_joins, reads=[
            (outer[table], name, quoted, out) for (table, name, quoted), out in zip(columns, projected)])

    def _nullable_pads(self, inner: exp.Select, *, parts: _SemiJoinParts) -> None:
        """Each null-extended hop of ``inner`` (and every hop below one) read through its read columns as the dialect
        reads an outer join's pad, so the pad reads NULL; in place."""
        null_extended = [tuple(h.node_path) for h in parts.hops if h.null_extended and h.lateral is None]
        padded = {parts.ops.alias(tuple(h.node_path)) for h in parts.hops if h.lateral is None
                  and any(tuple(h.node_path[: len(p)]) == p for p in null_extended)}
        for join in inner.args.get("joins") or []:
            if join.this.alias_or_name in padded:
                read = self._padded_relation(join.this, inner=inner, parts=parts)
                if read is not None:
                    join.set("this", read)

    def _padded_relation(self, relation: Expression, *, inner: exp.Select,
                         parts: _SemiJoinParts) -> Optional[exp.Subquery]:
        """``relation`` projecting the columns ``inner`` reads of it as an outer join's pad reads; ``None`` when that
        reads them unchanged."""
        alias = relation.alias_or_name
        own = {id(n) for n in relation.walk()}
        reads = {(c.name, bool(c.this.args.get("quoted"))): c for c in inner.find_all(exp.Column)
                 if c.table == alias and not isinstance(c.this, exp.Star) and id(c) not in own}
        dataset = parts.dataset_at(alias)
        projections, changed = [], False
        for (name, quoted), column in reads.items():
            field = dataset.get_field(name) if dataset is not None else None
            compound = field is not None and self._dialect.compound_type(field.datatype, field.db_type)
            read = self._dialect.joined_operand_column(column.copy(), compound=compound)
            changed = changed or read != column
            projections.append(exp.alias_(read, exp.to_identifier(name, quoted=quoted)))
        if not changed:
            return None
        return exp.Subquery(this=exp.select(*projections).from_(relation.copy()),
                            alias=exp.TableAlias(this=exp.to_identifier(alias)))

    def _join_keyed(self, select: exp.Select, *, keyed: _KeyedRestriction, allocator: AliasAllocator) -> exp.Select:
        """``select`` inner-joined to ``keyed`` on its columns, NULL matching NULL."""
        name = allocator.allocate("_sj_keyed")

        def column(table: str, column_name: str, quoted: bool) -> exp.Column:
            return exp.Column(this=exp.to_identifier(column_name, quoted=quoted), table=exp.to_identifier(table))

        on = build_grain_joinback_condition(pairs=[
            (column(table, n, q), None, column(name, out, q), None) for table, n, q, out in keyed.reads
        ], dialect=self._dialect)
        relation = exp.Subquery(this=keyed.relation, alias=exp.TableAlias(this=exp.to_identifier(name)))
        return select.join(exp.Join(this=relation, on=on, kind="INNER",
                                    global_=self._dialect.global_in_subqueries or None))

    def _restricted_root(
        self, select: exp.Select, *, alias: str, keyed: Sequence[_KeyedRestriction], allocator: AliasAllocator,
    ) -> exp.Select:
        """``select`` with its root relation ``alias`` restricted by each of ``keyed``."""
        for restriction in (k for k in keyed if k.after_joins):
            select = self._join_keyed(select, keyed=restriction, allocator=allocator)
        keyed = [k for k in keyed if not k.after_joins]
        if not keyed:
            return select
        from_ = select.args.get("from_")
        relation = from_.this if from_ is not None else None
        if relation is None or relation.alias_or_name != alias:
            raise ValueError(f"A keyed restriction of {alias!r} needs it as the statement's FROM.")
        rows = exp.select(exp.Column(this=exp.Star(), table=exp.to_identifier(alias))).from_(relation.copy())
        for restriction in keyed:
            rows = self._join_keyed(rows, keyed=restriction, allocator=allocator)
        relation.replace(exp.Subquery(this=rows, alias=exp.TableAlias(this=exp.to_identifier(alias))))
        return select

    def _spine_relation(self, *, alias: str) -> Expression:
        """The spine as its bucket series: one row per bucket overlapping the bounds."""
        if not self._gen_spines:
            raise ValueError("time_spine reached the renderer outside a spine population")
        factor = self._gen_spines[-1]
        d = self._dialect
        base, multiple, _ = granularity_parts(factor.granularity)
        first = d.build_bucket(
            col_expr=d.build_temporal_literal(value=factor.lower, dt=DataType.DATETIME),
            granularity=factor.granularity, operand=DataType.DATETIME,
        )

        def at(count: Expression) -> Expression:
            return d.build_date_add(expr=first, count=count, unit=base, operand=DataType.DATETIME)

        def steps(n: Expression) -> Expression:
            return n if multiple == 1 else exp.Mul(this=exp.Paren(this=n), expression=exp.Literal.number(multiple))

        i = exp.column("i", table="_seq")
        start = at(steps(i))
        end = at(steps(exp.Add(this=i.copy(), expression=exp.Literal.number(1))))
        sequence = d.build_integer_sequence(size=factor.size)
        allocator = self._gen_allocator or self._new_allocator()
        limit = d.max_identifier_bytes
        rename_embedded_ctes(sequence, allocate=lambda name: allocator.allocate_cte(
            fit_identifier(name=f"_w_{name}", limit=limit),
        ))
        with_node = sequence.args.get("with_")
        if with_node is not None:
            for cte in with_node.expressions:
                self._gen_spine_ctes.append(cte_entry(cte=cte, name=cte.alias_or_name, depends_on=[]))
            with_node.pop()
        series = exp.select(start.as_(base_identifier(spine_field(), name=TIME_SPINE_FIELD, dialect=self._dialect))).from_(
            exp.Subquery(this=sequence, alias=exp.to_identifier("_seq")),
        ).where(exp.and_(
            d.build_temporal_comparison(op="<", operand=start.copy(), value=factor.upper),
            d.build_temporal_comparison(op=">", operand=end, value=factor.lower),
        ))
        return exp.Subquery(this=series, alias=exp.to_identifier(alias))

    def _take_spine_ctes(self, *, since: int) -> List[CteEntry]:
        """The sequence CTEs recorded since ``since``: the ones this render reads."""
        taken, self._gen_spine_ctes = self._gen_spine_ctes[since:], self._gen_spine_ctes[:since]
        return taken

    def _dim_field_expr_from_planned(
        self, *, source_dataset: SlayerDataset, source_relation: str, leaf: str,
        bundle: Optional[ResolvedSourceBundle] = None,
    ) -> Expression:
        col = next(
            (c for c in source_dataset.fields if c.name == leaf), None,
        )
        if col is None:
            raise ValueError(
                f"Field {leaf!r} not found on dataset "
                f"{source_dataset.name!r}",
            )
        resolved = self._resolve_sql(sql=col.definition_sql, name=col.name, dataset_name=source_relation,
                                     type=col.datatype, field=col)
        if bundle is None:  # no stage, so no zone: as stored
            if is_list_position(col):
                return self._dialect.read_list_position(resolved)
            read = self._dialect.read_column(column=resolved, zoned=self._dialect.is_zoned_db_type(col.db_type))
            return self._dialect.read_field(value=read, money=self._dialect.is_money_db_type(col.db_type))
        return self._read(resolved, field=col, dataset=source_dataset, bundle=bundle)

    def _bucket_source_expr(
        self, *, source: ValueKey, scope, source_dataset, source_relation: str, bundle,
    ) -> Expression:
        """Untruncated value of a bucket's ``source`` in ``scope``, registering the relationship paths it reads."""
        if not isinstance(source, (FieldKey, FieldSqlKey)):
            return render_value_key(key=source, ctx=RenderContext(scope=scope, dialect=self._dialect))
        if isinstance(source, FieldSqlKey):
            scope.resolve(source)
        return self._raw_time_col_expr_for_planned(
            time_field=source, source_dataset=source_dataset,
            source_relation=source_relation, bundle=bundle, scope=scope,
        )

    def _raw_time_col_expr_for_planned(
        self, *, time_field, source_dataset: SlayerDataset, source_relation: str, bundle: ResolvedSourceBundle,
        scope: ScopeFrame,
    ) -> Expression:
        """Untruncated value of a field bucket source."""

        if isinstance(time_field, FieldKey):
            return scope.resolve(time_field)
        if isinstance(time_field, FieldSqlKey):
            if time_field.path:
                joined_dataset = self._walk_relationship_path_dataset(
                    source_dataset=source_dataset, path=time_field.path,
                    bundle=bundle,
                )
                if joined_dataset is None:
                    raise ValueError(
                        f"Time dimension references derived field "
                        f"{time_field.field_name!r} over relationship path "
                        f"{'.'.join(map(display_token, time_field.path))!r} which does not "
                        f"resolve from the source bundle.",
                    )
                # A joined derived TIME dim whose sql crosses a further relationship must anchor inner refs at the
                # host-path alias, not the bare direct-join alias, or the FROM references an unjoined table.
                expanded = self._expand_derived_field_ast(
                    source_dataset=joined_dataset,
                    source_relation=self._join_alias(root=source_relation, path=tuple(time_field.path)),
                    field_name=time_field.field_name,
                    bundle=bundle,
                    owner_path=tuple(time_field.path),
                    root_relation=source_relation,
                    cast=False,
                )
                owner = joined_dataset
            else:
                expanded = self._expand_derived_field_ast(
                    source_dataset=source_dataset,
                    source_relation=source_relation,
                    field_name=time_field.field_name,
                    bundle=bundle,
                    cast=False,
                )
                owner = source_dataset
            return self._derived_read(expanded, declared=owner.get_field(time_field.field_name))
        raise NotImplementedError(
            f"Unsupported TimeTruncKey field type: {type(time_field).__name__}",
        )

    def _expand_derived_field_ast(
        self, *, source_dataset: SlayerDataset, source_relation: str, field_name: str, bundle: ResolvedSourceBundle,
        owner_path: KeyPath = (),
        root_relation: "Optional[str]" = None,
        crossed_paths: "Optional[Set[KeyPath]]" = None,
        cast: bool = True,
    ) -> Expression:
        """Expand a ``FieldSqlKey`` target to SQL, casting the value to its
        declared type (a bare field is skipped) and desugaring any ``DatasetField.filter``
        to ``CASE WHEN <filter> THEN <value> END``. The type CAST rides
        the VALUE, so the filter CASE needs no outer cast. ``cast=False`` skips the
        type CAST for a raw-time expression (``DATE_TRUNC`` needs the untruncated
        timestamp, not a lossy ``CAST(... AS TIMESTAMP)``)."""
        col = next(
            (c for c in source_dataset.fields if c.name == field_name), None,
        )
        if col is None:
            raise ValueError(
                f"Derived field {field_name!r} not found on dataset "
                f"{source_dataset.name!r}",
            )
        resolver_root = root_relation if root_relation is not None else source_relation
        value, predicate = expand_field_definition_parts_ast(
            field=col, dataset=source_dataset, alias_path=source_relation,
            datasets_by_name=bundle.datasets_by_name, dialect=self.dialect,
            owner_path=owner_path, alias_resolver=self._join_alias_resolver(resolver_root),
            crossed_paths=crossed_paths, read=mark_read,
        )
        value = apply_ast_rewrites(tree=value, target_dialect=self._dialect, parse_dialect=self._dialect)
        value = self._dialect.read_field(value=value, money=self._dialect.is_money_db_type(col.db_type))
        if cast:
            value = _wrap_cast_for_type(dialect=self._dialect, expr=value, dt=self._field_cast_type(col))
        if predicate is not None:
            predicate = apply_ast_rewrites(tree=predicate, target_dialect=self._dialect, parse_dialect=self._dialect)
        return apply_reads(wrap_field_filter_ast(value=value, predicate=predicate), dialect=self._dialect,
                           setting=zone_setting(bundle))

    def _joined_paths_in_sql(
        self, *, sql_expr: Expression, source_relation: str, source_dataset,
        bundle,
    ) -> List[KeyPath]:
        """Collect the relationship paths referenced by table qualifiers inside an"""
        return collect_root_scope_joined_paths(
            parsed=sql_expr,
            source_dataset=source_dataset,
            source_relation=source_relation,
            bundle=bundle,
        )

    def _resolve_where_filter_relationships_via_scope(
        self, *, planned_query, scope: ScopeFrame,
        skip_filter_ids: Optional[Set[str]] = None,
    ) -> None:
        """Register into ``scope.relationship_paths`` the relationship paths every WHERE-phase filter"""

        skip = skip_filter_ids or set()
        for fp in _lower_positions(planned_query).filters:
            if fp.phase != Phase.ROW or fp.id in skip:
                continue
            for p in self._value_key_relationship_paths(
                key=fp.expression.value_key, source_dataset=scope.root_dataset,
                source_relation=scope.root_relation, bundle=scope.bundle,
            ):
                scope.relationship_paths.add(p)

    def _value_key_relationship_paths(  # NOSONAR(S3776) — one cohesive recursive ValueKey-tree walk; complexity is the per-key-type dispatch.
        self, *, key, source_dataset, source_relation: str, bundle,
    ) -> List[KeyPath]:
        """Relationship paths a typed filter ``ValueKey`` tree references"""

        out: List[KeyPath] = []

        def _add(path: KeyPath) -> None:
            for i in range(1, len(path) + 1):
                prefix = tuple(path[:i])
                if prefix and prefix not in out:
                    out.append(prefix)

        def _derived_paths(*, dataset, relation, field_name, owner_path) -> None:
            crossed: Set[KeyPath] = set()
            self._expand_derived_field_ast(
                source_dataset=dataset, source_relation=relation,
                field_name=field_name, bundle=bundle, owner_path=owner_path,
                crossed_paths=crossed,
            )
            for p in sorted(crossed, key=lambda t: (len(t), path_order(t))):
                if p not in out:
                    out.append(p)

        def _walk(k) -> None:
            if isinstance(k, FieldKey):
                _add(k.path)
            elif isinstance(k, FieldSqlKey):
                _add(k.path)
                dataset = (
                    self._walk_relationship_path_dataset(
                        source_dataset=source_dataset, path=k.path, bundle=bundle,
                    ) if k.path
                    else source_dataset
                )
                if dataset is not None:
                    _derived_paths(
                        dataset=dataset,
                        relation="__".join(map(display_token, k.path)) if k.path else source_relation,
                        field_name=k.field_name,
                        owner_path=tuple(k.path),
                    )
            elif isinstance(k, ArithmeticKey):
                for o in k.operands:
                    _walk(o)
            elif isinstance(k, ScalarCallKey):
                for a in k.args:
                    _walk(a)
            elif isinstance(k, InKey):
                _walk(k.field)
            elif isinstance(k, (CastKey, ListSetKey)):
                _walk(k.source)

        _walk(key)
        return out

    def _resolve_aggregation_def(
        self,
        *,
        key,
        source_dataset,
        src_leaf: str,
    ):
        """Look up the dataset-level ``Aggregation`` definition for ``key.agg``,"""
        if isinstance(key, SourceMeasureKey):
            return None
        if key.distinct or key.order:
            return None  # SQL's ARRAY_AGG, whatever the owner defines
        agg_def = aggregation_definition(owner=source_dataset, agg=key.agg)
        if agg_def is None and key.agg not in _BUILTIN_BAREARG_AGGS_LOCAL_SLICE:
            raise AggregationNotAllowedError(
                field=src_leaf,
                agg=key.agg,
                reason=(
                    f"unknown aggregation {key.agg!r} — not a built-in "
                    f"and not defined in {source_dataset.name!r}."
                    f"aggregations."
                ),
            )
        return agg_def

    def _validate_aggregate_kwarg_paths(
        self,
        *,
        key,
        source,
        src_leaf: str,
    ) -> None:
        """Reject CROSS-DATASET aggregates' kwarg field refs whose relationship path"""

        # A host-locus aggregate's inputs are certified from the home by the
        # compiler and the scope registers each kwarg's relationship path; the gate keeps
        # guarding target-rooted producers.
        if not source.path or _is_host_grain(key):
            return
        for kname, kval in key.kwargs:
            leaf = next((
                r for r in parameter_row_leaves(kval)
                if isinstance(r, (FieldKey, FieldSqlKey)) and r.path != source.path
            ), None)
            if leaf is not None:
                raise AggregationNotAllowedError(
                    field=src_leaf,
                    agg=key.agg,
                    reason=(
                        f"kwarg {kname!r} references "
                        f"{type(leaf).__name__} with path {leaf.path!r}; "
                        f"aggregate source path is {source.path!r}. "
                        f"Cross-dataset kwargs must share the source's "
                        f"relationship path."
                    ),
                )

    def _agg_param_exprs(
        self, *, key, expression: Optional[str], scope: ScopeFrame,
        resolved: "Optional[Dict[str, ResolvedAggKwarg]]" = None,
        skip: frozenset = frozenset(),
    ) -> "Dict[str, ResolvedAggKwarg]":
        """The one parameter render path: a pre-resolved value wins, a scalar renders as a
        literal, a row value key through ``scope``; a marker string is never SQL."""
        reads = self._expression_reads(agg=key.agg, expression=expression)
        out: "Dict[str, ResolvedAggKwarg]" = {}
        for name, value in key.kwargs:
            if name in skip:
                continue
            if resolved and name in resolved:
                out[name] = resolved[name]
            elif isinstance(value, str):
                if name in reads:
                    raise TypeError(
                        f"Aggregation {key.agg!r} parameter {name!r} is unbound text "
                        f"{value!r}; a parameter binds at query binding, never as SQL text."
                    )
            elif _is_row_param(value):
                out[name] = ResolvedAggKwarg(
                    value=scope.resolve(value),
                    input_type=aggregation_source_type(value, field_type=scope.field_type),
                )
            elif isinstance(value, VALUE_KEY_TYPES):
                raise RuntimeError(
                    f"Aggregation {key.agg!r} parameter {name!r} ({type(value).__name__}) "
                    f"reached the renderer unattached."
                )
            else:
                out[name] = ResolvedAggKwarg(value=_literal(value), input_type=literal_type(value))
        return out

    def _expression_reads(self, *, agg: str, expression: Optional[str]) -> frozenset:
        """The parameter names ``agg`` reads: its expression's placeholders, else a built-in's own."""
        if expression is None:
            return frozenset(BUILTIN_AGGREGATION_PARAM_ORDER.get(agg, ()))
        return self._expression_template(agg_name=agg, expression=expression).placeholder_names

    def _walk_relationship_path_dataset(
        self, *, source_dataset: SlayerDataset, path: Sequence[PathToken], bundle: ResolvedSourceBundle,
    ) -> Optional[SlayerDataset]:
        """The terminal dataset of a relationship ``path`` walked from ``source_dataset``
        via the shared walker (tokens may be edge names or reverse hops)."""
        return resolved_terminal(
            root=source_dataset, path=tuple(path),
            datasets_by_name=bundle.datasets_by_name,
        )

    def _build_agg_render_spec_from_planned(  # NOSONAR(S3776) — sequential isinstance dispatch over StarKey / FieldKey / FieldSqlKey with helper extractions for aggregation-def lookup, kwarg path validation, and explicit-time-arg resolution. Further splitting would scatter the per-source-kind contract.
        self,
        *,
        slot: Optional[ValueSlot],
        key,
        source_dataset: SlayerDataset,
        source_relation: str,
        full_alias: str,
        bundle: Optional[ResolvedSourceBundle] = None,
        resolved_agg_kwargs: "Optional[Dict[str, ResolvedAggKwarg]]" = None,
        scope: Optional[ScopeFrame] = None,
    ) -> AggRenderSpec:
        """Build an ``AggRenderSpec`` from a planned aggregate slot so"""
        if restricts_own_rows(key):
            raise RuntimeError(
                f"{key_display(key)}: a FILTER on a non-built-in aggregation restricts its producer's rows; "
                f"it never renders inline.",
            )
        # slot may be None for a HAVING term whose aggregate isn't a projection slot; the result type is then unknown
        # (no outer CAST).
        slot_type = slot.type if slot is not None else None
        source = key.source
        if isinstance(source, StarKey):
            # Reject any non-count aggregation on * (sum(*) would render as SUM(*)); enforce here so invalid SQL can't be
            # emitted.
            if key.agg != "count":
                raise ValueError(
                    f"Aggregation {key.agg!r} not allowed with metric "
                    f"'*' — use 'count(<dataset>.*)' for COUNT(*)."
                )
            owner = (
                aggregation_owner(
                    root=source_dataset, source=source, datasets_by_name=bundle.datasets_by_name,
                ) if bundle is not None else None
            ) or source_dataset
            agg_def = self._resolve_aggregation_def(key=key, source_dataset=owner, src_leaf="*")
            expression = rendered_expression(agg=key.agg, definition=agg_def)
            if key.args or (key.kwargs and not expression):
                raise ValueError(
                    f"'count(*)' takes no args or kwargs; got "
                    f"args={key.args!r}, kwargs={key.kwargs!r}."
                )
            star_scope = scope or self._throwaway_frame(
                dataset=source_dataset, relation=source_relation,
                bundle=bundle or ResolvedSourceBundle(dialect=self.dialect, population=source_dataset),
            )
            return AggRenderSpec(
                name="",
                sql=None,
                # A key-carried FILTER counts the passing rows.
                value=None if key.filter is None else self._passing_value(
                    key.filter, value=exp.Literal.number(1), scope=star_scope,
                ),
                aggregation=key.agg,
                alias=full_alias,
                dataset_name=source_relation,
                type=slot_type,
                expression=expression,
                agg_kwargs=self._agg_param_exprs(
                    key=key, expression=expression, resolved=resolved_agg_kwargs, scope=star_scope,
                ),
            )
        param_scope = scope or self._throwaway_frame(
            dataset=source_dataset, relation=source_relation,
            bundle=bundle or ResolvedSourceBundle(dialect=self.dialect, population=source_dataset),
        )
        input_type = aggregation_source_type(source, field_type=param_scope.field_type)
        element_type = (
            value_type(source, field_type=param_scope.field_type)
            if list_valued(key, field_type=param_scope.field_type) else None
        )
        if isinstance(source, (FieldKey, FieldSqlKey)):
            host_grain_root: Optional[str] = None
            if source.path and _is_host_grain(key) and bundle is not None:
                terminal = self._walk_relationship_path_dataset(
                    source_dataset=source_dataset, path=source.path, bundle=bundle,
                )
                if terminal is not None:
                    source_dataset = terminal
                    # Qualify through the generation AliasAllocator, not a raw __.join, so the alias matches what
                    # _build_from_and_joins emitted.
                    host_grain_root = source_relation
                    source_relation = self._join_alias(
                        root=source_relation, path=source.path,
                    )
            src_leaf = (
                source.leaf
                if isinstance(source, FieldKey)
                else source.field_name
            )
            # first/last render through a ranked-kernel producer, never this spec builder — a plain render would
            # silently drop the ranking.
            if is_ranked(key):
                raise RuntimeError(
                    f"first/last aggregate {key!r} reached the plain aggregate "
                    f"renderer; it must render through a ranked-kernel "
                    f"producer."
                )
            agg_def = self._resolve_aggregation_def(
                key=key, source_dataset=source_dataset, src_leaf=src_leaf,
            )
            self._validate_aggregate_kwarg_paths(
                key=key, source=source, src_leaf=src_leaf,
            )
            col = next(
                (c for c in source_dataset.fields if c.name == src_leaf),
                None,
            )
            if col is None:
                raise ValueError(
                    f"Aggregate source field {src_leaf!r} not found "
                    f"on dataset {source_dataset.name!r}",
                )
            # A FieldSqlKey source expands its value (inner bare refs qualify to
            # source_relation) and desugars any DatasetField.filter to CASE WHEN here;
            # a plain physical column stays bare for the aggregate.
            if isinstance(source, FieldSqlKey) and bundle is not None:
                # The declared-type CAST is baked into the value, so the aggregate must not re-cast it.
                read_value = self._expand_derived_field_ast(
                    source_dataset=source_dataset,
                    source_relation=source_relation,
                    field_name=col.name,
                    bundle=bundle,
                    owner_path=source.path if host_grain_root is not None else (),
                    root_relation=host_grain_root,
                )
                sql_text = None
                field_type = None
            else:
                sql_text = col.definition_sql
                field_type = col.datatype
                read_value = self._resolve_sql(sql=sql_text, name=col.name, dataset_name=source_relation,
                                               type=field_type, field=col)
                if bundle is not None:
                    read_value = self._read(read_value, field=col, dataset=source_dataset, bundle=bundle)
            expression = rendered_expression(agg=key.agg, definition=agg_def)
            return AggRenderSpec(
                name=col.name,
                sql=sql_text,
                measure=isinstance(key, SourceMeasureKey),
                aggregation=key.agg,
                alias=full_alias,
                dataset_name=source_relation,
                type=slot_type,
                field_type=field_type,
                input_type=input_type,
                element_type=element_type,
                value=read_value,
                agg_kwargs=self._agg_param_exprs(
                    key=key, expression=expression, resolved=resolved_agg_kwargs, scope=param_scope,
                ),
                expression=expression,
                time_field=None,
                **self._array_agg_parts(key, scope=param_scope),
            )
        if isinstance(source, _AGGREGATED_EXPRESSIONS):
            # Same-dataset expression source — render the row-level
            # expression to SQL text; every dispatch kind downstream
            # (simple / distinct / percentile / dialect hook / expression
            # ``{value}``) receives it exactly like a derived-field body.
            assert not isinstance(source, TimePointCmpKey)  # lowered by the checker before planning
            expr_leaf = expression_source_leaf(source)
            agg_def = self._resolve_aggregation_def(
                key=key, source_dataset=source_dataset, src_leaf=expr_leaf,
            )
            # One resolver for leaves, attached placeholders, derived fields and relationship-path registration.
            value = apply_ast_rewrites(
                tree=param_scope.resolve(source), target_dialect=self._dialect, parse_dialect=self._dialect,
            )
            expression = rendered_expression(agg=key.agg, definition=agg_def)
            return AggRenderSpec(
                name=expr_leaf,
                sql=None,
                value=value,
                aggregation=key.agg,
                alias=full_alias,
                dataset_name=source_relation,
                type=slot_type,
                field_type=None,
                input_type=input_type,
                element_type=element_type,
                agg_kwargs=self._agg_param_exprs(
                    key=key, expression=expression, resolved=resolved_agg_kwargs, scope=param_scope,
                ),
                expression=expression,
                time_field=None,
                **self._array_agg_parts(key, scope=param_scope),
            )
        raise NotImplementedError(
            f"AggregateKey source {type(source).__name__} not supported.",
        )

    def _picked_array_agg_parts(
        self, key: AggregateKey, *, ctx: RenderContext, field_type: FieldTypeFn, inner_cols: List[Expr], table: str,
        prefix: str, pick: Callable[[Expression, Optional[DataType]], Expression],
    ) -> Dict[str, Any]:
        """An ``ARRAY_AGG``'s order keys and ``FILTER`` condition picked once per row of ``table`` beside its value
        (appended to ``inner_cols``), as the reducer over ``table`` reads them."""
        def column(alias: str) -> exp.Column:
            return exp.Column(this=exp.to_identifier(alias), table=exp.to_identifier(table))

        order: List[ArrayAggOrder] = []
        for i, (o, d, n) in enumerate(zip(key.order, key.descending, key.nulls_first)):
            alias = f"{prefix}o{i}"
            if not key.distinct:  # a DISTINCT orders by its argument
                inner_cols.append(pick(render_value_key(key=o, ctx=ctx), aggregation_source_type(
                    o, field_type=field_type)).as_(exp.to_identifier(alias)))
            order.append(ArrayAggOrder(value=column(alias), descending=d, nulls_first=n))
        mask = None
        if key.filter is not None:
            alias = f"{prefix}m"
            passing = exp.Case(ifs=[exp.If(this=render_value_key(key=key.filter, ctx=ctx), true=exp.Literal.number(1))],
                               default=exp.Literal.number(0))
            inner_cols.append(pick(passing, DataType.INTEGER).as_(exp.to_identifier(alias)))
            mask = exp.EQ(this=column(alias), expression=exp.Literal.number(1))
        return {"distinct": key.distinct, "order": tuple(order), "mask": mask, "argument": key_display(key.source)}

    def _array_agg_parts(self, key: AggregateKey, *, scope: ScopeFrame) -> Dict[str, Any]:
        """An ``ARRAY_AGG``'s render-spec parts: its ``DISTINCT``, ``ORDER BY`` keys and row-excluding ``FILTER``."""
        if not filters_rows(key):
            return {}
        ctx = RenderContext(scope=scope, dialect=self._dialect)
        return {
            "distinct": key.distinct,
            "order": tuple(ArrayAggOrder(value=render_value_key(key=o, ctx=ctx), descending=d, nulls_first=n)
                           for o, d, n in zip(key.order, key.descending, key.nulls_first)),
            "mask": None if key.filter is None else render_value_key(key=key.filter, ctx=ctx),
            "argument": key_display(key.source),
        }

    def _passing_value(self, condition, *, value: Expression, scope: ScopeFrame) -> exp.Case:
        """``CASE WHEN <condition> THEN <value> END``: ``value`` on the rows a FILTER keeps."""
        passing = render_value_key(key=condition, ctx=RenderContext(scope=scope, dialect=self._dialect))
        return exp.Case(ifs=[exp.If(this=passing, true=value)])

    def _semi_join_restricted(
        self, select: exp.Select, *, planned_query, source_dataset, source_relation: str, bundle,
    ) -> exp.Select:
        """``select`` restricted by each semi-join group pushed into this producer plan: a ``WHERE`` conjunct, or a
        keyed join of its root relation."""
        groups = getattr(planned_query, "semi_join_filters", None) or []
        if not groups:
            return select
        allocator = self._gen_allocator or self._new_allocator()
        keyed: List[_KeyedRestriction] = []
        for group in groups:
            restriction = self._build_semi_join_exists(
                group=group, source_dataset=source_dataset, source_relation=source_relation, bundle=bundle,
                allocator=allocator,
            )
            if isinstance(restriction, _KeyedRestriction):
                keyed.append(restriction)
            else:
                select = select.where(restriction)
        if keyed:
            select = self._restricted_root(select, alias=source_relation, keyed=keyed, allocator=allocator)
        return select

    def _hop_dataset(self, *, name: str, bundle: ResolvedSourceBundle) -> SlayerDataset:
        dataset = bundle.get_referenced_dataset(name)
        if dataset is None and bundle.population is not None \
                and bundle.population.name == name:
            dataset = bundle.population
        if dataset is None:
            raise ValueError(
                f"Semi-join hop target {name!r} is not in the resolved "
                f"source bundle."
            )
        return dataset


    def _build_semi_join_exists(
        self, *, group: SemiJoinFilter, source_dataset: SlayerDataset, source_relation: str,
        bundle: ResolvedSourceBundle, allocator,
    ) -> "Expression | _KeyedRestriction":
        """One semi-join group lowering its join product, in this dialect's form (``_restriction``)."""
        list_of = source_dataset.list_of
        return self._restriction(
            parts_at=lambda root, keyed: self._pushed_parts(
                group=group, source_dataset=source_dataset, root=root, keyed=keyed, bundle=bundle,
                allocator=allocator),
            root=source_relation,
            keyed_root=lambda root, paths: self._build_from_and_joins(
                source_dataset=source_dataset, source_relation=root, joined_paths=paths, bundle=bundle),
            allocator=allocator,
            list_parent=None if list_of is None else (lambda root: self._join_alias(root=root, path=(list_of[1],))),
        )

    def _pushed_parts(
        self, *, group: SemiJoinFilter, source_dataset: SlayerDataset, root: str, keyed: bool,
        bundle: ResolvedSourceBundle, allocator,
    ) -> "_SemiJoinParts | Expression":
        """``group`` at ``root``: outer-attached hops (parent outside the group) hang off ``root``; ``keyed`` joins every
        attached value it reads inside. A group over the root's own list alone is a plain condition."""
        limit = self._dialect.max_identifier_bytes

        def _alias(path) -> str:
            return allocator.alias_for(root=root, path=tuple(path), limit=limit)

        in_group = {tuple(h.node_path) for h in group.hops}
        node_datasets = {(): source_dataset.name, **{tuple(h.node_path): h.to for h in group.hops}}

        def _table(hop: SemiJoinHop, leading: bool) -> Tuple[Expression, str]:
            if hop.lateral is None:
                relation = self._emit_relation(
                    dataset=self._hop_dataset(name=hop.to, bundle=bundle), alias=_alias(hop.node_path),
                    bundle=bundle,
                )
                return (mark_untrusted(relation) if hop.untrusted else relation), "CROSS"
            parent_path = tuple(hop.node_path[:-1])
            relation = self._list_relation(
                parent=bundle.datasets_by_name[node_datasets[parent_path]], field=hop.lateral,
                parent_alias=_alias(parent_path), alias=_alias(hop.node_path), bundle=bundle, leading=leading,
            )
            return relation.relation, relation.join_kind

        # An attached value a conjunct reads joins inside the subquery, on its members at their hop aliases, after every
        # attached value its members read; one on the outer row reads the outer row's join, unless ``keyed``.
        reads = _grain_dependency_order(
            k for c in group.conjuncts for k in walk_value_keys(c) if isinstance(k, AttachedKey))
        attached = [
            (key, allocator.allocate("_sj_attached"), self._gen_attached_ctes[key.attach])
            for key in reads if keyed or _joined_in_semi_join(key)
        ]
        outer = {} if keyed else {
            key: self._gen_attached_ctes[key.attach].answer.value() for key in reads if not _joined_in_semi_join(key)}
        # Conjunct refs carry tree-node paths, so the same allocator resolves
        # them to the hop aliases; root-local refs read ``root``.
        ctx = RenderContext(
            scope=self._scope_frame(
                dataset=source_dataset, relation=root,
                bundle=bundle, allocator=allocator, node_datasets=node_datasets,
                attached_fields={
                    **outer,
                    **{key: cols.answer.model_copy(update={"cte_name": alias}).value() for key, alias, cols in attached},
                },
            ),
            dialect=self._dialect,
            filters=FilterFacilities(
                cast_field_sql=True, paren_comparison_operands=True,
            ),
        )
        conjuncts = []
        for key in group.conjuncts:
            rendered = render_value_key(key=key, ctx=ctx)
            conjuncts.append(exp.Paren(this=rendered) if isinstance(rendered, (exp.And, exp.Or)) else rendered)
        attach_joins = [
            (exp.Table(this=exp.to_identifier(cols.cte_name), alias=exp.TableAlias(this=exp.to_identifier(alias))),
             build_grain_joinback_condition(pairs=self._keyed_pairs([
                 (render_value_key(key=member, ctx=ctx), grain_alias_field(alias=cols.grain[slot][0], table=alias), member)
                 for slot, member in key.on
             ], right_types=[cols.grain[slot][1] for slot, _ in key.on]), dialect=self._dialect))
            for key, alias, cols in attached
        ]
        leaves, plain = _leaf_list_predicates(group=group, conjuncts=conjuncts, alias=_alias,
                                              pinned=[on for _, on in attach_joins])
        conditions = [*plain, *(
            self._element_test(hop=hop, predicates=predicates, node_datasets=node_datasets,
                               source_relation=root, bundle=bundle, alias=_alias)
            for hop, predicates in leaves
        )]
        rest = [h for h in group.hops if all(h is not hop for hop, _ in leaves)]
        if not rest:
            assert not attached, "a semi-join reading an attached value has a hop to join it beside"
            combined = _conjunction(conditions)
            assert combined is not None
            return combined
        hop_names = {_alias(p): n for p, n in node_datasets.items()}

        def hop_dataset(table: str) -> Optional[SlayerDataset]:
            return self._aliased_hop_dataset(
                name=hop_names.get(table), source_dataset=source_dataset, bundle=bundle)

        ops = _SemiJoinOps(
            alias=_alias,
            col=lambda table, name, quoted: self._key_read(
                table=table, name=name, quoted=quoted, dataset=hop_dataset(table), bundle=bundle),
            table=_table,
            attached={
                tuple(h.node_path) for h in rest
                if tuple(h.node_path[:-1]) not in in_group
            },
            computed=lambda table, key: self._computed_key(key=key, dataset=hop_dataset(table), alias=table,
                                                           bundle=bundle),
            condition=lambda hop: self._semi_join_condition(
                hop=hop, hops=group.hops, alias_at=_alias, dataset_at=hop_dataset, bundle=bundle,
                outer=lambda path: self._outer_hops(
                    path=path, in_group=in_group, source_dataset=source_dataset, alias_at=_alias, bundle=bundle)),
        )
        if keyed:
            root_paths = self._paths_above(group=group, attached=[k for k, _, _ in attached],
                                           source_dataset=source_dataset, root=root, bundle=bundle)
            unbound = [p for p in root_paths if not all(
                not is_lateral_edge(edge) and trusted_to_one(edge=edge, target_dataset=target)
                for edge, target in self._oriented_hop_chain(source_dataset=source_dataset, path=p, bundle=bundle))]
            return _SemiJoinParts(ops=ops, hops=rest, conditions=conditions, attach_joins=attach_joins,
                                  root_paths=root_paths, unbound_paths=unbound, dataset_at=hop_dataset)
        # Outer reads share the spine with its correlation columns, which are named after source keys.
        allocator.reserve(*_spine_projection(ops=ops, hops=rest)[0].values())
        rebound, outer_reads = _spine_outer_reads(
            ons=[on for _, on in attach_joins], spine=_alias(CORRELATION_PATH), allocator=allocator,
            inner_aliases={*(_alias(h.node_path) for h in rest), *(alias for _, alias, _ in attached)},
        )
        return _SemiJoinParts(ops=ops, hops=rest, conditions=conditions, attach_joins=attach_joins, rebound=rebound,
                              outer_reads=outer_reads)

    def _paths_above(
        self, *, group: SemiJoinFilter, attached: Sequence[AttachedKey], source_dataset: SlayerDataset, root: str,
        bundle,
    ) -> List[KeyPath]:
        """The relationship paths above ``group``'s hops that it reads: its conjuncts', its attached values' members'
        and its first hops' parents."""
        in_group = {tuple(h.node_path) for h in group.hops}
        paths: Set[KeyPath] = set()
        for key in [*group.conjuncts, *(member for k in attached for _, member in k.on)]:
            paths.update(self._value_key_relationship_paths(
                key=key, source_dataset=source_dataset, source_relation=root, bundle=bundle))
        paths.update(tuple(h.node_path[:i]) for h in group.hops for i in range(1, len(h.node_path)))
        above = [p for p in paths if not any(p[:i] in in_group for i in range(1, len(p) + 1))]
        return _prefix_closed(sorted(above, key=lambda p: (len(p), path_order(p))))

    def _aliased_hop_dataset(
        self, *, name: Optional[str], source_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
    ) -> Optional[SlayerDataset]:
        if name is None:
            return None
        return source_dataset if name == source_dataset.name else self._hop_dataset(name=name, bundle=bundle)

    def _element_test(
        self, *, hop, predicates: List[Expression], node_datasets, source_relation: str, bundle: ResolvedSourceBundle, alias,
    ) -> Expression:
        """Some non-NULL element of the leaf list hop satisfies every predicate (read on its parent's row)."""
        parent_path = tuple(hop.node_path[:-1])
        parent = bundle.datasets_by_name[node_datasets[parent_path]]
        col = parent.get_field(hop.lateral)
        assert col is not None
        relation = alias(parent_path) if parent_path else source_relation
        values = self._throwaway_frame(dataset=parent, relation=relation, bundle=bundle).resolve(
            FieldSqlKey(dataset=parent.name, field_name=hop.lateral) if col.needs_expansion else FieldKey(leaf=hop.lateral),
        )
        return self._dialect.list_exists(
            values, alias=exp.to_identifier(alias(hop.node_path)), element=col.element_type,
            predicate=exp.and_(*predicates) if predicates else exp.true(),
        )

    def _build_where_having_from_planned(  # NOSONAR(S3776) — one cohesive pass over the lowered entries routing each to WHERE / HAVING / POST by phase, with the per-carrier (typed vs Mode-A text) rendering inline. Splitting the phase routing from the rendering would thread slot_by_key / first_last_state / where_parts / having_parts through helpers without simplifying anything.
        self,
        *,
        planned_query,
        source_relation: str,
        source_dataset,
        bundle,
        skip_filter_ids: Optional[Set[str]] = None,
        aliases_by_slot_id: Optional[Dict[str, List[str]]] = None,
        regroup_env: Optional[Dict[Any, Expression]] = None,
        dimension_values: Optional[Dict[Any, Expression]] = None,
    ):
        """HAVING renders over the grouped SELECT's ``dimension_values`` (``None``: no HAVING)."""

        skip = skip_filter_ids or set()
        slot_by_key: Dict[Any, Any] = {
            s.key: s
            for s in planned_query.slots
        }
        where_parts: List[Expression] = []
        having_parts: List[Expression] = []
        for fp in _lower_positions(planned_query).filters:
            if fp.id in skip:
                continue
            if fp.phase == Phase.POST:
                continue
            if fp.phase not in (Phase.ROW, Phase.AGGREGATE):
                raise NotImplementedError(
                    f"unsupported filter phase "
                    f"{fp.phase!r}. filter id={fp.id!r}."
                )
            # An AGGREGATE-phase filter on a LOCAL aggregate renders as HAVING; a cross-dataset ref raises in the walker
            # (it routes via the per-plan CTE).
            having = fp.phase == Phase.AGGREGATE
            if having and dimension_values is None:
                continue
            target_parts = having_parts if having else where_parts
            ctx = self._filter_render_context(
                source_dataset=source_dataset,
                source_relation=source_relation,
                bundle=bundle,
                slot_by_key=slot_by_key,
                aliases_by_slot_id=aliases_by_slot_id,
                regroup_env=regroup_env,
            )
            if having:
                ctx = ctx.model_copy(update={
                    "scope": None, "dimension_values": dimension_values,
                })
            target_parts.append(_grouped(render_value_key(key=fp.expression.value_key, ctx=ctx)))
            if not having:
                target_parts.extend(self._prefilters(
                    key=fp.expression.value_key, source_dataset=source_dataset, source_relation=source_relation,
                    bundle=bundle, frame_fields=_framing_fields(planned_query),
                ))

        return _conjunction(where_parts), _conjunction(having_parts)

    def _prefilters(
        self, *, key, source_dataset: SlayerDataset, source_relation: str, bundle, frame_fields: FrozenSet[ValueKey],
    ) -> List[Expression]:
        """Under a zone, each top-level comparison of a converted dataset column with a time point also compares the
        stored column with the point widened by two days (any two zones differ by at most 26 hours), in the stored
        column's type, so the filter stays prunable; omitted on a frame bound and where the dialect cannot write that
        literal."""
        if self._dialect.time_zone is None:
            return []
        out: List[Expression] = []
        for conjunct in split_top_level_and(key):
            comparison = _point_comparison(conjunct, frame_fields=frame_fields)
            if comparison is None:
                continue
            field_key, value, op = comparison
            raw = self._raw_read(key=field_key, source_dataset=source_dataset, source_relation=source_relation,
                                 bundle=bundle)
            if raw is not None:
                out.extend(self._widened_bounds(column=raw[0], instant=raw[1], op=op, value=value))
        return out

    def _widened_bounds(self, *, column: Expression, instant: bool, op: str, value: datetime) -> List[Expression]:
        out: List[Expression] = []
        for bound_op, moved in _widened(op, value):
            literal = (self._dialect.instant_literal(moved) if instant
                       else self._dialect.build_temporal_literal(value=moved, dt=DataType.DATETIME))
            if literal is not None:
                out.append(COMPARISON_NODES[bound_op](this=column.copy(), expression=literal))
        return out

    def _raw_read(
        self, *, key: FieldKey, source_dataset: SlayerDataset, source_relation: str, bundle,
    ) -> Optional[Tuple[Expression, bool]]:
        """The stored read of a converted dataset column ``key`` and whether it holds instants; ``None`` for any
        other read."""
        owner = self._walk_relationship_path_dataset(source_dataset=source_dataset, path=key.path, bundle=bundle) \
            if key.path else source_dataset
        field = owner.get_field(key.leaf) if owner is not None else None
        if owner is None or field is None or not field.is_base or owner.name in bundle.stage_displays:
            return None
        instant = self._dialect.holds_instant(datatype=field.datatype, db_type=field.db_type)
        source = source_zone(field, dataset=owner, setting=zone_setting(bundle))
        if not instant and (field.datatype is not DataType.DATETIME or source in (None, CIVIL) or is_spine(owner)):
            return None
        alias = self._join_alias(root=source_relation, path=tuple(key.path)) if key.path else source_relation
        column = exp.Column(this=field.column(self._dialect), table=exp.to_identifier(alias))
        return self._read(column, field=field, dataset=owner, bundle=bundle, path=tuple(key.path),
                          context=STORED, reads_naive=False), instant

    @staticmethod
    def _is_nontrivial_derived(dataset: SlayerDataset, name: str) -> bool:
        """True iff ``name`` is a field on ``dataset`` whose ``DatasetField.sql`` is a"""
        col = next((c for c in dataset.fields if c.name == name), None)
        return col is not None and col.definition_sql is not None and not is_trivial_base(
            field=col,
        )

    def _filter_agg_builder(
        self, *, source_dataset, source_relation: str, bundle, scope: ScopeFrame,
    ):
        """The WHERE/HAVING aggregate seam: render a local"""

        def build(agg_key, slot, having_full_alias) -> Expression:
            anchor = source_anchor_path(agg_key.source)
            if anchor:
                raise NotImplementedError(
                    f"cross-dataset aggregate ref in filter (path={anchor!r}) "
                    f"routes via the per-plan CTE, not inline HAVING."
                )
            having_kwargs = self._resolve_agg_kwargs_for_key(key=agg_key, scope=scope)
            synth = self._build_agg_render_spec_from_planned(
                slot=slot, key=agg_key, source_dataset=source_dataset,
                source_relation=source_relation, full_alias=having_full_alias,
                bundle=bundle, resolved_agg_kwargs=having_kwargs, scope=scope,
            )
            agg_expr, _is_agg = self._build_agg(synth)
            return agg_expr

        return build

    def _filter_render_context(
        self, *, source_dataset, source_relation: str, bundle,
        slot_by_key=None, aliases_by_slot_id=None, regroup_env=None,
    ) -> RenderContext:
        """A ``RenderContext`` for the WHERE/HAVING filter family, over a"""
        scope = self._throwaway_frame(
            dataset=source_dataset, relation=source_relation, bundle=bundle,
            attached_fields=regroup_env,
        )
        return RenderContext(
            scope=scope,
            dialect=self._dialect,
            # Kept when HAVING drops the scope: booleans read as numbers need declared types.
            field_type=scope.field_type,
            filters=FilterFacilities(
                slot_by_key=slot_by_key or {},
                aliases_by_slot_id=aliases_by_slot_id or {},
                agg_builder=self._filter_agg_builder(
                    source_dataset=source_dataset,
                    source_relation=source_relation,
                    bundle=bundle,
                    scope=scope,
                ),
                cast_field_sql=True,
                paren_comparison_operands=True,
            ),
        )

    def _outer_wrapper_alias_facilities(
        self, *, slot_by_key, cross_dataset_agg_slot_to_cm: Dict[str, AttachedValue], aliases_by_slot_id,
    ) -> AliasFacilities:
        """Precompute the outer-WHERE slot→qualified-column map as an"""
        slot_id_by_key: Dict[Any, str] = {}
        available_alias_by_slot_id: Dict[str, str] = {}
        table_by_slot_id: Dict[str, str] = {}
        value_by_slot_id: Dict[str, Expression] = {}
        for key, slot in slot_by_key.items():
            sid = slot.id
            cm_entry = cross_dataset_agg_slot_to_cm.get(sid)
            if cm_entry is not None:
                alias, table = cm_entry.field_name, cm_entry.cte_name
                value_by_slot_id[sid] = cm_entry.value()
            else:
                aliases = aliases_by_slot_id.get(sid) or []
                if not aliases:
                    continue
                alias, table = aliases[0], "_base"
            slot_id_by_key[key] = sid
            available_alias_by_slot_id[sid] = alias
            table_by_slot_id[sid] = table
        return AliasFacilities(
            slot_id_by_key=slot_id_by_key,
            available_alias_by_slot_id=available_alias_by_slot_id,
            table_by_slot_id=table_by_slot_id,
            value_by_slot_id=value_by_slot_id,
        )

    def _build_outer_trim_wrap_select(
        self,
        *,
        base_select: exp.Select,
        planned_query,
        source_relation: str,
        aliases_by_slot_id: Dict[str, List[str]],
        slots_by_id: Dict[str, Any],
        bundle,
    ) -> exp.Select:
        """Wrap a no-transform base SELECT in the public outer wrap, trimming hidden columns."""
        return self._public_outer_wrap(
            inner=base_select,
            public_aliases=_cycle_public_aliases_in_projection_order(
                planned_query=planned_query,
                slots_by_id=slots_by_id,
                aliases_by_slot_id=aliases_by_slot_id,
            ),
            order_terms=self._host_order_terms(
                planned_query=planned_query,
                source_relation=source_relation,
                slots_by_id=slots_by_id,
                bundle=bundle,
                aliases_by_slot_id=aliases_by_slot_id,
            ),
            planned_query=planned_query,
            stage_keys=self._stage_key_columns(planned_query, aliases_by_slot_id=aliases_by_slot_id),
        )

    def _stage_key_columns(
        self, planned_query, *, aliases_by_slot_id: Mapping[str, List[str]],
    ) -> List[Tuple[str, str]]:
        """``(inner alias, stage column)`` of each hidden grain column a stage a later stage reads keeps."""
        if not self._gen_keep_stage_keys:
            return []
        return [(aliases_by_slot_id[sid][0], name) for sid, name in planned_query.stage_keys]

    def _public_outer_wrap(
        self,
        *,
        inner: exp.Select,
        public_aliases: Sequence[str],
        order_terms: Sequence[exp.Ordered],
        planned_query,
        stage_keys: Sequence[Tuple[str, str]] = (),
    ) -> exp.Select:
        """``SELECT <public> FROM (<inner>) AS _outer``: the inner's ``WITH`` hoisted, then ordered and paginated; a stage a
        later stage reads keeps its hidden grain columns (``stage_keys``, each ``(inner alias, stage column)``)."""
        with_ = inner.args.get("with_")
        if with_ is not None:
            inner.set("with_", None)
        outer = exp.Select().select(*(
            exp.Column(this=exp.to_identifier(alias, quoted=True))
            for alias in public_aliases
        ), *(
            exp.alias_(exp.Column(this=exp.to_identifier(src, quoted=True)), exp.to_identifier(name, quoted=True))
            for src, name in stage_keys
        )).from_(
            exp.Subquery(this=inner, alias=exp.to_identifier(OUTER_WRAP_ALIAS)),
        )
        if with_ is not None:
            outer.set("with_", with_)
        return self._order_and_paginate(
            select=outer, order_terms=order_terms, planned_query=planned_query,
        )

    def _order_and_paginate(
        self, *, select: exp.Select, order_terms: Sequence[exp.Ordered], planned_query,
    ) -> exp.Select:
        """``select`` with ``order_terms`` and the plan's dialect pagination applied."""
        for term in order_terms:
            select = select.order_by(term)
        return self._dialect.apply_pagination(
            select, limit=planned_query.limit, offset=planned_query.offset,
        )

    def _host_order_terms(
        self,
        *,
        planned_query,
        source_relation: str,
        slots_by_id: dict,
        source_dataset=None,
        bundle=None,
        aliases_by_slot_id: Optional[Dict[str, List[str]]] = None,
        select: Optional[exp.Select] = None,
    ) -> List[exp.Ordered]:
        """ORDER BY terms resolved against a base SELECT with no CTE chain."""
        scoped_order = _lower_positions(planned_query).order
        env = self._host_base_order_env(
            scoped_order=scoped_order,
            source_relation=source_relation,
            slots_by_id=slots_by_id,
            source_dataset=source_dataset,
            bundle=bundle,
            aliases_by_slot_id=aliases_by_slot_id,
        )
        if select is not None:
            env.projection = {
                a.alias: a.this for a in select.expressions if isinstance(a, exp.Alias) and a.alias
            }
        return [term for entry in scoped_order for term in resolve_order_term(entry=entry, env=env)]

    def _apply_planned_order_limit(
        self,
        *,
        select: exp.Select,
        planned_query,
        source_relation: str,
        slots_by_id: dict,
        source_dataset=None,
        bundle=None,
        aliases_by_slot_id: Optional[Dict[str, List[str]]] = None,
    ) -> exp.Select:
        """ORDER BY / LIMIT / OFFSET for a base SELECT with no CTE chain."""
        return self._order_and_paginate(
            select=select,
            order_terms=self._host_order_terms(
                planned_query=planned_query,
                source_relation=source_relation,
                slots_by_id=slots_by_id,
                source_dataset=source_dataset,
                bundle=bundle,
                aliases_by_slot_id=aliases_by_slot_id,
                select=select,
            ),
            planned_query=planned_query,
        )

    def _host_base_order_env(
        self,
        *,
        scoped_order: List[ScopedOrder],
        source_relation: str,
        slots_by_id: dict,
        source_dataset,
        bundle,
        aliases_by_slot_id: Optional[Dict[str, List[str]]],
    ) -> OrderEnv:
        """Name every order slot the base SELECT produces, under the scope the"""
        env = OrderEnv(dialect=self._dialect)
        for order_entry in scoped_order:
            slot = slots_by_id.get(order_entry.slot_id)
            if slot is None:
                # Deliberately not an early raise: leaving the slot absent makes the resolver report it, so every path
                # reports it the same way.
                continue
            getattr(env, order_entry.scope.value)[order_entry.slot_id] = (
                self._host_base_order_ref(
                    slot=slot,
                    source_relation=source_relation,
                    source_dataset=source_dataset,
                    bundle=bundle,
                    aliases_by_slot_id=aliases_by_slot_id,
                )
            )
        return env

    def _host_base_order_ref(  # NOSONAR(S3776) — per-key-kind resolution of ONE hidden slot to a base-SELECT reference (materialised alias vs split row emission vs local derived expansion). Each branch is a distinct contract with its own invariant; splitting them scatters the chain that makes their order meaningful.
        self,
        *,
        slot,
        source_relation: str,
        source_dataset,
        bundle,
        aliases_by_slot_id: Optional[Dict[str, List[str]]],
    ) -> Expression:
        """How one slot's value is NAMED in the base SELECT."""

        if not slot.hidden:
            # Order on the SAME full dotted alias the projection emits, not the flat declared_name, which names a column
            # the SELECT never projects.
            return exp.Column(
                this=exp.to_identifier(
                    self._full_alias_for_slot(
                        slot=slot, source_relation=source_relation,
                        alias_index={},
                    ),
                    quoted=True,
                ),
            )

        aliases = (
            aliases_by_slot_id.get(slot.id, [])
            if aliases_by_slot_id is not None
            else []
        )
        # A grain member no column shows is a ``_base`` column of its own.
        if aliases and (isinstance(slot.key, _MATERIALISED_ORDER_KINDS) or is_slot_composite(slot.key)
                        or slot.is_dimension):
            return exp.Column(this=exp.to_identifier(aliases[0], quoted=True))

        # A hidden ROW column ordered in an UNGROUPED query emits a split <relation>.<column> reference (the row is the
        # grain, so the bare ref is legal and Law 1 pulls the join in).
        key = slot.key
        row_key = key.source if isinstance(key, TimeTruncKey) else key
        if source_dataset is not None and bundle is not None and isinstance(row_key, FieldKey):
            return self._scope_frame(
                dataset=source_dataset, relation=source_relation, bundle=bundle,
                allocator=self._gen_allocator or self._new_allocator(),
            ).resolve(row_key)

        # A local derived ORDER BY column renders through the same expansion a projected derived dimension gets, so both
        # spellings sort identically.
        if (
            source_dataset is not None
            and bundle is not None
            and isinstance(row_key, FieldSqlKey)
            and not row_key.path
        ):
            expr = self._derived_field_expr(
                key=row_key, source_dataset=source_dataset,
                source_relation=source_relation, bundle=bundle,
            )
            if expr is not None:
                return expr

        # A hidden row-level expression in an ungrouped query renders in place over the host's
        # rows; its relationship paths were collected with the order slots.
        if (
            source_dataset is not None and bundle is not None and slot.phase == Phase.ROW
            and is_slot_composite(key)
        ):
            frame = self._scope_frame(
                dataset=source_dataset, relation=source_relation, bundle=bundle,
                allocator=self._gen_allocator or self._new_allocator(),
            )
            return render_value_key(key=key, ctx=RenderContext(scope=frame, dialect=self._dialect))

        raise NotImplementedError(
            f"ORDER BY references a hidden slot (id={slot.id!r}, key="
            f"{type(slot.key).__name__}) that was not resolved at plan "
            f"time — this is an internal invariant violation."
        )




def generate_from_planned(
    planned_query,
    *,
    bundle,
    dialect: str = "postgres",
) -> str:
    """Render a ``PlannedQuery`` to SQL."""
    generator = SQLGenerator(dialect=dialect)
    generator._gen_splice_chain = getattr(bundle, "splice_chain", ())
    generator._gen_splice_failures = getattr(bundle, "splice_failures", {})
    return cast(str, generator.generate_from_planned(planned_query, bundle=bundle))


def _finish_statement(
    statement: exp.Select,
    *,
    dialect: "str | SqlDialect",
    aliases: Sequence[str] = (),
    exempt: frozenset[str] = frozenset(),
    policy_scoped: bool = False,
    pretty: bool = True,
    minted: AbstractSet[str] = frozenset(),
) -> str:
    """The one render of a composed statement: text, then identifier fitting, scope validation and the limit check;
    ``minted``: the column names composing it minted."""
    d = _as_dialect(dialect)
    _refuse_unsafe_window_reads(statement)
    _prune_window_layers(statement)
    rewritten, encoded = d.encode_names(d.rewrite_statement(project_untrusted_hops(statement, minted=minted)), exempt=exempt)
    text = d.fit_emitted(d.masked(rewritten.sql(dialect=d.sqlglot_name, pretty=pretty)), aliases=aliases,
                         exempt=exempt | encoded)
    maybe_validate_scopes(text.sql, dialect=d.sqlglot_name, allow_rls_correlation=policy_scoped,
                          minted_columns=minted)
    d.assert_fits(text, exempt=exempt)
    return text.sql


def _user_authored_exemptions(
    *, bundle: ResolvedSourceBundle, dialect: "str | SqlDialect",
) -> frozenset[str]:
    """Over-limit identifier-shaped tokens from every user-authored raw-SQL surface
    in ``bundle`` — dataset ``sql``/``sql_table``/``filters`` and per-field
    ``name``/``sql``/``filter`` across the source, referenced, per-stage source and
    inline-extension datasets. These pass through emission
    unfitted; SLayer-generated query-backed dataset SQL and synthetic stage-schema
    datasets (built later) are deliberately excluded."""
    d = dialect if isinstance(dialect, SqlDialect) else get_dialect(dialect)
    limit = d.max_identifier_bytes
    if limit is None:
        return frozenset()

    def _col_surfaces(col) -> list[str]:
        # ``fields`` entries may still be raw dicts (not yet coerced to DatasetField).
        if not isinstance(col, dict):
            texts = [col.name, col.definition_sql, col.filter, portable_text(col.expression), *col.native_texts]
            return [s for s in texts if s]
        expression = col.get("expression")
        texts = [col.get("name"), col.get("sql"), col.get("filter")]
        if isinstance(expression, str):
            texts.append(expression)
        elif isinstance(expression, dict):
            texts += [expression.get("sql"),
                      *(e.get("expression") for e in expression.get("nonportable_dialects") or [] if isinstance(e, dict))]
        return [s for s in texts if isinstance(s, str) and s]

    surfaces: List[str] = []
    datasets = [
        *([bundle.population] if bundle.population is not None else []),
        *bundle.referenced_datasets,
        *bundle.stage_source_datasets.values(),
    ]
    for dataset in datasets:
        surfaces.extend(s for s in (dataset.source,) if s)
        surfaces.extend(dataset.filters)
        for col in dataset.fields:
            surfaces.extend(_col_surfaces(col))
    tokens: set[str] = set()
    quote_styles = [d._identifier_quote_anchors()]
    for text in surfaces:
        tokens.update(
            overlimit_tokens(
                text, limit=limit, quote_styles=quote_styles,
                lexis=d.identifier_masking_lexis,
            )
        )
    return frozenset(tokens)


def _bound_windows(*, dataset: SlayerDataset, windows: Optional[AbstractSet[str]]) -> List[DatasetField]:
    """The windowed fields ``_emit_relation`` materialises for ``windows`` (all when ``None``); raises the dataset's
    binding error, or a demanded field's."""
    if dataset.binding_error is not None:
        raise dataset.binding_error
    if windows is not None and not windows:
        return []
    windowed = [c for c in dataset.fields if c.windowed]
    failed = next((c.binding_error for c in windowed if c.binding_error is not None and c.name in (windows or ())),
                  None)
    if failed is not None:
        raise failed
    return [c for c in windowed if c.binding_error is None]


def _stage_relation(*, planned, is_root: bool) -> Optional[str]:
    """A stage's CTE name; ``None`` for the root."""
    if is_root:
        return None
    if planned.stage_schema is None:
        raise ValueError(
            "non-root stage must carry a stage_schema for CTE chaining; "
            f"source_relation={planned.source_relation!r}",
        )
    return planned.stage_schema.relation_name


_DATASET_STAMP = "slayer_model"


_WINDOW_LAYER = "slayer_window_layer"


def _dependency_layers(reads: Dict[str, Set[str]], *, dataset: str) -> List[List[str]]:
    """Windowed fields by dependency depth (each reads only shallower ones); a cycle raises."""
    depth: Dict[str, int] = {}

    def visit(name: str, path: KeyPath) -> int:
        if name in path:
            cycle = [*path[path.index(name):], name]
            raise DatasetFieldCycleError(cycle=[(dataset, n) for n in cycle])
        if name not in depth:
            depth[name] = 1 + max((visit(r, (*path, name)) for r in sorted(reads[name])), default=-1)
        return depth[name]

    for name in reads:
        visit(name, ())
    return [[n for n in reads if depth[n] == d] for d in range(max(depth.values(), default=-1) + 1)]


_UNSAFE_WINDOWS = "slayer_unsafe_windows"


class _WindowRefused(Exception):
    """The ``windows`` of a relation that can't be materialised; ``error`` is what a read of them raises."""

    def __init__(self, error: Exception, *, windows: AbstractSet[str]) -> None:
        super().__init__(str(error))
        self.error = error
        self.windows = set(windows)


def _refused_out(
    refused: _WindowRefused, *, demand: Optional[AbstractSet[str]], keep: Set[str], reads: Dict[str, Set[str]],
    unsafe: Dict[str, Exception],
) -> Set[str]:
    """``keep`` without ``refused``'s windows and their readers, now ``unsafe``; a demanded build propagates the
    refusal of the demanded windows it reaches."""
    failed = refused.windows & keep
    if not failed:
        raise refused.error from None
    lost = _read_closure(_reversed(reads), start=failed)
    if demand is not None:
        raise _WindowRefused(refused.error, windows=set(demand) & lost) from None
    for name in lost:
        unsafe.setdefault(name, refused.error)
    return keep - set(unsafe)


def _raiser(error: Exception) -> Callable[[], Exception]:
    """``error`` behind a function: node meta is deep-copied with the tree, and a copied exception loses its fields."""
    return lambda: error


def _to_one_hop(chain: List[Tuple[OrientedRelationship, SlayerDataset]]) -> bool:
    edge, target = chain[-1]
    return not is_lateral_edge(edge) and provably_to_one(edge=edge, target_dataset=target)


def _reversed(reads: Dict[str, Set[str]]) -> Dict[str, Set[str]]:
    """Each window's readers."""
    return {name: {reader for reader, deps in reads.items() if name in deps} for name in reads}


def _refuse_unsafe_window_reads(statement: Expression) -> None:
    """Refuse a statement reading, in its own scope, a window its relation left unmaterialised."""
    if not any(n.meta.get(_UNSAFE_WINDOWS) for n in statement.find_all(exp.Subquery, exp.Table)):
        return
    for scope in traverse_scope(statement):
        for column in scope.columns:
            source = scope.sources.get(column.table)
            relation = source.expression.parent if isinstance(source, Scope) else source
            unsafe = relation.meta.get(_UNSAFE_WINDOWS) if isinstance(relation, Expr) else None
            if unsafe and column.name in unsafe:
                raise unsafe[column.name]()


def _read_closure(reads: Dict[str, Set[str]], *, start: AbstractSet[str]) -> Set[str]:
    """``start`` and every windowed field it reads, transitively."""
    out: Set[str] = set()
    todo = [n for n in start if n in reads]
    while todo:
        name = todo.pop()
        if name not in out:
            out.add(name)
            todo.extend(reads[name])
    return out


def _prune_window_layers(statement: Expression) -> None:
    """Drop each materialised window column no reference reads, each join of a layer no kept column reads, and each
    layer left without a column."""
    changed = True
    while changed:
        changed = _prune_window_columns(statement) | _prune_window_joins(statement)
    for layer in _window_layers(statement):
        if not any(isinstance(p, exp.Alias) for p in layer.this.expressions):
            inner = layer.this.args["from_"].this
            inner.set("alias", layer.args["alias"])
            inner.meta.update({k: v for k, v in layer.meta.items() if k != _WINDOW_LAYER})
            layer.replace(inner)


def _window_layers(statement: Expression) -> List[exp.Subquery]:
    return [n for n in statement.find_all(exp.Subquery) if n.meta.get(_WINDOW_LAYER)]


def _prune_window_columns(statement: Expression) -> bool:
    read = {c.name for c in statement.find_all(exp.Column)}
    unread = [p for layer in _window_layers(statement) for p in layer.this.expressions
              if isinstance(p, exp.Alias) and p.alias not in read]
    for projection in unread:
        projection.pop()
    return bool(unread)


def _prune_window_joins(statement: Expression) -> bool:
    pruned = False
    for layer in _window_layers(statement):
        select = layer.this
        joins = select.args.get("joins") or []
        dead = [join for join in joins if join.this.alias_or_name not in _tables_read(select, joins=joins, skip=join)]
        for join in dead:
            join.pop()
        pruned = pruned or bool(dead)
    return pruned


def _tables_read(select: exp.Select, *, joins: List[exp.Join], skip: exp.Join) -> Set[str]:
    others = [*select.expressions, *(j.args.get("on") for j in joins if j is not skip)]
    return {c.table for n in others if n is not None for c in n.find_all(exp.Column)}


def _stamp_dataset(relation: Expression, *, dataset) -> Expression:
    """Mark ``relation`` as reading persisted ``dataset``."""
    relation.meta[_DATASET_STAMP] = dataset.name
    return relation


def read_datasets(statement: Expression) -> Set[str]:
    """Names of the datasets whose relations ``statement`` contains."""
    return {
        stamp for node in statement.find_all(exp.Table, exp.Subquery)
        if (stamp := node.meta.get(_DATASET_STAMP)) is not None
    }


def _holds_equality(condition: Expression, *, right: Set[str]) -> bool:
    """Whether a join condition's conjuncts hold an equality of a column of each side."""
    conjuncts = list(condition.flatten()) if isinstance(condition, exp.And) else [condition]
    for c in conjuncts:
        if isinstance(c, exp.EQ) and isinstance(c.this, exp.Column) and isinstance(c.expression, exp.Column):
            sides = {c.this.table in right, c.expression.table in right}
            if sides == {True, False}:
                return True
    return False


def _qualified(column: str, *, table: str) -> exp.Column:
    """``table.column``: a minted relation alias unquoted, a column name quoted."""
    return exp.Column(this=exp.to_identifier(column, quoted=True), table=exp.to_identifier(table))


def _orderable(field: Optional[DatasetField]) -> bool:
    """Whether a keyless operand's row number may order by ``field``."""
    return field is not None and field.datatype not in (DataType.ARRAY, DataType.OPAQUE)


def _prefix_closed(paths: Iterable[KeyPath]) -> List[KeyPath]:
    """``paths`` with every prefix, each parent before its children."""
    return list(dict.fromkeys(path[:i] for path in paths for i in range(1, len(path) + 1)))


def _as_dialect(dialect: "str | SqlDialect") -> SqlDialect:
    return dialect if isinstance(dialect, SqlDialect) else get_dialect(dialect)


class PlannedStatement(BaseModel):
    """A composed statement before its single render, with what that render fits and exempts."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    statement: exp.Select
    dialect: "str | SqlDialect"
    aliases: List[str] = Field(default_factory=list)
    exempt: FrozenSet[str] = frozenset()
    kept_stages: Set[str] = Field(default_factory=set)
    #: The column names composing the statement minted.
    minted: FrozenSet[str] = frozenset()
    #: The relationships it joins by a condition, and those of them with no key pair.
    conditioned: Tuple[str, ...] = ()
    keyless: Tuple[str, ...] = ()

    def render(self, *, policy_scoped: bool = False) -> str:
        """The statement's one render (``policy_scoped``: a session policy rewrote it)."""
        return _finish_statement(
            self.statement, dialect=self.dialect, aliases=self.aliases, exempt=self.exempt,
            policy_scoped=policy_scoped, minted=self.minted,
        )

    def mint_probe(self, *, policy_scoped: bool = False) -> TypeProbe:
        """The statement (built with ``type_probe``) as a :class:`TypeProbe`, minted at its one render."""

        def render(tree: Expr) -> str:
            assert isinstance(tree, exp.Select)
            return _finish_statement(
                tree, dialect=self.dialect, aliases=self.aliases, exempt=self.exempt, policy_scoped=policy_scoped,
                pretty=False, minted=self.minted,
            )

        return mint_type_probe(self.statement, dialect=_as_dialect(self.dialect), render=render)


def build_planned_statement(
    planned_queries,
    *,
    bundle,
    dialect: "str | SqlDialect" = "postgres",
    projection_aliases: "Sequence[str]" = (),
    type_probe: bool = False,
    keep_root_keys: bool = False,
) -> PlannedStatement:
    """Compose a multi-stage DAG (``plan_stages`` output) as one statement, its settings attached;
    spliced stages nothing reaches are pruned. ``type_probe`` bounds it by the dialect's type probe;
    ``keep_root_keys`` keeps the root's hidden grain columns (the root is a stage)."""
    kept: Set[str] = set()

    def build() -> exp.Select:
        kept.clear()
        return project_untrusted_hops(_build_planned_stages_ast(
            planned_queries, bundle=bundle, dialect=dialect, kept_stages=kept, keep_root_keys=keep_root_keys,
        ))

    with collecting_minted() as minted:
        statement = _native_asof_retried(build)
    conditioned, keyless = conditioned_hops(statement)
    maybe_check_zoned_reads(statement, datasets=_statement_datasets(planned_queries, bundle=bundle),
                            stamp=_DATASET_STAMP)
    if type_probe:
        statement = _as_dialect(dialect).type_probe(statement)
    spine_sizes = [p.spine.size for p in planned_queries if p.spine is not None]
    if spine_sizes:
        _as_dialect(dialect).attach_sequence_setting(statement, size=max(spine_sizes))
    _as_dialect(dialect).attach_time_setting(statement)
    # Length-fit over-limit projection aliases from the plan-derived canonical keys, not parsed off the SQL —
    # BigQuery can't parse a backticked dotted alias.
    return PlannedStatement(
        statement=statement, dialect=dialect, aliases=list(projection_aliases),
        exempt=_user_authored_exemptions(bundle=bundle, dialect=dialect), kept_stages=kept,
        minted=frozenset(minted), conditioned=tuple(conditioned),
        keyless=tuple(keyless),
    )


def _reads_native_asof_end(statement: Expression) -> bool:
    """Whether ``statement`` reads the windowed end a native as-of join of it does not materialise."""
    ends = {n.meta[_NATIVE_ASOF_END] for n in statement.walk() if _NATIVE_ASOF_END in n.meta}
    return bool(ends) and any((c.table, c.name) in ends for c in statement.find_all(exp.Column))


def _native_asof_retried(build: Callable[[], exp.Select]) -> exp.Select:
    """``build()``; rebuilt without native as-of joins when it reads one's unmaterialised windowed end. Every render
    entry composes through it."""
    statement = build()
    if not _reads_native_asof_end(statement):
        return statement
    token = _NATIVE_ASOF.set(False)
    try:
        return build()
    finally:
        _NATIVE_ASOF.reset(token)


#: The comparisons a pre-filter widens, and each with its operands swapped.
_PREFILTER_OPS = frozenset({">=", ">", "<", "<=", "="})
_FLIPPED_OPS = {">=": "<=", ">": "<", "<": ">", "<=": ">="}
_PREFILTER_MARGIN = timedelta(days=2)


def _framing_fields(planned) -> FrozenSet[ValueKey]:
    """The time fields whose bounds frame a window or transform of ``planned`` (none when it has neither)."""
    frames = any(
        isinstance(k, TRANSFORM_KINDS) or (isinstance(k, AggregateKey) and any(name == "window" for name, _ in k.kwargs))
        for root in plan_value_keys(planned) for k in walk_value_keys(root)
    )
    return frozenset(planned.frame_bound_fields) if frames else frozenset()


def _widened(op: str, value: datetime) -> List[Tuple[str, datetime]]:
    """The stored-column bounds implied by ``column <op> value`` across any two zones; one past the calendar's ends
    is omitted."""
    out: List[Tuple[str, datetime]] = []
    if op not in ("<", "<=") and value - datetime.min >= _PREFILTER_MARGIN:
        out.append((">=", value - _PREFILTER_MARGIN))
    if op not in (">=", ">") and datetime.max - value >= _PREFILTER_MARGIN:
        out.append(("<", value + _PREFILTER_MARGIN))
    return out


def _statement_datasets(planned_queries, *, bundle) -> Dict[str, SlayerDataset]:
    """Every dataset a statement's stages resolve, by name."""
    out = dict(bundle.datasets_by_name)
    for planned in planned_queries:
        if planned.statement_bundle is not None:
            out.update(planned.statement_bundle.datasets_by_name)
    return out


def generate_planned_stages(
    planned_queries,
    *,
    bundle,
    dialect: "str | SqlDialect" = "postgres",
    projection_aliases: "Sequence[str]" = (),
    kept_stages: "Optional[Set[str]]" = None,
    read_set: "Optional[Set[str]]" = None,
) -> str:
    """Render a multi-stage DAG (``plan_stages`` output) to one SQL string; the stage relations
    emitted land in ``kept_stages``, the datasets the statement reads in ``read_set``."""
    built = build_planned_statement(
        planned_queries, bundle=bundle, dialect=dialect, projection_aliases=projection_aliases,
    )
    if kept_stages is not None:
        kept_stages.update(built.kept_stages)
    if read_set is not None:
        read_set.update(read_datasets(built.statement))
    return built.render()


def _renamed_stage_entry(planned: PlannedQuery, *, relation: str, body: exp.Select, bundle: ResolvedSourceBundle,
                         dialect: "str | SqlDialect", depends_on: List[str]) -> CteEntry:
    """A stage's CTE: ``body`` renamed to the stage's flat column names."""
    assert planned.stage_schema is not None  # _stage_relation guarantees it
    return CteEntry(
        name=relation,
        query=build_flat_rename_wrapper(
            stage=planned.stage_schema.display_name,
            source_relation=planned.stage_field_relation,
            inner=body,
            expected_columns=[c.name for c in planned.stage_schema.fields],
            dialect=_as_dialect(dialect).sqlglot_name,
            population=bundle.population,
        ),
        depends_on=depends_on,
    )


def _stamped_stage_bundle(planned: PlannedQuery):
    """A multi-stage plan's per-stage bundle."""
    bundle = planned.statement_bundle
    if bundle is None:
        raise ValueError(
            f"stage {planned.source_relation!r} carries no stamped per-stage bundle; "
            "multi-stage plans come from plan_stages",
        )
    return bundle


def _raise_failed_read(planned: PlannedQuery, *, unbuilt: Dict[str, VariableError]) -> None:
    """Raise the failure of a stage ``planned`` reads, so a stage over a failed stage fails with it."""
    failed = next((unbuilt[r] for r in planned.stage_reads if r in unbuilt), None)
    if failed is not None:
        raise failed


def _non_root_stage_entries(
    generator: "SQLGenerator", planned: PlannedQuery, *, relation: str, bundle, dialect: "str | SqlDialect",
    seeds: Set[str],
) -> List[CteEntry]:
    """A non-root stage's CTE entries; adds the relations the statement reads from it to ``seeds``."""
    if planned.relation is not None:
        with generator._stage_scope(relation), generator._in_zone(bundle):
            body = generator._joined_stage(planned, bundle=bundle)
        return [CteEntry(name=relation, query=body, depends_on=list(planned.stage_reads))]
    generator._gen_keep_stage_keys = True
    try:
        with generator._stage_scope(relation), generator._in_zone(bundle):
            statement = generator._build_from_planned(planned, bundle=bundle, reuse_allocator=True)
            hoisted, body = generator._split_ast_ctes(statement)
    finally:
        generator._gen_keep_stage_keys = False
    if not is_spliced(planned):
        seeds.update([relation, *(h.name for h in hoisted)])
    return [
        *_with_stage_reads(entries=hoisted, reads=planned.stage_reads),
        _renamed_stage_entry(
            planned, relation=relation, body=body, bundle=bundle, dialect=dialect,
            depends_on=_merged_deps([h.name for h in hoisted], generator._reuse_deps_of(relation),
                                    planned.stage_reads),
        ),
    ]


def _build_planned_stages_ast(
    planned_queries: List[PlannedQuery], *, bundle, dialect: "str | SqlDialect", kept_stages: "Optional[Set[str]]" = None,
    keep_root_keys: bool = False,
) -> exp.Select:
    """Compose a multi-stage DAG (``plan_stages`` output) as one statement AST."""
    if not planned_queries:
        raise ValueError("generate_planned_stages requires at least one stage")
    if len(planned_queries) == 1:
        return _build_single_stage_ast(planned_queries[0], bundle=bundle, dialect=dialect,
                                       keep_root_keys=keep_root_keys)

    schema_by_name = {
        p.stage_schema.relation_name: p.stage_schema
        for p in planned_queries
        if p.stage_schema is not None
    }

    # One generation scope spans every stage (shared allocator + rendered-producer map) so hoisted internal CTEs stay
    # globally unique and a shared producer renders once.
    set_relations = [p.set_relation for p in planned_queries if p.set_relation is not None]
    generator = SQLGenerator(dialect=dialect)
    generator.install_generation(reserve=[*schema_by_name, *(r.name for r in set_relations)])
    generator._gen_attached_types = _statement_attached_types(planned_queries)

    # Hoist each stage's internal CTEs and de-WITH its body into one flat WITH
    # assembled by declared edges (sql P6) — a nested WITH inside a stage CTE is
    # invalid on T-SQL. Every entry of a stage's statement declares that
    # statement's sibling reads; stage relations also declare their hoisted CTEs
    # and body reuses. Plan order is the insertion tiebreak (byte-stable output).
    _check_stage_order(planned_queries)
    generator._gen_stage_relations = frozenset(
        p.stage_schema.relation_name for p in planned_queries[:-1] if p.stage_schema is not None
    ) | {r.name for r in set_relations}
    generator._gen_shadowed_tables = _shadowed_tables(
        _statement_datasets(planned_queries, bundle=bundle), relations=generator._gen_stage_relations,
        dialect=generator._dialect)
    stage_entries: List[CteEntry] = []
    root_entries: List[CteEntry] = []
    root_final: Optional[exp.Select] = None
    seeds: Set[str] = set(planned_queries[-1].stage_reads)
    unbuilt: Dict[str, VariableError] = {}
    for planned in planned_queries:
        relation = _stage_relation(planned=planned, is_root=planned is planned_queries[-1])
        stage_bundle = _stamped_stage_bundle(planned)
        if planned.set_relation is not None:
            stage_entries.append(_set_relation_entry(planned.set_relation, dialect=_as_dialect(dialect)))
        generator._gen_stage_reads = frozenset(planned.stage_reads)
        generator._gen_splice_chain = stage_bundle.splice_chain
        generator._gen_splice_failures = stage_bundle.splice_failures
        if relation is None:
            _raise_failed_read(planned, unbuilt=unbuilt)
            generator._gen_keep_stage_keys = keep_root_keys
            try:
                with generator._stage_scope(None), generator._in_zone(stage_bundle):
                    statement = generator._build_from_planned(planned, bundle=stage_bundle, reuse_allocator=True)
                    root_entries, root_final = generator._split_root_ctes(statement)
            finally:
                generator._gen_keep_stage_keys = False
            root_entries = _with_stage_reads(entries=root_entries, reads=planned.stage_reads)
            continue
        rendered = dict(generator._gen_rendered_producers or {})
        try:
            _raise_failed_read(planned, unbuilt=unbuilt)
            stage_entries.extend(_non_root_stage_entries(
                generator, planned, relation=relation, bundle=stage_bundle, dialect=dialect, seeds=seeds,
            ))
        except VariableError as exc:
            generator._gen_rendered_producers = rendered  # a dropped stage's producers are not emitted
            unbuilt[relation] = exc  # raised only if the root reads this stage

    assert root_final is not None
    seeds.update(e.name for e in root_entries)
    shared = share_relations(
        entries=_hops_projected([*stage_entries, *root_entries]), final=project_untrusted_hops(root_final),
        stage_relations=generator._gen_stage_relations,
    )
    root_final = shared.final
    entries = reachable_cte_entries(
        entries=shared.entries, seeds={shared.survivor.get(s, s) for s in seeds},
    )
    kept =_kept_stage_relations(
        planned_queries, emitted={e.name for e in entries},
        stage_relations=generator._gen_stage_relations, survivor=shared.survivor,
    )
    if kept_stages is not None:
        kept_stages.update(kept)
    combined = assemble_with_chain(
        entries=entries, final=root_final,
        external_names=generator._external_cte_names(),
    )
    _unshadow(combined, relations=generator._gen_shadowed_tables)
    _fit_overlimit_identifiers(
        combined, dialect=dialect, exempt=_user_authored_exemptions(bundle=bundle, dialect=dialect),
        stage_fields={
            c.name for p in planned_queries[:-1] if p.stage_schema is not None
            for c in p.stage_schema.fields
        },
    )
    return combined


#: Marks a table reference reading a stored table that a stage relation of the statement is named like.
_PHYSICAL_TABLE = "slayer_physical_table"


def _shadowed_tables(datasets: Mapping[str, SlayerDataset], *, relations: AbstractSet[str],
                     dialect: SqlDialect) -> Dict[str, FrozenSet[str]]:
    """Each stage relation named like a table a stored dataset of the statement reads, to those datasets' names."""
    out: Dict[str, Set[str]] = {}
    for dataset in datasets.values():
        if dataset.source_queries or dataset.name in relations:
            continue
        table = dataset.source_table(dialect)
        if table is not None and table in relations:
            out.setdefault(table, set()).add(dataset.name)
    return {table: frozenset(names) for table, names in out.items()}


def _unshadow(statement: Expression, *, relations: Mapping[str, FrozenSet[str]]) -> None:
    """Rename in ``statement`` each stage relation named like a table it reads, so the table stays readable."""
    if not relations:
        return
    taken = {t.name for t in statement.find_all(exp.Table)} | {c.alias for c in statement.find_all(exp.CTE)}
    renamed: Dict[str, str] = {}
    for name in sorted(relations):
        fresh, n = f"{name}_stage", 1
        while fresh in taken:
            n += 1
            fresh = f"{name}_stage_{n}"
        taken.add(fresh)
        renamed[name] = fresh
    for cte in statement.find_all(exp.CTE):
        if cte.alias in renamed:
            cte.set("alias", exp.TableAlias(this=exp.to_identifier(renamed[cte.alias])))
    for table in statement.find_all(exp.Table):
        if table.name in renamed and not table.meta.get(_PHYSICAL_TABLE) and not table.args.get("db"):
            alias = table.alias or table.name
            table.set("this", exp.to_identifier(renamed[table.name]))
            if not table.alias:
                table.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))


def _statement_attached_types(planned_queries: Sequence[PlannedQuery]) -> Dict[str, AttachedType]:
    """The one attached-type table every stage of the statement carries."""
    table = planned_queries[0].attached_types
    if any(p.attached_types != table for p in planned_queries[1:]):
        raise RuntimeError("the stages of one statement carry different attached-type tables")
    return table


def _build_single_stage_ast(planned: PlannedQuery, *, bundle, dialect: "str | SqlDialect",
                            keep_root_keys: bool = False) -> exp.Select:
    """One-stage plan as one statement AST."""
    single = SQLGenerator(dialect=dialect)
    single._gen_keep_stage_keys = keep_root_keys
    single.install_generation()
    single._gen_attached_types = planned.attached_types
    # The stage's own universe: its query extensions overlaid.
    stage_bundle = planned.statement_bundle or bundle
    single._gen_splice_chain = getattr(stage_bundle, "splice_chain", ())
    single._gen_splice_failures = getattr(stage_bundle, "splice_failures", {})
    with single._stage_scope(None), single._in_zone(stage_bundle):
        statement = single._build_from_planned(planned, bundle=stage_bundle, reuse_allocator=True)
        top, final = single._split_top_ctes(statement)
    if not top:
        return final
    shared = share_relations(entries=_hops_projected(top), final=project_untrusted_hops(final))
    return assemble_with_chain(entries=shared.entries, final=shared.final)


def _hops_projected(entries: List[CteEntry]) -> List[CteEntry]:
    """``entries`` with every untrusted hop read through its distinct projection, so sharing compares final bodies."""
    for entry in entries:
        project_untrusted_hops(entry.query)
    return entries


def _kept_stage_relations(
    planned_queries: List[PlannedQuery], *, emitted: AbstractSet[str],
    stage_relations: AbstractSet[str], survivor: Mapping[str, str],
) -> Set[str]:
    """Stage relations the statement emits (directly or via their shared survivor); a kept spliced-conflict stage
    raises its conflict."""
    kept = {s for s in stage_relations if survivor.get(s, s) in emitted}
    for planned in planned_queries[:-1]:
        assert planned.stage_schema is not None
        if planned.splice_conflict and planned.stage_schema.relation_name in kept:
            raise ValueError(planned.splice_conflict)
    return kept


def _fit_overlimit_identifiers(
    tree, *, dialect: "str | SqlDialect", exempt: AbstractSet[str], stage_fields: AbstractSet[str],
) -> None:
    """Length-fit over-limit SLayer-minted identifiers in place the way the emission
    pass fits quoted ones: every unquoted one (stage identities, stage column
    references) and the stage column names wherever they occur, so a definition and
    its references agree; user-authored ``exempt`` names pass unless they name a
    stage column."""
    d = _as_dialect(dialect)
    if d.max_identifier_bytes is None:
        return
    for ident in tree.find_all(exp.Identifier):
        name = ident.name
        if name not in stage_fields and (ident.quoted or name in exempt):
            continue
        fitted = d.fit_alias(name)
        if fitted != name:
            ident.set("this", fitted)


def _check_stage_order(planned_queries) -> None:
    """Fail closed unless every stage's ``stage_reads`` names an earlier stage."""
    spelling = {
        p.stage_schema.relation_name: p.stage_schema.display_name
        for p in planned_queries if p.stage_schema is not None
    }
    earlier: Set[str] = set()
    for planned in planned_queries:
        name = (
            planned.stage_schema.relation_name
            if planned.stage_schema is not None else "<root>"
        )
        if planned.set_relation is not None:
            earlier.add(planned.set_relation.name)
        late = [r for r in planned.stage_reads if r not in earlier]
        if late:
            raise ValueError(
                f"stage {spelling.get(name, name)!r} reads sibling(s) "
                f"{[spelling.get(r, r) for r in late]!r} not planned before it; "
                "planned stages must be in dependency order",
            )
        earlier.add(name)


def _set_relation_entry(relation: PlannedSetRelation, *, dialect: SqlDialect) -> CteEntry:
    """``relation`` as a CTE: each input's columns, cast to the result types by position, combined left to right."""
    def branch(source: SetRelationInput) -> exp.Select:
        columns = []
        for column, name, data_type in zip(source.columns, relation.columns, relation.types):
            value = exp.Column(this=exp.to_identifier(column, quoted=True), table=exp.to_identifier(source.relation))
            value = _wrap_cast_for_type(dialect=dialect, expr=value, dt=dialect.declared_cast_type(data_type))
            columns.append(exp.alias_(value, exp.to_identifier(name, quoted=True)))
        return exp.select(*columns).from_(exp.to_table(source.relation))

    query: exp.Query = branch(relation.inputs[0])
    for source in relation.inputs[1:]:
        query = dialect.build_set_operation(relation.operation, all_rows=relation.all, left=query, right=branch(source),
                                            columns=relation.columns)
    return CteEntry(name=relation.name, query=cast(Expression, query), depends_on=[i.relation for i in relation.inputs])


def _merged_deps(*groups: Sequence[str]) -> List[str]:
    """Concatenate dependency lists, dropping repeats (first occurrence wins)."""
    return list(dict.fromkeys(d for group in groups for d in group))


def _with_stage_reads(*, entries: List[CteEntry], reads: Sequence[str]) -> List[CteEntry]:
    """``entries`` with their statement's sibling reads added as prerequisites."""
    if not reads:
        return entries
    return [
        e.model_copy(update={"depends_on": _merged_deps(e.depends_on, reads)})
        for e in entries
    ]
