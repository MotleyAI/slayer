"""The stage compiler: one elaborated stage or synthesized producer → ``PlannedQuery``.
Binding lives in ``bind_inputs``; typing and the checker in ``elaborate_env``."""

from __future__ import annotations

import functools
import hashlib
import itertools
import operator
from decimal import Decimal
from types import MappingProxyType
from typing import (
    AbstractSet,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Hashable,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    cast,
)

from pydantic import BaseModel, InstanceOf, ConfigDict, Field

from slayer.core.enums import DataType, RelationshipCardinality, JoinType
from slayer.core.errors import (
    AmbiguousRelationshipPathError, UnresolvableDimensionRelationshipError,
)
from slayer.core.keys import Hop, hop_spelling, PathToken, KeyPath, EdgeRole, child_edges, map_child_edges, is_attached_source, present_rows, without_present_rows, AttachedKey, CastKey, TRANSFORM_KINDS, WINDOW_OP, WindowKey, is_transform, transform_operands, is_slot_composite, display_token, is_framed_path, is_ranked_over_cells, token_anchor, AggregateKey, SourceMeasureKey, AggregateSource, Grain, ArithmeticKey, FieldKey, FieldSqlKey, InKey, LiteralKey, Phase, PREDICATE_COMPARISON_OPS, StarKey, TimeTruncKey, TransformKey, ValueKey, FillMemberKey, field_leaf, effective_root_grain, constituent_grain, attached_parameter_grain, substitute_value_keys, substitute_consumer_keys, walk_value_keys, is_kernel_requiring, is_ranked, restricts_own_rows, input_masked, split_top_level_and, window_kwarg_of, is_row_attach_root, attached_inputs, value_grain, NULL_SAFE_COMPARISON_OPS, NON_IDENTITY_KEY_FIELDS, spelled_key_field, operand_aggregates, operand_constituents, parameter_row_leaves, source_anchor_path, source_row_leaves, shift_offset_of, value_type, VALUE_KEY_TYPES, unanchored_leaves, cell_read_keys, written_grained_aggregates, without_defaulted_keys, anchor_token, is_reaggregation_key, ScalarCallKey, is_query_window, reroot_value_key, is_row_leaf
from slayer.core.names import spelled_name
from slayer.core.relationship_search import routes
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.core.minting import mint
from slayer.core.models import (
    Aggregation, DatasetField, EmptyValue, SlayerDataset, aggregation_definition, builtin_semantics, declared_columns,
    empty_value,
)
from slayer.core.refs import EXPRESSION_SOURCE_KINDS, first_bucket_remedy, key_display, legacy_class_name, shown_field
from slayer.engine.reference_closure import (
    aggregate_input_closure,
    field_default_key,
    first_unanalyzable_filter_field,
    first_unanalyzable_input_field,
    first_unanalyzable_source_row_leaf,
    fragment_closure,
    fragment_null_propagates,
    key_closure,
    source_row_leaf_closure,
)
from slayer.core.relationship_walker import (
    OrientedRelationship,
    aggregation_owner,
    canonical_token,
    follow,
    relationship_key_fields,
    dataset_field_type,
    product_token,
    reverse_token,
    reversed_edge,
)
from slayer.engine.cardinality.relationship_safety import (
    UNREACHABLE_NO_PATH,
    attributable_from_root,
    broadcast_reason,
    crossing_local_root_predicate,
    determination_broadcast_reason,
    grain_determines,
    grain_member_attributable,
    grain_non_cell_keys,
    grain_witness,
    key_attributable_from_root,
    key_broadcast_reason,
    grain_pin_trusted,
    key_host_path,
    reroot_from_root,
    shared_relationship_key_reroot,
    undetermined_witness,
    is_untrusted_hop,
    mixes_untrusted_branch,
    determined_through_pin,
    untrusted_branch,
    query_grain_witness,
    refuse_untrusted_inputs,
    safe_reachable,
)
from slayer.core.query import (
    SlayerQuery,
)
from slayer.sql.naming import (
    canonical_aggregate_alias, flat_name, identified_datasets, layer_window_columns, row_identity_field,
    producer_column_names, slot_result_key,
)
from slayer.sql.dialects.base import LIST_POSITION, SqlDialect
from slayer.core.time_bounds import is_frame_bound, strip_frame_bounds
from slayer.core.window_duration import parse_window_duration
from slayer.core.scope import DatasetScope, PassThrough, StageField, StageSchema, host_dataset_name
from slayer.core.stage_keys import KeyBasis
from slayer.engine.elaborate_env import (
    misplaced_fill_key_error,
    check_keyless_window_anchor,
    check_reaggregation_in_one_group,
    consumer_roots,
    uniform_coercions,
    ConsumerPosition,
    GrainWitness,
    every_grain_determines,
    row_refs_off_grain,
    is_dimension_transform_root,
    position_classes,
    check_stage_flatten_collision,
    check_cross_dataset_inputs_safe,
    check_partition_keys_attributable,
    check_cross_dataset_source_resolves,
    check_input_dependencies_analyzable,
    check_local_producer_inputs_safe,
    check_metrics_at_query_grain,
    check_order_target_has_slot,
    check_parameter_determined,
    check_filter_dependencies_analyzable,
    check_raw_rows_no_aggregate_slots,
    check_reaggregation_dims_attributable,
    check_reaggregation_filter_determined,
    check_reaggregation_outer_keys_determined,
    check_windowed_time_axis_attributable,
    check_window_duration,
    check_windowed_time_dimension,
)
from slayer.engine.elaborate import elaborate_synthesized
from slayer.ir.bound import BoundExpr, BoundFilter, DeclaredMetric, OrderSpec, bound_filter_from_key, row_restriction_from_key
from slayer.engine.zone_state import output_time_zone, zoned_datatype
from slayer.engine.compile.discovery import RootDisposition, TransformRouting, discover_roots
from slayer.ir.elaborated import ConjunctTyping, ElaboratedProducer, ElaboratedQuery, ElaboratedStage
from slayer.ir.terms import Aggregate, AggregateHome, AggregateHomes
from slayer.engine.population.anchors import anchor_route
from slayer.engine.cardinality.unrelated import crosses_product_hop
from slayer.engine.population.home_reading import (
    alias_behind, home_frame, home_reach, outside_aggregates, product_anchors, reads_the_spine,
)
from slayer.ir.planned import (
    PlannedFill,
    AnswerSlot,
    AssociationProducerKernel,
    CellWindowTime,
    EmptyBaseGrainPlan,
    EntityDedup,
    MaskEntry,
    MaskTyping,
    OrderEntry,
    PickedParam,
    PlainProducerKernel,
    PlannedDomain,
    PlannedQuery,
    PlannedRowBranch,
    PlannedRowSupply,
    PopulationWindow,
    PopulationWindows,
    ProducerKernel,
    ProjectionColumn,
    RankedProducerKernel,
    RegroupAttachPlan,
    RegroupSubstitution,
    RowPlan,
    plan_own_value_keys,
    regroup_producer_identity,
    SemiJoinFilter,
    SemiJoinHop,
    SingleValueProducerKernel,
    SlotId,
    TrailingWindowProducerKernel,
    TransformLayer,
    ValueSlot,
    slots_in_phase,
)
from slayer.engine.ranked_planner import (
    explicit_ranking_key,
    resolve_ranking_time_key,
)
from slayer.engine.compile.projection import (
    ProjectionPlan,
    ProjectionPlanner,
    ReadPosition,
    ValueRegistry,
    _canonical_name,
    _iter_slot_deps,
    unshown_grain_names,
)
from slayer.engine.compile.spine import (
    check_axis_rebucket, check_off_spine_order_keys, host_mask, is_spine_bound, plan_spine, spine_field,
    spine_upper_bound,
)
from slayer.engine.compile.shift import MovedFrame, carried_placeholders, moved_frame, windowed_frame
from slayer.engine.compile.staging import stage_slots
from slayer.engine.stage_edges import inherited_edges, pass_through
from slayer.engine.stage_keys import key_basis
from slayer.engine.repeated_rows import stage_repeated
from slayer.engine.key_metadata import (
    AttachedTyping,
    SlotTyping,
    bundle_dialect,
    dimension_key_format_description,
    metric_key_format_description,
    metric_key_preserves_native_type,
)
from slayer.ir.prebound import (
    ModePolicy,
    PreboundQuery,
    StrictQueryCarrier,
    partition_declared_metrics,
    walk_key_path,
)
from slayer.engine.compile import row_supply as row_supply_rule
from slayer.engine.compile.regroup import (
    AttachTable,
    ProducerRegistry,
    attached_reads,
    substitute_in_bound_filter,
)
from slayer.ir.source_bundle import (
    ResolvedSourceBundle,
    RowSupply,
)


__all__ = [
    "compile_stage",
    "compile_synthesized",
]


def _order_wrap_source(
    key: ValueKey, *, dim_keys: frozenset, witness: GrainWitness,
) -> Optional[Tuple[AggregateSource, tuple]]:
    """(source, relationship path) of the MIN/MAX wrap a grouped ORDER BY row value needs, else ``None``."""
    if isinstance(key, TimeTruncKey):
        # Not a legal aggregate source; wrap its untruncated source (DATE_TRUNC is monotonic).
        return _order_wrap_source(key.source, dim_keys=dim_keys, witness=witness)
    if isinstance(key, (FieldKey, FieldSqlKey)):
        return key, key.path
    if not isinstance(key, EXPRESSION_SOURCE_KINDS) or any(
        isinstance(k, (AggregateKey, TransformKey, AttachedKey)) or is_transform(k) for k in walk_value_keys(key)
    ):
        return None
    off_grain = row_refs_off_grain(key, dim_keys, witness=witness)
    if not off_grain:
        return None
    return key, next((p for p in map(source_anchor_path, off_grain) if p), ())


# Duration-windowed metrics (``window='90d'``).


def _windowed_agg_keys(vk: ValueKey) -> list:
    return [k for k in walk_value_keys(vk) if window_kwarg_of(k) is not None]


def _guard_windowed_metrics(
    *,
    metric_vks: list,
    filter_vks: list,
    order_vks: list,
    active_td_key,
) -> dict:
    """Validate windowed-metric shapes; return cleanly-SELECTED windowed AggregateKeys in declaration order (value = slot ``hidden`` flag)."""
    all_vks = [*metric_vks, *filter_vks, *order_vks]
    if not any(_windowed_agg_keys(vk) for vk in all_vks):
        return {}

    for vk in all_vks:
        for key in _windowed_agg_keys(vk):
            check_window_duration(window_val=window_kwarg_of(key))

    selected_windowed: dict = {}
    for vk in metric_vks:
        if window_kwarg_of(vk) is not None:
            selected_windowed.setdefault(vk, False)
    # Order-only windowed target: HIDDEN, after the metric loop so an also-declared key keeps hidden=False.
    for vk in order_vks:
        for key in _windowed_agg_keys(vk):
            selected_windowed.setdefault(key, True)

    check_windowed_time_dimension(resolved=active_td_key is not None, remedy=first_bucket_remedy(metric_vks))
    return selected_windowed


def _windowed_slot_id_set(
    *,
    selected_windowed: dict,
    registry,
    active_td_slot_id,
) -> set:
    windowed_slot_ids: set = set()
    if not selected_windowed:
        return windowed_slot_ids

    # Post-projection: the window TD must be a SELECTED query TD (interned as a row slot).
    check_windowed_time_dimension(resolved=active_td_slot_id is not None)

    for key in selected_windowed:
        sid = registry.find_by_key(key)
        # A missing slot is planner/projection drift; fail rather than degrade to a plain aggregate.
        assert sid is not None, (
            f"Windowed metric {key!r} was selected but has no projection "
            f"slot; planner/projection drift."
        )
        windowed_slot_ids.add(sid)
    return windowed_slot_ids


# Regroup desugar: synthesize a producer stage per partition set.


def _stable_text(obj: Any) -> str:
    """A process-independent spelling of a key (sets sorted, never hash order)."""
    if isinstance(obj, BaseModel) and not isinstance(obj, Hop):
        fields = ",".join(
            _stable_text(getattr(obj, f)) for f in type(obj).model_fields
            if f not in NON_IDENTITY_KEY_FIELDS and spelled_key_field(f, getattr(obj, f))
        )
        return f"{legacy_class_name(type(obj))}({fields})"
    if isinstance(obj, (set, frozenset)):
        return "{" + ",".join(sorted(_stable_text(x) for x in obj)) + "}"
    if isinstance(obj, Hop):
        return repr(hop_spelling(obj))
    if isinstance(obj, (list, tuple)):
        return "(" + ",".join(_stable_text(x) for x in obj) + ")"
    return repr(obj)


def _regroup_grain_name(pk: ValueKey) -> str:
    """A field's path/leaf spelling; any other key a key-derived identifier."""
    if isinstance(pk, TimeTruncKey):
        return f"{_regroup_grain_name(pk.source)}_{pk.granularity}"
    if isinstance(pk, (FieldKey, FieldSqlKey)):
        return "__".join([*map(display_token, pk.path), field_leaf(pk)])
    return f"grain_{hashlib.sha1(_stable_text(pk).encode()).hexdigest()[:8]}"


def _regroup_partition_order(pks: Grain) -> List[ValueKey]:
    return sorted(
        pks, key=lambda k: (isinstance(k, TimeTruncKey), _regroup_grain_name(k), repr(k)),
    )


def _attached(producer_registry: Optional[Dict[Hashable, PlannedQuery]]) -> Mapping[str, AttachedTyping]:
    """The statement's attached-value typings."""
    return producer_registry.attaches.typings if isinstance(producer_registry, ProducerRegistry) else {}


def _regroup_producer_prebound(  # NOSONAR(S3776) — one producer-prebound assembly; the grain / aggregate / inherited-filter / order arms share the prebound under construction.
    *,
    pks: Sequence[ValueKey],
    aggs: List[ValueKey],
    typing: SlotTyping,
    inherited: List[BoundFilter],
    public_alias_by_agg: Optional[Mapping[ValueKey, str]] = None,
    explicit_types: Optional[Mapping[ValueKey, DataType]] = None,
    grain_name_by_key: Optional[Mapping[ValueKey, str]] = None,
    window_td_key: Optional[TimeTruncKey] = None,
    active_td_key: Optional[TimeTruncKey] = None,
    mode_policy: ModePolicy,
    ranking_candidates: Sequence[ValueKey],
) -> Tuple[PreboundQuery, List[ValueKey], Dict[ValueKey, ValueKey]]:
    """The producer's bind product over ``typing``'s population: grain from partition keys (in column order), one
    metric per consumed aggregate, inherited base-row filters; returns prebound, ordered grain keys and each
    consumed aggregate's key in the producer."""
    dataset = typing.population
    public_alias_by_agg = public_alias_by_agg or {}
    explicit_types = explicit_types or {}
    grain_name_by_key = grain_name_by_key or {}
    # A key the caller repeats is one grain column.
    ordered = list(dict.fromkeys(pks))
    dims = [pk for pk in ordered if not isinstance(pk, TimeTruncKey)]
    tds = [pk for pk in ordered if isinstance(pk, TimeTruncKey)]
    if window_td_key is not None and window_td_key not in pks:
        tds = [*tds, window_td_key]
    grain_keys = [*dims, *tds]
    canonical_of = {agg: _at_producer_grain(agg, grain=Grain.of(grain_keys)) for agg in aggs}
    original_of: Dict[ValueKey, ValueKey] = {}
    for agg in aggs:
        original_of.setdefault(canonical_of[agg], agg)
    used_names: set[str] = set()

    def _unique(name: str) -> str:
        candidate = name
        i = 2
        while candidate in used_names:
            candidate = f"{name}_{i}"
            i += 1
        used_names.add(candidate)
        return candidate

    # Declared names claim in grain order, synthesized ones after; a later holder of a name gets a suffix.
    grain_names = {pk: _unique(n) for pk in grain_keys if (n := grain_name_by_key.get(pk))}
    for pk in grain_keys:
        if pk not in grain_names:
            grain_names[pk] = _unique(_regroup_grain_name(pk))
    typed = typing if dataset is not None else None
    grain_dms: List[DeclaredMetric] = []
    for pk in grain_keys:
        d_type = typed.value_type(pk) if typed is not None else None

        if dataset is not None:
            d_fmt, d_desc = dimension_key_format_description(dataset=dataset, key=pk)
        else:
            d_fmt, d_desc = None, None
        name = grain_names[pk]
        grain_dms.append(DeclaredMetric(
            bound=BoundExpr(value_key=pk),
            declared_name=name, public_name=name,
            datatype=d_type, format=d_fmt, description=d_desc,
            element_type=None if typed is None else typed.list_element(pk),
            # A grain key is a dimension the producer GROUPS BY; marking a computed one makes its inner aggregate a ROW attach.
            is_dimension=True,
        ))
    # Constituents fall back to a bare op/name (``sum(cumsum(a) - cumsum(b))``);
    # disambiguated like grain names — wiring is by key, labels need only be unique.
    agg_dms: List[DeclaredMetric] = []
    for key, agg in original_of.items():
        canonical = _unique(
            public_alias_by_agg.get(agg)
            or (canonical_aggregate_alias(key, profile="stage_expression")
                if isinstance(key, AggregateKey) else None)
            or getattr(key, "agg", None)
            or getattr(key, "op", None)
            or "regroup"
        )
        # A transform root has no dataset-metric metadata; a consumer's explicit type wins over the derived one.
        a_type = typed.value_type(key) if typed is not None else None
        if dataset is not None and isinstance(key, AggregateKey):
            a_fmt, a_desc = metric_key_format_description(dataset=dataset, key=key)
        else:
            a_fmt, a_desc = None, None
        agg_dms.append(DeclaredMetric(
            bound=BoundExpr(value_key=key),
            declared_name=canonical, public_name=canonical,
            datatype=explicit_types.get(agg, a_type), format=a_fmt, description=a_desc,
            element_type=None if typed is None else typed.list_element(key),
            type_is_explicit=agg in explicit_types,
            preserve_native_type=(
                dataset is not None
                and agg not in explicit_types
                and metric_key_preserves_native_type(dataset=dataset, key=key)
            ),
        ))
    filters = _producer_filters(inherited)
    prebound = PreboundQuery(
        declared_metrics=[*grain_dms, *agg_dms],
        bound_filters=filters,
        bound_filter_texts=[None] * len(filters),
        order_specs=[],
        main_time_key=window_td_key or active_td_key,
        n_dims=len(dims),
        n_time_dimensions=len(tds),
        distinct_dimension_values=True,
        mode_policy=mode_policy,
        ranking_candidates=tuple(ranking_candidates),
    )
    return prebound, [*dims, *tds], canonical_of


def _producer_filters(inherited: Sequence[BoundFilter]) -> List[BoundFilter]:
    """A producer's inherited filters in their one spelling: top-level conjuncts in order, a row restriction whole."""
    out: List[BoundFilter] = []
    for bf in inherited:
        conjuncts = split_top_level_and(bf.value_key)
        out.extend([bf] if bf.row_restriction or len(conjuncts) == 1 else map(bound_filter_from_key, conjuncts))
    return out


def _frame_bounds(filters: Sequence[BoundFilter], *, prebound: PreboundQuery,
                  spine: Optional[FieldKey] = None) -> List[BoundFilter]:
    """The conjuncts of ``filters`` bounding the query's frame: relational bounds on a time dimension's raw field, or
    on the ``spine``."""
    tds = prebound.declared_metrics[prebound.n_dims:prebound.n_dims + prebound.n_time_dimensions]
    fields = {dm.bound.value_key.source for dm in tds if isinstance(dm.bound.value_key, TimeTruncKey)}
    if spine is not None:
        fields.add(spine)
    return [bound_filter_from_key(cj) for bf in filters for cj in split_top_level_and(bf.value_key)
            if is_frame_bound(key=cj, time_fields=fields)]


def _producer_grain_names(prebound: PreboundQuery) -> Dict[ValueKey, str]:
    """Each grain key's column name in a synthesized producer, as its builder assigned it."""
    return {dm.bound.value_key: dm.declared_name for dm in prebound.grain_declared_metrics
            if dm.declared_name is not None}


def _at_producer_grain(key: ValueKey, *, grain: Grain) -> ValueKey:
    """``key`` with each aggregate it evaluates at its producer's rows spelled ungrained when its defaulted grain is
    the producer's own; a written or kernel-requiring grain stays, and an aggregate's own inputs keep theirs."""
    if isinstance(key, AggregateKey):
        if (key.grain_defaulted and not is_kernel_requiring(key) and key.partition_keys is not None
                and Grain.of(key.partition_keys) == grain):
            return key.ungrained()
        return key
    if isinstance(key, AttachedKey):
        return key
    return key.map_children(lambda c: _at_producer_grain(c, grain=grain))


def _population_filters(
    prebound: PreboundQuery, filter_typings: Sequence[ConjunctTyping],
) -> Iterator[Tuple[int, BoundFilter, ConjunctTyping]]:
    """``(index, filter, typing)`` per population filter; a producer's FILTER row restriction is not one."""
    for idx, (bf, ct) in enumerate(zip(prebound.bound_filters, filter_typings)):
        if not bf.row_restriction:
            yield idx, bf, ct


class _PopulationMask(BaseModel):
    """One population filter a producer inherits, by its index in the consumer's filters."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    index: int
    bound: BoundFilter
    text: Optional[str] = None


class _PopulationMasks(BaseModel):
    """The population's field masks every producer inherits."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    entries: Tuple[_PopulationMask, ...] = ()

    @property
    def filters(self) -> List[BoundFilter]:
        return [e.bound for e in self.entries]

    @property
    def with_text(self) -> List[Tuple[BoundFilter, Optional[str]]]:
        return [(e.bound, e.text) for e in self.entries]

    def substituted(self, mapping: Mapping[ValueKey, ValueKey]) -> "_PopulationMasks":
        """These masks reading each attached constituent through its row-phase attached value (``mapping``)."""
        entries = []
        for e in self.entries:
            key = substitute_value_keys(e.bound.value_key, mapping)
            unresolved = [k for k in walk_value_keys(key) if isinstance(k, AggregateKey) or is_transform(k)]
            assert not unresolved, f"an inherited field mask still reads {unresolved[0]!r} unattached"
            entries.append(e if key is e.bound.value_key else e.model_copy(update={"bound": bound_filter_from_key(key)}))
        return _PopulationMasks(entries=tuple(entries))


def _population_masks(
    prebound: PreboundQuery, filter_typings: Sequence[ConjunctTyping], *, phase: Literal["row", "combined"],
) -> _PopulationMasks:
    """The FIELD filters an aggregate at ``phase`` reads (Axiom 14), selected by index: a field-position (row)
    aggregate the stratum-0 ones, a measure-position (combined) one every one."""
    texts = prebound.bound_filter_texts
    return _PopulationMasks(entries=tuple(
        _PopulationMask(index=idx, bound=bf, text=texts[idx] if idx < len(texts) else None)
        for idx, bf, ct in _population_filters(prebound, filter_typings)
        if ct.typing == MaskTyping.FIELD and (phase == "combined" or ct.stratum == 0)
    ))


def _recorded_answer_slot(plan: PlannedQuery, root: ValueKey) -> SlotId:
    """The slot a synthesized producer answers ``root`` in, as its plan records it."""
    found = next((a.slot_id for a in plan.answer_slots if a.root == root and a.phase == root.phase), None)
    assert found is not None, f"Synthesized producer plan records no answer slot for {type(root).__name__}."
    return found


def _answer_slots(prebound: PreboundQuery, routed: PreboundQuery, plan: PlannedQuery) -> List[AnswerSlot]:
    """Each declared root's projected slot, by (root, phase): a grain key at row phase, a measure at its own; found by
    its declared name, else by its ``routed`` key (equal keys intern to one slot, named after its first declaration)."""
    projected = [s for s in plan.slots
                 if s.id in set(plan.projection)]
    by_name = {s.declared_name: s.id for s in projected}
    by_key = {s.key: s.id for s in projected}
    answers = {}
    for dm, routed_dm in zip(prebound.declared_metrics, routed.declared_metrics, strict=True):
        found = by_name.get(dm.declared_name, by_key.get(routed_dm.bound.value_key))
        if found is not None:
            answers[(dm.bound.value_key, Phase.ROW if dm.is_dimension else dm.bound.value_key.phase)] = found
    return [AnswerSlot(root=root, phase=phase, slot_id=sid) for (root, phase), sid in answers.items()]


def _producer_grain_slot_ids(producer_plan) -> set:
    return set(producer_plan.grain or ())


def _assert_attach_covers_producer_grain(
    *, joined_slot_ids: set, producer_grain_slot_ids: set,
) -> None:
    """The attach MUST join on the producer's COMPLETE grouping grain (from the planned producer); a coarser join multiplies rows."""
    if joined_slot_ids != producer_grain_slot_ids:
        raise ValueError(
            "Regroup attach join keys do not match the producer's grouping grain; "
            "the join must cover the complete grain or it changes cardinality."
        )


def _assert_in_place_transform_grains(prebound: PreboundQuery, *, in_place: AbstractSet[ValueKey]) -> None:
    """A transform evaluated over the plan's rows has the plan grain as its operand grain, up to determination."""
    grain = Grain.of(prebound.grain_keys)
    plan = _prune_functionally_determined_grain(grain)
    for t in in_place:
        if not is_transform(t):
            continue
        operand = value_grain(t, query_grain=grain, active_bucket=prebound.main_time_key)
        if _prune_functionally_determined_grain(operand) != plan:
            raise ValueError(
                f"Transform {t!r} would evaluate over rows at {list(plan)!r}, not its operand grain {list(operand)!r}."
            )


def _scalar_free_fields(node: ValueKey, out: set) -> None:
    # Asymmetric on purpose: aggregate subtrees are bound, not free.
    if isinstance(node, FieldKey):
        out.add(node)
    elif is_slot_composite(node):
        for child in node.children():
            _scalar_free_fields(node=child, out=out)
    elif isinstance(node, TransformKey):
        for o in node.operands:
            _scalar_free_fields(node=o, out=out)
    elif is_transform(node):
        for child in transform_operands(node):
            _scalar_free_fields(node=child, out=out)


def _prune_functionally_determined_grain(pks: Grain) -> Grain:
    """Drop computed-dimension grain keys functionally determined by the raw dimensions already in the grain (redundant to group by)."""
    raw = frozenset(k for k in pks if isinstance(k, FieldKey))
    kept = set(pks)
    for k in pks:
        if isinstance(k, FieldKey):
            continue
        aggs = [a for a in walk_value_keys(k) if isinstance(a, AggregateKey)]
        if not aggs or any(
            a.partition_keys is None or not (frozenset(a.partition_keys) <= raw)
            for a in aggs
        ):
            continue
        free: set = set()
        _scalar_free_fields(k, free)
        if free <= raw:
            kept.discard(k)
    return Grain.of(kept)


def _windowed_or_ranked_identity(agg: ValueKey):
    """A hashable, partition-free identity for a windowed / ranked aggregate (own producer each); ``None`` for a plain aggregate."""
    if not is_kernel_requiring(agg):
        return None
    return ("windowed" if window_kwarg_of(agg) is not None else "ranked", _partition_free_identity(agg))


def _partition_free_identity(agg: ValueKey) -> ValueKey:
    """``agg`` without its ``partition_by=`` grain."""
    if not isinstance(agg, AggregateKey):
        return agg
    return agg.ungrained()


def _cross_dataset_input_paths(
    *, agg_rooted: AggregateKey, root_dataset: SlayerDataset, root_name: str,
    bundle: ResolvedSourceBundle,
) -> Optional[List[KeyPath]]:
    """The dependency closure of the aggregate's inputs in the root's coordinates
    (source / args / kwargs / field filter / definition defaults, derived
    definitions expanded); ``None`` when a dependency cannot be analysed."""
    closure = aggregate_input_closure(
        key=agg_rooted, anchor_dataset=root_dataset, anchor_relation=root_name,
        bundle=bundle, include_source=True,
    )
    return None if closure is None else list(closure)


def _first_unsafe_input_hop(
    *, paths: List[KeyPath], root_dataset: SlayerDataset, root_name: str,
    datasets_by_name: Dict[str, SlayerDataset],
) -> List[str]:
    for path in paths:
        if not safe_reachable(
            root=root_dataset, path=path, datasets_by_name=datasets_by_name,
        ):
            # First violation wins; the checker raises it.
            return [display_token(path[-1]) if path else root_name]
    return []


def _first_unattributable_arg_leaf(
    *, agg: AggregateKey, target_path: KeyPath,
    root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    bundle: ResolvedSourceBundle, host_dataset: Optional[SlayerDataset] = None,
    host_name: Optional[str] = None,
) -> List[Tuple[str, str]]:
    """``[(leaf, reason)]`` for the first argument field (HOST coordinates) not
    attributable from the root, judged on its dependency closure; an expression
    parameter is named by its parameter name. host_name lets an off-home input
    traverse a proven reverse hop."""
    for name, value, arg in _param_row_fields(agg):
        reason = _unattributable_reason(
            arg=arg, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
            host_dataset=host_dataset, host_name=host_name,
        )
        if reason is not None:
            leaf = shown_field(arg)
            return [(leaf if arg is value or name is None else name, reason)]
    return []


def _param_row_fields(
    agg: AggregateKey,
) -> Iterator[Tuple[Optional[str], object, FieldKey | FieldSqlKey]]:
    """``(parameter name or None, parameter value, field row leaf)`` per argument."""
    for name, value in [*((None, a) for a in agg.args), *agg.kwargs]:
        for arg in parameter_row_leaves(value):
            if isinstance(arg, (FieldKey, FieldSqlKey)):
                yield name, value, arg


def _unattributable_reason(
    *, arg: ValueKey, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    host_dataset: Optional[SlayerDataset], host_name: Optional[str],
) -> Optional[str]:
    """Why ``arg`` is not attributable from the root, else ``None``."""
    if host_dataset is not None:
        if key_attributable_from_root(
            key=arg, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
            host_dataset=host_dataset, host_name=host_name,
        ):
            return None
        return key_broadcast_reason(
            key=arg, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
            host_dataset=host_dataset, host_name=host_name,
        )
    if attributable_from_root(
        host_path=key_host_path(arg), target_path=target_path,
        root_dataset=root_dataset, datasets_by_name=datasets_by_name, host_name=host_name,
    ):
        return None
    return broadcast_reason(
        host_path=key_host_path(arg), target_path=target_path,
        root_dataset=root_dataset, datasets_by_name=datasets_by_name, host_name=host_name,
    )


def _assert_cross_dataset_inputs_safe(
    *, agg: AggregateKey, agg_rooted: AggregateKey, root_dataset: SlayerDataset,
    root_name: str, target_path: KeyPath, bundle: ResolvedSourceBundle,
    datasets_by_name: Dict[str, SlayerDataset], host_name: Optional[str] = None,
    host_dataset: Optional[SlayerDataset] = None,
) -> None:
    """Resolve every cross-dataset input's attributability from its root; the checker
    raises on a fanning/unproven relationship or an unanalysable derived dependency. Attached
    inputs are opaque (Axiom 2.3): masked by a literal, judged by their own producer."""
    alias = canonical_aggregate_alias(agg, profile="stage_expression")
    attached = attached_inputs(agg_rooted)
    if attached:
        agg_rooted = substitute_value_keys(
            key=agg_rooted,
            mapping={a: LiteralKey(value=Decimal(1)) for a in attached},
        )
    paths = _cross_dataset_input_paths(
        agg_rooted=agg_rooted, root_dataset=root_dataset, root_name=root_name,
        bundle=bundle,
    )
    if paths is None:
        check_input_dependencies_analyzable(
            alias=alias,
            field=first_unanalyzable_input_field(
                key=agg_rooted, anchor_dataset=root_dataset, anchor_relation=root_name,
                bundle=bundle,
            ),
        )
        paths = []
    # An explicit argument's violation names the field and its hop, ahead of the
    # closure's hop-only message.
    unattributable_arg_leaves = _first_unattributable_arg_leaf(
        agg=agg, target_path=target_path, root_dataset=root_dataset,
        datasets_by_name=datasets_by_name, host_name=host_name,
        bundle=bundle, host_dataset=host_dataset,
    )
    unsafe_input_hops = [] if unattributable_arg_leaves else _first_unsafe_input_hop(
        paths=paths, root_dataset=root_dataset, root_name=root_name,
        datasets_by_name=datasets_by_name,
    )
    check_cross_dataset_inputs_safe(
        alias=alias,
        root_name=root_name,
        unsafe_input_hops=unsafe_input_hops,
        unattributable_arg_leaves=unattributable_arg_leaves,
    )


#: One pushed conjunct: (rewritten key, filter text, hop registry, per-hop
#: null-rejection). Grouping merges pushes into correlated-EXISTS semi-joins.
_Push = Tuple[
    ValueKey, Optional[str], Dict[KeyPath, SemiJoinHop],
    Dict[KeyPath, bool],
]


def _producer_row_conjuncts(
    *, base_filters: List[Tuple[BoundFilter, Optional[str]]],
    target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
) -> List[Tuple[ValueKey, Optional[str]]]:
    """The population-mask conjuncts a home-rooted producer disposes; spine bounds reach a home only through its axis."""
    spine = spine_field(host_dataset, bundle=bundle)
    reaches_spine = spine is not None and key_attributable_from_root(
        key=spine, target_path=target_path, root_dataset=root_dataset, datasets_by_name=datasets_by_name,
        bundle=bundle, host_dataset=host_dataset, host_name=host_dataset.name,
    )
    return [
        (cj, text)
        for bf, text in base_filters
        for cj in split_top_level_and(bf.value_key)
        if reaches_spine or not is_spine_bound(cj, spine=spine)
    ]


def _cross_dataset_inherited_filters(
    *, base_filters: List[Tuple[BoundFilter, Optional[str]]],
    target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_name: str,
    host_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
) -> Tuple[List[BoundFilter], List[SemiJoinFilter]]:
    """Split population masks into conjuncts and dispose each two ways: fully
    attributable → inherits inline (re-rooted); else pushed as a correlated
    EXISTS semi-join (grouped by shared branch, D3/D4)."""
    inherited: List[BoundFilter] = []
    pushes: List[_Push] = []
    for cj, text in _producer_row_conjuncts(
        base_filters=base_filters, target_path=target_path, root_dataset=root_dataset,
        datasets_by_name=datasets_by_name, host_dataset=host_dataset, bundle=bundle,
    ):
        inherited_bf, pushed = _conjunct_disposition(
            cj, text=text, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_name,
            host_dataset=host_dataset, bundle=bundle,
        )
        if inherited_bf is not None:
            inherited.append(inherited_bf)
        else:
            assert pushed is not None
            pushes.append(pushed)
    return inherited, _semi_join_groups_from_pushes(pushes)


def _semi_join_groups_from_pushes(
    pushes: Sequence["_Push"],
) -> List[SemiJoinFilter]:
    """Group pushed conjuncts into correlated EXISTS semi-joins by union-find over
    their outer-attached hops (branch roots; a reduced push's parent may be a
    materialised outer alias, D6): a push spanning several branches merges
    them (a product), and two pushes sharing a branch land in one group. Group
    order and sibling-hop order are first-appearance (the union-find never
    reorders), so disjoint single-branch pushes stay separate EXISTS in today's
    order. Each hop's ``null_extended`` = declared LEFT ∧ the group's
    AND-ed predicate does not reject its null row (the OR of its conjuncts' per-hop
    rejections, D5)."""
    uf = _UnionFind()
    firsts_by_push = [_first_level_hops(nodes) for _k, _t, nodes, _r in pushes]
    for firsts in firsts_by_push:
        for f in firsts:
            uf.union(a=firsts[0], b=f)
    groups: Dict[KeyPath, Dict[str, Any]] = {}
    for (key_rewritten, conj_text, nodes, rejects), firsts in zip(pushes, firsts_by_push):
        group = groups.setdefault(
            uf.find(firsts[0]),
            {"nodes": {}, "conjuncts": [], "texts": [], "rejects": {}})
        for path, hop in nodes.items():
            group["nodes"].setdefault(path, hop)
        for path, r in rejects.items():
            group["rejects"][path] = group["rejects"].get(path, False) or r
        group["conjuncts"].append(key_rewritten)
        group["texts"].append(conj_text)
    return [_semi_join_filter(g) for g in groups.values()]


class _UnionFind:
    """Path-compressing union-find over hop paths; a path registers on first sight."""

    def __init__(self) -> None:
        self._parent: Dict[KeyPath, KeyPath] = {}

    def find(self, x: KeyPath) -> KeyPath:
        parent = self._parent
        parent.setdefault(x, x)
        root = x
        while parent[root] != root:
            root = parent[root]
        while parent[x] != root:
            parent[x], x = root, parent[x]
        return root

    def union(self, *, a: KeyPath, b: KeyPath) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self._parent[ra] = rb


def _first_level_hops(nodes: Mapping[KeyPath, Any]) -> List[KeyPath]:
    """The outer-attached hops of a push: those whose parent is not one of its nodes."""
    return [p for p in nodes if p[:-1] not in nodes]


def _semi_join_filter(g: Dict[str, Any]) -> SemiJoinFilter:
    return SemiJoinFilter(
        hops=[
            hop.model_copy(update={
                "null_extended": hop.declared_left
                and not g["rejects"].get(path, False),
            })
            for path, hop in sorted(g["nodes"].items(), key=lambda ph: len(ph[0]))
        ],
        conjuncts=g["conjuncts"],
        filter_texts=g["texts"],
    )


def _ranking_key_crossing(
    *, key: ValueKey, root_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
    alias: Optional[str],
) -> Optional[Tuple[str, str]]:
    """The ``(leaf, hop)`` a ranked aggregate's ordering key crosses unsafely from
    ``root_dataset``, judged by its dependency closure (engine P10); ``None`` when every
    path is provably to-one. An unanalysable definition fails closed through
    ``check_input_dependencies_analyzable`` naming the field (Axiom 2.8). An expression
    key is judged per leaf, naming the crossing one."""
    # An attached value is the row-attach's to judge; only the key's row leaves are read here.
    for leaf_key in source_row_leaves(key) or ([] if operand_constituents(key) else [key]):
        leaf = shown_field(leaf_key) if isinstance(leaf_key, (FieldKey, FieldSqlKey)) else key_display(leaf_key)
        closure = key_closure(
            key=leaf_key, anchor_dataset=root_dataset, anchor_relation=root_dataset.name, bundle=bundle,
        )
        if closure is None:
            check_input_dependencies_analyzable(alias=alias, field=leaf)
            closure = ()
        for path in closure:
            if not safe_reachable(
                root=root_dataset, path=path, datasets_by_name=bundle.datasets_by_name,
            ):
                return leaf, display_token(path[-1])
    return None


def _assert_local_producer_inputs_safe(
    *,
    agg: AggregateKey,
    host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    datasets_by_name: Dict[str, SlayerDataset],
) -> None:
    """Resolve per-role crossing-input safety for a HOST-rooted producer answer; the checker raises on an unproven hop (host-grain wrap's SOURCE path exempt)."""
    def _safe(path: KeyPath) -> bool:
        return safe_reachable(
            root=host_dataset, path=tuple(path), datasets_by_name=datasets_by_name,
        )

    alias = canonical_aggregate_alias(agg, profile="stage_expression")
    # Role: crossed ranking argument, explicitly named (a first/last ranking arg),
    # judged by its closure so a derived argument names itself (D1).
    ranked_crossings: List[Tuple[str, str]] = []
    ranking_arg = explicit_ranking_key(agg)
    if ranking_arg is not None:
        crossing = _ranking_key_crossing(
            key=ranking_arg, root_dataset=host_dataset, bundle=bundle, alias=alias,
        )
        if crossing is not None:
            ranked_crossings.append(crossing)

    # Crossed predicate + remaining crossed args; the SOURCE's own crossings are separate.
    gated_crossings: List[str] = []
    source_crossings: List[str] = []
    if not ranked_crossings:
        gated = aggregate_input_closure(
            key=agg, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
            bundle=bundle, include_source=False,
        )
        if gated is None:
            check_input_dependencies_analyzable(
                alias=alias,
                field=first_unanalyzable_input_field(
                    key=agg, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
                    bundle=bundle, include_source=False,
                ),
            )
            gated = []
        gated_crossings = [display_token(p[-1]) for p in gated if p and not _safe(p)]
        source_crossings = _source_crossings(
            agg=agg, host_dataset=host_dataset, bundle=bundle, alias=alias, safe=_safe,
        )
    check_local_producer_inputs_safe(
        alias=alias,
        host=host_dataset.name,
        ranked_crossings=ranked_crossings,
        gated_crossings=gated_crossings,
        source_crossings=source_crossings,
    )


def _source_crossings(
    *,
    agg: AggregateKey,
    host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    alias: Optional[str],
    safe: Callable[[KeyPath], bool],
) -> List[str]:
    """Unproven hops the expression source's own ROW leaves cross from the host (constituents opaque, Axiom 2.3; unanalysable fails closed, Axiom 2.8); a host-grain wrap is exempt."""
    if agg.locus == "host":
        return []
    src = source_row_leaf_closure(
        key=agg, anchor_dataset=host_dataset, anchor_relation=host_dataset.name, bundle=bundle,
    )
    if src is None:
        check_input_dependencies_analyzable(
            alias=alias,
            field=first_unanalyzable_source_row_leaf(
                key=agg, anchor_dataset=host_dataset, anchor_relation=host_dataset.name, bundle=bundle,
            ),
        )
        return []
    return [display_token(p[-1]) for p in src if p and not safe(p)]


def _checked_ranking_time_key(
    *,
    row_keys: Sequence[ValueKey],
    agg_key: AggregateKey,
    root_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    alias: Optional[str],
    target_rooted: bool,
) -> ValueKey:
    """Resolve a ranked producer's ordering key, then judge it by closure (D5): a
    crossing key raises through the same checker its explicit spelling uses — the
    cross-dataset attributability form when target-rooted, the local ranked form else."""
    resolved = resolve_ranking_time_key(
        key=agg_key, root_dataset=root_dataset, bundle=bundle, row_keys=row_keys,
    )
    crossing = _ranking_key_crossing(
        key=resolved, root_dataset=root_dataset, bundle=bundle, alias=alias,
    )
    if crossing is not None:
        leaf, hop = crossing
        if target_rooted:
            check_cross_dataset_inputs_safe(
                alias=alias, root_name=root_dataset.name, unsafe_input_hops=[],
                unattributable_arg_leaves=[(leaf, key_broadcast_reason(
                    key=resolved, target_path=(), root_dataset=root_dataset,
                    datasets_by_name=bundle.datasets_by_name, bundle=bundle,
                    host_dataset=root_dataset, host_name=root_dataset.name,
                ))],
            )
        else:
            check_local_producer_inputs_safe(
                alias=alias, host=root_dataset.name,
                ranked_crossings=[(leaf, hop)], gated_crossings=[],
            )
    return resolved


def _trailing_window_kernel(
    *,
    producer_plan: PlannedQuery,
    agg_key: AggregateKey,
    root_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    alias: Optional[str],
    target_rooted: bool,
    ranking_candidates: Sequence[ValueKey],
) -> TrailingWindowProducerKernel:
    window_raw = window_kwarg_of(agg_key)
    bucket_sid = producer_plan.active_time_dimension_slot_id
    bucket_slot = next(
        (s for s in slots_in_phase(producer_plan.slots, phase=Phase.ROW) if s.id == bucket_sid), None,
    )
    assert (
        isinstance(window_raw, str) and bucket_sid is not None
        and bucket_slot is not None and isinstance(bucket_slot.key, TimeTruncKey)
    ), (
        "Windowed producer is missing its window duration or bucket slot; "
        "synthesis and planning disagree."
    )
    src_where_ids = _plan_src_row_filters(producer_plan=producer_plan)
    attached = _row_attach_fields(producer_plan)
    # first/last rank the interval rows by the same closure-judged key plain first/last would.
    ranking_time_key = (
        substitute_value_keys(key=_checked_ranking_time_key(
            row_keys=ranking_candidates, agg_key=agg_key,
            root_dataset=root_dataset, bundle=bundle, alias=alias, target_rooted=target_rooted,
        ), mapping=attached)
        if is_ranked(agg_key) else None
    )
    # Reference-bearing parameters read per interval row.
    picked_params = [
        pp.model_copy(update={"key": substitute_value_keys(key=pp.key, mapping=attached)})
        for pp in _picked_params(agg_key)
    ]
    return TrailingWindowProducerKernel(
        window_raw=window_raw,
        window_parts=parse_window_duration(window_raw),
        window_granularity=bucket_slot.key.granularity,
        bucket_slot_id=bucket_sid,
        src_where_filter_ids=src_where_ids,
        ranking_time_key=ranking_time_key,
        picked_params=picked_params,
    )


def _ranked_kernel(
    *,
    producer_plan: PlannedQuery,
    agg_key: AggregateKey,
    root_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    alias: Optional[str],
    target_rooted: bool,
    ranking_candidates: Sequence[ValueKey],
) -> RankedProducerKernel:
    agg = agg_key.agg
    assert agg in ("first", "last")
    return RankedProducerKernel(
        agg=agg,
        ranking_time_key=substitute_value_keys(key=_checked_ranking_time_key(
            row_keys=ranking_candidates, agg_key=agg_key, root_dataset=root_dataset,
            bundle=bundle, alias=alias, target_rooted=target_rooted,
        ), mapping=_row_attach_fields(producer_plan)),
    )


class _KernelDecision(BaseModel):
    """The kernel a producer renders through: its reducer, whether it associates, and the answer it renders."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    reducer: Literal["plain", "trailing_window", "ranked"]
    associate: bool = False
    answer: AggregateKey


def _kernel_decision(
    *, answer: ValueKey, windowed: bool, associate: bool = False, eligible: bool = True,
) -> Optional[_KernelDecision]:
    """The one kernel choice of a producer answering ``answer``: reducer × associate; ``None`` for a plain grouping."""
    if not eligible or not isinstance(answer, AggregateKey):
        return None
    if windowed and window_kwarg_of(answer) is not None:
        reducer = "trailing_window"
    elif is_ranked(answer):
        reducer = "ranked"
    elif associate:
        reducer = "plain"
    else:
        return None
    return _KernelDecision(reducer=reducer, associate=associate, answer=answer)


def _kernel_answer(decision: Optional[_KernelDecision]) -> Optional[AggregateKey]:
    return None if decision is None else decision.answer


def _decided_kernel(
    decision: Optional[_KernelDecision], *, producer_plan: PlannedQuery,
    root_dataset: SlayerDataset, bundle: ResolvedSourceBundle, alias: Optional[str],
    target_rooted: bool, ranking_candidates: Sequence[ValueKey],
) -> Dict[str, Any]:
    """The ``kernel=`` attach kwarg of a trailing-window / ranked decision (its association dedup set by the caller)."""
    if decision is None:
        return {}
    assert decision.reducer != "plain", "an association kernel is built by its synthesiser"
    if decision.reducer == "trailing_window":
        return {"kernel": _trailing_window_kernel(
            producer_plan=producer_plan, agg_key=decision.answer, root_dataset=root_dataset, bundle=bundle,
            alias=alias, target_rooted=target_rooted, ranking_candidates=ranking_candidates,
        )}
    return {"kernel": _ranked_kernel(
        producer_plan=producer_plan, agg_key=decision.answer, root_dataset=root_dataset, bundle=bundle,
        alias=alias, target_rooted=target_rooted, ranking_candidates=ranking_candidates,
    )}


def _row_attach_fields(producer_plan: PlannedQuery) -> Dict[ValueKey, ValueKey]:
    """Each attached value a kernel reads per row → its row-attach field (semantics Axiom 2.3)."""
    return {sub.original_key: sub.placeholder for a in producer_plan.regroup_attach_plans for sub in a.substitutions}


def _empty_value(key: ValueKey, *, bundle: ResolvedSourceBundle) -> EmptyValue:
    """An attached aggregate's empty value, its definition read on the owning dataset."""
    if not isinstance(key, AggregateKey):
        return None
    datasets = bundle.datasets_by_name
    owner = aggregation_owner(root=bundle.population, source=key.source, datasets_by_name=datasets)
    root = bundle.population
    element = None if root is None else value_type(
        key.source, field_type=dataset_field_type(dataset=root, datasets_by_name=datasets),
    )
    return empty_value(
        agg=key.agg, definition=aggregation_definition(owner=owner, agg=key.agg), element_type=element,
    )


#: The built-in aggregations whose value over one value is that value.
_SINGLETON_IDENTITY = frozenset({"sum", "min", "max", "avg", "first", "last"})


def _degenerate_empty_value(key: AggregateKey, *, bundle: ResolvedSourceBundle) -> EmptyValue:
    """A degenerate re-aggregation's value in a cell its producer lacks: its aggregation over its one operand cell,
    each inner aggregate at its empty value, where that folds to a constant; else its own empty value."""
    own = _empty_value(key, bundle=bundle)
    owner = aggregation_owner(root=bundle.population, source=key.source, datasets_by_name=bundle.datasets_by_name)
    # A filtered one's value depends on whether its cell passes the filter: no constant.
    if key.filter is not None or not builtin_semantics(aggregation_definition(owner=owner, agg=key.agg)):
        return own
    value, folded = _operand_at_empty(key, bundle=bundle)
    if not folded:
        return own
    if key.agg == "count":
        return 0 if value is None else 1
    if key.agg not in _SINGLETON_IDENTITY:
        return own
    if value is None:
        return None
    root = bundle.population
    typed = None if root is None else value_type(
        key, field_type=dataset_field_type(dataset=root, datasets_by_name=bundle.datasets_by_name))
    # Emitted as the type its key derives.
    if typed in (DataType.FLOAT, DataType.DECIMAL) or value != value.to_integral_value():
        return float(value)
    return int(value)


def _operand_at_empty(key: AggregateKey, *, bundle: ResolvedSourceBundle) -> Tuple[Optional[Decimal], bool]:
    """``key``'s operand with each inner aggregate at its empty value, folded; and whether it folded."""
    empties: Dict[ValueKey, ValueKey] = {}
    for c in operand_constituents(key.source):
        # A transform's, a declared aggregation's, a list's or a non-integer empty value does not fold.
        if not isinstance(c, AggregateKey) or not builtin_semantics(aggregation_definition(owner=aggregation_owner(
                root=bundle.population, source=c.source, datasets_by_name=bundle.datasets_by_name), agg=c.agg)):
            return None, False
        v = _empty_value(c, bundle=bundle)
        if v is not None and not (isinstance(v, int) and not isinstance(v, bool)):
            return None, False
        empties[c] = LiteralKey(value=None if v is None else Decimal(v))
    return _folded_constant(substitute_value_keys(key=key.source, mapping=empties))


#: The arithmetic a folded operand may apply, NULL in, NULL out.
_FOLDED_OPS: Dict[str, Callable[[Decimal, Decimal], Decimal]] = {
    "+": operator.add, "-": operator.sub, "*": operator.mul}


def _folded_constant(key: ValueKey) -> Tuple[Optional[Decimal], bool]:
    """``key``'s value when it is a numeric or NULL literal, a ``coalesce``, ``+``, ``-`` or ``*`` of such, and
    whether it folded."""
    if isinstance(key, LiteralKey):
        return _folded_literal(key.value)
    if isinstance(key, ScalarCallKey) and key.name == "coalesce":
        return _folded_coalesce(key.args)
    if isinstance(key, ArithmeticKey) and key.op in _FOLDED_OPS and len(key.operands) == 2:
        (a, fa), (b, fb) = (_folded_constant(o) for o in key.operands)
        if not (fa and fb):
            return None, False
        return (None if a is None or b is None else _FOLDED_OPS[key.op](a, b)), True
    return None, False


def _folded_literal(v: object) -> Tuple[Optional[Decimal], bool]:
    if v is None or isinstance(v, Decimal):
        return v, True
    return (Decimal(v), True) if isinstance(v, int) and not isinstance(v, bool) else (None, False)


def _folded_coalesce(args: Sequence[object]) -> Tuple[Optional[Decimal], bool]:
    """``coalesce(args)`` folded: its first non-NULL argument."""
    for arg in args:
        if not isinstance(arg, VALUE_KEY_TYPES):
            return None, False
        v, folded = _folded_constant(cast(ValueKey, arg))
        if not folded or v is not None:
            return v, folded
    return None, True


def _synthesize_wrap_attach(
    *,
    wrap_key: AggregateKey,
    prebound: PreboundQuery,
    filter_typings: Sequence[ConjunctTyping],
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema],
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
    producer_source_dataset: Optional[str],
    row_attaches: Sequence[RegroupAttachPlan] = (),
    population: "Population",
) -> RegroupAttachPlan:
    """A host-grain ORDER-BY wrap as a HOST-rooted producer synthesized late: a combined attach at the full projected grain whose placeholder IS the wrap key. Inherits the population disposition (D1) like every other host-rooted producer."""
    producer_dataset = scope.population
    datasets_by_name = bundle.datasets_by_name
    if producer_dataset is not None:
        _assert_local_producer_inputs_safe(
            agg=wrap_key, host_dataset=producer_dataset, bundle=bundle,
            datasets_by_name=datasets_by_name,
        )
    dim_dms, td_dms, _ = partition_declared_metrics(
        declared_metrics=prebound.declared_metrics,
        n_dims=prebound.n_dims, n_time_dimensions=prebound.n_time_dimensions,
    )
    undo_desugar = {
        sub.placeholder: sub.original_key
        for attach in row_attaches
        for sub in attach.substitutions
    }

    def _raw(key: ValueKey) -> ValueKey:
        return substitute_value_keys(key, undo_desugar) if undo_desugar else key

    projected = [_raw(k) for k in prebound.grain_keys]
    consumer_order = {k: i for i, k in enumerate(projected)}
    grain_name_by_key = {
        _raw(dm.bound.value_key): dm.declared_name
        for dm in (*dim_dms, *td_dms)
        if dm.declared_name is not None
    }
    # An ORDER BY key is a measure position: it reads the rows every field filter keeps.
    masks = _population_masks(prebound, filter_typings, phase="combined")
    producer_prebound, ordered_pks, canonical_of = _regroup_producer_prebound(
        pks=sorted(Grain.of(projected), key=lambda k: consumer_order.get(k, len(consumer_order))),
        aggs=[wrap_key],
        typing=_typing(
            scope=DatasetScope(population=producer_dataset), bundle=bundle, producer_registry=producer_registry,
        ),
        inherited=masks.filters,
        grain_name_by_key=grain_name_by_key,
        mode_policy=prebound.mode_policy,
        ranking_candidates=prebound.ranking_candidates,
    )
    producer_plan = compile_synthesized(
        prebound=producer_prebound,
        source_dataset=producer_source_dataset,
        bundle=bundle,
        scope=scope,
        stage_schemas=stage_schemas,
        producer_registry=producer_registry,
        population=population,
    )
    answer_slot = _recorded_answer_slot(producer_plan, canonical_of[wrap_key])
    producer_grain_ids = list(producer_plan.projection)[: len(ordered_pks)]
    join_pairs: List[Tuple[ValueKey, SlotId]] = []
    for i, pk in enumerate(ordered_pks):
        slot_id = next(
            (s.id for s in slots_in_phase(producer_plan.slots, phase=Phase.ROW) if s.key == pk), None,
        )
        if slot_id is None:
            slot_id = producer_grain_ids[i]
        join_pairs.append((pk, slot_id))
    _assert_attach_covers_producer_grain(
        joined_slot_ids={slot_id for _, slot_id in join_pairs},
        producer_grain_slot_ids=_producer_grain_slot_ids(producer_plan),
    )
    # A wrap's source is a plain field, so the alias always resolves.
    alias_hint = canonical_aggregate_alias(wrap_key, profile="stage_expression")
    assert alias_hint is not None
    return RegroupAttachPlan(
        producer_plan=producer_plan,
        alias_hint=alias_hint,
        attach_phase="combined",
        join_pairs=join_pairs,
        substitutions=[RegroupSubstitution(
            placeholder=wrap_key, producer_slot_id=answer_slot,
            original_key=wrap_key, empty_value=_empty_value(wrap_key, bundle=bundle),
        )],
        partition_display=[_regroup_grain_name(pk) for pk in ordered_pks],
    )


#: Answer name of a composite shifted producer — offset-free, so offsets intern.
_SHIFTED_ANSWER = "shifted"


class _ShiftedFrame(BaseModel):
    """The population's date ranges and field masks a shifted producer inherits; ``spine_upper`` is the spine frame's
    upper bound, explicit even when ``now`` implies it."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    filters: List[BoundFilter]
    spine_upper: Optional[BoundFilter] = None

    def moved(self, key: TransformKey, *, date_axis: bool) -> MovedFrame:
        """These filters with the frame on ``key``'s axis moved by its shift."""
        axis = key.time_key
        assert isinstance(axis, TimeTruncKey)
        upper = self.spine_upper
        on_axis = [upper] if upper is not None and is_frame_bound(key=upper.value_key, time_fields={axis.source}) else []
        periods, unit = shift_offset_of(key)
        return moved_frame(
            filters=[*self.filters, *on_axis], axis=axis, periods=periods,
            date_axis=date_axis, unit=unit or axis.granularity,
        )


def _shifted_frame(
    *, prebound: PreboundQuery, filter_typings: Sequence[ConjunctTyping], spine_upper: Optional[BoundFilter],
) -> _ShiftedFrame:
    """Every date range and field mask of the population (any stratum), with the spine frame's upper bound."""
    out = [bf for _idx, bf, ct in _population_filters(prebound, filter_typings) if ct.typing == MaskTyping.FIELD]
    return _ShiftedFrame(filters=out, spine_upper=spine_upper)


def _plan_shifted_attaches(
    *,
    slots: Sequence[ValueSlot],
    attaches: Sequence[RegroupAttachPlan],
    prebound: PreboundQuery,
    rewritten: PreboundQuery,
    shifted_frame: _ShiftedFrame,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema],
    producer_source_dataset: Optional[str],
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
    population: "Population",
    homes: AggregateHomes,
    candidates: AbstractSet[ValueKey],
) -> List[RegroupAttachPlan]:
    """One producer per ``time_shift`` slot over its moved frame, each leaf at its own
    grain (carried or re-evaluated), looked up by the slot on the shifted bucket."""
    to_original = {
        sub.placeholder: sub.original_key for a in attaches for sub in a.substitutions
    }
    shift_slots = [
        s for s in slots
        if isinstance(s.key, TransformKey) and s.key.op == "time_shift"
        and _original_key(s.key, to_original=to_original) in candidates
    ]
    if not shift_slots:
        return []
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    grain, host_grain = prebound.grain_keys, rewritten.grain_keys
    dim_keys, td_keys = prebound.dimension_keys, prebound.time_dimension_keys
    consumer_order = {k: i for i, k in enumerate(grain)}
    grain_name_by_key = {
        dm.bound.value_key: dm.declared_name
        for dm in prebound.declared_metrics[:n_grain] if dm.declared_name is not None
    }
    axis_typing = SlotTyping(scope=scope, bundle=bundle)
    producer_dataset = scope.population
    kernel_root = producer_dataset or bundle.population
    # A bare answer is named like its combined producer: the metric's public name.
    public_alias = {
        dm.bound.value_key: dm.public_name
        for dm in reversed(prebound.declared_metrics[n_grain:]) if dm.public_name is not None
    }
    out: List[RegroupAttachPlan] = []
    for slot in shift_slots:
        key = slot.key
        assert isinstance(key, TransformKey) and isinstance(key.time_key, TimeTruncKey)
        carried = carried_placeholders(
            key.input, axis=key.time_key, to_original=to_original,
            dim_keys=dim_keys, td_keys=td_keys, active_bucket=prebound.main_time_key,
        )
        answer = substitute_value_keys(key.input, {
            ph: orig for ph, orig in to_original.items() if ph not in carried
        })
        pks, window_td, own_grain = _shifted_producer_grain(
            answer=answer, resolved=substitute_value_keys(key.input, to_original),
            axis=key.time_key, grain=grain, dim_keys=dim_keys,
            td_keys=td_keys, active_bucket=prebound.main_time_key,
        )
        aliases, alias_hint = _shifted_answer_aliases(answer=answer, public_alias=public_alias)
        frame = shifted_frame.moved(key, date_axis=axis_typing.value_type(key.time_key.source) is DataType.DATE)
        producer_prebound, ordered_pks, canonical_of = _regroup_producer_prebound(
            pks=sorted(pks, key=lambda k: consumer_order.get(k, len(consumer_order))),
            aggs=[answer],
            typing=_typing(
                scope=DatasetScope(population=producer_dataset), bundle=bundle, producer_registry=producer_registry,
            ),
            inherited=frame.filters,
            public_alias_by_agg=aliases,
            grain_name_by_key=grain_name_by_key,
            window_td_key=window_td,
            mode_policy=prebound.mode_policy,
            ranking_candidates=prebound.ranking_candidates,
        )
        decision = _kernel_decision(
            answer=canonical_of[answer], windowed=window_td is not None,
            eligible=own_grain and kernel_root is not None and not (
                isinstance(answer, AggregateKey) and homes.target_rooted(answer)
            ),
        )
        answer = canonical_of[answer]
        producer_plan = compile_synthesized(
            prebound=producer_prebound,
            source_dataset=producer_source_dataset,
            bundle=bundle, scope=scope, stage_schemas=stage_schemas,
            producer_registry=producer_registry,
            population=population,
            kernel_answer=_kernel_answer(decision),
            domain_of=key,
            in_place={answer},
        )
        if not any(s.key == answer for s in slots_in_phase(producer_plan.slots, phase=Phase.AGGREGATE)):
            # The answer nests as an attach carrying its own kernel.
            decision = None
        answer_slot = _recorded_answer_slot(producer_plan, answer)
        join_pairs = _shifted_join_pairs(
            producer_plan=producer_plan, ordered_pks=ordered_pks,
            host_of=dict(zip(grain, host_grain)), answer_slot=answer_slot,
        )
        kernel_kwargs = {} if decision is None or kernel_root is None else _decided_kernel(
            decision, producer_plan=producer_plan, root_dataset=kernel_root, bundle=bundle,
            alias=canonical_aggregate_alias(decision.answer, profile="stage_expression"),
            target_rooted=False, ranking_candidates=producer_prebound.ranking_candidates,
        )
        out.append(_intern_producer(RegroupAttachPlan(
            producer_plan=producer_plan,
            alias_hint=alias_hint,
            attach_phase="shifted",
            shift_of=slot.id,
            answer_slot_id=answer_slot,
            join_pairs=join_pairs,
            partition_display=[_regroup_grain_name(pk) for pk in ordered_pks],
            **kernel_kwargs,
        ), producer_registry))
    return out


def _original_key(
    key: ValueKey, *, to_original: Mapping[ValueKey, ValueKey], normal: Callable[[ValueKey], ValueKey] = lambda k: k,
) -> ValueKey:
    """``key`` with every attached value undone, nested ones included (each step normalised by ``normal``)."""
    while True:
        undone = normal(substitute_value_keys(key, to_original))
        if undone == key:
            return key
        key = undone


def _shifted_answer_aliases(
    *, answer: ValueKey, public_alias: Dict[ValueKey, str],
) -> Tuple[Dict[ValueKey, str], str]:
    """(producer public aliases, attach alias hint) of a shifted answer."""
    if isinstance(answer, AggregateKey):
        return public_alias, canonical_aggregate_alias(answer, profile="stage_expression") \
            or _SHIFTED_ANSWER
    return {answer: _SHIFTED_ANSWER}, _SHIFTED_ANSWER


def _shifted_producer_grain(
    *, answer: ValueKey, resolved: ValueKey, axis: TimeTruncKey, grain: List[ValueKey],
    dim_keys: List[ValueKey], td_keys: List[ValueKey],
    active_bucket: Optional[TimeTruncKey],
) -> Tuple[Grain, Optional[TimeTruncKey], bool]:
    """(grain, window time key, own-grain?) of a shifted producer: the operand grain
    (Axiom 11.1) when it holds the axis, else the query grain."""
    # A bare aggregate keyed by the axis is built exactly like its combined
    # producer, so a frame-free one interns with the base's.
    if isinstance(answer, AggregateKey):
        leaf_grain, windowed = effective_root_grain(
            agg=answer, projected_dim_keys=dim_keys, projected_td_keys=td_keys,
            active_bucket=active_bucket,
        )
        if windowed or axis in leaf_grain:
            return (_prune_functionally_determined_grain(leaf_grain),
                    active_bucket if windowed else None, True)
    elif not source_row_leaves(resolved):
        union: Grain = Grain.of(())
        for agg in operand_aggregates(resolved):
            union = union | constituent_grain(
                c=agg, projected_dim_keys=dim_keys, projected_td_keys=td_keys,
                active_bucket=active_bucket,
            )
        if axis in union:
            return _prune_functionally_determined_grain(union), axis, False
    return Grain.of(grain), axis, False


def _shifted_join_pairs(
    *, producer_plan: PlannedQuery, ordered_pks: Sequence[ValueKey],
    host_of: Dict[ValueKey, ValueKey], answer_slot: SlotId,
) -> List[Tuple[ValueKey, SlotId]]:
    """Consumer-key → producer-slot pairs covering the shifted producer's grain."""
    grain_ids = list(producer_plan.projection)[:len(ordered_pks)]
    join_pairs: List[Tuple[ValueKey, SlotId]] = [
        (host_of.get(pk, pk), next(
            (s.id for s in slots_in_phase(producer_plan.slots, phase=Phase.ROW) if s.key == pk), grain_ids[i],
        ))
        for i, pk in enumerate(ordered_pks)
    ]
    joined = {sid for _, sid in join_pairs}
    # A bare row-valued answer (a carried placeholder) is a row slot, not grain.
    _assert_attach_covers_producer_grain(
        joined_slot_ids=joined,
        producer_grain_slot_ids=_producer_grain_slot_ids(producer_plan)
        - ({answer_slot} - joined),
    )
    return join_pairs


class _PushBlocked(Exception):
    """A conjunct outside semi-join pushdown scope; the message is the warning reason."""


def _owning_dataset(
    name: str, *, host_dataset: Optional[SlayerDataset],
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[SlayerDataset]:
    if host_dataset is not None and name == host_dataset.name:
        return host_dataset
    return datasets_by_name.get(name)


def _derived_field_owner(
    col: FieldSqlKey, *, host_dataset: Optional[SlayerDataset],
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[Tuple[SlayerDataset, DatasetField]]:
    """The derived field a ``FieldSqlKey`` names, with its owning dataset."""
    owner = _owning_dataset(
        col.dataset, host_dataset=host_dataset, datasets_by_name=datasets_by_name,
    )
    field = None if owner is None else next(
        (c for c in owner.fields if c.name == col.field_name), None)
    return None if owner is None or field is None else (owner, field)


def _ref_sql_dependency_paths(
    col: ValueKey, *, host_dataset: Optional[SlayerDataset],
    datasets_by_name: Dict[str, SlayerDataset], bundle: Optional[ResolvedSourceBundle],
    include_filter: bool = True,
) -> Tuple[KeyPath, ...]:
    """Owner-relative relationship paths a derived field's ``DatasetField.sql`` AND its
    ``DatasetField.filter`` cross (the dependency closure at the owner) — the
    semi-join push tree registers a hop for each; ``include_filter=False`` keeps
    the value definition's paths only. ``bundle.datasets_by_name`` is host-inclusive,
    so a dep pointing back at the host resolves without a hand-patched
    bundle."""
    if not isinstance(col, FieldSqlKey) or bundle is None:
        return ()
    found = _derived_field_owner(
        col, host_dataset=host_dataset, datasets_by_name=datasets_by_name,
    )
    if found is None:
        return ()
    owner, field = found
    paths: List[KeyPath] = []
    for sql in (field.definition_sql, field.filter if include_filter else None):
        if not sql:
            continue
        frag = fragment_closure(
            sql=sql, dataset=owner, owner_path=(),
            anchor_relation=owner.name, bundle=bundle,
        )
        if frag is None:
            # None = no dialect could analyse the fragment (≠ () = analysed, local).
            # Fail closed: we can't determine the hops it crosses, so block the push.
            raise _PushBlocked(
                f"unanalyzable definition fragment on {owner.name}.{field.name} "
                f"— cannot determine the semi-join hops it crosses"
            )
        paths.extend(frag)
    return tuple(dict.fromkeys(paths))


def _path_edges_exist(
    dataset: SlayerDataset, path: KeyPath,
    datasets_by_name: Dict[str, SlayerDataset],
) -> bool:
    try:
        return follow(root=dataset, path=path, datasets_by_name=datasets_by_name) is not None
    except AmbiguousRelationshipPathError:
        return False


def _register_hop(
    nodes: Dict[KeyPath, SemiJoinHop], *, node_path: KeyPath,
    target_dataset: str, keys: List[Tuple[DatasetField, DatasetField]], declared_left: bool, lateral: Optional[str] = None,
    untrusted: bool = False, edge: Optional[OrientedRelationship] = None,
) -> None:
    nodes.setdefault(node_path, SemiJoinHop(
        to=target_dataset,
        **SemiJoinHop.key_args(keys),
        node_path=node_path,
        declared_left=declared_left,
        lateral=lateral,
        untrusted=untrusted,
        edge=edge if edge is not None and edge.condition is not None else None,
    ))


def _forward_hops(
    *, start_dataset: SlayerDataset, rel_path: KeyPath,
    base_node_path: KeyPath, datasets_by_name: Dict[str, SlayerDataset],
    nodes: Dict[KeyPath, SemiJoinHop],
) -> KeyPath:
    """Register hops along ``rel_path`` through the shared walker (reverse hops
    and edge-name tokens included); returns the final node path. The node-path
    token is the edge's CANONICAL token (its ``name`` when named, else its
    ``target_dataset``) so two spellings of one physical edge share one node and
    one alias; the hop's ``target_dataset`` is the resolved dataset.
    An ambiguous hop raises (fail closed)."""
    datasets = {**datasets_by_name, start_dataset.name: datasets_by_name.get(start_dataset.name, start_dataset)}
    chain = follow(root=start_dataset, path=rel_path, datasets_by_name=datasets)
    if chain is None:
        i = next(i for i in range(len(rel_path))
                 if follow(root=start_dataset, path=rel_path[:i + 1], datasets_by_name=datasets) is None)
        via = follow(root=start_dataset, path=rel_path[:i], datasets_by_name=datasets) or []
        raise _PushBlocked(
            f"unreachable from the aggregate's root (no relationship edge from "
            f"{via[-1].to if via else start_dataset.name} to {rel_path[i]})"
        )
    node_path = base_node_path
    for edge in chain:
        own_row = not node_path and _is_parent_hop(edge)
        node_path = (*node_path, canonical_token(edge))
        if own_row:
            continue  # the root list child's parent row is already in the producer's FROM
        _register_hop(
            nodes, node_path=node_path, target_dataset=edge.to,
            keys=relationship_key_fields(edge=edge, source=datasets[edge.source_dataset], target=datasets[edge.to]),
            declared_left=edge.join_type == JoinType.LEFT and not _alias_rows_back(edge, datasets=datasets),
            lateral=_forward_lateral(edge),
            untrusted=is_untrusted_hop(edge=edge, target=datasets[edge.to]),
            edge=edge,
        )
    return node_path


def _is_parent_hop(edge) -> bool:
    """A list child's hop back to its parent."""
    return edge.lateral is not None and edge.cardinality is not RelationshipCardinality.ONE_TO_MANY


def _forward_lateral(edge) -> Optional[str]:
    """A list child hop's list field; a parent hop below the producer root cannot be correlated (fail closed)."""
    if edge.lateral is None:
        return None
    if _is_parent_hop(edge):
        raise _PushBlocked("a list child's hop back to its parent is its own row")
    return edge.lateral


def _reverse_hops(
    *, target_path: KeyPath,
    host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    nodes: Dict[KeyPath, SemiJoinHop],
) -> KeyPath:
    """Register the reverse chain root → … → host by inverting the forward walk
    host → … → root along ``target_path`` — so an edge-name token correlates
    through the exact edge the aggregate's path selected, never a re-parsed
    dataset name. An ambiguous forward hop raises (fail closed in both modes);
    an unresolvable one blocks the push. Returns the host node's path."""
    fwd = follow(root=host_dataset, path=target_path, datasets_by_name=datasets_by_name)
    if fwd is None:
        raise _PushBlocked(
            f"unreachable from the aggregate's root (relationship path "
            f"{'.'.join(map(display_token, target_path))!r} does not resolve from "
            f"{host_dataset.name})"
        )
    node_path: KeyPath = ()
    by_name = {**datasets_by_name, host_dataset.name: host_dataset}
    for edge in reversed(fwd):
        node_path = (*node_path, reverse_token(edge))
        keys = relationship_key_fields(edge=edge, source=by_name[edge.source_dataset], target=by_name[edge.to])
        # A list child's parent is its own row, already in the producer's FROM: no hop.
        if edge.lateral is not None:
            continue
        # A reverse hop is the population correlation, not a declared relationship:
        # never null-extended.
        _register_hop(
            nodes, node_path=node_path, target_dataset=edge.source_dataset,
            keys=[(tgt, src) for src, tgt in keys],
            declared_left=False,
            edge=reversed_edge(edge),
        )
    return node_path


def _alias_rows_back(edge: OrientedRelationship, *, datasets: Dict[str, SlayerDataset]) -> bool:
    """``edge`` walked from one alias's rows back to its joined relation, which has a row for each of them."""
    target = datasets.get(edge.to)
    return target is not None and edge.declaring_dataset == edge.to and edge.name in target.joined_aliases


def _remap_ref_path(r: ValueKey, node_path: KeyPath) -> ValueKey:
    return r.model_copy(update={"path": node_path})


def _resolve_ref_anchor(
    hp: KeyPath, *, tp: KeyPath, root_dataset: SlayerDataset,
    host_dataset: SlayerDataset, lookup: Dict[str, SlayerDataset],
    nodes: Dict[KeyPath, SemiJoinHop], host_name: Optional[str],
    host_node: Optional[KeyPath],
) -> Tuple[SlayerDataset, KeyPath, KeyPath,
           Optional[KeyPath]]:
    """Where one cross-path ref anchors in the correlation tree:
    ``(base dataset, base node, relative path, host node)``."""
    if hp[: len(tp)] == tp:
        return root_dataset, (), hp[len(tp):], host_node
    if host_name is None or (tp and host_name == tp[0]):
        raise _PushBlocked(UNREACHABLE_NO_PATH)
    if hp and _path_edges_exist(root_dataset, hp, lookup):
        return root_dataset, (), hp, host_node
    if host_node is None:
        host_node = _reverse_hops(
            target_path=tp,
            host_dataset=host_dataset, datasets_by_name=lookup, nodes=nodes,
        )
    shared = 0
    while (
        shared < len(hp) and shared < len(tp) - 1
        and hp[shared] == tp[shared]
    ):
        shared += 1
    if shared:
        # The ref rides the reverse path itself: bind to that chain
        # node (same related combination, D3) instead of re-walking.
        # ``host_node`` tokens are canonical (edge name when named), so resolve
        # the base dataset through the node registry, not a token→dataset lookup.
        base_node = host_node[: len(tp) - shared]
        base_dataset = (
            lookup[nodes[base_node].to] if base_node else root_dataset
        )
        return base_dataset, base_node, hp[shared:], host_node
    return host_dataset, host_node, hp, host_node


def _register_dep_hops(
    col: ValueKey, *, node_path: KeyPath, host_dataset: SlayerDataset,
    lookup: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    nodes: Dict[KeyPath, SemiJoinHop],
) -> List[KeyPath]:
    """Register the hops a ref's Mode-A dependencies cross; return the terminal
    node paths of the VALUE definition's dependencies only — a filtered field is
    ``CASE WHEN f THEN v END``, NULL when ``v`` is, never because ``f``'s
    dependencies are (D5)."""
    dep_rels = _ref_sql_dependency_paths(
        col, host_dataset=host_dataset, datasets_by_name=lookup, bundle=bundle,
    )
    if not dep_rels:
        return []
    # Non-empty deps imply a FieldSqlKey with a resolved owner.
    assert isinstance(col, FieldSqlKey)
    value_rels = set(_ref_sql_dependency_paths(
        col, host_dataset=host_dataset, datasets_by_name=lookup, bundle=bundle,
        include_filter=False,
    ))
    owner = _owning_dataset(
        col.dataset, host_dataset=host_dataset, datasets_by_name=lookup,
    )
    assert owner is not None
    terminals: List[KeyPath] = []
    for dep_rel in dep_rels:
        terminal = _forward_hops(
            start_dataset=owner, rel_path=tuple(dep_rel),
            base_node_path=node_path, datasets_by_name=lookup, nodes=nodes,
        )
        if dep_rel in value_rels:
            terminals.append(terminal)
    return terminals


# --------------------------------------------------------------------------- #
# Null-rejection analysis. A conservative three-valued evaluation
# (values T/F/U/D) of a conjunct with hop ``h`` and its descendants NULL decides
# whether the conjunct rejects ``h``'s null-extended row (value FALSE/UNKNOWN);
# ``null_extended(h) = declared LEFT ∧ ¬rejects(h)``. DEPENDS never rejects, so a
# wrong answer can only choose LEFT (always correct), never INNER. The group's
# AND-ed predicate rejects h iff ANY of its conjuncts does, so the per-conjunct
# result combines by OR at grouping time.
_T, _F, _U, _D = "T", "F", "U", "D"
#: AND / OR folds: the first value present wins, the last is the identity.
_AND_ORDER = (_F, _U, _D, _T)
_OR_ORDER = (_T, _D, _U, _F)
_NOT_VALUE = {_T: _F, _F: _T, _U: _U, _D: _D}
_IS_NOT = "is not"

#: null-source paths per ref: nulling any hop on/above one nulls the ref.
_NullSources = Dict[ValueKey, "frozenset[KeyPath]"]


def _is_prefix(prefix: KeyPath, path: KeyPath) -> bool:
    return path[: len(prefix)] == prefix


#: Predicate-valued operators: as a value operand they are NULL iff UNKNOWN.
_PREDICATE_OPS = frozenset({"and", "or", "not"}) | PREDICATE_COMPARISON_OPS


def _operand_null(k: Any, *, h: KeyPath, srcs: _NullSources) -> bool:
    """Is value operand ``k`` NULL when hop ``h`` and its descendants are NULL?
    A leaf's null-source paths decide it; arithmetic over a null operand is null;
    a predicate is null iff UNKNOWN; a ScalarCall / Star is data-dependent."""
    if isinstance(k, TimeTruncKey):
        return _operand_null(k.source, h=h, srcs=srcs)
    if isinstance(k, (FieldKey, FieldSqlKey, StarKey)):
        return any(_is_prefix(h, p) for p in srcs.get(k, frozenset()))
    if isinstance(k, InKey) or (
        isinstance(k, ArithmeticKey) and k.op.lower() in _PREDICATE_OPS
    ):
        return _pred_value(k, h=h, srcs=srcs) == _U
    if isinstance(k, ArithmeticKey):
        return any(_operand_null(o, h=h, srcs=srcs) for o in k.operands)
    return False


def _unknown_if_null(
    operands: Iterable[Any], *, h: KeyPath, srcs: _NullSources,
) -> str:
    return _U if any(_operand_null(o, h=h, srcs=srcs) for o in operands) else _D


def _fold(*, vals: Iterable[str], order: Tuple[str, ...]) -> str:
    present = set(vals)
    return next((v for v in order if v in present), order[-1])


def _is_value(
    *, a: Any, b: Any, negated: bool, h: KeyPath, srcs: _NullSources,
) -> str:
    """``IS`` / ``IS NOT`` between a literal and a null-valued operand, either
    order (NULL IS NULL, NULL IS NOT TRUE → TRUE; the mirrors → FALSE); anything
    else is DEPENDS."""
    lit, val = (a, b) if isinstance(a, LiteralKey) else (b, a)
    if not isinstance(lit, LiteralKey) or not _operand_null(val, h=h, srcs=srcs):
        return _D
    return _T if (lit.value is None) != negated else _F


def _pred_value(cj: ValueKey, *, h: KeyPath, srcs: _NullSources) -> str:
    """Three-valued (T/F/U/D) value of predicate ``cj`` under ``h``-NULL."""
    if isinstance(cj, InKey):
        return _unknown_if_null((cj.field,), h=h, srcs=srcs)
    if not isinstance(cj, ArithmeticKey):
        return _D
    op = cj.op.lower()
    if op in ("and", "or"):
        vals = [_pred_value(o, h=h, srcs=srcs) for o in cj.operands]
        return _fold(vals=vals, order=_AND_ORDER if op == "and" else _OR_ORDER)
    if op == "not":
        return _NOT_VALUE[_pred_value(cj.operands[0], h=h, srcs=srcs)]
    if op in ("is", _IS_NOT):
        return _is_value(
            a=cj.operands[0], b=cj.operands[1], negated=op == _IS_NOT, h=h, srcs=srcs,
        )
    if op in NULL_SAFE_COMPARISON_OPS:
        return _D
    if op in PREDICATE_COMPARISON_OPS:
        return _unknown_if_null(cj.operands, h=h, srcs=srcs)
    return _D


def _ref_null_propagates(
    col: ValueKey, *, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
) -> bool:
    """A structural ref is NULL under a NULL node; a derived ref only when its
    expanded definition propagates NULL (D5), else it is data-dependent."""
    if not isinstance(col, FieldSqlKey):
        return True
    found = _derived_field_owner(
        col, host_dataset=host_dataset, datasets_by_name=datasets_by_name,
    )
    return found is not None and fragment_null_propagates(
        field=found[1], dataset=found[0], anchor_relation=found[0].name,
        bundle=bundle,
    )


def _conjunct_rejects_by_hop(
    cj: ValueKey, *, hop_paths: Iterable[KeyPath], srcs: _NullSources,
) -> Dict[KeyPath, bool]:
    """Per hop, whether ``cj`` rejects that hop's null-extended row (value F/U)."""
    return {
        hp: _pred_value(cj, h=hp, srcs=srcs) in (_F, _U) for hp in hop_paths
    }


def _conjunct_push_plan(
    cj: ValueKey, *, target_path: KeyPath, root_dataset: SlayerDataset,
    host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    bundle: ResolvedSourceBundle, host_name: Optional[str],
) -> Tuple[ValueKey, Dict[KeyPath, SemiJoinHop], Dict[KeyPath, bool]]:
    """Resolve a not-fully-attributable conjunct into a correlation-tree plan:
    the conjunct rewritten into producer-root coordinates (ref paths = tree-node
    paths, root-local refs correlate as outer references), the hop registry, and
    per-hop null-rejection (D5). Raises :class:`_PushBlocked` when a reference has
    no resolvable relationship path."""
    tp = tuple(target_path)
    lookup = dict(datasets_by_name)
    lookup.setdefault(host_dataset.name, host_dataset)
    nodes: Dict[KeyPath, SemiJoinHop] = {}
    mapping: Dict[ValueKey, ValueKey] = {}
    srcs: Dict[ValueKey, "frozenset[KeyPath]"] = {}
    host_node: Optional[KeyPath] = None
    for r in walk_value_keys(cj):
        if not isinstance(r, (FieldKey, FieldSqlKey, StarKey)):
            continue
        hp = tuple(r.path)
        base_dataset, base_node, rel, host_node = _resolve_ref_anchor(
            hp, tp=tp, root_dataset=root_dataset, host_dataset=host_dataset,
            lookup=lookup, nodes=nodes, host_name=host_name,
            host_node=host_node,
        )
        node_path = _forward_hops(
            start_dataset=base_dataset, rel_path=rel, base_node_path=base_node,
            datasets_by_name=lookup, nodes=nodes,
        )
        dep_terminals = _register_dep_hops(
            r, node_path=node_path, host_dataset=host_dataset, lookup=lookup,
            bundle=bundle, nodes=nodes,
        )
        remapped = _remap_ref_path(r, node_path)
        # Null sources: a ref is null when its own node, an ancestor or a
        # dependency terminal is — unless data-dependent (a star, a
        # non-propagating derived definition).
        if isinstance(r, StarKey) or not _ref_null_propagates(
            r, host_dataset=host_dataset, datasets_by_name=lookup, bundle=bundle,
        ):
            srcs[remapped] = frozenset()
        else:
            srcs[remapped] = frozenset({node_path, *dep_terminals})
        if remapped != r:
            mapping[r] = remapped
    # Pushdown is total over the conjunct's boolean shape — no OR/NOT
    # or single-branch block. Multiple first-level hops are a product; grouping
    # (union-find) merges shared branches downstream.
    remapped_cj = substitute_value_keys(cj, mapping)
    rejects = _conjunct_rejects_by_hop(
        remapped_cj, hop_paths=nodes.keys(), srcs=srcs)
    return remapped_cj, nodes, rejects


def _conjunct_disposition(
    cj: ValueKey, *, text: Optional[str], target_path: KeyPath,
    root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    host_name: str, host_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
) -> Tuple[Optional[BoundFilter], Optional[_Push]]:
    """Two-way ROW-conjunct disposition (D1): inline / semi-join pushed. A
    bound conjunct always resolves from the host, so a push-plan block is an
    invariant violation and propagates (fail closed), never a silent drop."""
    refs = [
        k for k in walk_value_keys(cj)
        if isinstance(k, (FieldKey, FieldSqlKey, TimeTruncKey, StarKey))
    ]

    def _attributable(r: ValueKey) -> bool:
        # Judge each ref on its dependency closure — a derived field
        # crossing a fanning hop is unattributable exactly as a structural one is.
        return key_attributable_from_root(
            key=r, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
            host_dataset=host_dataset, host_name=host_name,
        )

    mixed = not target_path and mixes_untrusted_branch(
        cj, root_dataset=root_dataset, host_dataset=host_dataset, bundle=bundle)
    attributable = all(_attributable(r) for r in refs)
    if not mixed and attributable:
        rerooted = reroot_from_root(
            cj, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_name,
        )
        return bound_filter_from_key(rerooted), None
    display = text or _canonical_name(cj)
    # A conjunct whose dependency closure no dialect can analyse is unsafe,
    # never 'crosses nothing' — fail closed for host and producers alike.
    if key_closure(
        key=cj, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
        bundle=bundle,
    ) is None:
        check_filter_dependencies_analyzable(
            filter_text=display,
            field=first_unanalyzable_filter_field(
                key=cj, anchor_dataset=host_dataset,
                anchor_relation=host_dataset.name, bundle=bundle,
            ),
        )
    key_rewritten, nodes, rejects = _conjunct_push_plan(
        cj, target_path=target_path, root_dataset=root_dataset,
        host_dataset=host_dataset, datasets_by_name=datasets_by_name,
        bundle=bundle, host_name=host_name,
    )
    # Pushed only for an untrusted to-one branch, or written by no one (empty text): unwarned.
    return None, (key_rewritten, None if attributable or text == "" else display, nodes, rejects)


class _DisposedConjunct(BaseModel):
    """One disposed population ROW conjunct (D1) with its fanning paths for the
    per-consumer same-row rule (D2)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    conjunct: ValueKey
    inline_bf: BoundFilter
    text: Optional[str] = None
    disposition: Literal["inline", "semi_join"]
    fanning_paths: Tuple[KeyPath, ...] = ()
    push: Optional[_Push] = None
    #: Pushed only for mixing an untrusted to-one branch with other reads; no path fans out.
    untrusted_only: bool = False


class PopulationFilters(BaseModel):
    """The query population's ROW-filter disposition, computed once at the host
    root (D1) and consumed by the host base query and every host-rooted regroup
    producer; each consumer derives a view for its own grain (D2)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    conjuncts: List[_DisposedConjunct] = Field(default_factory=list)

    def host_split(
        self, grain_paths: AbstractSet[KeyPath],
    ) -> Tuple[List[SemiJoinFilter], List[ValueKey]]:
        """(semi-join groups, conjunct keys to drop from the masks). A semi-join
        conjunct whose fanning branches the grain all materialises binds inline
        to the grouped row (D2); one it materialises some of quantifies only the
        rest (D6); otherwise the push as planned."""
        pushes: List[_Push] = []
        pushed_keys: List[ValueKey] = []
        for dc in self.conjuncts:
            if dc.disposition != "semi_join":
                continue
            materialised = [
                fp for fp in dc.fanning_paths if _materialised(fp, grain_paths)
            ]
            if len(materialised) == len(dc.fanning_paths):
                continue
            assert dc.push is not None
            pushes.append(
                _reduce_push(dc.push, grain_paths=grain_paths) if materialised
                else dc.push
            )
            pushed_keys.append(dc.conjunct)
        return _semi_join_groups_from_pushes(pushes), pushed_keys

    @property
    def has_semi_joins(self) -> bool:
        return any(dc.disposition == "semi_join" for dc in self.conjuncts)


class InheritedPopulation(BaseModel):
    """The enclosing plan's row-filter disposition, applied on the producer's grain."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    filters: PopulationFilters


class NoInheritedPopulation(BaseModel):
    """The producer inherits no row population; ``reason`` says why."""

    model_config = ConfigDict(frozen=True)

    reason: str


Population = InheritedPopulation | NoInheritedPopulation


def _population_of(filters: Optional[PopulationFilters]) -> Population:
    if filters is None:
        return NoInheritedPopulation(reason="the host has no row population to dispose")
    return InheritedPopulation(filters=filters)


#: A relation's rows read on a grain, each key's column named.
_RowsOn = Callable[[Sequence[ValueKey], Callable[[ValueKey], str]], PlannedRowSupply]


class _EvaluationRows(BaseModel):
    """The rows a plan's degenerate re-aggregations are computed over (semantics Axiom 2.4); by default the plan's
    host's cells."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    #: Their operand's cells: the plan is a transform's domain (Axiom 11.6).
    operand: bool = False
    #: The plan is an inferred stage: its own rows, when its metrics supply them (12.4).
    stage: bool = False
    #: The reading plan's rows, when they are not this plan's host's cells.
    rows_on: Optional[_RowsOn] = None


class ProducerContext(BaseModel):
    """What a synthesized producer inherits from its enclosing plan."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    enclosing_grain: Grain
    population: Population
    #: The one kernel-requiring aggregate this producer renders inline (its kernel's answer).
    kernel_answer: Optional[AggregateKey] = None
    #: The transform whose domain this producer's rows are (semantics Axiom 11.6).
    domain_of: Optional[ValueKey] = None
    #: Declared answers whose cells are this producer's rows: its transforms evaluate over them in place.
    in_place: FrozenSet[ValueKey] = frozenset()
    #: Its own rows, when they are not its host's.
    row_supply: Optional[PlannedRowSupply] = None
    evaluation: _EvaluationRows = _EvaluationRows()


def _rows_are_host_cells(supply: Optional[RowSupply | PlannedRowSupply]) -> bool:
    """A plan with no row supply of its own evaluates over its host's cells."""
    if isinstance(supply, RowSupply):
        return not supply.supplied
    return supply is None or not supply.branches


def _assert_attached_reads_planned(
    *, reads: Sequence[Tuple[AttachedKey, Phase]], edges: Sequence[Tuple[AttachedKey, Phase]],
    producer_grains: Mapping[str, AbstractSet[str]], producer_slots: Mapping[str, AbstractSet[str]],
    answer_slots: Mapping[str, str], resolves: Callable[[ValueKey], bool],
) -> None:
    """Every attached value a plan reads has one edge at each reading phase, joined on exactly its producer's grain
    (a slot by one member or several) through members the plan resolves, answered by a slot its producer has."""
    for key, phase in reads:
        a = key.attach
        n = sum(1 for e in edges if e == (key, phase))
        if n != 1:
            raise RuntimeError(f"attached value {a!r} read at {phase.name} has {n} edges, not one")
        if a not in producer_grains:
            raise RuntimeError(f"attached value {a!r} names no producer")
        slots = [s for s, _ in key.on]
        if len(set(key.on)) != len(key.on) or set(slots) != set(producer_grains[a]):
            raise RuntimeError(f"attached value {a!r} joins {sorted(slots)}, not its producer grain")
        unresolved = [m for m in key.members if not resolves(m)]
        if unresolved:
            raise RuntimeError(f"attached value {a!r} joins on {unresolved!r}, unresolved in its reader")
        if answer_slots.get(a) not in producer_slots.get(a, frozenset()):
            raise RuntimeError(f"attached value {a!r} has no answer slot in its producer")


def _semi_join_attach_edges(
    groups: Sequence[SemiJoinFilter], *, attaches: Sequence[RegroupAttachPlan], table: AttachTable,
) -> List[RegroupAttachPlan]:
    """A row edge for each attached value a plan's semi-joins read that no attach of its own answers."""
    own = {sub.placeholder.attach for a in attaches for sub in a.substitutions if isinstance(sub.placeholder, AttachedKey)}
    reads = [k for k in attached_reads([c for g in groups for c in g.conjuncts]) if k.attach not in own]
    return [table.edge([k], phase="row") for k in {k.attach: k for k in reads}.values()]


def _with_semi_joins(
    plan: PlannedQuery, semi_joins: List[SemiJoinFilter], *, producer_registry: ProducerRegistry,
) -> PlannedQuery:
    """``plan`` restricted by ``semi_joins``, with an edge for each attached value they read; its query windows over
    its population read the rows they keep."""
    layer = plan.population_windows
    if layer is not None:
        plan = plan.model_copy(update={"population_windows": layer.model_copy(update={
            "semi_joins": (*layer.semi_joins, *semi_joins)})})
    return plan.model_copy(update={"semi_join_filters": semi_joins, "regroup_attach_plans": [
        *plan.regroup_attach_plans,
        *_semi_join_attach_edges(semi_joins, attaches=plan.regroup_attach_plans, table=producer_registry.attaches),
    ]})


def _materialised(
    path: KeyPath, grain_paths: AbstractSet[KeyPath],
) -> bool:
    return any(len(path) <= len(gp) and gp[: len(path)] == path for gp in grain_paths)


def _reduce_push(
    push: _Push, *, grain_paths: AbstractSet[KeyPath],
) -> _Push:
    """Drop the hops the consumer's grain materialises — their refs bind to the
    outer query's aliases — and quantify only the rest (D6)."""
    key, text, nodes, rejects = push
    kept = {p: h for p, h in nodes.items() if not _materialised(p, grain_paths)}
    if len(kept) == len(nodes):
        return push
    assert kept, f"population conjunct {text!r}: every hop materialised yet not inlined"
    return key, text, kept, {p: r for p, r in rejects.items() if p in kept}


def _dispose_one_conjunct(
    cj: ValueKey, *, text: Optional[str],
    host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    bundle: ResolvedSourceBundle,
) -> _DisposedConjunct:
    """Dispose one top-level population conjunct (D1) — inline or semi-join —
    recording its fanning paths for the per-consumer same-row rule (D2)."""
    inline_bf, pushed = _conjunct_disposition(
        cj, text=text, target_path=(), root_dataset=host_dataset,
        datasets_by_name=datasets_by_name, host_name=host_dataset.name,
        host_dataset=host_dataset, bundle=bundle,
    )
    closure = key_closure(
        key=cj, anchor_dataset=host_dataset,
        anchor_relation=host_dataset.name, bundle=bundle,
    ) or ()
    unsafe = [p for p in closure if p and not safe_reachable(root=host_dataset, path=p, datasets_by_name=datasets_by_name)]
    untrusted = [p for p in closure if p and p not in unsafe
                 and untrusted_branch(root=host_dataset, path=p, datasets_by_name=datasets_by_name) is not None]
    fanning = tuple(_canonical_path(p, root=host_dataset, datasets_by_name=datasets_by_name) for p in [*unsafe, *untrusted])
    if inline_bf is not None:
        disposition: Literal["inline", "semi_join"] = "inline"
        push = None
    else:
        assert pushed is not None
        disposition, push = "semi_join", pushed
        inline_bf = bound_filter_from_key(cj)
    return _DisposedConjunct(
        conjunct=cj, inline_bf=inline_bf, text=text,
        disposition=disposition, fanning_paths=fanning, push=push, untrusted_only=not unsafe,
    )


def dispose_population_filters(
    *, prebound: PreboundQuery, filter_typings: Sequence[ConjunctTyping],
    scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Optional[PopulationFilters]:
    """Dispose the population masks' conjuncts once at the host root (D1) — inline /
    semi-join / excluded — recording each conjunct's fanning paths for the
    per-consumer same-row rule (D2). Raises the analyzability error on a conjunct
    whose closure cannot be analysed."""
    return _disposed_masks(_population_masks(prebound, filter_typings, phase="row"), scope=scope, bundle=bundle)


def _disposed_masks(
    masks: _PopulationMasks, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Optional[PopulationFilters]:
    """``masks``' conjuncts disposed at the host root: inline or semi-join."""
    host_dataset = scope.population
    if host_dataset is None:
        return None
    out: List[_DisposedConjunct] = [
        _dispose_one_conjunct(
            cj, text=mask.text, host_dataset=host_dataset,
            datasets_by_name=bundle.datasets_by_name, bundle=bundle,
        )
        for mask in masks.entries
        for cj in split_top_level_and(mask.bound.value_key)
    ]
    return PopulationFilters(conjuncts=out)


def _drop_conjuncts(
    value_key: ValueKey, drop: AbstractSet[ValueKey],
) -> Optional[ValueKey]:
    """Rebuild a filter's key keeping only the top-level AND conjuncts not in
    ``drop`` (the ones pushed to a semi-join); ``None`` when all are dropped."""
    if not drop:
        return value_key
    kept = [cj for cj in split_top_level_and(value_key) if cj not in drop]
    if not kept:
        return None
    result = kept[0]
    for cj in kept[1:]:
        result = ArithmeticKey(op="and", operands=(result, cj))
    return result


def _canonical_path(
    path: Sequence[PathToken], *, root: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
) -> KeyPath:
    """A relationship path in canonical hop tokens (edge name, else target dataset — D3),
    so closure paths and push nodes compare regardless of spelling."""
    edges = follow(root=root, path=tuple(path), datasets_by_name=datasets_by_name)
    if edges is None:
        return tuple(path)
    return tuple(canonical_token(e) for e in edges)


def _grain_closure_paths(
    grain_keys: Sequence[ValueKey], *, host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
) -> "set[KeyPath]":
    """Every relationship path (canonical) the grain keys' dependency closures cross —
    the paths a consumer's grain materialises (D2)."""
    out: "set[KeyPath]" = set()
    for k in grain_keys:
        closure = key_closure(
            key=k, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
            bundle=bundle,
        )
        for p in closure or ():
            if p:
                out.add(_canonical_path(
                    p, root=host_dataset, datasets_by_name=bundle.datasets_by_name))
    return out


class _ProducerSynthesisContext(BaseModel):
    """The per-plan inputs every cross-dataset producer synthesis shares."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    prebound: PreboundQuery
    bundle: ResolvedSourceBundle
    host_dataset: InstanceOf[SlayerDataset]
    datasets_by_name: Dict[str, InstanceOf[SlayerDataset]]
    projected_dim_keys: List[ValueKey]
    projected_td_keys: List[ValueKey]
    #: The only filters any producer inherits.
    masks: _PopulationMasks
    scope: DatasetScope
    stage_schemas: Dict[str, StageSchema]
    # Every aggregate's home (Axiom 2), resolved in the elaborator.
    homes: AggregateHomes = Field(default_factory=AggregateHomes)
    # The population a windowed producer's endpoints are drawn from.
    population: Optional[Population] = None
    # A transform's domain: a windowed constituent's cells are its unwindowed twin's (Axiom 11.6).
    own_window_cells: bool = False
    evaluation: _EvaluationRows = _EvaluationRows()

    def home_of(self, agg: AggregateKey) -> KeyPath:
        return self.homes.of(agg).path

    def dim_display(self, key: ValueKey) -> str:
        return _query_dim_display(self.prebound, key)

    def endpoints_source(self) -> "_EndpointsSource":
        return _EndpointsSource(
            host_dataset=self.host_dataset, bundle=self.bundle, scope=self.scope,
            stage_schemas=self.stage_schemas, population=self.population,
            population_filters=self.masks.filters,
            mode_policy=self.prebound.mode_policy, ranking_candidates=self.prebound.ranking_candidates,
        )


def _query_dim_display(prebound: PreboundQuery, key: ValueKey) -> str:
    """A key's query name: its first declared dimension's name as the query writes it, else its expression text (a
    synthesized dimension's minted name is no written one)."""
    grain = prebound.declared_metrics[: prebound.n_dims + prebound.n_time_dimensions]
    for dm in grain:
        if dm.name_is_explicit and dm.bound.value_key == key:
            return dm.declared_name
    return next((dm.public_name for dm in grain if dm.bound.value_key == key and dm.public_name
                 and dm.public_name != dm.declared_name), key_display(key))


_KeyT = TypeVar("_KeyT", bound=ValueKey)


def _query_spelling(key: ValueKey, *, context: _ProducerSynthesisContext) -> str:
    """``key`` in canonical form, each reference spelled from its query anchor, a time bucket by its field."""
    if isinstance(key, TimeTruncKey):
        key = key.source
    host = context.host_dataset
    datasets = {**context.datasets_by_name, host.name: host}
    mapping: Dict[ValueKey, ValueKey] = {
        r: _anchor_spelled(r, host_name=host.name, datasets=datasets)
        for r in dict.fromkeys(walk_value_keys(key)) if isinstance(r, (FieldKey, FieldSqlKey, StarKey))
    }
    return key_display(substitute_value_keys(key, mapping) if mapping else key)


def _anchor_spelled(
    r: FieldKey | FieldSqlKey | StarKey, *, host_name: str, datasets: Mapping[str, SlayerDataset],
) -> ValueKey:
    """``r`` with its path spelled from its anchor (else its frame, else the host)."""
    def spelled(name: PathToken) -> PathToken:
        dataset = datasets.get(name) if isinstance(name, str) else None
        return spelled_name(dataset.spelling) if dataset is not None else name

    if isinstance(r, (FieldKey, FieldSqlKey)) and r.anchor is not None:
        return r.model_copy(update={"path": (spelled(r.anchor[0]), *r.anchor[1:]), "anchor": None})
    frame = token_anchor(r.path[0]) if r.path else None
    if frame is not None:
        return r.model_copy(update={"path": (spelled(frame), *r.path[1:])})
    return r.model_copy(update={"path": (spelled(host_name), *r.path)})


def _broadcast_replacement(
    agg: AggregateKey, attributable: Iterable[ValueKey], *, context: _ProducerSynthesisContext,
) -> Dict[str, Any]:
    """A broadcast attach's call and the ``partition_by=`` returning its values."""
    return {
        "broadcast_call": _query_spelling(agg, context=context),
        "broadcast_partition_by": list(dict.fromkeys(_query_spelling(g, context=context) for g in attributable)),
    }


class _UnattributableDim(NamedTuple):
    """A requested grain dimension not attributable from the aggregate's root: its host key, query name, broadcast
    reason and its key routed from the home."""

    key: ValueKey
    name: str
    reason: str
    routed: ValueKey


def _home_filters(
    base_filters: List[Tuple[BoundFilter, Optional[str]]], *, read: Callable[[ValueKey], Optional[ValueKey]],
) -> List[Tuple[BoundFilter, Optional[str]]]:
    """The population masks' conjuncts as the home reads them; a conjunct the home reaches by no relationship path
    restricts it as a product does — not at all (semantics Axiom 3.1)."""
    out: List[Tuple[BoundFilter, Optional[str]]] = []
    for bf, text in base_filters:
        for cj in split_top_level_and(bf.value_key):
            at_home = read(cj)
            if at_home is not None:
                out.append((bound_filter_from_key(at_home), text))
    return out


def _alias_matched(
    path: KeyPath, *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> List[Tuple[BoundFilter, Optional[str]]]:
    """A home at ``path`` past an alias holds the rows that alias's rows reach (semantics Axiom 16): the alias matched
    back along the path. Written by no one (empty text): pushed unwarned."""
    frame = home_frame(path, host=host, datasets_by_name=datasets_by_name)
    behind = None if frame is None else alias_behind(frame, datasets_by_name=datasets_by_name)
    if behind is None:
        return []
    rows, back = behind
    assert rows.alias_key is not None
    return [(bound_filter_from_key(_hop_matched(back, key=rows.alias_key)), "")]


def _meets_as_product(*, home: SlayerDataset, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """No relationship path joins ``home`` to the population ``host``."""
    if home.name == host.name or host.population_spine:
        return False
    try:
        return anchor_route(reader=home, anchor=host, datasets_by_name=datasets_by_name).unrelated
    except UnresolvableDimensionRelationshipError:
        return False


def _rooted_at_home(
    key: _KeyT, *, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_name: str, read: Callable[[ValueKey], Optional[ValueKey]],
) -> _KeyT:
    """An aggregation's key in its home's coordinates: its interior re-rooted along ``target_path``, every grain it
    carries (a nested ``partition_by=``, a transform's keys) read from the home by its own route."""
    def rerooted(k: ValueKey) -> ValueKey:
        return reroot_from_root(k, target_path=target_path, root_dataset=root_dataset,
                                datasets_by_name=datasets_by_name, host_name=host_name)

    return cast(_KeyT, _HomeRooting(rerooted=rerooted, read=read).interior(key))


class _HomeRooting(NamedTuple):
    """Re-roots an aggregation's interior; its grains are read from the home, falling back to re-rooting."""

    rerooted: Callable[[ValueKey], ValueKey]
    read: Callable[[ValueKey], Optional[ValueKey]]

    def grain(self, k: ValueKey) -> ValueKey:
        return self.read(k) or self.rerooted(k)

    def interior(self, k: Any) -> Any:
        if not isinstance(k, VALUE_KEY_TYPES):
            return k
        if isinstance(k, AggregateKey):
            return self._aggregate(k)
        if isinstance(k, TransformKey):
            return k.model_copy(update={
                "input": self.interior(k.input), "order": tuple(self.interior(o) for o in k.order),
                "partition_keys": Grain.of(self.grain(p) for p in k.partition_keys),
                "time_key": None if k.time_key is None else self.grain(k.time_key),
            })
        if is_transform(k):
            # Its row-level keys are grain members.
            return k.map_children(lambda c: self.grain(c) if c.phase is Phase.ROW else self.interior(c))
        if any(isinstance(c, (AggregateKey, TransformKey)) or is_transform(c) for c in walk_value_keys(k)):
            return k.map_children(self.interior)
        return self.rerooted(k)

    def _aggregate(self, k: AggregateKey) -> AggregateKey:
        # A pick over cells ranks by a grain key of its operand.
        over_cells = is_ranked_over_cells(k)
        return k.model_copy(update={
            "source": self.interior(k.source),
            "args": tuple(self.grain(cast(ValueKey, a)) if over_cells and isinstance(a, VALUE_KEY_TYPES) else self.interior(a)
                          for a in k.args),
            "kwargs": tuple((n, self.interior(v)) for n, v in k.kwargs),
            "filter": None if k.filter is None else self.interior(k.filter),
            "order": tuple(self.interior(o) for o in k.order),
            "partition_keys": None if k.partition_keys is None else Grain.of(self.grain(p) for p in k.partition_keys),
            # A fill's member is a grain member, its values read at the same root.
            "fills": tuple(f.model_copy(update={"member": self.grain(f.member), "values": self.grain(f.values)})
                           for f in k.fills),
        })


def _synthesize_cross_dataset_producer(  # NOSONAR(S3776) — one cohesive target-rooted producer synthesis (root / safe-grain / broadcast / inputs / filter-inheritance / recursive plan / attach); the arms share the re-rooting coordinate state.
    *,
    agg: AggregateKey,
    attach_phase: Literal["row", "combined"],
    public_alias: Optional[str],
    context: _ProducerSynthesisContext,
    declared_type: Optional[DataType] = None,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]] = None,
    mapping: Mapping[ValueKey, ValueKey] = MappingProxyType({}),
    home_path: Optional[KeyPath] = None,
    at_reader: bool = False,
) -> RegroupAttachPlan:
    """Build one target-rooted regroup producer for a cross-dataset aggregate: root at its source, compute at the fan-out-safe grain subset, broadcast the rest; a host key embedding another producer's answer joins on its attached value (``mapping``). A re-aggregation is planned whole at ``home_path``, over every dimension that home reaches; ``at_reader``: a degenerate one, over its reader's rows."""
    prebound, bundle = context.prebound, context.bundle
    host_dataset, datasets_by_name = context.host_dataset, context.datasets_by_name
    projected_dim_keys = context.projected_dim_keys
    projected_td_keys = context.projected_td_keys
    stage_schemas = context.stage_schemas
    target_path = context.home_of(agg) if home_path is None else home_path
    # A re-aggregation resolves its own grain and ranking inside its producer.
    first_order = not is_reaggregation_key(agg)
    root_dataset = walk_key_path(dataset=host_dataset, path=target_path, bundle=bundle)
    if root_dataset is None:  # pragma: no cover — bind resolved the path already
        check_cross_dataset_source_resolves(
            target_path=target_path, host_name=host_dataset.name,
        )
    root_dataset = bundle.factor_free(root_dataset)
    root_name = root_dataset.name
    alias = public_alias or _aggregation_alias(agg)

    # Requested grain G: explicit partition_by (in canonical order, so a refusal names one key) else the query
    # dimensions.
    if agg.partition_keys is not None:
        requested = _regroup_partition_order(agg.partition_keys)
        explicit = agg.written_grain is not None
    else:
        # A member the rest of the grain determines is redundant to group by: it neither associates nor broadcasts.
        kept = _prune_functionally_determined_grain(Grain.of([*projected_dim_keys, *projected_td_keys]))
        requested = [g for g in [*projected_dim_keys, *projected_td_keys] if g in kept]
        explicit = False

    policy = context.prebound.mode_policy
    # Host included so the reverse (fanning) hop resolves for the broadcast
    # reason; attributability/filter routing keep the host-free map unchanged.
    datasets_with_host = {**datasets_by_name, host_dataset.name: host_dataset}
    reaching = root_dataset
    # A filter on a dataset the home meets only as a product restricts it as that product (Axiom 3.1).
    met = product_anchors(
        [bf.value_key for bf in context.masks.filters],
        home=root_dataset, host=host_dataset, datasets_by_name=datasets_with_host, path=target_path)
    if met:
        root_dataset = root_dataset.with_unrelated(root_dataset.unrelated_datasets | met)
    home = root_dataset
    home_bundle = bundle.rerooted(home)
    home_datasets = {**datasets_with_host, home.name: home}

    def read(key: _KeyT) -> Optional[_KeyT]:
        """``key`` as the home reaches it, never across a filter's product hop."""
        return home_reach(key, home=reaching, host=host_dataset, datasets_by_name=home_datasets, path=target_path,
                          fanning=policy.associates, source=agg.source)

    # A restricted stage's carried metric counts only the home rows associated with the stage's rows (Axiom 14).
    presence = host_dataset.presence
    unmarked, marked = without_present_rows(agg, presence) if presence is not None else (agg, False)
    # Written by no one (empty text): pushed unwarned.
    present = [(bound_filter_from_key(present_rows(presence)), "")] if marked and presence is not None else []
    base_filters_with_text = _home_filters([*context.masks.with_text, *present], read=lambda key: home_reach(
        key, home=home, host=host_dataset, datasets_by_name=home_datasets, path=target_path,
        fanning=policy.associates, source=agg.source))
    base_filters_with_text.extend(_alias_matched(target_path, host=host_dataset, datasets_by_name=home_datasets))

    def attributable_at_home(key: ValueKey) -> bool:
        return grain_member_attributable(
            key=key, target_path=(), root_dataset=home, datasets_by_name=home_datasets, bundle=home_bundle,
            host_dataset=home, host_name=home.name,
        )

    def broadcast_reason_at_home(key: Optional[ValueKey], spelled: Optional[ValueKey] = None) -> str:
        if key is None and spelled is not None and reads_the_spine(spelled, host=host_dataset, datasets_by_name=home_datasets):
            if not (host_dataset.population_spine and home.name == host_dataset.name) and routes(
                    root=home, target=TIME_SPINE_DATASET, datasets_by_name=home_datasets, cap=1):
                return f"crosses a fanning or unproven relationship hop to {TIME_SPINE_DATASET}"
            return f"{home.name} has no route to the time spine"
        return UNREACHABLE_NO_PATH if key is None else key_broadcast_reason(
            key=key, target_path=(), root_dataset=home, datasets_by_name=home_datasets, bundle=home_bundle,
            host_dataset=home, host_name=home.name,
        )

    def home_determined(g: ValueKey) -> Optional[ValueKey]:
        """``g`` in the home's coordinates when the home determines it, else ``None``."""
        shared = shared_relationship_key_reroot(
            key=g, target_path=target_path, host_dataset=host_dataset, datasets_by_name=datasets_by_name,
        )
        if shared is not None:
            return shared
        g_home = read(g)
        return g_home if g_home is not None and attributable_at_home(g_home) else None

    # Safe grain S (attributable from R) vs unattributable.
    safe_pairs: List[Tuple[ValueKey, ValueKey]] = []  # (host_key, rerooted_key)
    unattributable: List[_UnattributableDim] = []
    # Members the home reaches by no relationship path: broadcast across, never associated.
    unreached: List[_UnattributableDim] = []
    # Attributable members mixing an untrusted to-one branch with other reads: associated, never warned.
    untrusted_mixed: List[_UnattributableDim] = []
    # Attributable members reaching an alias the home's aliases pin: associated, never warned (Axiom 16).
    pinned: List[_UnattributableDim] = []
    # A source measure's engine counts each home row once in every group, so it is attributable wherever it is read.
    measured = isinstance(agg, SourceMeasureKey)
    for g in requested:
        shared = shared_relationship_key_reroot(
            key=g, target_path=target_path, host_dataset=host_dataset,
            datasets_by_name=datasets_by_name,
        )
        g_home = read(g)
        if shared is not None:
            # The join-key identity needs no join in the producer.
            safe_pairs.append((g, shared))
        elif g_home is not None and (not first_order or measured):
            safe_pairs.append((g, g_home))
        elif g_home is not None and attributable_at_home(g_home):
            check_axis_rebucket(host_key=g, rerooted=g_home, host=host_dataset, root=root_dataset, bundle=bundle)
            if mixes_untrusted_branch(g_home, root_dataset=home, host_dataset=home, bundle=home_bundle):
                untrusted_mixed.append(_UnattributableDim(
                    key=g, name=context.dim_display(g), reason="", routed=g_home))
            elif determined_through_pin(key=g_home, root=home, bundle=home_bundle):
                pinned.append(_UnattributableDim(key=g, name=context.dim_display(g), reason="", routed=g_home))
            else:
                safe_pairs.append((g, g_home))
        else:
            dim = _UnattributableDim(
                key=g, name=context.dim_display(g), reason=broadcast_reason_at_home(g_home, g), routed=g_home or g,
            )
            unattributable.append(dim)
            if g_home is None:
                unreached.append(dim)

    def candidate_determined(c: ValueKey) -> Optional[ValueKey]:
        """A default ranking-key candidate in the home's coordinates; ``None`` when the home does not determine it,
        an ambiguous route included."""
        try:
            return home_determined(c)
        except UnresolvableDimensionRelationshipError:
            return None

    # The query's dimensions the home determines, in its coordinates and order: its default ranking-key candidates.
    ranking_candidates = list(prebound.ranking_candidates) if not target_path else [
        rr for c in prebound.ranking_candidates if (rr := candidate_determined(c)) is not None
    ]

    # One rooting law (Axiom 2.5): re-anchor into the home's coordinates once, a
    # host-side leaf becoming a reverse-hop reference, so every attached input's
    # producer compiles at its own home whatever the mode.
    agg_rooted = _rooted_at_home(
        # A re-aggregation's defaulted grains are the dimensions its home reaches.
        unmarked if first_order else cast(AggregateKey, without_defaulted_keys(unmarked, dropped=[u.key for u in unreached])),
        target_path=target_path, root_dataset=root_dataset,
        datasets_by_name=datasets_by_name, host_name=host_dataset.name, read=read,
    )
    # A home no relationship path joins to the population meets it as a product: every cell associates all home
    # rows — the broadcast producer, warned as associated.
    product = bool(unreached) or _meets_as_product(home=home, host=host_dataset, datasets_by_name=home_datasets)
    product_associate = policy.associates and product

    # A crossing implicit ranking key fails closed in every mode, ahead of any grain or axis decision.
    if first_order and is_ranked(agg_rooted) and explicit_ranking_key(agg_rooted) is None:
        _checked_ranking_time_key(
            row_keys=ranking_candidates, agg_key=agg_rooted, root_dataset=root_dataset,
            bundle=bundle.rerooted(root_dataset), alias=canonical_aggregate_alias(agg, profile="stage_expression"),
            target_rooted=bool(target_path),
        )
    active_td = prebound.main_time_key
    td_home = read(active_td) if active_td is not None else None
    if window_kwarg_of(agg) is not None and active_td is not None and td_home is not None and not attributable_at_home(
        td_home,
    ):
        # A fanning window axis is judged before the grain: it associates, or it is refused.
        if not policy.associates or product:
            check_windowed_time_axis_attributable(
                alias=alias, root_name=root_name, active_td_name=context.dim_display(active_td),
                attributable=False,
            )
        if all(u.key != active_td for u in unattributable):
            unattributable.append(_UnattributableDim(
                key=active_td, name=context.dim_display(active_td), reason=broadcast_reason_at_home(td_home),
                routed=td_home,
            ))
    reached = [u for u in unattributable if u not in unreached]
    # Association only when a DIMENSION the home reaches is unattributable, mixes an untrusted branch or is
    # determined through a pin; attached inputs never need it.
    unwarned = [*untrusted_mixed, *pinned]
    associate = (policy.associates and bool(reached)) or (bool(unwarned) and not unattributable)
    if not associate:
        safe_pairs = [*safe_pairs, *((u.key, u.routed) for u in unwarned)]
    entity: Optional[_AssociationEntity] = None
    if associate:
        entity = _association_entity(
            root_dataset=root_dataset, target_path=(), unattributable=[*reached, *unwarned],
            host_dataset=home, datasets_by_name=home_datasets, bundle=bundle,
        )
    window_td_key: Optional[TimeTruncKey] = None
    semi_joins: List[SemiJoinFilter] = []
    broadcast: List[Tuple[str, str]] = []
    picked_params: List[PickedParam] = []
    restricted_texts: List[str] = []
    entity_keys_root: List[ValueKey] = []
    associated_metric: Optional[str] = None
    associated_dimensions: List[str] = []

    if associate:
        # ASSOCIATION ARM (D2-4, 8): keep every unattributable dimension as a
        # rerooted grain member joined back on the host key, and dedup per home
        # entity via the association kernel — a home entity absent from the
        # population still counts in the cells its own path reaches.
        assert entity is not None and root_dataset is not None
        home_root = root_dataset
        agg_rooted = agg_rooted.model_copy(update={"locus": "host"})
        picked_params, entity_keys_root = _association_arm(
            agg=agg, agg_rooted=agg_rooted, alias=alias, entity=entity,
            target_path=target_path, host_dataset=host_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
            rooted=lambda value: _rooted_at_home(
                value, target_path=target_path, root_dataset=home_root,
                datasets_by_name=datasets_by_name, host_name=host_dataset.name, read=read,
            ),
        )
        # The unattributable dims join back on the host key exactly like safe_pairs.
        safe_pairs = [*safe_pairs, *entity.assoc_pairs]
        inherited, restricted_texts, semi_joins = _association_inline_filters(
            base_filters=base_filters_with_text, target_path=(),
            root_dataset=root_dataset, datasets_by_name=home_datasets,
            host_dataset=home, bundle=home_bundle,
        )
        associated_metric = None if explicit or not unattributable else alias
        associated_dimensions = (
            [] if explicit else [u.name for u in unattributable]
        )
        if window_kwarg_of(agg) is not None:
            if active_td is None or td_home is None:
                # No time axis, or one the home cannot read: the window has nothing to slide over.
                check_windowed_time_axis_attributable(
                    alias=alias, root_name=root_name, attributable=False,
                    active_td_name=None if active_td is None else context.dim_display(active_td),
                )
            assert active_td is not None and td_home is not None  # the checker raised otherwise
            window_td_key = cast(TimeTruncKey, dict(safe_pairs).get(active_td) or td_home)
    else:
        # BROADCAST / ERROR ARM: an unattributable explicit key is a hard error.
        if product_associate:
            associated_metric = None if explicit or not unattributable else alias
            associated_dimensions = [] if explicit else [u.name for u in unattributable]
        else:
            check_partition_keys_attributable(
                alias=alias, root_name=root_name, explicit=explicit,
                unattributable=[(u.name, u.reason) for u in unattributable],
            )
            broadcast = [(u.name, u.reason) for u in unattributable]
        if target_path != source_anchor_path(agg.source):
            # The source sits beyond the home: render inline as a host-locus
            # aggregate joining the to-one path from the home, never a
            # source-rooted producer.
            agg_rooted = agg_rooted.model_copy(update={"locus": "host"})
        _assert_cross_dataset_inputs_safe(
            agg=agg, agg_rooted=agg_rooted, root_dataset=root_dataset, root_name=root_name,
            target_path=target_path, bundle=bundle, datasets_by_name=datasets_by_name,
            host_name=host_dataset.name, host_dataset=host_dataset,
        )

        # A windowed cross-dataset aggregate folds the active TD into its grain as the bucket (must be attributable from the root).
        if window_kwarg_of(agg) is not None:
            active_td = prebound.main_time_key
            check_windowed_time_axis_attributable(
                alias=alias, root_name=root_name,
                active_td_name=(
                    None if active_td is None else context.dim_display(active_td)
                ),
                attributable=td_home is not None and attributable_at_home(td_home),
            )
            assert td_home is not None  # the checker raised otherwise
            window_td_key = cast(TimeTruncKey, td_home)

        inherited, semi_joins = _cross_dataset_inherited_filters(
            base_filters=base_filters_with_text, target_path=(),
            root_dataset=root_dataset, datasets_by_name=home_datasets,
            host_name=home.name, host_dataset=home, bundle=home_bundle,
        )

    if first_order:
        # A key only the linkage supplies is read on its cells alone (semantics 12.2).
        inherited = [*inherited, *(bf for g in _linked_keys(requested, context=context)
                                   if (g_home := read(g)) is not None
                                   for bf in _members_matched(g_home, home=home, datasets=home_datasets))]

    # SHARED TAIL: root at the home, compile the producer, attach on the host key.
    if agg.partition_keys is not None:
        # Inside its producer an explicit grain is the producer's own: a key it does not group by is constant there.
        agg_rooted = agg_rooted.model_copy(update={"partition_keys": Grain.of(rr for _g, rr in safe_pairs)})
    condition, unfiltered = _group_row_restriction([agg_rooted])
    if condition is not None:
        inherited = [*inherited, row_restriction_from_key(condition)]
        agg_rooted = unfiltered[agg_rooted]
    _check_param_partition_keys(agg=agg, alias=alias, context=context)
    _check_attached_params_determined(
        agg=agg, alias=alias, target_path=target_path, root_dataset=root_dataset,
        datasets_by_name=home_datasets, bundle=home_bundle, read=read,
        projected_dim_keys=projected_dim_keys, projected_td_keys=projected_td_keys,
        active_bucket=prebound.main_time_key,
    )
    numbered: List[SlayerDataset] = []
    if associate and entity is not None:
        root_dataset, numbered = entity.root_dataset, entity.numbered
    stamped = [home] if met and all(d.name != home.name for d in numbered) else []
    root_bundle = bundle.rerooted(root_dataset, replacing=[*numbered, *stamped])
    if not first_order:
        # Its rows are its home's own, never the stage anchor's product.
        root_bundle = root_bundle.model_copy(update={"stage_anchor": None})
    root_scope = DatasetScope(population=root_dataset)
    # Every host member reading each home key: two members at one home key (a spine bucket beside its axis column)
    # both join back on it.
    hosts_of: Dict[ValueKey, List[ValueKey]] = {}
    for hk, rr in safe_pairs:
        if hk not in hosts_of.setdefault(rr, []):
            hosts_of[rr].append(hk)
    if window_td_key is not None:
        # The bucket joins back on the consumer's own active TD.
        assert prebound.main_time_key is not None
        hosts_of.setdefault(window_td_key, [prebound.main_time_key])
    grain_keys = Grain.of(rr for _, rr in safe_pairs)
    # The producer metric keeps the CANONICAL alias (root fields could shadow the public name).
    producer_prebound, ordered_pks, canonical_of = _regroup_producer_prebound(
        pks=_regroup_partition_order(grain_keys), aggs=[agg_rooted],
        typing=_typing(
            scope=DatasetScope(population=root_dataset), bundle=root_bundle, producer_registry=producer_registry,
        ),
        inherited=inherited, window_td_key=window_td_key,
        # A re-aggregation's own producers report under the metric's name.
        public_alias_by_agg=None if first_order else {agg_rooted: alias},
        explicit_types=(
            {agg_rooted: declared_type} if declared_type is not None else None
        ),
        mode_policy=prebound.mode_policy, ranking_candidates=ranking_candidates,
    )
    agg_rooted = canonical_of[agg_rooted]
    decision = _kernel_decision(
        answer=agg_rooted, windowed=window_td_key is not None, associate=associate,
    ) if first_order else None
    evaluation = _EvaluationRows()
    if at_reader:
        # Each home key by the host key it reads: the grain's, and every field the aggregation reads beside it.
        read_fields = {k: read(k) for k in walk_value_keys(agg) if isinstance(k, (FieldKey, FieldSqlKey))}
        evaluation = _evaluation_at_home(
            context, attach_phase=attach_phase, producer_registry=producer_registry, members=hosts_of,
            reads={rr: k for k, rr in read_fields.items() if rr is not None},
        )
    producer_plan = compile_synthesized(
        prebound=producer_prebound,
        source_dataset=root_name,
        bundle=root_bundle, scope=root_scope,
        stage_schemas=stage_schemas,
        producer_registry=producer_registry,
        population=NoInheritedPopulation(
            reason="target-rooted: re-roots and disposes the inherited filters itself",
        ),
        kernel_answer=_kernel_answer(decision),
        row_supply=evaluation.rows_on(ordered_pks, functools.partial(_cell_name, names={
            pk: dm.declared_name for pk, dm in zip(ordered_pks, producer_prebound.declared_metrics)
        })) if evaluation.rows_on is not None and ordered_pks else None,
        evaluation=evaluation,
    )
    if semi_joins:
        assert isinstance(producer_registry, ProducerRegistry)
        producer_plan = _with_semi_joins(producer_plan, semi_joins, producer_registry=producer_registry)
    if met:
        producer_plan = producer_plan.model_copy(update={"stage_bundle": root_bundle})
    # An attached parameter row-attached inside the producer: map each picked key
    # through the sub-plan's substitutions so the level-1 pick references the
    # producer's row-attach field, not the raw aggregate.
    if picked_params:
        _param_subst = {
            sub.original_key: sub.placeholder
            for a in producer_plan.regroup_attach_plans
            for sub in a.substitutions
        }
        if _param_subst:
            picked_params = [
                pp.model_copy(update={
                    "key": substitute_value_keys(key=pp.key, mapping=_param_subst),
                }) if pp.key is not None else pp
                for pp in picked_params
            ]
    answer_slot = _recorded_answer_slot(producer_plan, agg_rooted)
    producer_grain_ids = list(producer_plan.projection)[: len(ordered_pks)]
    join_pairs: List[Tuple[ValueKey, SlotId]] = []
    for i, rr in enumerate(ordered_pks):
        slot_id = next(
            (s.id for s in slots_in_phase(producer_plan.slots, phase=Phase.ROW) if s.key == rr), None,
        )
        if slot_id is None:
            slot_id = producer_grain_ids[i]
        join_pairs.extend((substitute_value_keys(hk, mapping), slot_id) for hk in hosts_of[rr])
    _assert_attach_covers_producer_grain(
        joined_slot_ids={slot_id for _, slot_id in join_pairs},
        producer_grain_slot_ids=_producer_grain_slot_ids(producer_plan),
    )
    cm_attach_kwargs: Dict[str, Any] = (
        {"kernel": AssociationProducerKernel(
            entity_keys=entity_keys_root, picked_params=picked_params,
        )}
        if decision is not None and decision.reducer == "plain"
        else _decided_kernel(
            decision, producer_plan=producer_plan, root_dataset=root_dataset,
            bundle=root_bundle,
            alias=canonical_aggregate_alias(agg, profile="stage_expression"),
            target_rooted=bool(target_path), ranking_candidates=producer_prebound.ranking_candidates,
        )
    )
    kernel = cm_attach_kwargs.get("kernel")
    if associate and isinstance(kernel, (RankedProducerKernel, TrailingWindowProducerKernel)):
        kernel = kernel.model_copy(update={
            "association": EntityDedup(entity_keys=entity_keys_root),
        })
        cm_attach_kwargs["kernel"] = kernel
    if isinstance(kernel, TrailingWindowProducerKernel):
        endpoints, endpoint_keys = _windowed_attach_endpoints(
            context=context, agg=agg, home=home.name, home_path=target_path, ordered_pks=ordered_pks,
            hosts_of=hosts_of, producer_registry=producer_registry,
        )
        cm_attach_kwargs["kernel"] = kernel.model_copy(update={
            "endpoints": endpoints, "endpoint_keys": endpoint_keys,
        })
    return _minted(RegroupAttachPlan(
        producer_plan=producer_plan,
        alias_hint=_aggregation_alias(agg),
        attach_phase=attach_phase,
        join_pairs=join_pairs,
        partition_display=[_regroup_grain_name(rr) for rr in ordered_pks],
        semi_join_metric=alias,
        broadcast_metric=alias if broadcast else None,
        broadcast_dimensions=broadcast,
        **(_broadcast_replacement(agg, [g for g, _ in safe_pairs], context=context) if broadcast else {}),
        associated_metric=associated_metric,
        associated_dimensions=associated_dimensions,
        association_restricted_filter_texts=restricted_texts,
        **(_unrelated_attach_fields(agg=agg, alias=alias, dataset=home.spelling, context=context)
           if product else {}),
        **cm_attach_kwargs,
    ), answers=[(agg, answer_slot, _degenerate_empty_value(agg, bundle=bundle) if at_reader
                 else _empty_value(agg, bundle=bundle))], producer_registry=producer_registry,
        typing=_typing(scope=context.scope, bundle=bundle, producer_registry=producer_registry))


def _unrelated_attach_fields(
    *, agg: AggregateKey, alias: str, dataset: str, context: _ProducerSynthesisContext,
) -> Dict[str, Any]:
    """The ``unrelated_dataset`` warning's fields: the public metrics reading ``agg``, else its alias; a product
    anchor is the population whichever group hosts the stage."""
    metrics = [
        dm.public_name for dm in context.prebound.declared_metrics
        if dm.public_name and agg in walk_value_keys(dm.bound.value_key)
    ]
    anchor = context.bundle.stage_anchor
    product = anchor is not None and len(anchor.datasets) > 1
    return {
        "unrelated_dataset": dataset,
        "unrelated_population": " × ".join(anchor.datasets) if product and anchor is not None
        else context.host_dataset.spelling,
        "unrelated_metrics": metrics or [alias],
    }


class _EndpointsSource(BaseModel):
    """The host state a windowed producer's population cells are planned from."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    host_dataset: InstanceOf[SlayerDataset]
    bundle: ResolvedSourceBundle
    scope: DatasetScope
    stage_schemas: Dict[str, StageSchema]
    population: Population | None
    population_filters: List[BoundFilter]
    mode_policy: ModePolicy
    ranking_candidates: Tuple[ValueKey, ...]


def _window_endpoints(
    *, host_keys: List[ValueKey], source: _EndpointsSource,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Optional[PlannedQuery]:
    """The population's cells at a windowed producer's grain, in host coordinates, host keys' order."""
    if source.population is None:
        return None
    prebound, _, _ = _regroup_producer_prebound(
        pks=list(host_keys), aggs=[],
        typing=_typing(
            scope=DatasetScope(population=source.host_dataset), bundle=source.bundle, producer_registry=producer_registry,
        ),
        inherited=source.population_filters,
        mode_policy=source.mode_policy, ranking_candidates=source.ranking_candidates,
    )
    plan = compile_synthesized(
        prebound=prebound, source_dataset=source.host_dataset.name, bundle=source.bundle,
        scope=source.scope, stage_schemas=source.stage_schemas,
        producer_registry=producer_registry, population=source.population,
    )
    return plan.model_copy(update={"stage_bundle": source.bundle})


def _windowed_attach_endpoints(
    *, context: _ProducerSynthesisContext, agg: AggregateKey, home: str, home_path: KeyPath, ordered_pks: List[ValueKey],
    hosts_of: Mapping[ValueKey, Sequence[ValueKey]], producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Tuple[Optional[PlannedQuery], List[ValueKey]]:
    """A windowed cross-dataset producer's cells and their keys in column order: the population's; in a transform's
    domain its own (``None``), over the spine its home's as the row supply judges them. A home key is read on its
    first host member: it joins back on all of them."""
    host_keys = [hosts_of[rr][0] for rr in ordered_pks]
    if not context.own_window_cells:
        return _window_endpoints(
            host_keys=host_keys, source=context.endpoints_source(), producer_registry=producer_registry,
        ), list(ordered_pks)
    shifts = _enclosing_shifts(agg, roots=[dm.bound.value_key for dm in context.prebound.declared_metrics])
    found = _witnessed_cells(
        row_supply_rule.CellsSpec(home=home, keys=tuple(host_keys), path=home_path,
                                  witnesses=(row_supply_rule.witness(agg, shifts=shifts),)),
        context=context, producer_registry=producer_registry,
    ) if spine_field(context.host_dataset, bundle=context.bundle) is not None else None
    if found is None:
        return None, []
    plan, keys = found
    rerooted = dict(zip(host_keys, ordered_pks))
    return plan, [rerooted[k] for k in keys]


def _windowed_outer_cells(
    root: AggregateKey, *, constituents: Sequence[ValueKey], host_keys: List[ValueKey],
    context: _ProducerSynthesisContext, producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Optional[Tuple[PlannedQuery, List[ValueKey]]]:
    """A windowed outer's own spine cells: its operand home's as the row supply judges them under ``root``'s window."""
    if spine_field(context.host_dataset, bundle=context.bundle) is None:
        return None
    typing = _supply_typing(context)
    paths = list(dict.fromkeys(p for c in constituents for p in row_supply_rule.home_paths(c, typing=typing)))
    shifts = _enclosing_shifts(root, roots=[dm.bound.value_key for dm in context.prebound.declared_metrics])
    specs: List[row_supply_rule.CellsSpec] = []
    for p in paths:
        home = walk_key_path(dataset=context.host_dataset, path=p, bundle=context.bundle)
        if home is None:
            return None
        specs.append(row_supply_rule.CellsSpec(home=context.bundle.factor_free(home).name, keys=tuple(host_keys),
                                               path=p, witnesses=(row_supply_rule.witness(root, shifts=shifts),)))
    if not specs:
        return None
    if len(specs) == 1:
        return _witnessed_cells(specs[0], context=context, producer_registry=producer_registry)
    return _witnessed_union(specs, context=context, producer_registry=producer_registry)


def _witnessed_union(
    specs: Sequence[row_supply_rule.CellsSpec], *, context: _ProducerSynthesisContext,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Tuple[PlannedQuery, List[ValueKey]]:
    """The union of ``specs``' cells on their shared keys, each planned as ``_witnessed_cells`` plans it."""
    keys = list(specs[0].keys)
    names = {k: f"cell_{i}" for i, k in enumerate(keys)}
    supply = row_supply_rule.planned_supply(
        [row_supply_rule.SupplyBranch(cells=s) for s in specs], name=names.__getitem__,
        plan_cells=functools.partial(_plan_operand_cells, name=names.__getitem__, context=context,
                                     inherited=context.masks.filters, producer_registry=producer_registry))
    host = context.host_dataset
    prebound, _, _ = _regroup_producer_prebound(
        pks=keys, aggs=[],
        typing=_typing(scope=DatasetScope(population=host), bundle=context.bundle, producer_registry=producer_registry),
        inherited=_frame_bounds(context.masks.filters, prebound=context.prebound), grain_name_by_key=names,
        mode_policy=context.prebound.mode_policy, ranking_candidates=(),
    )
    plan = compile_synthesized(
        prebound=prebound, source_dataset=host.name, bundle=context.bundle, scope=context.scope,
        stage_schemas=context.stage_schemas, producer_registry=producer_registry,
        population=NoInheritedPopulation(reason="its rows are its cells' union"), row_supply=supply,
    ).model_copy(update={"stage_bundle": context.bundle})
    return plan, _projected_keys(plan, names=names)


def _projected_keys(plan: PlannedQuery, *, names: Mapping[ValueKey, str]) -> List[ValueKey]:
    """The keys ``names`` names, in ``plan``'s projection order."""
    key_of = {n: k for k, n in names.items()}
    slots = {s.id: s for s in slots_in_phase(plan.slots, phase=Phase.ROW)}
    return [key_of[slots[sid].declared_name] for sid in plan.projection]


def _enclosing_shifts(target: ValueKey, *, roots: Sequence[ValueKey]) -> Tuple[TransformKey, ...]:
    """The ``time_shift``s enclosing ``target`` in the first of ``roots`` reading it, outermost first."""
    def walk(k: ValueKey, shifts: Tuple[TransformKey, ...]) -> Optional[Tuple[TransformKey, ...]]:
        if k == target:
            return shifts
        inner = (*shifts, k) if isinstance(k, TransformKey) and k.op == "time_shift" else shifts
        return next((found for c in k.children() if (found := walk(c, inner)) is not None), None)

    return next((found for r in roots if (found := walk(r, ())) is not None), ())


def _witnessed_cells(
    spec: row_supply_rule.CellsSpec, *, context: _ProducerSynthesisContext,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Optional[Tuple[PlannedQuery, List[ValueKey]]]:
    """``spec``'s cells under the plan's (moved) frame, as the row supply plans them, and its keys in column order."""
    names = {k: f"cell_{i}" for i, k in enumerate(spec.keys)}
    plan = _plan_operand_cells(spec, name=names.__getitem__, context=context, inherited=context.masks.filters,
                               producer_registry=producer_registry)
    if plan is None:
        return None
    return plan, _projected_keys(plan, names=names)


def _param_values(agg: AggregateKey) -> List[Tuple[str, ValueKey]]:
    """The reference-bearing parameters of ``agg`` (field, expression or attached
    value); literals and marker strings never lift."""
    return [(n, cast(ValueKey, v)) for n, v in agg.kwargs if isinstance(v, VALUE_KEY_TYPES)]


class _InputReading(NamedTuple):
    """One input of an aggregation over attached values: its top-level attached constituents, each opaque, and the
    row fields outside them."""

    constituents: Tuple[ValueKey, ...]
    fields: Tuple[ValueKey, ...]

    @property
    def row_part(self) -> Dict[ValueKey, ValueKey]:
        """The substitution leaving only the input's row-level part."""
        return {c: LiteralKey() for c in self.constituents}


def _read_input(value: ValueKey) -> _InputReading:
    return _InputReading(
        constituents=tuple(operand_constituents(value)),
        fields=tuple(k for k in source_row_leaves(value) if isinstance(k, (FieldKey, FieldSqlKey))),
    )


def _param_constituents(agg: AggregateKey) -> List[ValueKey]:
    """Each parameter's top-level attached constituents (aggregates and grained transforms), nested included."""
    out: List[ValueKey] = []
    for _n, v in _param_values(agg):
        out.extend(c for c in _read_input(v).constituents if c not in out)
    return out


def _picked_params(agg: AggregateKey) -> List[PickedParam]:
    return [PickedParam(name=n, key=v) for n, v in _param_values(agg)]


def _param_is_determined(
    *, value: ValueKey, grain: Grain, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    projected_dim_keys: Sequence[ValueKey] = (),
    projected_td_keys: Sequence[ValueKey] = (),
    active_bucket: Optional[ValueKey] = None,
) -> bool:
    """A parameter is legal iff the dataset grain determines each attached constituent, judged as it is alone, and
    its row-level part. An ungrained aggregate types at the query grain, which the operand grain always refines; a
    grained transform resolves to its result grain, every member of which must be determined."""
    reading = _read_input(value)
    members: List[ValueKey] = [substitute_value_keys(value, reading.row_part)]
    for c in reading.constituents:
        if isinstance(c, AggregateKey) and c.written_grain is None:
            continue
        if is_transform(c):
            members.extend(attached_parameter_grain(
                key=c, projected_dim_keys=list(projected_dim_keys),
                projected_td_keys=list(projected_td_keys), active_bucket=active_bucket,
            ) or ())
        else:
            members.append(c)
    return all(
        grain_determines(
            key=member, grain=grain, host_dataset=host_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
        )
        for member in members
    )


def _undetermined_condition_field(
    condition: ValueKey, *, grain: Grain, context: "_ProducerSynthesisContext",
) -> Optional[str]:
    """The first field of a FILTER condition ``grain`` does not determine (the whole condition judged by the
    parameter predicate), or ``None``."""
    def determined(value: ValueKey) -> bool:
        return _param_is_determined(value=value, grain=grain, host_dataset=context.host_dataset,
                                    datasets_by_name=context.datasets_by_name, bundle=context.bundle)
    if determined(condition):
        return None
    leaves = [k for k in outside_aggregates(condition) if isinstance(k, (FieldKey, FieldSqlKey))]
    return next((context.dim_display(k) for k in leaves if not determined(k)), key_display(condition))


def _grain_display(grain: Grain, *, display: Callable[[ValueKey], str] = key_display) -> str:
    """A readable grain listing for a parameter-typing error."""
    names = [display(g) for g in _regroup_partition_order(grain)]
    return ", ".join(names) if names else "the grand total"


def _home_determines_grain_member(
    *, key: ValueKey, target_path: KeyPath, root_dataset: SlayerDataset,
    host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    bundle: ResolvedSourceBundle,
) -> bool:
    """A grain member the home determines: every field it reads is attributable
    from it (as ``safe_pairs`` judges a dimension), aggregates by their grain."""
    return undetermined_witness(
        key=key, anchor_dataset=host_dataset, bundle=bundle,
        leaf_determined=lambda leaf: shared_relationship_key_reroot(
            key=leaf, target_path=target_path, host_dataset=host_dataset,
            datasets_by_name=datasets_by_name,
        ) is not None or grain_member_attributable(
            key=leaf, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle, host_dataset=host_dataset,
            host_name=host_dataset.name,
        ),
    ) is None


def _check_param_partition_keys(*, agg: AggregateKey, alias: str, context: "_ProducerSynthesisContext") -> None:
    """Outside association a parameter's own unattributable explicit key is refused by its producer's gate,
    ahead of the enclosing determination rule."""
    if context.prebound.mode_policy.associates:
        return
    host, bundle = context.host_dataset, context.bundle
    for value in _param_constituents(agg):
        if not isinstance(value, AggregateKey) or value not in context.homes.by_key:
            continue
        written = value.written_grain
        if written is None:
            continue
        target_path = context.home_of(value)
        home = walk_key_path(dataset=host, path=target_path, bundle=bundle)
        if home is None or crosses_product_hop(host=host, path=target_path, datasets_by_name=bundle.datasets_by_name):
            continue
        home = bundle.factor_free(home)
        check_partition_keys_attributable(
            alias=alias, root_name=home.name, explicit=True,
            unattributable=_unattributable_param_keys(
                partition_keys=written, target_path=target_path, home=home, context=context, source=value.source,
            ),
        )


def _unattributable_param_keys(
    *, partition_keys: Grain, target_path: KeyPath, home: SlayerDataset, context: "_ProducerSynthesisContext",
    source: ValueKey,
) -> List[Tuple[str, str]]:
    """``(display, reason)`` for each explicit partition key ``home`` cannot attribute."""
    host, bundle = context.host_dataset, context.bundle
    home_datasets = {**bundle.datasets_by_name, host.name: host, home.name: home}
    home_bundle = bundle.rerooted(home)
    unattributable = []
    for pk in _regroup_partition_order(partition_keys):
        if shared_relationship_key_reroot(
            key=pk, target_path=target_path, host_dataset=host, datasets_by_name=bundle.datasets_by_name,
        ) is not None:
            continue
        pk_home = home_reach(pk, home=home, host=host, datasets_by_name=home_datasets, path=target_path,
                             source=source)
        if pk_home is not None and grain_member_attributable(
            key=pk_home, target_path=(), root_dataset=home, datasets_by_name=home_datasets, bundle=home_bundle,
            host_dataset=home, host_name=home.name,
        ):
            continue
        unattributable.append((context.dim_display(pk), UNREACHABLE_NO_PATH if pk_home is None else key_broadcast_reason(
            key=pk_home, target_path=(), root_dataset=home, datasets_by_name=home_datasets, bundle=home_bundle,
            host_dataset=home, host_name=home.name,
        )))
    return unattributable


def _check_attached_params_determined(
    *, agg: AggregateKey, alias: str, target_path: KeyPath,
    root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    read: Callable[[ValueKey], Optional[ValueKey]],
    projected_dim_keys: List[ValueKey], projected_td_keys: List[ValueKey],
    active_bucket: Optional[ValueKey],
) -> None:
    """One home-determination rule, every mode: the home determines every grain
    member of each attached parameter typed at its result grain (Axiom 2.3 / 11.4);
    an ungrained aggregate types at the query grain and is determined by
    construction. A grained transform resolves to its
    result grain first, so this predicate needs no transform arm."""
    primary_key = root_dataset.row_identity_key
    grain_display = _grain_display(Grain.of(
        field_default_key(path=target_path, leaf=col, base=root_dataset)
        for col in primary_key
    )) if primary_key else f"{root_dataset.name} rows"

    def determined_at_home(member: ValueKey) -> bool:
        at_home = read(member)
        return at_home is not None and _home_determines_grain_member(
            key=at_home, target_path=(), root_dataset=root_dataset, host_dataset=root_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
        )

    for name, value in _param_values(agg):
        for constituent in _read_input(value).constituents:
            grain = attached_parameter_grain(
                key=constituent, projected_dim_keys=projected_dim_keys,
                projected_td_keys=projected_td_keys, active_bucket=active_bucket,
            )
            if grain is None:  # ungrained aggregate — determined by construction
                continue
            check_parameter_determined(
                alias=alias, param_name=name, grain_display=grain_display,
                determined=all(determined_at_home(member) for member in grain),
            )


def _check_inline_params_determined(
    *, dispositions: Sequence[RootDisposition], context: "_ProducerSynthesisContext",
) -> None:
    """The home-determination rule on the host-homed paths: an inline or local-producer root's home is the host."""
    host = context.bundle.factor_free(context.host_dataset)
    for d in dispositions:
        if d.routing not in ("inline", "local_producer") or not isinstance(d.root, AggregateKey):
            continue
        alias = (d.consumer_public_names[0] if d.consumer_public_names
                 else canonical_aggregate_alias(d.root, profile="stage_expression") or d.root.agg)
        _check_param_partition_keys(agg=d.root, alias=alias, context=context)
        _check_attached_params_determined(
            agg=d.root, alias=alias, target_path=(), root_dataset=host,
            datasets_by_name=context.datasets_by_name, bundle=context.bundle, read=lambda k: k,
            projected_dim_keys=context.projected_dim_keys, projected_td_keys=context.projected_td_keys,
            active_bucket=context.prebound.main_time_key,
        )


class _AssociationEntity(NamedTuple):
    """The entities an association producer deduplicates: the home (carrying the row identity or list position
    its keys read), each unattributable dimension rerooted into it, the keys telling its rows apart in its
    coordinates, and the parent numbered for them."""

    root_dataset: SlayerDataset
    assoc_pairs: List[Tuple[ValueKey, ValueKey]]
    keys: List[ValueKey]
    numbered: List[SlayerDataset]

    def host_grain(self, target_path: KeyPath) -> Grain:
        return Grain.of(_host_coordinates(k, target_path=target_path, root=self.root_dataset) for k in self.keys)

    def determines_param(
        self, *, value: ValueKey, target_path: KeyPath, host_dataset: SlayerDataset,
        datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    ) -> bool:
        # For a local home the initial grain seed reads the host dataset directly.
        return _param_is_determined(
            value=value, grain=self.host_grain(target_path),
            host_dataset=host_dataset if target_path else self.root_dataset,
            datasets_by_name={
                **datasets_by_name, **{d.name: d for d in self.numbered}, self.root_dataset.name: self.root_dataset,
            },
            bundle=bundle,
        )


def _host_coordinates(key: ValueKey, *, target_path: KeyPath, root: SlayerDataset) -> ValueKey:
    """Root-coordinates ``key`` read from the host: a list child's back hop is the hop that reached it."""
    path = tuple(cast(FieldKey | FieldSqlKey, key).path)
    if root.list_of is not None and path[:1] == (root.list_of[1],):
        return key.model_copy(update={"path": (*target_path[:-1], *path[1:])})
    return key.model_copy(update={"path": (*target_path, *path)})


def _identity_keys(root: SlayerDataset, *, bundle: ResolvedSourceBundle) -> List[ValueKey]:
    """What tells ``root``'s rows apart, in its coordinates: its primary key, else its per-query row number (a grain
    key can be NULL); a list child's, its parent row's (over the back hop) and the element's position (design D2/D3)."""
    if root.list_of is None:
        owner, path, position = root, (), []
    else:
        owner, path = bundle.datasets_by_name[root.list_of[0]], (root.list_of[1],)
        position = [FieldKey(leaf=LIST_POSITION)]
    # A standalone UNIQUE constraint can allow NULLs, which cannot identify individual rows.
    keys = [field_default_key(path=path, leaf=col, base=owner) for col in owner.primary_key]
    return [*(keys or [FieldKey(path=path, leaf=row_identity_field(owner))]), *position]


def _association_entity(
    *, root_dataset: SlayerDataset, target_path: KeyPath,
    unattributable: List[_UnattributableDim], host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
) -> _AssociationEntity:
    assoc_pairs = [
        (u.key, reroot_from_root(
            key=u.routed, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_dataset.name,
        ))
        for u in unattributable
    ]
    keys = _identity_keys(root_dataset, bundle=bundle)
    identified, numbered = identified_datasets(
        root=root_dataset, entity_keys=keys, datasets_by_name=bundle.datasets_by_name,
    )
    return _AssociationEntity(root_dataset=identified, assoc_pairs=assoc_pairs, keys=keys, numbered=numbered)


def _association_arm(
    *, agg: AggregateKey, agg_rooted: AggregateKey, alias: str,
    entity: _AssociationEntity, target_path: KeyPath, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    rooted: Callable[[ValueKey], ValueKey],
) -> Tuple[List[PickedParam], List[ValueKey]]:
    """The home-rooted association arm: mode-invariant
    input safety on the rerooted host-locus aggregate (compiled inline at its fanning
    grain, its level-1 dedup removing the fan-out); the kernel entity keys in ROOT
    coordinates and the parameters the entity grain picks, rerooted into the home."""
    root_dataset = entity.root_dataset
    _assert_cross_dataset_inputs_safe(
        agg=agg, agg_rooted=agg_rooted, root_dataset=root_dataset,
        root_name=root_dataset.name, target_path=target_path, bundle=bundle,
        datasets_by_name=datasets_by_name, host_name=host_dataset.name,
        host_dataset=host_dataset,
    )
    # Type each field-valued / default parameter against the ENTITY grain in HOST
    # coordinates (the aggregation reads it once per associated entity); an attached
    # one is judged by the shared home-determination rule. Lift every parameter,
    # rerooted into the home so the level-1 pick reads it there; the kernel dedups
    # by the entity key in ROOT coordinates.
    entity_grain = entity.host_grain(target_path)
    entity_keys_root = list(entity.keys)
    picked_params: List[PickedParam] = []
    for name, value in _param_values(agg):
        # Attached constituents are judged by the shared home-determination tail; only the row-level part is
        # typed here.
        check_parameter_determined(
            alias=alias, param_name=name,
            grain_display=_grain_display(entity_grain),
            determined=entity.determines_param(
                value=substitute_value_keys(value, _read_input(value).row_part), target_path=target_path,
                host_dataset=host_dataset, datasets_by_name=datasets_by_name, bundle=bundle,
            ),
        )
        picked_params.append(PickedParam(name=name, key=rooted(value)))
    return picked_params, entity_keys_root


def _crosses_product_hop(key: ValueKey, *, root: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """``key`` reads a reference across one of ``root``'s product hops."""
    return any(isinstance(r, (FieldKey, FieldSqlKey, StarKey)) and crosses_product_hop(
        host=root, path=r.path, datasets_by_name=datasets_by_name) for r in walk_value_keys(key))


def _association_inline_filters(
    *, base_filters: List[Tuple[BoundFilter, Optional[str]]],
    target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
) -> Tuple[List[BoundFilter], List[str], List[SemiJoinFilter]]:
    """Route each ROW conjunct for a home-rooted association producer: every one is joined (the per-entity dedup makes
    the fanning join harmless), so a conjunct sharing a hop with an association dimension binds to the same related
    row."""
    return _joined_row_filters(
        base_filters=base_filters, target_path=target_path, root_dataset=root_dataset,
        datasets_by_name=datasets_by_name, host_dataset=host_dataset, bundle=bundle, reads_plan_rows=lambda _cj: True,
    )


def _key_rows(keys: Sequence[ValueKey]) -> FrozenSet[KeyPath]:
    """Every relationship path ``keys`` are read through, each prefix included."""
    return frozenset(r.path[:i] for k in keys for r in walk_value_keys(k)
                     if isinstance(r, (FieldKey, FieldSqlKey, StarKey)) for i in range(1, len(r.path) + 1))


def _reads_rows(
    key: ValueKey, *, rows: AbstractSet[KeyPath], root: SlayerDataset, datasets: Dict[str, SlayerDataset],
) -> bool:
    """``key`` reads one of ``rows`` from ``root``, or a value one of them determines."""
    return any(isinstance(r, (FieldKey, FieldSqlKey, StarKey)) and _on_rows(r.path, rows=rows, root=root,
                                                                            datasets=datasets)
               for r in walk_value_keys(key))


def _on_rows(
    path: KeyPath, *, rows: AbstractSet[KeyPath], root: SlayerDataset,
    datasets: Dict[str, SlayerDataset],
) -> bool:
    """``path`` reaches one of ``rows``, then crosses provably many-to-one hops only."""
    reached = next((n for n in range(len(path), 0, -1) if path[:n] in rows), None)
    if reached is None:
        return False
    if reached == len(path):
        return True
    chain = follow(root=root, path=path[:reached], datasets_by_name=datasets)
    row = datasets.get(chain[-1].to) if chain else None
    return row is not None and safe_reachable(root=row, path=path[reached:], datasets_by_name=datasets)


def _joined_row_filters(
    *, base_filters: List[Tuple[BoundFilter, Optional[str]]],
    target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle, reads_plan_rows: Callable[[ValueKey], bool],
) -> Tuple[List[BoundFilter], List[str], List[SemiJoinFilter]]:
    """Route each ROW conjunct: attributable → inline re-rooted; one crossing a product hop → an existence test, as
    every producer's (Axiom 3.1); one reading rows the plan joins (``reads_plan_rows``) → inline on those rows, its text kept for the
    informational entry; else an existence test."""
    inherited: List[BoundFilter] = []
    restricted_texts: List[str] = []
    pushes: List[_Push] = []
    for cj, text in _producer_row_conjuncts(
        base_filters=base_filters, target_path=target_path, root_dataset=root_dataset,
        datasets_by_name=datasets_by_name, host_dataset=host_dataset, bundle=bundle,
    ):
        inh, pushed = _conjunct_disposition(
            cj=cj, text=text, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_dataset.name,
            host_dataset=host_dataset, bundle=bundle,
        )
        if inh is not None:
            inherited.append(inh)
            continue
        assert pushed is not None
        if not reads_plan_rows(cj) or _crosses_product_hop(cj, root=root_dataset, datasets_by_name=datasets_by_name):
            pushes.append(pushed)
            continue
        inherited.append(bound_filter_from_key(reroot_from_root(
            key=cj, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_dataset.name,
        )))
        if pushed[1] is not None:
            restricted_texts.append(pushed[1])
    return inherited, restricted_texts, _semi_join_groups_from_pushes(pushes)


def _substitute_prebound(
    prebound: PreboundQuery, mapping: Mapping[ValueKey, ValueKey],
    *, law: Callable[[ConsumerPosition], Callable[..., ValueKey]] = lambda _p: substitute_value_keys,
    filter_positions: Optional[Sequence[ConsumerPosition]] = None,
) -> PreboundQuery:
    """Substitute value keys across a prebound's metrics / filters / orders and its active bucket; ``law``
    picks the traversal per consumer position (deep by default)."""
    dimension: ConsumerPosition = "dimension"
    metric: ConsumerPosition = "metric"
    positions: List[ConsumerPosition] = (
        list(filter_positions) if filter_positions is not None
        else ["field_filter" for _ in prebound.bound_filters]
    )
    main = prebound.main_time_key
    return prebound.model_copy(update={
        "main_time_key": None if main is None else law(dimension)(key=main, mapping=mapping),
        "declared_metrics": [
            dm.model_copy(update={"bound": BoundExpr(
                value_key=law(dimension if dm.is_dimension else metric)(
                    key=dm.bound.value_key, mapping=mapping,
                ),
            )})
            for dm in prebound.declared_metrics
        ],
        "bound_filters": [
            substitute_in_bound_filter(bf, mapping, substitute=law(p))
            for bf, p in zip(prebound.bound_filters, positions, strict=True)
        ],
        "order_specs": [
            sp.model_copy(update={"bound": BoundExpr(
                value_key=law("order")(key=sp.bound.value_key, mapping=mapping),
            )})
            for sp in prebound.order_specs
        ],
    })


def _filter_position(ct: ConjunctTyping) -> ConsumerPosition:
    """A filter's substitution position: a field over attached constituents reads them as a dimension does."""
    if ct.typing == MaskTyping.METRIC:
        return "metric_filter"
    return "dimension" if ct.constituents else "field_filter"


def _answer_phase(position: ConsumerPosition) -> Literal["row", "combined"]:
    """The phase whose answers a consumer position reads (Axiom 14): a field position the row phase's, a measure
    position the combined phase's."""
    return "row" if position in ("dimension", "field_filter") else "combined"


def _substitute_reaggregations(
    prebound: PreboundQuery, mapping: "_PhasedAnswers",
    *, filter_typings: Sequence[ConjunctTyping], rebuilt: Dict[ValueKey, ValueKey],
) -> PreboundQuery:
    """Substitute re-aggregation roots where discovery finds them — its per-position walk, each position reading its
    phase's answer; ``rebuilt`` records each aggregate rebuilt."""
    classes = position_classes(prebound.declared_metrics, grain=prebound.grain_keys)

    def law(p: ConsumerPosition) -> Callable[..., ValueKey]:
        answers = mapping.at(_answer_phase(p))
        return lambda *, key, **_: substitute_consumer_keys(key, answers, opaque=classes.opaque(p), rebuilt=rebuilt,
                                                            coordinates=mapping.at("row"))

    return _substitute_prebound(
        prebound, mapping.row, law=law, filter_positions=[_filter_position(ct) for ct in filter_typings],
    )


class _PhasedAnswers(BaseModel):
    """Each re-aggregation's attached value at the phase reading it: a field position's (row) and a measure
    position's (combined) differ when field masks over attached values restrict the latter's rows."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    row: Dict[ValueKey, ValueKey] = Field(default_factory=dict)
    combined: Dict[ValueKey, ValueKey] = Field(default_factory=dict)

    def at(self, phase: str) -> Dict[ValueKey, ValueKey]:
        """The answers ``phase`` reads, the other phase's where it has none."""
        return {**self.combined, **self.row} if phase == "row" else {**self.row, **self.combined}

    def restricted(self, keys: AbstractSet[ValueKey]) -> "_PhasedAnswers":
        return _PhasedAnswers(row={k: v for k, v in self.row.items() if k in keys},
                              combined={k: v for k, v in self.combined.items() if k in keys})

    @property
    def originals(self) -> Dict[ValueKey, ValueKey]:
        return {ph: orig for orig, ph in [*self.row.items(), *self.combined.items()]}


def _constituent_alias(c: ValueKey) -> str:
    """A clean stage alias for a re-aggregation constituent: an aggregate's
    canonical alias (else its ``.agg``), a transform's ``.op`` (a transform has no
    canonical aggregate alias of its own)."""
    if isinstance(c, TransformKey):
        return c.op
    if isinstance(c, WindowKey):
        return c.function
    if isinstance(c, AggregateKey):
        return canonical_aggregate_alias(c, profile="stage_expression") or c.agg
    return "reagg"


def _aggregation_alias(agg: AggregateKey) -> str:
    """An aggregation's stage alias: its canonical one, a re-aggregation's from its first constituent."""
    canonical = canonical_aggregate_alias(agg, profile="stage_expression")
    if canonical is not None:
        return canonical
    constituents = operand_constituents(agg.source)
    return f"{agg.agg}_{_constituent_alias(constituents[0]) if constituents else 'reagg'}"


def _reduced_home(root: AggregateKey, *, context: _ProducerSynthesisContext) -> Optional[KeyPath]:
    """Where a re-aggregation whose operand reaches only some of the dimensions is computed: its operand's home, for
    several homes the stage anchor's dataset joining them all; ``None`` when it reaches every dimension, carries one
    it does not reach in a written grain, slides a window (its frame is the stage's), or no one dataset joins its
    homes."""
    typing = _supply_typing(context)
    constituents = operand_constituents(root.source)
    if root.partition_keys is not None or window_kwarg_of(root) is not None:
        return None
    unreached = row_supply_rule.unreached_keys(
        constituents, keys=[*context.projected_dim_keys, *context.projected_td_keys], typing=typing)
    # Its defaulted grains are the dimensions its home reaches.
    at_home = without_defaulted_keys(root, dropped=unreached)
    if not unreached or written_grained_aggregates([at_home]) or any(k in unreached for k in walk_value_keys(at_home)):
        return None
    # Every input's constituents are read at the home, not the source's alone.
    paths = list(dict.fromkeys(p for c in attached_inputs(root) for p in row_supply_rule.home_paths(c, typing=typing)))
    if len(paths) == 1:
        return paths[0]
    host, bundle = context.host_dataset, context.bundle
    datasets = {**context.datasets_by_name, host.name: host}
    homes = [walk_key_path(dataset=host, path=p, bundle=bundle) for p in paths]
    for name in bundle.stage_anchor.datasets if bundle.stage_anchor is not None else ():
        group = datasets.get(name)
        if group is not None and all(h is not None and not anchor_route(
                reader=bundle.factor_free(h), anchor=bundle.factor_free(group), datasets_by_name=datasets,
        ).unrelated for h in homes):
            return () if name == host.name else (anchor_token(name),)
    return None


def _is_degenerate(
    *, union_grain: Grain, outer_grain: Sequence[ValueKey], broadcast_dims: Sequence[Tuple[str, str]] = (),
) -> bool:
    """The operand's grain is the outer grain: the identity, warned."""
    return not broadcast_dims and Grain.of(union_grain) == Grain.of(outer_grain)


def _degenerate_at_home(root: AggregateKey, *, context: _ProducerSynthesisContext) -> bool:
    """A re-aggregation planned whole at its home is degenerate there: its operand's grain is the dimensions that
    home reaches, the others associated (a broadcast one never is)."""
    proj = [*context.projected_dim_keys, *context.projected_td_keys]
    constituents = operand_constituents(root.source)
    unreached = row_supply_rule.unreached_keys(constituents, keys=proj, typing=_supply_typing(context))
    if unreached and not context.prebound.mode_policy.associates:
        return False
    reached = [k for k in proj if k not in unreached]
    at_home = cast(AggregateKey, without_defaulted_keys(root, dropped=unreached))
    union_grain = Grain.EMPTY
    for c in operand_constituents(at_home.source):
        union_grain = union_grain | constituent_grain(
            c=c, projected_dim_keys=[k for k in reached if k in context.projected_dim_keys],
            projected_td_keys=[k for k in reached if k in context.projected_td_keys],
            active_bucket=context.prebound.main_time_key)
    return _is_degenerate(union_grain=union_grain, outer_grain=reached)


def _synthesize_reaggregation_producer(  # NOSONAR(S3776) — one cohesive second-order synthesis (constituents → union grain → attributability/mode → carrier producer → outer producer → attach); the arms share the re-rooting state.
    *,
    root: AggregateKey,
    attach_phase: Literal["row", "combined"],
    public_alias: Optional[str],
    context: _ProducerSynthesisContext,
    declared_type: Optional[DataType],
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
    population: "Population",
    population_semi_join_metrics: Optional[List[str]] = None,
    mapping: Mapping[ValueKey, ValueKey] = MappingProxyType({}),
) -> RegroupAttachPlan:
    """Compile a re-aggregation as producer-over-producer: a carrier
    at the operand's union grain (the inner producers) and an outer aggregate
    grouping it by the attributable outer grain, reusing the association kernel; an outer grain key embedding another
    re-aggregation joins on its attached value (``mapping``)."""
    # The plan reading it, before the dimensions its operand does not reach are dropped.
    reader = context
    home_path = _reduced_home(root, context=context)
    if home_path is not None:
        # The same re-aggregation at its home over the dimensions it reaches, the others resolved per mode there.
        return _synthesize_cross_dataset_producer(
            agg=root, attach_phase=attach_phase, public_alias=public_alias, context=context,
            declared_type=declared_type, producer_registry=producer_registry, mapping=mapping, home_path=home_path,
            at_reader=_degenerate_at_home(root, context=context))
    anchor = context.bundle.stage_anchor
    check_reaggregation_in_one_group(
        alias=public_alias or _aggregation_alias(root), population=" × ".join(anchor.datasets if anchor else ()),
        planned=anchor is None or len(anchor.datasets) < 2)
    if root.partition_keys is None:
        # The dimensions no home of its operand reaches are broadcast across (semantics Axiom 12.3).
        unreached = row_supply_rule.unreached_keys(
            operand_constituents(root.source), keys=[*context.projected_dim_keys, *context.projected_td_keys],
            typing=_supply_typing(context))
        if unreached:
            context = context.model_copy(update={
                "projected_dim_keys": [k for k in context.projected_dim_keys if k not in unreached],
                "projected_td_keys": [k for k in context.projected_td_keys if k not in unreached],
            })
    inherited = context.masks.filters
    prebound, bundle = context.prebound, context.bundle
    host_dataset, datasets_by_name = context.host_dataset, context.datasets_by_name
    scope, stage_schemas = context.scope, context.stage_schemas
    proj = [*context.projected_dim_keys, *context.projected_td_keys]

    # Constituents (aggregates and grained transforms) and their grains; a
    # constituent with no declared partition is typed at the query's dimensions,
    # a transform at the union of its inner aggregates' grains (Axiom 2.3). The
    # union grain is the carrier grain.
    constituents = operand_constituents(root.source)
    # Only the source's constituents supply cells; a ranking key, parameter or outer key attaches to them (Axiom 6).
    source_constituents = tuple(constituents)
    union_grain = Grain.EMPTY
    for c in constituents:
        union_grain = union_grain | constituent_grain(
            c=c, projected_dim_keys=context.projected_dim_keys,
            projected_td_keys=context.projected_td_keys,
            active_bucket=prebound.main_time_key,
        )

    # A clean, stable name for the re-aggregation (the nested source has no
    # canonical alias of its own; a transform constituent has no ``.agg``).
    alias = public_alias or _aggregation_alias(root)

    # FILTER restricts the operand's cells: its whole condition is typed against the operand grain, as a parameter is.
    condition = root.filter
    cond_fields: List[ValueKey] = []
    if condition is not None:
        check_reaggregation_filter_determined(
            alias=alias, grain_display=_grain_display(union_grain, display=context.dim_display),
            field=_undetermined_condition_field(condition, grain=union_grain, context=context),
        )
        cond_fields = [k for k in outside_aggregates(condition) if isinstance(k, (FieldKey, FieldSqlKey))]
    # Requested outer grain: explicit partition_by= else the query dimensions. A windowed outer keeps the active
    # bucket (in the operand grain by the time-axis rule).
    requested = list(root.partition_keys if root.partition_keys is not None else proj)
    window_raw = window_kwarg_of(root)
    bucket = prebound.main_time_key if window_raw is not None else None
    if window_raw is not None:
        check_windowed_time_dimension(resolved=bucket is not None)
    if bucket is not None and bucket not in requested:
        requested.append(bucket)
    # A frame bound selects a windowed outer's output buckets: its cells keep every visible bucket's interval.
    supply_filters = inherited
    if bucket is not None:
        assert isinstance(window_raw, str)
        frame = windowed_frame(
            filters=inherited, axis=bucket, window_parts=parse_window_duration(window_raw),
            date_axis=SlotTyping(scope=scope, bundle=bundle).value_type(bucket.source) is DataType.DATE,
        )
        supply_filters = frame.filters

    # A first / last ranks the operand's cells by a field of the operand dataset (semantics Axiom 2.4; legality is
    # the bind pass's): a grain member, a field the grain pins, or an attached value riding the carrier.
    ranking_key = explicit_ranking_key(root)
    key_fields: List[ValueKey] = []
    if ranking_key is not None and ranking_key not in union_grain:
        key_reading = _read_input(ranking_key)
        constituents.extend(c for c in key_reading.constituents if c not in constituents)
        key_fields = list(key_reading.fields)

    # Type each outer parameter against the operand grain; each attached constituent of a legal parameter rides
    # the carrier, each row field outside them is picked once per cell.
    reagg_params = _param_values(root)
    field_params: List[ValueKey] = []
    for _name, _value in reagg_params:
        check_parameter_determined(
            alias=alias, param_name=_name,
            grain_display=_grain_display(union_grain, display=context.dim_display),
            determined=_param_is_determined(
                value=_value, grain=union_grain, host_dataset=host_dataset,
                datasets_by_name=datasets_by_name, bundle=bundle,
                projected_dim_keys=context.projected_dim_keys,
                projected_td_keys=context.projected_td_keys,
                active_bucket=prebound.main_time_key,
            ),
        )
        param_reading = _read_input(_value)
        field_params.extend(param_reading.fields)
        constituents.extend(c for c in param_reading.constituents if c not in constituents)

    # Attributable iff the operand grain determines it (Axiom 7); the rest resolve
    # per the mode policy, exactly as for dataset-rooted aggregates.
    policy = prebound.mode_policy
    attributable: List[ValueKey] = []
    witness_of: Dict[ValueKey, ValueKey] = {}
    for g in requested:
        witness = grain_witness(
            key=g, grain=union_grain, host_dataset=host_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
        )
        if witness is None:
            attributable.append(g)
        else:
            witness_of[g] = witness
    unattributable = list(witness_of)

    non_cell_keys = grain_non_cell_keys(
        grain=union_grain, host_dataset=host_dataset, datasets_by_name=datasets_by_name,
    ) if unattributable else []
    # An explicit outer key is judged here only — never against the query root.
    if root.written_grain is not None:
        check_reaggregation_outer_keys_determined(
            alias=alias, policy=policy,
            undetermined_keys=[context.dim_display(g) for g in unattributable],
            grain_display=_grain_display(union_grain, display=context.dim_display), non_cell_keys=non_cell_keys,
        )
    associate_dims: List[ValueKey] = []
    broadcast_dims: List[Tuple[str, str]] = []
    if unattributable:
        check_reaggregation_dims_attributable(
            alias=alias, policy=policy,
            unattributable_names=[context.dim_display(g) for g in unattributable], non_cell_keys=non_cell_keys,
        )
        if policy.associates:
            associate_dims = unattributable
        else:
            broadcast_dims = [
                (context.dim_display(g), determination_broadcast_reason(
                    witness=witness_of[g], host_dataset=host_dataset,
                    datasets_by_name=datasets_by_name, bundle=bundle,
                ))
                for g in unattributable
            ]

    outer_grain = [*attributable, *associate_dims]
    degenerate = _is_degenerate(union_grain=union_grain, outer_grain=outer_grain, broadcast_dims=broadcast_dims)

    # The operand (Axiom 2.4): one row per cell of its constituents' row supply at the union grain, carrying the
    # outer grain and every cell-determined parameter as its own columns.
    # An outer grain key carrying an attached value reads it as a constituent column; row-level ones are grain columns.
    outer_readings = {g: _read_input(g) for g in outer_grain}
    row_outer = [g for g in outer_grain if not outer_readings[g].constituents]
    # An attached outer key already in the operand grain is a carrier grain column, never also a constituent.
    attached_outer = [g for g in outer_grain if outer_readings[g].constituents and g not in union_grain]
    # Its row fields beside the attached value (`sum(...) + customers.multiplier`) are grain columns too.
    mixed_fields = [k for g in attached_outer for k in outer_readings[g].fields]
    outer_constituents = [c for g in attached_outer for c in outer_readings[g].constituents]
    constituents.extend(dict.fromkeys(c for c in outer_constituents if c not in constituents))
    # Its value is read at its own grain, joined per operand cell on that grain's members (Axioms 2.3, 7).
    own_members = [m for c in outer_constituents for m in constituent_grain(
        c=c, projected_dim_keys=context.projected_dim_keys, projected_td_keys=context.projected_td_keys,
        active_bucket=prebound.main_time_key) if m not in union_grain]
    carrier_grain = union_grain | Grain.of([
        *row_outer, *field_params, *mixed_fields, *own_members, *key_fields, *cond_fields])
    # A degenerate one is homed on the cell (Axiom 2.4): its rows are those of the plan reading it.
    evaluation, supplied = _reader_rows(reader, attach_phase=attach_phase, producer_registry=producer_registry)
    at_reader = degenerate and window_raw is None and not evaluation.operand
    reader_rows = supplied if at_reader and union_grain else None
    # Its outer producer reads the reader's own rows, else the host's cells; a keyless one the unit, its carrier's row.
    # A spine bucket finer than the outer grain is filled: its cells are every in-frame bucket; a ``fill(k, V)``
    # member, every value of ``V`` (Axiom 15).
    filled_spine = row_supply_rule.filled_spine_buckets(
        union_grain, outer=Grain.of(outer_grain), typing=_supply_typing(context))
    fills = list(dict.fromkeys(f for c in source_constituents for f in _constituent_fills(c)
                               if f.member in union_grain and f.member not in outer_grain))
    if at_reader:
        drives = reader_rows is not None or not union_grain
    else:
        drives = bool(union_grain) and (bool(filled_spine) or bool(fills) or not _cells_are_the_carrier(
            carrier_grain=carrier_grain, union_grain=union_grain, outer_grain=outer_grain, constituents=constituents,
            context=context))
    carrier_rows_grain = carrier_grain if drives else union_grain
    # A degenerate one never reads its operand's cells in place of its reader's rows.
    carrier_rows: Optional[_RowsOn] = None
    if drives and union_grain:
        carrier_rows = reader_rows if at_reader else _operand_rows(
            carrier_grain=carrier_grain, union_grain=union_grain, constituents=source_constituents,
            context=context, inherited=supply_filters, producer_registry=producer_registry, filled=filled_spine,
            fills=fills,
        )
    # The public metric names this re-aggregation reports under (D6): a standalone
    # root its own alias; a mixed constituent the row-attach roots consuming it.
    if population_semi_join_metrics is not None:
        semi_join_names = list(population_semi_join_metrics)
    elif public_alias:
        semi_join_names = [public_alias]
    else:
        semi_join_names = []
    # The carrier: one producer at the union grain carrying every constituent
    # (coarser constituents broadcast within it).
    carrier_attach = _build_carrier_attach(
        union_grain=carrier_rows_grain, constituents=constituents,
        in_place=_carrier_domain_of(source_constituents, rows_grain=carrier_rows_grain, context=context),
        host_dataset=host_dataset,
        bundle=bundle, scope=scope, stage_schemas=stage_schemas,
        inherited=supply_filters,
        producer_source_dataset=host_dataset.name, producer_registry=producer_registry,
        active_bucket=prebound.main_time_key,
        population=population,
        population_semi_join_metrics=semi_join_names,
        mode_policy=policy, ranking_candidates=prebound.ranking_candidates,
        drives=drives, rows_on=carrier_rows,
    )
    carried = {sub.original_key: sub.placeholder for sub in carrier_attach.substitutions}
    constituent_placeholders: Dict[ValueKey, ValueKey] = {c: carried[c] for c in constituents}
    grain_placeholders: Dict[ValueKey, ValueKey] = {
        pk: carried[pk] for pk in carrier_grain if drives and pk in carried
    }

    # The outer producer: OUTER_AGG over the constituent composite (attached values),
    # grouped by the outer grain over the operand's cells (its grain keys read as
    # the carrier's columns); level 2 aggregates over the cells. Substitute the
    # WHOLE root (source AND params) so an aggregate-valued parameter references
    # its carrier's attached value like the source constituents do.
    substitutions = {**constituent_placeholders, **grain_placeholders}
    original_by_pk: Dict[ValueKey, ValueKey] = {}
    for g in outer_grain:
        original_by_pk[substitute_value_keys(g, substitutions)] = g
    # The settled outer grain rides as the explicit grain, so the outer compile
    # never re-judges it from the host (Axiom 9); a window is its kernel's reducer, never the grouping's.
    unwindowed = root.model_copy(update={"kwargs": tuple((k, v) for k, v in root.kwargs if k != "window")})
    outer_agg = substitute_value_keys(unwindowed, substitutions).model_copy(
        update={"partition_keys": Grain.of(original_by_pk), "grain_defaulted": False},
    )
    # Each legal parameter is picked once per cell, from its carrier column; level 2 reads it as ``_base._p<i>``.
    reagg_picked_params = [
        PickedParam(name=_name, key=substitute_value_keys(_value, substitutions))
        for _name, _value in reagg_params
    ]
    outer_prebound, ordered_outer, outer_canonical = _regroup_producer_prebound(
        pks=_regroup_partition_order(Grain.of(original_by_pk)), aggs=[outer_agg],
        typing=_typing(scope=DatasetScope(population=host_dataset), bundle=bundle, producer_registry=producer_registry),
        # Over the population's rows, row filters define the cells the outer aggregate consumes; over the operand's
        # own cells, they restricted each constituent's supply already, and only the frame bounds stay.
        inherited=_frame_bounds(inherited, prebound=prebound, spine=spine_field(host_dataset, bundle=bundle))
        if drives else inherited,
        # A clean producer field name (the placeholder-sourced key would leak the
        # reserved __regroup__ prefix into the emitted alias).
        public_alias_by_agg={outer_agg: alias},
        explicit_types={outer_agg: declared_type} if declared_type is not None else None,
        # An operand column is no field of the host: a reserved name, never one a field could share.
        grain_name_by_key=_reserved_cell_names(original_by_pk, placeholders=set(grain_placeholders.values()),
                                               host=host_dataset),
        mode_policy=policy, ranking_candidates=prebound.ranking_candidates,
    )
    outer_plan = compile_synthesized(
        prebound=outer_prebound,
        source_dataset=host_dataset.name,
        bundle=bundle, scope=scope, stage_schemas=stage_schemas,
        producer_registry=producer_registry,
        population=NoInheritedPopulation(reason="a re-aggregation reads its operand's cells") if drives
        else population,
        # A ranked pick is the association kernel's own answer, never a producer of its own.
        kernel_answer=outer_agg if ranking_key is not None or (window_raw is not None and is_ranked(outer_agg))
        else None,
    )
    # The outer plan attaches its carrier itself; an expression grain key it desugared to an internal attach
    # reaches the entity keys rendered inside its body too.
    carrier_ids = {k.attach for k in carried.values() if isinstance(k, AttachedKey)}
    internal_map: Dict[ValueKey, ValueKey] = {
        sub.original_key: sub.placeholder
        for a in outer_plan.regroup_attach_plans
        if not any(isinstance(sub.placeholder, AttachedKey) and sub.placeholder.attach in carrier_ids
                   for sub in a.substitutions)
        for sub in a.substitutions
    }
    entity_keys = [
        substitute_value_keys(grain_placeholders.get(k, k), internal_map)
        for k in _regroup_partition_order(union_grain)
    ]

    answer_slot = _recorded_answer_slot(outer_plan, outer_canonical[outer_agg])
    grain_ids = list(outer_plan.projection)[: len(ordered_outer)]
    join_pairs: List[Tuple[ValueKey, SlotId]] = []
    for i, g in enumerate(ordered_outer):
        slot_id = next(
            (s.id for s in slots_in_phase(outer_plan.slots, phase=Phase.ROW) if s.key == g), None,
        )
        # Join back on the ORIGINAL dimension key (the query slot's identity).
        join_pairs.append((
            substitute_value_keys(original_by_pk.get(g, g), mapping),
            slot_id if slot_id is not None else grain_ids[i],
        ))
    _assert_attach_covers_producer_grain(
        joined_slot_ids={sid for _, sid in join_pairs},
        producer_grain_slot_ids=_producer_grain_slot_ids(outer_plan),
    )
    # Query-dimension order first, so a defaulted grain reads as the query wrote it.
    degenerate_display = [
        context.dim_display(g)
        for g in [*(g for g in proj if g in union_grain),
                  *(g for g in _regroup_partition_order(union_grain) if g not in proj)]
    ] if degenerate else []
    cell_ranking_key = None if ranking_key is None else substitute_value_keys(
        substitute_value_keys(ranking_key, substitutions), internal_map,
    )
    kernel: ProducerKernel = AssociationProducerKernel(
        entity_keys=entity_keys, null_safe=True, picked_params=reagg_picked_params, ranking_key=cell_ranking_key,
    ) if window_raw is None else _windowed_outer_kernel(
        root=root, constituents=source_constituents, window_raw=window_raw, bucket=bucket, substitutions=substitutions,
        outer_plan=outer_plan, host_keys=[original_by_pk.get(g, g) for g in ordered_outer],
        ordered_outer=ordered_outer, entity_keys=entity_keys, picked_params=reagg_picked_params,
        ranking_key=cell_ranking_key, ranked=is_ranked(outer_agg), drives=drives, context=context,
        producer_registry=producer_registry,
    )
    return _minted(RegroupAttachPlan(
        producer_plan=outer_plan,
        alias_hint=alias,
        attach_phase=attach_phase,
        kernel=kernel,
        join_pairs=join_pairs,
        partition_display=[
            _regroup_grain_name(original_by_pk.get(g, g)) for g in ordered_outer
        ],
        broadcast_metric=alias if broadcast_dims else None,
        broadcast_dimensions=broadcast_dims,
        **(_broadcast_replacement(root, attributable, context=context) if broadcast_dims else {}),
        associated_metric=alias if associate_dims else None,
        associated_dimensions=[context.dim_display(g) for g in associate_dims],
        associated_non_cell_keys=non_cell_keys if associate_dims else [],
        degenerate_metric=alias if degenerate else None,
        degenerate_operand_grain=degenerate_display,
        degenerate_outer_grain=(
            [context.dim_display(g) for g in outer_grain] if degenerate else []
        ),
        population_semi_join_metrics=(
            semi_join_names if outer_plan.semi_join_filters else []
        ),
    ), answers=[(root, answer_slot, _empty_value(root, bundle=bundle))], producer_registry=producer_registry,
        typing=_typing(scope=scope, bundle=bundle, producer_registry=producer_registry))


def _windowed_outer_kernel(
    *,  # NOSONAR(S107) — the settled outer producer's parts, each distinct; a one-use context type would only relocate them
    root: AggregateKey, constituents: Sequence[ValueKey],
    window_raw: Any, bucket: Optional[TimeTruncKey], substitutions: Mapping[ValueKey, ValueKey],
    outer_plan: PlannedQuery, host_keys: List[ValueKey], ordered_outer: List[ValueKey], entity_keys: List[ValueKey],
    picked_params: List[PickedParam], ranking_key: Optional[ValueKey], ranked: bool, drives: bool,
    context: _ProducerSynthesisContext, producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> TrailingWindowProducerKernel:
    """A windowed outer aggregation's kernel: the trailing-window reducer over the operand's cells, each deduplicated
    as the unwindowed outer does, a cell's window time its bucket start, evaluated at the population's cells (in a
    transform's domain, its own)."""
    assert isinstance(window_raw, str) and bucket is not None, "a windowed outer resolves the active bucket"
    cell_time = substitute_value_keys(bucket, substitutions)
    bucket_sid = next(s.id for s in slots_in_phase(outer_plan.slots, phase=Phase.ROW) if s.key == cell_time)
    # Over the operand's own cells the row filters restricted each constituent's supply already.
    src_ids = [] if drives else _plan_src_row_filters(producer_plan=outer_plan)
    # The endpoints' columns put the host's time buckets last; each outer key (an operand column) follows its host key.
    pairs = sorted(zip(host_keys, ordered_outer), key=lambda p: isinstance(p[0], TimeTruncKey))
    endpoints: Optional[PlannedQuery] = None
    endpoint_keys: List[ValueKey] = []
    if not context.own_window_cells:
        endpoints = _window_endpoints(
            host_keys=[h for h, _ in pairs], source=context.endpoints_source(), producer_registry=producer_registry,
        )
        endpoint_keys = [o for _, o in pairs] if endpoints is not None else []
    elif (found := _windowed_outer_cells(root, constituents=constituents, host_keys=[h for h, _ in pairs],
                                         context=context, producer_registry=producer_registry)) is not None:
        outer_of = dict(pairs)
        endpoints, endpoint_keys = found[0], [outer_of[k] for k in found[1]]
    return TrailingWindowProducerKernel(
        window_raw=window_raw, window_parts=parse_window_duration(window_raw), window_granularity=bucket.granularity,
        bucket_slot_id=bucket_sid, src_where_filter_ids=src_ids,
        # Over an aggregate a pick ranks by its explicit key, else the active bucket.
        ranking_time_key=(ranking_key or cell_time) if ranked else None,
        picked_params=picked_params,
        endpoints=endpoints, endpoint_keys=endpoint_keys,
        association=EntityDedup(entity_keys=entity_keys),
        cell_time=CellWindowTime(time=cell_time, bucket=bucket),
    )


def _build_carrier_attach(
    *,  # NOSONAR(S107) — carrier plumbing: each parameter is a distinct compile input threaded from _plan_regroups; a one-use context type would only relocate them
    union_grain: Grain,
    constituents: List[ValueKey],
    host_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle,
    scope: DatasetScope,
    stage_schemas: Dict[str, StageSchema],
    inherited: List[BoundFilter],
    producer_source_dataset: Optional[str],
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
    active_bucket: Optional[TimeTruncKey],
    population: "Population",
    mode_policy: ModePolicy,
    ranking_candidates: Sequence[ValueKey],
    population_semi_join_metrics: Optional[List[str]] = None,
    rows_on: Optional[_RowsOn] = None,
    drives: bool = False,
    in_place: AbstractSet[ValueKey] = frozenset(),
) -> RegroupAttachPlan:
    """A row-attach producer at the union grain carrying every constituent (coarser
    ones broadcast within it) — the carrier / level-1 of the re-aggregation, each constituent an attached value. With
    ``rows_on``, its rows are that relation's (each grain key named); when it ``drives``, its consumer reads its rows
    as its own: every grain key an attached value too."""
    # A windowed inner carries the query's active bucket into its own grain
    # (Axiom 2.3); thread it as the carrier's main time dimension so the nested
    # producer for the windowed inner resolves it. The bucket is
    # already a union-grain key, so this only sets main_time_key.
    carrier_windowed = active_bucket is not None and any(
        window_kwarg_of(k) is not None
        for c in constituents for k in walk_value_keys(c)
    )
    carrier_prebound, ordered_pks, canonical_of = _regroup_producer_prebound(
        pks=_regroup_partition_order(union_grain), aggs=constituents,
        typing=_typing(scope=DatasetScope(population=host_dataset), bundle=bundle, producer_registry=producer_registry),
        inherited=inherited,
        window_td_key=active_bucket if carrier_windowed else None,
        mode_policy=mode_policy, ranking_candidates=ranking_candidates,
    )
    carrier_plan = compile_synthesized(
        prebound=carrier_prebound,
        source_dataset=producer_source_dataset,
        bundle=bundle, scope=scope, stage_schemas=stage_schemas,
        producer_registry=producer_registry,
        population=population,
        in_place={canonical_of.get(k, k) for k in in_place},
        row_supply=rows_on(ordered_pks, functools.partial(_cell_name, names={
            pk: dm.declared_name for pk, dm in zip(ordered_pks, carrier_prebound.declared_metrics)
        })) if rows_on is not None else None,
        evaluation=_EvaluationRows(rows_on=rows_on),
    )
    answers: List[Tuple[ValueKey, SlotId, EmptyValue]] = [
        (c, _recorded_answer_slot(carrier_plan, canonical_of[c]), _empty_value(c, bundle=bundle)) for c in constituents
    ]
    grain_ids = list(carrier_plan.projection)[: len(ordered_pks)]
    join_pairs: List[Tuple[ValueKey, SlotId]] = []
    for i, pk in enumerate(ordered_pks):
        slot_id = next((s.id for s in slots_in_phase(carrier_plan.slots, phase=Phase.ROW) if s.key == pk), None)
        join_pairs.append((pk, slot_id if slot_id is not None else grain_ids[i]))
    # A coarser constituent nests as a ROW attach whose placeholder lands in the
    # carrier's row slots; it is an answer field (grain-determined), not a grain key.
    answer_slot_ids = {sid for _, sid, _ in answers}
    _assert_attach_covers_producer_grain(
        joined_slot_ids={sid for _, sid in join_pairs},
        producer_grain_slot_ids=(
            _producer_grain_slot_ids(carrier_plan) - answer_slot_ids
        ),
    )
    if drives:
        answers = [*answers, *((pk, sid, None) for pk, sid in join_pairs)]
    return _minted(RegroupAttachPlan(
        producer_plan=carrier_plan,
        alias_hint=(_constituent_alias(constituents[0]) if constituents else "carrier"),
        attach_phase="row",
        join_pairs=join_pairs,
        drives=drives,
        partition_display=[_regroup_grain_name(pk) for pk in ordered_pks],
        # The carrier reads the base rows, so a population semi-join inherited here
        # reports under the enclosing metric names (D6).
        population_semi_join_metrics=(
            list(population_semi_join_metrics)
            if population_semi_join_metrics and carrier_plan.semi_join_filters
            else []
        ),
    ), answers=answers, producer_registry=producer_registry,
        typing=_typing(scope=scope, bundle=bundle, producer_registry=producer_registry))


def _reserved_cell_names(
    original_by_pk: Mapping[ValueKey, ValueKey], *, placeholders: set[ValueKey], host: SlayerDataset,
) -> Dict[ValueKey, str]:
    """One minted column name per operand placeholder, distinct from ``host``'s columns and each other."""
    out: Dict[ValueKey, str] = {}
    taken = declared_columns(host)
    for ph, g in original_by_pk.items():
        if ph not in placeholders:
            continue
        out[ph] = mint(f"cell_{_regroup_grain_name(g)}", taken=taken)
        taken.add(out[ph])
    return out


def _supply_typing(context: _ProducerSynthesisContext) -> row_supply_rule.SupplyTyping:
    """The supply rule's reading of ``context``'s stage."""
    host = context.host_dataset
    keys = [*context.projected_dim_keys, *context.projected_td_keys]
    spine = spine_field(host, bundle=context.bundle) is not None
    return row_supply_rule.SupplyTyping(
        host=host, bundle=context.bundle, homes=context.homes, projected_dim_keys=context.projected_dim_keys,
        projected_td_keys=context.projected_td_keys, active_bucket=context.prebound.main_time_key,
        associates=context.prebound.mode_policy.associates,
        buckets=row_supply_rule.spine_buckets(keys, host=host, datasets_by_name=context.datasets_by_name)
        if spine else (),
        filled=bool(context.prebound.dimension_fills),
    )


def _hosted(bundle: ResolvedSourceBundle, dataset: SlayerDataset) -> ResolvedSourceBundle:
    """``bundle`` hosted at ``dataset`` as given (its product hops and spine factor kept)."""
    refs = bundle.referenced_datasets
    old = bundle.population
    if old is not None and bundle.get_referenced_dataset(old.name) is None:
        refs = [*refs, old]
    return bundle.model_copy(update={"population": dataset, "referenced_datasets": refs})


def _spine_keyed(key: _KeyT, *, host: SlayerDataset, cells: SlayerDataset, bundle: ResolvedSourceBundle) -> _KeyT:
    """``key``'s spine field, as the stage host reads it, read by the cells host across its own spine hop."""
    old, new = spine_field(host, bundle=bundle), spine_field(cells, bundle=bundle)
    if old is None or new is None or old == new:
        return key
    return substitute_value_keys(key, {old: new})


class _CellsReader(BaseModel):
    """How a cells plan reads the stage's keys and filters: from its dataset by its own route, a spine reference
    across the cells host's own spine hop."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    typing: row_supply_rule.SupplyTyping
    host: InstanceOf[SlayerDataset]
    base: InstanceOf[SlayerDataset]
    cells_host: InstanceOf[SlayerDataset]
    path: Optional[KeyPath] = None
    spine: bool = False
    bundle: ResolvedSourceBundle
    #: The cells are the stage anchor's, read across its product hops: a filter on another group restricts their rows.
    product_rows: bool = False

    def read(self, key: ValueKey) -> Optional[ValueKey]:
        if reads_the_spine(key, host=self.host, datasets_by_name=self.bundle.datasets_by_name):
            return _spine_keyed(key, host=self.host, cells=self.cells_host, bundle=self.bundle) if self.spine else None
        return self.typing.read(key, home=self.base, path=self.path)


def _cells_reader(spec: row_supply_rule.CellsSpec, *, context: _ProducerSynthesisContext) -> Optional[_CellsReader]:
    """The dataset ``spec``'s cells are read from (only the stage anchor's across its product hops), hosted as a
    spine query of its own when they keep a bucket."""
    typing = _supply_typing(context).with_buckets(spec.buckets)
    host = context.host_dataset
    product_rows = len(spec.anchor) > 1 and spec.home == host.name
    base = host if spec.anchor and spec.home == host.name else context.datasets_by_name.get(spec.home)
    if base is None:
        return None
    base = base if base is host else context.bundle.factor_free(base)
    spine = any(k in typing.buckets for k in spec.keys)
    if spine:
        cells_host = base if base.population_spine or is_spine(base) else base.as_population_factor()
    else:
        cells_host = base.as_population_factor(False) if base.population_spine else base
    return _CellsReader(typing=typing, host=host, base=base, cells_host=cells_host, path=spec.path, spine=spine,
                        bundle=context.bundle, product_rows=product_rows)


def _linkage_matched(
    spec: row_supply_rule.CellsSpec, *, cells_host: SlayerDataset, datasets: Dict[str, SlayerDataset],
) -> List[BoundFilter]:
    """Each branch of ``spec``'s linkages matched (its last hop's key non-NULL), read from the cells' dataset: the
    inner join along the linkage's path (semantics 12.2)."""
    out: List[BoundFilter] = []
    for linkage in spec.linkages:
        prefix: KeyPath = () if linkage.reader == cells_host.name else (product_token(
            source=cells_host, target=datasets[linkage.reader], datasets_by_name=datasets),)
        out.extend(bound_filter_from_key(_hop_matched((*prefix, *route), key=key)) for route, key in linkage.branches)
    return out


def _hop_matched(route: KeyPath, *, key: str) -> ValueKey:
    """The last hop of ``route`` matched: its ``key`` non-NULL."""
    return ArithmeticKey(op=_IS_NOT, operands=(FieldKey(path=route, leaf=key), LiteralKey(value=None)))


def _linked_keys(keys: Sequence[ValueKey], *, context: _ProducerSynthesisContext) -> List[ValueKey]:
    """The ``keys`` only the stage's linkage supplies (semantics 12.2)."""
    anchor = context.bundle.stage_anchor
    if anchor is None or not anchor.linkages:
        return []
    typing = _supply_typing(context)
    return [k for k in keys if typing.linked(k)]


def _member_routes(key: ValueKey) -> Iterator[KeyPath]:
    """The route to each grain member of ``key``'s aggregates read across a hop."""
    for r in outside_aggregates(key):
        members: Sequence[ValueKey] = ()
        if isinstance(r, AggregateKey):
            members = tuple(r.partition_keys or ())
        elif isinstance(r, AttachedKey):
            members = r.members
        for leaf in (x for m in members for x in outside_aggregates(m)):
            if isinstance(leaf, (FieldKey, FieldSqlKey)) and leaf.path:
                yield leaf.path


def _members_matched(key: ValueKey, *, home: SlayerDataset, datasets: Dict[str, SlayerDataset]) -> List[BoundFilter]:
    """``key``, read from ``home``, on its linkage's cells alone: each hop to its aggregates' grain members matched (its
    last hop's key non-NULL), never null-extended."""
    found: Dict[ValueKey, None] = {}
    for route in _member_routes(key):
        chain = follow(root=home, path=route, datasets_by_name=datasets)
        if chain and chain[-1].column_pairs:
            found.setdefault(_hop_matched(route, key=chain[-1].column_pairs[0][1]))
    return [bound_filter_from_key(k) for k in found]


def _cells_filters(
    reader: _CellsReader, *, inherited: Sequence[BoundFilter], witnesses: Sequence[ValueKey], keys: Sequence[ValueKey],
    datasets: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle, matched: Sequence[BoundFilter] = (),
) -> Tuple[List[BoundFilter], List[SemiJoinFilter]]:
    """The population's row filters as the cells read them (the spine's bounds on the cells host's own spine), the
    ``matched`` branches of a linkage, and the witnesses' positivity. A linkage's cells are its joined rows passing
    every filter, so its filters restrict those rows, never the reader's alone; so does a filter reading the rows a
    key is read through."""
    cells_host = reader.cells_host
    read_filters = [*_home_filters([(bf, None) for bf in inherited], read=reader.read), *((bf, None) for bf in matched)]
    on_spine = [(bf, t) for bf, t in read_filters
                if reads_the_spine(bf.value_key, host=cells_host, datasets_by_name=datasets)]
    across = [(bf, t) for bf, t in read_filters if reader.product_rows and (bf, t) not in on_spine
              and _crosses_product_hop(bf.value_key, root=cells_host, datasets_by_name=datasets)]
    rest = [f for f in read_filters if f not in on_spine and f not in across]
    if matched:
        filters, semi_joins = [bf for bf, _ in rest], []
    else:
        rows = _key_rows(keys)
        filters, _, semi_joins = _joined_row_filters(
            base_filters=rest, target_path=(), root_dataset=cells_host, datasets_by_name=datasets,
            host_dataset=cells_host, bundle=bundle,
            reads_plan_rows=lambda cj: _reads_rows(cj, rows=rows, root=cells_host, datasets=datasets),
        )
    filters = [*(bf for bf, _ in [*on_spine, *across]), *filters]
    if witnesses:
        positive = [ArithmeticKey(op=">", operands=(w, LiteralKey(value=Decimal(0)))) for w in witnesses]
        filters.append(bound_filter_from_key(functools.reduce(
            lambda a, b: ArithmeticKey(op="or", operands=(a, b)), positive)))
    return filters, semi_joins


def _plan_operand_cells(
    spec: row_supply_rule.CellsSpec, *, name: Callable[[ValueKey], str], context: _ProducerSynthesisContext,
    inherited: Sequence[BoundFilter], producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Optional[PlannedQuery]:
    """``spec``'s cells: each key read from its dataset by its own route, the population's row filters with them, a
    spine bucket kept where a witness is positive (semantics Axiom 15); ``None`` when the dataset neither determines
    nor associates a key."""
    reader = _cells_reader(spec, context=context)
    if reader is None:
        return None
    cells_host, buckets_of = reader.cells_host, reader.typing.buckets
    home_bundle = _hosted(context.bundle, cells_host)
    datasets = {**context.datasets_by_name, reader.host.name: reader.host, cells_host.name: cells_host}
    policy = context.prebound.mode_policy
    at_home: Dict[ValueKey, ValueKey] = {}
    for k in spec.keys:
        found = reader.read(k)
        # A key across the anchor's product hop is its other group's, which that group's anchor determines; a
        # linkage's member is linked whatever the mode.
        if found is None or not (policy.associates or spec.linkages or k in buckets_of or (
                reader.product_rows and _crosses_product_hop(found, root=cells_host, datasets_by_name=datasets)
        ) or grain_member_attributable(
            key=found, target_path=(), root_dataset=cells_host, datasets_by_name=datasets, bundle=home_bundle,
            host_dataset=cells_host, host_name=cells_host.name,
        )):
            return None
        at_home[k] = found
    witnesses = [_spine_keyed(w, host=reader.host, cells=cells_host, bundle=context.bundle) for w in spec.witnesses]
    filters, semi_joins = _cells_filters(reader, inherited=inherited, witnesses=witnesses, keys=list(at_home.values()),
                                         datasets=datasets, bundle=home_bundle,
                                         matched=_linkage_matched(spec, cells_host=cells_host, datasets=datasets))
    name_of: Dict[ValueKey, str] = {}
    for k, v in at_home.items():
        name_of.setdefault(v, name(k))
    windowed = any(window_kwarg_of(r) is not None for w in witnesses for r in walk_value_keys(w))
    # A window runs along the stage's active bucket, whatever the buckets' projection order.
    active = reader.typing.active_bucket
    axis = at_home.get(active) if windowed and active is not None and active in buckets_of else None
    prebound, _ordered, _ = _regroup_producer_prebound(
        pks=_regroup_partition_order(Grain.of(at_home.values())), aggs=[],
        typing=_typing(scope=DatasetScope(population=cells_host), bundle=home_bundle,
                       producer_registry=producer_registry),
        inherited=filters, grain_name_by_key=name_of, mode_policy=policy, ranking_candidates=(),
        window_td_key=axis if isinstance(axis, TimeTruncKey) else None,
    )
    assigned = _producer_grain_names(prebound)
    prebound = _with_cell_aliases(prebound, extra=[(v, name(k)) for k, v in at_home.items() if name(k) != assigned[v]])
    plan = compile_synthesized(
        prebound=prebound, source_dataset=cells_host.name, bundle=home_bundle,
        scope=DatasetScope(population=cells_host), stage_schemas=context.stage_schemas,
        producer_registry=producer_registry,
        population=NoInheritedPopulation(reason="cells read their dataset's own rows"),
    )
    plan = plan.model_copy(update={"stage_bundle": home_bundle})
    if not semi_joins:
        return plan
    assert isinstance(producer_registry, ProducerRegistry)
    return _with_semi_joins(plan, semi_joins, producer_registry=producer_registry)


def _with_cell_aliases(prebound: PreboundQuery, *, extra: Sequence[Tuple[ValueKey, str]]) -> PreboundQuery:
    """``prebound`` projecting each ``(home key, name)`` of ``extra`` as one more grain column: two operand keys one
    home key reads each keep their own cell column."""
    if not extra:
        return prebound
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    grain = list(prebound.declared_metrics[:n_grain])
    by_key = {dm.bound.value_key: dm for dm in grain}
    added = [by_key[k].model_copy(update={"declared_name": n, "public_name": n}) for k, n in extra]
    dims = [dm for dm in [*grain, *added] if not isinstance(dm.bound.value_key, TimeTruncKey)]
    tds = [dm for dm in [*grain, *added] if isinstance(dm.bound.value_key, TimeTruncKey)]
    return prebound.model_copy(update={
        "declared_metrics": [*dims, *tds, *prebound.declared_metrics[n_grain:]],
        "n_dims": len(dims), "n_time_dimensions": len(tds),
    })


def _operand_constituent_grain(c: ValueKey, *, context: _ProducerSynthesisContext) -> Grain:
    return constituent_grain(c=c, projected_dim_keys=context.projected_dim_keys,
                             projected_td_keys=context.projected_td_keys, active_bucket=context.prebound.main_time_key)


def _cells_are_the_carrier(
    *, carrier_grain: Grain, union_grain: Grain, outer_grain: Sequence[ValueKey], constituents: Sequence[ValueKey],
    context: _ProducerSynthesisContext,
) -> bool:
    """Every constituent groups the host's own rows at exactly the operand's grain, unfiltered, and every grain key
    the outer grain does not attach reads off a host row: its groups are the operand's cells, so the carrier needs
    no row supply of its own."""
    return carrier_grain == union_grain and all(
        not operand_constituents(g) for g in union_grain if g not in outer_grain) and all(
        _operand_constituent_grain(c, context=context) == union_grain and _reads_host_rows(c, context=context)
        for c in constituents)


def _carrier_domain_of(
    source_constituents: Sequence[ValueKey], *, rows_grain: Grain, context: _ProducerSynthesisContext,
) -> FrozenSet[ValueKey]:
    """The transform whose cells are the carrier's rows: its only source constituent, at the carrier's grain."""
    if len(source_constituents) == 1 and is_transform(t := source_constituents[0]) and (
            _operand_constituent_grain(t, context=context) == rows_grain):
        return frozenset({t})
    return frozenset()


def _reads_host_rows(c: ValueKey, *, context: _ProducerSynthesisContext) -> bool:
    """``c`` derives from the host's own rows alone, none dropped by an aggregate filter."""
    if row_supply_rule.is_nested_operand(c):
        inner = row_supply_rule.inner_constituents(c)
        return bool(inner) and all(_reads_host_rows(i, context=context) for i in inner)
    typing = _supply_typing(context)
    if not isinstance(c, AggregateKey) or c.filter is not None or typing.home_path(c):
        return False
    home = typing.home(c)
    return home is not None and home.name == context.host_dataset.name


def _cell_name(key: ValueKey, *, names: Mapping[ValueKey, str]) -> str:
    """A supply column's name: the stage's for its own keys, one minted against them for an agreement key."""
    return names.get(key) or mint(f"cell_{_regroup_grain_name(key)}", taken=names.values())


def _operand_rows(
    *, carrier_grain: Grain, union_grain: Grain, constituents: Sequence[ValueKey],
    context: _ProducerSynthesisContext, inherited: Sequence[BoundFilter],
    producer_registry: Optional[Dict[Hashable, PlannedQuery]], filled: Tuple[ValueKey, ...] = (),
    fills: Sequence[FillMemberKey] = (),
) -> _RowsOn:
    """A second-order aggregation's operand rows (semantics Axiom 2.4, 12.3), read on a grain; each ``filled`` spine
    bucket crossed with every in-frame bucket, each ``fills`` member with its fill set (Axiom 15)."""
    def rows_on(on: Sequence[ValueKey], name: Callable[[ValueKey], str]) -> PlannedRowSupply:
        branches = row_supply_rule.operand_branches(
            constituents, grain=union_grain, keys=_regroup_partition_order(carrier_grain),
            typing=_supply_typing(context).with_buckets(filled), on=on)
        supply = row_supply_rule.planned_supply(branches, name=name, plan_cells=functools.partial(
            _plan_operand_cells, name=name, context=context, inherited=inherited,
            producer_registry=producer_registry))
        planned_fills = [PlannedFill(column=name(f.member), member=f.member, cells=_fill_cells(
            f, context=context, inherited=inherited, name=name, producer_registry=producer_registry))
            for f in fills if f.member in on]
        return supply.model_copy(update={"fills": planned_fills}) if planned_fills else supply

    return rows_on


def _constituent_fills(c: ValueKey) -> Iterator[FillMemberKey]:
    """The fills of an operand constituent: an aggregate's own, a transform's inner aggregates'."""
    if isinstance(c, AggregateKey):
        yield from c.fills
    elif is_transform(c):
        for inner in row_supply_rule.inner_constituents(c):
            yield from _constituent_fills(inner)


def _filter_at_home(
    conjunct: ValueKey, *, home: SlayerDataset, context: _ProducerSynthesisContext,
) -> Optional[ValueKey]:
    """``conjunct`` read from ``home`` when every field it reads lies on ``home`` or one ``home`` determines (its
    to-one hops), else ``None``."""
    leaves = list(dict.fromkeys(k for k in walk_value_keys(conjunct) if isinstance(k, (FieldKey, FieldSqlKey))))
    mapping: Dict[ValueKey, ValueKey] = {}
    for leaf in leaves:
        at_home = _leaf_at_home(leaf, home=home, context=context)
        if at_home is None:
            return None
        mapping[leaf] = at_home
    return substitute_value_keys(conjunct, mapping) if mapping else None


def _anchored_at(leaf: FieldKey | FieldSqlKey, *, home: SlayerDataset) -> ValueKey:
    """``leaf`` (a path from ``home``) spelled from ``home`` whatever dataset reads it."""
    return leaf.model_copy(update={"anchor": (home.name, *leaf.path)})


def _leaf_at_home(
    leaf: FieldKey | FieldSqlKey, *, home: SlayerDataset, context: _ProducerSynthesisContext,
) -> Optional[ValueKey]:
    """``leaf`` spelled from ``home``: the rest of its path after its last visit to ``home``, when ``home``
    determines it."""
    path = tuple(leaf.path)
    datasets = {**context.datasets_by_name, home.name: home}
    for i in range(len(path), -1, -1):
        reached = walk_key_path(dataset=context.host_dataset, path=path[:i], bundle=context.bundle)
        if reached is None or reached.name != home.name:
            continue
        rest = leaf.model_copy(update={"path": path[i:], "anchor": None})
        determined = grain_member_attributable(
            key=rest, target_path=(), root_dataset=home, datasets_by_name=datasets,
            bundle=_hosted(context.bundle, home), host_dataset=home, host_name=home.name)
        return _anchored_at(rest, home=home) if determined else None
    return None


def _values_at_home(
    values: ValueKey, *, context: _ProducerSynthesisContext,
) -> Optional[Tuple[SlayerDataset, ValueKey]]:
    """A fill set's values read at their home: a field's dataset, else the deepest dataset on its fields' common
    path that determines them all."""
    if isinstance(values, (FieldKey, FieldSqlKey)):
        home = walk_key_path(dataset=context.host_dataset, path=source_anchor_path(values), bundle=context.bundle)
        return None if home is None else (home, _anchored_at(values.model_copy(update={"path": ()}), home=home))
    leaves = list(dict.fromkeys(k for k in walk_value_keys(values) if isinstance(k, (FieldKey, FieldSqlKey))))
    common = source_anchor_path(values)
    for depth in range(len(common), -1, -1):
        home = walk_key_path(dataset=context.host_dataset, path=common[:depth], bundle=context.bundle)
        mapping = None if home is None else _leaves_below(leaves, home=home, depth=depth, context=context)
        if home is not None and mapping is not None:
            return home, substitute_value_keys(values, mapping)
    return None


def _leaves_below(
    leaves: Sequence[FieldKey | FieldSqlKey], *, home: SlayerDataset, depth: int, context: _ProducerSynthesisContext,
) -> Optional[Dict[ValueKey, ValueKey]]:
    """Each leaf spelled from ``home``, reached by its path's first ``depth`` hops, when ``home`` determines it."""
    datasets = {**context.datasets_by_name, home.name: home}
    mapping: Dict[ValueKey, ValueKey] = {}
    for leaf in leaves:
        rest = leaf.model_copy(update={"path": tuple(leaf.path)[depth:], "anchor": None})
        if not grain_member_attributable(
                key=rest, target_path=(), root_dataset=home, datasets_by_name=datasets,
                bundle=_hosted(context.bundle, home), host_dataset=home, host_name=home.name):
            return None
        mapping[leaf] = _anchored_at(rest, home=home)
    return mapping


def _fill_cells(
    fill: FillMemberKey, *, context: _ProducerSynthesisContext, inherited: Sequence[BoundFilter],
    name: Callable[[ValueKey], str], producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> PlannedQuery:
    """``fill``'s fill set: the distinct non-NULL values of its fill field, bucketed as its member is, over the rows
    of the field's dataset the filters reading that dataset keep (never by association, whatever the mode)."""
    found = _values_at_home(values=fill.values, context=context)
    if found is None:
        raise misplaced_fill_key_error(fill)
    # Read at its own dataset, whatever the route that reached it.
    home, at_home = found
    values: ValueKey = at_home
    if isinstance(fill.member, TimeTruncKey):
        values = TimeTruncKey(source=values, granularity=fill.member.granularity)
    unassociating = context.model_copy(update={"prebound": context.prebound.model_copy(
        update={"mode_policy": ModePolicy(mode="error")})})
    present = bound_filter_from_key(ArithmeticKey(op="is not", operands=(at_home, LiteralKey(value=None))))
    own = [bound_filter_from_key(f) for bf in inherited for cj in split_top_level_and(bf.value_key)
           if (f := _filter_at_home(conjunct=cj, home=home, context=context)) is not None]
    planned = _plan_operand_cells(
        row_supply_rule.CellsSpec(home=home.name, keys=(values,)),
        name=lambda k: name(fill.member) if k == values else name(k), context=unassociating,
        inherited=[*own, present], producer_registry=producer_registry)
    if planned is None:
        raise misplaced_fill_key_error(fill)
    return planned


def _stage_supply(
    *, prebound: PreboundQuery, filter_typings: Sequence[ConjunctTyping], scope: DatasetScope,
    bundle: ResolvedSourceBundle, stage_schemas: Dict[str, StageSchema], homes: AggregateHomes,
    population: Population, producer_registry: ProducerRegistry, masks: _PopulationMasks,
) -> Tuple[Optional[PlannedRowSupply], Optional[RowPlan]]:
    """An inferred stage's row plan and, when its rows are a supply of their own, that supply (semantics 12.4); its
    cells keep the rows ``masks`` (every field mask) keep."""
    anchor = bundle.stage_anchor
    if scope.population is None or (anchor is None and not prebound.dimension_fills):
        return None, None
    context = _synthesis_context(prebound=prebound, filter_typings=filter_typings, scope=scope, bundle=bundle,
                                 stage_schemas=stage_schemas, homes=homes, population=population,
                                 own_window_cells=False).model_copy(update={"masks": masks})
    plan: Optional[RowPlan] = None
    if anchor is None:
        # A named population's rows: its own cells, filled.
        rows_on: Optional[_RowsOn] = _host_rows(context=context, producer_registry=producer_registry)
    else:
        plan, rows_on = _stage_rows(context=context, producer_registry=producer_registry)
    if rows_on is None:
        return None, plan
    names: Dict[ValueKey, str] = {}
    for dm in prebound.grain_declared_metrics:
        names.setdefault(dm.bound.value_key, dm.public_name or dm.declared_name)
    for k, name in unshown_grain_names(prebound.unshown_dimensions, metrics=prebound.declared_metrics).items():
        names.setdefault(k, name)
    name = functools.partial(_cell_name, names=names)
    supply = rows_on(prebound.grain_keys, name)
    return _filled(supply=supply, fills=prebound.fills, context=context, name=name, producer_registry=producer_registry), plan


def _filled(
    supply: PlannedRowSupply, *, fills: Sequence[FillMemberKey], context: _ProducerSynthesisContext,
    name: Callable[[ValueKey], str], producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> PlannedRowSupply:
    """``supply`` with each filled dimension crossed with its fill set over the stage's field masks (semantics 12.6)."""
    if not fills:
        return supply
    planned = [PlannedFill(column=name(f.member), member=f.member, cells=_fill_cells(
        f, context=context, inherited=context.masks.filters, name=name, producer_registry=producer_registry))
        for f in fills]
    return supply.model_copy(update={"fills": [*supply.fills, *planned]})


def _reader_rows(
    context: _ProducerSynthesisContext, *, attach_phase: str,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Tuple[_EvaluationRows, Optional[_RowsOn]]:
    """What reads a value ``context``'s plan attaches at ``attach_phase``, and its rows when they are a supply of
    their own: a row is read by the host's rows, a cell by the plan's."""
    evaluation = context.evaluation if attach_phase == "combined" else _EvaluationRows()
    if evaluation.stage:
        return evaluation, _stage_rows(context, producer_registry=producer_registry)[1]
    return evaluation, evaluation.rows_on


def _host_rows(
    context: _ProducerSynthesisContext, *, producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> _RowsOn:
    """The host's cells under the plan's row masks, read on a grain."""
    def rows_on(on: Sequence[ValueKey], name: Callable[[ValueKey], str]) -> PlannedRowSupply:
        branches = row_supply_rule.host_branches(keys=on, typing=_supply_typing(context))
        return row_supply_rule.planned_supply(branches, name=name, plan_cells=functools.partial(
            _plan_operand_cells, name=name, context=context, inherited=context.masks.filters,
            producer_registry=producer_registry))

    return rows_on


def _spine_rows(
    reader: _RowsOn, *, context: _ProducerSynthesisContext,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> _RowsOn:
    """A spine plan's rows as one relation a plan off the spine reads: its tuples × every in-frame bucket (semantics
    Axiom 15)."""
    def rows_on(on: Sequence[ValueKey], name: Callable[[ValueKey], str]) -> PlannedRowSupply:
        on = list(dict.fromkeys(on))
        prebound, _, _ = _regroup_producer_prebound(
            pks=on, aggs=[],
            typing=_typing(scope=DatasetScope(population=context.host_dataset), bundle=context.bundle,
                           producer_registry=producer_registry),
            inherited=context.masks.filters,
            grain_name_by_key={k: name(k) for k in on},
            mode_policy=context.prebound.mode_policy, ranking_candidates=(),
        )
        assigned = _producer_grain_names(prebound)
        plan = compile_synthesized(
            prebound=prebound, source_dataset=context.host_dataset.name, bundle=context.bundle, scope=context.scope,
            stage_schemas=context.stage_schemas, producer_registry=producer_registry,
            population=NoInheritedPopulation(reason="its rows are the supply it is given"),
            # The reader also names keys that are not this producer's columns.
            row_supply=reader(on, lambda k: assigned.get(k) or name(k)),
        )
        return PlannedRowSupply(branches=[PlannedRowBranch(cells=plan.model_copy(update={
            "stage_bundle": context.bundle}), members={name(k): k for k in on})])

    return rows_on


def _substituted_grain(typed: PreboundQuery, *, rewritten: PreboundQuery) -> Dict[ValueKey, ValueKey]:
    """Each grain key of ``typed`` as its stage's slot keys it, attached values substituted (``rewritten``)."""
    pairs = [*zip((dm.bound.value_key for dm in typed.grain_declared_metrics),
                  (dm.bound.value_key for dm in rewritten.grain_declared_metrics), strict=True),
             *zip(typed.unshown_dimensions, rewritten.unshown_dimensions, strict=True)]
    return {k: r for k, r in pairs if k != r}


def _rekeyed(supply: PlannedRowSupply, *, member: Mapping[ValueKey, ValueKey]) -> PlannedRowSupply:
    """``supply`` with each grain member read as ``member`` maps it (itself where absent)."""
    def branch(b: PlannedRowBranch) -> PlannedRowBranch:
        return b.model_copy(update={"members": {c: member.get(k, k) for c, k in b.members.items()},
                                    "restrict": [branch(r) for r in b.restrict]})

    return supply.model_copy(update={
        "branches": [branch(b) for b in supply.branches],
        "fills": [f.model_copy(update={"member": member.get(f.member, f.member)}) for f in supply.fills]})


def _home_keys(
    on: Sequence[ValueKey], *, members: Mapping[ValueKey, Sequence[ValueKey]], reads: Mapping[ValueKey, ValueKey],
) -> Dict[ValueKey, ValueKey]:
    """Each key of ``on`` by the host key it is read as: a grain key's first member first, then ``reads``."""
    at_home: Dict[ValueKey, ValueKey] = {}
    for k in on:
        if k in members:
            at_home.setdefault(members[k][0], k)
    for k in on:
        if k not in members:
            at_home.setdefault(reads[k], k)
    return at_home


def _evaluation_at_home(
    context: _ProducerSynthesisContext, *, attach_phase: str, members: Mapping[ValueKey, Sequence[ValueKey]],
    reads: Mapping[ValueKey, ValueKey], producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> _EvaluationRows:
    """The evaluation rows of a re-aggregation planned whole at its home: its reader's, each grain key read as the
    first host member it joins back on (``members``), any other home key as the host key it ``reads``."""
    evaluation, supplied = _reader_rows(context, attach_phase=attach_phase, producer_registry=producer_registry)
    if evaluation.operand:
        return evaluation
    reader = supplied or _host_rows(context, producer_registry=producer_registry)
    if _supply_typing(context).buckets:
        reader = _spine_rows(reader, context=context, producer_registry=producer_registry)

    def rows_on(on: Sequence[ValueKey], name: Callable[[ValueKey], str]) -> PlannedRowSupply:
        at_home = _home_keys(on, members=members, reads=reads)
        named = {h: name(k) for h, k in at_home.items()}
        taken = set(named.values())

        def host_name(h: ValueKey) -> str:
            # Any other host key the reader names is minted: it never takes a home key's name.
            if h not in named:
                named[h] = mint(f"cell_{_regroup_grain_name(h)}", taken=taken)
                taken.add(named[h])
            return named[h]

        return _rekeyed(reader(list(at_home), host_name), member=at_home)

    return _EvaluationRows(rows_on=rows_on)


#: An inferred stage whose rows are one home's own cells is emitted from that home (semantics Law 6); off, its rows are
#: the general row supply.
LOWER_SINGLE_HOME = True


def _stage_rows(
    context: _ProducerSynthesisContext, *, producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> Tuple[Optional[RowPlan], Optional[_RowsOn]]:
    """An inferred stage's row plan and, when its rows are a supply of their own, those rows read on a grain."""
    anchor = context.bundle.stage_anchor
    if anchor is None:
        return None, None
    typing = _supply_typing(context)
    keys = context.prebound.grain_keys
    metrics = [dm.bound.value_key for dm in context.prebound.declared_metrics[len(context.prebound.grain_declared_metrics):]]
    plan = row_supply_rule.row_plan(metrics=metrics, keys=keys, typing=typing, anchor=anchor, lower=LOWER_SINGLE_HOME)
    if not plan.supplied and plan.base != typing.host.name:
        # Emitted from its host, not its base: the general row supply (semantics Law 6).
        plan = row_supply_rule.row_plan(metrics=metrics, keys=keys, typing=typing, anchor=anchor, lower=False)
    if not plan.supplied:
        return plan, None

    def rows_on(on: Sequence[ValueKey], name: Callable[[ValueKey], str]) -> PlannedRowSupply:
        branches = row_supply_rule.stage_branches(metrics, keys=keys, typing=typing, anchor=anchor, on=on)
        return row_supply_rule.planned_supply(branches, name=name, plan_cells=functools.partial(
            _plan_operand_cells, name=name, context=context, inherited=context.masks.filters,
            producer_registry=producer_registry))

    return plan, rows_on


def _assert_total_routing(
    prebound: PreboundQuery, *, homes: AggregateHomes, inline: FrozenSet[ValueKey] = frozenset(),
) -> None:
    """Post-discovery total-routing invariant: every cross-dataset / partitioned aggregate leaf not in ``inline`` must
    be disposed; a survivor is an unrouted shape and raises."""
    roles: Tuple[Tuple[str, List[ValueKey]], ...] = (
        ("metric", [dm.bound.value_key for dm in prebound.declared_metrics]),
        ("filter", [bf.value_key for bf in prebound.bound_filters]),
        ("order", [sp.bound.value_key for sp in prebound.order_specs]),
    )
    for role, keys in roles:
        for vk in keys:
            for k in walk_value_keys(vk):
                if homes.target_rooted(k) or (
                    isinstance(k, AggregateKey) and k.partition_keys is not None and k not in inline
                ):
                    raise ValueError(
                        f"Aggregate {_canonical_name(k)!r} in a {role} received "
                        f"no routing disposition (inline, producer substitution, "
                        f"or explicit rejection) — the planner cannot compile "
                        f"this shape."
                    )


def _assert_inline_aggregates_determined(
    prebound: PreboundQuery, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> None:
    """Producer routing invariant: an aggregate a producer computes inline sits at a grain its own grain
    determines; any other was misrouted and would be computed at the wrong grain."""
    grain = Grain.of(prebound.grain_keys)
    keys = [*(dm.bound.value_key for dm in prebound.declared_metrics),
            *(bf.value_key for bf in prebound.bound_filters), *(sp.bound.value_key for sp in prebound.order_specs)]
    for vk in keys:
        for k in _computed_here(vk):
            if isinstance(k, AggregateKey) and any(grain_witness(
                    key=pk, grain=grain, host_dataset=scope.population,
                    datasets_by_name=bundle.datasets_by_name, bundle=bundle) is not None
                    for pk in k.partition_keys or ()):
                raise ValueError(
                    f"Aggregate {_canonical_name(k)!r} is computed inline by a producer at a grain its own does not "
                    f"determine — a routing gap the planner cannot compile."
                )


def _computed_here(key: ValueKey) -> Iterator[ValueKey]:
    """``key``'s nodes, but an attached value's members: another producer computes those."""
    yield key
    if not isinstance(key, AttachedKey):
        for c in key.children():
            yield from _computed_here(c)


def _aggregate_terms_under_root(
    *, root: ValueKey, env: ElaboratedQuery, combined: set,
) -> Tuple[Dict[ValueKey, Aggregate], bool]:
    """(aggregate terms under ``root``, whether any key has a combined attach)."""
    terms: Dict[ValueKey, Aggregate] = {}
    has_combined = False
    for k in walk_value_keys(root):
        has_combined = has_combined or k in combined
        if k not in terms:
            term = env.terms.get(k)
            if isinstance(term, Aggregate):
                terms[k] = term
    return terms, has_combined


def _assert_broadcast_coherence(
    *, env: ElaboratedQuery, metric_roots: List[ValueKey],
    attach_plans: List[RegroupAttachPlan],
) -> None:
    """D5 coherence: a metric the compiler attaches at differing grains must carry the environment's Broadcast insertions for every non-union-grain term."""
    combined = {
        s.original_key
        for plan in attach_plans if plan.attach_phase == "combined"
        for s in plan.substitutions
    }
    if not combined:
        return
    for root, entry in zip(metric_roots, env.metrics):
        # Every aggregate term under the root (inline ones included): the
        # combine mixes grains iff their grains differ, and only a root with a
        # combined attach is a compiler-witnessed combine.
        terms, has_combined = _aggregate_terms_under_root(
            root=root, env=env, combined=combined,
        )
        if not has_combined or len({t.grain for t in terms.values()}) < 2:
            continue
        recorded = {b.source.recipe for b in entry.broadcasts}
        missing = [
            k for k, t in terms.items()
            if t.grain != entry.grain and k not in recorded
        ]
        assert not missing, (
            f"broadcast-coherence (D5): grain-differing combine lacks "
            f"Broadcast insertions for {sorted(str(k) for k in missing)}"
        )


def _typing(
    *, scope: DatasetScope, bundle: ResolvedSourceBundle, producer_registry: Optional[Dict[Hashable, PlannedQuery]],
) -> SlotTyping:
    """A plan's typing, its attached values typed by its statement's table."""
    return SlotTyping(scope=scope, bundle=bundle, attached=_attached(producer_registry))


def _minted(
    attach: RegroupAttachPlan, *, answers: Sequence[Tuple[ValueKey, SlotId, EmptyValue]],
    producer_registry: Optional[Dict[Hashable, PlannedQuery]], typing: SlotTyping,
) -> RegroupAttachPlan:
    """``attach`` interned, each ``(original, answer slot, empty value)`` of ``answers`` read as an attached value
    joined on its join pairs and recorded in the statement's table (``typing`` types its original)."""
    assert isinstance(producer_registry, ProducerRegistry), "an attached value is minted in its statement's table"
    interned = _intern_producer(attach, producer_registry)
    table = producer_registry.attaches
    identity = regroup_producer_identity(interned)
    subs = [
        RegroupSubstitution(
            placeholder=table.key(identity=identity, answer_slot=sid, original=original, on=interned.join_pairs),
            producer_slot_id=sid, original_key=original, empty_value=empty,
        )
        for original, sid, empty in answers
    ]
    return table.register(interned.model_copy(update={"substitutions": subs}), typing=typing)


def _intern_producer(
    attach: RegroupAttachPlan,
    registry: Optional[Dict[Hashable, PlannedQuery]],
) -> RegroupAttachPlan:
    if registry is None:
        return attach
    ident = regroup_producer_identity(attach)
    shared = registry.get(ident)
    if shared is None:
        registry[ident] = attach.producer_plan
        return attach
    if shared is attach.producer_plan:
        return attach
    return attach.model_copy(update={"producer_plan": shared})


class _RoutedRoots(BaseModel):
    """The discovered roots grouped by (phase, routing), in placeholder-mint order."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    row_local: List[ValueKey] = Field(default_factory=list)
    row_target: List[ValueKey] = Field(default_factory=list)
    combined_local: List[ValueKey] = Field(default_factory=list)
    combined_target: List[ValueKey] = Field(default_factory=list)
    #: Row-phase re-aggregations: a dimension's own, or a row-attach root's constituent.
    row_reagg: List[AggregateKey] = Field(default_factory=list)
    combined_reagg: List[AggregateKey] = Field(default_factory=list)
    inline_inputs: List[ValueKey] = Field(default_factory=list)
    public_alias: Dict[ValueKey, str] = Field(default_factory=dict)
    declared_type: Dict[ValueKey, DataType] = Field(default_factory=dict)
    constituent_consumers: Dict[ValueKey, List[str]] = Field(default_factory=dict)

    def add_constituent(self, root: AggregateKey, names: Sequence[str]) -> None:
        if root not in self.row_reagg:
            self.row_reagg.append(root)
        consumers = self.constituent_consumers.setdefault(root, [])
        consumers.extend(n for n in names if n not in consumers)

    def add_reaggregation(self, d: RootDisposition) -> None:
        """One attach per (root, phase); name and type are the root's, phase-free."""
        assert isinstance(d.root, AggregateKey)
        bucket = self.row_reagg if d.phase == "row" else self.combined_reagg
        if d.root not in bucket:
            bucket.append(d.root)
        if d.consumer_public_names:
            self.public_alias.setdefault(d.root, d.consumer_public_names[0])
        if d.declared_type is not None:
            self.declared_type.setdefault(d.root, d.declared_type)


def _combined_rank(k: ValueKey, *, target_rooted: bool) -> int:
    """Combined sub-order: partitioned before bare; cross-dataset before local."""
    partitioned = getattr(k, "partition_keys", None) is not None
    if not target_rooted:
        return 2 if partitioned else 3
    return 0 if partitioned else 1


def _uniform_coercions(prebound: PreboundQuery) -> Dict[ValueKey, CastKey]:
    return uniform_coercions(r.key for r in consumer_roots(
        declared_metrics=prebound.declared_metrics, order_specs=prebound.order_specs,
        bound_filters=prebound.bound_filters,
    ))


def _group_routed_roots(  # NOSONAR(S3776) — one grouping pass over the dispositions; the bucket / nesting arms share the bucket state.
    dispositions: Sequence[RootDisposition], *,
    reagg_mapping: "_PhasedAnswers",
    nests: Callable[[ValueKey, str], bool],
) -> _RoutedRoots:
    """Group the dispositions per (phase, routing), keep only the roots ``nests``
    admits (an inline root's inputs and a re-aggregation always attach); each root reads its phase's re-aggregation
    answers."""
    out = _RoutedRoots()

    def _mapped(k: ValueKey, phase: str) -> ValueKey:
        answers = reagg_mapping.at(phase)
        if not answers:
            return k
        opaque = is_dimension_transform_root if phase == "row" else None
        return substitute_consumer_keys(k, answers, opaque=opaque, coordinates=reagg_mapping.at("row"))

    def _add(bucket: List[Any], k: ValueKey) -> None:
        if k not in bucket:
            bucket.append(k)

    inline_roots = [d.root for d in dispositions if d.routing == "inline"]
    inputs = {a for r in inline_roots for a in attached_inputs(r)}
    combined: List[Tuple[ValueKey, RootDisposition]] = []
    for d in dispositions:
        if d.routing in ("shifted", "inline"):
            continue
        if d.routing == "reaggregation":
            out.add_reaggregation(d)
            continue
        if d.routing == "reaggregation_constituent" and isinstance(d.root, AggregateKey):
            out.add_constituent(d.root, d.consumer_public_names)
            continue
        is_input = d.phase == "row" and d.root in inputs
        k = d.root if is_input else _mapped(d.root, d.phase)
        if d.phase == "row":
            if is_input or nests(d.root, "row"):
                _add(out.row_target if d.routing == "target_rooted" else out.row_local, k)
            continue
        if d.consumer_public_names:
            out.public_alias.setdefault(k, d.consumer_public_names[0])
        if d.declared_type is not None:
            out.declared_type.setdefault(k, d.declared_type)
        combined.append((k, d))
    for k, d in sorted(combined, key=lambda kd: _combined_rank(kd[0], target_rooted=kd[1].routing == "target_rooted")):
        if d.routing == "target_rooted":
            _add(out.combined_target, k)
        elif nests(d.root, "combined"):
            _add(out.combined_local, k)
    for root in dict.fromkeys(inline_roots):
        for a in attached_inputs(root):
            _add(out.inline_inputs, a)
    return out


def _local_regroup_groups(
    roots: Sequence[ValueKey], *, projected_dim_keys: List[ValueKey],
    projected_td_keys: List[ValueKey], active_bucket: Optional[ValueKey],
    crossing: Callable[[ValueKey], bool],
) -> List[Tuple[Grain, bool, List[ValueKey]]]:
    """``(grain, windowed, roots)`` per producer: one per grain and row restriction and, for a
    windowed / ranked / crossing-input root, per partition-free identity."""
    groups: Dict[Tuple, List[ValueKey]] = {}
    meta: Dict[Tuple, Tuple[Grain, bool]] = {}
    for agg in roots:
        grain, windowed = effective_root_grain(
            agg=agg, projected_dim_keys=projected_dim_keys,
            projected_td_keys=projected_td_keys, active_bucket=active_bucket,
        )
        ident = _windowed_or_ranked_identity(agg)
        # A crossing-input root needs its OWN producer, else another aggregate's crossed relationships fan its rows.
        if ident is None and isinstance(agg, AggregateKey) and crossing(agg):
            ident = ("crossing", _partition_free_identity(agg))
        # A transform's rows are its own domain (Axiom 11.6).
        if is_transform(agg):
            ident = ("transform", agg)
        gkey = (grain, ident, agg.filter if restricts_own_rows(agg) else None)
        groups.setdefault(gkey, []).append(agg)
        meta[gkey] = (grain, windowed)
    return [(*meta[g], aggs) for g, aggs in groups.items()]


class _LocalRegroupContext(BaseModel):
    """The enclosing plan's state every host-rooted local regroup producer reads."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    prebound: PreboundQuery
    bundle: ResolvedSourceBundle
    scope: DatasetScope
    stage_schemas: Dict[str, StageSchema]
    producer_source_dataset: Optional[str]  # NOSONAR(S8396) — required-nullable: the one caller always decides
    producer_registry: ProducerRegistry
    population: Population
    producer_dataset: Optional[InstanceOf[SlayerDataset]]  # NOSONAR(S8396) — required-nullable: the one caller always decides
    mapping: Dict[ValueKey, ValueKey]
    #: What a field-position (row-phase) producer inherits.
    masks: _PopulationMasks
    #: What a measure-position (combined-phase) producer inherits, read through ``mapping``.
    metric_masks: _PopulationMasks
    #: Each re-aggregation placeholder's original: a transform producer computes its own.
    reagg_originals: Dict[ValueKey, ValueKey] = Field(default_factory=dict)

    def masks_at(self, phase: str) -> _PopulationMasks:
        return self.masks if phase == "row" else self.metric_masks.substituted(self.mapping)

    def population_at(self, phase: str) -> Population:
        """The population disposition a producer at ``phase`` inherits: a measure-position one's covers every mask."""
        if phase == "row" or not isinstance(self.population, InheritedPopulation) or len(
                self.metric_masks.entries) == len(self.masks.entries):
            return self.population
        return _population_of(_disposed_masks(self.masks_at(phase), scope=self.scope, bundle=self.bundle))


def _group_row_restriction(
    aggs: Sequence[ValueKey],
) -> Tuple[Optional[ValueKey], Dict[ValueKey, AggregateKey]]:
    """A producer group's shared FILTER row restriction and each restricted root's unfiltered key."""
    restricted = [a for a in aggs if restricts_own_rows(a)]
    conditions = {a.filter for a in restricted}
    assert len(conditions) <= 1 and len(restricted) in (0, len(aggs)), conditions
    return next(iter(conditions), None), {a: a.model_copy(update={"filter": None}) for a in restricted}


def _canonical_producer_aggs(
    aggs: Sequence[ValueKey],
) -> Tuple[List[ValueKey], Dict[ValueKey, ValueKey]]:
    """One producer metric per partition-free identity: a bare and a
    ``partition_by=`` twin collapse to one field."""
    by_identity: Dict[Hashable, ValueKey] = {}
    canonical_of: Dict[ValueKey, ValueKey] = {}
    for agg in aggs:
        canonical_of[agg] = by_identity.setdefault(_partition_free_identity(agg), agg)
    return list(by_identity.values()), canonical_of


def _assert_local_regroup_safe(
    *, producer_aggs: Sequence[ValueKey], producer_dataset: SlayerDataset,
    bundle: ResolvedSourceBundle, active_td: Optional[ValueKey],
    alias_map: Dict[ValueKey, str], display: Callable[[ValueKey], str],
) -> None:
    """Per-role crossing-input safety for every answer, and a PRESENT windowed axis
    attributable from the producer root (decision 12); a missing axis is left to
    the time-resolution guard downstream."""
    for agg in producer_aggs:
        if isinstance(agg, AggregateKey):
            _assert_local_producer_inputs_safe(
                agg=agg, host_dataset=producer_dataset, bundle=bundle,
                datasets_by_name={m.name: m for m in bundle.referenced_datasets},
            )
    if active_td is None:
        return
    first = producer_aggs[0]
    check_windowed_time_axis_attributable(
        alias=alias_map.get(first) if isinstance(first, AggregateKey) else None,
        root_name=producer_dataset.name,
        active_td_name=display(active_td),
        attributable=key_attributable_from_root(
            key=active_td, target_path=(), root_dataset=producer_dataset,
            datasets_by_name=bundle.datasets_by_name, bundle=bundle,
            host_dataset=producer_dataset, host_name=producer_dataset.name,
        ),
    )


def _local_regroup_join_pairs(
    *, producer_plan: PlannedQuery, ordered_pks: Sequence[ValueKey], mapping: Mapping[ValueKey, ValueKey],
) -> List[Tuple[ValueKey, Any]]:
    """Each grain key joined to its producer slot — by structural identity, else by
    projection position; a host-side key embedding another attach's aggregate
    renders via that attach's placeholder."""
    join_pairs = [
        (substitute_value_keys(pk, mapping), _grain_slot(producer_plan, ordered_pks=ordered_pks, pk=pk))
        for pk in ordered_pks
    ]
    _assert_attach_covers_producer_grain(
        joined_slot_ids={slot_id for _, slot_id in join_pairs},
        producer_grain_slot_ids=_producer_grain_slot_ids(producer_plan),
    )
    return join_pairs


def _grain_slot(producer_plan: PlannedQuery, *, ordered_pks: Sequence[ValueKey], pk: ValueKey) -> SlotId:
    """``pk``'s producer slot: by structural identity, else by projection position."""
    found = next((s.id for s in slots_in_phase(producer_plan.slots, phase=Phase.ROW) if s.key == pk), None)
    return producer_plan.projection[list(ordered_pks).index(pk)] if found is None else found


def _local_regroup_kernel(
    decision: Optional[_KernelDecision], *, producer_plan: PlannedQuery,
    bundle: ResolvedSourceBundle, ranking_candidates: Sequence[ValueKey],
) -> Dict[str, Any]:
    """The kernel of a producer whose answer IS a windowed / ranked aggregate."""
    if decision is None:
        return {}
    root_dataset = producer_plan.render_source_dataset or bundle.population
    assert root_dataset is not None  # a local producer renders against its host
    return _decided_kernel(
        decision, producer_plan=producer_plan, root_dataset=root_dataset, bundle=bundle,
        alias=canonical_aggregate_alias(decision.answer, profile="stage_expression"),
        target_rooted=False, ranking_candidates=ranking_candidates,
    )


def _judged_as_masked(
    aggs: Sequence[ValueKey], *, condition: Optional[ValueKey],
) -> Dict[ValueKey, ValueKey]:
    """Each producer aggregate by the key its reads are judged as: under a row restriction, the built-in input mask."""
    if condition is None:
        return {a: a for a in aggs}
    return {(input_masked(a, condition=condition) if isinstance(a, AggregateKey) else a): a for a in aggs}


def _with_population_endpoints(
    attach_kwargs: Dict[str, Any], *, ctx: "_LocalRegroupContext", masks: _PopulationMasks,
    ordered_pks: List[ValueKey],
) -> Dict[str, Any]:
    """A row-restricted windowed producer's buckets: the population's cells, never its own restricted rows."""
    kernel = attach_kwargs.get("kernel")
    if not isinstance(kernel, TrailingWindowProducerKernel) or ctx.producer_dataset is None:
        return attach_kwargs
    source = _EndpointsSource(
        host_dataset=ctx.producer_dataset, bundle=ctx.bundle, scope=ctx.scope, stage_schemas=ctx.stage_schemas,
        population=ctx.population, population_filters=masks.filters, mode_policy=ctx.prebound.mode_policy,
        ranking_candidates=ctx.prebound.ranking_candidates,
    )
    return {**attach_kwargs, "kernel": kernel.model_copy(update={
        "endpoints": _window_endpoints(
            host_keys=list(ordered_pks), source=source, producer_registry=ctx.producer_registry,
        ),
        "endpoint_keys": list(ordered_pks),
    })}


def _anchor_witness(root: ValueKey, *, ctx: "_LocalRegroupContext") -> Optional[AggregateKey]:
    """An aggregate-free transform's domain is the dimension anchor's cells (Axiom 11.6): those of ``count(<anchor>.*)``
    when the anchor is not the host."""
    supply, host = ctx.bundle.row_supply, ctx.producer_dataset
    if (
        not is_transform(root) or any(isinstance(k, AggregateKey) for k in walk_value_keys(root))
        or supply is None or supply.anchor is None or host is None or supply.anchor == host.name
    ):
        return None
    anchor = ctx.bundle.datasets_by_name.get(supply.anchor)
    if anchor is None:
        return None
    route = anchor_route(reader=host, anchor=anchor, datasets_by_name=ctx.bundle.datasets_by_name)
    return None if route.unrelated else AggregateKey(source=StarKey(path=route.route), agg="count")


def _operand_whole(root: ValueKey, *, originals: Mapping[ValueKey, ValueKey]) -> ValueKey:
    """A transform root with its operand's attached re-aggregations undone."""
    if isinstance(root, TransformKey):
        return root.model_copy(update={"input": substitute_value_keys(root.input, originals),
                                       "order": tuple(substitute_value_keys(o, originals) for o in root.order)})
    return substitute_value_keys(root, originals) if is_transform(root) else root


def _producer_window_td(
    prebound: PreboundQuery, *, windowed: bool, root: ValueKey, pks: Grain,
) -> Optional[TimeTruncKey]:
    """A windowed producer's active bucket; a transform producer keeps it too when its grain holds it."""
    td = prebound.main_time_key
    return td if windowed or (is_transform(root) and td in pks) else None


def _local_regroup_domain(
    answer: ValueKey, *, producer_aggs: Sequence[ValueKey],
) -> Tuple[Optional[ValueKey], FrozenSet[ValueKey]]:
    """A transform answer's producer is its domain: ``(domain_of, in_place)``."""
    if is_transform(answer):
        return answer, frozenset(producer_aggs)
    return None, frozenset()


def _synthesize_local_regroup(
    *, ctx: "_LocalRegroupContext", phase: Literal["row", "combined"], pks: Grain,
    windowed: bool, aggs: List[ValueKey], order_fn: Callable[[Grain], List[ValueKey]],
    alias_map: Dict[ValueKey, str], grain_names: Dict[ValueKey, str],
) -> RegroupAttachPlan:
    """One host-rooted producer for a group of local roots at one grain."""
    prebound, bundle, scope = ctx.prebound, ctx.bundle, ctx.scope
    producer_dataset, mapping = ctx.producer_dataset, ctx.mapping
    masks = ctx.masks_at(phase)
    inherited = masks.filters
    pks = _prune_functionally_determined_grain(pks)
    # A transform producer evaluates its operand whole, re-aggregations included; its partition keys are its grain's.
    own = {a: _operand_whole(a, originals=ctx.reagg_originals) for a in aggs}
    # A row-restricted group shares one condition: the producer aggregates the unfiltered keys over its rows.
    condition, unfiltered = _group_row_restriction(aggs)
    if condition is not None:
        inherited = [*inherited, row_restriction_from_key(condition)]
    unfiltered = {**{a: own[a] for a in aggs if own[a] != a}, **unfiltered}
    producer_alias = {unfiltered.get(k, k): v for k, v in alias_map.items()}
    producer_aggs, canonical_of = _canonical_producer_aggs([unfiltered.get(a, a) for a in aggs])
    canonical_of = {a: canonical_of[unfiltered.get(a, a)] for a in aggs}
    if producer_dataset is not None:
        judged = _judged_as_masked(producer_aggs, condition=condition)
        _assert_local_regroup_safe(
            producer_aggs=list(judged), producer_dataset=producer_dataset, bundle=bundle,
            active_td=prebound.main_time_key if windowed else None,
            alias_map={j: producer_alias[a] for j, a in judged.items() if a in producer_alias},
            display=functools.partial(_query_dim_display, prebound),
        )
    witness = _anchor_witness(aggs[0], ctx=ctx)
    producer_prebound, ordered_pks, at_grain = _regroup_producer_prebound(
        pks=order_fn(pks), aggs=[*producer_aggs, *([witness] if witness is not None else [])],
        typing=_typing(
            scope=DatasetScope(population=producer_dataset), bundle=bundle, producer_registry=ctx.producer_registry,
        ),
        inherited=inherited,
        public_alias_by_agg=producer_alias,
        explicit_types={} if phase != "combined" else {
            **{
                unfiltered.get(dm.bound.value_key, dm.bound.value_key): dm.datatype
                for dm in prebound.declared_metrics if dm.type_is_explicit and dm.datatype is not None
            },
            **{unfiltered.get(v, v): c.data_type for v, c in _uniform_coercions(prebound).items()},
        },
        grain_name_by_key=grain_names,
        window_td_key=_producer_window_td(prebound, windowed=windowed, root=aggs[0], pks=pks),
        # An attached windowed inner resolves its axis from the producer; never a grain member of it.
        active_td_key=prebound.main_time_key if any(
            window_kwarg_of(k) is not None for a in aggs for k in walk_value_keys(a)) else None,
        mode_policy=prebound.mode_policy,
        ranking_candidates=prebound.ranking_candidates,
    )
    decision = _kernel_decision(answer=producer_aggs[0], windowed=windowed)
    domain_of, in_place = _local_regroup_domain(own[aggs[0]], producer_aggs=[at_grain[a] for a in producer_aggs])
    producer_plan = compile_synthesized(
        prebound=producer_prebound,
        source_dataset=ctx.producer_source_dataset,
        bundle=bundle,
        scope=scope,
        stage_schemas=ctx.stage_schemas,
        producer_registry=ctx.producer_registry,
        population=ctx.population_at(phase),
        kernel_answer=_kernel_answer(decision),
        domain_of=domain_of,
        in_place=in_place,
    )
    answers = [
        (agg, _recorded_answer_slot(producer_plan, at_grain[canonical_of[agg]]), _empty_value(agg, bundle=bundle))
        for agg in aggs
    ]
    join_pairs = _local_regroup_join_pairs(producer_plan=producer_plan, ordered_pks=ordered_pks, mapping=mapping)
    attach_kwargs = _local_regroup_kernel(
        decision, producer_plan=producer_plan, bundle=bundle,
        ranking_candidates=producer_prebound.ranking_candidates,
    )
    if condition is not None:
        attach_kwargs = _with_population_endpoints(attach_kwargs, ctx=ctx, masks=masks, ordered_pks=ordered_pks)
    return _minted(RegroupAttachPlan(
        producer_plan=producer_plan,
        alias_hint=(
            (canonical_aggregate_alias(aggs[0], profile="stage_expression")
             if isinstance(aggs[0], AggregateKey) else None)
            or getattr(aggs[0], "agg", None)
            or getattr(aggs[0], "op", None)
            or "regroup"
        ),
        attach_phase=phase,
        join_pairs=join_pairs,
        partition_display=[_regroup_grain_name(pk) for pk in ordered_pks],
        # A population semi-join inherited into this producer reports each of
        # the producer's own public metrics, not its stage alias; an aggregate
        # selected under two names warns only the first.
        population_semi_join_metrics=(
            [alias_map[a] for a in aggs
             if isinstance(a, AggregateKey) and a in alias_map]
            if producer_plan.semi_join_filters else []
        ),
        **attach_kwargs,
    ), answers=answers, producer_registry=ctx.producer_registry, typing=_typing(scope=scope, bundle=bundle,
                                                                                producer_registry=ctx.producer_registry))



def _rewrite_regrouped_prebound(
    prebound: PreboundQuery, *, mapping: Mapping[ValueKey, ValueKey],
    combined_mapping: Mapping[ValueKey, ValueKey], rebuilt: Dict[ValueKey, ValueKey],
    filter_typings: Sequence[ConjunctTyping],
) -> PreboundQuery:
    """Every root replaced by its attached value at its position's phase: a field position takes the full (row)
    mapping, a measure position the combined one plus each dimension value's own substitution; ``rebuilt`` records
    each aggregate rebuilt."""
    metric_dims = position_classes(prebound.declared_metrics, grain=prebound.grain_keys).dim_keys
    dim_values: Dict[ValueKey, ValueKey] = {}
    for d in metric_dims:
        sub = substitute_value_keys(d, mapping)
        if sub != d:
            dim_values[d] = sub
    by_phase = {"row": mapping, "combined": {**dim_values, **combined_mapping}}

    def law(p: ConsumerPosition) -> Callable[..., ValueKey]:
        phase = _answer_phase(p)
        answers = by_phase[phase]
        if phase == "row":
            return lambda *, key, **_: substitute_value_keys(key, answers, rebuilt=rebuilt)
        # A measure position reads each transform's keys at the plan's cells (Axiom 13).
        return lambda *, key, **_: _lowered_then_substituted(key, mapping=mapping, answers=answers, rebuilt=rebuilt)

    return _substitute_prebound(
        prebound, mapping, law=law, filter_positions=[_filter_position(ct) for ct in filter_typings],
    )


def _lowered_then_substituted(
    key: ValueKey, *, mapping: Mapping[ValueKey, ValueKey], answers: Mapping[ValueKey, ValueKey],
    rebuilt: Dict[ValueKey, ValueKey],
) -> ValueKey:
    """A measure position's key: its coordinates lowered, then its roots substituted; ``rebuilt`` records each
    aggregate's old → final key."""
    lowering: Dict[ValueKey, ValueKey] = {}
    substituting: Dict[ValueKey, ValueKey] = {}
    out = substitute_value_keys(_carried_keys_lowered(key, mapping=mapping, rebuilt=lowering), answers,
                                rebuilt=substituting)
    for old, new in lowering.items():
        rebuilt[old] = substituting.get(new, new)
    for old, new in substituting.items():
        rebuilt.setdefault(old, new)
    return out


def _carried_keys_lowered(
    key: ValueKey, *, mapping: Mapping[ValueKey, ValueKey], rebuilt: Optional[Dict[ValueKey, ValueKey]] = None,
) -> ValueKey:
    """``key`` with each coordinate (:func:`child_edges`) read at the plan's cells: by the row substitution (Axiom
    13); an aggregate's interior is its producer's, save an aggregation over attached cells, whose grain and operand
    coordinates are read alike. ``rebuilt`` records each aggregate rebuilt, old → new."""
    if not mapping or not isinstance(key, VALUE_KEY_TYPES) or (
            isinstance(key, AggregateKey) and not is_attached_source(key.source)):
        return key
    produced: Dict[ValueKey, ValueKey] = {k: v for k, v in mapping.items() if isinstance(k, (AggregateKey, TransformKey))}

    def lowered(c: ValueKey, role: EdgeRole) -> ValueKey:
        coordinate = role is EdgeRole.COORDINATE
        if not isinstance(key, AggregateKey):
            return substitute_value_keys(c, mapping) if coordinate else _carried_keys_lowered(
                c, mapping=mapping, rebuilt=rebuilt)
        # Inside an aggregate, its grain and its attached operand's coordinates read their aggregates' row answers.
        if coordinate:
            return substitute_value_keys(c, produced)
        return _carried_keys_lowered(c, mapping=produced, rebuilt=rebuilt) if isinstance(c, AttachedKey) else c

    out = map_child_edges(key, lowered)
    if rebuilt is not None and out is not key and isinstance(key, AggregateKey):
        rebuilt[key] = out
    return out


def _cell_read_slots(*, roots: Sequence[ValueKey], registry: ValueRegistry, grain: Sequence[SlotId]) -> List[SlotId]:
    """The row slots a transform reads at the plan's cells that no grain slot names: carried, never grouped
    (semantics Axiom 13)."""
    out: List[SlotId] = []
    for root in roots:
        for k in walk_value_keys(root):
            for key in cell_read_keys(k):
                sid = registry.find_by_key(key)
                if sid is not None and sid not in grain and sid not in out and registry.get(sid).phase is Phase.ROW:
                    out.append(sid)
    return out


def _carry_attach_keys(
    attach: RegroupAttachPlan, *, registry: ValueRegistry, grain: Sequence[SlotId], carried: List[SlotId],
) -> RegroupAttachPlan:
    """``attach`` joined back on each key as the reader evaluates it at its cells (semantics Axiom 13): a member no
    grain slot names is carried by the reader (appended to ``carried``) and by the producer, which reads it per row,
    one matching value each (Axiom 4)."""
    producer_carried: List[SlotId] = []
    pairs = []
    for member, producer_sid in attach.join_pairs:
        reader = registry.find_by_key(member)
        if reader is None:
            # Read in the reader's coordinates: an anchor is a spelling of its path.
            member = unanchored_leaves(member)
            reader = ProjectionPlanner.intern_hidden(registry, member, position=ReadPosition.PER_ROW)
        if reader not in grain:
            if reader not in carried:
                carried.append(reader)
            producer_carried.append(producer_sid)
        pairs.append((member, producer_sid))
    if pairs == list(attach.join_pairs) and not producer_carried:
        return attach
    producer = attach.producer_plan
    return attach.model_copy(update={"join_pairs": pairs, "producer_plan": producer.model_copy(
        update={"carried": [*producer.carried, *producer_carried]})})


class _Regrouped(BaseModel):
    """A plan with its producer roots read as attached values: the rewritten prebound, its attaches, the homes
    every rebuilt aggregate carries, and the final keys of the roots routed inline."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    prebound: PreboundQuery
    attaches: List[RegroupAttachPlan]
    homes: AggregateHomes
    inline: FrozenSet[ValueKey] = frozenset()


def _rebuilt_keys(keys: Iterable[ValueKey], rebuilt: Mapping[ValueKey, ValueKey]) -> FrozenSet[ValueKey]:
    return frozenset(rebuilt.get(k, k) for k in keys)


def _plan_regroups(
    *,
    prebound: PreboundQuery,
    filter_typings: Sequence[ConjunctTyping],
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema],
    producer_source_dataset: Optional[str],
    producer_registry: ProducerRegistry,
    dispositions: Sequence[RootDisposition],
    nests: Callable[[ValueKey, str], bool],
    homes: AggregateHomes,
    population: Population,
    own_window_cells: bool = False,
    evaluation: _EvaluationRows = _EvaluationRows(),
) -> _Regrouped:
    """Group the discovered roots and desugar them into producer stages read as attached values (row attach at base
    FROM, combined at the combined SELECT), then attach every attached value the plan reads at a phase no producer
    of its own answers it (decision 10). ``own_window_cells``: a windowed cross-dataset producer evaluates over its
    own cells, never the population's."""
    regrouped = _desugar_regroups(
        prebound=prebound, filter_typings=filter_typings, scope=scope, bundle=bundle, stage_schemas=stage_schemas,
        producer_source_dataset=producer_source_dataset, producer_registry=producer_registry,
        dispositions=dispositions, nests=nests, homes=homes, population=population, own_window_cells=own_window_cells,
        evaluation=evaluation,
    )
    table = producer_registry.attaches
    reads = _attached_reads(regrouped.prebound, filter_typings=filter_typings)
    own = {(sub.placeholder, a.attach_phase) for a in regrouped.attaches for sub in a.substitutions}
    groups: Dict[Tuple[int, str, tuple], List[AttachedKey]] = {}
    for key, phase in reads:
        if (key, phase) not in own:
            groups.setdefault((table.group_of(key), phase, key.on), []).append(key)
    attaches = [*regrouped.attaches, *(table.edge(keys, phase=phase) for (_, phase, _), keys in groups.items())]
    answers = {k.attach: _answer_slot(table.template(k), k) for k, _ in reads}
    _assert_attached_reads_planned(
        reads=[*dict.fromkeys((k, _ATTACH_PHASE[p]) for k, p in reads)],
        edges=[edge for a in attaches if a.attach_phase in _ATTACH_PHASE for edge in dict.fromkeys(
            (sub.placeholder, _ATTACH_PHASE[a.attach_phase]) for sub in a.substitutions
            if isinstance(sub.placeholder, AttachedKey))],
        producer_grains={k.attach: {sid for _, sid in table.template(k).join_pairs} for k, _ in reads},
        producer_slots={k.attach: _slot_ids(table.template(k).producer_plan) for k, _ in reads},
        answer_slots={a: sid for a, sid in answers.items() if sid is not None},
        resolves=_member_resolves(scope=scope, bundle=bundle, drives=frozenset(
            k for k, _ in reads if table.template(k).drives)),
    )
    return regrouped.model_copy(update={"attaches": attaches})


_ATTACH_PHASE: Mapping[str, Phase] = MappingProxyType({"row": Phase.ROW, "combined": Phase.AGGREGATE})


def _mask_position(typing: MaskTyping) -> ReadPosition:
    """Where a filter of ``typing`` reads its values."""
    return ReadPosition.AFTER_AGGREGATION if typing == MaskTyping.METRIC else ReadPosition.PER_ROW


def _attached_reads(prebound: PreboundQuery, *, filter_typings: Sequence[ConjunctTyping]) -> List[Tuple[AttachedKey, str]]:
    """Every attached value ``prebound`` reads with its reading phase: per row in a dimension, a row filter or an
    inline aggregate's interior, at the combined SELECT elsewhere (a dimension's own value read from its column);
    an attached value's grain members join it per row."""
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    dims = frozenset(prebound.grain_keys)
    out: Dict[Tuple[AttachedKey, str], None] = {}
    roots = [
        *((dm.bound.value_key, "row" if i < n_grain else "combined") for i, dm in enumerate(prebound.declared_metrics)),
        *((bf.value_key, "combined" if ct.typing == MaskTyping.METRIC else "row")
          for bf, ct in zip(prebound.bound_filters, filter_typings)),
        *((sp.bound.value_key, "combined") for sp in prebound.order_specs),
    ]
    for key, phase in roots:
        _walk_attached_reads(key, phase=phase, dims=dims, out=out)
    return list(out)


def _walk_attached_reads(
    k: ValueKey, *, phase: str, dims: FrozenSet[ValueKey], out: Dict[Tuple[AttachedKey, str], None],
) -> None:
    if phase == "combined" and k in dims:
        return
    if isinstance(k, AttachedKey):
        out.setdefault((k, phase), None)
    for c, role in child_edges(k):
        _walk_attached_reads(c, phase="row" if role.row_phase else phase, dims=dims, out=out)


def _slot_ids(plan: PlannedQuery) -> FrozenSet[SlotId]:
    return frozenset(s.id for s in plan.slots)


def _answer_slot(template: RegroupAttachPlan, key: AttachedKey) -> Optional[SlotId]:
    return next((sub.producer_slot_id for sub in template.substitutions
                 if isinstance(sub.placeholder, AttachedKey) and sub.placeholder.attach == key.attach), None)


def _member_resolves(
    *, scope: DatasetScope, bundle: ResolvedSourceBundle, drives: FrozenSet[AttachedKey],
) -> Callable[[ValueKey], bool]:
    """Whether a grain member resolves in a plan: each field it reads lies on a relationship path of its host; a
    driving operand's members are never joined."""
    host = scope.population

    def resolves(member: ValueKey) -> bool:
        if host is None or any(member in k.members for k in drives):
            return True
        return all(
            walk_key_path(dataset=host, path=key_host_path(r), bundle=bundle) is not None
            for r in walk_value_keys(member) if isinstance(r, (FieldKey, FieldSqlKey))
        )

    return resolves


def _desugar_regroups(  # NOSONAR(S3776) — the regroup desugar body: re-aggregations, then local and target-rooted producers, each read as an attached value.
    *,
    prebound: PreboundQuery,
    filter_typings: Sequence[ConjunctTyping],
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema],
    producer_source_dataset: Optional[str],
    producer_registry: ProducerRegistry,
    dispositions: Sequence[RootDisposition],
    nests: Callable[[ValueKey, str], bool],
    homes: AggregateHomes,
    population: Population,
    own_window_cells: bool = False,
    evaluation: _EvaluationRows = _EvaluationRows(),
) -> _Regrouped:
    producer_dataset = scope.population
    original, original_homes = prebound, homes
    # Re-aggregations from their original keys (typed against the unsubstituted dimensions): a row one first, as every
    # other root may read it; a combined one once the row producers its inherited field masks read are minted.
    reagg_routed = _group_routed_roots(dispositions, reagg_mapping=_PhasedAnswers(), nests=nests)
    answers = _PhasedAnswers()

    def _synthesize_reaggs(routed_reaggs: _RoutedRoots, *, masks: Optional[_PopulationMasks] = None,
                           at: Population = population,
                           known: Optional[Mapping[ValueKey, ValueKey]] = None) -> List[RegroupAttachPlan]:
        """``known``: the answers minted at earlier phases its join keys read, by default the row re-aggregations'."""
        if not (routed_reaggs.row_reagg or routed_reaggs.combined_reagg):
            return []
        assert producer_dataset is not None
        context = _synthesis_context(
            prebound=original, filter_typings=filter_typings, scope=scope, bundle=bundle,
            stage_schemas=stage_schemas, homes=original_homes, population=at, own_window_cells=own_window_cells,
        ).model_copy(update={"evaluation": evaluation})
        out = _synthesize_reaggregations(
            routed_reaggs, context=context if masks is None else context.model_copy(update={"masks": masks}),
            producer_registry=producer_registry, population=at,
            known=answers.at("row") if known is None else known,
        )
        for a in out:
            phased = answers.row if a.attach_phase == "row" else answers.combined
            for sub in a.substitutions:
                assert phased.setdefault(sub.original_key, sub.placeholder) == sub.placeholder, (
                    f"re-aggregation {sub.original_key!r} answered by two attached values at one phase")
        return out

    original_inline = frozenset(d.root for d in dispositions if d.routing == "inline")

    def _substituted(
        reaggs: Iterable[ValueKey],
    ) -> Tuple[PreboundQuery, AggregateHomes, _PhasedAnswers, FrozenSet[ValueKey]]:
        """The query with ``reaggs`` read through their attached values, and its inline roots' keys."""
        reagg_mapping = answers.restricted(
            {d.root for d in dispositions if d.routing == "reaggregation"} & set(reaggs))
        if not (reagg_mapping.row or reagg_mapping.combined):
            return original, original_homes, reagg_mapping, original_inline
        rebuilt: Dict[ValueKey, ValueKey] = {}
        out = _substitute_reaggregations(original, reagg_mapping, filter_typings=filter_typings, rebuilt=rebuilt)
        return (out, original_homes.carried(rebuilt) if rebuilt else original_homes, reagg_mapping,
                _rebuilt_keys(original_inline, rebuilt))

    row_reagg_attaches = _synthesize_reaggs(reagg_routed.model_copy(update={"combined_reagg": []}))
    prebound, homes, reagg_mapping, inline = _substituted(reagg_routed.row_reagg)
    routed = _group_routed_roots(dispositions, reagg_mapping=reagg_mapping, nests=nests)
    ctx = _LocalRegroupContext(
        prebound=prebound, bundle=bundle, scope=scope, stage_schemas=stage_schemas,
        producer_source_dataset=producer_source_dataset, producer_registry=producer_registry,
        population=population, producer_dataset=producer_dataset,
        mapping={c: answers.at("row")[c] for c in routed.row_reagg},
        masks=_population_masks(prebound, filter_typings, phase="row"),
        metric_masks=_population_masks(prebound, filter_typings, phase="combined"),
        reagg_originals=reagg_mapping.originals,
    )
    mapping = ctx.mapping  # the context's own copy, grown as each producer's answers are minted
    units_of = functools.partial(
        _main_synthesis_units, filter_typings=filter_typings, scope=scope, bundle=bundle, stage_schemas=stage_schemas,
        population=population, own_window_cells=own_window_cells, producer_registry=producer_registry,
    )
    row_units = units_of(ctx=ctx, routed=routed, homes=homes, phase="row")
    synthesized = dict(zip((rank for rank, _ in row_units), _synthesized_in_dependency_order(
        [u for _, u in row_units], mapping=mapping)))
    combined_reagg_attaches: List[RegroupAttachPlan] = []
    if reagg_routed.combined_reagg:
        combined_reagg_attaches = _synthesize_reaggs(
            reagg_routed.model_copy(update={"row_reagg": []}), masks=ctx.masks_at("combined"),
            at=ctx.population_at("combined"), known={**answers.at("row"), **mapping},
        )
        prebound, homes, reagg_mapping, inline = _substituted([*reagg_routed.row_reagg, *reagg_routed.combined_reagg])
        routed = _group_routed_roots(dispositions, reagg_mapping=reagg_mapping, nests=nests)
        ctx = ctx.model_copy(update={"prebound": prebound, "reagg_originals": reagg_mapping.originals})
    combined_units = units_of(ctx=ctx, routed=routed, homes=homes, phase="combined")
    synthesized.update(zip((rank for rank, _ in combined_units), _synthesized_in_dependency_order(
        [u for _, u in combined_units], mapping=mapping)))
    reagg_attaches = [*combined_reagg_attaches, *row_reagg_attaches]
    combined_aggs, cm_combined = routed.combined_local, routed.combined_target
    mixed_inline_inner = routed.inline_inputs
    attaches: List[RegroupAttachPlan] = []
    if synthesized:
        _check_inline_params_determined(dispositions=dispositions, context=_synthesis_context(
            prebound=prebound, filter_typings=filter_typings, scope=scope, bundle=bundle,
            stage_schemas=stage_schemas, homes=homes, population=population, own_window_cells=own_window_cells,
        ))
        attaches = _one_edge_per_answer([synthesized[rank] for rank in sorted(synthesized)])
    attaches = [_lowered_coordinates(a, mapping=mapping) for a in [*attaches, *reagg_attaches]]
    if not attaches:
        return _Regrouped(prebound=prebound, attaches=[], homes=homes, inline=inline)

    # The ROW substitution applies ONLY to computed DIMENSIONS; a non-dim metric
    # keeps query-grain (its inners desugar to COMBINED attached values) — EXCEPT a
    # mixed-source metric's inline inner constituents, which row-attach and so
    # must reach the metric too.
    combined_answers = {
        sub.original_key: sub.placeholder for a in attaches if a.attach_phase == "combined" for sub in a.substitutions
    }
    combined_mapping: Dict[ValueKey, ValueKey] = {
        **{agg: combined_answers.get(agg, mapping[agg]) for agg in (*combined_aggs, *cm_combined)},
        **{agg: mapping[agg] for agg in mixed_inline_inner},
    }
    # A uniform coercion's producer answers it cast: its reader reads the answer as is.
    combined_mapping.update({
        coercion: combined_mapping[v] for v, coercion in _uniform_coercions(prebound).items() if v in combined_mapping
    })
    rebuilt = {}
    rewritten = _rewrite_regrouped_prebound(
        prebound, mapping=mapping, combined_mapping=combined_mapping, rebuilt=rebuilt, filter_typings=filter_typings,
    )
    return _Regrouped(prebound=rewritten, attaches=attaches, homes=homes.carried(rebuilt) if rebuilt else homes,
                      inline=_rebuilt_keys(inline, rebuilt))


#: Where each kind of producer's attach sits among a plan's attaches: local row, local combined, cross-dataset
#: combined, cross-dataset row.
_UNIT_RANK = {("local", "row"): 0, ("local", "combined"): 1, ("target", "combined"): 2, ("target", "row"): 3}


def _main_synthesis_units(
    *, ctx: "_LocalRegroupContext", routed: "_RoutedRoots", homes: AggregateHomes, phase: Literal["row", "combined"],
    filter_typings: Sequence[ConjunctTyping], scope: DatasetScope, bundle: ResolvedSourceBundle,
    stage_schemas: Dict[str, StageSchema], population: Population, own_window_cells: bool,
    producer_registry: ProducerRegistry,
) -> List[Tuple[Tuple[int, int], _SynthesisUnit]]:
    """The local and cross-dataset producers of ``phase``, each ranked by where its attach sits in the plan."""
    prebound, mapping = ctx.prebound, ctx.mapping
    dim_dms, td_dms, _ = partition_declared_metrics(
        declared_metrics=prebound.declared_metrics, n_dims=prebound.n_dims, n_time_dimensions=prebound.n_time_dimensions,
    )
    projected_dim_keys, projected_td_keys = prebound.dimension_keys, prebound.time_dimension_keys
    local, target = (routed.row_local, routed.row_target) if phase == "row" else (routed.combined_local,
                                                                                 routed.combined_target)
    # A combined producer keeps the consumer's dimension order (row producers use the alphabetical default) and names
    # its grain by the consumer's dimension name (a month td is ``ordered_at``, not ``ordered_at_month``).
    consumer_order = {k: idx for idx, k in enumerate(prebound.grain_keys)}
    grain_names = {} if phase == "row" else {
        dm.bound.value_key: dm.declared_name for dm in [*dim_dms, *td_dms] if dm.declared_name is not None
    }

    def _combined_order(pks: Grain) -> List[ValueKey]:
        return sorted(pks, key=lambda k: consumer_order.get(k, len(consumer_order)))

    masks = [] if phase == "row" else [bf.value_key for bf in ctx.metric_masks.filters]
    alias_map = {} if phase == "row" else routed.public_alias
    out: List[Tuple[Tuple[int, int], _SynthesisUnit]] = [
        ((_UNIT_RANK["local", phase], i), _SynthesisUnit(
            roots=list(aggs), grain=list(pks), masks=masks, synthesize=functools.partial(
                _synthesize_local_regroup, ctx=ctx, phase=phase, pks=pks, windowed=windowed, aggs=aggs,
                order_fn=_regroup_partition_order if phase == "row" else _combined_order, alias_map=alias_map,
                grain_names=grain_names,
            )))
        for i, (pks, windowed, aggs) in enumerate(_local_regroup_groups(
            local, projected_dim_keys=projected_dim_keys, projected_td_keys=projected_td_keys,
            active_bucket=prebound.main_time_key,
            crossing=crossing_local_root_predicate(scope=scope, bundle=bundle, homes=homes),
        ))
    ]
    if not target:
        return out
    # One target-rooted producer per distinct cross-dataset aggregate; roles share one producer + attached value.
    synthesis_context = _synthesis_context(
        prebound=prebound, filter_typings=filter_typings, scope=scope, bundle=bundle, stage_schemas=stage_schemas,
        homes=homes, population=population, own_window_cells=own_window_cells,
    )
    for i, agg in enumerate(target):
        assert isinstance(agg, AggregateKey)  # target-rooted roots are aggregates
        out.append(((_UNIT_RANK["target", phase], i), _SynthesisUnit(
            roots=[agg], masks=masks,
            grain=list(agg.partition_keys if agg.partition_keys is not None
                       else [*projected_dim_keys, *projected_td_keys]),
            synthesize=functools.partial(
                _synthesize_cross_dataset_at_phase, agg=agg, attach_phase=phase,
                public_alias=routed.public_alias.get(agg), context=synthesis_context,
                metric_masks=ctx.metric_masks, declared_type=routed.declared_type.get(agg),
                producer_registry=producer_registry, mapping=mapping,
            ),
        )))
    return out


def _synthesize_cross_dataset_at_phase(
    *, attach_phase: Literal["row", "combined"], context: "_ProducerSynthesisContext",
    metric_masks: _PopulationMasks, mapping: Mapping[ValueKey, ValueKey], **kwargs: Any,
) -> RegroupAttachPlan:
    """A cross-dataset producer inheriting its position's masks: a measure-position one reads every field mask."""
    if attach_phase == "combined":
        context = context.model_copy(update={"masks": metric_masks.substituted(mapping)})
    return _synthesize_cross_dataset_producer(attach_phase=attach_phase, context=context, mapping=mapping, **kwargs)


class _SynthesisUnit(BaseModel):
    """One producer to synthesize: the roots it answers, the grain it joins on, and its synthesis."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    roots: List[ValueKey]
    grain: List[ValueKey]
    synthesize: Callable[[], RegroupAttachPlan]
    #: The field masks it inherits, read through other units' attached values.
    masks: List[ValueKey] = Field(default_factory=list)


def _synthesized_in_dependency_order(
    units: Sequence[_SynthesisUnit], *, mapping: Dict[ValueKey, ValueKey],
) -> List[RegroupAttachPlan]:
    """Each unit's attach, in ``units`` order; a unit whose grain or inherited masks embed another unit's root is
    synthesized once that root's attached value is in ``mapping`` (its join reads it)."""
    roots = {r for u in units for r in u.roots}
    needs = [
        {k for g in [*u.grain, *u.masks] for k in walk_value_keys(g) if k in roots and k not in u.roots}
        for u in units
    ]
    out: Dict[int, RegroupAttachPlan] = {}
    while len(out) < len(units):
        ready = [i for i in range(len(units)) if i not in out and needs[i] <= mapping.keys()]
        assert ready, "producer synthesis dependencies form a cycle"
        for i in ready:
            out[i] = units[i].synthesize()
            for sub in out[i].substitutions:
                # A root answered at both phases reads its row answer wherever a row is read.
                if out[i].attach_phase == "row" or sub.original_key not in mapping:
                    mapping[sub.original_key] = sub.placeholder
    return [out[i] for i in range(len(units))]


def _lowered_coordinates(attach: RegroupAttachPlan, *, mapping: Mapping[ValueKey, ValueKey]) -> RegroupAttachPlan:
    """``attach`` joined on its members as its reader evaluates them: each lowered by the reader's row substitution."""
    pairs = [(substitute_value_keys(m, mapping), sid) for m, sid in attach.join_pairs]
    subs = [sub.model_copy(update={"placeholder": substitute_value_keys(sub.placeholder, mapping)})
            for sub in attach.substitutions]
    if pairs == list(attach.join_pairs) and subs == list(attach.substitutions):
        return attach
    return attach.model_copy(update={"join_pairs": pairs, "substitutions": subs})


def _one_edge_per_answer(attaches: Sequence[RegroupAttachPlan]) -> List[RegroupAttachPlan]:
    """``attaches`` with each one answering only values an earlier one attaches at its phase folded into it: two
    roots one interned answer computes (two spellings of one aggregate) join it once."""
    out: List[RegroupAttachPlan] = []
    for a in attaches:
        keys = {sub.placeholder for sub in a.substitutions}
        host = next((i for i, b in enumerate(out) if b.attach_phase == a.attach_phase and keys and all(
            isinstance(k, AttachedKey) for k in keys) and keys <= {sub.placeholder for sub in b.substitutions}), None)
        if host is None:
            out.append(a)
        else:
            out[host] = out[host].model_copy(update={"substitutions": [*out[host].substitutions, *a.substitutions]})
    return out


def _synthesis_context(
    *, prebound: PreboundQuery, filter_typings: Sequence[ConjunctTyping], scope: DatasetScope,
    bundle: ResolvedSourceBundle, stage_schemas: Dict[str, StageSchema], homes: AggregateHomes,
    population: Population, own_window_cells: bool,
) -> "_ProducerSynthesisContext":
    """What every dataset-rooted producer of ``prebound`` synthesizes against: its dimensions, masks and homes."""
    host = scope.population
    assert host is not None
    return _ProducerSynthesisContext(
        prebound=prebound, bundle=bundle, host_dataset=host, datasets_by_name=bundle.datasets_by_name,
        projected_dim_keys=prebound.dimension_keys,
        projected_td_keys=prebound.time_dimension_keys,
        masks=_population_masks(prebound, filter_typings, phase="row"), scope=scope,
        stage_schemas=stage_schemas, homes=homes,
        population=population, own_window_cells=own_window_cells,
    )


def _synthesize_reaggregations(
    routed: "_RoutedRoots", *, context: "_ProducerSynthesisContext", producer_registry: ProducerRegistry,
    population: Population, known: Mapping[ValueKey, ValueKey] = MappingProxyType({}),
) -> List[RegroupAttachPlan]:
    """One producer-over-producer per re-aggregation, attached once per phase (``known``: those minted already). A
    row-phase one is synthesized at its own declared grain (never widened to the query dimensions) and broadcast per
    partition onto the base rows; a first / last's operand keeps the query's grain, its pick coarsening it (semantics
    Axiom 5)."""
    keys: Dict[ValueKey, ValueKey] = dict(known)
    query_grain = [*context.projected_dim_keys, *context.projected_td_keys]
    units = [
        _SynthesisUnit(
            roots=[root], grain=list(root.partition_keys if root.partition_keys is not None else query_grain),
            synthesize=functools.partial(
                _synthesize_reaggregation_producer,
                root=root, attach_phase="combined", public_alias=routed.public_alias.get(root), context=context,
                declared_type=routed.declared_type.get(root), producer_registry=producer_registry,
                population=population, mapping=keys,
            ),
        )
        for root in routed.combined_reagg
    ]
    for c in routed.row_reagg:
        c_grain = Grain.of(query_grain) if is_ranked_over_cells(c) else constituent_grain(
            c=c, projected_dim_keys=context.projected_dim_keys,
            projected_td_keys=context.projected_td_keys, active_bucket=context.prebound.main_time_key,
        )
        units.append(_SynthesisUnit(roots=[c], grain=list(c_grain), synthesize=functools.partial(
            _synthesize_reaggregation_producer,
            root=c, attach_phase="row", public_alias=routed.public_alias.get(_named_root(c)),
            context=context.model_copy(update={
                "projected_dim_keys": [k for k in c_grain if not isinstance(k, TimeTruncKey)],
                "projected_td_keys": [k for k in c_grain if isinstance(k, TimeTruncKey)],
            }),
            declared_type=routed.declared_type.get(_named_root(c)), producer_registry=producer_registry,
            population=population,
            population_semi_join_metrics=routed.constituent_consumers.get(c), mapping=keys,
        )))
    return _synthesized_in_dependency_order(units, mapping=keys)


def _named_root(c: AggregateKey) -> AggregateKey:
    """The root a constituent takes its name and type from: at its defaulted grain, the same aggregation unwritten."""
    return c.ungrained() if c.grain_defaulted else c


def _has_inline_population_aggregate(prebound: PreboundQuery, *, homes: AggregateHomes) -> bool:
    """A plain host-rooted aggregate survives inline over the population rows —
    every producer-bound term is a placeholder by now, so any real ``AggregateKey``
    with a host-local source, no partition_by, no window and not first/last computes
    directly over the (row-filtered) population. Scans projected metrics, ordering
    keys AND filters — an aggregate in a HAVING/combined predicate is inline over
    the population too, so a fanning row filter multiplies it just the same."""
    keys = [dm.bound.value_key for dm in prebound.declared_metrics]
    keys += [sp.bound.value_key for sp in prebound.order_specs]
    keys += [bf.value_key for bf in prebound.bound_filters]
    return any(
        isinstance(a, AggregateKey) and not homes.target_rooted(a)
        and a.locus != "host" and a.partition_keys is None
        and not is_kernel_requiring(a)
        for vk in keys for a in walk_value_keys(vk)
    )


def compile_synthesized(
    prebound: PreboundQuery,
    *,
    source_dataset: Optional[str],
    bundle: ResolvedSourceBundle,
    scope: DatasetScope,
    stage_schemas: Dict[str, StageSchema],
    population: Population,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]] = None,
    kernel_answer: Optional[AggregateKey] = None,
    domain_of: Optional[ValueKey] = None,
    in_place: AbstractSet[ValueKey] = frozenset(),
    row_supply: Optional[PlannedRowSupply] = None,
    evaluation: _EvaluationRows = _EvaluationRows(),
) -> PlannedQuery:
    """Elaborate a compiler-synthesized producer — its aggregates' homes relative to
    its OWN root (D3) — and compile it, reading its enclosing statement's attached values from
    ``producer_registry``; ``kernel_answer`` is the answer its kernel renders; ``in_place`` the answers whose cells
    are its rows; ``row_supply`` its own rows, else its host's; ``evaluation`` its degenerate re-aggregations' rows."""
    env = elaborate_synthesized(
        prebound, bundle=bundle, scope=scope, stage_schemas=stage_schemas,
        source_dataset=source_dataset,
    )
    context = ProducerContext(
        enclosing_grain=Grain.of(env.prebound.grain_keys),
        population=population,
        kernel_answer=kernel_answer,
        domain_of=domain_of,
        in_place=frozenset(in_place),
        row_supply=row_supply,
        evaluation=_EvaluationRows(operand=True) if domain_of is not None else evaluation,
    )
    routed = _route_producer(env, context=context, producer_registry=_statement_registry(producer_registry))
    plan = _emit_planned(routed)
    return plan.model_copy(update={"answer_slots": _answer_slots(prebound, routed.prebound, plan)})


def compile_stage(
    env: ElaboratedStage,
    *,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]] = None,
    attaches: Optional[AttachTable] = None,
) -> PlannedQuery:
    """Compile one user-authored stage, its attached values in ``attaches`` (its statement's): the once-per-stage
    steps (population disposal, redundant-partition strip, total routing) run here only."""
    registry = ProducerRegistry(attaches)
    registry.update(producer_registry or {})
    planned = _emit_planned(_route_top_level(env, producer_registry=registry))
    if attaches is None:  # standalone: its own registry is the statement's
        planned = planned.model_copy(update={"attached_types": registry.attaches.resolved()})
    return planned


def _host_level_windows(prebound: PreboundQuery, *, homes: AggregateHomes) -> Dict[WindowKey, bool]:
    """Each outermost query window the plan reads at its own rows, outside any aggregation homed elsewhere: whether
    only a dimension or an order key of a raw-row plan reads it."""
    out: Dict[WindowKey, bool] = {}

    def walk(k: ValueKey, *, plain: bool) -> None:
        if is_query_window(k):
            out[k] = out.get(k, True) and plain
        elif not (isinstance(k, AggregateKey) and homes.target_rooted(k)):
            for c in k.children():
                walk(c, plain=plain and not isinstance(k, AggregateKey))

    raw = prebound.distinct_dimension_values is False
    for dm in prebound.declared_metrics:
        walk(dm.bound.value_key, plain=raw and dm.is_dimension)
    for sp in prebound.order_specs:
        walk(sp.bound.value_key, plain=raw)
    for bf in prebound.bound_filters:
        walk(bf.value_key, plain=False)
    return out


class _WindowRows(BaseModel):
    """A query window anchor's rows: its dataset, the bundle rooted there, and the population's base-row masks as
    they restrict it (inline, and by association)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    home: InstanceOf[SlayerDataset]
    bundle: ResolvedSourceBundle
    inherited: List[BoundFilter]
    semi_joins: List[SemiJoinFilter]

    @property
    def keyless(self) -> bool:
        return self.home.list_of is None and not self.home.row_identity_key


def _window_rows(
    *, anchor: KeyPath, env: ElaboratedStage | ElaboratedProducer, masks: _PopulationMasks,
) -> _WindowRows:
    """The rows a query window anchored at ``anchor`` reads: those the population's base-row ``masks`` keep, each
    restricting the anchor as it restricts an aggregation homed there."""
    prebound, scope, bundle = env.prebound, env.scope, env.bundle
    host = scope.population
    assert host is not None
    anchored = walk_key_path(dataset=host, path=anchor, bundle=bundle)
    assert anchored is not None  # the binder resolved every anchor
    home = bundle.factor_free(anchored)
    datasets = {**bundle.datasets_by_name, host.name: host}
    met = product_anchors([bf.value_key for bf in masks.filters], home=home, host=host, datasets_by_name=datasets)
    if met:
        home = home.with_unrelated(home.unrelated_datasets | met)
    home_datasets = {**datasets, home.name: home}
    home_bundle = bundle.rerooted(home, replacing=[home] if met else [])
    base = _home_filters(masks.with_text, read=lambda key: home_reach(
        key, home=home, host=host, datasets_by_name=home_datasets, path=anchor,
        fanning=prebound.mode_policy.associates))
    inherited, semi_joins = _cross_dataset_inherited_filters(
        base_filters=base, target_path=(), root_dataset=home, datasets_by_name=home_datasets,
        host_name=home.name, host_dataset=home, bundle=home_bundle,
    )
    return _WindowRows(home=home, bundle=home_bundle, inherited=inherited, semi_joins=semi_joins)


class _WindowRouting(BaseModel):
    """A plan with its query windows routed: the rewritten prebound and homes, and the layer computing those over
    its keyless population."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    prebound: PreboundQuery
    homes: AggregateHomes
    layer: Optional[PopulationWindows] = None


def _with_window_producers(
    env: ElaboratedStage | ElaboratedProducer, *, producer_registry: ProducerRegistry,
) -> _WindowRouting:
    """The plan reading each query window that cannot run in place over its anchor's rows the plan's base-row filters
    keep: through a producer attached on the anchor's identity, or a layer beneath a keyless population
    (queries/window-functions)."""
    prebound, homes, scope = env.prebound, env.homes, env.scope
    plain = _host_level_windows(prebound, homes=homes)
    windows = list(plain)
    if not windows or scope.population is None:
        return _WindowRouting(prebound=prebound, homes=homes)
    masks = _population_masks(prebound, list(env.filter_typings), phase="row")
    mapping: Dict[ValueKey, ValueKey] = {}
    layer: Optional[PopulationWindows] = None
    for anchor in dict.fromkeys(w.anchor for w in windows):
        routed, anchor_layer = _route_anchor_windows(
            [w for w in windows if w.anchor == anchor], anchor=anchor, plain=plain, masks=masks, env=env,
            producer_registry=producer_registry)
        mapping.update(routed)
        layer = anchor_layer or layer
    return _substituted_windows(prebound, homes=homes, mapping=mapping, layer=layer)


def _route_anchor_windows(
    windows: Sequence[WindowKey], *, anchor: KeyPath, plain: Dict[WindowKey, bool], masks: _PopulationMasks,
    env: ElaboratedStage | ElaboratedProducer, producer_registry: ProducerRegistry,
) -> Tuple[Dict[ValueKey, ValueKey], Optional[PopulationWindows]]:
    """The answers of ``windows`` anchored at ``anchor``, and the layer computing those it places over the
    population."""
    rows = _window_rows(anchor=anchor, env=env, masks=masks)
    # Over the population, in a layer beneath the plan where only its rows read them, or it has no key.
    layered = [w for w in windows if not anchor and (rows.keyless or plain[w])]
    produced = [w for w in windows if w not in layered]
    mapping: Dict[ValueKey, ValueKey] = {}
    if produced:
        check_keyless_window_anchor(window=produced[0], dataset=rows.home.name, keyless=rows.keyless)
        attach = _window_producer(produced, anchor=anchor, rows=rows, env=env, producer_registry=producer_registry)
        mapping.update({sub.original_key: sub.placeholder for sub in attach.substitutions})
    if not layered:
        return mapping, None
    typing = _typing(scope=env.scope, bundle=env.bundle, producer_registry=producer_registry)
    assert env.scope.population is not None  # a layer sits beneath a population
    columns = layer_window_columns(len(layered), population=env.scope.population)
    layer = PopulationWindows(
        windows=tuple(PopulationWindow(key=w, column=c, datatype=typing.value_type(w)) for w, c in zip(layered, columns)),
        conjuncts=tuple(rows.inherited), semi_joins=tuple(rows.semi_joins),
    )
    mapping.update({w.key: FieldKey(leaf=w.column) for w in layer.windows})
    return mapping, layer


def _substituted_windows(
    prebound: PreboundQuery, *, homes: AggregateHomes, mapping: Dict[ValueKey, ValueKey],
    layer: Optional[PopulationWindows],
) -> _WindowRouting:
    """``prebound`` reading each routed query window through its answer in ``mapping``."""
    rebuilt: Dict[ValueKey, ValueKey] = {}

    def substitute(key: ValueKey) -> ValueKey:
        if key in mapping:
            return mapping[key]
        if isinstance(key, AggregateKey) and homes.target_rooted(key):
            return key
        new = key.map_children(substitute)
        if new is not key:
            rebuilt[key] = new
        return new

    substituted = _substitute_prebound(prebound, mapping, law=lambda _p: lambda *, key, mapping: substitute(key))
    homes = homes.carried(rebuilt) if rebuilt else homes
    order_specs, wraps = _wrapped_window_orders(substituted, answers=frozenset(mapping.values()))
    return _WindowRouting(prebound=substituted.model_copy(update={
        "ranking_candidates": tuple(substitute(k) for k in substituted.ranking_candidates),
        "order_specs": order_specs,
    }), homes=homes.model_copy(update={"by_key": {**homes.by_key, **wraps}}) if wraps else homes, layer=layer)


def _with_window_routing(
    env: ElaboratedStage | ElaboratedProducer, *, producer_registry: ProducerRegistry,
) -> Tuple[Any, Optional[PopulationWindows]]:
    """``env`` reading its query windows as routed; a layered keyless population carries its window columns."""
    routing = _with_window_producers(env, producer_registry=producer_registry)
    update: Dict[str, Any] = {"prebound": routing.prebound, "homes": routing.homes}
    if routing.layer is not None:
        assert env.scope.population is not None
        population = routing.layer.extended(env.scope.population, zone=env.bundle.time_zone)
        update["scope"] = env.scope.model_copy(update={"population": population})
        update["bundle"] = env.bundle.rerooted(population, replacing=[population])
    return env.model_copy(update=update), routing.layer


def _with_determined_reads(env: ElaboratedStage, *, producer_registry: ProducerRegistry) -> ElaboratedStage:
    """``env`` reading each non-dimension row leaf the query grain determines (Axiom 5) that a measure position
    reads outside an aggregation through an attached value joined after aggregation on the members pinning it: once
    per cell, NULL where the pinned row is absent (semantics Axioms 3.1, 5)."""
    prebound, scope, bundle = env.prebound, env.scope, env.bundle
    host = scope.population
    if host is None or prebound.distinct_dimension_values is False:
        return env
    dims = frozenset(prebound.grain_keys)
    grain = Grain.of(dims)
    witness = query_grain_witness(scope=scope, bundle=bundle)
    positions: List[ConsumerPosition] = [_filter_position(ct) for ct in env.filter_typings]
    roots = [
        *(dm.bound.value_key for dm in prebound.declared_metrics if not dm.is_dimension),
        *(bf.value_key for bf, p in zip(prebound.bound_filters, positions, strict=True)
          if _answer_phase(p) == "combined"),
        *(sp.bound.value_key for sp in prebound.order_specs),
    ]
    by_home: Dict[KeyPath, List[ValueKey]] = {}
    by_pin: Dict[Tuple[ValueKey, ...], List[ValueKey]] = {}
    for leaf in dict.fromkeys(k for r in roots for k in _row_leaves_outside_aggregates(key=r, dims=dims)):
        if witness(key=leaf, grain=grain) is not None:
            continue
        if not every_grain_determines(key=leaf, witness=witness):
            members = _pinning_members(leaf=leaf, grain_keys=prebound.grain_keys, witness=witness)
            by_pin.setdefault(members, []).append(leaf)
            continue
        path = key_host_path(leaf)
        at = next((path[:i] for i in range(len(path) + 1) if getattr(
            walk_key_path(dataset=host, path=path[:i], bundle=bundle), "singleton", False)), None)
        if at is not None:
            by_home.setdefault(at, []).append(leaf)
    if not by_home and not by_pin:
        return env
    mapping: Dict[ValueKey, ValueKey] = {}
    attaches = [
        *(_singleton_producer(leaves=leaves, at=at, env=env, producer_registry=producer_registry)
          for at, leaves in by_home.items()),
        *(_pinned_producer(leaf=leaf, members=members, env=env, producer_registry=producer_registry)
          for members, leaves in by_pin.items() for leaf in leaves),
    ]
    for attach in attaches:
        mapping.update({sub.original_key: sub.placeholder for sub in attach.substitutions})

    def law(p: ConsumerPosition) -> Callable[..., ValueKey]:
        if p == "dimension" or _answer_phase(p) == "row":
            return lambda *, key, **_: key
        return lambda *, key, **_: _substituted_outside_aggregates(key=key, mapping=mapping, dims=dims)

    return env.model_copy(update={"prebound": _substitute_prebound(
        prebound, mapping, law=law, filter_positions=positions)})


def _row_leaves_outside_aggregates(key: ValueKey, *, dims: FrozenSet[ValueKey]) -> Iterator[ValueKey]:
    """``key``'s outermost row leaves outside its aggregations, its dimension values and a transform's cell-read keys
    (semantics Axiom 11)."""
    if key in dims or isinstance(key, AggregateKey):
        return
    if is_row_leaf(key):
        yield key
        return
    machinery = cell_read_keys(key)
    for c in key.children():
        if c not in machinery:
            yield from _row_leaves_outside_aggregates(key=c, dims=dims)


def _pinning_members(leaf: ValueKey, *, grain_keys: Sequence[ValueKey], witness: GrainWitness) -> Tuple[ValueKey, ...]:
    """A minimal subset of ``grain_keys`` still determining ``leaf``, in grain order."""
    members = list(grain_keys)
    for m in grain_keys:
        rest = [k for k in members if k != m]
        if witness(key=leaf, grain=Grain.of(rest)) is None:
            members = rest
    return tuple(members)


def _pinned_producer(
    leaf: ValueKey, *, members: Sequence[ValueKey], env: ElaboratedStage, producer_registry: ProducerRegistry,
) -> RegroupAttachPlan:
    """A producer over the population's rows, no query field filter applied, grouping ``members`` with ``leaf``,
    attached after aggregation on ``members``; an untrusted pin reads NULL where a member tuple holds several values
    (Axiom 4)."""
    scope, bundle = env.scope, env.bundle
    host = scope.population
    assert host is not None
    typing = _typing(scope=scope, bundle=bundle, producer_registry=producer_registry)
    keys = [*members, leaf]
    names = producer_column_names(0, len(keys), home=host)
    producer_prebound = PreboundQuery(
        declared_metrics=[
            DeclaredMetric(bound=BoundExpr(value_key=k), declared_name=n, public_name=n, datatype=typing.value_type(k),
                           is_dimension=True)
            for k, n in zip(keys, names, strict=True)
        ],
        n_dims=len(names), mode_policy=env.prebound.mode_policy,
    )
    producer_plan = compile_synthesized(
        prebound=producer_prebound, source_dataset=host.name, bundle=bundle, scope=scope,
        stage_schemas=dict(env.stage_schemas), producer_registry=producer_registry,
        population=NoInheritedPopulation(reason="a determined read: the value its cell's members pin"),
    )
    slots = list(producer_plan.projection)
    kernel: ProducerKernel = PlainProducerKernel() if grain_pin_trusted(
        key=leaf, grain=Grain.of(members), host_dataset=host, bundle=bundle,
    ) else SingleValueProducerKernel(value_slot_ids=[slots[-1]])
    return _minted(RegroupAttachPlan(
        producer_plan=producer_plan, alias_hint=f"{host.name}_pinned", attach_phase="combined", determined_read=True,
        join_pairs=[(m, slots[i]) for i, m in enumerate(members)],
        partition_display=[_regroup_grain_name(m) for m in members], kernel=kernel,
    ), answers=[(leaf, slots[-1], None)], producer_registry=producer_registry, typing=typing)


def _substituted_outside_aggregates(
    key: ValueKey, *, mapping: Mapping[ValueKey, ValueKey], dims: FrozenSet[ValueKey],
) -> ValueKey:
    """``key`` with each row leaf of ``_row_leaves_outside_aggregates`` in ``mapping`` replaced."""
    if key in dims or isinstance(key, AggregateKey):
        return key
    if key in mapping:
        return mapping[key]
    machinery = cell_read_keys(key)
    return cast(ValueKey, key.map_children(
        lambda c: c if c in machinery else _substituted_outside_aggregates(key=c, mapping=mapping, dims=dims)))


def _singleton_producer(
    leaves: Sequence[ValueKey], *, at: KeyPath, env: ElaboratedStage, producer_registry: ProducerRegistry,
) -> RegroupAttachPlan:
    """A raw-row producer over the singleton at ``at`` reading ``leaves``, attached keyless after aggregation."""
    scope, bundle = env.scope, env.bundle
    assert scope.population is not None
    home = walk_key_path(dataset=scope.population, path=at, bundle=bundle)
    assert home is not None
    home_bundle = bundle.rerooted(home)
    local = [reroot_value_key(k, target_path=at) for k in leaves]
    typing = _typing(scope=DatasetScope(population=home), bundle=home_bundle, producer_registry=producer_registry)
    names = producer_column_names(0, len(local), home=home)
    producer_prebound = PreboundQuery(
        declared_metrics=[
            DeclaredMetric(bound=BoundExpr(value_key=k), declared_name=n, public_name=n, datatype=typing.value_type(k),
                           is_dimension=True)
            for k, n in zip(local, names, strict=True)
        ],
        n_dims=len(names), distinct_dimension_values=False, mode_policy=env.prebound.mode_policy,
    )
    producer_plan = compile_synthesized(
        prebound=producer_prebound, source_dataset=home.name, bundle=home_bundle,
        scope=DatasetScope(population=home), stage_schemas=dict(env.stage_schemas),
        producer_registry=producer_registry,
        population=NoInheritedPopulation(reason="a singleton's one row, read by every cell"),
    )
    slots = list(producer_plan.projection)
    return _minted(RegroupAttachPlan(
        producer_plan=producer_plan, alias_hint=f"{home.name}_row", attach_phase="combined", determined_read=True,
    ), answers=[(k, slots[i], None) for i, k in enumerate(leaves)], producer_registry=producer_registry,
        typing=_typing(scope=scope, bundle=bundle, producer_registry=producer_registry))


def _wrapped_window_orders(
    prebound: PreboundQuery, *, answers: FrozenSet[ValueKey],
) -> Tuple[List[OrderSpec], Dict[AggregateKey, AggregateHome]]:
    """A grouped plan's order keys reading a query window off its grain, each ordering its groups by the value's MIN
    (ascending) or MAX (descending), as a column's does; and the homes of those wraps."""
    grain = set(prebound.grain_keys)
    if prebound.distinct_dimension_values is False or not grain:
        return list(prebound.order_specs), {}
    specs: List[OrderSpec] = []
    wraps: Dict[AggregateKey, AggregateHome] = {}
    for sp in prebound.order_specs:
        key = sp.bound.value_key
        nodes = list(walk_value_keys(key))
        wrappable = isinstance(key, (FieldKey, AttachedKey, ArithmeticKey, ScalarCallKey, CastKey, InKey))
        if wrappable and key not in grain and any(k in answers for k in nodes) and not any(
                isinstance(k, AggregateKey) for k in nodes):
            wrap = AggregateKey(source=key, agg="min" if sp.direction == "asc" else "max", locus="host")
            wraps[wrap] = AggregateHome(kind="host")
            sp = sp.model_copy(update={"bound": BoundExpr(value_key=wrap)})
        specs.append(sp)
    return specs, wraps


def _window_producer(
    windows: Sequence[WindowKey], *, anchor: KeyPath, rows: _WindowRows,
    env: ElaboratedStage | ElaboratedProducer, producer_registry: ProducerRegistry,
) -> RegroupAttachPlan:
    """One raw-row producer over the keyed dataset at ``anchor``: its identity and ``windows``, over ``rows``."""
    prebound, scope, bundle = env.prebound, env.scope, env.bundle
    home, home_bundle, inherited, semi_joins = rows.home, rows.bundle, rows.inherited, rows.semi_joins
    identity = _identity_keys(home, bundle=home_bundle)
    local = [reroot_value_key(w.model_copy(update={"anchor": ()}), target_path=anchor) for w in windows]
    typing = _typing(scope=DatasetScope(population=home), bundle=home_bundle, producer_registry=producer_registry)
    names = producer_column_names(len(identity), len(local), home=home)
    filters = _producer_filters(inherited)
    producer_prebound = PreboundQuery(
        declared_metrics=[
            DeclaredMetric(bound=BoundExpr(value_key=k), declared_name=n, public_name=n, datatype=typing.value_type(k),
                           is_dimension=True)
            for k, n in zip([*identity, *local], names, strict=True)
        ],
        bound_filters=filters, bound_filter_texts=[None] * len(filters),
        n_dims=len(names), distinct_dimension_values=False, mode_policy=prebound.mode_policy,
    )
    producer_plan = compile_synthesized(
        prebound=producer_prebound, source_dataset=home.name, bundle=home_bundle,
        scope=DatasetScope(population=home), stage_schemas=dict(env.stage_schemas),
        producer_registry=producer_registry,
        population=NoInheritedPopulation(reason="a query window's rows: disposes the inherited filters itself"),
    )
    if semi_joins:
        producer_plan = _with_semi_joins(producer_plan, semi_joins, producer_registry=producer_registry)
    slots = list(producer_plan.projection)
    return _minted(RegroupAttachPlan(
        producer_plan=producer_plan,
        alias_hint=f"{home.name}_windows",
        attach_phase="row",
        join_pairs=[(_host_coordinates(k, target_path=anchor, root=home), slots[i]) for i, k in enumerate(identity)],
        partition_display=[_regroup_grain_name(k) for k in identity],
    ), answers=[(w, slots[len(identity) + i], None) for i, w in enumerate(windows)],
        producer_registry=producer_registry,
        typing=_typing(scope=scope, bundle=bundle, producer_registry=producer_registry))


def _statement_registry(producer_registry: Optional[Dict[Hashable, PlannedQuery]]) -> ProducerRegistry:
    """The statement's registry; a standalone producer compiles in its own."""
    if isinstance(producer_registry, ProducerRegistry):
        return producer_registry
    registry = ProducerRegistry()
    registry.update(producer_registry or {})
    return registry


class _Routed(BaseModel):
    """A routed stage: the substituted prebound, its attaches and the emission inputs."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    query: InstanceOf[SlayerQuery] | StrictQueryCarrier
    env: ElaboratedStage | ElaboratedProducer
    typed_prebound: PreboundQuery
    prebound: PreboundQuery
    attaches: List[RegroupAttachPlan]
    population: Population
    producer_registry: ProducerRegistry
    #: ``time_shift`` roots, each answered by a shifted producer.
    shift_candidates: FrozenSet[ValueKey]
    kernel_answer: Optional[AggregateKey] = None
    #: Every aggregate's home, each rebuilt aggregate keeping its original's.
    homes: AggregateHomes
    #: The transform whose domain this producer's rows are.
    domain_of: Optional[ValueKey] = None
    #: A synthesized plan's own rows, or an inferred stage's.
    row_supply: Optional[PlannedRowSupply] = None
    #: An inferred stage's row plan.
    row_plan: Optional[RowPlan] = None
    #: Query windows over its keyless population, computed beneath it.
    population_windows: Optional[PopulationWindows] = None


def _shift_candidates(dispositions: Sequence[RootDisposition]) -> FrozenSet[ValueKey]:
    return frozenset(
        d.root for d in dispositions if d.routing == "shifted"
    )


def _route_top_level(
    env: ElaboratedStage, *, producer_registry: ProducerRegistry,
) -> _Routed:
    typed = env.prebound
    env, layer = _with_window_routing(env, producer_registry=producer_registry)
    env = _with_determined_reads(env, producer_registry=producer_registry)
    prebound, scope, bundle = env.prebound, env.scope, env.bundle
    if prebound.fills:
        # Every producer of the stage, shifted ones included, reads the fills off its bundle.
        bundle = bundle.model_copy(update={"dimension_fills": prebound.fills})
        env = env.model_copy(update={"bundle": bundle})
    filter_typings = list(env.filter_typings)
    population = _population_of(dispose_population_filters(
        prebound=prebound, filter_typings=filter_typings, scope=scope, bundle=bundle,
    ))
    homes = env.homes
    inline = _inline_at_query_grain(env)

    def nests(root: ValueKey, phase: str) -> bool:
        return not (phase == "combined" and root in inline)

    if prebound.mode_policy.refuses:
        refuse_untrusted_inputs(roots=[r.key for r in consumer_roots(
            declared_metrics=prebound.declared_metrics, order_specs=prebound.order_specs,
            bound_filters=prebound.bound_filters, metric_typed=frozenset(),
        )], host=scope.population, bundle=bundle, homes=homes,
            grain=Grain.of(prebound.grain_keys))
    dispositions = discover_roots(
        prebound, filter_typings=filter_typings, scope=scope, bundle=bundle, homes=homes,
        transforms=TransformRouting(
            route=spine_field(scope.population, bundle=bundle) is None,
            rows_are_host_cells=_rows_are_host_cells(bundle.row_supply),
        ),
        nests=nests,
    )
    regrouped = _plan_regroups(
        prebound=prebound, filter_typings=filter_typings,
        scope=scope, bundle=bundle, stage_schemas=dict(env.stage_schemas),
        producer_source_dataset=_producer_source_dataset(env),
        producer_registry=producer_registry,
        dispositions=dispositions,
        nests=nests,
        homes=homes,
        population=population,
        evaluation=_EvaluationRows(stage=bundle.stage_anchor is not None),
    )
    check_metrics_at_query_grain(typed, witness=query_grain_witness(scope=scope, bundle=bundle))
    _assert_total_routing(regrouped.prebound, homes=regrouped.homes, inline=regrouped.inline)
    # The host's own aggregations are in measure position and its cells are supplied rows: every field mask, read
    # through its attached values.
    masks = _population_masks(regrouped.prebound, filter_typings, phase="combined")
    if isinstance(population, InheritedPopulation) and any(ct.stratum and ct.typing == MaskTyping.FIELD
                                                           for ct in filter_typings):
        population = _population_of(_disposed_masks(masks, scope=scope, bundle=bundle))
    supply, row_plan = _stage_supply(
        prebound=prebound, filter_typings=filter_typings, scope=scope, bundle=bundle,
        stage_schemas=dict(env.stage_schemas), homes=homes, population=population,
        producer_registry=producer_registry, masks=masks,
    )
    return _Routed(
        query=env.query, env=env, typed_prebound=prebound, prebound=regrouped.prebound,
        attaches=regrouped.attaches, population=population, producer_registry=producer_registry,
        shift_candidates=_shift_candidates(dispositions), homes=regrouped.homes, row_supply=supply,
        row_plan=row_plan, population_windows=layer,
    )


def _route_producer(
    env: ElaboratedProducer, *, context: ProducerContext,
    producer_registry: ProducerRegistry,
) -> _Routed:
    env, layer = _with_window_routing(env, producer_registry=producer_registry)
    prebound, scope, bundle = env.prebound, env.scope, env.bundle
    _assert_in_place_transform_grains(prebound, in_place=context.in_place)
    if context.domain_of is not None and context.row_supply is None:
        context = _with_filled_domain(env=env, context=context, producer_registry=producer_registry)
    nests = _producer_nesting_rule(prebound, context=context)
    dispositions = discover_roots(
        prebound, filter_typings=env.filter_typings, scope=scope, bundle=bundle, homes=env.homes,
        # The producer's own supply, never the bundle's: that one is the enclosing query's.
        transforms=TransformRouting(
            in_place=context.in_place, rows_are_host_cells=_rows_are_host_cells(context.row_supply),
        ),
        nests=nests,
    )
    regrouped = _plan_regroups(
        prebound=prebound, filter_typings=list(env.filter_typings),
        scope=scope, bundle=bundle, stage_schemas=dict(env.stage_schemas),
        producer_source_dataset=_producer_source_dataset(env),
        producer_registry=producer_registry,
        dispositions=dispositions,
        nests=nests,
        homes=env.homes,
        population=context.population,
        own_window_cells=context.domain_of is not None,
        evaluation=context.evaluation,
    )
    _assert_inline_aggregates_determined(regrouped.prebound, scope=scope, bundle=bundle)
    return _Routed(
        query=env.query, env=env, typed_prebound=prebound, prebound=regrouped.prebound,
        attaches=regrouped.attaches, population=context.population,
        producer_registry=producer_registry,
        shift_candidates=_shift_candidates(dispositions),
        kernel_answer=context.kernel_answer,
        homes=regrouped.homes,
        domain_of=context.domain_of,
        row_supply=context.row_supply,
        population_windows=layer,
    )


def _with_filled_domain(
    env: ElaboratedProducer, *, context: ProducerContext, producer_registry: ProducerRegistry,
) -> ProducerContext:
    """A transform producer whose grain holds a filled dimension of its stage: its rows its host's cells, filled
    (semantics 11.6)."""
    grain = env.prebound.grain_keys
    fills = [f for f in env.bundle.dimension_fills if f.member in grain]
    if not fills or env.scope.population is None:
        return context
    synth = _synthesis_context(prebound=env.prebound, filter_typings=env.filter_typings, scope=env.scope,
                               bundle=env.bundle, stage_schemas=dict(env.stage_schemas), homes=env.homes,
                               population=context.population, own_window_cells=False)
    names = {dm.bound.value_key: dm.public_name or dm.declared_name for dm in env.prebound.grain_declared_metrics}
    name = functools.partial(_cell_name, names=names)
    supply = _host_rows(context=synth, producer_registry=producer_registry)(grain, name)
    return context.model_copy(update={"row_supply": _filled(
        supply=supply, fills=fills, context=synth, name=name, producer_registry=producer_registry)})


def _producer_source_dataset(env: ElaboratedStage | ElaboratedProducer) -> Optional[str]:
    if isinstance(env.query.population, str):
        return env.query.population
    if env.scope.population is not None:
        return env.scope.population.name
    return None


def _inline_at_query_grain(env: ElaboratedStage) -> FrozenSet[ValueKey]:
    """LOCAL row-attach roots partitioned by exactly the query grain, computed inline with their inputs
    row-attached; a root a row-phase producer answers is read from it at every phase."""
    prebound, scope, bundle, homes = env.prebound, env.scope, env.bundle, env.homes
    query_grain = Grain.of(prebound.grain_keys)
    dispositions = discover_roots(
        prebound, filter_typings=env.filter_typings, scope=scope, bundle=bundle, homes=homes,
    )
    row_answered = {d.root for d in dispositions if d.phase == "row" and d.routing != "inline"}
    return frozenset(
        r for r in dict.fromkeys(d.root for d in dispositions)
        if isinstance(r, AggregateKey) and is_row_attach_root(r)
        and not homes.target_rooted(r) and not _needs_own_producer(r)
        and r.partition_keys is not None
        and Grain.of(r.partition_keys) == query_grain
        and r not in row_answered
    )


def _needs_own_producer(root: ValueKey, *, kernel_answer: Optional[ValueKey] = None) -> bool:
    """A root its enclosing grain cannot compute inline: row-restricted, or kernel-requiring and not ``kernel_answer``."""
    return restricts_own_rows(root) or (is_kernel_requiring(root) and root != kernel_answer)


def _producer_nesting_rule(
    prebound: PreboundQuery, *, context: ProducerContext,
) -> Callable[[ValueKey, str], bool]:
    """A row root and a routed transform always nest. Any other combined root at exactly the producer grain nests
    iff it is row-restricted, or kernel-requiring and not the producer's kernel answer; off the
    producer grain only the producer's own answers stay inline (their dropped
    members are the synthesizer's disposition)."""
    projected_dim_keys, projected_td_keys = prebound.dimension_keys, prebound.time_dimension_keys
    answers = {
        dm.bound.value_key for dm in prebound.declared_metrics if not dm.is_dimension
    }

    def nests(root: ValueKey, phase: str) -> bool:
        if phase == "row" or is_transform(root):
            return True
        grain = constituent_grain(
            c=root, projected_dim_keys=projected_dim_keys,
            projected_td_keys=projected_td_keys, active_bucket=prebound.main_time_key,
        )
        if not grain.is_subgrain_of(context.enclosing_grain):
            return root not in answers
        return grain != context.enclosing_grain or _needs_own_producer(root, kernel_answer=context.kernel_answer)

    return nests


def _grain_slots(projection: ProjectionPlan, *, n_dims: int, n_tds: int) -> List[SlotId]:
    """The grain's slots: the shown dimensions', the unshown members', the time dimensions'."""
    shown = projection.public_projection
    return [*shown[:n_dims], *projection.unshown_grain, *shown[n_dims:n_dims + n_tds]]


def _emit_planned(routed: _Routed) -> PlannedQuery:  # NOSONAR(S3776) — projection and final plan assembly over one routed stage; the order-wrap / mask / shifted arms share the projection registry.
    """Project a routed stage and assemble its ``PlannedQuery``."""
    env = routed.env
    query = routed.query
    scope, bundle = env.scope, env.bundle
    stage_schemas = dict(env.stage_schemas)
    filter_typings = list(env.filter_typings)
    typed_prebound = routed.typed_prebound
    prebound = routed.prebound
    producer_registry = routed.producer_registry
    population = routed.population
    population_filters = (
        population.filters if isinstance(population, InheritedPopulation) else None
    )
    regroup_attach_plans: List[RegroupAttachPlan] = list(routed.attaches)
    _producer_source_dataset_name = _producer_source_dataset(env)
    # The generator renders FROM / joins against the binder's dataset.
    render_source_dataset = scope.population
    declared_metrics = list(prebound.declared_metrics)
    bound_filters = list(prebound.bound_filters)
    order_specs = list(prebound.order_specs)
    active_td_key = prebound.main_time_key
    n_dims = prebound.n_dims
    n_tds = prebound.n_time_dimensions
    distinct_dimension_values = prebound.distinct_dimension_values
    # Pre-substitution metric roots, positionally aligned with env.metrics.
    _coh_metric_roots = [
        dm.bound.value_key
        for dm in typed_prebound.declared_metrics[n_dims + n_tds:]
    ]
    _assert_broadcast_coherence(
        env=env, metric_roots=_coh_metric_roots,
        attach_plans=regroup_attach_plans,
    )

    # Windowed-metric guards on the pre-projection trees; returns the cleanly-selected windowed AggregateKeys.
    selected_windowed = _guard_windowed_metrics(
        metric_vks=[dm.bound.value_key for dm in declared_metrics],
        filter_vks=[bf.value_key for bf in bound_filters],
        order_vks=[sp.bound.value_key for sp in order_specs],
        active_td_key=active_td_key,
    )

    projection = ProjectionPlanner().plan(
        metrics=declared_metrics,
        filters=bound_filters,
        order=order_specs,
        typing=_typing(scope=scope, bundle=bundle, producer_registry=producer_registry),
        filter_positions=[_mask_position(ct.typing) for ct in filter_typings],
        unshown=prebound.unshown_dimensions,
    )
    grain_sids = _grain_slots(projection, n_dims=n_dims, n_tds=n_tds)
    carried = _cell_read_slots(
        roots=[*(dm.bound.value_key for dm in declared_metrics), *(bf.value_key for bf in bound_filters),
               *(sp.bound.value_key for sp in order_specs)],
        registry=projection.registry, grain=grain_sids,
    )
    regroup_attach_plans = [
        _carry_attach_keys(attach, registry=projection.registry, grain=grain_sids, carried=carried)
        if attach.attach_phase == "combined" else attach
        for attach in regroup_attach_plans
    ]

    slots = _phase_ordered(projection.registry.slots)
    grain: Optional[List[SlotId]] = list(dict.fromkeys(grain_sids)) if distinct_dimension_values else None

    # Raw-rows mode: any aggregate-phase slot came from a filter or order item, which the flag forbids.
    raw_rows_aggregates = slots_in_phase(slots, phase=Phase.AGGREGATE)
    if distinct_dimension_values is False and raw_rows_aggregates:
        check_raw_rows_no_aggregate_slots(
            offender=_canonical_name(raw_rows_aggregates[0].key),
        )

    # Detect the selected windowed slots (window TD = the resolved active TD).
    active_td_slot_id = (
        projection.registry.find_by_key(active_td_key)
        if active_td_key is not None
        else None
    )
    windowed_slot_ids = _windowed_slot_id_set(
        selected_windowed=selected_windowed,
        registry=projection.registry,
        active_td_slot_id=active_td_slot_id,
    )

    # Classify each ORDER BY target not a declared/public slot: it resolves like a filter ref (aggregate → hidden slot; grouped row field → hidden min/max wrap; transform/composite → hidden outer wrap).
    # ORDER BY targets rewritten to a hidden wrap, keyed by (key, DIRECTION) since ``a ASC, a DESC`` needs MIN(a) and MAX(a).
    order_key_remap: Dict[Tuple[ValueKey, str], ValueKey] = {}
    # Host-grain / crossing wraps synthesized as late producers, and the slots they answer.
    late_wrap_keys: set = set()
    late_attach_answered: set = set()
    # Minted after routing: a joined wrap is host-locus, a local one reads host rows only.
    order_wraps: set = set()
    host_dataset_for_wraps = scope.population
    grain_dim_keys = frozenset(prebound.grain_keys)
    order_witness = query_grain_witness(scope=scope, bundle=bundle)
    for spec in order_specs:
        okey = spec.bound.value_key
        osid = projection.registry.find_by_key(okey)
        if osid is not None and (not projection.registry.get(osid).hidden or osid in grain_sids):
            continue  # declared / projected output or a grain member — orders on a real field
        if isinstance(okey, AggregateKey):
            continue  # hidden aggregate (local base or cross-dataset CTE)
        if isinstance(okey, AttachedKey):
            # A combined attached value resolves via its producer, not a hidden MIN/MAX.
            continue
        if grain is None:
            continue  # raw-rows query -> split emission, no wrap needed
        wrap = _order_wrap_source(okey, dim_keys=grain_dim_keys, witness=order_witness)
        if wrap is not None:
            src, path = wrap
            # ASC orders each group by its MIN, DESC by its MAX.
            wrap_key = AggregateKey(
                source=src,
                agg="min" if spec.direction == "asc" else "max",
                # A JOINED sort key is host-grain; a target-rooted CTE would degenerate to a scalar CROSS JOIN.
                locus="host" if path else "target",
            )
            if projection.registry.find_by_key(wrap_key) is None:
                projection.registry.intern(
                    key=wrap_key,
                    declared_name=_canonical_name(wrap_key),
                    hidden=True,
                    position=ReadPosition.AFTER_AGGREGATION,
                )
            order_key_remap[(okey, spec.direction)] = wrap_key
            order_wraps.add(wrap_key)
            # A JOINED wrap, or a local wrap whose source crosses a relationship, is a HOST-rooted producer synthesized late.
            _wrap_crosses = path or (
                host_dataset_for_wraps is not None
                and aggregate_input_closure(
                    key=wrap_key, anchor_dataset=host_dataset_for_wraps,
                    anchor_relation=host_dataset_for_wraps.name, bundle=bundle,
                )
            )
            if _wrap_crosses and wrap_key not in late_wrap_keys:
                late_wrap_keys.add(wrap_key)
                regroup_attach_plans.append(_intern_producer(
                    _synthesize_wrap_attach(
                        wrap_key=wrap_key, prebound=prebound,
                        filter_typings=filter_typings, scope=scope,
                        bundle=bundle,
                        stage_schemas=stage_schemas,
                        producer_registry=producer_registry,
                        producer_source_dataset=_producer_source_dataset_name,
                        row_attaches=[
                            a for a in regroup_attach_plans
                            if a.attach_phase == "row"
                        ],
                        population=population,
                    ),
                    producer_registry,
                ))
                wrap_sid = projection.registry.find_by_key(wrap_key)
                if wrap_sid is not None:
                    late_attach_answered.add(wrap_sid)
        # A transform / composite referenced only in ORDER BY materialises as a hidden slot at the outer wrap.

    # Re-order: hidden order-wrap slots interned above must reach the aggregate group.
    if order_key_remap:
        slots = _phase_ordered(projection.registry.slots)

    # Population disposition consumer (D1/D2): this plan (host base or a
    # host-rooted producer) restricts by association whatever it does not
    # materialise on its own grain. Drop those conjuncts from the masks and carry
    # them as correlated EXISTS on this plan (total over the boolean
    # shape, never fails closed).
    pop_semi_join_groups: List[SemiJoinFilter] = []
    pushed_conjunct_keys: List[ValueKey] = []
    host_population_gated = False
    if population_filters is not None and render_source_dataset is not None:
        host_grain_paths = _grain_closure_paths(
            prebound.grain_keys,
            host_dataset=render_source_dataset, bundle=bundle,
        )
        pop_semi_join_groups, pushed_conjunct_keys = (
            population_filters.host_split(host_grain_paths)
        )
        # Spine bounds decide which buckets exist and restrict the homes' cells, never the host's rows (Axiom 15).
        pop_semi_join_groups = [g for g in pop_semi_join_groups if not all(h.to == TIME_SPINE_DATASET for h in g.hops)]
        # Backstop (D6): with a plain aggregate inline over the population, a
        # fanning conjunct always takes the EXISTS — its fanning dimension is
        # routed to a producer, never materialised on the base grain.
        fanning_semi = [dc.conjunct for dc in population_filters.conjuncts
                        if dc.disposition == "semi_join" and not dc.untrusted_only]
        assert not (
            _has_inline_population_aggregate(prebound, homes=routed.homes)
            and any(k not in pushed_conjunct_keys for k in fanning_semi)
        ), "a spine-covered fanning mask coexists with an inline plain aggregate"
        host_population_gated = bool(pop_semi_join_groups)
    # An inferred spine stage with no other dimensions lists every bucket: its filters restrict the homes only.
    spine_unit = bundle.row_supply is not None and render_source_dataset is not None and is_spine(render_source_dataset)
    if spine_unit:
        pop_semi_join_groups, host_population_gated = [], False
    regroup_attach_plans.extend(_semi_join_attach_edges(
        pop_semi_join_groups, attaches=regroup_attach_plans, table=producer_registry.attaches,
    ))

    # Each filter conjunct compiles to a hidden whole-predicate slot; the mask entry
    # carries its typing and stratum. Interned after every other slot so no earlier
    # hidden name or slot id shifts; lowering to WHERE/HAVING/outer placements is
    # emission-side (sql.generator).
    masks: List[MaskEntry] = []
    pushed_set = set(pushed_conjunct_keys)
    spine = spine_field(render_source_dataset, bundle=bundle)
    spine_factor = (
        plan_spine(prebound=typed_prebound, host=render_source_dataset, spine=spine, bundle=bundle)
        if spine is not None and render_source_dataset is not None else None
    )
    if spine is None:
        check_off_spine_order_keys(typed_prebound, host=render_source_dataset, bundle=bundle)
    for i, (bf, ct) in enumerate(zip(bound_filters, filter_typings)):
        key = _drop_conjuncts(value_key=bf.value_key, drop=pushed_set)
        key = host_mask(key, spine=spine) if key is not None else None
        if spine_unit and ct.typing == MaskTyping.FIELD:
            key = None
        if key is None:
            continue  # every conjunct moved to the EXISTS, or bounds the spine series
        mask_sid = projection.registry.find_by_key(key)
        if mask_sid is None:
            mask_sid = projection.registry.intern(
                key=key,
                declared_name=mint(f"mask_{i}", taken=projection.registry.taken_names),
                hidden=True,
                position=_mask_position(ct.typing),
            )
        masks.append(MaskEntry(
            slot_id=mask_sid, typing=ct.typing, stratum=ct.stratum, row_restriction=bf.row_restriction,
        ))
    if masks:
        slots = _phase_ordered(projection.registry.slots)
    source_relation = host_dataset_name(scope)
    # Backstop: raise on a cross-dataset slot that survived the desugar (else it fan-multiplies).
    for slot in slots_in_phase(slots, phase=Phase.AGGREGATE):
        if slot.id in late_attach_answered or slot.key in order_wraps:
            continue  # an order wrap reads host rows or is answered by a late host-grain producer
        key = slot.key
        assert not routed.homes.target_rooted(key), (
            f"Cross-dataset aggregate slot {slot.id!r} survived the regroup "
            f"desugar; every cross-dataset aggregate must "
            f"become a target-rooted producer."
        )

    order_entries = []
    for spec in order_specs:
        # A grouped row-field sort key was rewritten to a hidden wrap above; order on that slot.
        okey = order_key_remap.get(
            (spec.bound.value_key, spec.direction), spec.bound.value_key,
        )
        sid = projection.registry.find_by_key(okey)
        if sid is None:
            # An unslotted order target would be silently dropped; fail loudly instead.
            check_order_target_has_slot(
                type_name=type(spec.bound.value_key).__name__,
            )
        if any(e.slot_id == sid for e in order_entries):
            continue  # a later entry for an already-sorted value changes no row order
        order_slot = projection.registry.get(sid)
        direction = spec.direction
        assert direction in ("asc", "desc")
        order_entries.append(OrderEntry(
            slot_id=sid,
            direction=direction,
            phase=order_slot.key.phase,
            nulls=spec.nulls,
        ))

    transform_layers = _emit_transform_layers(slots=projection.registry.slots)
    supply = bundle.row_supply
    field_relation = source_relation
    if supply is not None:
        # An inferred anchor at a sibling stage keys its columns by the stage's spelling, not its identity.
        anchored = bundle.datasets_by_name.get(supply.anchor or "")
        field_relation = anchored.spelling if anchored is not None else (supply.anchor or "")
    # A stage rewritten from a concept query keys its columns by its population as written.
    field_relation = prebound.written_population or field_relation
    stage_schema, stage_keys = _emit_stage_schema(
        stage_name=query.name, source_relation=source_relation, field_relation=field_relation,
        projection=projection, grain=grain,
        root=render_source_dataset,
        originals={sub.placeholder: sub.original_key
                   for attach in regroup_attach_plans for sub in attach.substitutions},
        upstream=_upstream_respellings(scope),
        restricted=_stage_restricts(prebound=typed_prebound, population=render_source_dataset, bundle=bundle),
        bundle=bundle, added_names=prebound.added_names, written_names=prebound.written_names,
    )

    frame_bound_fields = _frame_bound_fields(grain=grain, registry=projection.registry)

    # A COMBINED regroup attach is an isolated aggregate (value in the producer CTE, never _base) → still an empty-base spine.
    regroup_combined_slot_ids: set = set()
    for attach in regroup_attach_plans:
        if attach.attach_phase != "combined":
            continue
        for sub in attach.substitutions:
            sid = projection.registry.find_by_key(sub.placeholder)
            if sid is not None:
                regroup_combined_slot_ids.add(sid)
    regroup_combined_slot_ids |= _isolated_composites(
        slots=[*slots_in_phase(slots, phase=Phase.AGGREGATE), *slots_in_phase(slots, phase=Phase.POST)], isolated={*windowed_slot_ids, *regroup_combined_slot_ids},
        registry=projection.registry,
    )
    empty_base_plan = _plan_empty_base_grain(
        projection=projection.public_projection,
        agg_slots=slots_in_phase(slots, phase=Phase.AGGREGATE),
        windowed_slot_ids=windowed_slot_ids,
        regroup_combined_slot_ids=regroup_combined_slot_ids,
        order_entries=order_entries,
        masks=masks,
        host_gated=host_population_gated or _restricted_dataset(render_source_dataset, bundle=bundle),
        dimensionless=not grain,
    )

    regroup_attach_plans = [*regroup_attach_plans, *_plan_shifted_attaches(
        slots=projection.registry.slots, attaches=regroup_attach_plans,
        prebound=typed_prebound, rewritten=prebound,
        shifted_frame=_shifted_frame(
            prebound=typed_prebound, filter_typings=filter_typings,
            spine_upper=spine_upper_bound(spine_factor, spine=spine)
            if spine_factor is not None and spine is not None else None,
        ),
        scope=scope, bundle=bundle, stage_schemas=stage_schemas,
        producer_source_dataset=_producer_source_dataset_name,
        producer_registry=producer_registry, population=population,
        candidates=routed.shift_candidates, homes=routed.homes,
    )]
    # Assign every slot its materialisation stage / needs-field fact;
    # producer bodies were staged by their own compilation.
    slots = stage_slots(
        slots=slots,
        regroup_attach_plans=regroup_attach_plans,
        masks=masks,
        order=order_entries,
        projection=projection.public_projection,
        grain=grain,
    )

    agg_slots = slots_in_phase(slots, phase=Phase.AGGREGATE)
    _assert_no_inline_kernel_aggregates(
        slots=[*agg_slots, *slots_in_phase(slots, phase=Phase.POST)], kernel_answer=routed.kernel_answer,
        attaches=regroup_attach_plans,
    )
    planned = PlannedQuery(
        population_windows=routed.population_windows,
        source_relation=source_relation,
        field_relation=field_relation,
        slots=slots,
        regroup_attach_plans=regroup_attach_plans,
        transform_layers=transform_layers,
        masks=masks,
        projection=projection.public_projection,
        columns=projection.columns,
        order=order_entries,
        limit=prebound.limit,
        offset=prebound.offset,
        stage_schema=stage_schema,
        active_time_dimension_slot_id=active_td_slot_id,
        render_source_dataset=render_source_dataset,
        grain=grain,
        stage_keys=stage_keys,
        carried=carried,
        frame_bound_fields=frame_bound_fields,
        empty_base_plan=empty_base_plan,
        semi_join_filters=pop_semi_join_groups,
        spine=spine_factor,
        mode_policy=prebound.mode_policy,
        row_supply=None if routed.row_supply is None else _rekeyed(
            routed.row_supply, member=_substituted_grain(typed_prebound, rewritten=prebound)),
        row_plan=routed.row_plan,
        domain=_plan_domain(
            attaches=regroup_attach_plans, agg_slots=agg_slots, grain=grain,
            # A shifted producer looks its operand up for every host cell too; a transform operand keeps its own domain.
            host=not any(
                dm.bound.value_key == routed.domain_of or (is_transform(dm.bound.value_key) and not dm.is_dimension)
                for dm in typed_prebound.declared_metrics
            ),
        ) if routed.domain_of is not None else None,
    )
    return _spine_if_read(planned, spine=spine)


def _spine_if_read(planned: PlannedQuery, *, spine: Optional[FieldKey]) -> PlannedQuery:
    """``planned`` carrying its spine frame only when one of its own keys reads the spine (Axiom 11.3)."""
    if planned.spine is None or spine is None:
        return planned
    referenced = {*(planned.grain or ()), *planned.projection, *(m.slot_id for m in planned.masks),
                  *(o.slot_id for o in planned.order), planned.active_time_dimension_slot_id}
    # A hidden row slot nothing materialises or references is read by no relation.
    live = planned.model_copy(update={"slots": [
        s for s in planned.slots if s.phase is not Phase.ROW or s.needs_field or s.id in referenced]})
    reads = any(
        isinstance(k, FieldKey) and k.path == spine.path and k.leaf == spine.leaf
        for root in plan_own_value_keys(live) for k in walk_value_keys(root)
    )
    return planned if reads else planned.model_copy(update={"spine": None})


def _plan_domain(
    *, attaches: Sequence[RegroupAttachPlan], agg_slots: Sequence[ValueSlot], grain: Optional[List[SlotId]],
    host: bool = False,
) -> Optional[PlannedDomain]:
    """A transform producer's rows when an attached constituent supplies cells: the union of each full-grain
    constituent's cells, the host's own when it computes an aggregate (Axiom 11.6); ``None`` when its rows are
    its host's cells."""
    supplying = [
        a.substitutions[0].placeholder for a in attaches
        if a.attach_phase == "combined" and a.substitutions and a.unrelated_dataset is None
        and not a.broadcast_dimensions and not a.determined_read and len(a.join_pairs) == len(grain or ())
    ]
    if not grain or not supplying:
        return None
    return PlannedDomain(host=host or bool(agg_slots), placeholders=supplying)




def _inline_subterms(key: ValueKey) -> Iterator[ValueKey]:
    """``walk_value_keys`` minus partition keys: a grain member is the producer's dimension, never rendered inline."""
    yield key
    pks = frozenset(key.partition_keys or ()) if isinstance(key, AggregateKey) else frozenset()
    for c in key.children():
        if c not in pks:
            yield from _inline_subterms(c)


def _assert_no_inline_kernel_aggregates(
    *, slots: Sequence[ValueSlot], kernel_answer: Optional[AggregateKey],
    attaches: Sequence[RegroupAttachPlan],
) -> None:
    """A kernel-requiring aggregate renders only as its own producer's kernel answer (sql P10)."""
    to_original = {_coordinate_free(sub.placeholder): sub.original_key for a in attaches for sub in a.substitutions}

    def undone(key: ValueKey) -> ValueKey:
        """``key`` with every attached value, joins dropped, undone to its original, nested ones included."""
        return _original_key(_coordinate_free(key), to_original=to_original, normal=_coordinate_free)

    answer = None if kernel_answer is None else undone(kernel_answer)
    for slot in slots:
        for k in _inline_subterms(slot.key):
            assert not is_kernel_requiring(k) or undone(k) == answer, (
                f"kernel-requiring aggregate {k!r} left inline in a producer "
                f"whose kernel answer is {kernel_answer!r}"
            )


def _coordinate_free(key: ValueKey) -> ValueKey:
    """``key`` with every attached value's coordinates dropped: the values it reads, whatever coordinates read them."""
    if isinstance(key, AttachedKey):
        return key.model_copy(update={"on": ()})
    return cast(ValueKey, key.map_children(_coordinate_free))


def _isolated_composites(*, slots: list, isolated: AbstractSet[SlotId], registry) -> set[SlotId]:
    """Composites and transforms built only from isolated aggregates and literals: they too leave ``_base`` empty."""
    def composed(key: ValueKey) -> bool:
        if isinstance(key, LiteralKey) or registry.find_by_key(key) in isolated:
            return True
        if isinstance(key, TransformKey):
            return all(composed(o) for o in key.operands)
        if isinstance(key, WindowKey):
            return all(composed(c) for c in key.children())
        return is_slot_composite(key) and all(composed(c) for c in key.children())

    return {s.id for s in slots if (is_slot_composite(s.key) or isinstance(s.key, TRANSFORM_KINDS)) and composed(s.key)}


def _restricted_dataset(dataset: Optional[SlayerDataset], *, bundle: ResolvedSourceBundle) -> bool:
    """Whether reading ``dataset`` reads only some of its rows: it, or the parent a list child reads, has filters
    or is a stage whose rows restrict its population."""
    if dataset is None:
        return False
    if dataset.list_of is not None:
        parent = bundle.datasets_by_name.get(dataset.list_of[0])
        return parent is not None and (bool(parent.filters) or parent.restricts_rows)
    return bool(dataset.filters) or dataset.restricts_rows


def _plan_empty_base_grain(
    *,
    projection: List[SlotId],
    agg_slots: list,
    windowed_slot_ids: AbstractSet[SlotId],
    order_entries: list,
    masks: List[MaskEntry],
    regroup_combined_slot_ids: Optional[set] = None,
    host_gated: bool = False,
    dimensionless: bool = False,
) -> "EmptyBaseGrainPlan | None":
    """Decide the empty-base spine at plan time — the host base has nothing of its own exactly when every value asked for is an isolated aggregate. ``host_gated`` (D7) means a population semi-join or the host's own filters gate the spine even with no field mask; a ``dimensionless`` stage is never gated (one row, semantics Law 10)."""
    isolated = set(windowed_slot_ids)
    isolated |= (regroup_combined_slot_ids or set())
    if not projection or any(sid not in isolated for sid in projection):
        return None
    if any(slot.id not in isolated for slot in agg_slots):
        return None  # a host-local aggregate would give _base a field of its own
    if any(entry.slot_id not in isolated for entry in order_entries):
        return None
    if dimensionless:
        return EmptyBaseGrainPlan()
    # Field masks gate the host spine; metric masks resolve after attachment.
    host_filter_ids = [m.slot_id for m in masks if m.typing == MaskTyping.FIELD]
    return EmptyBaseGrainPlan(host_filter_ids=host_filter_ids, host_gated=host_gated)


def _frame_bound_fields(*, grain: Optional[List[SlotId]], registry) -> List[ValueKey]:
    """Raw fields of the grain's time dimensions — an explicit bound on one is a FRAME bound."""
    keys = (registry.get(sid).key for sid in grain or ())
    return list(dict.fromkeys(k.source for k in keys if isinstance(k, TimeTruncKey)))


def _plan_src_row_filters(
    *,
    producer_plan: PlannedQuery,
) -> List[str]:
    """The ids of the producer's field masks a windowed metric's ``_src`` scope applies: frame bounds dropped, row
    restrictions kept."""
    time_cols = frozenset(producer_plan.frame_bound_fields)
    slots_by_id = {s.id: s for s in producer_plan.slots}
    restricted = list(dict.fromkeys(m.slot_id for m in producer_plan.masks if m.row_restriction))
    where_ids: List[str] = list(restricted)
    for m in producer_plan.masks:
        if m.typing != MaskTyping.FIELD or m.slot_id in restricted:
            continue
        if strip_frame_bounds(key=slots_by_id[m.slot_id].key, time_fields=time_cols) is not None:
            where_ids.append(m.slot_id)
    return where_ids


def _phase_ordered(slots: List[ValueSlot]) -> List[ValueSlot]:
    """``slots`` in plan order: stably grouped ROW, AGGREGATE, POST."""
    return sorted(slots, key=lambda s: s.phase)


def _value_anchor_path(key: ValueKey) -> KeyPath:
    """The relationship path a path-derived output's auto-name is prefixed with."""
    if isinstance(key, TimeTruncKey):
        key = key.source
    if isinstance(key, (FieldKey, FieldSqlKey, StarKey)):
        return tuple(key.path)
    if isinstance(key, AggregateKey):
        return source_anchor_path(key.source)
    return ()


def _respellings(
    *, flat: str, key: ValueKey, root: Optional[SlayerDataset],
    datasets_by_name: Dict[str, SlayerDataset], upstream: Mapping[str, Tuple[str, ...]],
) -> Tuple[str, ...]:
    """Every stale spelling of ``flat``: its path's named hops spelled by their
    target dataset (any subset), crossed with the leaf field's own respellings
    (auto-names are path- then leaf-prefixed, so re-deriving substitutes both)."""
    path = _value_anchor_path(key)
    if not path:
        return _unpathed_respellings(flat=flat, key=key, root=root, upstream=upstream)
    head: Tuple[str, ...] = ()
    if is_framed_path(path):
        start = _framed_start(flat=flat, path=path, root=root, datasets_by_name=datasets_by_name)
        if start is None:
            return ()
        head, path, root = start
        if head and not path and root is not None:
            return _prefixed_leaf_variants(prefix=f"{head[0]}__", flat=flat, key=key, root=root)
    prefix = "__".join((*head, *map(display_token, path))) + "__"
    if root is None or not flat.startswith(prefix):
        return ()
    try:
        chain = follow(root=root, path=path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return ()
    if not chain:
        return ()
    named = [i for i, e in enumerate(chain) if e.name is not None]
    paths = [
        "__".join((*head, *(chain[i].to if i in subset else display_token(tok) for i, tok in enumerate(path))))
        for r in range(len(named) + 1)
        for subset in itertools.combinations(named, r)
    ]
    terminal = datasets_by_name.get(chain[-1].to)
    leaves = _leaf_variants(
        rest=flat[len(prefix):], key=key,
        upstream=_field_respellings(terminal.fields if terminal else []),
    )
    return tuple(p + "__" + leaf for p in paths for leaf in leaves)[1:]


def _unpathed_respellings(
    *, flat: str, key: ValueKey, root: Optional[SlayerDataset], upstream: Mapping[str, Tuple[str, ...]],
) -> Tuple[str, ...]:
    """Stale spellings of a pathless output; one named by its own dataset (a root-less stage hosted at the
    aggregate's home) respells its leaf by that dataset's fields."""
    if root is not None and flat.startswith(f"{root.name}__"):
        return _prefixed_leaf_variants(prefix=f"{root.name}__", flat=flat, key=key, root=root)
    return _leaf_variants(rest=flat, key=key, upstream=upstream)[1:]


def _prefixed_leaf_variants(*, prefix: str, flat: str, key: ValueKey, root: SlayerDataset) -> Tuple[str, ...]:
    """Stale spellings of ``flat`` named ``prefix`` + leaf: the leaf respelled by ``root``'s fields."""
    leaves = _leaf_variants(rest=flat[len(prefix):], key=key, upstream=_field_respellings(root.fields))
    return tuple(prefix + leaf for leaf in leaves)[1:]


def _framed_start(
    *, flat: str, path: KeyPath, root: Optional[SlayerDataset], datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[Tuple[Tuple[str, ...], KeyPath, Optional[SlayerDataset]]]:
    """A framed path's ``(head, path, root)`` to respell from; ``None`` when it has no stale spelling."""
    frame = datasets_by_name.get(display_token(path[0]))
    if frame is None:
        return None
    if flat.startswith(f"{frame.name}__"):
        # Read from its own frame: the anchor hop spells its dataset, the route follows from there.
        return (frame.name,), path[1:], frame
    if root is None:
        return (), path, root
    # Named by the reader's route to the frame (a saved metric's reference).
    try:
        return (), (*anchor_route(reader=root, anchor=frame, datasets_by_name=datasets_by_name).route, *path[1:]), root
    except UnresolvableDimensionRelationshipError:
        return None


def _field_respellings(fields) -> Dict[str, Tuple[str, ...]]:
    return {c.name: c.respellings for c in fields if c.respellings}


def _upstream_respellings(
    scope: DatasetScope,
) -> Dict[str, Tuple[str, ...]]:
    """Respellings of the fields a stage reads locally (upstream stage / query-backed)."""
    if scope.population is None:
        return {}
    return _field_respellings(scope.population.fields)


def _leaf_variants(
    *, rest: str, key: ValueKey, upstream: Mapping[str, Tuple[str, ...]],
) -> Tuple[str, ...]:
    """``rest`` first, then ``rest`` with its source field's name swapped for
    each of that field's respellings."""
    if isinstance(key, TimeTruncKey):
        key = key.source
    if isinstance(key, AggregateKey):
        key = key.source
    if not isinstance(key, (FieldKey, FieldSqlKey)):
        return (rest,)
    name = field_leaf(key)
    if not rest.startswith(name):
        return (rest,)
    tail = rest[len(name):]
    return (rest, *(r + tail for r in upstream.get(name, ())))


def _slot_time_zone(
    slot: ValueSlot, *, root: Optional[SlayerDataset], datasets_by_name: Dict[str, SlayerDataset],
    originals: Mapping[ValueKey, ValueKey], zone: Optional[str], datasource_zone: Optional[str],
    stages: frozenset[str], dialect: SqlDialect,
) -> Optional[str]:
    """The zone state a stage's timestamp output of ``slot`` carries; ``None`` for any other type."""
    if slot.type not in (DataType.DATETIME, DataType.DATETIME_TZ):
        return None
    return output_time_zone(originals.get(slot.key, slot.key), root=root, datasets_by_name=datasets_by_name,
                            zone=zone, datasource_zone=datasource_zone, stages=stages, dialect=dialect)


def _hidden_key_field(
    slot: ValueSlot, *, name: str, root: Optional[SlayerDataset], originals: Mapping[ValueKey, ValueKey],
    bundle: ResolvedSourceBundle,
) -> StageField:
    """A grain member no column shows, as a hidden pass-through field ``name`` carrying its zone state."""
    datasets_by_name = bundle.datasets_by_name
    state = _slot_time_zone(slot, root=root, datasets_by_name=datasets_by_name, originals=originals,
                            zone=bundle.time_zone, datasource_zone=bundle.datasource_time_zone,
                            stages=frozenset(bundle.stage_displays), dialect=bundle_dialect(bundle))
    return StageField(
        name=name, sql_alias=name, element_type=slot.element_type, hidden=True, time_zone=state,
        datatype=zoned_datatype(slot.type, state=state),
        pass_through=pass_through(key=slot.key, root=root, datasets_by_name=datasets_by_name),
    )


def _public_field(
    *, slot: ValueSlot, column: ProjectionColumn, alias: str, flat: str, root: Optional[SlayerDataset], datasets_by_name: Dict[str, SlayerDataset],
    originals: Mapping[ValueKey, ValueKey], upstream: Mapping[str, Tuple[str, ...]], zone: Optional[str],
    datasource_zone: Optional[str], stages: frozenset[str], dialect: SqlDialect, added_name: bool = False,
    written_name: Optional[str] = None,
) -> StageField:
    """A stage schema's public field ``alias`` (downstream name ``flat``) of projected ``slot``; under ``added_name``
    (a name its query's author did not write) it keeps how a joined relation's field it passes through is written,
    and under ``written_name`` (a generated name) it is written so."""
    written = slot.key.written if added_name and isinstance(slot.key, FieldKey) else None
    written = (None, written_name) if written_name is not None else written
    state = _slot_time_zone(slot, root=root, datasets_by_name=datasets_by_name, originals=originals, zone=zone,
                            datasource_zone=datasource_zone, stages=stages, dialect=dialect)
    return _stage_field(
        slot=slot, column=column, alias=alias, flat=flat, time_zone=state,
        source=_source_field(key=slot.key, root=root, datasets_by_name=datasets_by_name),
        respellings=() if column.alias in slot.explicit_aliases else _respellings(
            flat=flat, key=originals.get(slot.key, slot.key), root=root,
            datasets_by_name=datasets_by_name, upstream=upstream,
        ),
        passes=pass_through(key=slot.key, root=root, datasets_by_name=datasets_by_name)
        if slot.phase == Phase.ROW else None,
    ).model_copy(update={"written": written})


def _emit_stage_schema(
    *,
    stage_name: Optional[str],
    source_relation: str,
    field_relation: str,
    projection,
    grain: Optional[List[SlotId]],
    root: Optional[SlayerDataset],
    originals: Mapping[ValueKey, ValueKey],
    upstream: Mapping[str, Tuple[str, ...]],
    restricted: bool = False,
    bundle: ResolvedSourceBundle,
    added_names: bool = False,
    written_names: Mapping[str, str] = MappingProxyType({}),
) -> Tuple[StageSchema, List[Tuple[SlotId, str]]]:
    """Each grain slot's first public field names the schema grain; ``None`` in raw-row mode; a grain member no column
    shows is a hidden pass-through field under a minted name, returned with its slot. Under ``bundle``'s zone each
    timestamp output carries its zone state. Under ``added_names`` a field passing a joined relation's field through
    keeps how that field is written; a field ``written_names`` holds is written by its name there."""
    datasets_by_name, dialect = bundle.datasets_by_name, bundle_dialect(bundle)
    fields: List[StageField] = []
    flat_by_sid: Dict[SlotId, str] = {}
    key_by_flat: Dict[str, str] = {}
    value_by_flat: Dict[str, ValueKey] = {}
    collision: Optional[Tuple[str, str, str]] = None
    for column in projection.columns:
        sid, alias = column.slot_id, column.alias
        slot = projection.registry.get(sid)
        if slot.hidden:
            continue
        rk = slot_result_key(slot=slot, alias=alias, source_relation=source_relation)
        # Downstream bind + CTE column name are the ``__``-flattened form; public_alias keeps the dotted result-key form.
        flat = flat_name(rk, strip_relation=field_relation, aliases=root.joined_aliases if root is not None else ())
        # Two public fields flattening to one downstream name make the column ambiguous to a stage reading it by name.
        if flat in key_by_flat:
            check_stage_flatten_collision(flat_name=flat, collides=stage_name is not None or key_by_flat[flat] == rk,
                                          entries=(key_by_flat[flat], rk))
            collision = collision or (flat, key_by_flat[flat], rk)
            continue
        key_by_flat[flat] = rk
        fields.append(_public_field(
            slot=slot, column=column, alias=rk.removeprefix(f"{field_relation}."), flat=flat, root=root,
            datasets_by_name=datasets_by_name, originals=originals, upstream=upstream, zone=bundle.time_zone,
            datasource_zone=bundle.datasource_time_zone, stages=frozenset(bundle.stage_displays), dialect=dialect,
            added_name=added_names, written_name=written_names.get(flat),
        ))
        flat_by_sid.setdefault(sid, flat)
        value_by_flat[flat] = slot.key
    stage_keys: List[Tuple[SlotId, str]] = []
    for sid in projection.unshown_grain if grain is not None else ():
        slot = projection.registry.get(sid)
        name = mint(slot.declared_name, taken=[*(f.name for f in fields)])
        fields.append(_hidden_key_field(slot, name=name, root=root, originals=originals, bundle=bundle))
        flat_by_sid[sid] = name
        stage_keys.append((sid, name))
    grain_names = None if grain is None else [flat_by_sid[sid] for sid in grain if sid in flat_by_sid]
    raw = _raw_row_entries(fields=fields, values=value_by_flat, root=root,
                           datasets_by_name=datasets_by_name) if grain is None else {}
    basis: Optional[KeyBasis] = raw.get("key_basis")
    schema = StageSchema(
        relation_name=stage_name or "(unnamed_stage)", fields=fields,
        grain=grain_names,
        default_time_dimension=_surviving_default(projection=projection, fields=fields, root=root),
        inherited_edges=inherited_edges(fields=fields, grain=grain_names, root=root, datasets_by_name=datasets_by_name,
                                        keys=[k.fields for k in basis.keys] if basis is not None else ()),
        restricted=restricted,
        flatten_collision=collision,
        **raw,
    )
    return schema, stage_keys


def _raw_row_entries(*, fields: List[StageField], values: Mapping[str, ValueKey], root: Optional[SlayerDataset],
                     datasets_by_name: Mapping[str, SlayerDataset]) -> Dict[str, Any]:
    """The schema entries only a raw-row stage carries: its key basis, its repeated rows, its population's
    aggregations."""
    return {"key_basis": key_basis(fields=fields, root=root, datasets_by_name=datasets_by_name),
            "repeated": stage_repeated(values, root=root),
            "aggregations": _population_aggregations(root, datasets_by_name=datasets_by_name)}


def _population_aggregations(root: Optional[SlayerDataset], *,
                             datasets_by_name: Mapping[str, SlayerDataset]) -> Tuple[Aggregation, ...]:
    """The custom aggregations a raw-row stage over ``root`` reads its rows with: ``root``'s, a joined population's
    aliases'; a name its aliases define differently is no one aggregation of the stage's rows, and is not carried."""
    if root is None:
        return ()
    found: Dict[str, List[Aggregation]] = {}
    rows = [datasets_by_name.get(j.to) for j in root.relationships if j.name in root.joined_aliases]
    for dataset in [root, *(r for r in rows if r is not None)]:
        for a in dataset.aggregations:
            found.setdefault(a.name.casefold(), []).append(a)
    return tuple(same[0] for same in found.values() if all(a == same[0] for a in same))


def _stage_restricts(
    *, prebound: PreboundQuery, population: Optional[SlayerDataset], bundle: ResolvedSourceBundle,
) -> bool:
    """Whether a stage's rows restrict its population: it filters (date bounds and metric filters included) or
    trims rows, or reads a restricted population."""
    trimmed = prebound.limit is not None or bool(prebound.offset)
    return bool(prebound.bound_filters) or trimmed or _restricted_dataset(population, bundle=bundle)


def _surviving_default(*, projection, fields: List[StageField], root: Optional[SlayerDataset]) -> Optional[str]:
    """The stage field carrying its source's default time field (raw or bucketed), if it survives."""
    default = root.effective_default_time_dimension if root is not None else None
    if default is None:
        return None
    wanted = FieldKey(path=(), leaf=default)
    visible = [projection.registry.get(sid) for sid in projection.public_projection]
    for slot, field in zip((s for s in visible if not s.hidden), fields):
        key = slot.key.source if isinstance(slot.key, TimeTruncKey) else slot.key
        if key == wanted:
            return field.name
    return None


def _source_field(
    *, key: ValueKey, root: Optional[SlayerDataset], datasets_by_name: Dict[str, SlayerDataset],
):
    """The field a row-level stage output reads (a dataset field or an upstream stage
    field), for the metadata it carries downstream; ``None`` for anything else."""
    if isinstance(key, TimeTruncKey):
        key = key.source
    if not isinstance(key, (FieldKey, FieldSqlKey)):
        return None
    leaf = field_leaf(key)
    if root is None:
        return None
    try:
        chain = follow(root=root, path=key.path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return None
    if chain is None:
        return None
    dataset = datasets_by_name.get(chain[-1].to) if chain else root
    return dataset.get_field(leaf) if dataset is not None else None


def _stage_field(
    *, slot: ValueSlot, column: ProjectionColumn, alias: str, flat: str, respellings: Tuple[str, ...], source=None,
    passes: Optional[PassThrough] = None, time_zone: Optional[str] = None,
) -> StageField:
    # A bucketed field (bucketed here, or passed through from upstream) carries its granularity
    # so a re-binding TimeDimension can type-check the re-bucket.
    row = source if slot.phase == Phase.ROW else None
    upstream_gran = (
        slot.key.granularity
        if isinstance(slot.key, TimeTruncKey) else getattr(row, "granularity", None)
    )
    return StageField(
        name=flat,
        sql_alias=flat,
        public_alias=alias,
        datatype=zoned_datatype(slot.type, state=time_zone),
        time_zone=time_zone,
        element_type=slot.element_type or (row.element_type if row is not None and slot.type is DataType.ARRAY else None),
        granularity=upstream_gran,
        dimension=row.dimension if row is not None else None,
        label=column.label,
        hidden=False,
        format=slot.format or (row.format if row is not None else None),
        description=column.description,
        respellings=respellings,
        pass_through=passes,
    )


def _transform_dep_graph(
    *, transform_slots: List[ValueSlot],
) -> Tuple[Dict[str, int], Dict[str, List[str]]]:
    """(in-degree, dependents) per slot id; an inner input's slot precedes its consumer."""
    slot_by_key = {s.key: s for s in transform_slots}
    in_degree = {s.id: 0 for s in transform_slots}
    deps_of: Dict[str, List[str]] = {s.id: [] for s in transform_slots}
    for s in transform_slots:
        for dep in _iter_slot_deps(s.key):
            if dep is s.key or not isinstance(dep, TRANSFORM_KINDS):
                continue
            dep_slot = slot_by_key.get(dep)
            if dep_slot is None:
                continue
            deps_of[dep_slot.id].append(s.id)
            in_degree[s.id] += 1
    return in_degree, deps_of


def _toposort_slot_ids(
    *, transform_slots: List[ValueSlot], in_degree: Dict[str, int],
    deps_of: Dict[str, List[str]],
) -> List[str]:
    ready = [s.id for s in transform_slots if in_degree[s.id] == 0]
    ordered_ids: List[str] = []
    while ready:
        nxt = ready.pop(0)
        ordered_ids.append(nxt)
        for child in deps_of[nxt]:
            in_degree[child] -= 1
            if in_degree[child] == 0:
                ready.append(child)
    # A dependency cycle would strand slots here; the staging pass detects and
    # raises on one before this list is consumed, so no straggler fallback.
    return ordered_ids


def _emit_transform_layers(*, slots: List[ValueSlot]) -> List[TransformLayer]:
    """One TransformLayer per TransformKey slot, in dependency order (innermost first) so an inner window/self-join renders before the outer one consumes it."""
    transform_slots = [
        s for s in slots if isinstance(s.key, TRANSFORM_KINDS)
    ]
    # Topological order: a slot whose TransformKey.input references another slot's key must come after it.
    in_degree, deps_of = _transform_dep_graph(transform_slots=transform_slots)
    ordered_ids = _toposort_slot_ids(
        transform_slots=transform_slots, in_degree=in_degree, deps_of=deps_of,
    )
    op_by_id = {
        s.id: s.key.op if isinstance(s.key, TransformKey) else WINDOW_OP
        for s in slots if isinstance(s.key, TRANSFORM_KINDS)
    }
    return [
        TransformLayer(op=op_by_id[sid], slot_ids=[sid])
        for sid in ordered_ids
    ]
