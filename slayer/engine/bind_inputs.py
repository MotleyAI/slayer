"""The query-level bind pass: every text surface of a ``SlayerQuery`` parsed,
bound and normalized into a ``PreboundQuery`` (the elaboration sub-phase that
turns syntax into keys; expression-level binding lives in ``binding``)."""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime
from functools import partial
from collections.abc import Mapping, Sequence
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Set, Tuple, cast

from slayer.core.enums import BUILTIN_AGGREGATIONS, DataType, TimeGranularity, normalize_aggregation_name
from pydantic import BaseModel

from slayer.core.errors import (
    PartKind,
    QueryPart,
    RemedyReference,
    located,
    AmbiguousRelationshipPathError,
    MetricCycleError,
    QueryExtensionError,
    SlayerError,
    UnresolvableDimensionRelationshipError,
    AmbiguousReferenceError,
    GranularityCallError,
    UnknownReferenceError,
)
from slayer.core.format import NumberFormat
from slayer.core.names import match_name, match_path, qualified_reference
from slayer.core.time_spine import TIME_SPINE_FIELD, TIME_SPINE_DATASET, is_spine, is_spine_query, reads_spine
from slayer.core.relationship_walker import (
    LIST_ELEMENT_FIELD, follow, reaches_spine, resolve_hop, resolved_terminal, walk_terminal,
)
from slayer.core.keys import (
    FillMemberKey,
    PathToken,
    display_token,
    KeyPath,
    anchor_token,
    token_anchor,
    AggregateKey,
    ArithmeticKey,
    CastKey,
    FieldKey,
    FieldSqlKey,
    field_leaf,
    Grain,
    LiteralKey,
    Phase,
    StarKey,
    TimePointCmpKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    default_nested_grains,
    lower_sugar_transforms,
    attached_operand_keys,
    explicit_ranking_key,
    is_ranked_over_cells,
    is_reaggregation_key,
    rewrite_rank_partition_keys,
    operand_constituents,
    settle_ranked_grains,
    unmark_written_grains,
    written_grained_aggregates,
    source_anchor_path,
    substitute_value_keys,
    transform_operand_grain,
    value_grain,
    walk_value_keys,
)
from slayer.core.models import WINDOW_PARAM, DatasetField, DatasetMetric, SlayerDataset
from slayer.core.written import Written
from slayer.core.granularity import Granularity, nests_into, resolve_granularity
from slayer.core.query import (
    DimensionFill,
    FieldRef,
    QueryDimension,
    QueryMetric,
    ReplacedName,
    SlayerQuery,
    TimeDimension,
    call_callee,
    dataset_order_text,
    functional_call_field,
    granularity_call_parts,
    unfilled_query,
)
from slayer.core.refs import bucket_remedy, dotted_key_display, first_bucket_remedy, key_display
from slayer.core.time_bounds import is_frame_bound
from slayer.core.time_points import floor_to
from slayer.core.scope import (
    DatasetScope,
    collect_stale_spellings,
    is_anchored,
    record_stale_spelling,
    root_spelling,
    stale_spelling_position,
)
from slayer.engine.extensions import declared_names, written_out, written_twin
from slayer.engine.population import dimension_routing
from slayer.engine.population.anchors import (
    AnchoredSpelling, anchor_route, derived_entry_key, derived_template_parts, find_anchor, reference_spellings,
)
from slayer.engine.binding import (
    QueryNames, bind_dataset_dimension, bind_expr, bind_fill_values, bind_filter, bind_time_dimension,
    collect_name_reads, dataset_star_spellings,
    deferring_routes, or_bare_dataset,
)
from slayer.engine.extensions import EntryNames, entry_naming_aliases, query_names
from slayer.engine.elaborate_env import (
    check_computed_dim_name_collision,
    check_computed_dimension,
    check_conditional_branches,
    check_date_operands,
    check_time_of_day_operands,
    canonical_list_dimension,
    canonical_list_reads,
    check_list_dimension,
    check_list_order_key,
    check_list_operands,
    whole_list_reads,
    coerce_list_arguments,
    ListTyping,
    check_dimension_call_known,
    check_whole_periods_axis,
    check_granularity_known,
    check_coerced_expression_reference,
    check_comparable_fill,
    filled_dimension_error,
    filled_raw_rows_error,
    check_derived_name_collision,
    check_metric_dedupe_collision,
    check_spine_clash,
    check_spine_plain_use,
    check_stage_flatten_collision,
    check_temporal_axis,
    check_opaque_grouping_dim,
    check_partition_key_resolves,
    check_partition_rows_keyed,
    check_raw_rows_dataset_dimension,
    check_raw_rows_filter_metric_ref,
    check_raw_rows_order_metric_ref,
    check_time_dimension_field,
    check_spine_time_dimension,
    time_dimension_type,
    check_transform_inputs,
    check_transform_partition_keys_in_operand_grain,
    check_window_keys_in_operand_grain,
    check_time_transforms_resolved,
    check_ranking_key_determined,
    grain_display,
    coerce_text_numbers,
    coerce_zoned_comparisons,
    resolve_time_points,
    date_only_notices,
    absent_value_notices,
    SampledField,
    SampledFn,
)
from slayer.engine.cardinality.relationship_safety import (
    assert_partition_key_analysable, grain_determines, grain_member_attributable, query_grain_witness,
)
from slayer.engine.population.home import as_home_field
from slayer.engine.ranked_planner import temporal_row_dimension_key
from slayer.engine.relative_grains import attach_time_axes, normalized_fills, resolve_relative_grains
from slayer.engine.key_metadata import (
    SlotTyping,
    bundle_dialect,
    key_element_type,
    metric_key_format_description,
    scope_field_element,
    metric_key_preserves_native_type,
    scope_field_type,
    scope_zoned_timestamp,
    value_field,
)
from slayer.core.syntax import (
    name_segments,
    AggCall,
    Filtered,
    Cmp,
    DottedRef,
    Literal,
    NamedArg,
    ParsedExpr,
    Ref,
    TransformCall,
    call_keywords,
    canonical_metric_text,
    walk_references,
    dotted_quoting,
    drop_root_qualifier,
    parse_bound_expr,
    parse_expr,
    parse_template,
    quote_blind_metric_text,
    text_paths,
    walk_parsed,
)
from slayer.ir.bound import (
    GranularityConflict,
    BoundExpr,
    BoundTimeDimension,
    BoundFilter,
    DeclaredMetric,
    NameKind,
    NameRead,
    OrderSpec,
)
from slayer.ir.prebound import ModePolicy, PreboundQuery, partition_declared_metrics, walk_key_path
from slayer.ir.source_bundle import InnerRestriction, ResolvedSourceBundle, resolve_scope
from slayer.sql.dialects import LIST_DATABASES, SqlDialect
from slayer.sql.naming import (
    derived_key, flat_name as _flatten_dotted, fold_name,
)
from slayer.sql.render.row_expr import casts_to

__all__ = [
    "bind_query_inputs",
]




def _iter_expr_children(node):
    for attr in ("input", "left", "right", "this", "operand", "value"):
        child = getattr(node, attr, None)
        if child is not None and not isinstance(child, (str, bool)):
            yield child
    for attr in ("args", "operands", "kwargs"):
        for item in getattr(node, attr, None) or ():
            # kwargs are (name, value) pairs; take the value.
            yield item[1] if isinstance(item, tuple) and len(item) == 2 else item


def _binds_to_aggregate(parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> bool:
    """Whether ``parsed`` binds to a value carrying an aggregate or transform; a bind error is the binder's to report."""
    try:
        bound = bind_expr(parsed=parsed, scope=scope, bundle=bundle)
    except SlayerError:
        return False
    return any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(bound.value_key))


def _expr_has_metric_ref(
    node, *, metric_names: FrozenSet[str], scope, bundle,
) -> bool:
    """Whether ``node`` reads an aggregate: an aggregation, a transform, or a saved metric whose formula does."""
    if node is None:
        return False
    if isinstance(node, (AggCall, TransformCall, Filtered)):
        return True
    if isinstance(node, Ref) and node.name in metric_names:
        return _binds_to_aggregate(node, scope=scope, bundle=bundle)
    # A dotted leaf resolving to a saved metric on the terminal dataset is a metric ref too.
    if isinstance(node, DottedRef) and _resolve_saved_metric_ref(
        scope=scope, bundle=bundle, expression=qualified_reference(*node.parts),
    ) is not None:
        return _binds_to_aggregate(node, scope=scope, bundle=bundle)
    return any(
        _expr_has_metric_ref(
            child, metric_names=metric_names, scope=scope, bundle=bundle,
        )
        for child in _iter_expr_children(node)
    )


def _reject_metric_refs_for_raw_rows(
    *, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> None:
    """Raw-rows mode (``distinct_dimension_values=False``): reject any metric reference in filters/order."""
    src = scope.population
    # A name a dimension of the query declares (computed or aliased) is that dimension, not a saved metric.
    declared = set(declared_names(query, datasets=bundle.datasets_by_name))
    metric_names: FrozenSet[str] = frozenset(
        m.name for m in (src.metrics if src is not None else []) if m.name and m.name not in declared
    )
    _reject_metric_refs_in_filters(
        query=query, metric_names=metric_names, scope=scope, bundle=bundle,
    )
    _reject_metric_refs_in_order(
        query=query,
        metric_names=metric_names,
        source_name=getattr(src, "name", None),
        scope=scope,
        bundle=bundle,
    )


def _reject_metric_refs_in_filters(
    *, query: SlayerQuery, metric_names: FrozenSet[str], scope,
    bundle: ResolvedSourceBundle,
) -> None:
    for f in (query.filter_conditions):
        if not isinstance(f, str):
            continue
        try:
            parsed = parse_expr(f)
        except Exception:  # noqa: BLE001 — binder reports parse errors properly
            continue
        check_raw_rows_filter_metric_ref(
            offending=f if _expr_has_metric_ref(
                parsed, metric_names=metric_names, scope=scope, bundle=bundle,
            ) else None,
        )


def _parse_order_expression(raw: str):
    try:
        return parse_expr(raw)
    except Exception:  # noqa: BLE001 — binder reports parse errors properly
        return None


def _reject_metric_refs_in_order(
    *,
    query: SlayerQuery,
    metric_names: FrozenSet[str],
    source_name: Optional[str],
    scope,
    bundle: ResolvedSourceBundle,
) -> None:
    for item in (query.order or []):
        raw = item.raw_expression
        if raw:
            parsed = _parse_order_expression(raw)
            check_raw_rows_order_metric_ref(
                contains=raw if parsed is not None and _expr_has_metric_ref(
                    parsed, metric_names=metric_names, scope=scope, bundle=bundle,
                ) else None,
            )
        if item.ref is not None:
            _reject_metric_ref_in_order_ref(
                ref=item.ref, metric_names=metric_names, source_name=source_name, scope=scope, bundle=bundle,
            )


def _reject_metric_ref_in_order_ref(
    *, ref: FieldRef, metric_names: FrozenSet[str], source_name: Optional[str], scope, bundle: ResolvedSourceBundle,
) -> None:
    name = ref.name
    aggregating = partial(_binds_to_aggregate, scope=scope, bundle=bundle)
    check_raw_rows_order_metric_ref(
        saved_name=name if name and name in metric_names and aggregating(parse_expr(ref.spelling)) else None,
        source_name=source_name,
    )
    # A dotted ORDER BY field whose leaf is a saved metric on the terminal dataset is a metric ref too.
    full = ref.full_name
    check_raw_rows_order_metric_ref(
        saved_dotted=full if full and "." in full and _resolve_saved_metric_ref(
            scope=scope, bundle=bundle, expression=full,
        ) is not None and aggregating(parse_expr(ref.spelling)) else None,
    )


def _map_bound_keys(
    key_fn: Callable[[ValueKey], ValueKey],
    *,
    declared_metrics: List[DeclaredMetric],
    bound_filters: List[BoundFilter],
    order_specs: List[OrderSpec],
    skip_dimensions: bool = False,
    filter_texts: Sequence[Optional[str]] = (),
) -> Tuple[List[DeclaredMetric], List[BoundFilter], List[OrderSpec]]:
    """Each root mapped by ``key_fn``, a refusal it raises placed at the root's native entry."""
    def mapped(entry: Optional[QueryPart], vk: ValueKey) -> ValueKey:
        with located(entry):
            return key_fn(vk)

    new_metrics = [
        dm.model_copy(update={"bound": BoundExpr(
            value_key=(
                dm.bound.value_key if (skip_dimensions and dm.is_dimension)
                else mapped(dm.origin, dm.bound.value_key)
            ),
            routed_dotted=dm.bound.routed_dotted,
        )})
        for dm in declared_metrics
    ]
    texts = [*filter_texts, *([None] * (len(bound_filters) - len(filter_texts)))]
    new_filters = []
    for bf, text in zip(bound_filters, texts):
        new_vk = mapped(QueryPart(kind=PartKind.FILTERS, name=text) if text else None, bf.value_key)
        new_filters.append(
            BoundFilter(
                value_key=new_vk,
                phase=bf.phase,
                referenced_keys=tuple(walk_value_keys(new_vk)),
            )
        )
    new_specs = [
        OrderSpec(
            bound=BoundExpr(
                value_key=mapped(QueryPart(kind=PartKind.ORDER, index=i), spec.bound.value_key),
                routed_dotted=spec.bound.routed_dotted,
            ),
            direction=spec.direction,
            nulls=spec.nulls,
        )
        for i, spec in enumerate(order_specs)
    ]
    return new_metrics, new_filters, new_specs


def _resolved_relative_grains(
    declared_metrics: List[DeclaredMetric], *, bound_filters: List[BoundFilter], order_specs: List[OrderSpec],
    n_grain: int, unshown: Sequence[ValueKey],
) -> Tuple[List[DeclaredMetric], List[BoundFilter], List[OrderSpec]]:
    """Every relative grain resolved against its context grain; a dimension's context is none (semantics Axiom 5)."""
    query_grain = Grain.of([*(dm.bound.value_key for dm in declared_metrics[:n_grain]), *unshown])
    dims = [
        _rekeyed(dm, resolve_relative_grains(dm.bound.value_key, context=None, query_grain=query_grain,
                                              location=f"dimension {dm.declared_name!r}"))
        for dm in declared_metrics[:n_grain]
    ]
    rest, bound_filters, order_specs = _map_bound_keys(
        lambda vk: resolve_relative_grains(vk, context=query_grain, query_grain=query_grain),
        declared_metrics=declared_metrics[n_grain:], bound_filters=bound_filters, order_specs=order_specs,
    )
    return [*dims, *rest], bound_filters, order_specs


def _bind_inner_restriction(
    restriction: InnerRestriction, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> BoundFilter:
    """``restriction`` bound exactly as its filter written in the query; a product read never reaches it."""
    host = scope.population
    if host is not None and host.unrelated_datasets:
        host = host.with_unrelated(frozenset())
        scope, bundle = DatasetScope(population=host), bundle.model_copy(update={"population": host})
    try:
        node = Cmp(
            op="is not", left=DottedRef(parts=restriction.parts, quoted=False),
            right=Literal(value=None), single_eq=False,
        )
        return bind_filter(parsed=node, scope=scope, bundle=bundle)
    except AmbiguousRelationshipPathError as exc:
        raise AmbiguousRelationshipPathError(
            source_dataset=exc.source_dataset, target_dataset=exc.target_dataset, candidates=exc.candidates,
            token=exc.token, context=f"The {restriction.label}", source_spelling=exc.source_spelling,
            target_spelling=exc.target_spelling, lost_name=exc.lost_name,
        ) from exc
    except UnresolvableDimensionRelationshipError as exc:
        raise UnresolvableDimensionRelationshipError(
            reference=exc.reference, root_dataset=exc.root_dataset, reason=f"the {restriction.label}: {exc.reason}",
            suggested_path=exc.suggested_path,
        ) from exc
    except UnknownReferenceError as exc:
        raise QueryExtensionError(
            f"The {restriction.label} restricts the population, but no relationship path reaches "
            f"{restriction.dataset!r} from it."
        ) from exc


def bind_query_inputs(  # NOSONAR(S3776) — one cohesive bind pass. The stages are strictly sequential and share the growing `declared_metrics` / `bound_filters` / `order_specs` triple: parse+bind, time-key attachment, sugar lowering, rank-partition validation. Splitting them would thread the same three lists through four signatures without removing a branch.
    *,
    query: SlayerQuery,
    bundle: ResolvedSourceBundle,
    scope: Optional[DatasetScope] = None,
    checks: bool = True,
    defer_routes: bool = False,
) -> PreboundQuery:
    """Parse and bind every text surface of a ``SlayerQuery`` (the only door into the parser); returns fully-normalized keys. Dataset filters excluded (scope-owned). ``checks=False`` skips the operand-grain and ranking-key checks; ``defer_routes`` binds a reference the host reaches by more than one path from its anchor's frame (``PreboundQuery.unrouted``)."""
    if defer_routes:
        with deferring_routes() as pending:
            prebound = bind_query_inputs(query=query, bundle=bundle, scope=scope, checks=checks)
        kept = _bound_keys(prebound) & set(pending) if pending else set()
        return prebound.model_copy(update={"unrouted": {k: e for k, e in pending.items() if k in kept}}) if kept \
            else prebound
    query = unfilled_query(query)
    if scope is None:
        scope = resolve_scope(bundle=bundle)
    check_spine_clash(clash=bundle.spine_clash and is_spine_query(query))
    _check_field_granularities(bundle=bundle)
    _check_filled_entries(query)
    _check_dimension_calls(query, bundle=bundle)
    query = _dedupe_equivalent_time_dimensions(query, scope=scope, bundle=bundle)
    query = _dedupe_spelling_twin_dimensions(query, scope=scope, bundle=bundle)

    # Runs BEFORE binding so the targeted error wins over the binder's generic one.
    if query.distinct_dimension_values is False:
        _reject_metric_refs_for_raw_rows(query=query, scope=scope, bundle=bundle)

    declared_metrics, names, members = _declared_metrics_from_query(query=query, scope=scope, bundle=bundle)
    column_reads = _uncoerced_column_reads(declared_metrics)
    n_dims = len(query.dimensions or []) - len(members)
    dimension_fills = _dimension_fills(query, declared_metrics=declared_metrics, members=members, n_dims=n_dims,
                                       scope=scope, bundle=bundle, names=names)
    n_tds = len(query.time_dimensions or [])
    unshown = _unshown_grain(members, query=query, shown=[dm.bound.value_key for dm in declared_metrics[:n_dims]],
                             scope=scope, bundle=bundle)

    def _grain_keys(dms: Sequence[DeclaredMetric]) -> List[ValueKey]:
        """The query's grain members: the shown dimensions, the unshown ones, the time dimensions."""
        keys = [dm.bound.value_key for dm in dms[:n_dims + n_tds]]
        return [*keys[:n_dims], *unshown, *keys[n_dims:]]

    _, _td_alias_dms, _agg_dms = partition_declared_metrics(
        declared_metrics=declared_metrics, n_dims=n_dims, n_time_dimensions=n_tds,
    )

    # Filter list in WHERE order: date_range, dataset filters (Mode-A SQL), then user query filters.
    bound_filters: List[BoundFilter] = []
    # Parallel original filter text (None for date_range bounds), for semi-join push entries.
    bound_filter_texts: List[Optional[str]] = []

    # 1. date_range filters (one per TD with a date_range)
    for i, td in enumerate(query.time_dimensions or []):
        with stale_spelling_position(f"time_dimensions[{i}]"):
            if not td.date_range:
                continue
            # A stage date_range filters the stage's rows on its bare field, exactly
            # as a dataset-scope range filters a dataset's rows.
            bf = _build_date_range_filter(td=td, scope=scope, bundle=bundle, names=names)
            bound_filters.append(bf)
            bound_filter_texts.append(None)
    n_date_range = len(bound_filters)

    # 2. SlayerDataset.filters — lifted from scope in plan_query, not here.

    # 3. user query filters (Mode-B DSL). Dedupe by bound key (first wins) so the
    #    alias and aggregate-expression forms of a ref don't duplicate the HAVING clause.
    for i, f in enumerate(query.filter_conditions):
        with stale_spelling_position(f"filter[{i}]"):
            if not isinstance(f, str):
                continue
            bf = bind_filter(parsed=parse_bound_expr(f, query.bound_variables), scope=scope, bundle=bundle, names=names)
            dup = next((j for j, existing in enumerate(bound_filters) if existing.value_key == bf.value_key), None)
            if dup is None:
                bound_filters.append(bf)
                bound_filter_texts.append(f)
            elif _written_literals(bf.value_key) > _written_literals(bound_filters[dup].value_key):
                # The query's own spelling replaces one a saved metric wrote, so its literals stay checked.
                bound_filters[dup], bound_filter_texts[dup] = bf, f

    # 4. query-declared INNER joins, each the field filter "its target is matched".
    for restriction in bundle.inner_restrictions:
        bf = _bind_inner_restriction(restriction, scope=scope, bundle=bundle)
        if not any(existing.value_key == bf.value_key for existing in bound_filters):
            bound_filters.append(bf)
            bound_filter_texts.append(qualified_reference(*restriction.parts) + " is not null")

    order_specs = []
    _td_buckets = [(td, dm.bound) for td, dm in zip(query.time_dimensions or [], _td_alias_dms)]
    written_population = _written_population(query, scope=scope)
    query_aliases = frozenset(e.alias for e in [*(query.dimensions or []), *(query.time_dimensions or []),
                                                *(query.metrics or [])] if e.alias)
    host = scope.population
    members_of_host = [] if host is None else [*(f.name for f in host.fields),
                                                *(m.name for m in host.metrics or [] if m.name)]
    # A dataset dimension's default-order item is its dataset, ordered by its row identity after the shown columns.
    dataset_items = {t for i, d in enumerate(query.dimensions or []) if i in members
                     for t in (_dimension_text(d), d.field)}
    orders = [o for o in query.order or [] if not (o.implied and o.field in dataset_items)]
    for i, o in enumerate(orders):
        # An implied (default) order item was never written: it records no spelling.
        with stale_spelling_position(None if o.implied else f"order[{i}]"):
            order_ref = o.ref
            # A ``date_trunc('<unit>', expr)`` order key sorts by the projected time
            # dimension's bucket — resolved to its field binding.
            raw_order = o.raw_expression
            gran_parts = granularity_call_parts(raw_order) if raw_order else None
            _order_gran = (
                resolve_granularity(gran_parts[1], defined=bundle.granularities)
                if gran_parts is not None else None
            )
            if raw_order and gran_parts is not None and _order_gran is not None:
                _col, _gran = gran_parts
                matching_td = _projected_bucket_td(
                    expr=_col, granularity=_order_gran, buckets=_td_buckets, scope=scope, bundle=bundle, names=names,
                )
                bucket = None if matching_td is not None else bind_expr(
                    parsed=parse_bound_expr(raw_order, query.bound_variables), scope=scope, bundle=bundle, names=names,
                )
                if bucket is not None and bucket.value_key.phase is not Phase.ROW:
                    # A bucket of an aggregate or transform is an ordinary expression order key.
                    order_specs.append(OrderSpec(bound=bucket, direction=o.direction, nulls=o.nulls or "default"))
                    continue
                if matching_td is None:
                    check_spine_plain_use(
                        offender=o.raw_expression if _text_reads_spine(_col, scope=scope) else None,
                        position="order key",
                    )
                    raise GranularityCallError(
                        f"Order key date_trunc('{_gran}', {_col}) has no matching projected time "
                        f"dimension. Project date_trunc('{_gran}', {_col}) in dimensions to order by its bucket."
                    )
                order_specs.append(OrderSpec(bound=matching_td, direction=o.direction, nulls=o.nulls or "default"))
                continue
            entry_read = _result_key_read(order_ref, declared_metrics=declared_metrics, column_reads=column_reads,
                                          roots=(query.population_name, written_population), members=members_of_host,
                                          aliases=query_aliases)
            if entry_read is not None:
                order_specs.append(OrderSpec(bound=entry_read, direction=o.direction, nulls=o.nulls or "default"))
                continue
            # A reference reads a name of the query, else binds in full (a dotted one never as the host's field).
            if o.raw_expression:
                order_parsed = parse_bound_expr(o.raw_expression, query.bound_variables)
            else:
                order_parsed = parse_expr(order_ref.spelling if order_ref is not None else o.field)
            bo = bind_expr(parsed=order_parsed, scope=scope, bundle=bundle, names=names)
            order_specs.append(OrderSpec(bound=bo, direction=o.direction, nulls=o.nulls or "default"))

    declared_metrics, bound_filters, order_specs = _resolved_relative_grains(
        declared_metrics, bound_filters=bound_filters, order_specs=order_specs, n_grain=n_dims + n_tds,
        unshown=unshown,
    )
    _fill_grain = Grain.of(_grain_keys(declared_metrics))
    _fill_types = scope_field_type(scope=scope, bundle=bundle)
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: normalized_fills(vk, query_grain=_fill_grain, field_type=_fill_types),
        declared_metrics=declared_metrics, bound_filters=bound_filters, order_specs=order_specs,
    )
    column_reads = _uncoerced_column_reads(declared_metrics)
    _, _, _agg_dms = partition_declared_metrics(
        declared_metrics=declared_metrics, n_dims=n_dims, n_time_dimensions=n_tds,
    )
    bound_filters, order_specs = _read_coerced_columns(
        declared_metrics=_agg_dms, bound_filters=bound_filters, order_specs=order_specs, column_reads=column_reads,
    )
    field_type = scope_field_type(scope=scope, bundle=bundle)
    zoned = scope_zoned_timestamp(scope=scope, bundle=bundle)
    lists = _list_typing(scope=scope, bundle=bundle)
    # A list has no sort order: the default order skips it.
    order_specs = [
        spec for o, spec in zip(orders, order_specs, strict=True)
        if not (o.implied and lists.is_list(spec.bound.value_key))
    ]
    if any(o.implied for o in query.order or []):
        order_specs += [OrderSpec(bound=BoundExpr(value_key=k)) for k in unshown]
    for entry, root in _located_roots(declared_metrics=declared_metrics, bound_filters=bound_filters,
                                      filter_texts=bound_filter_texts, order_specs=order_specs):
        with located(entry):
            check_list_operands(roots=[root], typing=lists)
    for i, spec in enumerate(order_specs):
        with located(QueryPart(kind=PartKind.ORDER, index=i)):
            check_list_order_key(key=spec.bound.value_key, typing=lists)
    check_date_operands(
        roots=[
            *(dm.bound.value_key for dm in declared_metrics),
            *(bf.value_key for bf in bound_filters),
            *(spec.bound.value_key for spec in order_specs),
        ],
        field_type=field_type,
    )
    notices = date_only_notices(
        [
            *(dm.bound.value_key for dm in declared_metrics),
            *(bf.value_key for bf in bound_filters),
            *(spec.bound.value_key for spec in order_specs),
        ],
        field_type=field_type, variables=query.date_variables,
    )
    # Every time point resolves against the execution's one clock reading.
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: coerce_zoned_comparisons(
            coerce_text_numbers(
                coerce_list_arguments(
                    resolve_time_points(vk, field_type=field_type, now=bundle.now, units=bundle.granularities),
                    typing=lists,
                ),
                field_type=field_type,
            ),
            zoned=zoned, field_type=field_type,
        ),
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
    )
    typed_roots = [
        *(dm.bound.value_key for dm in declared_metrics),
        *(bf.value_key for bf in bound_filters),
        *(spec.bound.value_key for spec in order_specs),
    ]
    check_conditional_branches(roots=typed_roots, field_type=field_type)
    check_time_of_day_operands(roots=typed_roots, field_type=field_type)
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: canonical_list_reads(vk, typing=lists),
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
    )
    will_group_by = _will_group_by(query)
    declared_metrics = [
        _rekeyed(dm, canonical_list_dimension(dm.bound.value_key, typing=lists, will_group_by=will_group_by))
        if i < n_dims else dm
        for i, dm in enumerate(declared_metrics)
    ]
    list_reads = whole_list_reads(
        dimensions=[*(dm.bound.value_key for dm in declared_metrics[:n_dims]), *unshown],
        roots=[
            *(dm.bound.value_key for dm in declared_metrics),
            *(bf.value_key for bf in bound_filters),
            *(spec.bound.value_key for spec in order_specs),
        ],
    )
    absent_values = absent_value_notices(
        [(entry or QueryPart(kind=PartKind.FILTERS), root) for entry, root in _located_roots(
            declared_metrics=declared_metrics, bound_filters=bound_filters, filter_texts=bound_filter_texts,
            order_specs=order_specs)],
        sampled=_sampled_fields(scope=scope, bundle=bundle), folds=bundle_dialect(bundle).folds_text_equality,
    )
    declared_metrics = _retyped_after_coercion(
        declared_metrics, n_grain=n_dims + n_tds, scope=scope, bundle=bundle,
    )
    granularity_conflicts: List[GranularityConflict] = []
    if query.whole_periods_only:
        check_whole_periods_axis(
            has_time_dimension=bool(n_tds),
            remedy=first_bucket_remedy(dm.bound.value_key for dm in declared_metrics[:n_dims]),
        )
        bound_filters, bound_filter_texts, n_date_range, granularity_conflicts = _snap_whole_periods(
            bound_filters=bound_filters, bound_filter_texts=bound_filter_texts,
            n_date_range=n_date_range, now=bundle.now,
            td_keys=[
                dm.bound.value_key for dm in partition_declared_metrics(
                    declared_metrics=declared_metrics, n_dims=n_dims, n_time_dimensions=n_tds,
                )[1]
            ],
            field_type=field_type,
        )

    # Attach the active TD as time_key on every time-needing TransformKey the binder left at None.
    active_td_key: Optional[TimeTruncKey] = None
    active_td = _resolve_main_time_dimension(
        query=query, dataset=scope.population, root=root_spelling(scope),
        names=_time_dimension_names(query, scope=scope, bundle=bundle),
        named=lambda target: _named_time_dimension(target, names=names, buckets=_td_buckets),
    )
    if active_td is not None:
        atd_key = next(b.value_key for td, b in _td_buckets if td is active_td)
        assert isinstance(atd_key, TimeTruncKey)
        active_td_key = atd_key

    _context = Grain.of(_grain_keys(declared_metrics))
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: attach_time_axes(vk, context=_context, query_grain=_context, active=active_td_key),
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
        filter_texts=bound_filter_texts,
    )

    # Any time-needing transform still at time_key=None means no resolvable TD.
    axis_remedy = first_bucket_remedy(dm.bound.value_key for dm in declared_metrics[:n_dims])
    for entry, root in _located_roots(declared_metrics=declared_metrics, bound_filters=bound_filters,
                                      filter_texts=bound_filter_texts, order_specs=order_specs):
        with located(entry):
            check_time_transforms_resolved(roots=[root], remedy=axis_remedy)

    # Transform-input typing runs pre-lowering, where change/change_pct are still
    # single nodes (their desugar duplicates the offending input).
    _proj_dim_dms, _proj_td_dms, _ = partition_declared_metrics(
        declared_metrics=declared_metrics, n_dims=n_dims, n_time_dimensions=n_tds,
    )
    projected_grain_keys = frozenset([*(dm.bound.value_key for dm in (*_proj_dim_dms, *_proj_td_dms)), *unshown])
    for entry, root in _located_roots(declared_metrics=declared_metrics, bound_filters=bound_filters,
                                      filter_texts=bound_filter_texts, order_specs=order_specs):
        with located(entry):
            check_transform_inputs(roots=[root], projected_grain_keys=projected_grain_keys,
                                   witness=query_grain_witness(scope=scope, bundle=bundle))

    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: _resolve_shift_units(vk, bundle=bundle),
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
    )

    # Sugar lowering runs AFTER patching so the desugared time_shift inherits the patched time_key.
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lower_sugar_transforms,
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
    )

    # Validate every rank-family partition_by field resolves to a query dim/td, rewriting a td source field to its bucket TimeTruncKey. Runs BEFORE interning.
    _dim_dms, _td_dms, _ = partition_declared_metrics(
        declared_metrics=declared_metrics, n_dims=n_dims, n_time_dimensions=n_tds,
    )
    _dim_key_set = {*(dm.bound.value_key for dm in _dim_dms), *unshown}
    # A source field at two granularities maps to two buckets — a bare partition_by is then ambiguous.
    _td_by_source: Dict[ValueKey, TimeTruncKey] = {}
    _td_ambiguous_sources: set = set()
    _td_key_set: set[TimeTruncKey] = set()  # every projected bucket, not one per field
    for dm in _td_dms:
        vk = dm.bound.value_key
        if not isinstance(vk, TimeTruncKey):
            continue
        # Ambiguous only if the same field already mapped to a DIFFERENT bucket.
        if vk.source in _td_by_source and _td_by_source[vk.source] != vk:
            _td_ambiguous_sources.add(vk.source)
        _td_by_source[vk.source] = vk
        _td_key_set.add(vk)
    _available_dims = [RemedyReference(native=dm.listed_name, entry=dm.origin) for dm in (*_dim_dms, *_td_dms)]

    _query_grain = Grain.of([*_dim_key_set, *_td_key_set])

    # An aggregate's "must be a query dimension" rule is positional — judged by the
    # checker after typing. A transform nested in an attached operand declares an
    # internal producer grain, so its partition keys need not be query dimensions.
    _reagg_operand_keys = attached_operand_keys([
        *[dm.bound.value_key for dm in declared_metrics],
        *[bf.value_key for bf in bound_filters],
        *[sp.bound.value_key for sp in order_specs],
    ])

    _witness = query_grain_witness(scope=scope, bundle=bundle)
    # A dimension's transform is judged against its operand grain alone: the query grain holds the dimension itself.
    _dimension_transforms = frozenset(
        k for dm in declared_metrics[:n_dims + n_tds] for k in walk_value_keys(dm.bound.value_key)
        if isinstance(k, TransformKey)
    )

    def _validate_partition_keys(key: AggregateKey | TransformKey) -> Grain:
        label = (
            QueryPart(kind=PartKind.TRANSFORM, name=key.op) if isinstance(key, TransformKey)
            else QueryPart(kind=PartKind.AGGREGATION, name=key.agg)
        )
        lenient = isinstance(key, AggregateKey) or key in _reagg_operand_keys or key in _dimension_transforms
        new_pks = []
        for pk in key.partition_keys or ():
            if _witness(key=pk, grain=Grain.EMPTY) is None:
                continue  # constant on the population: it adds no partition (semantics Axiom 5)
            check_partition_rows_keyed(label=label, pk=pk, dataset=_rows_dataset(pk, scope=scope, bundle=bundle))
            # An unattributable aggregate key resolves at the mode gate; a transform's keys
            # are determined by its operand grain, a re-aggregation outer's are judged against its operand.
            if isinstance(key, AggregateKey) and not is_reaggregation_key(key):
                assert_partition_key_analysable(pk=pk, label=label, scope=scope, bundle=bundle)
            # An ungrained aggregate nested in the key takes the query grain (Axiom 9).
            settled = default_nested_grains(pk, query_grain=_query_grain, active_bucket=active_td_key, pinned=True)
            is_query_dim = pk in _dim_key_set or pk in _td_key_set or (
                (isinstance(key, TransformKey) or isinstance(pk, TimeTruncKey))
                and _witness(key=settled, grain=_query_grain) is None)
            bucket = _td_by_source.get(pk)
            check_partition_key_resolves(
                label=label, pk=pk, is_query_dim=is_query_dim,
                ambiguous=pk in _td_ambiguous_sources,
                maps_to_bucket=bucket is not None, lenient=lenient,
                available_dims=_available_dims, inner_level=key in _reagg_operand_keys,
            )
            # td source col -> bucket; else the key itself (query dim / td bucket, or lenient finer-grain producer key)
            new_pks.append(bucket if not is_query_dim and bucket is not None else pk)
        return Grain.of(new_pks)

    def _rw(vk: ValueKey) -> ValueKey:
        return rewrite_rank_partition_keys(vk, rewrite_fn=_validate_partition_keys)

    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        _rw,
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
        filter_texts=bound_filter_texts,
    )
    # A ranked aggregation's grain drops its ranking key (semantics Axiom 5), before any grain is read: the
    # dimensions settle first, and every other position reads them, and the grain, as settled.
    def _settle(vk: ValueKey) -> ValueKey:
        return settle_ranked_grains(vk, query_grain=_query_grain, active_bucket=active_td_key, row_default_key=_default_key)

    _default_key = _row_default_key_resolver(
        row_keys=_grain_keys(declared_metrics), scope=scope, bundle=bundle,
    )
    n_grain = n_dims + n_tds
    settled_dims = [_settle(dm.bound.value_key) for dm in declared_metrics[:n_grain]]
    renamed = {dm.bound.value_key: s for dm, s in zip(declared_metrics, settled_dims) if s != dm.bound.value_key}
    _query_grain = Grain.of([*settled_dims, *unshown])
    if renamed:
        declared_metrics, bound_filters, order_specs = _map_bound_keys(
            lambda vk: substitute_value_keys(key=vk, mapping=renamed),
            declared_metrics=declared_metrics,
            bound_filters=bound_filters,
            order_specs=order_specs,
            skip_dimensions=True,
        )
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: default_nested_grains(vk, query_grain=_query_grain, active_bucket=active_td_key),
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
        skip_dimensions=True,
    )
    # collected after the defaulting, so a written aggregate compares with its nested grains defaulted too
    _written = written_grained_aggregates([
        *settled_dims, *(dm.bound.value_key for dm in declared_metrics[n_grain:]),
        *(bf.value_key for bf in bound_filters), *(sp.bound.value_key for sp in order_specs),
    ])
    declared_metrics, bound_filters, order_specs = _map_bound_keys(
        lambda vk: _settle(unmark_written_grains(vk, written=_written)),
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        order_specs=order_specs,
        skip_dimensions=True,
    )
    declared_metrics = [
        dm.model_copy(update={"bound": dm.bound.model_copy(update={"value_key": s})})
        for dm, s in zip(declared_metrics, settled_dims)
    ] + declared_metrics[n_grain:]
    if checks:
        _check_bound_keys(declared_metrics, bound_filters=bound_filters, order_specs=order_specs,
                          query_grain=_query_grain, active_bucket=active_td_key, scope=scope, bundle=bundle)
    declared_metrics, bound_filters, order_specs, main_time_key, unshown = _home_value_positions(
        declared_metrics, bound_filters=bound_filters, order_specs=order_specs, n_grain=n_dims + n_tds,
        n_date_range=n_date_range, active_td_key=active_td_key, scope=scope, bundle=bundle, unshown=unshown,
    )

    return PreboundQuery(
        declared_metrics=declared_metrics,
        bound_filters=bound_filters,
        bound_filter_texts=bound_filter_texts,
        n_date_range=n_date_range,
        order_specs=order_specs,
        main_time_key=main_time_key,
        n_dims=n_dims,
        n_time_dimensions=n_tds,
        unshown_dimensions=unshown,
        limit=query.limit,
        offset=query.offset,
        distinct_dimension_values=query.distinct_dimension_values,
        mode_policy=ModePolicy.resolve(query.to_many_handling),
        ranking_candidates=tuple(_grain_keys(declared_metrics)),
        granularity_conflicts=granularity_conflicts,
        whole_list_reads=list_reads,
        date_only_notices=notices,
        absent_values=absent_values,
        written_population=written_population,
        added_names=query.added_names,
        dimension_fills=dimension_fills,
    )


def _check_filled_entries(query: SlayerQuery) -> None:
    """Refuse a filled dimension in raw-row mode, or listed beside its own key unfilled."""
    filled = [(e, e.fill) for e in [*(query.dimensions or []), *(query.time_dimensions or [])] if e.fill is not None]
    if not filled:
        return
    if query.distinct_dimension_values is False:
        raise filled_raw_rows_error(filled[0][1].written)
    def key(e: QueryDimension | TimeDimension) -> Tuple[str, Any]:
        bucket = None if isinstance(e, QueryDimension) else e.granularity
        return quote_blind_metric_text(parse_expr(e.field)), bucket

    keys = Counter(key(e) for e in [*(query.dimensions or []), *(query.time_dimensions or [])])
    for e, fill in filled:
        if keys[key(e)] > 1:
            raise filled_dimension_error(fill.written, problem=f"{e.field} is also listed unfilled; list it once")


def _dimension_fills(
    query: SlayerQuery, *, declared_metrics: Sequence[DeclaredMetric], members: Mapping[int, Any], n_dims: int,
    scope: DatasetScope, bundle: ResolvedSourceBundle, names: QueryNames,
) -> Tuple[Tuple[int, ValueKey], ...]:
    """Each filled dimension's position in ``declared_metrics`` and its fill set's values (semantics 12.6); a fill of
    a spine bucket is that bucket."""
    positions = [i for i in range(len(query.dimensions or [])) if i not in members]
    entries: List[Tuple[int, Any]] = [(p, (query.dimensions or [])[i]) for p, i in enumerate(positions)]
    entries += [(n_dims + j, td) for j, td in enumerate(query.time_dimensions or [])]
    return tuple((position, _fill_values(fill, member=declared_metrics[position].bound.value_key, query=query,
                                         scope=scope, bundle=bundle, names=names))
                 for position, entry in entries
                 if (fill := entry.fill) is not None and not (fill.values is None and reads_spine(entry.field)))


def _fill_values(
    fill: DimensionFill, *, member: ValueKey, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames,
) -> ValueKey:
    """The values a filled dimension's fill set reads: ``V``, else its key's own."""
    if member.phase is not Phase.ROW:
        raise filled_dimension_error(fill.written, problem=f"its key {key_display(member)} is aggregate-valued; "
                                     "a fill lists a row-level expression's values")
    if not any(isinstance(k, (FieldKey, FieldSqlKey)) for k in walk_value_keys(member)):
        raise filled_dimension_error(fill.written, problem="its key reads no dataset, so it has no values to list")
    if fill.values is None:
        values = member.source if isinstance(member, TimeTruncKey) else member
    else:
        values = bind_fill_values(parse_bound_expr(fill.values, query.bound_variables), scope=scope, bundle=bundle,
                                  names=names)
        if not isinstance(values, (FieldKey, FieldSqlKey)):
            raise filled_dimension_error(fill.written, problem=f"{fill.values} is no field; a fill set is the "
                                         "values of one field, a dataset's or a query stage's")
    check_comparable_fill(FillMemberKey(member=member, values=values),
                          field_type=scope_field_type(scope=scope, bundle=bundle))
    return values


# Helpers


def _check_ranking_keys_determined(
    roots: List[ValueKey], *, query_grain: Grain, active_bucket: Optional[TimeTruncKey],
    host: SlayerDataset, bundle: ResolvedSourceBundle,
) -> None:
    """A ranked aggregation's key is a field of its home dataset (semantics Axiom 2.4). Over an aggregate: a grain
    member, a field the grain pins, or an attached value at a grain the operand determines; over rows, an attached
    value at a grain the home's rows determine (row-level keys are judged by closure at plan time)."""
    for k in (k for root in roots for k in walk_value_keys(root)):
        if not isinstance(k, AggregateKey):
            continue
        rk = explicit_ranking_key(k)
        if rk is None or rk == active_bucket:  # the time axis is check_temporal_axis's
            continue
        if is_ranked_over_cells(k):
            _check_key_over_cells(k, rk=rk, query_grain=query_grain, active_bucket=active_bucket, host=host,
                                  bundle=bundle)
        else:
            _check_key_over_rows(k, rk=rk, query_grain=query_grain, active_bucket=active_bucket, host=host,
                                 bundle=bundle)


def _row_default_key_resolver(
    *, row_keys: List[ValueKey], scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Callable[[AggregateKey], Optional[ValueKey]]:
    """A ranked aggregation's default ranking key among the query's dimensions: the first temporal row-level one its
    home determines, by the predicate its explicit key meets (functional-form › Default ranking key)."""
    host = scope.population
    if host is None:
        return lambda _agg: None

    def determined(key: ValueKey, *, path: KeyPath, home: SlayerDataset) -> bool:
        try:
            return grain_member_attributable(
                key=key, target_path=path, root_dataset=home, datasets_by_name=bundle.datasets_by_name, bundle=bundle,
                host_dataset=host, host_name=host.name,
            )
        except UnresolvableDimensionRelationshipError:
            return False

    def resolve(agg: AggregateKey) -> Optional[ValueKey]:
        path = source_anchor_path(agg.source)
        home = walk_key_path(dataset=host, path=path, bundle=bundle) if path else host
        if home is None:
            return None
        candidates = row_keys if not path else [k for k in row_keys if determined(k, path=path, home=home)]
        return temporal_row_dimension_key(row_keys=candidates, source_dataset=host, bundle=bundle)

    return resolve


def _check_key_over_cells(
    k: AggregateKey, *, rk: ValueKey, query_grain: Grain, active_bucket: Optional[TimeTruncKey],
    host: SlayerDataset, bundle: ResolvedSourceBundle,
) -> None:
    operand = transform_operand_grain(k.source, query_grain=query_grain, active_bucket=active_bucket)
    check_ranking_key_determined(term=k, key=rk, home=f"the operand grain ({grain_display(operand)})", determined=all(
        m in operand or grain_determines(
            key=m, grain=operand, host_dataset=host, datasets_by_name=bundle.datasets_by_name, bundle=bundle,
        )
        for m in value_grain(rk, query_grain=query_grain, active_bucket=active_bucket)
    ))


def _check_key_over_rows(
    k: AggregateKey, *, rk: ValueKey, query_grain: Grain, active_bucket: Optional[TimeTruncKey],
    host: SlayerDataset, bundle: ResolvedSourceBundle,
) -> None:
    path = source_anchor_path(k.source)
    home = walk_key_path(dataset=host, path=path, bundle=bundle)
    if home is None:
        return
    check_ranking_key_determined(term=k, key=rk, home=f"the rows of {home.name}", determined=all(
        grain_member_attributable(
            key=m, target_path=path, root_dataset=home, datasets_by_name=bundle.datasets_by_name, bundle=bundle,
            host_dataset=host, host_name=host.name,
        )
        for c in operand_constituents(rk) for m in value_grain(c, query_grain=query_grain, active_bucket=active_bucket)
    ))


def _rows_dataset(key: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[str]:
    """The dataset whose rows a ``StarKey`` names, as the query spells it."""
    if not isinstance(key, StarKey) or scope.population is None:
        return None
    found = walk_key_path(dataset=scope.population, path=key.path, bundle=bundle)
    return found.spelling if found is not None else None


def _home_reading(key: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> ValueKey:
    """``key`` read as a field of its home; a time bucket buckets its homed source."""
    if isinstance(key, TimeTruncKey):
        source = as_home_field(key.source, host_dataset=scope.population, bundle=bundle)
        return key if source == key.source else key.model_copy(update={"source": source})
    return as_home_field(key, host_dataset=scope.population, bundle=bundle)


def _unshown_grain(
    members: Mapping[int, Sequence[ValueKey]], *, query: SlayerQuery, shown: Sequence[ValueKey], scope: DatasetScope,
    bundle: ResolvedSourceBundle,
) -> List[ValueKey]:
    """The dataset dimensions' grain members, in dimension order, each once and none a shown dimension; a keyless
    dataset's or a raw-row query's refused."""
    dims = query.dimensions or []
    for i in sorted(members):
        with located(QueryPart(kind=PartKind.DIMENSIONS, index=i)):
            for k in members[i]:
                check_partition_rows_keyed(label=QueryPart(kind=PartKind.DIMENSIONS, index=i), pk=k,
                                           dataset=_rows_dataset(k, scope=scope, bundle=bundle),
                                           what=f"The dimension {dims[i].field!r}")
            if query.distinct_dimension_values is False and members[i]:
                check_raw_rows_dataset_dimension(entry=dims[i].field, dataset=_member_dataset(
                    members[i][0], written=dims[i].field, scope=scope, bundle=bundle))
    taken = set(shown)
    return [k for k in dict.fromkeys(k for i in sorted(members) for k in members[i]) if k not in taken]


def _dimension_text(d: QueryDimension) -> str:
    """A dimension's default-order spelling: a dataset dimension's dataset as written."""
    return dataset_order_text(d) or d.field


def _member_dataset(key: ValueKey, *, written: str, scope: DatasetScope, bundle: ResolvedSourceBundle) -> str:
    """The dataset a dataset dimension's member ``key`` identifies a row of, as the query spells it."""
    path = getattr(key, "path", None)
    found = walk_key_path(dataset=scope.population, path=path, bundle=bundle) \
        if scope.population is not None and path is not None else None
    return found.spelling if found is not None else written


def _bound_keys(prebound: PreboundQuery) -> Set[ValueKey]:
    """Every key ``prebound`` reads, a filled member's values included."""
    roots = [*(dm.bound.value_key for dm in prebound.declared_metrics), *(bf.value_key for bf in prebound.bound_filters),
             *(spec.bound.value_key for spec in prebound.order_specs), *prebound.ranking_candidates]
    out: Set[ValueKey] = set()
    while roots:
        for k in walk_value_keys(roots.pop()):
            out.add(k)
            if isinstance(k, FillMemberKey) and k.values not in out:
                roots.append(k.values)
    return out


def check_bound_inputs(prebound: PreboundQuery, *, bundle: ResolvedSourceBundle, scope: DatasetScope) -> None:
    """The operand-grain, temporal-axis and ranking-key checks of a query bound without them, judged where its
    statement is emitted (``scope``)."""
    _check_bound_keys(prebound.declared_metrics, bound_filters=prebound.bound_filters,
                      order_specs=prebound.order_specs,
                      query_grain=Grain.of(prebound.grain_keys),
                      active_bucket=prebound.main_time_key, scope=scope, bundle=bundle)


def _check_bound_keys(
    declared_metrics: Sequence[DeclaredMetric], *, bound_filters: Sequence[BoundFilter],
    order_specs: Sequence[OrderSpec], query_grain: Grain, active_bucket: Optional[TimeTruncKey],
    scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> None:
    roots = [*(dm.bound.value_key for dm in declared_metrics), *(bf.value_key for bf in bound_filters),
             *(spec.bound.value_key for spec in order_specs)]
    witness = query_grain_witness(scope=scope, bundle=bundle)
    check_transform_partition_keys_in_operand_grain(
        roots=roots, query_grain=query_grain, active_bucket=active_bucket, witness=witness)
    check_window_keys_in_operand_grain(
        roots=roots, query_grain=query_grain, active_bucket=active_bucket, witness=witness,
        root=scope.population.name if scope.population is not None else None,
    )
    check_temporal_axis(
        list(declared_metrics), bound_filters=list(bound_filters), order_specs=list(order_specs),
        query_grain=query_grain, active_bucket=active_bucket,
    )
    if scope.population is not None:
        _check_ranking_keys_determined(roots, query_grain=query_grain, active_bucket=active_bucket,
                                       host=scope.population, bundle=bundle)


def _home_value_positions(
    declared_metrics: List[DeclaredMetric], *, bound_filters: List[BoundFilter], order_specs: List[OrderSpec],
    n_grain: int, n_date_range: int, active_td_key: Optional[TimeTruncKey], scope: DatasetScope,
    bundle: ResolvedSourceBundle, unshown: Sequence[ValueKey],
) -> Tuple[List[DeclaredMetric], List[BoundFilter], List[OrderSpec], Optional[TimeTruncKey], List[ValueKey]]:
    """Every grain member and row-level order key read as a field of its home (semantics Axiom 13), once binding has
    matched them; the partition and sort keys naming them, and each time dimension's date range, follow."""
    homed: Dict[ValueKey, ValueKey] = {}
    members = [*(dm.bound.value_key for dm in declared_metrics[:n_grain]), *unshown]
    for k in members:
        if (h := _home_reading(k, scope=scope, bundle=bundle)) != k:
            homed[k] = h
    grain = set(members) | set(homed.values())
    homed_unshown = list(dict.fromkeys(homed.get(k, k) for k in unshown))

    def order_key(k: ValueKey) -> ValueKey:
        if k in homed:
            return homed[k]
        if k in grain or any(isinstance(n, (AggregateKey, TransformKey)) for n in walk_value_keys(k)):
            return k
        return as_home_field(k, host_dataset=scope.population, bundle=bundle)

    def follow(k: ValueKey) -> ValueKey:
        return _follow_homed(k, homed=homed)

    declared_metrics = [
        dm.model_copy(update={"bound": dm.bound.model_copy(update={"value_key": homed.get(dm.bound.value_key, dm.bound.value_key)})})
        if i < n_grain else dm
        for i, dm in enumerate(declared_metrics)
    ]
    order_specs = [
        sp.model_copy(update={"bound": sp.bound.model_copy(update={"value_key": order_key(sp.bound.value_key)})})
        for sp in order_specs
    ]
    if not homed:
        return declared_metrics, bound_filters, order_specs, active_td_key, homed_unshown
    grain_dms, rest = declared_metrics[:n_grain], declared_metrics[n_grain:]
    rest, bound_filters, order_specs = _map_bound_keys(
        follow, declared_metrics=rest, bound_filters=bound_filters, order_specs=order_specs,
    )
    sources = {k.source: h.source for k, h in homed.items() if isinstance(k, TimeTruncKey) and isinstance(h, TimeTruncKey)}
    _, ranged, _ = _map_bound_keys(
        lambda k: _substituted(k, mapping=sources), declared_metrics=[], bound_filters=bound_filters[:n_date_range],
        order_specs=[],
    )
    bound_filters = [*ranged, *bound_filters[n_date_range:]]
    homed_td = homed.get(active_td_key) if active_td_key is not None else None
    return ([*grain_dms, *rest], bound_filters, order_specs, cast(Optional[TimeTruncKey], homed_td or active_td_key),
            homed_unshown)


def _substituted(key: ValueKey, *, mapping: Dict[ValueKey, ValueKey]) -> ValueKey:
    if key in mapping:
        return mapping[key]
    return cast(ValueKey, key.map_children(lambda c: _substituted(c, mapping=mapping)))


def _follow_homed(key: ValueKey, *, homed: Dict[ValueKey, ValueKey]) -> ValueKey:
    """``key`` with every partition key and sort key that names a homed grain key replaced by its home reading."""
    rebuilt = cast(ValueKey, key.map_children(lambda c: _follow_homed(c, homed=homed)))
    if isinstance(rebuilt, (AggregateKey, TransformKey)) and rebuilt.partition_keys:
        pks = Grain.of(homed.get(p, p) for p in rebuilt.partition_keys)
        if pks != rebuilt.partition_keys:
            rebuilt = rebuilt.model_copy(update={"partition_keys": pks})
    if isinstance(rebuilt, TransformKey) and (tk := rebuilt.time_key) is not None and tk in homed:
        rebuilt = rebuilt.model_copy(update={"time_key": homed[tk]})
    return rebuilt


def _format_for_dimension(*, scope: DatasetScope, full_name: str) -> Optional[NumberFormat]:
    *path, leaf = name_segments(full_name)
    if scope.population is None or path:
        return None
    col = scope.population.get_field(leaf)
    return col.format if col is not None else None


def _format_for_metric_expression(
    *, scope: DatasetScope, bound, bundle: ResolvedSourceBundle,
) -> Optional[NumberFormat]:
    if scope.population is None:
        return None
    return metric_key_format_description(dataset=scope.population, key=bound.value_key, bundle=bundle)[0]


def _value_field(key: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[DatasetField]:
    """The field whose own values a column's ``key`` takes (queries/column-metadata)."""
    if scope.population is None:
        return None
    return value_field(key, dataset=scope.population, datasets_by_name=bundle.datasets_by_name)


def _field_label(key: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[str]:
    field = _value_field(key, scope=scope, bundle=bundle)
    return field.label if field is not None else None


def _field_description(key: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[str]:
    field = _value_field(key, scope=scope, bundle=bundle)
    return field.description if field is not None else None


def _coercion(
    declared: Optional[DataType], *, inferred: Optional[DataType], native: bool, dialect: SqlDialect,
) -> Optional[DataType]:
    """The type a declared datatype casts a value to; ``None`` when the projection keeps the value as it is."""
    if (
        declared is None or declared == inferred or (declared is DataType.DECIMAL and native)
        or not casts_to(dialect.declared_cast_type(declared), dialect=dialect)
    ):
        return None
    return declared


def _coerced(bound: BoundExpr, *, to: DataType, scope: DatasetScope, bundle: ResolvedSourceBundle) -> BoundExpr:
    """``bound`` cast to the declared ``to``: a value of its own."""
    element = key_element_type(bound.value_key, scope=scope, bundle=bundle) if to is DataType.ARRAY else None
    key = CastKey(source=bound.value_key, type_text=to.name, data_type=to, element_type=element, declared=True)
    return bound.model_copy(update={"value_key": key})


def _uncoerced(bound: BoundExpr) -> BoundExpr:
    """``bound`` before its declared coercion, if any: what the entry's formula text names."""
    key = bound.value_key
    return bound.model_copy(update={"value_key": key.source}) if isinstance(key, CastKey) and key.declared else bound


def _uncoerced_column_reads(declared_metrics: List[DeclaredMetric]) -> Dict[ValueKey, ValueKey]:
    """A stand-in per uncoerced entry whose value another entry coerces, mapped back to that value: a reference by
    the entry's name reads it as its own column, not as the formula's text."""
    coerced = {k.source for dm in declared_metrics if isinstance(k := dm.bound.value_key, CastKey) and k.declared}
    return {
        _column_stand_in(dm): dm.bound.value_key for dm in declared_metrics
        if dm.bound.value_key in coerced and dm.datatype is not None
    }


def _column_stand_in(dm: DeclaredMetric) -> CastKey:
    """Typed as the column, so binding reads the name as it reads the value."""
    assert dm.datatype is not None
    return CastKey(source=dm.bound.value_key, type_text="", data_type=dm.datatype, element_type=dm.element_type)


def _column_read(dm: DeclaredMetric, column_reads: Dict[ValueKey, ValueKey]) -> BoundExpr:
    """What a reference by ``dm``'s name binds to."""
    if dm.datatype is None or dm.bound.value_key not in column_reads.values():
        return dm.bound
    stand_in = _column_stand_in(dm)
    return dm.bound.model_copy(update={"value_key": stand_in}) if stand_in in column_reads else dm.bound


def _read_coerced_columns(
    *, declared_metrics: List[DeclaredMetric], bound_filters: List[BoundFilter], order_specs: List[OrderSpec],
    column_reads: Dict[ValueKey, ValueKey],
) -> Tuple[List[BoundFilter], List[OrderSpec]]:
    """Filters and order keys with a formula's text read as the one column coercing it, a name as its own column
    (queries/column-metadata)."""
    columns: Dict[ValueKey, Dict[ValueKey, str]] = {}
    for dm in declared_metrics:
        key = dm.bound.value_key
        columns.setdefault(_uncoerced(dm.bound).value_key, {}).setdefault(key, dm.public_name or dm.declared_name)
    coerced = {
        original: cols for original, cols in columns.items()
        if any(isinstance(k, CastKey) and k.declared for k in cols)
    }
    if not (coerced or column_reads):
        return bound_filters, order_specs

    def read(key: ValueKey) -> ValueKey:
        if key in column_reads:
            return column_reads[key]
        if isinstance(key, CastKey) and key.declared:
            return key
        cols = coerced.get(key)
        if cols is not None:
            check_coerced_expression_reference(expression=key_display(key), aliases=list(cols.values()))
            return next(iter(cols))
        return cast(ValueKey, key.map_children(read))

    return (
        [bf.model_copy(update={"value_key": read(bf.value_key)}) for bf in bound_filters],
        [o.model_copy(update={"bound": o.bound.model_copy(update={"value_key": read(o.bound.value_key)})})
         for o in order_specs],
    )


def _rekeyed(dm: DeclaredMetric, key: ValueKey) -> DeclaredMetric:
    if key is dm.bound.value_key:
        return dm
    return dm.model_copy(update={"bound": dm.bound.model_copy(update={"value_key": key}), "is_dimension": True})


def _list_typing(*, scope: DatasetScope, bundle: ResolvedSourceBundle) -> ListTyping:
    """The list rules' view of ``scope``: field and element types, element access, the database's list support."""
    def element_access(key: object) -> bool:
        path = tuple(getattr(key, "path", ()) or ())
        if not path or scope.population is None:
            return False
        try:
            chain = follow(root=scope.population, path=path, datasets_by_name=bundle.datasets_by_name)
        except AmbiguousRelationshipPathError:
            return False
        return chain is not None and any(e.lateral is not None for e in chain)

    dialect = bundle_dialect(bundle)
    return ListTyping(
        field_type=scope_field_type(scope=scope, bundle=bundle),
        field_element=scope_field_element(scope=scope, bundle=bundle),
        element_access=element_access, native_lists=dialect.native_lists, database=dialect.database_name,
        list_databases=LIST_DATABASES,
    )


def _type_for_metric_expression(
    *, scope: DatasetScope, bound, bundle: ResolvedSourceBundle,
) -> Optional[DataType]:
    if scope.population is None:
        return None
    return SlotTyping(scope=scope, bundle=bundle).value_type(bound.value_key)


def _retyped_after_coercion(
    declared_metrics: List[DeclaredMetric], *, n_grain: int, scope: DatasetScope,
    bundle: ResolvedSourceBundle,
) -> List[DeclaredMetric]:
    """Inferred computed-dimension and metric types re-derived from their coerced keys."""
    return [
        dm.model_copy(update={"datatype": _type_for_metric_expression(scope=scope, bound=dm.bound, bundle=bundle)})
        if dm.is_dimension or (i >= n_grain and not dm.type_is_explicit) else dm
        for i, dm in enumerate(declared_metrics)
    ]


def _joined_field_type(
    *, source_dataset: SlayerDataset, full_name: str, bundle: ResolvedSourceBundle,
) -> Optional[DataType]:
    *hops, leaf = drop_root_qualifier(name_segments(full_name), source_dataset.spelling, quoted=())
    current = resolved_terminal(
        root=source_dataset, path=tuple(hops),
        datasets_by_name=bundle.datasets_by_name,
    )
    if current is None:
        return None
    col = current.get_field(leaf)
    return col.datatype if col is not None else None


def _type_for_dimension(
    *,
    scope: DatasetScope,
    full_name: str,
    bundle: ResolvedSourceBundle,
) -> Optional[DataType]:
    if scope.population is None:
        return None
    *path, leaf = name_segments(full_name)
    if path:
        return _joined_field_type(
            source_dataset=scope.population, full_name=full_name, bundle=bundle,
        )
    col = scope.population.get_field(leaf)
    return col.datatype if col is not None else None


def _result_key_read(
    ref: Optional[FieldRef], *,
    declared_metrics: List[DeclaredMetric],
    column_reads: Dict[ValueKey, ValueKey],
    roots: Tuple[Optional[str], ...],
    members: Sequence[str],
    aliases: FrozenSet[str],
) -> Optional[BoundExpr]:
    """The column an order key spelling an entry's result key, or its flattened column name, sorts by; ``None`` when
    it spells none, or several entries' (queries/references › A bare name is a metric). A column name qualified by
    the population is a member of the population first; an alias is one name."""
    if ref is None:
        return None
    spellings: Dict[Tuple[str, ...], List[DeclaredMetric]] = {}
    for dm in declared_metrics:
        qualified = not _is_member(dm.declared_name, members=members)
        flat = [(dm.declared_name,), *((root, dm.declared_name) for root in roots if root and qualified)]
        public = [_public_spelling(dm.public_name, aliases=aliases)] if dm.public_name else []
        for spelling in dict.fromkeys(s for s in (*public, *flat) if all(s)):
            spellings.setdefault(spelling, []).append(dm)
    try:
        hit = match_path(parts=ref.parts, declared=spellings, quoted=ref.quoted or [False] * len(ref.parts))
    except AmbiguousReferenceError:
        return None
    entries = spellings.get(hit, []) if hit is not None else []
    reads = {_column_read(dm, column_reads).value_key: dm for dm in entries}
    return _column_read(entries[0], column_reads) if len(reads) == 1 else None


def _public_spelling(public_name: str, *, aliases: FrozenSet[str]) -> Tuple[str, ...]:
    """The segments an order key spells ``public_name`` with: an alias is one name, a result key a reference."""
    return (public_name,) if public_name in aliases else name_segments(public_name)


def _is_member(name: str, *, members: Sequence[str]) -> bool:
    try:
        return match_name(name=name, declared=members, quoted=False) is not None
    except AmbiguousReferenceError:
        return True


def _walk_dotted(
    *, source_dataset: SlayerDataset, hops: Sequence[PathToken], bundle: ResolvedSourceBundle, via: KeyPath = (),
) -> Optional[Tuple[SlayerDataset, KeyPath]]:
    """``(terminal_dataset, canonical hops)`` of ``hops`` from ``source_dataset`` after its canonical route ``via``
    (None on a missing or ambiguous hop); a query path, taken as written."""
    try:
        return walk_terminal(root=source_dataset, path=hops, via=via, datasets_by_name=bundle.datasets_by_name,
                             judge_revisits=False)
    except AmbiguousRelationshipPathError:
        return None


def _route_short_form_saved_metric(
    *, host: SlayerDataset, hops: list[str], leaf: str, bundle: ResolvedSourceBundle
) -> Optional[Tuple[SlayerDataset, str]]:
    """``(terminal_dataset, canonical_ref)`` when a ``len==1`` unresolvable prefix
    short-form routes to its full datasource-scoped path, else None.
    Routing triggers only when the first hop resolves to no edge; an adjacent
    parallel pair is a fail-closed ambiguous hop, not a route. This
    resolver also runs in pre-bind raw-rows validation, so it must not route an
    ambiguous hop there — it returns None and lets binding raise the ambiguity."""
    if len(hops) != 1:
        return None
    datasets_by_name = bundle.datasets_by_name
    datasets_by_name.setdefault(host.name, host)
    try:
        if resolve_hop(
            current=host, token=hops[0], datasets_by_name=datasets_by_name,
        ) is not None:
            return None
    except AmbiguousRelationshipPathError:
        return None
    route = dimension_routing.short_form_route_or_none(
        root=host, target_dataset=hops[0], datasets_by_name=datasets_by_name,
    )
    walked = (
        _walk_dotted(source_dataset=host, hops=list(route), bundle=bundle)
        if route is not None else None
    )
    if walked is None:
        return None
    terminal, canonical = walked
    return terminal, qualified_reference(*[*canonical, leaf])


def _resolve_saved_metric_ref(
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    expression: str,
) -> Optional[Tuple[SlayerDataset, "DatasetMetric", str]]:
    """Return ``(terminal_dataset, metric, canonical_ref)`` if ``expression`` is a
    bare/dotted saved-metric reference (binder resolution order, short-form
    auto-routing included), else None. ``canonical_ref`` is the canonical dotted
    path when routed or respelled, else the expression text, its leaf the metric's declared name."""
    if scope.population is None:
        return None
    host = scope.population
    try:
        node = parse_expr(expression)
    except ValueError:
        return None
    if not isinstance(node, (Ref, DottedRef)):
        return None
    if is_anchored(scope):
        return _resolve_anchored_saved_metric_ref(node, host=host, bundle=bundle)
    parts = drop_root_qualifier(
        (node.name,) if isinstance(node, Ref) else node.parts, host.spelling, quoted=dotted_quoting(node),
    )
    text = qualified_reference(*parts)
    *hops, leaf = parts
    located = (
        _locate_dotted_saved_metric(
            host=host, hops=hops, leaf=leaf, text=text, bundle=bundle,
        )
        if hops else (host, text)
    )
    if located is None:
        return None
    terminal, canonical_ref = located
    mm = terminal.get_metric(leaf)
    return (terminal, mm, _declared_leaf_ref(canonical_ref, leaf=leaf, metric=mm)) if mm is not None else None


def _declared_leaf_ref(ref: str, *, leaf: str, metric: DatasetMetric) -> str:
    """``ref`` (ending in the written ``leaf``) ending in ``metric``'s declared name."""
    return f"{ref[:len(ref) - len(leaf)]}{metric.name}"


def _resolve_anchored_saved_metric_ref(
    node: Ref | DottedRef, *, host: SlayerDataset, bundle: ResolvedSourceBundle,
) -> Optional[Tuple[SlayerDataset, "DatasetMetric", str]]:
    """A query reference's saved metric through the anchor resolver; a bare name or an unresolved path is none."""
    if not isinstance(node, DottedRef):
        return None
    parts, quoted = node.parts, dotted_quoting(node)
    datasets = bundle.datasets_by_name
    anchor = find_anchor(parts[0], quoted=quoted[0], reader=host, datasets_by_name=datasets)
    if anchor is None:
        return None
    *rest, leaf = parts[1:]
    # A saved metric binds from its declaring dataset, reached from its anchor: the reader's route never decides it.
    found = _walk_dotted(source_dataset=anchor, hops=rest, bundle=bundle) if rest else (anchor, ())
    mm = found[0].get_metric(leaf) if found is not None else None
    if found is None or mm is None:
        return None
    return found[0], mm, _declared_leaf_ref(_reader_spelling(parts, anchor=anchor, host=host, bundle=bundle),
                                            leaf=leaf, metric=mm)


def _reader_spelling(
    parts: Tuple[str, ...], *, anchor: SlayerDataset, host: SlayerDataset, bundle: ResolvedSourceBundle,
) -> str:
    """``parts`` spelled along the reader's route to the anchor, else as written."""
    *rest, leaf = parts[1:]
    try:
        reached = anchor_route(reader=host, anchor=anchor, datasets_by_name=bundle.datasets_by_name, rest=parts[1:])
    except UnresolvableDimensionRelationshipError:
        return qualified_reference(*parts)
    via = tuple(reached.route)
    walked = _walk_dotted(source_dataset=host, hops=rest, bundle=bundle, via=via) if via or rest else (host, ())
    return qualified_reference(*parts) if walked is None else qualified_reference(*map(display_token, walked[1]), leaf)


def _locate_dotted_saved_metric(
    *,
    host: SlayerDataset,
    hops: List[str],
    leaf: str,
    text: str,
    bundle: ResolvedSourceBundle,
) -> Optional[Tuple[SlayerDataset, str]]:
    """``(terminal_dataset, canonical_ref)`` for a hop-qualified saved metric."""
    walked = _walk_dotted(source_dataset=host, hops=hops, bundle=bundle)
    if walked is None:
        return _route_short_form_saved_metric(
            host=host, hops=hops, leaf=leaf, bundle=bundle,
        )
    terminal, canonical = walked
    return terminal, (
        text if canonical == tuple(hops) else qualified_reference(*map(display_token, canonical), leaf)
    )


def _names_saved_metric(expression: str, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> bool:
    return _resolve_saved_metric_ref(scope=scope, bundle=bundle, expression=expression) is not None


def _will_group_by(query: SlayerQuery) -> bool:
    return bool(query.metrics) or query.distinct_dimension_values


def _reject_computed_dim_name_collision(*, name: str, query: SlayerQuery) -> None:
    check_computed_dim_name_collision(name=name, query_metric_collision=any(m.alias == name for m in query.metrics or []))


def _bound_with_reads(
    parsed: ParsedExpr, *, replaced: Sequence[ReplacedName], scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames,
) -> Tuple[BoundExpr, Tuple[NameRead, ...]]:
    """``parsed``, an entry's field, bound; with its references that resolved to a metric or a metric entry's alias,
    each as the entry wrote it (``replaced``: the names a step before binding replaced), a model-scoped name first."""
    with collect_name_reads() as reads:
        bound = bind_expr(parsed=parsed, scope=scope, bundle=bundle, names=names)
    return bound, _reads_as_written(reads=reads, whole_key=bound.value_key, parsed=parsed, replaced=replaced,
                                    scope=scope, bundle=bundle, names=names)


def _reads_as_written(
    reads: Sequence[NameRead], *, whole_key: ValueKey, parsed: ParsedExpr, replaced: Sequence[ReplacedName],
    scope: DatasetScope, bundle: ResolvedSourceBundle, names: QueryNames,
) -> Tuple[NameRead, ...]:
    """The binder's ``reads`` of an entry bound to ``whole_key``, spelled as the entry wrote them, after the
    model-scoped names it wrote."""
    whole = isinstance(parsed, (Ref, DottedRef)) and not parsed.evaluated
    qualified = {(canonical_metric_text(parse_expr(r.text)), r.occurrence): r.written
                 for r in replaced if not r.model_metric}
    scoped = [NameRead(spelling=r.written, kind=NameKind.MODEL_METRIC, whole=r.whole, key=whole_key if r.whole else bind_expr(
        parsed=parse_expr(r.text), scope=scope, bundle=bundle, names=names).value_key)
              for r in replaced if r.model_metric]
    seen: Dict[str, int] = {}
    written: List[NameRead] = []
    for r in reads:
        occurrence = seen.get(r.spelling, 0)
        seen[r.spelling] = occurrence + 1
        written.append(r.model_copy(update={"spelling": qualified.get((r.spelling, occurrence), r.spelling),
                                            "whole": whole}))
    return (*scoped, *written)


def _declared_computed_dimension(
    d: QueryDimension,
    *,
    query: SlayerQuery,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: QueryNames,
    alias_texts: Optional[Mapping[str, ParsedExpr]] = None,
    prebound: Optional[Tuple[BoundExpr, Tuple[NameRead, ...]]] = None,
) -> Tuple[DeclaredMetric, Tuple[NameRead, ...]]:
    """Dimension ``d`` as a computed dimension (``prebound``: its reference already bound), with its name reads."""
    key = d.alias or _entry_key(d.template, scope=scope, bundle=bundle, aliases=alias_texts or {})
    name = d.alias or _relative_name(key, scope=scope)
    # A bare name of a metric entry is refused as that name before it collides with it.
    alias_first = prebound is not None and any(r.kind is NameKind.METRIC_ALIAS for r in prebound[1])
    if not alias_first:
        _reject_computed_dim_name_collision(name=name, query=query)
    bound, reads = prebound or _bound_with_reads(
        parsed=parse_bound_expr(text=d.field, variables=query.bound_variables), replaced=d.replaced, scope=scope,
        bundle=bundle, names=names)
    # Grain rules live in the checker; invoked here to preserve the bind-time firing point / precedence.
    check_computed_dimension(
        name=name, bound=bound,
        distinct_dimension_values=query.distinct_dimension_values, reads=reads,
    )
    if alias_first:
        _reject_computed_dim_name_collision(name=name, query=query)
    check_list_dimension(name=name, key=bound.value_key, typing=_list_typing(scope=scope, bundle=bundle),
                         will_group_by=_will_group_by(query))
    dim_type = _type_for_metric_expression(scope=scope, bound=bound, bundle=bundle)
    return DeclaredMetric(
        bound=bound,
        declared_name=name,
        public_name=key,
        label=d.label or _field_label(bound.value_key, scope=scope, bundle=bundle),
        description=_field_description(bound.value_key, scope=scope, bundle=bundle),
        name_is_explicit=d.alias is not None,
        alias=d.alias,
        datatype=dim_type,
        element_type=key_element_type(bound.value_key, scope=scope, bundle=bundle),
        is_dimension=True,
    ), reads


class _BoundTimeDimension(BaseModel):
    """A time dimension bound, before its key is named against its siblings."""

    td: TimeDimension
    bound: BoundExpr
    canonical: str
    datatype: DataType
    key: Optional[str] = None
    #: ``(name, entry, value, derived)`` the time dimension claims among the query's result names.
    claim: Optional[Tuple[str, str, Any, bool]] = None


class _BoundMetric(BaseModel):
    """A metric bound; an unaliased one may merge into an identical earlier entry."""

    declared: DeclaredMetric
    explicit: bool
    expression: str
    #: The value before its declared coercion, and the metadata that must agree for two entries to merge.
    value: ValueKey
    meta: Tuple[Any, ...]
    #: ``(name, entry, value, derived)`` the entry claims among the query's result names.
    claim: Optional[Tuple[str, str, Any, bool]] = None


_BoundDimension = Tuple[DeclaredMetric, str, str, Optional[Tuple[str, str, Any, bool]]]


def _declared_dimension(
    i: int, d: QueryDimension, *, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames, aliases: Mapping[str, ParsedExpr],
) -> _BoundDimension:
    """Dimension ``i`` bound, with its flattened name, what it flattens from and the result name it claims."""
    with stale_spelling_position(f"dimensions[{i}]"):
        ref = d.ref
        if ref is None or d.is_computed:
            return _computed_dimension(d=d, ref=ref, query=query, scope=scope, bundle=bundle, names=names,
                                       aliases=aliases)
        prebound = _bound_with_reads(parsed=parse_expr(ref.spelling), replaced=d.replaced, scope=scope, bundle=bundle,
                                     names=names)
        # A reference that resolved to a metric, or to a metric entry's alias, is the computed dimension of its
        # formula, keyed as written.
        if prebound[1]:
            return _computed_dimension(d=d, ref=ref, query=query, scope=scope, bundle=bundle, names=names,
                                       aliases=aliases, prebound=prebound)
        return _reference_dimension(d=d, ref=ref, bound=prebound[0], query=query, scope=scope, bundle=bundle)


def _computed_dimension(
    d: QueryDimension, *, ref: Optional[FieldRef], query: SlayerQuery, scope: DatasetScope,
    bundle: ResolvedSourceBundle, names: QueryNames, aliases: Mapping[str, ParsedExpr],
    prebound: Optional[Tuple[BoundExpr, Tuple[NameRead, ...]]] = None,
) -> _BoundDimension:
    """``d`` bound as a computed dimension: an expression, an aliased reference, or a reference to a metric."""
    dm, reads = _declared_computed_dimension(d=d, query=query, scope=scope, bundle=bundle, names=names,
                                             alias_texts=aliases, prebound=prebound)
    saved_metric = any(r.whole and r.kind is not NameKind.METRIC_ALIAS for r in reads)
    if ref is not None and not saved_metric:
        # An aliased reference is still a reference: it keeps the opaque-grouping refusal.
        canonical = dm.bound.routed_dotted or ref.full_name
        check_opaque_grouping_dim(full_name=canonical, will_group_by=_will_group_by(query),
                                  dim_type=_type_for_dimension(scope=scope, full_name=canonical, bundle=bundle))
    if d.alias is None and d._written is not None:
        dm = dm.model_copy(update=_written_names("dimension", written=d._written, declared=dm, scope=scope,
                                                 bundle=bundle))
    claim = (dm.declared_name, d.field, dm.bound.value_key, d.alias is None)
    return dm, _flatten_dotted(dm.declared_name), dm.declared_name, claim


def _reference_dimension(
    d: QueryDimension, *, ref: FieldRef, bound: BoundExpr, query: SlayerQuery, scope: DatasetScope,
    bundle: ResolvedSourceBundle,
) -> _BoundDimension:
    """``d``, a plain reference to a field, from its ``bound`` form: a short-form dotted dim auto-routes, and its
    full routed path (``bound.routed_dotted``) drives the result key, type, opaque guard, and description."""
    canonical = bound.routed_dotted or ref.full_name
    check_list_dimension(name=canonical, key=bound.value_key, typing=_list_typing(scope=scope, bundle=bundle),
                         will_group_by=_will_group_by(query))
    # Opaque-grouping rule lives in the checker; invoked here to preserve the per-dimension firing point.
    dim_type = _type_for_dimension(scope=scope, full_name=canonical, bundle=bundle)
    check_opaque_grouping_dim(full_name=canonical, dim_type=dim_type, will_group_by=_will_group_by(query))
    flat_name = _flatten_dotted(canonical)
    key = _reference_key(parse_expr(ref.spelling), value_key=bound.value_key, scope=scope, bundle=bundle)
    dm = DeclaredMetric(
        bound=bound,
        declared_name=flat_name,
        public_name=key or _legacy_key(scope, canonical),
        label=d.label or _field_label(bound.value_key, scope=scope, bundle=bundle),
        datatype=dim_type,
        element_type=key_element_type(bound.value_key, scope=scope, bundle=bundle),
        format=_format_for_dimension(scope=scope, full_name=canonical),
        description=_field_description(bound.value_key, scope=scope, bundle=bundle),
    )
    if d.alias is None and d._written is not None:
        dm = dm.model_copy(update=_written_names("dimension", written=d._written, declared=dm, scope=scope,
                                                 bundle=bundle))
    return dm, flat_name, canonical, None


def _dataset_dimension(
    i: int, d: QueryDimension, *, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames, aliases: Mapping[str, ParsedExpr],
) -> List[ValueKey] | Tuple[DeclaredMetric, str, str, Optional[Tuple[str, str, Any, bool]]]:
    """Dimension ``i``'s grain members when it is a dataset dimension (``D.*``, or a bare dataset binding as nothing
    else), else it bound as :func:`_declared_dimension` binds it."""
    star = d.dataset_star
    with stale_spelling_position(f"dimensions[{i}]"):
        if star is not None:
            return bind_dataset_dimension(star, scope=scope, bundle=bundle)
        bare = parse_expr(d.ref.spelling) if d.ref is not None and d.alias is None and d.label is None else None
        return or_bare_dataset(
            lambda: _declared_dimension(i, d, query=query, scope=scope, bundle=bundle, names=names, aliases=aliases),
            bare, scope=scope, bundle=bundle)


def _bound_time_dimension(
    i: int, td: TimeDimension, *, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames, aliases: Mapping[str, ParsedExpr],
) -> _BoundTimeDimension:
    with stale_spelling_position(f"time_dimensions[{i}]"):
        granularity = _td_granularity(td, bundle=bundle)
        with collect_name_reads() as reads:
            btd = bind_time_dimension(td=td, scope=scope, bundle=bundle, granularity=granularity, names=names)
        datatype = _check_time_dimension(
            td=td, btd=btd, scope=scope, bundle=bundle, granularity=granularity,
            distinct_dimension_values=query.distinct_dimension_values,
            reads=_reads_as_written(reads=reads, whole_key=btd.bound.value_key, parsed=parse_expr(td.field),
                                    replaced=td.replaced, scope=scope, bundle=bundle, names=names),
        )
        field, routed, key = _time_dimension_naming(td, bound=btd.bound, query=query, scope=scope, bundle=bundle,
                                                    names=names, granularity=granularity, aliases=aliases)
        derived = None if field is not None or key is None or td.alias else _relative_name(key, scope=scope)
        name = td.alias or derived
        return _BoundTimeDimension(
            td=td, bound=btd.bound, canonical=name or routed or (field.full_name if field else td.field),
            datatype=datatype, key=key, claim=_time_dimension_claim(
                td, bound=btd.bound, name=name, key=key, derived=derived is not None, scope=scope, bundle=bundle),
        )


def _time_dimension_naming(
    td: TimeDimension, *, bound: BoundExpr, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames, granularity: Granularity, aliases: Mapping[str, ParsedExpr],
) -> Tuple[Optional[FieldRef], Optional[str], Optional[str]]:
    """A time dimension's reference, route and key; one reading a name another entry declares as that entry's
    definition written in its place."""
    written = written_out(td, dimensions=query.dimensions or [], time_dimensions=query.time_dimensions or [])
    twin = written_twin(td, written=written)
    if written is not None and twin is None:
        return None, None, derived_entry_key(written.parsed, reader=scope.population if is_anchored(scope) else None,
                                             datasets_by_name=bundle.datasets_by_name, aliases=aliases)
    named = twin or td
    named_bound = bound if twin is None else bind_time_dimension(
        td=twin, scope=scope, bundle=bundle, granularity=granularity, names=names).bound
    # A saved metric's formula is no route of the reference.
    routed = None if _names_saved_metric(named.field, scope=scope, bundle=bundle) else named_bound.routed_dotted
    key = td.alias or _time_dimension_key(named, bound=bound, scope=scope, bundle=bundle, aliases=aliases)
    return named.field_ref, routed, key


def _time_dimension_claim(
    td: TimeDimension, *, bound: BoundExpr, name: Optional[str], key: Optional[str], derived: bool,
    scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Optional[Tuple[str, str, Any, bool]]:
    """The result name a named time dimension claims: a concept-query item its written one; one expression's buckets
    share their name, the shared-source suffix telling them apart."""
    if name is None:
        return None
    claimed = name if not derived or td._written is None else _written_names(
        "time", written=td._written, scope=scope, bundle=bundle,
        declared=DeclaredMetric(bound=bound, declared_name=name, public_name=key or name),
    )["declared_name"]
    bucket = bound.value_key
    return claimed, td.field, ("bucket", bucket.source if isinstance(bucket, TimeTruncKey) else bucket), derived


def _declared_time_dimensions(
    bound_tds: List[_BoundTimeDimension], *, scope: DatasetScope, bundle: ResolvedSourceBundle,
    guard: Callable[..., None],
) -> List[DeclaredMetric]:
    """Same-field time dimensions (distinct granularities) get granularity-suffixed names so their result keys
    disambiguate; a lone one keeps the granularity-free key."""
    _assert_equivalent_tds_agree([(b.td, b.bound, b.canonical) for b in bound_tds])
    source_counts = Counter(_td_source(b.bound) for b in bound_tds)
    out: List[DeclaredMetric] = []
    for b in bound_tds:
        td, bound = b.td, b.bound
        assert isinstance(bound.value_key, TimeTruncKey)
        suffixed = td.alias is None and source_counts[bound.value_key.source] > 1
        base_flat = _flatten_dotted(b.canonical)
        public = f"{base_flat}.{bound.value_key.granularity}" if suffixed else base_flat
        key = b.key or _legacy_key(scope, b.canonical)
        guard(flat_name=_flatten_dotted(public), origin=b.canonical)
        dm = DeclaredMetric(
            bound=bound,
            declared_name=public,
            public_name=f"{key}.{bound.value_key.granularity}" if suffixed else key,
            label=td.label or _field_label(bound.value_key, scope=scope, bundle=bundle),
            description=_field_description(bound.value_key, scope=scope, bundle=bundle),
            datatype=b.datatype,
            is_dimension=True,
            alias=td.alias,
        )
        if td.alias is None and td._written is not None:
            dm = dm.model_copy(update=_written_names("time", written=td._written, declared=dm, scope=scope,
                                                     bundle=bundle))
        out.append(dm)
    return out


class _MetricNaming(BaseModel):
    """How a metric entry is named: its declared and public names, the saved metric it references, if any, and whether
    its derived name is folded."""

    declared_name: str
    public_name: str
    saved: Optional[DatasetMetric] = None
    folded: bool = False


def _metric_naming(
    m: QueryMetric, *, parsed: ParsedExpr, bound: BoundExpr, scope: DatasetScope, bundle: ResolvedSourceBundle,
    aliases: Mapping[str, ParsedExpr],
) -> _MetricNaming:
    expression, explicit_name = m.metric, m.alias
    # A bare/dotted saved-metric reference surfaces under its routed dotted text (an alias still wins).
    saved_ref = _resolve_saved_metric_ref(scope=scope, bundle=bundle, expression=expression)
    key = _metric_key(m, parsed=parsed, bound=bound, scope=scope, bundle=bundle, aliases=aliases)
    derived = None if key is None else _relative_name(key, scope=scope)
    declared_name = explicit_name or (saved_ref[2] if saved_ref is not None else None) or derived or expression
    public_name = explicit_name or key or _legacy_key(scope, declared_name)
    if explicit_name is None and m._written is not None:
        written = _written_names("metric", written=m._written, scope=scope, bundle=bundle,
                                 declared=DeclaredMetric(bound=bound, declared_name=declared_name,
                                                         public_name=public_name))
        declared_name, public_name = written["declared_name"], written["public_name"]
    # Composed names that differ never share an emitted one: a fold meeting another name fails.
    folded = explicit_name is None and not isinstance(parsed, DottedRef) and _folded_entry(
        m, scope=scope, bundle=bundle, aliases=aliases)
    return _MetricNaming(declared_name=declared_name, public_name=public_name,
                         saved=saved_ref[1] if saved_ref is not None else None, folded=folded)


def _metric_metadata(
    m: QueryMetric, *, saved: Optional[DatasetMetric], field: Optional[DatasetField],
) -> Tuple[Optional[str], Optional[str], Optional[DataType]]:
    """``(label, description, datatype)``, by precedence (queries/column-metadata): the entry's, then the saved
    metric's, then the observed field's (a datatype: never the field's)."""
    label = m.label or (saved.label if saved else None) or (field.label if field else None)
    description = m.description or (saved.description if saved else None) or (field.description if field else None)
    return label, description, m.datatype or (saved.datatype if saved else None)


def _bound_metric(
    i: int, m: QueryMetric, *, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames, aliases: Mapping[str, ParsedExpr],
) -> _BoundMetric:
    with stale_spelling_position(f"metrics[{i}]"):
        parsed = parse_bound_expr(m.metric, query.bound_variables)
        with collect_stale_spellings() as recorded:
            bound = bind_expr(parsed=parsed, scope=scope, bundle=bundle, names=names)
        for r in recorded:
            record_stale_spelling(original=r.original, normalized=r.normalized, location=r.location, rule_id=r.rule_id)
        # Named as it binds: a dataset partition key by its star form.
        naming = _metric_naming(m, parsed=dataset_star_spellings(parsed, recorded=recorded),
                                bound=bound, scope=scope, bundle=bundle, aliases=aliases)
        label, description, explicit_type = _metric_metadata(
            m, saved=naming.saved, field=_value_field(bound.value_key, scope=scope, bundle=bundle))
        native = scope.population is not None and metric_key_preserves_native_type(
            dataset=scope.population, key=bound.value_key,
        )
        coerced = _coercion(
            explicit_type, inferred=_type_for_metric_expression(scope=scope, bound=bound, bundle=bundle),
            native=native, dialect=bundle_dialect(bundle),
        )
        value = bound.value_key
        fmt = _format_for_metric_expression(scope=scope, bound=bound, bundle=bundle)
        if coerced is not None:
            bound = _coerced(bound, to=coerced, scope=scope, bundle=bundle)
        return _BoundMetric(
            declared=DeclaredMetric(
                bound=bound,
                declared_name=naming.declared_name,
                public_name=naming.public_name,
                label=label,
                name_is_explicit=m.alias is not None,
                # Priority: the entry's datatype, the saved metric's, then aggregation-aware inference.
                datatype=explicit_type or _type_for_metric_expression(scope=scope, bound=bound, bundle=bundle),
                element_type=key_element_type(bound.value_key, scope=scope, bundle=bundle),
                # A coerced value is its cast's type; a non-coercing declared type keeps the value's projection cast.
                type_is_explicit=explicit_type is not None and coerced is None,
                # A declared Decimal is exact: it keeps the source's native decimal values.
                preserve_native_type=coerced is None and explicit_type in (None, DataType.DECIMAL) and native,
                format=fmt,
                description=description,
            ),
            explicit=m.alias is not None, expression=m.metric, value=value, meta=(label, description, coerced),
            claim=None if naming.saved is not None else (naming.declared_name, m.metric, value, naming.folded),
        )


def _written_literals(key: ValueKey) -> int:
    """How many of ``key``'s literals (and time-point texts) the query wrote, not a stored definition."""
    return sum(1 for k in walk_value_keys(key) if isinstance(k, (LiteralKey, TimePointCmpKey)) and not k.stored)


def _field_owner(key: object, *, population: SlayerDataset,
                 datasets: Dict[str, SlayerDataset]) -> Tuple[Optional[SlayerDataset], str, bool]:
    """``(owner, field name, read as list elements)`` of a field operand; a list element reads its list."""
    if isinstance(key, FieldSqlKey):
        owner = population if key.dataset == population.name else datasets.get(key.dataset)
        return owner, key.field_name, False
    assert isinstance(key, FieldKey)
    owner = resolved_terminal(root=population, path=key.path, datasets_by_name=datasets)
    if owner is not None and owner.list_of is not None and key.leaf == LIST_ELEMENT_FIELD:
        return datasets.get(owner.list_of[0]), owner.list_of[1], True
    return owner, key.leaf, False


def _completely_sampled_text(field: DatasetField, *, elements: bool) -> bool:
    """Whether ``field`` holds TEXT (``elements``: a list of TEXT) and its sample list is complete."""
    complete = field.sampled_values is not None and field.distinct_count == len(field.sampled_values)
    if elements:
        return complete and field.datatype is DataType.ARRAY and field.element_type is DataType.STRING
    return complete and field.datatype is DataType.STRING


def _sampled_fields(*, scope: DatasetScope, bundle: ResolvedSourceBundle) -> SampledFn:
    """The complete samples a plain dataset field operand holds: a TEXT field's, or a list of TEXT's elements."""
    population, datasets = scope.population, bundle.datasets_by_name

    def sampled(key: object, elements: bool) -> Optional[SampledField]:
        if population is None or not isinstance(key, (FieldKey, FieldSqlKey)):
            return None
        owner, leaf, element_read = _field_owner(key, population=population, datasets=datasets)
        owner = _sampled_owner(owner, bundle=bundle)
        field = owner.get_field(leaf) if owner is not None else None
        if owner is None or field is None or not _completely_sampled_text(field, elements=elements or element_read):
            return None
        return SampledField(reference=qualified_reference(owner.name, field.name), values=field.sampled_values or [])

    return sampled


def _sampled_owner(owner: Optional[SlayerDataset], *, bundle: ResolvedSourceBundle) -> Optional[SlayerDataset]:
    """The dataset whose samples ``owner``'s fields carry: a stored query-backed dataset for its own output stage;
    ``None`` for any other stage."""
    display = bundle.stage_displays.get(owner.name) if owner is not None else None
    if display is None:
        return owner
    return bundle.query_backed.get(display.name) if display.dataset == display.name else None


def _located_roots(*, declared_metrics: Sequence[DeclaredMetric], bound_filters: Sequence[BoundFilter],
                   filter_texts: Sequence[Optional[str]],
                   order_specs: Sequence[OrderSpec]) -> List[Tuple[Optional[QueryPart], ValueKey]]:
    """Every root the query's positions read, each with the native entry holding it."""
    texts = [*filter_texts, *([None] * (len(bound_filters) - len(filter_texts)))]
    return [
        *((dm.origin, dm.bound.value_key) for dm in declared_metrics),
        *((QueryPart(kind=PartKind.FILTERS, name=t) if t else None, bf.value_key) for bf, t in zip(bound_filters, texts)),
        *((QueryPart(kind=PartKind.ORDER, index=i), spec.bound.value_key) for i, spec in enumerate(order_specs)),
    ]


def _declared_by(dm: DeclaredMetric, *, kind: PartKind, index: int) -> DeclaredMetric:
    """``dm`` noting the native entry declaring it."""
    return dm.model_copy(update={"origin": QueryPart(kind=kind, name=dm.public_name, index=index)})


def _merged_metrics(bound: List[_BoundMetric]) -> List[DeclaredMetric]:
    """Unaliased entries sharing a derived key merge when they are one value with one metadata; two different values
    colliding there fail loudly. Aliased collisions raise downstream as declared-more-than-once."""
    seen: Dict[str, _BoundMetric] = {}
    out: List[DeclaredMetric] = []
    for b in bound:
        if not b.explicit:
            prior = seen.get(b.declared.public_name or "")
            if prior is not None:
                check_metric_dedupe_collision(
                    prior_expression=prior.expression, expression=b.expression,
                    public_name=b.declared.public_name or "", same_key=prior.value == b.value,
                    same_meta=prior.meta == b.meta,
                )
                continue
            seen[b.declared.public_name or ""] = b
        out.append(b.declared)
    return out


def _entry_reads(entries: List[EntryNames]) -> List[List[int]]:
    """Per entry, the other entries whose names its text reads (a dotted name possibly a field: read too); a name
    spelling a reference its own entry reads names that reference, not the entry."""
    spellings = [_reference_spellings(e.text) for e in entries]
    names = [tuple(n for n in e.segments if n not in {parts for parts, _ in spellings[j]}) for j, e in enumerate(entries)]
    return [
        [j for j in range(len(entries)) if j != i and names[j] and any(
            _reads_name(parts, quoted=quoted, names=names[j]) for parts, quoted in spellings[i])]
        for i in range(len(entries))
    ]


_MARKER_PARAMS = frozenset({WINDOW_PARAM, "partition_by"})


def _reference_spellings(text: str) -> List[Tuple[Tuple[str, ...], Tuple[bool, ...]]]:
    """The references ``text`` reads, those of its quoted aggregation arguments (read as Mode B) included."""
    try:
        parsed = parse_template(text)
    except ValueError:
        return []
    quoted_args = [arg for node in walk_parsed(parsed) if isinstance(node, AggCall)
                   for name, arg in [*node.kwargs, *((a.name, a.value) if isinstance(a, NamedArg) else (None, a)
                                                     for a in node.args)]
                   if name not in _MARKER_PARAMS and isinstance(arg, Literal) and isinstance(arg.value, str)]
    spellings = [((n.name,), (n.quoted,)) if isinstance(n, Ref) else (n.parts, dotted_quoting(n))
                 for n, _ in walk_references(parsed) if isinstance(n, (Ref, DottedRef))]
    return [*spellings, *(s for arg in quoted_args for s in _reference_spellings(cast(str, arg.value)))]


def _reads_name(parts: Tuple[str, ...], *, quoted: Tuple[bool, ...], names: Tuple[Tuple[str, ...], ...]) -> bool:
    try:
        return match_path(parts=parts, declared=names, quoted=quoted) is not None
    except AmbiguousReferenceError:
        return True


def _entry_name(entry: EntryNames) -> str:
    return entry.explicit or (entry.keys[0] if entry.keys else entry.text)


def _binding_order(entries: List[EntryNames], reads: List[List[int]]) -> List[int]:
    """The entries in an order binding each after the entries it reads; names read in a cycle are refused."""
    done: set[int] = set()
    visiting: List[int] = []
    order: List[int] = []

    def visit(i: int) -> None:
        if i in done:
            return
        if i in visiting:
            cycle = [*visiting[visiting.index(i):], i]
            raise MetricCycleError([_entry_name(entries[k]) for k in cycle])
        visiting.append(i)
        for j in reads[i]:
            visit(j)
        visiting.pop()
        done.add(i)
        order.append(i)

    for i in range(len(entries)):
        visit(i)
    return order


def _entry_label(entry: EntryNames, *, query: SlayerQuery) -> str:
    tds = query.time_dimensions
    if entry.kind == "time_dimension" and tds:
        td = tds[entry.index]
        return f"the time dimension {td.field!r} at {td.granularity}"
    return f"the {entry.kind} {entry.text!r}"


#: The native entry list each entry kind sits in.
_ENTRY_PARTS = {"dimension": PartKind.DIMENSIONS, "time_dimension": PartKind.TIME_DIMENSIONS,
                "metric": PartKind.METRICS}


def _bind_entry(
    e: EntryNames, *, item: Any, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: QueryNames, aliases: Mapping[str, ParsedExpr], dims: Dict[int, Any], tds: Dict[int, "_BoundTimeDimension"],
    metrics: Dict[int, "_BoundMetric"], members: Dict[int, List[ValueKey]],
) -> Optional[ValueKey]:
    """Entry ``e`` (the query's input ``item``) bound into its kind's table; the value it reads, ``None`` for a
    dataset dimension, whose grain members go to ``members``."""
    with located(QueryPart(kind=_ENTRY_PARTS[e.kind], index=e.index)):
        if e.kind == "dimension":
            found = _dataset_dimension(e.index, item, query=query, scope=scope, bundle=bundle, names=names,
                                       aliases=aliases)
            if isinstance(found, list):
                members[e.index] = found
                return None
            dims[e.index] = found
            return dims[e.index][0].bound.value_key
        if e.kind == "time_dimension":
            tds[e.index] = _bound_time_dimension(e.index, item, query=query, scope=scope, bundle=bundle, names=names,
                                                 aliases=aliases)
            return tds[e.index].bound.value_key
        metrics[e.index] = _bound_metric(e.index, item, query=query, scope=scope, bundle=bundle, names=names,
                                         aliases=aliases)
        return metrics[e.index].declared.bound.value_key


def _declared_metrics_from_query(
    *,
    query: SlayerQuery,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
) -> Tuple[List[DeclaredMetric], QueryNames, Dict[int, List[ValueKey]]]:
    """Every entry bound, each after the entries whose names it reads, in the public projection order (dimensions,
    time dimensions, metrics); with the names a filter or order key reads, and each dataset dimension's grain
    members by its index."""
    root = root_spelling(scope)
    entries = query_names(query, root=root, datasets=bundle.datasets_by_name)
    naming = entry_naming_aliases(query, root=root, datasets=bundle.datasets_by_name)
    frame = scope.population.name if scope.population is not None else None
    names = QueryNames(frame=frame)
    dims: Dict[int, Tuple[DeclaredMetric, str, str, Optional[Tuple[str, str, Any, bool]]]] = {}
    tds: Dict[int, _BoundTimeDimension] = {}
    metrics: Dict[int, _BoundMetric] = {}
    members: Dict[int, List[ValueKey]] = {}
    declarations: Dict[int, Tuple[EntryNames, str, Any]] = {}
    inputs: Dict[str, List[Any]] = {"dimension": list(query.dimensions or ()), "metric": list(query.metrics or ()),
                                     "time_dimension": list(query.time_dimensions or ())}
    for k in _binding_order(entries, _entry_reads(entries)):
        e = entries[k]
        aliases = cast(Mapping[str, ParsedExpr], naming.get((e.kind, e.index), {}))
        value = _bind_entry(e, item=inputs[e.kind][e.index], query=query, scope=scope, bundle=bundle, names=names,
                            aliases=aliases, dims=dims, tds=tds, metrics=metrics, members=members)
        if value is None:
            continue
        label = _entry_label(e, query=query)
        names = names.with_entry(e.segments, entry=label, value=value, metric=e.kind == "metric")
        declarations[k] = (e, label, value)
    # Two distinct projected names can flatten to one downstream name; detect it before interning.
    seen_flat: Dict[str, Tuple[str, str]] = {}

    def guard(*, flat_name: str, origin: str, written: Optional[str] = None) -> None:
        prior = seen_flat.get(flat_name)
        check_stage_flatten_collision(flat_name=flat_name, collides=prior is not None and prior[0] != origin,
                                      entries=(prior[1], written or origin) if prior is not None else ())
        seen_flat[flat_name] = (origin, written or origin)

    for i in sorted(dims):
        guard(flat_name=dims[i][1], origin=dims[i][2], written=(query.dimensions or [])[i].field)
    _claim_result_names([
        *(dims[i][3] for i in sorted(dims)), *(tds[i].claim for i in sorted(tds)),
        *(metrics[i].claim for i in sorted(metrics)),
    ])
    declared = [
        *(_declared_by(dims[i][0], kind=PartKind.DIMENSIONS, index=i) for i in sorted(dims)),
        *(_declared_by(dm, kind=PartKind.TIME_DIMENSIONS, index=i) for i, dm in zip(sorted(tds), _declared_time_dimensions(
            [tds[i] for i in sorted(tds)], scope=scope, bundle=bundle, guard=guard), strict=True)),
        *_merged_metrics([metrics[i].model_copy(update={"declared": _declared_by(
            metrics[i].declared, kind=PartKind.METRICS, index=i)}) for i in sorted(metrics)]),
    ]
    positions = _read_positions(declarations, column_reads=_uncoerced_column_reads(declared), metrics=metrics,
                                frame=frame, scope=scope, bundle=bundle)
    return declared, positions, members


def _read_positions(
    declarations: Mapping[int, Tuple[EntryNames, str, Any]], *, column_reads: Dict[ValueKey, ValueKey],
    metrics: Mapping[int, _BoundMetric],
    frame: Optional[str], scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> QueryNames:
    """The names a filter or order key reads: each entry's column read (a metric) or home reading."""
    positions = QueryNames(frame=frame)
    for k in sorted(declarations):
        e, label, value = declarations[k]
        read = (_column_read(metrics[e.index].declared, column_reads).value_key if e.kind == "metric"
                else _home_reading(value, scope=scope, bundle=bundle))
        positions = positions.with_entry(e.segments, entry=label, value=read)
    return positions


# Result keys (queries/references): an unaliased entry keys by its anchor, canonical route and leaf.


# An item rewritten from a concept query is named from its text as written (ontologies/concept-queries).
def _written_root(written: Written, *, scope: DatasetScope) -> Optional[str]:
    """The population as written of the query ``written`` belongs to."""
    root = root_spelling(scope)
    return written.spellings.relations.get(root) if root is not None else None


def _written_population(query: SlayerQuery, *, scope: DatasetScope) -> Optional[str]:
    """The population as written of ``query``, when it was rewritten from a concept query."""
    return next((_written_root(item._written, scope=scope) for item in [
        *(query.dimensions or []), *(query.time_dimensions or []), *(query.metrics or [])]
        if item._written is not None), None)


def _relation_spelling(name: str, *, bundle: ResolvedSourceBundle) -> str:
    dataset = bundle.datasets_by_name.get(name)
    return dataset.spelling if dataset is not None else name


def _names(path: Sequence[PathToken]) -> Optional[Tuple[str, ...]]:
    """``path`` when every hop of it is a name, else ``None``."""
    names = tuple(t for t in path if isinstance(t, str))
    return names if len(names) == len(path) else None


class _Respeller:
    """Bound keys of a rewritten item respelled through its query's spellings; a read they do not hold is kept."""

    def __init__(self, written: Written, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> None:
        self.spellings = written.spellings
        self.bundle = bundle
        self.root = root_spelling(scope) or ""
        self.expressions: Dict[ValueKey, ValueKey] = {}
        for executed, parts in self.spellings.expressions.items():
            bound = bind_expr(parsed=parse_expr(executed), scope=scope, bundle=bundle).value_key
            anchor = None if parts[0] == self.spellings.relations.get(self.root) else (parts[0],)
            self.expressions[bound] = FieldKey(path=tuple(parts[1:-1]), leaf=parts[-1], anchor=anchor,
                                               written=bound.written if isinstance(bound, FieldKey) else None)

    def route(self, tokens: Tuple[str, ...]) -> Optional[Tuple[str, ...]]:
        """An engine-routed run of hops, as the relationships it walks."""
        out: List[str] = []
        i = 0
        while i < len(tokens):
            n = next((n for n in (2, 1) if tuple(tokens[i:i + n]) in self.spellings.hops), None)
            if n is None:
                return None
            out.append(self.spellings.hops[tuple(tokens[i:i + n])])
            i += n
        return tuple(out)

    def located(self, path: KeyPath, leaf: str, anchor: Optional[KeyPath],
                ) -> Optional[Tuple[KeyPath, str, Optional[KeyPath]]]:
        """A read's route, leaf and anchor as written; ``None`` for one through a generated hop it does not hold."""
        head = token_anchor(path[0]) if path else None
        if head is not None:
            rest = _names(path[1:])
            found = None if rest is None else self.spellings.columns.get(
                (_relation_spelling(head, bundle=self.bundle), rest, leaf))
            return None if found is None else ((anchor_token(found[0]), *found[1]), found[2], None)
        names = _names(path)
        if not anchor:
            found = None if names is None else self.spellings.columns.get((self.root, names, leaf))
            return None if found is None else (found[1], found[2], None)
        return self._located_anchored(names, leaf, anchor)

    def _located_anchored(self, names: Optional[Tuple[str, ...]], leaf: str, anchor: KeyPath,
                          ) -> Optional[Tuple[KeyPath, str, Optional[KeyPath]]]:
        """:meth:`located` of an anchored read whose route spells ``names``."""
        columns = self.spellings.columns
        own, written = _names(anchor[1:]), anchor[0]
        if names is None or own is None or not isinstance(written, str):
            return None
        relation = _relation_spelling(written, bundle=self.bundle)
        found = columns.get((relation, own, leaf))
        lead = names[:len(names) - len(own)]
        # A relation no relationship reaches is walked to by its own name.
        routed = (found[0],) if found is not None and lead == (relation,) else self.route(lead)
        if found is None or routed is None:
            return None
        return (*routed, *found[1]), found[2], (found[0], *found[1])

    def respell(self, read: ValueKey) -> ValueKey:
        if read in self.expressions:
            return self.expressions[read]
        if isinstance(read, FieldKey):
            found = self.located(read.path, read.leaf, read.anchor)
            # Respelled, it is named by that spelling: a joined relation's field no longer by its alias's.
            return read if found is None else read.model_copy(
                update={"path": found[0], "leaf": found[1], "anchor": found[2], "written": None})
        if isinstance(read, StarKey):
            found = self.located(read.path, "*", None)
            return read if found is None else StarKey(path=found[0])
        return cast(ValueKey, read.map_children(self.respell))


def _written_names(kind: str, *, written: Written, declared: DeclaredMetric, scope: DatasetScope,
                   bundle: ResolvedSourceBundle) -> Dict[str, str]:
    """The declared and public names of an unaliased ``kind`` item (``dimension``, ``time`` or ``metric``) written as
    ``written``: a reference by its respelled key, a formula by the one namer over its text as written."""
    text = written.text
    parsed = parse_template(text)
    root = _written_root(written, scope=scope)
    key = declared.bound.value_key
    if not isinstance(parsed, DottedRef):
        prefix, name = derived_template_parts(text, reader=None, datasets_by_name={})
        public = derived_key(prefix=prefix, name=name)
        flat = _root_relative(public, root=root)
    else:
        key = _Respeller(written, scope=scope, bundle=bundle).respell(key)
        public = _reference_key(parsed, value_key=key, scope=scope, bundle=bundle, written_root=root) or text
        if kind == "metric":
            flat = _root_relative(public, root=root)
        else:
            flat = _written_flat(key.source if isinstance(key, TimeTruncKey) else key, text=text, root=root)
    if kind == "time" and isinstance(key, TimeTruncKey) and declared.declared_name.endswith(f".{key.granularity}"):
        return {"declared_name": f"{flat}.{key.granularity}", "public_name": f"{public}.{key.granularity}"}
    return {"declared_name": flat, "public_name": public}


def _written_flat(key: ValueKey, *, text: str, root: Optional[str]) -> str:
    """A written reference's stage column name: its route and leaf, without the population."""
    if isinstance(key, FieldKey) and key.anchor is None:
        return "__".join((*map(display_token, key.path), key.leaf))
    return _flatten_dotted(text, strip_relation=root)


def _spellings(
    parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, written_root: Optional[str] = None,
) -> Optional[List[Tuple[DottedRef, AnchoredSpelling]]]:
    """Each reference of ``parsed`` with its anchored identity (aliases skipped); ``None`` outside an anchored scope or
    when one does not resolve. Under ``written_root`` (the population of a concept query, as written) ``parsed`` is
    written text, each reference its own identity, never resolved in the scope."""
    if written_root is not None:
        return [(n, AnchoredSpelling(parts=n.parts[:-1], reach=(
            *(() if n.parts[0] == written_root else (anchor_token(n.parts[0]),)), *n.parts[1:-1])))
                for n, _ in walk_references(parsed) if isinstance(n, DottedRef)]
    if not is_anchored(scope) or scope.population is None:
        return None
    return reference_spellings(parsed, reader=scope.population, datasets_by_name=bundle.datasets_by_name)


def _reference_key(parsed: ParsedExpr, *, value_key: ValueKey, scope: DatasetScope,
                   bundle: ResolvedSourceBundle, written_root: Optional[str] = None) -> Optional[str]:
    """A plain reference's key: its anchor, canonical route and leaf (a saved metric's by its declared name; under
    ``written_root``, as written)."""
    if not isinstance(parsed, DottedRef):
        return None
    found = _spellings(parsed, scope=scope, bundle=bundle, written_root=written_root)
    if not found:
        return None
    key = value_key.source if isinstance(value_key, TimeTruncKey) else value_key
    saved = None if written_root is not None else _resolve_saved_metric_ref(
        scope=scope, bundle=bundle, expression=qualified_reference(*parsed.parts))
    if isinstance(key, (FieldKey, FieldSqlKey)) and saved is None:
        leaf = _operand_leaf(key) or field_leaf(key)
    else:
        leaf = saved[1].name if saved is not None else parsed.parts[-1]
    return qualified_reference(*map(display_token, found[0][1].parts), leaf)


def _operand_leaf(key: FieldKey | FieldSqlKey) -> Optional[str]:
    """A joined population's own column, named as its alias's field (semantics Axiom 16)."""
    if key.path or not isinstance(key, FieldKey) or key.written is None:
        return None
    return key.written[1]


def _entry_parts(
    text: str, *, scope: DatasetScope, bundle: ResolvedSourceBundle, aliases: Mapping[str, ParsedExpr],
) -> Tuple[Tuple[str, ...], str]:
    """An unnamed entry's key prefix and composed name, by the one namer over its formula as written (``{variable}``
    templates included)."""
    return derived_template_parts(
        text, reader=scope.population if is_anchored(scope) else None,
        datasets_by_name=bundle.datasets_by_name, aliases=aliases,
    )


def _entry_key(
    text: str, *, scope: DatasetScope, bundle: ResolvedSourceBundle, aliases: Mapping[str, ParsedExpr],
) -> str:
    prefix, name = _entry_parts(text, scope=scope, bundle=bundle, aliases=aliases)
    return derived_key(prefix=prefix, name=name)


def _folded_entry(m: QueryMetric, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
                  aliases: Mapping[str, ParsedExpr]) -> bool:
    """Whether an unnamed formula's name is folded (queries/measure-naming › Derived names fold once, at the end)."""
    name = _entry_parts(m.template, scope=scope, bundle=bundle, aliases=aliases)[1]
    return fold_name(name) != name


def _relative_name(key: str, *, scope: DatasetScope) -> str:
    """``key`` read from the query's root: its root qualifier dropped."""
    return _root_relative(key, root=root_spelling(scope))


def _root_relative(key: str, *, root: Optional[str]) -> str:
    """``key`` with its ``root`` qualifier dropped."""
    return key[len(root) + 1:] if root and key.startswith(f"{root}.") else key


def _time_dimension_key(
    td: TimeDimension, *, bound: BoundExpr, scope: DatasetScope, bundle: ResolvedSourceBundle,
    aliases: Mapping[str, ParsedExpr],
) -> Optional[str]:
    if td.field_ref is not None:
        return _reference_key(parse_expr(td.field), value_key=bound.value_key, scope=scope, bundle=bundle)
    return _entry_key(td.template, scope=scope, bundle=bundle, aliases=aliases)


def _metric_key(
    m: QueryMetric, *, parsed: ParsedExpr, bound: BoundExpr, scope: DatasetScope,
    bundle: ResolvedSourceBundle, aliases: Mapping[str, ParsedExpr],
) -> Optional[str]:
    """An unaliased metric's key: a saved metric's reference as written canonically, else its formula's."""
    if isinstance(parsed, DottedRef):
        return _reference_key(parsed, value_key=bound.value_key, scope=scope, bundle=bundle)
    return _entry_key(m.template, scope=scope, bundle=bundle, aliases=aliases)


def _legacy_key(scope: DatasetScope, name: str) -> str:
    """The key of an entry outside an anchored scope: its name under the scope's root."""
    root = root_spelling(scope)
    return f"{root}.{name}" if root else name


def _time_dimension_names(
    query: SlayerQuery, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> List[Optional[str]]:
    """Each time dimension's name: its alias, an expression's derived name, else ``None``, as its entry is named."""
    return [e.explicit for e in query_names(query, root=root_spelling(scope), datasets=bundle.datasets_by_name)
            if e.kind == "time_dimension"]


def _resolve_shift_units(key: ValueKey, *, bundle: ResolvedSourceBundle) -> ValueKey:
    """Every ``time_shift`` unit resolved: a built-in stays its name, a custom one becomes its definition."""
    rebuilt = cast(ValueKey, key.map_children(lambda c: _resolve_shift_units(c, bundle=bundle)))
    if not (isinstance(rebuilt, TransformKey) and rebuilt.op == "time_shift"):
        return rebuilt
    kwargs = dict(rebuilt.kwargs)
    unit = kwargs.get("granularity")
    if not isinstance(unit, str):
        return rebuilt
    resolved = check_granularity_known(
        name=unit, granularity=resolve_granularity(unit, defined=bundle.granularities),
        defined=bundle.granularities, where="time_shift",
    )
    kwargs["granularity"] = resolved.value if isinstance(resolved, TimeGranularity) else resolved
    return rebuilt.model_copy(update={"kwargs": tuple(sorted(kwargs.items()))})


def _td_granularity(td: TimeDimension, *, bundle: ResolvedSourceBundle) -> Granularity:
    """A time dimension's granularity resolved against the datasource."""
    return check_granularity_known(
        name=str(td.granularity), granularity=resolve_granularity(td.granularity, defined=bundle.granularities),
        defined=bundle.granularities, where=f"time dimension {td.field!r}",
    )


def _check_field_granularities(*, bundle: ResolvedSourceBundle) -> None:
    """Every dataset field's declared granularity names a known granularity."""
    for dataset in bundle.datasets_by_name.values():
        for field in dataset.fields:
            if field.granularity is not None:
                check_granularity_known(
                    name=str(field.granularity),
                    granularity=resolve_granularity(field.granularity, defined=bundle.granularities),
                    defined=bundle.granularities, where=f"field {field.name!r} of dataset {dataset.name!r}",
                )


def _check_dimension_calls(query: SlayerQuery, *, bundle: ResolvedSourceBundle) -> None:
    """An unnamed single-field call naming no aggregation or granularity fails."""
    for item in query.dimensions or []:
        if item.ref is None and item.alias is None:
            _check_dimension_call(item.field, bundle=bundle)


def _written_bucket(
    td: TimeDimension, *, query: SlayerQuery, scope: DatasetScope, bundle: ResolvedSourceBundle,
    granularity: Granularity,
) -> ValueKey:
    """``td``'s bucket bound without the query's names; one reading an alias as its written-out twin."""
    written = written_out(td, dimensions=query.dimensions or [], time_dimensions=query.time_dimensions or [])
    twin = written_twin(td, written=written)
    if written is not None and twin is None:
        return TimeTruncKey(source=bind_expr(parsed=written.parsed, scope=scope, bundle=bundle).value_key,
                            granularity=granularity)
    return bind_time_dimension(td=twin or td, scope=scope, bundle=bundle, granularity=granularity).bound.value_key


def _dedupe_equivalent_time_dimensions(
    query: SlayerQuery, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> SlayerQuery:
    """Spellings of one time dimension (one bucket, name, date range and label) project once."""
    tds = query.time_dimensions or []
    if len(tds) < 2:
        return query
    seen: set = set()
    kept: List[TimeDimension] = []
    names = _time_dimension_names(query, scope=scope, bundle=bundle)
    for i, (td, name) in enumerate(zip(tds, names)):
        with stale_spelling_position(f"time_dimensions[{i}]"):
            granularity = _td_granularity(td, bundle=bundle)
            try:
                bucket = _written_bucket(td, query=query, scope=scope, bundle=bundle, granularity=granularity)
            except SlayerError:  # reads a name of the query, or fails where the entries bind
                kept.append(td)
                continue
        identity = (bucket, name, tuple(td.date_range or ()), td.label)
        if identity not in seen:
            seen.add(identity)
            kept.append(td)
    return query if len(kept) == len(tds) else query.model_copy(update={"time_dimensions": kept})


def _dedupe_spelling_twin_dimensions(
    query: SlayerQuery, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> SlayerQuery:
    """Spellings of one reference from one anchor (one value, key and label) project once."""
    dims = query.dimensions or []
    if len(dims) < 2 or not is_anchored(scope):
        return query
    seen: set = set()
    kept: List[QueryDimension] = []
    for i, d in enumerate(dims):
        ref = d.ref
        identity = None
        if not d.is_computed and ref is not None:
            with stale_spelling_position(f"dimensions[{i}]"):
                parsed = parse_expr(ref.spelling)
                try:
                    bound = bind_expr(parsed=parsed, scope=scope, bundle=bundle)
                except SlayerError:  # reads a name of the query, or fails where the entries bind
                    kept.append(d)
                    continue
            identity = (bound.value_key, _reference_key(parsed, value_key=bound.value_key, scope=scope, bundle=bundle),
                        d.label)
        if identity is None or identity not in seen:
            seen.add(identity)
            kept.append(d)
    return query if len(kept) == len(dims) else query.model_copy(update={"dimensions": kept})


def _check_dimension_call(entry: str, *, bundle: ResolvedSourceBundle) -> None:
    node, callee = call_callee(entry)
    if callee is None or functional_call_field(node) is None:
        return
    if normalize_aggregation_name(callee) in BUILTIN_AGGREGATIONS or resolve_granularity(
        callee, defined=bundle.granularities,
    ) is not None:
        return
    check_dimension_call_known(entry=entry, defined=bundle.granularities)


def _build_date_range_filter(
    *,
    td: TimeDimension,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: QueryNames,
) -> BoundFilter:
    """A TimeDimension's ``date_range`` as one row-phase filter on its untruncated value: a single
    point is ``v = P``; a pair is ``v >= lower`` and/or ``v <= upper`` (a null bound is open)."""
    col_key = bind_time_dimension(td=td, scope=scope, bundle=bundle, names=names).bound.value_key
    assert isinstance(col_key, TimeTruncKey)
    col_key = col_key.source
    date_range = td.date_range
    assert date_range  # the caller builds this only for a present date_range
    if len(date_range) == 1:
        assert date_range[0] is not None  # construction rejects a lone null
        comparisons = [TimePointCmpKey(op="=", operand=col_key, point=date_range[0], whole_day=True)]
    else:
        lower, upper = date_range
        comparisons = [
            *([] if lower is None else [TimePointCmpKey(op=">=", operand=col_key, point=lower, whole_day=True)]),
            *([] if upper is None else [TimePointCmpKey(op="<=", operand=col_key, point=upper, whole_day=True)]),
        ]
    predicate = comparisons[0] if len(comparisons) == 1 else ArithmeticKey(op="and", operands=tuple(comparisons))
    refs = tuple(walk_value_keys(predicate))
    return BoundFilter(value_key=predicate, phase=Phase.ROW, referenced_keys=refs)


_LOWER_OPS = frozenset({">=", ">"})
_UPPER_OPS = frozenset({"<", "<="})
_MIRROR = {"<": ">", "<=": ">=", ">": "<", ">=": "<="}


def _as_datetime(value: date) -> datetime:
    return value if isinstance(value, datetime) else datetime(value.year, value.month, value.day)


def _snapped_value(
    value: datetime, *, grans: List[Granularity], is_date: bool,
) -> date:
    """The earliest bucket boundary at or before ``value`` over ``grans``, in the operand's type."""
    snapped = min(floor_to(value, g) for g in grans)
    return floor_to(snapped, TimeGranularity.DAY).date() if is_date else snapped


def _anchor_free(key: ValueKey) -> ValueKey:
    """``key`` as the population reads it: two spellings of one column are one column."""
    return key.model_copy(update={"anchor": None}) if isinstance(key, (FieldKey, FieldSqlKey)) else key


def _snap_frame_bound(
    cj: ValueKey, *, grans_by_read: Dict[ValueKey, List[Granularity]],
    field_type, now: datetime, upper_seen: set,
) -> ValueKey:
    """A frame-bound conjunct on a time-dimension column snapped to a bucket boundary of every granularity reading
    that column; others untouched. The bound keeps its own spelling."""
    if isinstance(cj, ArithmeticKey) and cj.op == "and":
        return cj.map_children(lambda c: _snap_frame_bound(
            c, grans_by_read=grans_by_read, field_type=field_type, now=now, upper_seen=upper_seen,
        ))
    if not isinstance(cj, ArithmeticKey) or not is_frame_bound(
            key=cj.model_copy(update={"operands": tuple(_anchor_free(o) for o in cj.operands)}),
            time_fields=grans_by_read.keys()):
        return cj
    field, literal = cj.operands
    op = cj.op
    if _anchor_free(field) not in grans_by_read:
        field, literal, op = literal, field, _MIRROR[op]
    assert isinstance(literal, LiteralKey) and isinstance(literal.value, date)
    value = _as_datetime(literal.value)
    if op in _UPPER_OPS:
        upper_seen.add(_anchor_free(field))
        value = min(value, now)
    snapped = _snapped_value(
        value, grans=grans_by_read[_anchor_free(field)], is_date=field_type(field) is DataType.DATE,
    )
    return ArithmeticKey(
        op=">=" if op in _LOWER_OPS else "<", operands=(field, LiteralKey(value=snapped)),
    )


def _granularities_by_read(
    td_keys: List[ValueKey],
) -> Tuple[Dict[ValueKey, List[Granularity]], Dict[ValueKey, ValueKey]]:
    """Each time-dimension column's requested granularities over all its spellings, in first-seen order, and the
    column's first spelling."""
    grans_by_read: Dict[ValueKey, List[Granularity]] = {}
    spelling: Dict[ValueKey, ValueKey] = {}
    for td_key in td_keys:
        if isinstance(td_key, TimeTruncKey):
            read = _anchor_free(td_key.source)
            spelling.setdefault(read, td_key.source)
            grans = grans_by_read.setdefault(read, [])
            if td_key.granularity not in grans:
                grans.append(td_key.granularity)
    return grans_by_read, spelling


def _granularity_conflicts(grans_by_read: Dict[ValueKey, List[Granularity]]) -> List[GranularityConflict]:
    """Granularity pairs on one column that do not nest."""
    return [
        GranularityConflict(field=dotted_key_display(field), granularities=(a, b))
        for field, grans in grans_by_read.items()
        for i, a in enumerate(grans) for b in grans[i + 1:]
        if not (nests_into(a, b) or nests_into(b, a))
    ]


def _snap_whole_periods(
    *,
    bound_filters: List[BoundFilter],
    bound_filter_texts: List[Optional[str]],
    n_date_range: int,
    td_keys: List[ValueKey],
    field_type,
    now: datetime,
) -> Tuple[List[BoundFilter], List[Optional[str]], int, List[GranularityConflict]]:
    """``whole_periods_only``: snap every frame bound on a time-dimension field down to the
    earliest bucket boundary, the upper bound clamped to now (added when absent); report
    granularity pairs on one field that do not nest."""
    grans_by_read, spelling = _granularities_by_read(td_keys)
    conflicts = _granularity_conflicts(grans_by_read)
    upper_seen: set = set()
    snapped = []
    for bf in bound_filters:
        if bf.phase != Phase.ROW:
            snapped.append(bf)
            continue
        vk = _snap_frame_bound(
            bf.value_key, grans_by_read=grans_by_read, field_type=field_type,
            now=now, upper_seen=upper_seen,
        )
        snapped.append(bf if vk is bf.value_key else bf.model_copy(update={
            "value_key": vk, "referenced_keys": tuple(walk_value_keys(vk)),
        }))
    added = []
    for read, grans in grans_by_read.items():
        if read in upper_seen:
            continue
        field = spelling[read]
        upper = _snapped_value(now, grans=grans, is_date=field_type(field) is DataType.DATE)
        vk = ArithmeticKey(op="<", operands=(field, LiteralKey(value=upper)))
        added.append(BoundFilter(value_key=vk, phase=Phase.ROW, referenced_keys=tuple(walk_value_keys(vk))))
    return (
        [*snapped[:n_date_range], *added, *snapped[n_date_range:]],
        [*bound_filter_texts[:n_date_range], *([None] * len(added)), *bound_filter_texts[n_date_range:]],
        n_date_range + len(added),
        conflicts,
    )


def _assert_equivalent_tds_agree(
    bound_tds: List[Tuple[TimeDimension, BoundExpr, str]],
) -> None:
    """Time dimensions binding to one ``TimeTruncKey`` (equivalent field spellings) must
    agree on ``date_range``/``label``; otherwise their date-range filters and shared
    projection field silently conflict. Construction dedup catches this once the query is
    rooted — this is the bind-time backstop for spellings that only prove equivalent here
    (full identity matching lands in DEV-1925)."""
    seen: Dict[ValueKey, TimeDimension] = {}
    for td, bound, _ in bound_tds:
        prior = seen.setdefault(bound.value_key, td)
        if prior is not td and (prior.date_range, prior.alias, prior.label) != (td.date_range, td.alias, td.label):
            raise GranularityCallError(
                f"Conflicting time dimensions on {td.field!r} at "
                f"{td.granularity} granularity: equivalent spellings must not "
                f"differ in date range, name or label."
            )


def _projected_bucket_td(
    *, expr: str, granularity: Granularity, buckets: List[Tuple[TimeDimension, BoundExpr]],
    scope: DatasetScope, bundle: ResolvedSourceBundle, names: QueryNames,
) -> Optional[BoundExpr]:
    """The bucket of the projected time dimension bucketing ``expr`` at ``granularity``: its text, else its bound
    identity."""
    by_text = next((b for td, b in buckets if td.field == expr and _bucket_granularity(b.value_key) == granularity),
                   None)
    if by_text is not None:
        return by_text
    try:
        source = bind_expr(parsed=parse_expr(expr), scope=scope, bundle=bundle, names=names).value_key
    except SlayerError:
        return None
    wanted = TimeTruncKey(source=source, granularity=granularity)
    return next((b for _, b in buckets if b.value_key == wanted), None)


def _bucket_granularity(key: ValueKey) -> Optional[Granularity]:
    return key.granularity if isinstance(key, TimeTruncKey) else None


def _td_source(bound: BoundExpr) -> ValueKey:
    assert isinstance(bound.value_key, TimeTruncKey)
    return bound.value_key.source


def _claim_result_names(claims: List[Optional[Tuple[str, str, Any, bool]]]) -> None:
    """Each entry's result name claimed in declaration order; a derived name may not be another entry's."""
    taken = _EntryNames()
    for claim in claims:
        if claim is not None:
            name, entry, key, derived = claim
            taken.claim(name, entry=entry, key=key, derived=derived)


class _EntryNames:
    """The names a query's entries take; a derived name may not be another entry's (queries/measure-naming)."""

    def __init__(self) -> None:
        self._taken: Dict[str, Tuple[str, object, bool]] = {}

    def claim(self, name: str, *, entry: str, key: object, derived: bool) -> None:
        # Result names match in any case (queries/identifier-case).
        prior = self._taken.setdefault(name.casefold(), (entry, key, derived))
        check_derived_name_collision(
            name=name, first=prior[0], second=entry, collides=prior[1] != key and (derived or prior[2]),
        )


def _host_is_spine(scope: DatasetScope) -> bool:
    return scope.population is not None and is_spine(scope.population)


def _text_reads_spine(text: str, *, scope: DatasetScope) -> bool:
    """Whether Mode-B ``text`` reads the spine: by a dotted path, or bare from a spine root."""
    return any(
        path[0] == TIME_SPINE_DATASET if len(path) > 1 else _host_is_spine(scope)
        for path in text_paths(text, root=None if is_anchored(scope) else root_spelling(scope))
    )


def _reads_spine(source: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> bool:
    """Whether ``source`` reads ``time_spine.timestamp``."""
    host = scope.population

    def spine_path(path: KeyPath) -> bool:
        if host is None:
            return path[-1:] == (TIME_SPINE_DATASET,)
        return reaches_spine(root=host, path=path, datasets_by_name=bundle.datasets_by_name) if path else is_spine(host)

    return any(isinstance(k, FieldKey) and k.leaf == TIME_SPINE_FIELD and spine_path(k.path)
               for k in walk_value_keys(source))


def _check_time_dimension(
    *, td: TimeDimension, btd: BoundTimeDimension, scope: DatasetScope,
    bundle: ResolvedSourceBundle, granularity: Granularity, distinct_dimension_values: bool,
    reads: Sequence[NameRead] = (),
) -> DataType:
    """The checker's time-dimension rules (P9): an expression typed as a computed dimension, temporal,
    re-bucketing; its checked type."""
    field_type = btd.field_type
    if btd.is_expression:
        source = _td_source(btd.bound)
        check_spine_time_dimension(
            offender=td.field if _reads_spine(source, scope=scope, bundle=bundle) else None, remedy=bucket_remedy(source),
        )
        name = td.alias or td.field
        check_computed_dimension(name=name, bound=btd.bound, distinct_dimension_values=distinct_dimension_values,
                                 part=QueryPart(kind=PartKind.TIME_DIMENSIONS, name=name), reads=reads)
        field_type = time_dimension_type(source, field_type=scope_field_type(scope=scope, bundle=bundle))
    check_time_dimension_field(
        name=td.field,
        field_type=field_type,
        requested_granularity=granularity,
        bucketed_leaves=btd.bucketed_leaves,
        is_expression=btd.is_expression,
        zone=bundle.time_zone,
        bucketed_zones=btd.bucketed_zones,
        time_role=btd.time_role,
    )
    assert field_type is not None  # the checker refuses a non-temporal one
    return field_type


def _passes_grain_kwargs(text: str) -> bool:
    """Whether ``text`` passes ``partition_by=`` or ``window=`` to a call."""
    return any(
        name in ("partition_by", "window")
        for node in walk_parsed(parse_expr(text)) if isinstance(node, (AggCall, TransformCall))
        for name, _ in call_keywords(node)
    )


def _td_field_parts(td: TimeDimension, *, root: Optional[str]) -> Optional[Tuple[str, ...]]:
    ref = td.field_ref
    return drop_root_qualifier(ref.parts, root, quoted=ref.quoted_parts) if ref is not None else None


def _reference_parts(text: str, *, root: Optional[str]) -> Tuple[str, ...]:
    """A reference's root-relative path as parsed; unparseable text is one name."""
    try:
        node = parse_expr(text)
    except ValueError:
        return (text,)
    if isinstance(node, DottedRef):
        return drop_root_qualifier(node.parts, root, quoted=dotted_quoting(node))
    if isinstance(node, Ref):
        return (node.name,)
    return (text,)


def _named_td_matches(
    *, tds: List[TimeDimension], target: str, root: Optional[str], names: Sequence[Optional[str]],
) -> Tuple[List[TimeDimension], List[TimeDimension]]:
    """(name or full-name matches, leaf matches) for ``target`` among ``tds``: a time
    dimension's name, else a field's full or leaf name. Two same-field buckets share
    a full name, so full matches is a list, not a single TD."""
    parts = _reference_parts(target, root=root)
    named = [td for td, name in zip(tds, names) if len(parts) == 1 and name == parts[0]]
    if named:
        return named, []
    full = [td for td in tds if _td_field_parts(td, root=root) == parts]
    if full:
        return full, []
    return [], [td for td in tds if len(parts) == 1 and td.field_ref is not None and td.field_ref.name == parts[0]]


def _host_local_default_td(
    *, tds: List[TimeDimension], default: str, root: Optional[str],
) -> Optional[TimeDimension]:
    # The default points only at the host dataset; prefer a host-local TD over a same-leaf joined one.
    matches = [td for td in tds if _td_field_parts(td, root=root) == (default,)]
    # Same field at several granularities: the passive dataset default can't pick a
    # bucket. Resolve to None (not raise) so no-transform queries still run; a
    # transform that needs the axis then fails via check_time_transforms_resolved.
    return matches[0] if len(matches) == 1 else None


def _named_time_dimension(
    target: str, *, names: QueryNames, buckets: List[Tuple[TimeDimension, BoundExpr]],
) -> Optional[TimeDimension]:
    """The time dimension whose bucket the name ``target`` reads, else ``None``."""
    try:
        parsed = parse_expr(target)
    except ValueError:
        return None
    if not isinstance(parsed, (Ref, DottedRef)):
        return None
    parts, quoted = ((parsed.name,), (parsed.quoted,)) if isinstance(parsed, Ref) else (
        parsed.parts, dotted_quoting(parsed))
    value = names.read(parts, quoted=quoted)
    hits = [td for td, bound in buckets if value is not None and bound.value_key == value]
    return hits[0] if len(hits) == 1 else None


def _resolve_main_time_dimension(
    *,
    query: SlayerQuery,
    dataset: Optional[SlayerDataset],
    root: Optional[str] = None,
    names: Sequence[Optional[str]] = (),
    named: Callable[[str], Optional[TimeDimension]] = lambda _target: None,
) -> Optional[TimeDimension]:
    """Resolve the active time dimension for transform/windowing: 0 TDs → None; 1 → that TD; 2+ → main_time_dimension (full_name then leaf, else the time dimension a name of the query reads) else the dataset's default_time_dimension else None."""
    tds = list(query.time_dimensions or [])
    if not tds:
        return None
    if len(tds) == 1:
        return tds[0]

    if query.main_time_dimension:
        return _main_time_dimension(tds, target=query.main_time_dimension, root=root, names=names, named=named)

    default = dataset.effective_default_time_dimension if dataset is not None else None
    if default:
        return _host_local_default_td(tds=tds, default=default, root=root)
    return None


def _main_time_dimension(
    tds: List[TimeDimension], *, target: str, root: Optional[str], names: Sequence[Optional[str]],
    named: Callable[[str], Optional[TimeDimension]],
) -> TimeDimension:
    """The time dimension ``main_time_dimension`` names: by its name or full name, then leaf, then a name of the
    query."""
    # Prefer full-name (more specific) over leaf match.
    full_matches, leaf_matches = _named_td_matches(tds=tds, target=target, root=root,
                                                   names=names or [td.alias for td in tds])
    if len(full_matches) == 1:
        return full_matches[0]
    if len(full_matches) > 1:
        # Same field, several granularities: a bare field can't pick a bucket.
        # Per-granularity selection (e.g. date_trunc('year', created_at)) lands in DEV-1925.
        raise AmbiguousReferenceError(
            name=target,
            candidates=[f"date_trunc('{td.granularity}', {td.field})" for td in full_matches],
        )
    if len(leaf_matches) == 1:
        return leaf_matches[0]
    if len(leaf_matches) > 1:
        # Multiple TDs share the leaf; force disambiguation via full_name.
        raise AmbiguousReferenceError(name=target, candidates=[td.field for td in leaf_matches])
    named_td = named(target)
    if named_td is not None:
        return named_td
    raise UnknownReferenceError(
        name=target, scope_kind="TimeDimension", scope_summary=f"time_dimensions: {[td.field for td in tds]}",
        suggestion=None,
    )
