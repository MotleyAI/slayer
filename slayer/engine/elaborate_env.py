"""THE checker + the ``ElaboratedQuery`` environment builder (D2, D4).

Never imports a planner module: binding and compilation both consult it — every
algebra type error raises here, each invoked at its family's original checkpoint.
"""

from __future__ import annotations

import difflib
import re
import unicodedata
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import (
    Any, Callable, Dict, Iterable, Iterator, List, Literal, Mapping, NamedTuple, NoReturn, Optional, Protocol,
    Sequence, Set, Tuple, TypeGuard, cast,
)

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import (
    DataType,
    DatePart,
    NUMERIC_DATATYPES,
    OBSERVED_VALUE_AGGREGATIONS,
    RANK_FAMILY_TRANSFORMS,
    TEMPORAL_DATATYPES,
    TIME_TRANSFORMS,
    TimeGranularity,
    TypeKind,
    kind_of,
)
from slayer.core.errors import (
    PartKind,
    QueryPart,
    Remedy,
    RemedyReference,
    RemedyKind,
    AggregationFilterError,
    ArrayAggUnsupportedError,
    list_databases_text,
    AmbiguousRelationshipPathError,
    AmbiguousReferenceError,
    AssociationError,
    CircularRelationshipPathError,
    ComputedDimensionError,
    DateOperandTypeError,
    DimensionTypeError,
    DistinctDimensionValuesError,
    DuplicateMetricNameError,
    ListTypeError,
    list_remedy,
    DatasetFilterError,
    NameCollisionError,
    NoResultColumnError,
    ParameterGrainError,
    PartitionKeyError,
    PartitionKeyWithoutPrimaryKeyError,
    PositionTypingError,
    NonCellKey,
    ReaggregationError,
    ScalarOperandTypeError,
    TimeAxisError,
    TimeDimensionFieldError,
    TimeLiteralError,
    TimeSpineError,
    TransformInputError,
    UnanalyzableDependencyError,
    UnknownGranularityError,
    UnrelatedDatasetError,
    UnsafeRelationshipInputError,
    WindowFunctionError,
)
from slayer.core.granularity import CustomGranularity, Granularity, nests_into, unknown_granularity_message
from slayer.core.window_duration import parse_window_duration
from slayer.core.keys import (
    BOOL_CONNECTIVE_OPS,
    FillMemberKey,
    Hop,
    Phase,
    filters_rows,
    is_row_leaf,
    WindowKey,
    window_operand_grain,
    is_transform,
    reads_query_window,
    transform_operands,
    display_token,
    DATE_ADD_COUNT_ARG,
    DATE_OPERAND_ARGS,
    LIST_FUNCTIONS,
    LIST_ONLY_FUNCTIONS,
    NULL_SAFE_COMPARISON_OPS,
    NUMERIC_ARG_SCALARS,
    AggregateKey,
    AttachedKey,
    ArrayLiteralKey,
    FieldTypeFn,
    ConsumerNode,
    walk_consumer_positions,
    is_boolean_shaped,
    is_list_call,
    is_local_combined_regroup_ref,
    is_local_partitioned_agg,
    is_ranked,
    is_ranked_over_cells,
    is_reaggregation_key,
    explicit_ranking_key,
    window_kwarg_of,
    boolean_valued,
    conditional_branch_conflict,
    elements_as_numbers,
    list_element_type,
    list_valued,
    literal_type,
    numeric_valued,
    split_top_level_and,
    ArithmeticKey,
    FieldKey,
    FieldSqlKey,
    Grain,
    InKey,
    LiteralKey,
    CastKey,
    ListSetKey,
    SCALAR_SPECS,
    ScalarCallKey,
    scalar_result_type,
    StarKey,
    TimePointCmpKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    temporal_type,
    type_date_values,
    field_leaf,
    field_path,
    value_arg_positions,
    unit_word,
    value_type,
    source_anchor_path,
    operands_grain,
    transform_operand_grain,
    walk_value_keys,
    list_set_key,
    constituent_grain,
    substitute_value_keys,
)
from slayer.core.date_only import normal_op, scan_date_only, whole_day_spelling
from slayer.core.deprecation import scheduled_notice
from slayer.core.models import SlayerDataset
from slayer.core.relationship_walker import walk_terminal
from slayer.core.names import folded_collisions, match_name, match_path
from slayer.core.refs import bucket_remedy, dotted_key_display, key_display, shown_field
from slayer.core.scope import peek_dataset_field
from slayer.core.warnings import AbsentValueWarning, DateOnlyMidnightWarning
from slayer.core.time_zones import check_bucketed_zones
from slayer.core.time_points import (
    TIME_OF_DAY_FORMS, TIME_POINT_FORMS, Instant, Period, TimePoint, ceil_to, floor_to, is_date_only,
    is_relative_token, is_time_point, parse_time_of_day, resolve_time_point, units_after,
)
from slayer.ir.planned import MaskTyping
from slayer.ir.elaborated import (
    AttachedConstituent, ConjunctTyping, ElaboratedQuery, ExpressionEntry, PositionVerdict, Term,
)
from slayer.ir.bound import (
    BoundFilter, DeclaredMetric, NameKind, NameRead, OrderSpec, WholeListRead, bound_filter_from_key,
)
from slayer.ir.prebound import ModePolicy, PreboundQuery
from slayer.ir.terms import (
    Aggregate,
    AggregateHomes,
    Broadcast,
    DatasetT,
    RowExpressionHome,
    StoredDataset,
    Transform,
)


def home_dataset(*, dataset: Optional[SlayerDataset]) -> Optional[DatasetT]:
    """The query's root dataset."""
    if dataset is not None:
        return StoredDataset(data_source=dataset.data_source, dataset_name=dataset.name)
    return None


def _field_blockers(cj: ValueKey, row_agg_set: frozenset) -> Tuple[List[ValueKey], bool]:
    """(aggregates/transforms blocking field typing, saw-attached-ref); a ``row_agg_set``
    aggregate resolves to its row-attached value and counts as aggregate-free."""
    blockers: List[ValueKey] = []
    attached = False

    def _walk(k: ValueKey) -> None:
        nonlocal attached
        if isinstance(k, (AggregateKey, TransformKey)) or is_transform(k):
            # A row-attach root (partitioned aggregate or transform root of a
            # computed dimension) resolves row-side; its subtree is its own scope.
            if k in row_agg_set:
                attached = True
            else:
                blockers.append(k)
            return
        for c in k.children():
            _walk(c)

    _walk(cj)
    return blockers, attached


def _reads_aggregate(k: ValueKey) -> bool:
    return any(isinstance(n, (AggregateKey, TransformKey, AttachedKey)) or is_transform(n) for n in walk_value_keys(k))


def filter_constituents(cj: ValueKey, *, dim_keys: frozenset) -> Tuple[List[ValueKey], bool]:
    """(the outermost aggregates and transforms of ``cj`` outside whole-dimension subtrees, whether it reads an
    aggregate's value otherwise: through a dimension, or attached)."""
    out: List[ValueKey] = []
    through_dimension = False

    def _walk(k: ValueKey) -> None:
        nonlocal through_dimension
        if k in dim_keys or isinstance(k, AttachedKey):
            through_dimension = through_dimension or _reads_aggregate(k)
            return
        if isinstance(k, (AggregateKey, TransformKey)) or is_transform(k):
            if k not in out:
                out.append(k)
            return
        for c in k.children():
            _walk(c)

    _walk(cj)
    return out, through_dimension


def ground_filter_constituents(cj: ValueKey, *, dim_keys: frozenset, query_grain: Grain) -> ValueKey:
    """``cj`` with every ungrained aggregate among its constituents, and in a transform constituent's operand,
    grained at the query grain (a first / last over cells keeps its operand's)."""
    constituents, _ = filter_constituents(cj, dim_keys=dim_keys)

    def _grained(k: ValueKey) -> ValueKey:
        if isinstance(k, AggregateKey):
            if k.partition_keys is not None or is_ranked_over_cells(k) or is_reaggregation_key(k):
                return k
            return k.model_copy(update={"partition_keys": query_grain, "grain_defaulted": True})
        return cast(ValueKey, k.map_children(_grained)) if is_transform(k) else k

    mapping = {c: g for c in constituents if (g := _grained(c)) != c}
    return substitute_value_keys(cj, mapping) if mapping else cj


class GrainWitness(Protocol):
    """The first sub-key of ``key`` that ``grain`` does not determine (semantics Axiom 5), else ``None``."""

    def __call__(self, *, key: ValueKey, grain: Grain) -> Optional[ValueKey]: ...


def undetermined_partition_keys(
    root: ValueKey, *, position: ConsumerPosition, classes: "PositionClasses", witness: GrainWitness,
) -> Iterator[Tuple[ValueKey, ValueKey]]:
    """``(aggregate, key)`` per partition key of a combined-consumed partitioned aggregate that the query grain does
    not determine."""
    grain = Grain.of(classes.dim_keys)
    for n in walk_consumer_positions(root, dim_keys=classes.dim_keys):
        if not (is_partitioned_consumer(n.key) and classes.combined_admits(n, position=position, root=root)):
            continue
        for pk in n.key.partition_keys or ():
            if witness(key=pk, grain=grain) is not None:
                yield n.key, pk


def _metric_failure(cj: ValueKey, *, classes: "PositionClasses", witness: GrainWitness) -> Optional[str]:
    """Why ``cj`` is not legal as a measure, or ``None``."""
    off_grain = row_refs_off_grain(cj, classes.dim_keys, witness=witness)
    if off_grain:
        return (
            f"it references row-level {', '.join(_key_display(k) for k in off_grain)}, not available at the query "
            f"grain (not among the query dimensions)"
        )
    undetermined = next(undetermined_partition_keys(
        cj, position="metric_filter", classes=classes, witness=witness), None)
    if undetermined is not None:
        agg, pk = undetermined
        return f"{_key_display(agg)} is partitioned by '{dotted_key_display(pk)}', which is not a query dimension"
    return None


def _attached_failure(
    cj: ValueKey, *, unrelated_read: Optional[Callable[[ValueKey], Optional[Tuple[ValueKey, str]]]],
) -> Optional[str]:
    """Why ``cj`` has no home to broadcast its attached constituents onto, or ``None``."""
    found = unrelated_read(cj) if unrelated_read is not None else None
    if found is None:
        return None
    reference, dataset = found
    return (
        f"it reads row-level {_key_display(reference)} of {dataset}, which no join path from the population "
        f"reaches, so its attached values have no home rows to broadcast onto"
    )


def type_filter_conjunct(
    cj: ValueKey,
    *,
    classes: "PositionClasses",
    projected_dim_keys: Sequence[ValueKey],
    projected_td_keys: Sequence[ValueKey],
    active_bucket: Optional[ValueKey],
    witness: GrainWitness,
    unrelated_read: Optional[Callable[[ValueKey], Optional[Tuple[ValueKey, str]]]] = None,
) -> ConjunctTyping:
    """Type one filter conjunct (``queries/positions``): aggregate-free → field; else measure when legal as one;
    else field over its attached constituents; else :class:`PositionTypingError` naming each failure."""
    constituents, through_dimension = filter_constituents(cj, dim_keys=classes.dim_keys)
    if not constituents:
        return ConjunctTyping(MaskTyping.FIELD, 1 if through_dimension or reads_query_window(cj) else 0)
    metric = _metric_failure(cj, classes=classes, witness=witness)
    if metric is None:
        return ConjunctTyping(MaskTyping.METRIC, 1)
    attached = _attached_failure(cj, unrelated_read=unrelated_read)
    if attached is None:
        return ConjunctTyping(MaskTyping.FIELD, 1, tuple(
            AttachedConstituent(key=c, grain=constituent_grain(
                c=c, projected_dim_keys=list(projected_dim_keys), projected_td_keys=list(projected_td_keys),
                active_bucket=active_bucket,
            ))
            for c in constituents
        ))
    raise PositionTypingError(
        summary=f"This filter expression is valid as neither a field, a metric, nor a field over its attached "
        f"values. Field typing failed: it references {', '.join(_key_display(k) for k in constituents)}, "
        f"available only after aggregation. Metric typing failed: {metric}. Typing as a field over "
        f"its attached values failed: {attached}.",
        remedies=[Remedy(kind=RemedyKind.REACHED_FIELDS)],
    )


def every_grain_determines(key: ValueKey, *, witness: GrainWitness) -> bool:
    """The empty grain, so every grain, determines ``key`` (Axiom 5): a literal or a singleton's column."""
    return witness(key=key, grain=Grain.EMPTY) is None


def row_refs_off_grain(cj: ValueKey, dim_keys: frozenset, *, witness: GrainWitness) -> List[ValueKey]:
    """Row-level refs outside aggregate subtrees the query grain does not determine (Axiom 5); a dimension's bound
    key is its grouped value."""
    blockers: List[ValueKey] = []
    grain = Grain.of(dim_keys)

    def _walk(k: ValueKey) -> None:
        if k in dim_keys or isinstance(k, AggregateKey):
            return
        if is_row_leaf(k):
            blockers.extend(() if witness(key=k, grain=grain) is None else (k,))
            return
        for c in _row_ref_children(k):
            _walk(c)

    _walk(cj)
    return blockers


def _row_ref_children(k: ValueKey) -> Sequence[ValueKey]:
    if isinstance(k, TransformKey):
        return k.operands  # partition/time keys are transform machinery, not refs
    if is_transform(k):
        return ()  # its keys and operands are judged against its operand grain
    return k.children()


def _key_display(k: ValueKey) -> str:
    if isinstance(k, AggregateKey):
        if isinstance(k.source, FieldKey) and k.source.written is not None:
            name = f"{k.agg}({key_display(k.source)})"
        else:
            leaf = getattr(k.source, "leaf", None) or getattr(k.source, "field_name", None) or "*"
            name = f"{k.agg}({'.'.join((*map(display_token, source_anchor_path(k.source)), leaf))})"
        return f"{name} (partition_by)" if k.written_grain is not None else name
    if isinstance(k, TransformKey):
        return f"{k.op}(...)"
    if isinstance(k, WindowKey):
        return key_display(k)
    if isinstance(k, TimeTruncKey):
        return _key_display(k.source) if isinstance(k.source, (FieldKey, FieldSqlKey)) else key_display(k.source)
    if isinstance(k, (FieldKey, FieldSqlKey)):
        return key_display(k)
    return type(k).__name__


def type_position_conjunct(
    cj: ValueKey,
    *,
    dim_keys: frozenset,
    witness: GrainWitness,
    row_agg_set: frozenset = frozenset(),
    has_metric_position: bool = True,
    position: str = "filter",
) -> ConjunctTyping:
    """Type one conjunct as field (aggregate-free after resolution; attached refs count
    as row-level) else metric (every bare ref available at query grain), else raise
    :class:`PositionTypingError` naming both failures. Field wins a tie."""
    field_blockers, attached = _field_blockers(cj, row_agg_set)
    if not field_blockers:
        return ConjunctTyping(MaskTyping.FIELD, 1 if attached or reads_query_window(cj) else 0)
    if has_metric_position:
        metric_blockers = row_refs_off_grain(cj, dim_keys, witness=witness)
        if not metric_blockers:
            return ConjunctTyping(MaskTyping.METRIC, 1)
        raise PositionTypingError(
            summary=f"This {position} expression is valid as neither a field nor a "
            f"metric. Field typing failed: it references "
            f"{', '.join(_key_display(k) for k in field_blockers)}, available "
            f"only after aggregation. Metric typing failed: it references "
            f"row-level {', '.join(_key_display(k) for k in metric_blockers)}, "
            f"not available at the query grain (not among the query "
            f"dimensions).",
            remedies=[Remedy(kind=RemedyKind.SPLIT_OR_GROUP,
                             references=[RemedyReference(native=_key_display(k)) for k in metric_blockers])],
        )
    raise PositionTypingError(
        summary=f"This {position} expression references "
        f"{', '.join(_key_display(k) for k in field_blockers)}, so it is not a "
        f"field, and metric typing is unavailable because the query has no "
        f"metric position (distinct_dimension_values=False).",
    )


def check_row_window(key: WindowKey) -> None:
    """A row-level window names a dataset: a reference other than the time spine's (semantics Axiom 1)."""
    if key.anchor is None:
        raise WindowFunctionError(
            summary=f"The window `{key_display(key)}` names no dataset, so no rows to run over: it reads no field, "
            f"or only the time spine's.",
            suggestion="Read a field of the dataset whose rows it numbers or aggregates, e.g. ORDER BY orders.id.",
        )


def check_keyless_window_anchor(*, window: WindowKey, dataset: str, keyless: bool) -> None:
    """A query window over a dataset with no primary key runs only over the population's rows (queries/window-functions)."""
    if keyless:
        raise WindowFunctionError(
            summary=f"The window `{key_display(window)}` runs over the rows of {dataset!r}, which has no primary key, "
            f"read from another dataset's rows: its values cannot be matched back to those rows.",
            suggestion=f"Declare a primary key on {dataset!r}, or compute the window in an inner raw-row stage over "
            f"{dataset!r} and read it from there.",
        )


def metric_index(dm: DeclaredMetric) -> Optional[int]:
    """``dm``'s index among the query's metrics, when it was declared there."""
    origin = dm.origin
    return origin.index if origin is not None and origin.kind == PartKind.METRICS else None


def metric_part(dm: DeclaredMetric) -> QueryPart:
    """Metric ``dm`` as a refusal's location."""
    return QueryPart(kind=PartKind.METRICS, name=dm.public_name, index=metric_index(dm))


def check_metrics_at_query_grain(prebound: PreboundQuery, *, witness: GrainWitness) -> None:
    """Every row-level ref of a declared metric outside aggregations is a dimension value or determined by every
    grain."""
    if prebound.distinct_dimension_values is False:
        return
    dim_keys = position_classes(prebound.declared_metrics, grain=prebound.grain_keys).dim_keys
    for dm in prebound.declared_metrics:
        if dm.is_dimension:
            continue
        root = dm.bound.value_key
        blockers = row_refs_off_grain(root, dim_keys, witness=witness)
        if not blockers:
            continue
        names = ", ".join(_key_display(k) for k in blockers)
        if not any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(root)):
            bare = _key_display(blockers[0])
            raise PositionTypingError(
                summary=f"'{bare}' needs an aggregation inside an expression. This metric "
                f"references row-level {names}, not available at the query grain (not "
                f"among the query dimensions).",
                part=QueryPart(kind=PartKind.METRICS, name=dm.public_name, index=metric_index(dm)),
                remedies=[Remedy(kind=RemedyKind.WRAP_IN_AGGREGATE, references=[
                    RemedyReference(native=bare)])],
            )
        raise PositionTypingError(
            summary=f"This metric references row-level {names}, not available at the "
            f"query grain (not among the query dimensions).",
            part=QueryPart(kind=PartKind.METRICS, name=dm.public_name, index=metric_index(dm)),
            remedies=[Remedy(kind=RemedyKind.GROUP_OR_AGGREGATE, references=[
                RemedyReference(native=_key_display(k)) for k in blockers])],
        )




ConsumerPosition = Literal["dimension", "metric", "order", "field_filter", "metric_filter"]


def opaque_keys(key: ValueKey) -> Iterator[ValueKey]:
    """``walk_value_keys`` not descending a re-aggregation root."""
    yield key
    if is_reaggregation_key(key):
        return
    for c in key.children():
        yield from opaque_keys(c)


def is_grained_aggregate(k: ValueKey) -> bool:
    """An explicitly grained aggregate, re-aggregations included."""
    return isinstance(k, AggregateKey) and k.partition_keys is not None


def combined_kind(k: ValueKey, *, homes: AggregateHomes) -> Optional[str]:
    """``local`` / ``cross_partitioned`` / ``cross_bare`` for a combined consumer."""
    if not isinstance(k, AggregateKey) or is_reaggregation_key(k):
        return None
    partitioned = k.partition_keys is not None
    if homes.target_rooted(k):
        return "cross_partitioned" if partitioned else "cross_bare"
    # A host-locus wrap beyond its home already compiles inline at the producer grain.
    if k.locus == "host" and source_anchor_path(k.source):
        return None
    return "local" if partitioned else None


def is_partitioned_consumer(k: ValueKey) -> TypeGuard[AggregateKey]:
    """A partitioned aggregate needing query-dimension keys when consumed combined."""
    return isinstance(k, AggregateKey) and k.partition_keys is not None and not (
        source_anchor_path(k.source) and k.locus == "host"
    )


def is_dimension_transform_root(k: ValueKey) -> bool:
    """A transform over a grained aggregate — in a dimension, it owns its input."""
    return is_transform(k) and any(
        is_grained_aggregate(g) for o in transform_operands(k) for g in opaque_keys(o)
    )


def dimension_nodes(key: ValueKey) -> List[ValueKey]:
    """A computed dimension's consumer nodes, pre-order, not below a transform root."""
    return [n.key for n in walk_consumer_positions(key, opaque=is_dimension_transform_root)]


class ConsumerRoot(NamedTuple):
    key: ValueKey
    position: ConsumerPosition
    metric: Optional[DeclaredMetric]


def consumer_roots(
    *, declared_metrics: Sequence[DeclaredMetric], order_specs: Sequence[OrderSpec],
    bound_filters: Sequence[BoundFilter], metric_typed: frozenset = frozenset(),
) -> Iterator[ConsumerRoot]:
    """Every consumer root with its position; untyped filters are field-typed."""
    for dm in declared_metrics:
        yield ConsumerRoot(dm.bound.value_key, "dimension" if dm.is_dimension else "metric", dm)
    for sp in order_specs:
        yield ConsumerRoot(sp.bound.value_key, "order", None)
    for i, bf in enumerate(bound_filters):
        yield ConsumerRoot(
            bf.value_key, "metric_filter" if i in metric_typed else "field_filter", None,
        )


def uniform_coercions(keys: Iterable[ValueKey]) -> Dict[ValueKey, CastKey]:
    """Each value every read of which in ``keys`` is one declared coercion: its producer may compute it cast."""
    coercions: Dict[ValueKey, Set[CastKey]] = {}
    bare: Set[ValueKey] = set()

    def visit(k: ValueKey) -> None:
        if isinstance(k, CastKey) and k.declared:
            coercions.setdefault(k.source, set()).add(k)
            children = k.source.children()
        else:
            bare.add(k)
            children = k.children()
        for c in children:
            visit(c)

    for k in keys:
        visit(k)
    return {v: next(iter(cs)) for v, cs in coercions.items() if len(cs) == 1 and v not in bare}


class PositionClasses(BaseModel):
    """Row-role keys of the computed dimensions and the combined-position rule."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    dim_keys: frozenset
    #: Partitioned aggregates inside a computed dimension (re-aggregations included).
    row_aggregates: frozenset
    #: Transforms over a grained aggregate inside a computed dimension.
    row_transform_roots: frozenset
    #: The attached constituents of the field-typed filter conjuncts over them.
    filter_constituents: frozenset = frozenset()

    @property
    def row_attached(self) -> frozenset:
        return self.row_aggregates | self.row_transform_roots | self.filter_constituents

    def opaque(self, position: ConsumerPosition) -> Optional[Callable[[ValueKey], bool]]:
        """Keys a position's walk yields but never enters: a dimension's transform
        roots own their input; a field-typed filter reads a dimension's row value whole."""
        if position == "dimension":
            return is_dimension_transform_root
        if position == "field_filter":
            return self.row_attached.__contains__
        return None

    def combined_admits(self, node: ConsumerNode, *, position: ConsumerPosition, root: ValueKey) -> bool:
        """A metric skips partition-key subtrees; a metric, a metric-typed filter and
        an order target skip a dimension's grouped value; an order target that is itself
        a partitioned aggregate is its only consumer; a field-typed filter reference
        to a dimension's own aggregate is row-scope."""
        if position == "metric":
            return not (node.own_pk or node.attach_pk or node.dim_key)
        if position == "metric_filter":
            return not node.dim_key
        if position == "order":
            return not node.dim_key and (node.key is root or not is_partitioned_consumer(root))
        return not (is_partitioned_consumer(node.key) and node.key in self.row_aggregates)


def position_classes(
    declared_metrics: Sequence[DeclaredMetric], *, grain: Sequence[ValueKey], attached_filters: Sequence[ValueKey] = (),
) -> PositionClasses:
    """The row-role keys of the ``grain`` members, the computed dimensions and the ``attached_filters`` (field-typed
    filter conjuncts over attached constituents)."""
    aggs: set = set()
    troots: set = set()
    for dm in declared_metrics:
        if not dm.is_dimension:
            continue
        nodes = dimension_nodes(dm.bound.value_key)
        aggs.update(k for k in nodes if is_grained_aggregate(k))
        troots.update(k for k in nodes if is_dimension_transform_root(k))
    dim_keys = frozenset(grain)
    return PositionClasses(
        dim_keys=dim_keys,
        row_aggregates=frozenset(aggs), row_transform_roots=frozenset(troots),
        filter_constituents=frozenset(
            c for f in attached_filters for c in filter_constituents(f, dim_keys=dim_keys)[0]
        ),
    )


def attached_filter_keys(
    bound_filters: Sequence[BoundFilter], filter_typings: Sequence[ConjunctTyping],
) -> List[ValueKey]:
    """The field-typed filter conjuncts over attached constituents."""
    return [bf.value_key for bf, ct in zip(bound_filters, filter_typings) if ct.constituents]


def position_typing_context(prebound: PreboundQuery) -> Tuple[frozenset, frozenset]:
    """(dim_keys, row-attached set) for position typing."""
    pc = position_classes(prebound.declared_metrics, grain=prebound.grain_keys)
    return pc.dim_keys, pc.row_attached


def _combined_consumers(
    prebound: PreboundQuery, *, filter_typings: Sequence[ConjunctTyping],
    order_texts: Sequence[Optional[str]],
) -> List[Tuple[ValueKey, ConsumerPosition, QueryPart]]:
    """(root, position, error location) of every combined-phase consumer."""
    texts = list(prebound.bound_filter_texts)
    consumers: List[Tuple[ValueKey, ConsumerPosition, QueryPart]] = [
        (dm.bound.value_key, "metric", metric_part(dm))
        for dm in prebound.declared_metrics if not dm.is_dimension
    ]
    for i, sp in enumerate(prebound.order_specs):
        text = order_texts[i] if i < len(order_texts) else i
        consumers.append((sp.bound.value_key, "order", QueryPart(kind=PartKind.ORDER, name=text, index=i)))
    for i, (bf, ct) in enumerate(zip(prebound.bound_filters, filter_typings, strict=True)):
        if ct.typing == MaskTyping.METRIC:
            text = texts[i] if i < len(texts) else None
            consumers.append((bf.value_key, "metric_filter", QueryPart(kind=PartKind.FILTERS, name=text or None)))
    return consumers


def check_combined_partition_keys(
    prebound: PreboundQuery, *, filter_typings: Sequence[ConjunctTyping], witness: GrainWitness,
    order_texts: Sequence[Optional[str]] = (),
) -> None:
    """Every partition key of a combined-consumed partitioned aggregate — plain,
    cross-dataset or re-aggregation — is determined by the query grain; judged after typing."""
    n_grain = prebound.n_dims + prebound.n_time_dimensions
    classes = position_classes(prebound.declared_metrics, grain=prebound.grain_keys)
    consumers = _combined_consumers(
        prebound, filter_typings=filter_typings, order_texts=order_texts,
    )
    available = [
        RemedyReference(native=dm.listed_name, entry=dm.origin) for dm in prebound.declared_metrics[:n_grain]
        if dm.declared_name is not None
    ]
    for root, position, location in consumers:
        for _, pk in undetermined_partition_keys(root, position=position, classes=classes, witness=witness):
            check_partition_key_resolves(
                label=location, pk=pk, is_query_dim=False, ambiguous=False, maps_to_bucket=False, lenient=False,
                available_dims=available,
            )


def _has_partitioned_ref(
    vk: ValueKey, *, row_agg_set: frozenset, homes: Optional[AggregateHomes],
    crossing_root: Optional[Callable[[ValueKey], bool]],
) -> bool:
    """ANY partitioned / cross-dataset / crossing aggregate ref forces the split so each conjunct lowers
    to its own placement."""
    return any(
        is_local_combined_regroup_ref(k, row_agg_set=row_agg_set)
        or is_local_partitioned_agg(k)
        or (homes is not None and homes.target_rooted(k))
        or (crossing_root is not None and crossing_root(k))
        for k in walk_value_keys(vk)
    )


def type_and_split_filters(
    prebound: PreboundQuery,
    *,
    witness: GrainWitness,
    crossing_root: Optional[Callable[[ValueKey], bool]] = None,
    split: bool = True,
    homes: Optional[AggregateHomes] = None,
    unrelated_read: Optional[Callable[[ValueKey], Optional[Tuple[ValueKey, str]]]] = None,
) -> Tuple[PreboundQuery, List[ConjunctTyping]]:
    """Type every filter conjunct (raising the typing error for none), splitting a filter string into per-conjunct
    masks when its conjuncts route differently; a field over attached constituents has its ungrained ones grained at
    the query grain. Returns (rebuilt prebound, typings aligned with its filters)."""
    old = list(prebound.bound_filters)
    classes = position_classes(prebound.declared_metrics, grain=prebound.grain_keys)
    dim_keys, row_agg_set = classes.dim_keys, classes.row_attached
    has_metric_position = prebound.distinct_dimension_values is not False
    query_grain = Grain.of(prebound.grain_keys)

    def _typed(cj: ValueKey) -> Tuple[ValueKey, ConjunctTyping]:
        if not has_metric_position:
            return cj, type_position_conjunct(
                cj, dim_keys=dim_keys, witness=witness, row_agg_set=row_agg_set, has_metric_position=False,
            )
        grounded = ground_filter_constituents(cj, dim_keys=dim_keys, query_grain=query_grain)
        typing = type_filter_conjunct(
            grounded, classes=classes, projected_dim_keys=prebound.dimension_keys,
            projected_td_keys=prebound.time_dimension_keys, active_bucket=prebound.main_time_key,
            witness=witness, unrelated_read=unrelated_read,
        )
        return (grounded, typing) if typing.constituents else (cj, typing)

    texts = list(prebound.bound_filter_texts)
    entries: List[Tuple[BoundFilter, Optional[str], ConjunctTyping]] = []
    for i, bf in enumerate(old):
        conjuncts = (
            split_top_level_and(bf.value_key)
            if split and i >= prebound.n_date_range
            else [bf.value_key]
        )
        typed = [_typed(cj) for cj in conjuncts]
        conjunct_typings = [ct for _, ct in typed]
        entries.extend(_retyped_filter(bf, text=texts[i], typed=typed, split=len(conjuncts) > 1 and (
            _has_partitioned_ref(bf.value_key, row_agg_set=row_agg_set, homes=homes, crossing_root=crossing_root)
            or len(set(conjunct_typings)) > 1
            or any(ct.constituents for ct in conjunct_typings)
        )))
    typings = [ct for _, _, ct in entries]
    if len(entries) == len(old) and all(bf is o for (bf, _, _), o in zip(entries, old)):
        return prebound, typings
    updated = prebound.model_copy(update={
        "bound_filters": [bf for bf, _, _ in entries],
        "bound_filter_texts": [text for _, text, _ in entries],
    })
    return updated, typings


def _retyped_filter(
    bf: BoundFilter, *, text: Optional[str], typed: Sequence[Tuple[ValueKey, ConjunctTyping]], split: bool,
) -> List[Tuple[BoundFilter, Optional[str], ConjunctTyping]]:
    """``bf`` as the filters its typed conjuncts make: one per conjunct when split, else itself (a grounded single
    conjunct rebuilt)."""
    if split:
        return [(bound_filter_from_key(cj), None, ct) for cj, ct in typed]
    if len(typed) == 1 and typed[0][0] is not bf.value_key:
        grounded = bound_filter_from_key(typed[0][0]).model_copy(update={"row_restriction": bf.row_restriction})
        return [(grounded, text, typed[0][1])]
    return [(bf, text, max((ct for _, ct in typed), key=lambda ct: ct.stratum))]


def check_computed_dim_name_collision(*, name: str, query_metric_collision: bool) -> None:
    """A computed dimension's name must not shadow a query metric (a field's name it may)."""
    if query_metric_collision:
        raise NameCollisionError(
            summary="The computed dimension name collides with a query metric "
            "of the same name.",
            part=QueryPart(kind=PartKind.DIMENSIONS, name=name),
            suggestion="Choose a different name.",
        )


def check_stage_flatten_collision(*, flat_name: str, collides: bool, entries: Tuple[str, ...] = ()) -> None:
    """Two projected fields must not flatten to one downstream name (both the declaration-time and stage-schema firing points)."""
    if collides:
        named = f" ({' and '.join(repr(e) for e in entries)})" if entries else ""
        raise NameCollisionError(
            summary=f"Stage field name collision on {flat_name!r}: two projected "
            f"fields{named} flatten to the same downstream name.",
            suggestion="Give one an explicit alias to disambiguate.",
        )


def check_metric_dedupe_collision(
    *, prior_expression: str, expression: str, public_name: str,
    same_key: bool, same_meta: bool,
) -> None:
    """Unnamed metrics sharing a derived result key must be the same value with the same metadata."""
    if not same_key:
        raise NameCollisionError(
            summary=f"Metrics {prior_expression!r} and {expression!r} both derive "
            f"the result key {public_name!r} but compute different values.",
            suggestion="Rename one (set 'alias') to disambiguate.",
        )
    if not same_meta:
        raise NameCollisionError(
            summary=f"Metrics {prior_expression!r} and {expression!r} merge into "
            f"one result column {public_name!r} but declare different label/type.",
            suggestion="Rename one (set 'alias') to disambiguate.",
        )


def check_derived_name_collision(*, name: str, first: str, second: str, collides: bool) -> None:
    """Two distinct entries may not take one name, one of them derived."""
    if collides:
        raise NameCollisionError(
            summary=f"{first!r} and {second!r} both take the name {name!r}.",
            suggestion="Give one an 'alias' to disambiguate.",
        )


def check_coerced_expression_reference(*, expression: str, aliases: List[str]) -> None:
    """A filter or order naming by its text a formula that entries coerce differently names no single column."""
    if len(aliases) > 1:
        raise NameCollisionError(
            summary=f"{expression!r} is listed by {', '.join(repr(a) for a in aliases)} with different datatypes, so "
            f"its text names none of those columns.",
            suggestion="Refer to the column by its alias.",
        )


def check_duplicate_metric_name(*, name: str, occurrences: List[str]) -> NoReturn:
    """Two different expressions may not claim one public name (both registry firing points)."""
    raise DuplicateMetricNameError(name=name, occurrences=occurrences)


def check_result_names_case(*, names: Iterable[str]) -> None:
    """A fresh query's result names may not differ only in case (names match in any case)."""
    for group in folded_collisions(names):
        raise NameCollisionError(
            summary=f"Result names {' and '.join(repr(n) for n in group)} differ only in case; names match in any "
            f"case, so they collide.",
            suggestion="Rename one of them.",
        )


def validate_dataset_filter(*, mf: str, references: Iterable[Tuple[SlayerDataset, str]]) -> None:
    """Reject a dataset filter naming a saved metric, each ``(owner, leaf)`` reference judged on its owner."""
    for owner, col in references:
        if col in {m.name for m in owner.metrics or []}:
            raise DatasetFilterError(
                summary=f"The dataset filter references metric {col!r}. "
                f"Dataset filters can only reference row-level fields (WHERE).",
                location=f"dataset filter {mf!r}",
                remedies=[Remedy(kind=RemedyKind.METRIC_CONDITION)],
            )


def _aggregate_terms(
    roots: List[ValueKey], *, home: DatasetT, query_grain: Grain, homes: AggregateHomes,
) -> Tuple[Dict[ValueKey, Term], List[TransformKey]]:
    """(aggregate terms, transform keys seen) across ``roots``. Each aggregate's
    home comes from the elaborator's map."""
    terms: Dict[ValueKey, Term] = {}
    transforms: List[TransformKey] = []
    for root in roots:
        for k in walk_value_keys(root):
            if isinstance(k, AggregateKey) and k not in terms:
                grain = (
                    k.partition_keys if k.partition_keys is not None
                    else query_grain
                )
                resolved = homes.of(k)
                terms[k] = Aggregate(
                    home=home, recipe=k, grain=grain, home_path=resolved.path, home_kind=resolved.kind,
                )
            elif isinstance(k, TransformKey):
                transforms.append(k)
    return terms, transforms


def _add_transform_terms(
    *, terms: Dict[ValueKey, Term], transforms: List[TransformKey],
) -> None:
    for tk in transforms:
        if tk in terms or not isinstance(tk.input, AggregateKey):
            continue
        if tk.op in TIME_TRANSFORMS and tk.time_key is None:
            continue
        inner = terms.get(tk.input)
        if isinstance(inner, Aggregate):
            terms[tk] = Transform(input=inner, recipe=tk)


def _terms_for(
    roots: List[ValueKey], *, home: Optional[DatasetT], query_grain: Grain, homes: AggregateHomes,
) -> Dict[ValueKey, Term]:
    """One term per unique aggregate/transform key, memoized by key identity.

    An aggregate's grain is its explicit partition grain, else the query grain;
    a transform term exists where its input is an aggregate with a term (the
    checker owns rejecting the rest — inert here).
    """
    if home is None:
        return {}
    terms, transforms = _aggregate_terms(roots, home=home, query_grain=query_grain, homes=homes)
    _add_transform_terms(terms=terms, transforms=transforms)
    return terms


_FIELD: PositionVerdict = "field"
_METRIC: PositionVerdict = "metric"
_VERDICT_OF: Dict[MaskTyping, PositionVerdict] = {
    MaskTyping.FIELD: _FIELD, MaskTyping.METRIC: _METRIC,
}


def _entry(
    root: ValueKey,
    *,
    verdict: PositionVerdict,
    home: Optional[DatasetT],
    query_grain: Grain,
    terms: Dict[ValueKey, Term],
) -> ExpressionEntry:
    """Type one top-level expression: grain and broadcast insertions (D5)."""
    agg_terms: List[Aggregate] = []
    seen: set = set()
    for k in walk_value_keys(root):
        if isinstance(k, AggregateKey) and k in terms and k not in seen:
            seen.add(k)
            term = terms[k]
            if isinstance(term, Aggregate):
                agg_terms.append(term)
    grains = {t.grain for t in agg_terms}
    broadcasts: Tuple[Broadcast, ...] = ()
    grain = query_grain
    if len(grains) > 1:
        union = Grain.EMPTY
        for g in grains:
            union = union.union(g)
        broadcasts = tuple(
            Broadcast(source=t, into=union)
            for t in agg_terms
            if t.grain != union
        )
        grain = union
    elif len(grains) == 1 and verdict == "field":
        grain = next(iter(grains))
    return ExpressionEntry(
        verdict=verdict, home=home, grain=grain, broadcasts=broadcasts,
    )





def _read_behind(aggregates: Sequence[AggregateKey], *, reads: Sequence[NameRead]) -> Optional[NameRead]:
    """The first of ``reads`` whose key holds one of ``aggregates``."""
    wanted = set(aggregates)
    return next((r for r in reads if any(k in wanted for k in walk_value_keys(r.key))), None)


def _reference(read: NameRead) -> List[RemedyReference]:
    return [RemedyReference(native=read.spelling, field=True)]


def _named(read: NameRead) -> str:
    return f"{'aliased ' if read.kind is NameKind.METRIC_ALIAS else ''}{read.spelling!r}"


def _name_fix(read: NameRead, *, nested: bool) -> List[Remedy]:
    """The fix of an ungrained aggregate that entered a dimension through the reference ``read``, ``nested`` in a
    transform or not."""
    if read.kind is NameKind.METRIC_ALIAS:
        kind = RemedyKind.METRIC_ALIAS_IN_DIMENSION
    else:
        kind = RemedyKind.METRIC_IN_DIMENSION if nested or not read.whole else RemedyKind.METRIC_AS_DIMENSION
    return [Remedy(kind=kind, references=_reference(read))]


def check_computed_dimension(  # NOSONAR(S3776) — sequential fail-closed guard checks over one shared walk (all_keys / transforms / inner_aggs); each arm raises its own contract error, and extracting them scatters the shared state and the ordered narrative.
    *, name, bound, distinct_dimension_values, part: Optional[QueryPart] = None, reads: Sequence[NameRead] = (),
) -> None:
    """Grain rules for one computed dimension; ``part`` defaults to the dimension ``name``. An aggregate that entered
    through one of ``reads`` is refused by that reference."""
    part = part or QueryPart(kind=PartKind.DIMENSIONS, name=name)
    all_keys = list(walk_value_keys(bound.value_key))
    transforms = [k for k in all_keys if isinstance(k, TransformKey)]
    for tk in transforms:
        inner_aggs = [
            k for o in tk.operands for k in walk_value_keys(o) if isinstance(k, AggregateKey)
        ]
        # Two permanent type rules (closure-axiom typed residue), not deferrals.
        if not inner_aggs:
            raise ComputedDimensionError(
                summary=f"The transform '{tk.op}' inside the computed dimension "
                f"must take an aggregate input — a transform acts on "
                f"aggregates, e.g. {tk.op}(sum(orders.amount, partition_by=orders.city)).",
                part=part,
            )
        ungrained = [a for a in inner_aggs if a.partition_keys is None and not is_ranked_over_cells(a)]
        if ungrained:
            read = _read_behind(aggregates=ungrained[:1], reads=reads)
            if read is not None and not distinct_dimension_values:
                # Raw rows refuse any aggregate, so partition_by= is no fix here.
                raise ComputedDimensionError(
                    summary=f"The computed dimension references the metric {read.spelling!r}, an aggregate, so it "
                    "cannot be used with distinct_dimension_values=False (raw rows).",
                    part=part, remedies=[Remedy(kind=RemedyKind.RAW_ROWS_NO_REFERENCE, references=_reference(read))],
                )
            if read is not None:
                raise ComputedDimensionError(
                    summary=f"The metric {_named(read)} aggregates with no partition_by=, so in a dimension it would "
                    "aggregate over the query's own dimensions and add no grouping.",
                    part=part, remedies=_name_fix(read=read, nested=True),
                )
            raise ComputedDimensionError(
                summary=f"The aggregate '{ungrained[0].agg}"
                f"({dotted_key_display(ungrained[0].source)})' inside the transform in the "
                f"computed dimension must declare partition_by= explicitly: "
                f"the ungrained default (the query's own dimensions) would "
                f"include the dimension being defined.",
                part=part,
            )
    aggs = [k for k in all_keys if isinstance(k, AggregateKey)]
    if not aggs:
        return  # row-level
    if not distinct_dimension_values:
        read = _read_behind(aggregates=aggs, reads=reads)
        if read is not None:
            raise DistinctDimensionValuesError(
                summary=f"The computed dimension references the metric {read.spelling!r}, an aggregate, so it cannot "
                "be used with distinct_dimension_values=False (raw rows).",
                part=part, remedies=[Remedy(kind=RemedyKind.RAW_ROWS_NO_REFERENCE, references=_reference(read))],
            )
        raise DistinctDimensionValuesError(
            summary="The computed dimension references an aggregate, so it cannot "
            "be used with distinct_dimension_values=False (raw rows).",
            part=part,
            suggestion="Remove the flag (the default aggregates) or drop the "
            "aggregate from the dimension.",
        )
    for agg in aggs:
        # A first / last over an aggregate is typed by its operand (semantics Axiom 5).
        if agg.partition_keys is None and not is_ranked_over_cells(agg):
            read = _read_behind(aggregates=[agg], reads=reads)
            if read is not None:
                raise ComputedDimensionError(
                    summary=f"The metric {_named(read)} aggregates with no partition_by=, so in a dimension it would "
                    "aggregate over the query's own dimensions and add no grouping.",
                    part=part, remedies=_name_fix(read=read, nested=False),
                )
            raise ComputedDimensionError(
                summary="The aggregate inside the computed dimension must declare "
                "the grain it aggregates over with partition_by=, e.g. "
                "'CASE WHEN sum(orders.amount, partition_by=orders.city) > 5000 THEN 1 ELSE 0 END'. "
                "Without partition_by the group key is a function of the query's "
                "own dimensions and adds no grouping.",
                part=part,
            )


def check_opaque_grouping_dim(
    *, full_name: str, dim_type: Optional[DataType], will_group_by: bool,
) -> None:
    """Reject an opaque dimension the query will GROUP BY."""
    if not will_group_by:
        return
    if dim_type is not None and dim_type.is_opaque:
        raise DimensionTypeError(
            summary="The field cannot be used as a dimension: its type does "
            "not support the GROUP BY / DISTINCT this query requires.",
            part=QueryPart(kind=PartKind.DIMENSIONS, name=full_name),
            suggestion="Define a derived field that extracts a comparable value "
            "instead, e.g. sql=\"payload->>'status'\" with type TEXT.",
        )


def _axis_suggestion(operand: ValueKey, *, op: str, time_key: ValueKey) -> str:
    """The remedy for a missing axis: the consuming nested first/last's operand, else ``partition_by=``."""
    axis = dotted_key_display(time_key)
    consumer = next(
        (k for k in walk_value_keys(operand) if is_ranked_over_cells(k) and explicit_ranking_key(k) == time_key),
        None,
    )
    if consumer is not None:
        return (f"The nested {consumer.agg}() consumes the time bucket '{axis}': apply {op}() to "
                f"the {consumer.agg}()'s operand instead, or to another operand that keeps '{axis}'.")
    return f"Include the time key '{axis}' in the inner aggregate's partition_by= so the operand varies along it."


def _time_ordered(
    k: ValueKey, *, active_bucket: Optional[ValueKey],
) -> Optional[Tuple[str, str, ValueKey, ValueKey]]:
    """``(kind, op, operand, time key)`` of a time-ordered term: a time-ordered transform, a ``first`` / ``last``
    over an aggregate ranked by a time bucket, or a windowed aggregation over an aggregate (along the active bucket)."""
    if isinstance(k, TransformKey) and k.op in TIME_TRANSFORMS and k.time_key is not None:
        return "transform", k.op, k.input, k.time_key
    if not is_reaggregation_key(k):
        return None
    if window_kwarg_of(k) is not None:
        return None if active_bucket is None else ("aggregation", k.agg, k.source, active_bucket)
    rk = explicit_ranking_key(k)
    return ("aggregation", k.agg, k.source, rk) if is_ranked(k) and isinstance(rk, TimeTruncKey) else None


def check_temporal_axis(
    declared_metrics, *, bound_filters=(), order_specs=(), query_grain: Grain = Grain.EMPTY,
    active_bucket: Optional[ValueKey] = None,
) -> None:
    """Every time-ordered term's operand grain contains its time axis, in every position (Axioms 2.4, 11.3)."""
    roots = [dm.bound.value_key for dm in declared_metrics]
    roots += [bf.value_key for bf in bound_filters]
    roots += [sp.bound.value_key for sp in order_specs]
    for found in (_time_ordered(k, active_bucket=active_bucket) for root in roots for k in walk_value_keys(root)):
        if found is None:
            continue
        kind, op, operand, time_key = found
        if time_key in transform_operand_grain(operand, query_grain=query_grain, active_bucket=active_bucket):
            continue
        raise TimeAxisError(
            summary=f"The operand of {op}() is at a grain that does not contain the time axis "
            f"'{dotted_key_display(time_key)}', so it does not vary along it.",
            location=f"{kind} {op!r}",
            suggestion=_axis_suggestion(operand, op=op, time_key=time_key),
        )


_AXIS_REMEDY = Remedy(kind=RemedyKind.TIME_AXIS)


def with_bucket_remedy(main: Remedy, remedy: Optional[str]) -> List[Remedy]:
    """``main``, led by grouping on ``remedy``'s time bucket when a dimension is an integer extraction."""
    if remedy is None:
        return [main]
    return [Remedy(kind=RemedyKind.TIME_BUCKET, references=[RemedyReference(native=remedy)]), main]


def check_windowed_time_dimension(*, resolved: bool, remedy: Optional[str] = None) -> None:
    """A windowed metric needs a resolvable query time dimension (both windowed guard sites)."""
    if resolved:
        return
    raise TimeAxisError(
        summary="Windowed metric could not resolve its time dimension.",
        remedies=with_bucket_remedy(_AXIS_REMEDY, remedy),
    )


_SPINE_REMEDY = Remedy(kind=RemedyKind.SPINE_USE)


def check_unrelated_row_read(
    *, reference: Optional[ValueKey], dataset: str, population: SlayerDataset, location: str,
) -> None:
    """A row-level read of a dataset no relationship path reaches, outside an aggregation's inputs, raises."""
    if reference is None:
        return
    field = reference.source if isinstance(reference, TimeTruncKey) else reference
    ref = key_display(field)
    spelling = population.spelling
    raise UnrelatedDatasetError(
        summary=f"{ref} reads {dataset}, which no relationship path reaches from the population "
        f"{spelling}: it meets {spelling} as a product, so it is read only through aggregates.",
        location=location,
        suggestion=_unrelated_read_remedy(field, ref=ref, population=population),
    )


def check_reaggregation_in_one_group(*, alias: str, population: str, planned: bool) -> None:
    """Over a product anchor a re-aggregation is computed at one home: an operand no one group holds, or one with a
    written grain or a window, raises."""
    if planned:
        return
    raise UnrelatedDatasetError(
        summary=f"Metric {alias!r} re-aggregates over the product {population}, which is computed only for an "
        "operand homed in one of its groups, with no partition_by= and no window= of its own.",
        suggestion="Re-aggregate one group's datasets without partition_by= or window=, or query that group alone.",
    )


def _unrelated_read_remedy(field: ValueKey, *, ref: str, population: SlayerDataset) -> str:
    """Aggregate the read, led by the population's field its tokens spell when joined with ``__``."""
    aggregate = f"Aggregate it, e.g. max({ref})."
    if not isinstance(field, (FieldKey, FieldSqlKey)):
        return aggregate
    path = field_path(field)
    if any(isinstance(t, Hop) for t in path):
        return aggregate
    flat = peek_dataset_field(dataset=population, name="__".join((*map(display_token, path), field_leaf(field))))
    if flat is None:
        return aggregate
    return f"Read the population's field {flat.name!r}, or aggregate it, e.g. max({ref})."


def check_unrelated_filter_sides(
    *, conjunct: ValueKey, datasets: Optional[frozenset], population: str,
) -> None:
    """A filter condition reading an unrelated dataset together with anything else raises."""
    if not datasets:
        return
    raise UnrelatedDatasetError(
        summary=f"The filter condition {key_display(conjunct)} reads {', '.join(sorted(datasets))} "
        f"together with another dataset, but no relationship path reaches {', '.join(sorted(datasets))} "
        f"from the population {population}: each condition must read one side alone.",
        suggestion="Split it into AND-ed conditions that each read one dataset.",
    )


def check_spine_clash(*, clash: bool) -> None:
    """A stored dataset named ``time_spine`` shadows the built-in spine."""
    if clash:
        raise TimeSpineError(
            summary="A stored dataset is named 'time_spine', the built-in time spine's reserved name.",
            suggestion="Rename the stored dataset; the built-in time_spine cannot be shadowed.",
        )


def check_spine_raw_rows(*, raw_rows: bool) -> None:
    """A spine population has no rows to return one by one."""
    if raw_rows:
        raise TimeSpineError(
            summary="A time_spine query cannot set distinct_dimension_values=false: the spine has no rows.",
            remedies=[_SPINE_REMEDY],
        )


def check_spine_aggregation(*, offender: Optional[str]) -> None:
    """No aggregation is homed on the spine: it has no countable rows."""
    if offender is not None:
        raise TimeSpineError(
            summary=f"`{offender}` aggregates over time_spine, which has no countable rows.",
            location=offender,
            suggestion="Aggregate a fact's own fields; group by time_spine.timestamp as a time dimension.",
        )


def check_spine_plain_use(*, offender: Optional[str], position: str, remedy: Optional[str] = None) -> None:
    """The spine field appears only bucketed by a granularity, or in a bound."""
    if offender is not None:
        raise TimeSpineError(
            summary=f"time_spine.timestamp in {position} `{offender}` is not a bucketed time dimension.",
            location=offender,
            remedies=with_bucket_remedy(_SPINE_REMEDY, remedy),
        )


_SPINE_AXIS_REMEDY = Remedy(kind=RemedyKind.SPINE_BUCKET)


def check_spine_time_dimension(*, offender: Optional[str], remedy: Optional[str] = None) -> None:
    """An expression is never an axis: a time dimension reads the spine field only as the bare field."""
    if offender is not None:
        raise TimeSpineError(
            summary=f"Time dimension `{offender}` reads time_spine.timestamp inside an expression; "
            f"an expression is never an axis.",
            part=QueryPart(kind=PartKind.TIME_DIMENSIONS, name=offender),
            remedies=with_bucket_remedy(_SPINE_AXIS_REMEDY, remedy),
        )


def check_spine_filter(*, offender: Optional[str]) -> None:
    """A filter on the spine field must be a frame bound."""
    if offender is not None:
        raise TimeSpineError(
            summary=f"Filter `{offender}` on time_spine.timestamp is not a lower or upper bound.",
            location=offender,
            remedies=[Remedy(kind=RemedyKind.SPINE_FILTER)],
        )


def check_spine_lower_bound(*, has_lower: bool) -> None:
    """A spine query bounds the spine from below."""
    if not has_lower:
        raise TimeSpineError(
            summary="A time_spine query needs a lower bound on time_spine.timestamp.",
            suggestion="Add a lower bound: a date_range on the spine time dimension, or a filter "
            "time_spine.timestamp >= '<time point>'.",
        )


def check_granularity_known(
    *, name: str, granularity: Optional[Granularity], defined: Mapping[str, CustomGranularity], where: str,
) -> Granularity:
    """A granularity name must be built-in or defined on the query's datasource."""
    if granularity is None:
        raise UnknownGranularityError(
            summary=unknown_granularity_message(name=name, defined=defined.values(), where=where),
        )
    return granularity


def check_dimension_call_known(*, entry: str, defined: Mapping[str, CustomGranularity]) -> NoReturn:
    """A single-field dimension call naming no granularity, scalar, transform or built-in aggregation."""
    raise UnknownGranularityError(
        summary=unknown_granularity_message(name=entry, defined=defined.values(), where="dimensions"),
        suggestion="For a time bucket write date_trunc('<unit>', expr); a custom aggregation used as a "
        "dimension must carry ``partition_by=``.",
    )


def check_time_dimension_field(
    *,
    name: str,
    field_type: Optional[DataType],
    requested_granularity: Granularity,
    bucketed_leaves: Sequence[Tuple[str, Granularity]] = (),
    is_expression: bool = False,
    zone: Optional[str] = None,
    bucketed_zones: Sequence[Tuple[str, str]] = (),
    time_role: bool = False,
) -> None:
    """A time dimension must be temporal (DATE / TIMESTAMP); every bucketed leaf — stage, query-backed cache, or hand-set ``DatasetField.granularity`` — re-buckets only to the same or a nesting-coarser granularity (closure Axiom 9). One message for all three origins."""
    if field_type not in TEMPORAL_DATATYPES and time_role and not is_expression:
        raise TimeDimensionFieldError(
            summary=f"Field {name!r} has the time role (dimension.is_time) but no calendar type ({field_type}); a time "
            f"dimension needs a Date or DateTime field.",
            part=QueryPart(kind=PartKind.TIME_DIMENSIONS, name=name),
            suggestion=f"Define a Date field over {name!r} (e.g. an expression building the date) and bucket that.",
        )
    if field_type not in TEMPORAL_DATATYPES:
        kind = "expression" if is_expression else "field"
        raise TimeDimensionFieldError(
            summary=f"A time dimension must reference a temporal {kind} "
            f"(DATE / TIMESTAMP); got {kind} type {field_type!r}.",
            part=QueryPart(kind=PartKind.TIME_DIMENSIONS, name=name),
            suggestion="Wrap it in CAST(… AS TIMESTAMP) or CAST(… AS DATE)."
            if is_expression and field_type is None else None,
        )
    check_bucketed_zones(name=name, zone=zone, bucketed_zones=bucketed_zones)
    for leaf, upstream in bucketed_leaves:
        if requested_granularity == upstream or nests_into(upstream, requested_granularity):
            continue
        field = "field" if leaf == name else f"field {leaf!r}"
        raise TimeDimensionFieldError(
            summary=f"Cannot re-bucket to '{requested_granularity}': the "
            f"{field} is already bucketed at '{upstream}', which "
            f"does not nest into '{requested_granularity}'.",
            part=QueryPart(kind=PartKind.TIME_DIMENSIONS, name=name),
            suggestion="Request the same or a nesting-coarser granularity, or "
            "bucket the raw field instead.",
        )


def time_dimension_type(source: ValueKey, *, field_type: FieldTypeFn) -> Optional[DataType]:
    """A time dimension expression's type: DATE / TIMESTAMP when provably temporal, else a provable other type, else ``None``."""
    return temporal_type(source, field_type=field_type) or _count_type(source, field_type=field_type)


def check_row_expression_home(*, location: str, home: RowExpressionHome) -> None:
    """A row-level expression in a value position has a dataset determining every operand (Axiom 2.2)."""
    if home.path is not None:
        return
    reads = " and ".join(
        f"{o.operand} across the fanning or unproven hop to {o.hop}" if o.hop else o.operand for o in home.operands
    )
    raise UnsafeRelationshipInputError(
        summary=f"The expression reads {reads}, from {home.common}: no dataset determines every field it reads.",
        location=location,
        suggestion="Aggregate one operand to a grain the other's dataset determines, or group by each field as its "
        "own dimension.",
    )


_RAW_ROW_PARTS = {"dimension": PartKind.DIMENSIONS, "time dimension": PartKind.TIME_DIMENSIONS}


def check_raw_row_determined(
    *, kind: str, name: str, crossing: Optional[Tuple[str, Optional[str], Optional[str]]], population: str,
) -> None:
    """Raw rows: the population determines every leaf a dimension reads over provably to-one hops (Axiom 12.5);
    ``crossing`` is ``population_crossing``'s."""
    if crossing is None:
        return
    leaf, hop, listed = crossing
    if hop is None:
        check_entry_dependencies_analyzable(kind=kind, name=name, field=leaf)
    raise DistinctDimensionValuesError(
        summary=f"distinct_dimension_values=False lists one row per row of {population}, but the {kind} reads "
        f"{leaf} across the fanning or unproven relationship hop to {hop}, which would repeat rows of {population}.",
        location=f"{kind} {name!r}",
        part=QueryPart(kind=_RAW_ROW_PARTS[kind], name=name) if kind in _RAW_ROW_PARTS else None,
        remedies=[Remedy(kind=RemedyKind.RAW_ROWS_FINER, references=[RemedyReference(native=leaf, field=True)])
                  if listed is None else list_remedy(kind=RemedyKind.RAW_ROWS_LIST, field=listed)],
    )


_NON_NUMERIC_TYPES = frozenset(t for t in DataType if t.kind in (
    TypeKind.TEXT, TypeKind.BOOLEAN, TypeKind.DATE, TypeKind.TIMESTAMP, TypeKind.TIME, TypeKind.UNKNOWN))


def _operand_display(k: object) -> str:
    if isinstance(k, LiteralKey):
        k = k.value
    if isinstance(k, str):
        return f"'{k}'"
    if isinstance(k, ScalarCallKey):
        return f"{k.name}({', '.join(_operand_display(a) for a in k.args)})"
    if isinstance(k, CastKey):
        return f"{'TRY_CAST' if k.try_ else 'CAST'}({_operand_display(k.source)} AS {k.type_text})"
    if isinstance(k, ArithmeticKey):
        if len(k.operands) == 1:
            return f"{k.op}{_operand_display(k.operands[0])}"
        return f" {k.op} ".join(_operand_display(o) for o in k.operands)
    if isinstance(k, (AggregateKey, TransformKey, WindowKey, FieldKey, FieldSqlKey, TimeTruncKey)):
        return _key_display(k)
    if isinstance(k, ArrayLiteralKey):
        return f"[{', '.join(_operand_display(v) for v in k.values)}]"
    if isinstance(k, ListSetKey):
        return _operand_display(k.source)
    return str(k)


_LITERAL_TYPES: Mapping[type, DataType] = MappingProxyType({
    bool: DataType.BOOLEAN, str: DataType.STRING,
})


def _leaf_count_type(key: object, *, field_type: FieldTypeFn) -> Optional[DataType]:
    if isinstance(key, (FieldKey, FieldSqlKey)):
        return field_type(key)
    if isinstance(key, LiteralKey):
        return _LITERAL_TYPES.get(type(key.value))
    if isinstance(key, (ArithmeticKey, TimePointCmpKey, InKey)) and is_boolean_shaped(key):
        return DataType.BOOLEAN
    if isinstance(key, ScalarCallKey):
        return scalar_result_type(key)
    if isinstance(key, CastKey) and kind_of(key.data_type) is not TypeKind.UNKNOWN:
        return key.data_type
    return None


def _count_type_operands(key: object) -> Sequence[object]:
    if isinstance(key, AggregateKey):
        return [key.source] if key.agg.lower() in OBSERVED_VALUE_AGGREGATIONS else []
    if isinstance(key, ArithmeticKey):
        return key.operands
    if isinstance(key, ScalarCallKey):
        return [key.args[i] for i in value_arg_positions(key.name, len(key.args))]
    return []


def _count_type(key: object, *, field_type: FieldTypeFn) -> Optional[DataType]:
    """A non-numeric type the count provably has, else ``None`` (unknown or numeric)."""
    known = temporal_type(key, field_type=field_type) or _leaf_count_type(key, field_type=field_type)
    if known is not None:
        return known
    for operand in _count_type_operands(key):
        found = _count_type(operand, field_type=field_type)
        if found in _NON_NUMERIC_TYPES:
            return found
    return None


#: The parts a time of day has.
_TIME_OF_DAY_PARTS = frozenset({DatePart.HOUR.value, DatePart.MINUTE.value, DatePart.SECOND.value})


def _is_time_of_day(key: object, *, field_type: FieldTypeFn) -> bool:
    return value_type(key, field_type=field_type) is DataType.TIME


def _require_temporal(fn: str, operand: object, *, field_type: FieldTypeFn) -> None:
    if temporal_type(operand, field_type=field_type) is not None:
        return
    if _is_time_of_day(operand, field_type=field_type):
        raise DateOperandTypeError(
            summary=f"{fn}() does not take `{_operand_display(operand)}`: it is a time of day (Time), which only "
            f"hour, minute and second read.",
            suggestion="Read a part with date_part('hour' | 'minute' | 'second', x), or pass a DATE / TIMESTAMP value.",
        )
    conflict = (
        conditional_branch_conflict(operand, field_type=field_type) if isinstance(operand, ScalarCallKey) else None
    )
    if conflict is not None:
        a, b = conflict
        raise DateOperandTypeError(
            summary=f"{fn}() needs a DATE or TIMESTAMP operand; `{_operand_display(operand)}` is not one: its "
            f"branches return both {a.value} and {b.value}.",
            suggestion="CAST every non-temporal branch to DATE or TIMESTAMP.",
        )
    raise DateOperandTypeError(
            summary=f"{fn}() needs a DATE or TIMESTAMP operand; "
            f"`{_operand_display(operand)}` is not one.",
            suggestion="Pass a field declared DATE / TIMESTAMP (set DatasetField.datatype), "
            "min/max/first/last of one, a date function, now() / current_date(), "
            "or an ISO literal such as '2024-01-31' or '2024-01-31 10:00:00'.",
        )


def _check_date_call(key: ScalarCallKey, *, field_type: FieldTypeFn) -> None:
    if (key.name == "date_part" and unit_word(key.args[0]) in _TIME_OF_DAY_PARTS
            and _is_time_of_day(key.args[1], field_type=field_type)):
        return
    for pos in DATE_OPERAND_ARGS[key.name]:
        _require_temporal(key.name, key.args[pos], field_type=field_type)
    if key.name != "date_add":
        return
    count = key.args[DATE_ADD_COUNT_ARG]
    if _count_type(count, field_type=field_type) in _NON_NUMERIC_TYPES:
        raise DateOperandTypeError(
            summary=f"date_add() count `{_operand_display(count)}` is not numeric.",
            suggestion="Pass an integer, or a numeric field or expression "
            "(it is truncated toward zero).",
        )


def check_date_operands(*, roots: Sequence[ValueKey], field_type: FieldTypeFn) -> None:
    """Every date-function and ``date_trunc`` operand must be DATE/TIMESTAMP and every ``date_add`` count numeric."""
    keys = [key for root in roots for key in walk_value_keys(root)]
    for key in keys:  # innermost first: a ``date_trunc`` inside a date function names its field
        if isinstance(key, TimeTruncKey):
            _require_temporal(str(key.granularity), key.source, field_type=field_type)
    for key in keys:
        if isinstance(key, ScalarCallKey) and key.name in DATE_OPERAND_ARGS:
            _check_date_call(key, field_type=field_type)


def check_conditional_branches(*, roots: Sequence[ValueKey], field_type: FieldTypeFn) -> None:
    """Every value-returning conditional's branches must share one type."""
    for root in roots:
        for key in walk_value_keys(root):
            if not isinstance(key, ScalarCallKey):
                continue
            conflict = conditional_branch_conflict(key, field_type=field_type)
            if conflict is None:
                continue
            a, b = conflict
            call = "CASE" if key.name == "iif" else f"{key.name}()"
            raise ScalarOperandTypeError(
                summary=f"{call} `{_operand_display(key)}` returns both {a.value} and {b.value}; its branches "
                f"must share one type.",
                suggestion=f"CAST one branch so both are {a.value} (or both {b.value}).",
            )


_PLAIN_COMPARISON_OPS = frozenset({"==", "!=", "<", "<=", ">", ">="})
_MIRRORED = {"==": "==", "!=": "!=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}


def resolve_time_points(
    key: ValueKey, *, field_type: FieldTypeFn, now: datetime, units: Mapping[str, CustomGranularity],
) -> ValueKey:
    """Lower every time-point comparison in ``key`` to typed relational bounds (relative-token
    units: built-in or ``units``); a temporal operand compared with a non-time-point string fails closed."""
    rebuilt = cast(ValueKey, key.map_children(
        lambda c: resolve_time_points(c, field_type=field_type, now=now, units=units),
    ))
    rebuilt = _type_time_of_day_strings(rebuilt, field_type=field_type)
    if isinstance(rebuilt, TimePointCmpKey):
        return _lower_time_point(rebuilt, field_type=field_type, now=now, units=units)
    if isinstance(rebuilt, ArithmeticKey):
        _check_plain_time_comparison(rebuilt, field_type=field_type)
    return rebuilt


_ANNOUNCED_OPS = frozenset({"<=", ">", "=", "!="})
#: Comparisons whose string operand, facing a time of day, is its ``TIME`` literal.
_COMPARISON_OPS = frozenset({*_PLAIN_COMPARISON_OPS, "=", "<>", *NULL_SAFE_COMPARISON_OPS})
_COMPUTING_OPS = frozenset({"+", "-", "*", "/", "%"})


def _is_text_literal(key: object) -> TypeGuard[LiteralKey]:
    return isinstance(key, LiteralKey) and isinstance(key.value, str)


def _time_literal(text: object, *, beside: object) -> LiteralKey:
    moment = parse_time_of_day(text) if isinstance(text, str) else None
    if moment is None:
        raise TimeLiteralError(
            summary=f"'{text}' is not a time of day.",
            location=f"comparison with `{_operand_display(beside)}`",
            suggestion=f"Write {TIME_OF_DAY_FORMS}.",
        )
    return LiteralKey(value=moment)


def _timed_point_cmp(key: TimePointCmpKey) -> ValueKey:
    literal = _time_literal(key.point, beside=key.operand)
    if key.op in _MEMBERSHIP_SQL:
        return InKey(field=key.operand, values=(literal,), negated=key.op == _NOT_IN)
    op = _arith_op(key.op)
    if key.literal_on_left:
        return ArithmeticKey(op=_MIRRORED[op], operands=(literal, key.operand))
    return ArithmeticKey(op=op, operands=(key.operand, literal))


def _timed_comparison(key: ArithmeticKey, *, timed: Callable[[object], bool]) -> ValueKey:
    if key.op.lower() not in _COMPARISON_OPS or len(key.operands) != 2:
        return key
    left, right = key.operands
    if _is_text_literal(right) and timed(left):
        return key.model_copy(update={"operands": (left, _time_literal(right.value, beside=left))})
    if _is_text_literal(left) and timed(right):
        return key.model_copy(update={"operands": (_time_literal(left.value, beside=right), right)})
    return key


def _timed_in(key: InKey, *, timed: Callable[[object], bool]) -> ValueKey:
    if not timed(key.field) or not any(_is_text_literal(v) for v in key.values):
        return key
    values = tuple(_time_literal(v.value, beside=key.field) if _is_text_literal(v) else v for v in key.values)
    return key.model_copy(update={"values": values})


def _timed_nullif(key: ScalarCallKey, *, timed: Callable[[object], bool]) -> ValueKey:
    if key.name != "nullif" or len(key.args) != 2 or not _is_text_literal(key.args[1]) or not timed(key.args[0]):
        return key
    return key.model_copy(update={"args": (key.args[0], _time_literal(key.args[1].value, beside=key.args[0]))})


def _type_time_of_day_strings(key: ValueKey, *, field_type: FieldTypeFn) -> ValueKey:
    """``key`` with a string in a comparison slot facing a time of day read as its ``TIME`` literal."""
    def timed(k: object) -> bool:
        return _is_time_of_day(k, field_type=field_type)

    if isinstance(key, TimePointCmpKey):
        return _timed_point_cmp(key) if timed(key.operand) else key
    if isinstance(key, ArithmeticKey):
        return _timed_comparison(key, timed=timed)
    if isinstance(key, InKey):
        return _timed_in(key, timed=timed)
    if isinstance(key, ScalarCallKey):
        return _timed_nullif(key, timed=timed)
    return key


def _refuse_time_of_day(key: object, operand: object, *, why: str) -> NoReturn:
    raise ScalarOperandTypeError(
        summary=f"`{_operand_display(key)}` {why}: `{_operand_display(operand)}` is a time of day (Time).",
        suggestion="A time of day compares with another time of day (or a 'HH:MM:SS' string) and takes no "
        "arithmetic; read its parts with hour(), minute() and second().",
    )


def _other_typed(operands: Sequence[object], *, field_type: FieldTypeFn) -> Optional[DataType]:
    """The first known type among ``operands`` that is no time of day."""
    for operand in operands:
        t = None if _is_null_literal(operand) else value_type(operand, field_type=field_type)
        if t is not None and t is not DataType.TIME and not t.is_opaque:
            return t
    return None


def _checked_operands(key: object) -> Sequence[object]:
    if isinstance(key, ArithmeticKey):
        return key.operands
    if isinstance(key, InKey):
        return (key.field, *key.values)
    if isinstance(key, ScalarCallKey) and key.name == "nullif":
        return key.args
    return ()


def _check_time_of_day_key(key: object, *, field_type: FieldTypeFn) -> None:
    operands = _checked_operands(key)
    timed = next((o for o in operands if _is_time_of_day(o, field_type=field_type)), None)
    if timed is None:
        return
    if isinstance(key, ArithmeticKey):
        if key.op in _COMPUTING_OPS:
            _refuse_time_of_day(key, timed, why="computes with a time of day")
        if key.op.lower() not in _COMPARISON_OPS:
            return
    other = _other_typed(operands, field_type=field_type)
    if other is not None:
        _refuse_time_of_day(key, timed, why=f"compares a time of day with a {other.value} value")


def check_time_of_day_operands(*, roots: Sequence[ValueKey], field_type: FieldTypeFn) -> None:
    """A time of day takes no arithmetic and compares only with another time of day."""
    for root in roots:
        for key in walk_value_keys(root):
            _check_time_of_day_key(key, field_type=field_type)


def _field_parts(key: object) -> Optional[Tuple[str, ...]]:
    """A field operand's relationship path plus its leaf; ``None`` for anything else."""
    if isinstance(key, FieldKey):
        return (*map(display_token, key.path), key.leaf)
    if isinstance(key, FieldSqlKey):
        return (*map(display_token, key.path), key.field_name)
    return None


DateVariables = Mapping[Tuple[Tuple[str, ...], str, str, bool], Tuple[str, ...]]


def _binding_variables(variables: DateVariables, *, key: TimePointCmpKey, field: Tuple[str, ...]) -> Tuple[str, ...]:
    """Every variable bound at ``key``'s comparison of ``field`` (paths matched as references)."""
    quoted = [False] * len(field)
    wanted = (normal_op(key.op), key.point.strip(), key.literal_on_left)
    names = {n for (parts, *rest), bound in variables.items() if tuple(rest) == wanted
             and match_path(parts=field, declared=[parts], quoted=quoted) is not None for n in bound}
    return tuple(sorted(names))


def date_only_notices(
    roots: Sequence[ValueKey], *, field_type: FieldTypeFn, variables: DateVariables,
) -> List[DateOnlyMidnightWarning]:
    """One notice per spelling of a date-only literal compared with a TIMESTAMP operand (bucketed finer than a day, if
    at all) where its midnight reading changed the rows; ``variables`` names the variables that bound each."""
    out: Dict[str, DateOnlyMidnightWarning] = {}
    for key in (k for root in roots for k in walk_value_keys(root)):
        if not isinstance(key, TimePointCmpKey) or key.reads_whole_day or key.op not in _ANNOUNCED_OPS:
            continue
        date_text = key.point.strip()
        _, t, gran = _time_operand(key.operand, field_type=field_type)
        if kind_of(t) is not TypeKind.TIMESTAMP or not is_date_only(date_text) or (
                gran is not None and nests_into(TimeGranularity.DAY, gran)):
            continue
        operand = _operand_display(key.operand)
        field = _field_parts(key.operand)
        notice = date_only_notice(
            comparison=key_display(key), operand=operand, date=date_text,
            whole_day=whole_day_spelling(operand=operand, op=key.op, date=date_text),
            variables=_binding_variables(variables, key=key, field=field) if field else (),
        )
        out.setdefault(notice.message, notice)
    return list(out.values())


def saved_date_only_notices(
    dataset: SlayerDataset, *, datasets_by_name: Mapping[str, Optional[SlayerDataset]],
) -> List[DateOnlyMidnightWarning]:
    """The notices for ``dataset``'s saved metrics and field filters, typed through its relationships to ``datasets_by_name``."""
    datasets = {n: m for n, m in datasets_by_name.items() if m is not None}
    out: Dict[str, DateOnlyMidnightWarning] = {}
    texts = [*(m.text for m in dataset.metrics), *(c.filter for c in dataset.fields if c.filter)]
    for text in texts:
        for site in scan_date_only(text).sites:
            if kind_of(_saved_field_type(dataset, parts=site.parts, datasets_by_name=datasets)) is not TypeKind.TIMESTAMP:
                continue
            notice = date_only_notice(
                comparison=text[site.start:site.end], operand=site.operand, date=site.date, whole_day=site.twin,
            )
            out.setdefault(notice.message, notice)
    return list(out.values())


def _saved_field_type(
    dataset: SlayerDataset, *, parts: Sequence[str], datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[DataType]:
    """The type of the field ``parts`` names from ``dataset`` (names matched as references are); ``None`` when
    unresolvable."""
    quals, leaf = list(parts[:-1]), parts[-1]
    if quals and match_name(name=quals[0], declared=[dataset.name], quoted=False) is not None:
        quals = quals[1:]
    try:
        found = walk_terminal(judge_revisits=True, root=dataset, path=quals, datasets_by_name=datasets_by_name)
        owner = found[0] if found is not None else None
        name = match_name(name=leaf, declared=[c.name for c in owner.fields], quoted=False) if owner else None
    except (AmbiguousRelationshipPathError, AmbiguousReferenceError, CircularRelationshipPathError):
        return None
    field = owner.get_field(name) if owner is not None and name is not None else None
    return field.datatype if field is not None else None


def date_only_notice(
    *, comparison: str, whole_day: str, operand: str, date: str, variables: Sequence[str] = (),
) -> DateOnlyMidnightWarning:
    noun = "variable" if len(variables) == 1 else "variables"
    via = f", bound through the {noun} {' or '.join(repr(v) for v in variables)}," if variables else ""
    day_form = f"{operand} in '{date}'"
    day = "" if whole_day == day_form else f"; the day itself is `{day_form}`"
    message = scheduled_notice(
        f"`{comparison}`{via} compares with {date} 00:00:00 (midnight), not the whole day, as in SQL; "
        f"write `{whole_day}` for the whole day{day}.",
        removal="3.0",
    )
    return DateOnlyMidnightWarning(comparison=comparison, whole_day=whole_day, variables=list(variables),
                                   message=message)


class SampledField(BaseModel):
    """A TEXT field (or a list of TEXT's elements) by its qualified ``reference``, with its complete sample list."""

    reference: str
    values: List[str]


#: The field whose complete samples a key's values are compared with: scalar (``False``) or list elements (``True``).
SampledFn = Callable[[object, bool], Optional[SampledField]]
_MEMBERSHIP_CALLS = frozenset({"contains", "contains_any", "contains_all"})


def _folded(text: str) -> str:
    """``text`` with case, accents and trailing spaces ignored."""
    stripped = "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))
    return stripped.casefold().rstrip(" ")


def _text_values(keys: Iterable[object]) -> List[str]:
    return [k.value for k in keys if isinstance(k, LiteralKey) and isinstance(k.value, str) and not k.stored]


def _compared(key: object, *, sampled: SampledFn) -> Tuple[Optional[SampledField], List[str], bool]:
    """``(field, its compared text values, negated)`` for a comparison ``key``; no field for anything else."""
    if isinstance(key, ArithmeticKey) and key.op in ("==", "!=") and len(key.operands) == 2:
        left, right = key.operands
        field, value = (sampled(left, False), right) if isinstance(right, LiteralKey) else (sampled(right, False), left)
        return field, _text_values([value]), key.op == "!="
    if isinstance(key, InKey):
        return sampled(key.field, False), _text_values(key.values), key.negated
    if isinstance(key, ScalarCallKey) and key.name in _MEMBERSHIP_CALLS and len(key.args) == 2:
        listed, wanted = key.args
        values = wanted.values if isinstance(wanted, ArrayLiteralKey) else (wanted,)
        return sampled(listed, True), _text_values(values), False
    return None, [], False


def _suggestion(value: str, *, samples: Sequence[str], folds: bool) -> Optional[str]:
    if not folds:
        folded = next((s for s in samples if _folded(s) == _folded(value)), None)
        if folded is not None:
            return folded
    return next(iter(difflib.get_close_matches(value, list(samples), n=1)), None)


def _absent(field: SampledField, values: Sequence[str], *, folds: bool) -> List[str]:
    """``values`` the field's samples lack under the database's text equality."""
    held = {_folded(s) for s in field.values} if folds else set(field.values)
    return [v for v in values if (_folded(v) if folds else v) not in held]


def _with_negation(key: ValueKey, *, negated: bool) -> Iterator[Tuple[ValueKey, bool]]:
    """Every key under ``key``, each with whether an odd number of ``not`` encloses it through Boolean connectives
    alone (a ``not`` outside an aggregate negates its result, not its row conditions)."""
    yield key, negated
    op = key.op if isinstance(key, ArithmeticKey) else None
    inner = (negated != (op == "not")) if op in BOOL_CONNECTIVE_OPS else False
    for child in key.children():
        yield from _with_negation(child, negated=inner)


def absent_value_notices(
    roots: Sequence[Tuple[QueryPart, ValueKey]], *, sampled: SampledFn, folds: bool,
) -> List[AbsentValueWarning]:
    """One notice per field and text value a comparison in ``roots`` tests that the field's complete samples lack
    (``folds``: the database's equality ignores case, accents and trailing spaces)."""
    out: Dict[Tuple[str, str], AbsentValueWarning] = {}
    for part, root in roots:
        for key, negated in _with_negation(root, negated=False):
            field, values, flips = _compared(key, sampled=sampled)
            for value in _absent(field, values, folds=folds) if field is not None else ():
                assert field is not None
                out.setdefault((field.reference, value), AbsentValueWarning.of(
                    field=field.reference, value=value, part=part, negated=negated != flips,
                    suggestion=_suggestion(value, samples=field.values, folds=folds),
                ))
    return list(out.values())


def _time_operand(
    operand: ValueKey, *, field_type: FieldTypeFn,
) -> Tuple[ValueKey, Optional[DataType], Optional[Granularity]]:
    """``(bounded operand, its temporal type, bucket granularity)``: a direct ``date_trunc``
    bounds ``col``; ISO literals in a conditional count as dates when that makes it temporal."""
    if isinstance(operand, TimeTruncKey):
        t = temporal_type(operand.source, field_type=field_type)
        return operand.source, t, operand.granularity
    t = temporal_type(operand, field_type=field_type)
    if t is None:
        typed = type_date_values(operand)
        typed_t = temporal_type(typed, field_type=field_type)
        if typed_t is not None:
            return typed, typed_t, None
    return operand, t, None


def _check_plain_time_comparison(key: ArithmeticKey, *, field_type: FieldTypeFn) -> None:
    if key.op not in _PLAIN_COMPARISON_OPS or len(key.operands) != 2:
        return
    left, right = key.operands
    if isinstance(right, LiteralKey) and isinstance(right.value, str) and not isinstance(left, LiteralKey):
        operand, text = left, right.value
    elif isinstance(left, LiteralKey) and isinstance(left.value, str) and not isinstance(right, LiteralKey):
        operand, text = right, left.value
    else:
        return
    if _time_operand(operand, field_type=field_type)[1] is not None:
        _raise_not_a_time_point(operand=operand, text=text)


def _raise_not_a_time_point(*, operand: object, text: str) -> NoReturn:
    raise TimeLiteralError(
        summary=f"'{text}' is not a time point.",
        location=f"comparison with `{_operand_display(operand)}`",
        suggestion=f"Write {TIME_POINT_FORMS}.",
    )


_NOT_IN = "not in"
_MEMBERSHIP_SQL = {"in": "IN", _NOT_IN: "NOT IN"}


def _lower_time_point(
    key: TimePointCmpKey, *, field_type: FieldTypeFn, now: datetime, units: Mapping[str, CustomGranularity],
) -> ValueKey:
    target, t, gran = _time_operand(key.operand, field_type=field_type)
    if t is None:
        return _non_temporal_comparison(key, units=units)
    point = resolve_time_point(key.point, now=now, units=units, whole_day=key.reads_whole_day)
    if point is None:
        _raise_not_a_time_point(operand=key.operand, text=key.point)
    op = {"in": "=", _NOT_IN: "!="}.get(key.op, key.op)
    if isinstance(point, Instant) and gran is None:
        return ArithmeticKey(op=_arith_op(op), operands=(target, _bound(point.value, t=t, key=key)))
    if isinstance(point, Period) and gran is None and point.sub_day and t is DataType.DATE:
        _raise_sub_day(key)
    lo, hi = _range_bounds(point, gran=gran)
    if lo is None:
        start = point.value if isinstance(point, Instant) else point.start
        return _past_the_end(op, target=target, pivot=_bound(floor_to(start, TimeGranularity.DAY), t=t, key=key))
    low = _bound(lo, t=t, key=key)
    if hi is None:
        return _open_ended(op, target=target, low=low)
    return _in_range(op, target=target, low=low, high=_bound(hi, t=t, key=key))


def _range_bounds(point: TimePoint, *, gran: Optional[Granularity]) -> Tuple[Optional[datetime], Optional[datetime]]:
    """The ``[lo, hi)`` operand range ``point`` covers, bucketed by ``gran``; ``None`` past the end of time."""
    if isinstance(point, Instant):
        assert gran is not None
        return _ceil(point.value, gran), units_after(floor_to(point.value, gran), gran, 1)
    if gran is None:
        return point.start, point.next_start
    return _ceil(point.start, gran), point.next_start and _ceil(point.next_start, gran)


def _past_the_end(op: str, *, target: ValueKey, pivot: LiteralKey) -> ValueKey:
    """``target <op> R`` for a range ``R`` past every representable bucket: every row lies before it."""
    every = ArithmeticKey(op="or", operands=(ArithmeticKey(op=">=", operands=(target, pivot)),
                                             ArithmeticKey(op="<", operands=(target, pivot))))
    return ArithmeticKey(op="and", operands=every.operands) if op in ("=", ">=", ">") else every


def _in_range(op: str, *, target: ValueKey, low: LiteralKey, high: LiteralKey) -> ValueKey:
    """``target <op> [low, high)``."""
    if op == "=":
        return ArithmeticKey(op="and", operands=(
            ArithmeticKey(op=">=", operands=(target, low)), ArithmeticKey(op="<", operands=(target, high)),
        ))
    if op == "!=":
        return ArithmeticKey(op="or", operands=(
            ArithmeticKey(op="<", operands=(target, low)), ArithmeticKey(op=">=", operands=(target, high)),
        ))
    rel_op, value = {">=": (">=", low), ">": (">=", high), "<": ("<", low), "<=": ("<", high)}[op]
    return ArithmeticKey(op=rel_op, operands=(target, value))


def _ceil(value: datetime, gran: Granularity) -> Optional[datetime]:
    """``ceil_to``; ``None`` past the end of representable time."""
    try:
        return ceil_to(value, gran)
    except (OverflowError, ValueError):
        return None


def _open_ended(op: str, *, target: ValueKey, low: LiteralKey) -> ValueKey:
    """``target <op> P`` for a period ``P`` from ``low`` to the end of representable time."""
    at_or_after = ArithmeticKey(op=">=", operands=(target, low))
    before = ArithmeticKey(op="<", operands=(target, low))
    return {"=": at_or_after, ">=": at_or_after, "!=": before, "<": before,
            "<=": ArithmeticKey(op="or", operands=(at_or_after, before)),
            ">": ArithmeticKey(op="and", operands=(at_or_after, before))}[op]


def _arith_op(op: str) -> str:
    return "==" if op == "=" else op


def _bound(value: datetime, *, t: DataType, key: TimePointCmpKey) -> LiteralKey:
    """``value`` as a literal of the operand's type; a DATE operand takes only midnight."""
    if t is not DataType.DATE:
        return LiteralKey(value=value)
    if value != floor_to(value, TimeGranularity.DAY):
        _raise_sub_day(key)
    return LiteralKey(value=value.date())


def _raise_sub_day(key: TimePointCmpKey) -> NoReturn:
    raise TimeLiteralError(
        summary=f"`{_operand_display(key.operand)}` has day resolution (DATE), "
        f"so the sub-day time point '{key.point}' cannot bound it.",
        suggestion="Use a day-or-coarser time point, or compare a TIMESTAMP field.",
    )


def _non_temporal_comparison(key: TimePointCmpKey, *, units: Mapping[str, CustomGranularity]) -> ValueKey:
    """A literal time point against a non-temporal operand keeps its plain-string meaning."""
    op_text = _MEMBERSHIP_SQL.get(key.op, key.op)
    check_extraction_literal(operand=key.operand, text=key.point, op=op_text, units=units)
    if key.op in _MEMBERSHIP_SQL or is_relative_token(key.point, units=units):
        raise DateOperandTypeError(
            summary=f"'{key.point}' is a time point, but `{_operand_display(key.operand)}` "
            f"is not a DATE or TIMESTAMP operand.",
            suggestion="Declare the field's type as DATE or TIMESTAMP (set DatasetField.datatype), "
            "or compare it with a plain value.",
        )
    op = _arith_op(key.op)
    literal = LiteralKey(value=key.point, stored=key.stored)
    if key.literal_on_left:
        return ArithmeticKey(op=_MIRRORED[op], operands=(literal, key.operand))
    return ArithmeticKey(op=op, operands=(key.operand, literal))


# Positions where TEXT beside a number reads as a number (spec: queries/mixed-type-coercion).
_COERCED_OPS = frozenset({"==", "!=", "<", "<=", ">", ">=", *NULL_SAFE_COMPARISON_OPS, "+", "-", "*", "/", "%"})


def _text_valued(key: object, *, field_type: FieldTypeFn) -> bool:
    """Whether ``key``'s value is certainly TEXT."""
    if isinstance(key, LiteralKey):
        return isinstance(key.value, str)
    if isinstance(key, (FieldKey, FieldSqlKey)):
        return field_type(key) is DataType.STRING
    if isinstance(key, CastKey):
        return key.data_type is DataType.STRING
    if isinstance(key, AggregateKey):
        return key.agg.lower() in OBSERVED_VALUE_AGGREGATIONS and _text_valued(key.source, field_type=field_type)
    if isinstance(key, ScalarCallKey):
        spec = SCALAR_SPECS.get(key.name)
        if spec is not None and spec.result is not None:
            return spec.result is DataType.STRING
        values = [key.args[i] for i in value_arg_positions(key.name, len(key.args))]
        known = [a for a in values if not (isinstance(a, LiteralKey) and a.value is None)]
        return bool(known) and all(_text_valued(a, field_type=field_type) for a in known)
    return False


def _as_number(key: ValueKey, *, beside: ValueKey) -> ValueKey:
    """A TEXT operand read as a number: a literal converted now, anything else ``TRY_CAST(… AS DOUBLE)``."""
    if isinstance(key, LiteralKey) and isinstance(key.value, str):
        return LiteralKey(value=_number_literal(key.value, beside=beside))
    return CastKey(source=key, type_text="DOUBLE", data_type=DataType.FLOAT, try_=True)


_BARE_YEAR = re.compile(r"\s*\d{4}\s*")


def check_extraction_literal(
    *, operand: ValueKey, text: str, op: str, units: Mapping[str, CustomGranularity] = MappingProxyType({}),
) -> None:
    """An integer extraction compared with a date-shaped literal (not a bare year or a number) is refused."""
    remedy = bucket_remedy(operand)
    if remedy is None or _BARE_YEAR.fullmatch(text) or not is_time_point(text, units=units):
        return
    raise DateOperandTypeError(
        summary=f"'{text}' is a date, but `{key_display(operand)}` is an integer extraction, never equal to a date.",
        suggestion=f"Compare the time bucket instead: {remedy} {op} '{text}'.",
    )


def _number_literal(text: str, *, beside: ValueKey) -> Decimal:
    check_extraction_literal(operand=beside, text=text, op="=")
    try:
        value = Decimal(text.strip())
    except InvalidOperation:
        value = None
    if value is None or not value.is_finite():
        raise ScalarOperandTypeError(
            summary=f"'{text}' is not a number, so it cannot meet the number `{_operand_display(beside)}`.",
            suggestion="Compare with a number (e.g. 100), or compare text with text.",
        )
    return value


def coerce_text_numbers(key: ValueKey, *, field_type: FieldTypeFn) -> ValueKey:
    """TEXT beside a number in a comparison, ``IN``, arithmetic or ``greatest`` / ``least`` reads as a number;
    a number function over TEXT fails (literals convert); ``||`` reads a number as its text and refuses a BOOLEAN."""
    rebuilt = cast(ValueKey, key.map_children(lambda c: coerce_text_numbers(c, field_type=field_type)))

    def text(k: object) -> bool:
        return _text_valued(k, field_type=field_type)

    def number(k: object) -> bool:
        return numeric_valued(k, field_type=field_type)

    def boolean(k: object) -> bool:
        return boolean_valued(k, field_type=field_type)

    if isinstance(rebuilt, ArithmeticKey) and rebuilt.op in _COERCED_OPS and len(rebuilt.operands) == 2:
        return _coerce_binary(rebuilt, text=text, number=number)
    if isinstance(rebuilt, InKey):
        return _coerce_in(rebuilt, text=text, number=number)
    if isinstance(rebuilt, ScalarCallKey):
        return _coerce_scalar_args(rebuilt, text=text, number=number, boolean=boolean)
    return rebuilt


_ZONED_COMPARED_OPS = frozenset({"==", "=", "!=", "<>", "<", "<=", ">", ">=", *NULL_SAFE_COMPARISON_OPS})


def coerce_zoned_comparisons(
    key: ValueKey, *, zoned: Callable[[object], bool], field_type: FieldTypeFn,
) -> ValueKey:
    """A naive timestamp compared with a zoned-instant field converts to the field's type; the field stays bare."""
    rebuilt = cast(ValueKey, key.map_children(
        lambda c: coerce_zoned_comparisons(c, zoned=zoned, field_type=field_type)))
    if not (isinstance(rebuilt, ArithmeticKey) and rebuilt.op in _ZONED_COMPARED_OPS and len(rebuilt.operands) == 2):
        return rebuilt
    left, right = rebuilt.operands

    def naive(k: ValueKey) -> bool:
        # A temporal literal renders as ISO text, which already reads as the field's type.
        literal = isinstance(k, LiteralKey) and isinstance(k.value, date)
        return not literal and not zoned(k) and kind_of(temporal_type(k, field_type=field_type)) is TypeKind.TIMESTAMP

    if zoned(left) and naive(right):
        return rebuilt.model_copy(update={"operands": (left, _as_zoned(right))})
    if zoned(right) and naive(left):
        return rebuilt.model_copy(update={"operands": (_as_zoned(left), right)})
    return rebuilt


def _as_zoned(key: ValueKey) -> ValueKey:
    return CastKey(source=key, type_text="TIMESTAMP", data_type=DataType.DATETIME)


def _coerce_binary(key: ArithmeticKey, *, text: Callable[[object], bool], number: Callable[[object], bool]) -> ValueKey:
    left, right = key.operands
    if text(left) and number(right):
        return key.model_copy(update={"operands": (_as_number(left, beside=right), right)})
    if number(left) and text(right):
        return key.model_copy(update={"operands": (left, _as_number(right, beside=left))})
    return key


def _coerce_in(key: InKey, *, text: Callable[[object], bool], number: Callable[[object], bool]) -> ValueKey:
    if text(key.field) and all(number(v) for v in key.values):
        return key.model_copy(update={"field": _as_number(key.field, beside=key.values[0])})
    if number(key.field) and any(text(v) for v in key.values):
        values = tuple(cast(LiteralKey, _as_number(v, beside=key.field)) if text(v) else v for v in key.values)
        return key.model_copy(update={"values": values})
    return key


def _raise_numeric_text(key: ScalarCallKey, arg: object) -> NoReturn:
    display = _operand_display(arg)
    raise ScalarOperandTypeError(
        summary=f"{key.name}() reads numbers, but `{display}` is TEXT.",
        suggestion=f"Convert numbers stored as text: {key.name}(TRY_CAST({display} AS DOUBLE)).",
    )


def _numeric_scalar_args(key: ScalarCallKey, *, text: Callable[[object], bool]) -> list:
    """A number function's arguments: TEXT literals converted, any other TEXT refused."""
    args = list(key.args)
    for i, arg in enumerate(args):
        if isinstance(arg, LiteralKey) and isinstance(arg.value, str):
            args[i] = LiteralKey(value=_number_literal(arg.value, beside=key))
        elif text(arg):
            _raise_numeric_text(key, arg)
    return args


def check_numeric_arguments(key: ValueKey, *, field_type: FieldTypeFn) -> None:
    """Refuse a number function over a TEXT value (a TEXT literal aside), as a query's binding does."""
    for k in walk_value_keys(key):
        if isinstance(k, ScalarCallKey) and k.name in NUMERIC_ARG_SCALARS:
            bad = next((a for a in k.args if not isinstance(a, LiteralKey) and _text_valued(a, field_type=field_type)),
                       None)
            if bad is not None:
                _raise_numeric_text(k, bad)


def _text_concat_args(
    key: ScalarCallKey, *, number: Callable[[object], bool], boolean: Callable[[object], bool],
) -> list:
    """Concatenation arguments: a number reads as its text; a BOOLEAN has no portable text."""
    for arg in key.args:
        if boolean(arg):
            display = _operand_display(arg)
            raise ScalarOperandTypeError(
                summary=f"Text concatenation has no portable spelling for the BOOLEAN `{display}`.",
                suggestion=f"Spell it explicitly: CASE WHEN {display} THEN 'true' ELSE 'false' END.",
            )
    return [CastKey(source=cast(ValueKey, a), type_text="TEXT", data_type=DataType.STRING) if number(a) else a
            for a in key.args]


def _coerce_scalar_args(
    key: ScalarCallKey, *, text: Callable[[object], bool], number: Callable[[object], bool],
    boolean: Callable[[object], bool],
) -> ValueKey:
    args = list(key.args)
    if key.name in ("greatest", "least"):
        numbers = [a for a in args if number(a)]
        if numbers:
            args = [_as_number(cast(ValueKey, a), beside=cast(ValueKey, numbers[0])) if text(a) else a for a in args]
    elif key.name in NUMERIC_ARG_SCALARS:
        args = _numeric_scalar_args(key, text=text)
    elif key.name in ("concat", "concat_ws"):
        args = _text_concat_args(key, number=number, boolean=boolean)
    if args == list(key.args):
        return key
    return key.model_copy(update={"args": tuple(args)})


# ---------------------------------------------------------------------------
# Lists (spec: models/list-columns, queries/list-functions, aggregations/collect)
# ---------------------------------------------------------------------------

#: Comparisons a list never takes, each with the list function meaning what the comparison would.
_LIST_COMPARISONS: Mapping[str, Optional[str]] = MappingProxyType({
    "==": "contains", "!=": "contains", "<": None, "<=": None, ">": None, ">=": None,
    **dict.fromkeys(NULL_SAFE_COMPARISON_OPS),
})
#: Comparisons that, between two lists, compare their element sets.
_SET_COMPARISONS = frozenset({"==", "!=", *NULL_SAFE_COMPARISON_OPS})
#: Comparison operators as Mode B writes them.
_WRITTEN_OPS: Mapping[str, str] = MappingProxyType({"==": "=", "!=": "<>"})
#: The aggregations a list-valued source takes.
_LIST_SOURCE_AGGREGATIONS = frozenset({"count", "count_distinct"})
_KIND_FAMILIES: Mapping[TypeKind, str] = MappingProxyType({
    TypeKind.TEXT: "text", TypeKind.INT: "number", TypeKind.DECIMAL: "number", TypeKind.DOUBLE: "number",
    TypeKind.BOOLEAN: "boolean",
    TypeKind.DATE: "time", TypeKind.TIMESTAMP: "time",
})
_TYPE_FAMILIES: Mapping[DataType, str] = MappingProxyType({
    t: _KIND_FAMILIES[t.kind] for t in DataType if t.kind in _KIND_FAMILIES})


class ListTyping(BaseModel):
    """What the list rules read about a scope: field types and element types, and whether ``key``'s relationship path
    reaches a list's elements."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    field_type: Callable[[Any], Optional[DataType]]
    field_element: Callable[[Any], Optional[DataType]]
    element_access: Callable[[Any], bool]
    native_lists: bool = True
    database: str = ""
    #: The databases with native lists, named in a refusal.
    list_databases: tuple[str, ...] = ()

    def is_list(self, key: object) -> bool:
        return list_valued(key, field_type=self.field_type)

    def element(self, key: object) -> Optional[DataType]:
        return list_element_type(key, field_type=self.field_type, field_element=self.field_element)


def _list_fix(*, kind: RemedyKind, key: object, op: Optional[str] = None, neutral: str) -> Dict[str, Any]:
    """A list refusal's fix over ``key``: a typed remedy for a field, else the ``neutral`` wording."""
    if isinstance(key, (FieldKey, FieldSqlKey)):
        return {"remedies": [list_remedy(kind=kind, field=_operand_display(key), op=op)]}
    return {"suggestion": neutral}


def _check_native_lists(key: ValueKey, *, typing: ListTyping) -> None:
    construct = _list_construct(key, typing=typing)
    if construct is not None and not typing.native_lists and isinstance(key, AggregateKey) and filters_rows(key):
        raise ArrayAggUnsupportedError(database=typing.database, argument=_operand_display(key.source),
                                       native_lists=False, list_databases=typing.list_databases)
    if construct is not None and not typing.native_lists:
        raise ListTypeError(
            summary=f"{construct} needs a database with native lists; {typing.database} has none.",
            suggestion=f"Run the query on {list_databases_text(typing.list_databases)}.",
        )


def _list_construct(key: ValueKey, *, typing: ListTyping) -> Optional[str]:
    """The list construct ``key`` is (named for a refusal), else ``None``."""
    if isinstance(key, ScalarCallKey) and is_list_call(key, field_type=typing.field_type):
        return f"{key.name}() over a list"
    if isinstance(key, ArrayLiteralKey):
        return "A list literal"
    if isinstance(key, AggregateKey) and list_valued(key, field_type=typing.field_type):
        return f"{key.agg}()"
    if isinstance(key, (FieldKey, StarKey)) and typing.element_access(key):
        return f"Element access `{_operand_display(key)}`"
    if _reads_sets(key, typing=typing):
        return "Comparing lists"
    if isinstance(key, AggregateKey) and key.agg.lower() == "count_distinct" and typing.is_list(key.source):
        return "count_distinct() over a list"
    return None


def _check_list_literal(key: ArrayLiteralKey) -> None:
    text = f"[{', '.join(_operand_display(v) for v in key.values)}]"
    if any(v.value is None for v in key.values):
        raise ListTypeError(
            summary=f"The list literal {text} holds a NULL element; a list's elements are its non-NULL elements.",
            suggestion="Drop the NULL from the literal.",
        )
    types = [literal_type(v.value) for v in key.values]
    families = {_TYPE_FAMILIES.get(t) if t is not None else None for t in types}
    if len(families) > 1:
        raise ListTypeError(
            summary=f"The list literal {text} mixes element types; every element must be of one type.",
            suggestion="Write every element as text, or every element as a number.",
        )


def _reads_sets(key: object, *, typing: ListTyping) -> bool:
    """An equality comparison between two lists, which compares their element sets."""
    return (isinstance(key, ArithmeticKey) and key.op in _SET_COMPARISONS and len(key.operands) == 2
            and all(typing.is_list(o) for o in key.operands))


def _check_list_comparison(key: ArithmeticKey, *, typing: ListTyping) -> None:
    if key.op not in _LIST_COMPARISONS or len(key.operands) != 2:
        return
    offender = next((o for o in key.operands if typing.is_list(o)), None)
    if offender is None:
        return
    if _reads_sets(key, typing=typing):
        _check_comparable_sets(*key.operands, typing=typing)
        return
    shown, op = _operand_display(offender), _WRITTEN_OPS.get(key.op, key.op)
    if key.op not in _SET_COMPARISONS:
        raise ListTypeError(
            summary=f"`{shown}` is a list, which has no order: it cannot be compared with {op}.",
            **_list_fix(kind=RemedyKind.LIST_ORDERED_COMPARISON, key=offender,
                        neutral="Compare whole lists with = or <>, or compare the list's elements."),
        )
    remedy = _LIST_COMPARISONS[key.op]
    fix = _list_fix(kind=RemedyKind.LIST_MEMBERSHIP, key=offender, op=remedy,
                    neutral=f"Test membership with {remedy}(<list>, x), compare it with another list, or compare "
                    f"the list's elements.") if remedy else _list_fix(
        kind=RemedyKind.LIST_ELEMENT_COMPARISON, key=offender, neutral="Compare the list's elements.")
    raise ListTypeError(summary=f"`{shown}` is a list and cannot be compared with a scalar by {op}.", **fix)


def _check_comparable_sets(left: ValueKey, right: ValueKey, *, typing: ListTyping) -> None:
    """Two lists compare as sets when their elements are known and of one type family."""
    for side in (left, right):
        _check_known_elements(side, typing=typing, reading="compared as a set")
    left_type, right_type = typing.element(left), typing.element(right)
    if left_type is not None and right_type is not None and (
            _TYPE_FAMILIES.get(left_type) != _TYPE_FAMILIES.get(right_type)):
        a, b = left_type.value, right_type.value
        raise ListTypeError(
            summary=f"`{_operand_display(left)}` and `{_operand_display(right)}` hold {a} and {b} elements, which "
            f"cannot be compared.",
            suggestion=f"Compare lists of one element type, or cast one list's elements (CAST(x AS {left_type.kind.value}[])).",
        )


def _check_known_elements(key: ValueKey, *, typing: ListTyping, reading: str) -> None:
    element = typing.element(key)
    if element is not None and element.is_opaque:
        raise ListTypeError(
            summary=f"`{_operand_display(key)}` holds opaque (Opaque) elements, which cannot be {reading}.",
            suggestion="Declare the field's element_type.",
        )


def _check_list_in(key: InKey, *, typing: ListTyping) -> None:
    if typing.is_list(key.field):
        field = _operand_display(key.field)
        raise ListTypeError(
            summary=f"`{field}` is a list and cannot be IN a list of scalars.",
            **_list_fix(kind=RemedyKind.LIST_IN, key=key.field,
                        neutral="Use contains_any(<list>, [...]), compare whole lists with <list> IN ([...], [...]), "
                        "or filter the list's elements."),
        )


def _same_family(element: Optional[DataType], other: Optional[DataType]) -> bool:
    if element is None or other is None:
        return True
    return _TYPE_FAMILIES.get(element) == _TYPE_FAMILIES.get(other) or (
        element in NUMERIC_DATATYPES and other is DataType.STRING
    )


def _check_list_call(key: ScalarCallKey, *, typing: ListTyping) -> None:
    if key.name in LIST_ONLY_FUNCTIONS:
        for arg in key.args:
            if not typing.is_list(arg):
                raise ListTypeError(
                    summary=f"{key.name}() compares two lists; `{_operand_display(arg)}` is not a list.",
                    suggestion="Use contains(list, value) for one value, or contains(text, substring) on text.",
                )
    elif not is_list_call(key, field_type=typing.field_type):
        return
    values = key.args[0]
    element = typing.element(values)
    if isinstance(values, ArrayLiteralKey) and not values.values:
        raise ListTypeError(
            summary=f"{key.name}([]): [] has no element type here.", suggestion="Give the empty list a typed operand.",
        )
    if element is not None and element.is_opaque:
        raise ListTypeError(
            summary=f"`{_operand_display(values)}` holds opaque (Opaque) elements, which {key.name}() cannot read.",
            suggestion="Declare the field's element_type.",
        )
    if key.name == "length":
        return
    other = key.args[1]
    other_type = typing.element(other) if key.name != "contains" else value_type(other, field_type=typing.field_type)
    if not _same_family(element, other_type):
        assert element is not None and other_type is not None
        raise ListTypeError(
            summary=f"{key.name}() compares {element.value} elements with {other_type.value}.",
            suggestion=f"Pass a {element.value} value.",
        )


def _check_list_arguments(key: ScalarCallKey, *, typing: ListTyping) -> None:
    """A list reaches a scalar function only as a list function's list or a value-returning branch."""
    if key.name in LIST_FUNCTIONS and (key.name in LIST_ONLY_FUNCTIONS or is_list_call(key, field_type=typing.field_type)):
        return
    returned = value_arg_positions(key.name, len(key.args))
    branch = bool(returned) and all(typing.is_list(key.args[i]) for i in returned if not _is_null_literal(key.args[i]))
    for i, arg in enumerate(key.args):
        if typing.is_list(arg) and not (branch and i in returned):
            raise ListTypeError(
                summary=f"{key.name}() does not take the list `{_operand_display(arg)}`.",
                **_list_fix(kind=RemedyKind.LIST_ARGUMENT, key=arg,
                            neutral="Read the list's elements, or use contains / length."),
            )


def _is_null_literal(arg: object) -> bool:
    return isinstance(arg, LiteralKey) and arg.value is None


def _check_list_aggregation(key: AggregateKey, *, typing: ListTyping) -> None:
    """One gate on every aggregation's typed source: a list counts as a whole, its elements aggregate via ``.value``."""
    agg = key.agg.lower()
    source = key.source
    if typing.is_list(source):
        if agg == "count_distinct":
            _check_known_elements(source, typing=typing, reading="counted as distinct sets")
        if agg in _LIST_SOURCE_AGGREGATIONS:
            return
        raise ListTypeError(
            summary=f"`{_operand_display(source)}` is a list: an aggregation over a list is only count or "
            f"count_distinct; {key.agg}() cannot take it.",
            **_list_fix(kind=RemedyKind.LIST_AGGREGATE, key=source, op=key.agg,
                        neutral="Aggregate the list's elements instead."),
        )
    if list_valued(key, field_type=typing.field_type):
        source_type = value_type(source, field_type=typing.field_type)
        if source_type is not None and source_type.is_opaque:
            raise ListTypeError(
                summary=f"{key.agg}() cannot collect the opaque (Opaque) values of `{_operand_display(source)}`.",
                suggestion="Collect a field with a scalar type.",
            )


def check_list_operands(*, roots: Sequence[ValueKey], typing: ListTyping) -> None:
    """Every list rule over the query's keys (spec: models/list-columns › List columns are not dimensions,
    comparisons or general aggregation inputs; queries/list-functions)."""
    for root in roots:
        for key in walk_value_keys(root):
            _check_native_lists(key, typing=typing)
            if isinstance(key, ArrayLiteralKey):
                _check_list_literal(key)
            elif isinstance(key, ArithmeticKey):
                _check_list_comparison(key, typing=typing)
            elif isinstance(key, InKey):
                _check_list_in(key, typing=typing)
            elif isinstance(key, ScalarCallKey):
                _check_list_call(key, typing=typing)
                _check_list_arguments(key, typing=typing)
            elif isinstance(key, AggregateKey):
                _check_list_aggregation(key, typing=typing)


def check_list_dimension(*, name: str, key: ValueKey, typing: ListTyping, will_group_by: bool) -> None:
    """A list groups by its element set, on a database with lists and over known elements."""
    if not (will_group_by and typing.is_list(key)):
        return
    if not typing.native_lists:
        raise ListTypeError(
            summary=f"Grouping by the list dimension {name!r} needs a database with native lists; "
            f"{typing.database} has none.",
            suggestion=f"Run the query on {list_databases_text(typing.list_databases)}.",
        )
    _check_known_elements(key, typing=typing, reading="grouped on")


def check_list_order_key(*, key: ValueKey, typing: ListTyping) -> None:
    """A list has no sort order."""
    if typing.is_list(key):
        raise ListTypeError(
            summary=f"Order key {_operand_display(key)} is a list, which has no sort order.",
            **_list_fix(kind=RemedyKind.LIST_ORDER_KEY, key=key,
                        neutral="Order by a scalar field, or by length(...) of the list."),
        )


def canonical_list_reads(key: ValueKey, *, typing: ListTyping) -> ValueKey:
    """``key`` with every equality-reading position of a list reading its element set (semantics Axiom 3.2): both
    sides of a comparison between lists, a ``count_distinct`` source and a partition key."""
    rebuilt = cast(ValueKey, key.map_children(lambda c: canonical_list_reads(c, typing=typing)))
    if _reads_sets(rebuilt, typing=typing):
        assert isinstance(rebuilt, ArithmeticKey)
        left, right = _numbers_as_doubles(*rebuilt.operands, typing=typing)
        return rebuilt.model_copy(update={"operands": (list_set_key(left), list_set_key(right))})
    if not isinstance(rebuilt, (AggregateKey, TransformKey)):
        return rebuilt
    update: Dict[str, Any] = {}
    if isinstance(rebuilt, AggregateKey) and rebuilt.agg.lower() == "count_distinct" and typing.is_list(rebuilt.source):
        update["source"] = list_set_key(cast(ValueKey, rebuilt.source))
    keys = rebuilt.partition_keys
    if keys is not None and any(typing.is_list(k) for k in keys):
        update["partition_keys"] = Grain.of(list_set_key(k) if typing.is_list(k) else k for k in keys)
    return rebuilt.model_copy(update=update) if update else rebuilt


def canonical_list_dimension(key: ValueKey, *, typing: ListTyping, will_group_by: bool) -> ValueKey:
    """A grouped list dimension groups by its element set."""
    return list_set_key(key) if will_group_by and typing.is_list(key) else key


def _numbers_as_doubles(left: ValueKey, right: ValueKey, *, typing: ListTyping) -> Tuple[ValueKey, ValueKey]:
    """An INT or DECIMAL list compared with a DOUBLE list is read as a DOUBLE list."""
    types = typing.element(left), typing.element(right)
    kinds = {kind_of(t) for t in types}
    if len(kinds) != 2 or TypeKind.DOUBLE not in kinds or not kinds <= {TypeKind.INT, TypeKind.DECIMAL, TypeKind.DOUBLE}:
        return left, right
    widened = [
        CastKey(source=k, type_text="DOUBLE[]", data_type=DataType.ARRAY, element_type=DataType.FLOAT)
        if kind_of(t) is not TypeKind.DOUBLE else k
        for k, t in zip((left, right), types)
    ]
    return widened[0], widened[1]


def whole_list_reads(*, dimensions: Sequence[ValueKey], roots: Sequence[ValueKey]) -> List[WholeListRead]:
    """One read per grouped list dimension and per list counted by ``count_distinct``, each (operation, list) once."""
    reads = [WholeListRead(operation="group", list=key_display(d)) for d in dimensions if isinstance(d, ListSetKey)]
    reads += [
        WholeListRead(operation="count_distinct", list=key_display(k.source))
        for root in roots for k in walk_value_keys(root)
        if isinstance(k, AggregateKey) and k.agg.lower() == "count_distinct" and isinstance(k.source, ListSetKey)
    ]
    return list(dict.fromkeys(reads))


def coerce_list_arguments(key: ValueKey, *, typing: ListTyping) -> ValueKey:
    """TEXT meeting a list of numbers reads as a number: literals convert, a field is read with TRY_CAST; a second
    list of another element type is compared one element at a time."""
    rebuilt = cast(ValueKey, key.map_children(lambda c: coerce_list_arguments(c, typing=typing)))
    if not (isinstance(rebuilt, ScalarCallKey) and rebuilt.name in ("contains", "contains_any", "contains_all")
            and is_list_call(rebuilt, field_type=typing.field_type)):
        return rebuilt
    element = typing.element(rebuilt.args[0])
    if element not in NUMERIC_DATATYPES:
        return rebuilt
    values, other = rebuilt.args
    beside = cast(ValueKey, values)
    coerced = other
    if isinstance(other, ArrayLiteralKey):
        coerced = other.model_copy(update={"values": tuple(
            LiteralKey(value=_number_literal(v.value, beside=beside)) if isinstance(v.value, str) else v
            for v in other.values
        )})
    elif rebuilt.name == "contains" and _text_valued(other, field_type=typing.field_type):
        coerced = _as_number(cast(ValueKey, other), beside=beside)
    if rebuilt.name != "contains" and _other_elements(coerced, typing=typing) - {element}:
        coerced = elements_as_numbers(cast(ValueKey, coerced), text=typing.element(coerced) is DataType.STRING)
    return rebuilt if coerced is other else rebuilt.model_copy(update={"args": (values, coerced)})


def _other_elements(key: object, *, typing: ListTyping) -> set[DataType]:
    """The known element types of a list function's second list."""
    if isinstance(key, ArrayLiteralKey):
        return {t for v in key.values if (t := literal_type(v.value)) is not None}
    element = typing.element(key)
    return set() if element is None else {element}


def _time_search_children(key: ValueKey) -> List[ValueKey]:
    if isinstance(key, AggregateKey):
        # A transform constituent lives in the source (or a composite parameter);
        # descend so its no-time-dimension error reaches an aggregated transform.
        return [
            key.source,
            *[a for a in key.args if isinstance(
                a, (AggregateKey, TransformKey, WindowKey, ArithmeticKey, ScalarCallKey, CastKey))],
            *[v for _, v in key.kwargs if isinstance(
                v, (AggregateKey, TransformKey, WindowKey, ArithmeticKey, ScalarCallKey, CastKey))],
        ]
    if isinstance(key, TransformKey):
        return list(key.operands)
    if isinstance(key, WindowKey):
        return list(key.children())
    if isinstance(key, ArithmeticKey):
        return list(key.operands)
    if isinstance(key, ScalarCallKey):
        return [
            a for a in key.args
            if isinstance(
                a, (AggregateKey, TransformKey, WindowKey, ArithmeticKey, ScalarCallKey, TimePointCmpKey, InKey, CastKey),
            )
        ]
    if isinstance(key, (CastKey, ListSetKey)):
        return [key.source]
    if isinstance(key, TimePointCmpKey):
        return [key.operand]
    if isinstance(key, InKey):
        return [key.field]
    return []


def _find_unresolved_time_needing_op(key: ValueKey) -> Optional[Tuple[str, str]]:
    """``(kind, name)`` of a time-ordered term left without its axis: a transform, or a ``first`` / ``last`` over an
    aggregate with no ranking key."""
    if (
        isinstance(key, TransformKey)
        and key.op in TIME_TRANSFORMS
        and key.time_key is None
    ):
        return "transform", key.op
    if is_ranked_over_cells(key) and not key.args and window_kwarg_of(key) is None:
        return "aggregation", key.agg
    for child in _time_search_children(key):
        found = _find_unresolved_time_needing_op(child)
        if found:
            return found
    return None


def check_whole_periods_axis(*, has_time_dimension: bool, remedy: Optional[str]) -> None:
    """``whole_periods_only`` snaps time dimensions; an integer extraction is none."""
    if not has_time_dimension and remedy is not None:
        raise TimeAxisError(
            summary="whole_periods_only completes time-dimension periods, but the query groups by an integer "
            "extraction and has no time dimension.",
            suggestion=f"Group by the time bucket {remedy}.",
        )


def check_time_transforms_resolved(*, roots, remedy: Optional[str] = None) -> None:
    """A time-needing transform still at ``time_key=None`` after attachment means no resolvable TD."""
    for vk in roots:
        term = _find_unresolved_time_needing_op(vk)
        if term is not None:
            kind, name = term
            raise TimeAxisError(
                summary=f"The {kind} requires an unambiguous time dimension.",
                location=f"{kind} {name!r}",
                remedies=with_bucket_remedy(_AXIS_REMEDY, remedy),
            )


def check_window_duration(*, window_val) -> None:
    """The ``window=`` duration is well-formed; every aggregation accepts it."""
    parse_window_duration(window_val)


def _first_row_leaf(key: ValueKey, *, exempt: frozenset, determined: Callable[[ValueKey], bool]) -> Optional[ValueKey]:
    """First row-level leaf of ``key`` (a transform: of its input) neither in ``exempt`` nor ``determined``, or None.
    Aggregates and nested transforms are opaque."""
    if isinstance(key, TransformKey):
        return next((leaf for o in key.operands if (leaf := _first_opaque_row_leaf(
            o, exempt=exempt, determined=determined)) is not None), None)
    return _first_opaque_row_leaf(key, exempt=exempt, determined=determined)


def _first_opaque_row_leaf(
    key: ValueKey, *, exempt: frozenset, determined: Callable[[ValueKey], bool],
) -> Optional[ValueKey]:
    if key in exempt or isinstance(key, (AggregateKey, TransformKey)):
        return None
    if is_row_leaf(key):
        return None if determined(key) else key
    for c in key.children():
        found = _first_opaque_row_leaf(c, exempt=exempt, determined=determined)
        if found is not None:
            return found
    return None


_RELATIONSHIP_REMEDY = "Declare relationship cardinality or a covering unique key on the target."

#: Per-op input rules beyond the total row-leaf rule: ops rejecting a boolean input.
_TRANSFORM_INPUT_RULES = {"reject_boolean": frozenset({"change", "change_pct"})}


def check_transform_inputs(*, roots, projected_grain_keys: frozenset, witness: GrainWitness) -> None:
    """Judge every transform node's own input (pre-lowering): no boolean-shaped
    input for ``change`` / ``change_pct``, and no row-level leaf refining the
    consumer grain — one the projected grain does not determine (Axiom 5)."""
    grain = Grain.of(projected_grain_keys)

    def determined(leaf: ValueKey) -> bool:
        return witness(key=leaf, grain=grain) is None

    for root in roots:
        for k in walk_value_keys(root):
            if not isinstance(k, TransformKey):
                continue
            if k.op in _TRANSFORM_INPUT_RULES["reject_boolean"] and is_boolean_shaped(k.input):
                raise TransformInputError(
                    summary="The transform cannot consume a boolean-shaped predicate: its "
                    "desugared arithmetic subtracts the shifted series, and "
                    "subtraction over truth values is undefined.",
                    part=QueryPart(kind=PartKind.TRANSFORM, name=k.op),
                    suggestion="Shift the predicate itself with time_shift, or compare "
                    "the shifted values instead.",
                )
            leaf = _first_row_leaf(k, exempt=projected_grain_keys, determined=determined)
            if leaf is None:
                continue
            disp = dotted_key_display(leaf)
            raise TransformInputError(
                summary=f"The transform cannot consume the row-level "
                f"(non-aggregate) leaf '{disp}', which refines the query "
                f"grain: it would inflate the base grain to one row per "
                f"(bucket, {disp}-value).",
                part=QueryPart(kind=PartKind.TRANSFORM, name=k.op),
                remedies=[Remedy(kind=RemedyKind.TRANSFORM_LEAF,
                                 references=[RemedyReference(native=k.op), RemedyReference(native=disp)])],
            )


def check_partition_rows_keyed(
    *, label: QueryPart, pk: ValueKey, dataset: Optional[str], what: str = "The partition_by key",
) -> None:
    """A dataset named as a partition key or a dimension stands for its row identity: a keyless one's is refused."""
    if isinstance(pk, StarKey):
        raise PartitionKeyWithoutPrimaryKeyError(
            summary=f"{what} names the rows of {dataset!r}, which declares no primary key.",
            part=label,
            suggestion=f"Declare `primary_key` on the fields that identify a row of {dataset!r}, or name those "
            f"fields.",
        )


def check_partition_key_resolves(
    *, label: QueryPart, pk: ValueKey, is_query_dim: bool, ambiguous: bool,
    maps_to_bucket: bool, lenient: bool, available_dims: Sequence[RemedyReference], inner_level: bool = False,
) -> None:
    """Every rank-family partition_by field resolves to a query dim/td; a lenient key declares a finer producer grain,
    and a re-aggregation operand's (``inner_level``) any time bucket too."""
    if is_query_dim or (inner_level and not ambiguous and isinstance(pk, TimeTruncKey)):
        return
    if ambiguous:
        raise PartitionKeyError(
            summary=f"The partition_by field '{dotted_key_display(pk)}' is "
            f"ambiguous — it is a time dimension at multiple granularities.",
            part=label,
            suggestion="Partition by a single query dimension instead.",
        )
    if isinstance(pk, TimeTruncKey):
        raise PartitionKeyError(
            summary=f"The partition_by bucket '{key_display(pk)}' is not one of the query's time dimensions.",
            part=label,
            remedies=[Remedy(kind=RemedyKind.PARTITION_BUCKET, references=[RemedyReference(native=key_display(pk)), *available_dims])],
        )
    if maps_to_bucket or lenient:
        return
    is_field = isinstance(pk, (FieldKey, FieldSqlKey))
    raise PartitionKeyError(
        summary=f"The partition_by {'field' if is_field else 'key'} '{dotted_key_display(pk)}' is not a "
        f"query dimension.",
        part=label,
        remedies=[Remedy(kind=RemedyKind.PARTITION_FIELD if is_field else RemedyKind.PARTITION_KEY,
                         references=[RemedyReference(native=dotted_key_display(pk)), *available_dims])],
    )


def check_transform_partition_keys_in_operand_grain(
    *, roots, query_grain: Grain, active_bucket: Optional[ValueKey], witness: GrainWitness,
) -> None:
    """A rank-family transform's own partition keys are determined by its operand grain (Axiom 11.2)."""
    for root in roots:
        for k in walk_value_keys(root):
            if not (isinstance(k, TransformKey) and k.op in RANK_FAMILY_TRANSFORMS):
                continue
            operand = operands_grain(k.operands, query_grain=query_grain, active_bucket=active_bucket)
            for pk in k.partition_keys:
                if witness(key=pk, grain=operand) is None:
                    continue
                members = ", ".join(sorted(dotted_key_display(m) for m in operand))
                raise PartitionKeyError(
                    summary=f"The partition_by field "
                    f"'{dotted_key_display(pk)}' is not determined by the transform's "
                    f"operand grain ({members}); a rank-family transform partitions "
                    f"its operand's cells.",
                    part=QueryPart(kind=PartKind.TRANSFORM, name=k.op),
                    suggestion=f"Add it to the inner aggregate's partition_by=, or "
                    f"partition by one of: {members or '(none)'}.",
                )


def check_window_keys_in_operand_grain(
    *, roots, query_grain: Grain, active_bucket: Optional[ValueKey], root: Optional[str], witness: GrainWitness,
) -> None:
    """Each row-level operand of a measure-level window is determined by its operand grain (semantics Axiom 11.7)."""
    for top in roots:
        for k in walk_value_keys(top):
            if isinstance(k, WindowKey) and not k.row_level:
                _check_window_operands(k, grain=window_operand_grain(
                    k, query_grain=query_grain, active_bucket=active_bucket), root=root, witness=witness)


def _check_window_operands(k: WindowKey, *, grain: Grain, root: Optional[str], witness: GrainWitness) -> None:
    for c in k.children():
        if c.phase is not Phase.ROW or isinstance(c, (LiteralKey, StarKey)) or witness(key=c, grain=grain) is None:
            continue
        shown = _window_operand_display(c, root=root)
        raise WindowFunctionError(
            summary=f"The window `{key_display(k)}` reads `{shown}` per cell, but it is neither "
            f"aggregate-valued nor determined by the window's operand grain.",
            suggestion=f"Add `{shown}` as a dimension, or aggregate it.",
        )


def _window_operand_display(c: ValueKey, *, root: Optional[str]) -> str:
    """``c`` spelled from its anchor, else qualified by the query root."""
    if isinstance(c, (FieldKey, FieldSqlKey)) and c.anchor is not None:
        return ".".join((*map(display_token, c.anchor), field_leaf(c)))
    if root is not None and isinstance(c, (FieldKey, FieldSqlKey)) and not c.path and shown_field(c) == field_leaf(c):
        return f"{root}.{dotted_key_display(c)}"
    return dotted_key_display(c)


def check_partition_key_analysable(*, label: QueryPart, pk: ValueKey, analysable: bool) -> None:
    """A partition key whose definition cannot be analysed fails closed in every mode."""
    if analysable:
        return
    raise PartitionKeyError(
        summary=f"The partition_by field '{dotted_key_display(pk)}' has a definition whose relationship "
        f"paths cannot be analysed, so its attributability from the aggregate's home is unknown.",
        part=label,
        suggestion="Partition by a field whose definition references other fields by name.",
    )


def check_inputs_trusted(*, alias: str, hop: Optional[Tuple[str, str]]) -> None:
    """Under ``to_many_handling: "error"``, an aggregate input read across an untrusted to-one hop is refused."""
    if hop is None:
        return
    source, target = hop
    raise UnsafeRelationshipInputError(
        summary=f"The aggregate reads an input across the untrusted relationship {source} → {target}: with "
        f"repeated {target} rows it would read one of several matching values.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion=f"Mark the relationship {source} → {target} trusted, or record its key as an enforced key of "
        f"{target}; or omit to_many_handling to read one matching value per {source} row.",
    )


def check_local_producer_inputs_safe(
    *, alias: Optional[str], host: str,
    ranked_crossings: Sequence[Tuple[str, str]],
    gated_crossings: Sequence[str],
    source_crossings: Sequence[str] = (),
) -> None:
    """Per-role crossing-input safety for a HOST-rooted producer answer; crossings are the compiler-resolved unproven hops."""
    if ranked_crossings:
        leaf, hop = ranked_crossings[0]
        raise UnsafeRelationshipInputError(
            summary=f"The aggregate ranks/reads by {leaf}, which crosses an "
            f"unproven relationship hop to {hop} from {host}.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion=_RELATIONSHIP_REMEDY,
        )
    if gated_crossings:
        raise UnsafeRelationshipInputError(
            summary=f"The aggregate reads an input across an unproven relationship "
            f"hop to {gated_crossings[0]} from {host}.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion=_RELATIONSHIP_REMEDY,
        )
    if source_crossings:
        raise UnsafeRelationshipInputError(
            summary=f"The aggregate reads its source across an unproven or fanning relationship "
            f"hop to {source_crossings[0]} from {host}: a field of {host} cannot be "
            f"aggregated across a to-many target.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion=f"Aggregate the target field directly "
            f"(<aggregation>({source_crossings[0]}.<field>)), or declare a to-one "
            f"cardinality or a covering unique key if the hop is to-one.",
        )


def check_cross_dataset_source_resolves(*, target_path, host_name: str) -> NoReturn:
    """An unresolvable cross-dataset source path; bind resolves the path first, so the compiler calls this only on that invariant's breach."""
    raise UnsafeRelationshipInputError(  # pragma: no cover — bind resolved the path already
        summary=f"Cross-dataset aggregate source path {target_path!r} does not resolve "
        f"to a dataset from {host_name}.",
    )


def check_partition_keys_attributable(
    *, alias: Optional[str], root_name: str, explicit: bool,
    unattributable: Sequence[Tuple[str, str]],
) -> None:
    """Outside association an unattributable EXPLICIT partition key is an error; an implicit grain broadcasts instead. ``unattributable`` = compiler-resolved (name, reason) pairs."""
    if not explicit or not unattributable:
        return
    name, reason = unattributable[0]
    raise PartitionKeyError(
        summary=f"The aggregate declares partition_by={name}, which {reason}; outside association every "
        f"explicit partition key must be attributable from {root_name}.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion=f"Omit to_many_handling (or set 'associate') to compute at that grain over the distinct "
        f"{root_name} rows, or declare relationship cardinality or a covering unique key on the target.",
    )


def check_dims_attributable(
    *, alias: Optional[str], policy: ModePolicy, unattributable: Sequence[Tuple[str, str]],
) -> None:
    """Under to_many_handling='error' an unattributable dimension is refused; ``unattributable`` = (name, reason)."""
    if not policy.refuses or not unattributable:
        return
    names = ", ".join(name for name, _ in unattributable)
    raise AssociationError(
        summary=f"The aggregate has unattributable dimension(s) {names} ({unattributable[0][1]}), and "
        "to_many_handling='error' forbids associating them.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion="Omit to_many_handling (or set 'associate') to associate them, declare relationship "
        "cardinality or a covering unique key on the target, or remove the dimension.",
    )


def check_windowed_time_axis_attributable(
    *, alias: Optional[str], root_name: str, active_td_name: Optional[str],
    attributable: bool,
) -> None:
    """A windowed aggregate needs the query's active time dimension, attributable from its root."""
    if active_td_name is None:
        raise TimeAxisError(
            summary="The windowed aggregate has no active time dimension.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            remedies=[Remedy(kind=RemedyKind.ONE_TIME_AXIS)],
        )
    if not attributable:
        raise TimeAxisError(
            summary=f"The windowed aggregate needs the query's active time "
            f"dimension ('{active_td_name}') attributable from {root_name}, but "
            f"it crosses a fanning relationship.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion="Omit to_many_handling (or set 'associate') to count each home row once per bucket, "
            "or declare relationship cardinality or a covering unique key on the target.",
        )


def check_cross_dataset_inputs_safe(
    *, alias: Optional[str], root_name: str,
    unsafe_input_hops: Sequence[str],
    unattributable_arg_leaves: Sequence[Tuple[str, str]],
) -> None:
    """Every input of a cross-dataset aggregate must be attributable from its root; hops / (leaf, reason) pairs are the compiler-resolved violations, an explicit argument's reported first."""
    if unattributable_arg_leaves:
        leaf, reason = unattributable_arg_leaves[0]
        raise UnsafeRelationshipInputError(
            summary=f"The cross-dataset aggregate ranks/reads by {leaf}, which is not "
            f"attributable from {root_name} ({reason}).",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion=_RELATIONSHIP_REMEDY,
        )
    if unsafe_input_hops:
        raise UnsafeRelationshipInputError(
            summary=f"The cross-dataset aggregate reads an input across an unproven "
            f"relationship hop to {unsafe_input_hops[0]} from {root_name}.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion=_RELATIONSHIP_REMEDY,
        )


def check_input_dependencies_analyzable(
    *, alias: Optional[str], field: Optional[str],
) -> None:
    """An aggregate input whose dependency no dialect can analyse for relationship
    dependencies is unsafe, never 'crosses nothing'. Callers invoke
    this ONLY once the input closure has come back unanalysable, so it always
    raises; ``field`` names the offending derived field when one can be
    identified (the common case), else ``None`` (e.g. an unresolvable
    expression-default qualifier), which still fails closed."""
    if field is None:
        raise UnanalyzableDependencyError(
            summary="The aggregate has an input dependency whose definition no "
            "supported dialect can analyse for relationship dependencies; an "
            "unanalyzable dependency is unsafe.",
            part=QueryPart(kind=PartKind.METRICS, name=alias),
            suggestion="Fix the input's SQL, or remove it from the aggregate.",
        )
    raise UnanalyzableDependencyError(
        summary=f"The aggregate names derived field {field!r}, whose definition "
        f"no supported dialect can analyse for relationship dependencies; an unanalyzable "
        f"dependency is unsafe.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion="Fix the field's SQL, or remove it from the aggregate.",
    )


def check_entry_dependencies_analyzable(*, kind: str, name: str, field: str) -> NoReturn:
    """A dimension or time dimension reading a field no dialect can analyse for relationship hops is unsafe."""
    raise UnanalyzableDependencyError(
        summary=f"The {kind} reads derived field {field!r}, whose definition no supported dialect can analyse "
        "for relationship dependencies; an unanalyzable dependency is unsafe.",
        location=f"{kind} {name!r}",
        suggestion=f"Fix the field's SQL, or remove it from the {kind}.",
    )


def check_filter_dependencies_analyzable(
    *, filter_text: str, field: Optional[str],
) -> NoReturn:
    """A filter conjunct whose dependency closure no dialect can analyse for relationship
    dependencies is unsafe, never 'crosses nothing'. ``field`` names the
    offending derived field (the common case for a filter, which references
    fields by name), else ``None``."""
    if field is None:
        raise UnanalyzableDependencyError(
            summary="The filter has a dependency whose definition no "
            "supported dialect can analyse for relationship dependencies; an "
            "unanalyzable dependency is unsafe.",
            part=QueryPart(kind=PartKind.FILTERS, name=filter_text),
            suggestion="Fix the referenced field's SQL, or remove the filter.",
        )
    raise UnanalyzableDependencyError(
        summary=f"The filter names derived field {field!r}, whose "
        f"definition no supported dialect can analyse for relationship dependencies; an "
        f"unanalyzable dependency is unsafe.",
        part=QueryPart(kind=PartKind.FILTERS, name=filter_text),
        suggestion="Fix the field's SQL, or remove the filter.",
    )


def check_parameter_determined(
    *, alias: str, param_name: str, grain_display: str, determined: bool,
) -> None:
    """One rule for every aggregation parameter: it must be determined by the
    grain of the dataset the aggregation runs over — a grain member, a cell of
    that dataset (an aggregate grained within it), or a field the grain pins
    over to-one hops. The residue names the parameter, the grain, and the
    remedy."""
    if determined:
        return
    raise ParameterGrainError(
        summary=f"Parameter {param_name!r} is not determined by the operand grain "
        f"({grain_display}); the aggregation reads one value per cell of that grain.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion="Aggregate the parameter to that grain, or add its determining "
        "keys to the operand's partition_by=.",
    )




def grain_display(grain: Grain) -> str:
    """A grain's members, sorted, for an error message."""
    return ", ".join(sorted(dotted_key_display(m) for m in grain)) or "the grand total"


def check_ranking_key_determined(*, term: ValueKey, key: ValueKey, home: str, determined: bool) -> None:
    """A ``first`` / ``last`` ranks by a field of its home dataset, rows or an aggregate's cells (Axiom 2.4)."""
    if determined:
        return
    raise UnsafeRelationshipInputError(
        summary=f"The ranking key {dotted_key_display(key)} is not determined by {home}; each ranked row needs "
        f"one key value.",
        location=f"aggregation {dotted_key_display(term)!r}",
        suggestion="Rank by a field of the ranked dataset, or by an aggregate grained within it.",
    )


def check_reaggregation_filter_determined(*, alias: str, field: Optional[str], grain_display: str) -> None:
    """A second-order aggregation's FILTER condition must be determined by its operand grain (Axiom 14)."""
    if field is None:
        return
    raise AggregationFilterError(
        summary=f"FILTER (WHERE …) reads {field}, which the operand grain ({grain_display}) does not determine; "
        "the outer aggregation filters the operand's cells.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion="Add its determining keys to the operand's partition_by=, or filter the query's rows instead.",
    )


def check_reaggregation_dims_attributable(
    *, alias: str, policy: ModePolicy, unattributable_names: Sequence[str],
    non_cell_keys: Sequence[NonCellKey] = (),
) -> None:
    """Unattributable outer dims are a hard error under to_many_handling='error'; other modes resolve compiler-side.
    ``non_cell_keys``: the unique keys the operand grain covers that are not cell keys."""
    if not policy.refuses or not unattributable_names:
        return
    names = ", ".join(unattributable_names)
    raise ReaggregationError(
        summary=f"The re-aggregation cannot attribute dimension(s) {names} "
        f"to the operand dataset under to_many_handling='error'.",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion="Add them to the inner partition_by= so the operand is grained "
        "by them, or omit to_many_handling to associate them.",
        non_cell_keys=non_cell_keys,
    )


def check_reaggregation_outer_keys_determined(
    *, alias: str, policy: ModePolicy, undetermined_keys: Sequence[str], grain_display: str,
    non_cell_keys: Sequence[NonCellKey] = (),
) -> None:
    """Explicit outer partition_by keys the operand grain does not determine associate only in an associating mode.
    ``non_cell_keys``: the unique keys the operand grain covers that are not cell keys."""
    if policy.associates or not undetermined_keys:
        return
    raise PartitionKeyError(
        summary=f"The re-aggregation's explicit outer partition_by key(s) "
        f"{', '.join(undetermined_keys)} are not determined by its operand grain "
        f"({grain_display}).",
        part=QueryPart(kind=PartKind.METRICS, name=alias),
        suggestion="Add them to the inner partition_by= so the operand is grained "
        "by them, or omit to_many_handling (or set 'associate').",
        non_cell_keys=non_cell_keys,
    )


_RAW_ROW_FIX_HINT = Remedy(kind=RemedyKind.RAW_ROWS_NO_REFERENCE)


def check_raw_rows_filter_metric_ref(*, offending: Optional[str]) -> None:
    """Raw-rows mode (distinct_dimension_values=False) rejects metric references in filters; ``offending`` = the raw filter string when one does."""
    if offending is not None:
        raise DistinctDimensionValuesError(
            summary="distinct_dimension_values=False rejects metric references, "
            "but the filter contains one.",
            part=QueryPart(kind=PartKind.FILTERS, name=offending),
            remedies=[_RAW_ROW_FIX_HINT],
        )


def check_raw_rows_dataset_dimension(*, entry: Optional[str], dataset: Optional[str]) -> None:
    """Raw rows group nothing: a dataset dimension ``entry`` (over ``dataset``) is refused under them."""
    if entry is not None:
        raise DistinctDimensionValuesError(
            summary=f"distinct_dimension_values=False lists rows ungrouped, but the dimension {entry!r} groups by "
            f"the rows of {dataset!r}.",
            part=QueryPart(kind=PartKind.DIMENSIONS, name=entry),
            remedies=[Remedy(kind=RemedyKind.RAW_ROWS_DATASET)],
        )


def check_result_has_a_column(*, has_column: bool) -> None:
    """An outermost result holds a column: dataset dimensions alone, with no metric, show none."""
    if not has_column:
        raise NoResultColumnError(
            summary="The result would hold no column: every dimension is a dataset dimension and there is no "
            "metric.",
            suggestion="Add a dimension or a metric.",
        )


def check_raw_rows_order_metric_ref(
    *, contains: Optional[str] = None, saved_name: Optional[str] = None,
    source_name: Optional[str] = None, saved_dotted: Optional[str] = None,
) -> None:
    """Raw-rows mode rejects metric references in ORDER BY; at most one offense per call, resolution stays compiler-side."""
    if contains is not None:
        raise DistinctDimensionValuesError(
            summary="distinct_dimension_values=False rejects metric references, "
            "but the order item contains one.",
            part=QueryPart(kind=PartKind.ORDER, name=contains),
            remedies=[_RAW_ROW_FIX_HINT],
        )
    if saved_name is not None:
        raise DistinctDimensionValuesError(
            summary=f"distinct_dimension_values=False rejects metric references, "
            f"but the order item resolves to a saved metric on "
            f"{source_name or 'the source dataset'!r}.",
            part=QueryPart(kind=PartKind.ORDER, name=saved_name),
            remedies=[_RAW_ROW_FIX_HINT],
        )
    if saved_dotted is not None:
        raise DistinctDimensionValuesError(
            summary="distinct_dimension_values=False rejects metric references, "
            "but the order item resolves to a saved metric.",
            part=QueryPart(kind=PartKind.ORDER, name=saved_dotted),
            remedies=[_RAW_ROW_FIX_HINT],
        )


def check_raw_rows_no_aggregate_slots(*, offender: str) -> NoReturn:
    """An aggregate-phase slot under raw-rows mode came from a filter or order item (metrics were rejected upstream)."""
    raise DistinctDimensionValuesError(
        summary=f"distinct_dimension_values=False rejects metric references, but "
        f"this query references the aggregation {offender!r} in its "
        f"filters or order.",
        remedies=[_RAW_ROW_FIX_HINT],
    )


def check_order_target_has_slot(*, type_name: str) -> NoReturn:
    """An order target with no materialisable slot would be silently dropped."""
    raise PositionTypingError(
        summary=f"ORDER BY expression is not supported: {type_name} has no "
        f"materialisable slot.",
        suggestion="Order by an aggregate, a transform, a composite "
        "arithmetic / scalar expression, a dimension, or declare the "
        "expression as a metric and order by its name.",
    )


def build_environment(
    *,
    prebound: PreboundQuery,
    home: Optional[DatasetT],
    dim_keys: frozenset,
    row_agg_set: frozenset,
    filter_typings: List[ConjunctTyping],
    homes: AggregateHomes,
    witness: GrainWitness,
) -> ElaboratedQuery:
    """Assemble the typing environment for one typed, split prebound query."""
    query_grain = Grain.of(dim_keys)
    n_leading = prebound.n_dims + prebound.n_time_dimensions
    dim_roots = [
        dm.bound.value_key for dm in prebound.declared_metrics[:n_leading]
    ]
    metric_roots = [
        dm.bound.value_key for dm in prebound.declared_metrics[n_leading:]
    ]
    filter_roots = [bf.value_key for bf in prebound.bound_filters]
    order_roots = [spec.bound.value_key for spec in prebound.order_specs]

    terms = _terms_for(
        [*dim_roots, *metric_roots, *filter_roots, *order_roots],
        home=home, query_grain=query_grain, homes=homes,
    )

    def _typed_verdict(root: ValueKey) -> PositionVerdict:
        return _VERDICT_OF[type_position_conjunct(
            root,
            dim_keys=dim_keys,
            witness=witness,
            row_agg_set=row_agg_set,
            has_metric_position=prebound.distinct_dimension_values is not False,
            position="order",
        ).typing]

    def _entries(
        roots: List[ValueKey], verdicts: List[PositionVerdict],
    ) -> tuple:
        return tuple(
            _entry(
                root, verdict=v, home=home,
                query_grain=query_grain, terms=terms,
            )
            for root, v in zip(roots, verdicts)
        )

    return ElaboratedQuery(
        dimensions=_entries(dim_roots, [_FIELD] * len(dim_roots)),
        metrics=_entries(metric_roots, [_METRIC] * len(metric_roots)),
        filters=_entries(
            filter_roots, [_VERDICT_OF[ct.typing] for ct in filter_typings],
        ),
        order=_entries(order_roots, [_typed_verdict(r) for r in order_roots]),
        terms=terms,
    )


# --------------------------------------------------------------------------- #
# Relative partitions and fills (semantics Axioms 5, 15)
# --------------------------------------------------------------------------- #
def misplaced_fill_key_error(fill: FillMemberKey) -> PartitionKeyError:
    return PartitionKeyError(
        summary=f"{key_display(fill)} stands only as a query dimension or "
        "as a partition_by= member of an aggregation inside another aggregation, finer than its consumer.",
        remedies=[Remedy(kind=RemedyKind.EVERY_VALUE)],
    )


def filled_dimension_error(written: str, *, problem: str) -> PartitionKeyError:
    return PartitionKeyError(
        summary=f"The filled dimension {written}: {problem}.",
        suggestion="Fill a row-level expression over a dataset's fields, e.g. fill(orders.status), or "
        "fill(orders.status, statuses.code) from another field's values.",
    )


def filled_raw_rows_error(written: str) -> DistinctDimensionValuesError:
    return DistinctDimensionValuesError(
        summary=f"distinct_dimension_values=False lists rows ungrouped, but the filled dimension {written} lists a "
        "grid of grouped cells.",
        suggestion="Remove the flag (the default groups), or write the dimension without fill().",
    )


def check_comparable_fill(fill: FillMemberKey, *, field_type: FieldTypeFn) -> None:
    """A fill set's values meet its member's cells by typed equality: both of one kind (a DATE meets a TIMESTAMP)."""
    member = value_type(fill.member, field_type=field_type)
    values = value_type(fill.values, field_type=field_type)
    if member is None or values is None or _kind(member) == _kind(values):
        return
    raise PartitionKeyError(
        summary=f"{key_display(fill)}: its values are {values.value}, "
        f"the member it fills is {member.value}; a fill set's values must compare with its member's.",
        suggestion="Fill from a field of the member's type.",
    )


def _kind(t: Any) -> str:
    if t.is_temporal:
        return "temporal"
    return "number" if t.is_numeric else str(t.value)


def relative_dimension_error(*, op: str, location: str) -> ComputedDimensionError:
    return ComputedDimensionError(
        summary=f"The relative partition_by={op}(…) inside the computed dimension has no context "
        "grain: the query's own dimensions would include the dimension being defined. An aggregate in a "
        "dimension must declare partition_by= explicitly.",
        location=location,
    )
