"""ExpressionBinder + FilterBinder: bind a ``ParsedExpr`` against a scope
(``DatasetScope``) into a typed ``BoundExpr`` / ``BoundFilter``."""

from __future__ import annotations

import contextlib
import os
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, time
from decimal import Decimal
from functools import partial
from typing import Any, Callable, Dict, Final, Iterable, Iterator, List, Mapping, Optional, Tuple, TypeGuard, TypeVar, cast

from pydantic import BaseModel, ConfigDict, InstanceOf

from slayer.core.errors import (
    AmbiguousReferenceError,
    AsOfOutsideConditionError,
    ArrayAggOrderError,
    NameCollisionError,
    AggArgumentError,
    AmbiguousRelationshipPathError,
    SlayerError,
    UnevaluableEntityError,
    ScalarArgumentError,
    ScalarOperandTypeError,
    AggregationArgumentError,
    AggregationFilterError,
    AggregationNotAllowedError,
    CastTypeError,
    ListTypeError,
    RemedyKind,
    list_remedy,
    CallArgumentError,
    CircularRelationshipPathError,
    GranularityCallError,
    MetricCycleError,
    MetricRecursionLimitError,
    ReservedFunctionNameError,
    TimeLiteralError,
    TransformArgumentError,
    UnknownFunctionError,
    UnknownGranularityError,
    UnknownReferenceError,
    UnresolvableDimensionRelationshipError,
    UnresolvedPlaceholderError,
    WindowFunctionError,
)
from slayer.core.enums import (
    ALL_TRANSFORMS,
    BUILTIN_AGGREGATIONS,
    BUILTIN_AGGREGATION_PARAM_ORDER,
    DATE_PART_ALIASES,
    DataType,
    GRANULARITY_NAMES,
    NUMERIC_DATATYPES,
    NUMERIC_ONLY_AGGREGATIONS,
    RANKED_AGGREGATIONS,
    RESERVED_NAMES,
    TEMPORAL_DATATYPES,
    OBSERVED_VALUE_AGGREGATIONS,
    normalize_aggregation_name,
)
from slayer.core.aggregation_eligibility import AggregationEligibility
from slayer.core.direction import RANK_ORDER_KWARGS, SORT_ITEMS, sort_item_outside_order_by, with_direction_kwarg
from slayer.core.enums import RANK_FAMILY_TRANSFORMS, TRANSFORM_POSITIONAL_KWARGS
from slayer.core.granularity import CustomGranularity, Granularity, resolve_granularity, unknown_granularity_message
from slayer.core.refs import EXPRESSION_SOURCE_KINDS, key_display, shown_field
from slayer.core.vocabulary import deprecated_spelling, renamed_arguments
from slayer.core.field_expression import portable_text
from slayer.core.ossie_validity import distinct_source_agg
from slayer.core.source_measures import catalog_measure
from slayer.core.keys import AsOfKey, prepend_value_key, display_token, KeyPath, FieldTypeFn, AttachedKey, aggregate_frame, split_top_level_and, unanchored_leaves, unframed_aggregate, without_condition, present_rows, substitute_value_keys, anchor_token, compose_frame, framed_aggregate, interior_unanchored, filters_rows, input_masked, is_ranked, source_anchor_path, DATE_ADD_COUNT_ARG, DATE_OPERAND_ARGS, DIGITS_SCALARS, MIRRORED_TIME_POINT_OP, SCALAR_FUNCTIONS, cast_type_parts, check_scalar_arity, type_date_values, AggregateKey, AggregateSource, ArithmeticKey, ArrayLiteralKey, CastKey, FieldKey, FieldSqlKey, Grain, InKey, LiteralKey, ScalarCallKey, SqlFragmentKey, StarKey, TimePointCmpKey, TimePointOp, TimeTruncKey, TransformKey, VALUE_KEY_TYPES, ValueKey, boolean_valued, field_leaf, field_path, is_attached_source, normalize_scalar, temporal_type, walk_value_keys, TEXT_RESULT_SCALARS, integer_text_valued, integer_valued, list_valued, numeric_valued, WindowFrameSpec, WindowKey, SPINE_TOKEN, value_type, SourceMeasureKey, Phase, RelativeGrainKey, FillMemberKey
from slayer.engine.relative_grains import (
    check_fill_key, check_relative_value, check_window_partition, fill_values_error, misplaced_fill_error, misplaced_relative_error,
)
from slayer.core.relationship_condition import in_condition_binding
from slayer.core.relationship_walker import (
    canonical_token,
    observe_read,
    resolve_hop,
    resolved_terminal,
    aggregation_owner,
    canonical_path,
    follow,
    returns_over,
    walk,
    WalkMiss,
    walk_miss,
    walk_terminal,
)
from slayer.core.names import did_you_mean, match_name, match_path, qualified_reference, spelled_name
from slayer.core.models import (
    VALUE_PLACEHOLDER,
    Aggregation,
    SlayerDataset,
    aggregation_definition,
    builtin_semantics,
    measure_reader,
    reserved_value_param_message,
    shadows_library_function,
    source_reader,
)
from slayer.core.deprecation import scheduled_notice
from slayer.core.warnings import ChangedReferenceWarning, LibraryNameShadowWarning, ReturningReferenceWarning
from slayer.engine.population import dimension_routing
from slayer.engine.population.home_reading import alias_behind
from slayer.engine.population.anchors import (
    anchor_route,
    edge_first_refusal,
    find_anchor,
    source_frame,
    to_one_route,
    unknown_dataset,
    unknown_metric,
    unqualified_count,
)
from slayer.engine.key_metadata import SlotTyping, bundle_dialect, scope_field_type
from slayer.engine.normalization import DATASET_PARTITION_KEY
from slayer.core.time_zones import check_bucketed_zones
from slayer.engine.param_binding import QuotedArgumentRefused, bind_aggregation_params, check_percentile_fraction
from slayer.core.query import TimeDimension
from slayer.core.scope import (
    DatasetScope, StaleSpelling, is_anchored, peek_dataset_field, peek_dataset_member, record_metric_read, record_stale_spelling,
    resolve_dataset_member, root_spelling,
)
from slayer.core.time_points import TIME_OF_DAY_FORMS, is_time_point, parse_temporal_value, parse_time_of_day
from slayer.core.time_zones import CIVIL
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.core.syntax import (
    name_segments,
    AsOf,
    sql_array_agg,
    wildcard_ref,
    map_partition_keys,
    AggCall,
    FILL_CALL,
    FillKey,
    Filtered,
    RelativeGrain,
    ArrayLit,
    Arith,
    BoolOp,
    BoundVariable,
    Cast,
    Cmp,
    DateTrunc,
    DottedRef,
    Literal,
    NamedArg,
    ParsedExpr,
    Placeholder,
    Positional,
    Ref,
    ScalarCall,
    StarSource,
    TemporalLiteral,
    TransformCall,
    TupleLit,
    UnaryOp,
    WINDOW_FUNCTION_ARITIES,
    WindowCall,
    unwindowable_function,
    unwindowable_reason,
    aggregation_reading,
    canonical_metric_text,
    classify_arguments,
    RankSortKeys,
    rank_sort_keys,
    comparison_hint,
    dotted_quoting,
    drop_root_qualifier,
    keyword_spelling,
    map_refs,
    unknown_call_hint,
    parse_bound_expr,
    parse_expr,
    placeholder_names,
    walk_parsed,
    walk_parsed_refs,
    positional_hint,
)
from slayer.core.scalar_args import (
    REGEX_FUNCTIONS,
    check_domain,
    check_flags,
    check_group,
    check_path,
    check_pattern,
    check_replacement,
    check_split_index,
    slot_name,
)
from slayer.sql.dialects.base import LIBRARY_FUNCTIONS, is_list_fn, require_library
from slayer.sql.naming import identity_token
from slayer.sql.sql_expr import build_cast_type, cast_slayer_type, native_json_type
from slayer.sql.sql_template import SqlTemplateError, aggregation_reads
from slayer.ir.bound import BoundExpr, BoundFilter, BoundTimeDimension, NameKind, NameRead
from slayer.core.models import DatasetField
from slayer.core.models import DatasetMetric

__all__ = [
    "QueryNames",
    "bind_expr",
    "bind_dataset_expression",
    "bind_filter",
    "bind_time_dimension",
    "bind_dataset_dimension",
    "collect_bind_records",
    "collect_name_reads",
    "or_bare_dataset",
    "dataset_star_spellings",
    "deferring_routes",
]


class QueryNames(BaseModel):
    """The names a query's entries declare, each read as its entry's value (queries/references › A bare name is a
    metric)."""

    model_config = ConfigDict(frozen=True)

    #: ``(name, entry, value)`` per declaration, the name as its segments; ``entry`` describes the declaring entry.
    declared: Tuple[Tuple[Tuple[str, ...], str, ValueKey], ...] = ()
    #: The dataset the values are keyed from; a reader framed on another dataset reads them through it.
    frame: Optional[str] = None
    #: The names metric entries declare.
    metrics: frozenset[Tuple[str, ...]] = frozenset()

    def with_entry(self, names: Sequence[Tuple[str, ...] | str], *, entry: str, value: ValueKey,
                   metric: bool = False) -> "QueryNames":
        """These names with ``names`` (each its segments, a string one name) declared by ``entry``, a ``metric`` entry
        or another."""
        segments = [n if isinstance(n, tuple) else (n,) for n in names]
        return self.model_copy(update={"declared": (*self.declared, *((n, entry, value) for n in segments)),
                                       "metrics": self.metrics | set(segments) if metric else self.metrics})

    def reads_metric(self, parts: Sequence[str], *, quoted: Sequence[bool]) -> bool:
        """Whether the name ``parts`` is one a metric entry declares."""
        return match_path(parts=parts, declared=[n for n, _, _ in self.declared], quoted=quoted) in self.metrics

    def read(self, parts: Sequence[str], *, quoted: Sequence[bool]) -> Optional[ValueKey]:
        """The value the name ``parts`` reads, else ``None``; a name two entries with different values declare is
        refused."""
        found = match_path(parts=parts, declared=[n for n, _, _ in self.declared], quoted=quoted)
        if found is None:
            return None
        values: Dict[ValueKey, str] = {}
        for name, entry, value in self.declared:
            if name == found:
                values.setdefault(value, entry)
        if len(values) > 1:
            raise NameCollisionError(
                summary=f"{qualified_reference(*found)!r} names more than one entry of the query: "
                        f"{', '.join(values.values())}.",
                suggestion="Give each entry its own alias and read it by that alias.",
            )
        return next(iter(values))


class BindRecords(BaseModel):
    """What binding a statement resolved through, beyond its keys: saved metrics ``(dataset, metric)``, library
    functions its datasets' aggregations shadowed, and its references' notices, keyed ``(kind, identity)``."""

    metrics: Dict[Tuple[str, str], None] = {}
    shadows: Dict[Tuple[str, str, str], LibraryNameShadowWarning] = {}
    notices: Dict[Tuple[str, str], ChangedReferenceWarning | ReturningReferenceWarning] = {}


_bind_records: ContextVar[Optional[BindRecords]] = ContextVar("slayer_bind_records", default=None)
_IN_AGGREGATION_SOURCE: ContextVar[bool] = ContextVar("slayer_in_aggregation_source", default=False)


@contextmanager
def _aggregation_source(inside: bool) -> Generator[None, None, None]:
    """Inside the block, references bind as an aggregation's source (``inside``) or as fields."""
    token = _IN_AGGREGATION_SOURCE.set(inside)
    try:
        yield
    finally:
        _IN_AGGREGATION_SOURCE.reset(token)


@contextmanager
def collect_bind_records() -> Generator[BindRecords, None, None]:
    """Collect the records of every binding inside the block."""
    records = BindRecords()
    token = _bind_records.set(records)
    try:
        yield records
    finally:
        _bind_records.reset(token)


_name_reads: ContextVar[Optional[List[NameRead]]] = ContextVar("slayer_name_reads", default=None)
#: Set by the reference being read once it resolves to a saved metric.
_read_saved_metric: ContextVar[Optional[List[bool]]] = ContextVar("slayer_read_saved_metric", default=None)


@contextmanager
def collect_name_reads() -> Generator[List[NameRead], None, None]:
    """Collect, in written order, each reference bound in the block that resolved to a saved metric or to a metric
    entry's alias."""
    reads: List[NameRead] = []
    token = _name_reads.set(reads)
    try:
        yield reads
    finally:
        _name_reads.reset(token)


_unrouted: ContextVar[Optional[Dict[ValueKey, UnresolvableDimensionRelationshipError]]] = ContextVar(
    "slayer_unrouted", default=None)


@contextmanager
def _undeferred() -> Generator[None, None, None]:
    token = _unrouted.set(None)
    try:
        yield
    finally:
        _unrouted.reset(token)


@contextmanager
def deferring_routes() -> Generator[Dict[ValueKey, UnresolvableDimensionRelationshipError], None, None]:
    """Bind each reference the host reaches by more than one path from its anchor's frame; yields each such key's
    routing error."""
    pending: Dict[ValueKey, UnresolvableDimensionRelationshipError] = {}
    token = _unrouted.set(pending)
    try:
        yield pending
    finally:
        _unrouted.reset(token)


_RANGE_READ: ContextVar[bool] = ContextVar("slayer_range_read", default=False)


@contextmanager
def range_read() -> Generator[None, None, None]:
    """Inside the block, ``min`` / ``max`` pass a field's ``allowed_aggregations`` (sample profiling's range)."""
    token = _RANGE_READ.set(True)
    try:
        yield
    finally:
        _RANGE_READ.reset(token)


_DEFAULT_METRIC_DEPTH = 32
_METRIC_DEPTH_ENV_VAR = "SLAYER_METRIC_EXPANSION_DEPTH"
_OLD_METRIC_DEPTH_ENV_VAR = "SLAYER_MEASURE_EXPANSION_DEPTH"
_NO_ANCHOR_SCOPE_SUMMARY = "(no population anchor; anchor-less mode not implemented)"


def _metric_depth_limit() -> int:
    """Saved-metric expansion depth cap (env override, default 32)."""
    env = renamed_arguments(
        {k: v for k, v in os.environ.items() if k in (_METRIC_DEPTH_ENV_VAR, _OLD_METRIC_DEPTH_ENV_VAR)},
        renames={_OLD_METRIC_DEPTH_ENV_VAR: _METRIC_DEPTH_ENV_VAR},
    )
    if _OLD_METRIC_DEPTH_ENV_VAR in os.environ:
        deprecated_spelling(_OLD_METRIC_DEPTH_ENV_VAR, _METRIC_DEPTH_ENV_VAR)
    raw = env.get(_METRIC_DEPTH_ENV_VAR)
    if raw is None:
        return _DEFAULT_METRIC_DEPTH
    try:
        return max(1, int(raw))
    except ValueError:
        return _DEFAULT_METRIC_DEPTH


class MetricResolutionCtx(BaseModel):
    """The ``(dataset, metric)`` chain of saved metrics being expanded on this bind path, for cycle/depth detection;
    one per top-level bind, rides every edge."""

    model_config = ConfigDict(frozen=True)

    chain: Tuple[Tuple[str, str], ...] = ()
    depth_limit: int

    def descend(self, *, dataset: str, metric: str) -> "MetricResolutionCtx":
        return self.model_copy(update={"chain": self.chain + ((dataset, metric),)})


def _root_metric_ctx() -> MetricResolutionCtx:
    return MetricResolutionCtx(depth_limit=_metric_depth_limit())


def _fmt_metric_chain(chain: Tuple[Tuple[str, str], ...]) -> List[str]:
    """Render a ``(dataset, metric)`` chain as ``dataset.metric`` steps for errors."""
    return [f"{dataset}.{metric}" for dataset, metric in chain]


def bind_expr(
    parsed: ParsedExpr,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
) -> BoundExpr:
    """Bind a parsed expression against a scope into a ``BoundExpr``; a saved metric reference binds as its formula,
    a name of ``names`` as its entry's value."""
    _reject_placeholders(parsed)
    value_key = _bind(parsed, scope=scope, bundle=bundle, in_filter=False, names=names, metric_ctx=_root_metric_ctx())
    return BoundExpr(
        value_key=value_key,
        routed_dotted=_canonical_if_routed(parsed=parsed, value_key=value_key),
    )


def bind_dataset_expression(
    expression: str, *, dataset: SlayerDataset, datasets: Sequence[SlayerDataset], dialect: str,
    granularities: Optional[Mapping[str, CustomGranularity]] = None,
) -> ValueKey:
    """``expression`` bound on ``dataset`` (saved metrics inlined) against the ``datasets`` graph, reading no database;
    ``granularities`` are the datasource's custom granularities, keyed by ``granularity_key``."""
    bundle = ResolvedSourceBundle(dialect=dialect, population=dataset, referenced_datasets=list(datasets),
                                  granularities=dict(granularities or {}))
    return bind_expr(
        parse_expr(expression), scope=DatasetScope(population=dataset), bundle=bundle,
    ).value_key


def check_relative_keys_bind(dataset: SlayerDataset, *, datasets: Sequence[SlayerDataset], dialect: str,
                             granularities: Mapping[str, CustomGranularity]) -> None:
    """Every key of a relative ``partition_by=`` in ``dataset``'s metrics binds against it (fail at save time)."""
    relatives = [node for metric in dataset.metrics for node in walk_parsed(_parsed_or_none(metric.expression))
                 if isinstance(node, RelativeGrain)]
    if not relatives:
        return
    bundle = ResolvedSourceBundle(dialect=dialect, population=dataset, referenced_datasets=list(datasets),
                                  granularities=dict(granularities))
    scope = DatasetScope(population=dataset)
    for node in relatives:
        _bind_partition_keys(node, scope=scope.grain_scope, bundle=_grain_bundle(scope=scope, bundle=bundle),
                             metric_ctx=_root_metric_ctx())


def _parsed_or_none(expression: Any) -> Any:
    """``expression``'s portable text parsed; ``()`` when it has none or does not parse (its own check reports it)."""
    text = portable_text(expression)
    if text is None:
        return ()
    try:
        return parse_expr(text)
    except ValueError:
        return ()


def bind_time_dimension(
    td: TimeDimension,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    granularity: Optional[Granularity] = None,
    names: Optional[QueryNames] = None,
) -> BoundTimeDimension:
    """Bind a ``TimeDimension`` into a ``BoundTimeDimension``: a ``BoundExpr`` carrying a ``TimeTruncKey`` plus the facts the checker judges (a field's type; every bucketed temporal leaf's recorded granularity, from its ``DatasetField``). A field resolves like a Mode-B identifier ref against the ``DatasetScope``, any other text binds as a Mode-B expression; the row-level / temporal / re-bucketing rules are the checker's (P9)."""
    text = td.field
    resolved = granularity or resolve_granularity(td.granularity, defined=bundle.granularities)
    if resolved is None:
        raise ValueError(f"time dimension {text!r}: unknown granularity {td.granularity!r}")
    parsed = parse_expr(text)
    bound_col = _time_dimension_reference(parsed, scope=scope, bundle=bundle, names=names) if isinstance(
        parsed, (Ref, DottedRef)) else None
    if bound_col is None or not isinstance(bound_col, (FieldKey, FieldSqlKey)):
        # An expression, a name of the query, or a reference to a saved metric whose formula is not a field.
        source = bind_expr(parsed=parsed, scope=scope, bundle=bundle, names=names).value_key if bound_col is None \
            else bound_col
        return BoundTimeDimension(
            bound=BoundExpr(value_key=TimeTruncKey(source=source, granularity=resolved)),
            bucketed_leaves=_bucketed_leaves(source, scope=scope, bundle=bundle),
            bucketed_zones=_bucketed_zones(source, scope=scope, bundle=bundle),
            is_expression=True,
        )
    terminal = _terminal_field(bound_col, scope=scope, bundle=bundle)
    field_type, upstream = _facts_of(terminal, bundle=bundle)
    routed = _canonical_if_routed(parsed=parsed, value_key=bound_col)
    zone = _bucket_zone(bound_col, scope=scope, bundle=bundle) if upstream is not None else None
    return BoundTimeDimension(
        bound=BoundExpr(value_key=TimeTruncKey(source=bound_col, granularity=resolved), routed_dotted=routed),
        field_type=field_type,
        time_role=terminal is not None and terminal.time_role,
        bucketed_leaves=() if upstream is None else ((text, upstream),),
        bucketed_zones=() if zone is None else ((text, zone),),
    )


def _time_dimension_reference(
    parsed: Ref | DottedRef, *, scope: DatasetScope, bundle: ResolvedSourceBundle, names: Optional[QueryNames],
) -> ValueKey:
    """A time dimension's reference: a name of the query, else ``_resolve_field_ref``."""
    return _named_or_resolved(parsed, names=names, scope=scope, bundle=bundle,
                              resolve=lambda: _resolve_field_ref(parsed, scope=scope, bundle=bundle))


def _named_or_resolved(
    parsed: Ref | DottedRef, *, names: Optional[QueryNames], scope: DatasetScope, bundle: ResolvedSourceBundle,
    resolve: Callable[[], ValueKey],
) -> ValueKey:
    """``parsed`` read as a name of the query, else ``resolve()``; a dotted name reads a field or dataset metric first,
    then a derived result key (queries/references › A bare name is a metric). A read of a saved metric or of a metric
    entry's alias is noted (``collect_name_reads``)."""
    reads = _name_reads.get()
    if reads is None:
        return _name_or_resolved(parsed=parsed, names=names, scope=scope, bundle=bundle, resolve=resolve)[0]
    saved: List[bool] = []
    token = _read_saved_metric.set(saved)
    try:
        key, alias = _name_or_resolved(parsed=parsed, names=names, scope=scope, bundle=bundle, resolve=resolve)
    finally:
        _read_saved_metric.reset(token)
    if alias or saved:
        reads.append(NameRead(spelling=canonical_metric_text(parsed), key=key,
                              kind=NameKind.METRIC_ALIAS if alias else NameKind.DATASET_METRIC))
    return key


def _name_or_resolved(
    parsed: Ref | DottedRef, *, names: Optional[QueryNames], scope: DatasetScope, bundle: ResolvedSourceBundle,
    resolve: Callable[[], ValueKey],
) -> Tuple[ValueKey, bool]:
    """The key ``parsed`` reads, and whether it read a metric entry's alias."""
    if names is None:
        return resolve(), False
    parts, quoted = ((parsed.name,), (parsed.quoted,)) if isinstance(parsed, Ref) else (
        parsed.parts, dotted_quoting(parsed))

    def named() -> Optional[Tuple[ValueKey, bool]]:
        value = _name_read(names, parts=parts, quoted=quoted, scope=scope, bundle=bundle)
        return None if value is None else (value, names.reads_metric(parts=parts, quoted=quoted))

    if isinstance(parsed, Ref) and (found := named()) is not None:
        return found
    try:
        return resolve(), False
    except (UnknownReferenceError, UnresolvableDimensionRelationshipError):
        found = named() if isinstance(parsed, DottedRef) else None
        if found is None:
            raise
        return found


def _name_read(
    names: QueryNames, *, parts: Sequence[str], quoted: Sequence[bool], scope: DatasetScope,
    bundle: ResolvedSourceBundle,
) -> Optional[ValueKey]:
    """The value name ``parts`` reads, as ``scope``'s dataset reads it: through its route to the names' frame when it
    is another dataset (an aggregation framed elsewhere)."""
    value = names.read(parts, quoted=quoted)
    frame, reader = names.frame, scope.population
    anchor = bundle.datasets_by_name.get(frame) if frame is not None else None
    if value is None or reader is None or anchor is None or reader.name == anchor.name:
        return value
    datasets = bundle.datasets_by_name
    return compose_frame(value, frame=anchor.name, host_path=lambda: tuple(
        anchor_route(reader=reader, anchor=anchor, datasets_by_name=datasets, rest=()).route))


def _resolve_field_ref(
    parsed: Ref | DottedRef, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> ValueKey:
    """A time dimension's reference against ``scope``, walking relationships; a saved metric binds as its formula."""
    full = parsed.name if isinstance(parsed, Ref) else qualified_reference(*parsed.parts)
    if scope.population is None:
        raise UnknownReferenceError(
            name=full,
            scope_kind="DatasetScope",
            scope_summary=_NO_ANCHOR_SCOPE_SUMMARY,
            suggestion=None,
        )
    metric_ctx = _root_metric_ctx()
    if isinstance(parsed, DottedRef):
        return _resolve_dotted(parsed.parts, scope=scope, bundle=bundle, quoted=dotted_quoting(parsed),
                               metric_ctx=metric_ctx)
    return _resolve_ref(parsed.name, scope=scope, bundle=bundle, quoted=parsed.quoted, metric_ctx=metric_ctx)


def _terminal_field(
    col: FieldKey | FieldSqlKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Optional[DatasetField]:
    """The terminal ``DatasetField`` ``col``'s path reaches."""
    terminal = _terminal_dataset_for_path(path=field_path(col), scope=scope, bundle=bundle)
    if terminal is None:
        # Defensive: _resolve_ref / _resolve_dotted would already have raised.
        name = qualified_reference(*map(display_token, field_path(col)), field_leaf(col))
        raise UnknownReferenceError(
            name=name,
            scope_kind="DatasetScope",
            scope_summary=f"could not resolve terminal dataset for {name!r}",
            suggestion=None,
        )
    return next((c for c in terminal.fields if c.name == field_leaf(col)), None)


def _field_facts(
    col: FieldKey | FieldSqlKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Tuple[Optional[DataType], Optional[Granularity]]:
    """A field's (type, recorded bucket granularity): the terminal ``DatasetField`` its path reaches."""
    return _facts_of(_terminal_field(col, scope=scope, bundle=bundle), bundle=bundle)


def _facts_of(
    found: Optional[DatasetField], *, bundle: ResolvedSourceBundle,
) -> Tuple[Optional[DataType], Optional[Granularity]]:
    upstream = None
    if found is not None and found.granularity is not None:
        upstream = resolve_granularity(found.granularity, defined=bundle.granularities)
    return (found.datatype if found is not None else None), upstream


def _provenance_fields(key: ValueKey) -> Iterator[FieldKey | FieldSqlKey]:
    """The fields whose bucket provenance ``key``'s value carries: a value-picking aggregation keeps its operand's,
    any other aggregate none; a transform its input's."""
    if isinstance(key, (FieldKey, FieldSqlKey)):
        yield key
    elif isinstance(key, AggregateKey):
        if normalize_aggregation_name(key.agg) in OBSERVED_VALUE_AGGREGATIONS:
            yield from _provenance_fields(key.source)
    elif isinstance(key, TransformKey):
        for o in key.operands:
            yield from _provenance_fields(o)
    else:
        for c in key.children():
            yield from _provenance_fields(c)


def _bucketed_leaves(
    source: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Tuple[Tuple[str, Granularity], ...]:
    """Every temporal field leaf of ``source`` that carries a recorded bucket granularity, by its dotted name."""
    out: Dict[str, Granularity] = {}
    for leaf in _provenance_fields(source):
        field_type, upstream = _field_facts(leaf, scope=scope, bundle=bundle)
        if upstream is not None and field_type in TEMPORAL_DATATYPES:
            out.setdefault(qualified_reference(*map(display_token, field_path(leaf)), field_leaf(leaf)), upstream)
    return tuple(out.items())


def _bucket_zone(col: FieldKey | FieldSqlKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[str]:
    """The zone a bucketed timestamp field's buckets are in: its own (a stage's zone state), else, on a dataset of the
    datasource, the datasource's; ``None``: civil or undeclared."""
    terminal = _terminal_dataset_for_path(path=field_path(col), scope=scope, bundle=bundle)
    found = terminal.get_field(field_leaf(col)) if terminal is not None else None
    if found is None or found.datatype is not DataType.DATETIME:
        return None
    zone = found.time_zone
    if zone is None and terminal is not None and terminal.name not in bundle.stage_displays:
        zone = bundle.datasource_time_zone
    return None if zone == CIVIL else zone


def _bucketed_zones(
    source: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Tuple[Tuple[str, str], ...]:
    """``(leaf, zone)`` of every bucketed timestamp leaf of ``source`` in a zone."""
    out: Dict[str, str] = {}
    for leaf in _provenance_fields(source):
        if _field_facts(leaf, scope=scope, bundle=bundle)[1] is not None:
            zone = _bucket_zone(leaf, scope=scope, bundle=bundle)
            if zone is not None:
                out.setdefault(qualified_reference(*map(display_token, field_path(leaf)), field_leaf(leaf)), zone)
    return tuple(out.items())


def _canonical_if_routed(
    *,
    parsed: ParsedExpr,
    value_key: ValueKey,
) -> Optional[str]:
    """Full canonical dotted path when a ``DottedRef``'s bound path differs from
    its typed hop path (auto-routed or respelled) — or the canonical name of a
    stale flat ``Ref`` — else ``None``, so every already-canonical ref keeps a
    byte-identical result key."""
    key = value_key.source if isinstance(value_key, TimeTruncKey) else value_key
    if not isinstance(key, (FieldKey, FieldSqlKey)):
        return None  # saved metrics canonicalize in bind_inputs._resolve_saved_metric_ref
    if isinstance(parsed, Ref):
        leaf = field_leaf(key)
        return leaf if not field_path(key) and leaf != parsed.name else None
    if not isinstance(parsed, DottedRef):
        return None
    canonical = (*map(display_token, field_path(key)), field_leaf(key))
    return None if tuple(parsed.parts) == canonical else qualified_reference(*canonical)


def _terminal_dataset_for_path(
    *,
    path: KeyPath,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
) -> Optional[SlayerDataset]:
    """The terminal dataset of ``path`` from ``scope.population`` (host if empty)."""
    if scope.population is None:
        return None
    return resolved_terminal(root=scope.population, path=path, datasets_by_name=bundle.datasets_by_name)


def bind_filter(
    parsed: ParsedExpr,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
) -> BoundFilter:
    """Bind a parsed filter predicate + classify its phase; a name of ``names`` reads its entry's value."""
    _reject_placeholders(parsed)
    value_key = _bind(parsed, scope=scope, bundle=bundle, in_filter=True, names=names, metric_ctx=_root_metric_ctx())
    refs = tuple(walk_value_keys(value_key))
    phase = max(
        (k.phase for k in refs),
        default=value_key.phase,
    )
    return BoundFilter(
        value_key=value_key, phase=phase, referenced_keys=refs,
    )


def _bind(
    parsed: ParsedExpr,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    in_filter: bool,
    metric_ctx: MetricResolutionCtx,
    names: Optional[QueryNames] = None,
) -> ValueKey:
    leaf = _bind_leaf(parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
    if leaf is not None:
        return leaf
    sub = partial(
        _bind, scope=scope, bundle=bundle, in_filter=in_filter, names=names,
        metric_ctx=metric_ctx,
    )
    if isinstance(parsed, Cast):
        return _bind_cast_node(parsed, sub=sub, scope=scope, bundle=bundle, names=names,
                               metric_ctx=metric_ctx)
    if isinstance(parsed, DateTrunc):
        return _bind_date_trunc(parsed, source=sub(parsed.value), scope=scope, bundle=bundle)
    if isinstance(parsed, NamedArg):
        raise CallArgumentError(f"`{canonical_metric_text(parsed)}` is only an argument of a call.")
    if isinstance(parsed, AggCall):
        return _bind_agg_call(
            parsed, scope=scope, bundle=bundle, names=names,
            metric_ctx=metric_ctx,
        )
    if isinstance(parsed, TransformCall):
        return _bind_transform(
            parsed, scope=scope, bundle=bundle, names=names,
            metric_ctx=metric_ctx,
        )
    if isinstance(parsed, ScalarCall):
        return _bind_scalar(
            parsed, scope=scope, bundle=bundle, in_filter=in_filter,
            names=names, metric_ctx=metric_ctx,
        )
    if isinstance(parsed, Cmp):
        return _bind_cmp(
            parsed, sub=sub, scope=scope, bundle=bundle, in_filter=in_filter,
            names=names, metric_ctx=metric_ctx,
        )
    if isinstance(parsed, Arith):
        return ArithmeticKey(op=parsed.op, operands=(sub(parsed.left), sub(parsed.right)))
    if isinstance(parsed, UnaryOp):
        return ArithmeticKey(op=parsed.op, operands=(sub(parsed.operand),))
    if isinstance(parsed, BoolOp):
        return ArithmeticKey(op=parsed.op, operands=tuple(sub(v) for v in parsed.operands))
    if isinstance(parsed, ArrayLit):
        return _bind_array_literal(parsed, sub=sub)
    if isinstance(parsed, WindowCall):
        return _bind_window(parsed, sub=sub, scope=scope, bundle=bundle)
    if isinstance(parsed, Filtered):
        return _bind_filtered_term(parsed, scope=scope, bundle=bundle, in_filter=in_filter, names=names,
                                   metric_ctx=metric_ctx)
    if isinstance(parsed, AsOf):
        return _bind_as_of(parsed)
    _refuse_partition_marker(parsed)
    raise ValueError(
        f"Unsupported ParsedExpr node: {type(parsed).__name__}"
    )


def _bind_as_of(parsed: AsOf) -> AsOfKey:
    """``as_of(n)``: a value of the instant a join path carries, bound only in a relationship's condition."""
    if not in_condition_binding():
        raise AsOfOutsideConditionError(
            summary="as_of() reads the instant a join path carries, and is valid only in a relationship's condition",
            suggestion="read a field of the row, or declare the relationship's condition with as_of()")
    return AsOfKey(index=parsed.position)


def _refuse_partition_marker(parsed: ParsedExpr) -> None:
    """A relative grain or a fill outside a ``partition_by=`` is refused."""
    if isinstance(parsed, RelativeGrain):
        raise misplaced_relative_error(parsed)
    if isinstance(parsed, FillKey):
        raise misplaced_fill_error(parsed)


def _bind_cast_node(
    parsed: Cast, *, sub: Callable[[ParsedExpr], ValueKey], scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: Optional[QueryNames], metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    """A cast, or the aggregation a cast spells when its owner defines one."""
    reading = aggregation_reading(parsed)
    if reading is not None and _owner_definition(
        reading, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
    ) is not None:
        return _bind_agg_call(
            reading, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
        )
    return _bind_cast(parsed, source=sub(parsed.source), scope=scope, bundle=bundle)


def _bind_window(
    parsed: WindowCall, *, sub: Callable[[ParsedExpr], ValueKey], scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> WindowKey:
    """``function(args) OVER (…)``: an Ossie ranking, offset or aggregation call, its keys and frame bound."""
    refused = unwindowable_function(parsed)
    if isinstance(parsed.function, (Ref, DottedRef)) and parsed.function.evaluated:
        raise WindowFunctionError(
            summary="AGG cannot run under OVER: it evaluates a metric or a source measure in the query's own context.",
            location=f"`{canonical_metric_text(parsed.function)}`",
            suggestion="Use a SLayer transform over the metric, e.g. cumsum(metric).",
        )
    if refused is not None:
        raise WindowFunctionError(
            summary=f"{unwindowable_reason(refused)}.",
            location=f"`{canonical_metric_text(parsed.function)}`",
            suggestion="Use one of those functions, or a SLayer transform over a metric.",
        )
    function, args, condition = _window_function(parsed.function, sub=sub, scope=scope, bundle=bundle)
    frame = parsed.frame
    partition = tuple(
        RelativeGrainKey(op=p.op, keys=tuple(sub(k) for k in p.keys)) if isinstance(p, RelativeGrain) else sub(p)
        for p in parsed.partition)
    order = tuple(sub(item.value) for item in parsed.order)
    row_level = all(c.phase is Phase.ROW for c in (*args, *partition, *order))
    check_window_partition(parsed.partition, row_level=row_level)
    key = WindowKey(
        function=function, args=args, filter=condition,
        partition=partition,
        order=order,
        descending=tuple(item.descending for item in parsed.order),
        nulls_first=tuple(item.nulls == "first" for item in parsed.order),
        frame=None if frame is None else WindowFrameSpec(unit=frame.unit, start=frame.start, end=frame.end),
    )
    if not key.row_level:
        return key
    return key.model_copy(update={"anchor": _window_anchor(key, parsed=parsed, scope=scope, bundle=bundle)})


def _window_function(
    node: ParsedExpr, *, sub: Callable[[ParsedExpr], ValueKey], scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Tuple[str, Tuple[ValueKey, ...], Optional[ValueKey]]:
    """``(function, args, filter)`` of an Ossie call under ``OVER``."""
    if isinstance(node, ScalarCall) and node.name in WINDOW_FUNCTION_ARITIES:
        return node.name, tuple(sub(a) for a in node.args), None
    assert isinstance(node, AggCall)
    agg = node.agg.lower()
    source = node.source
    if isinstance(source, StarSource):
        value: ValueKey = _bare_star(scope=scope)
    elif wildcard_ref(source):
        value = _resolve_dotted_star(source.parts, scope=scope, bundle=bundle, quoted=dotted_quoting(source))
    else:
        value = sub(source)
    args = (value, *(sub(a.value if isinstance(a, NamedArg) else a) for a in node.args))
    if agg == "percentile":
        agg = "percentile_cont"
    return agg, args, None if node.filter is None else sub(node.filter)


def _window_anchor(
    key: WindowKey, *, parsed: WindowCall, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Optional[KeyPath]:
    """The route from the reading dataset to the one a row-level window's references meet at: the common prefix of
    each bound reference's route to its anchor (an alias's is its definition's; a dotted star's is its spelling's,
    which its key does not keep); ``None`` when it names no dataset (a time-spine reference names none)."""
    reader = scope.population
    if reader is None:
        return None
    routes = [route for leaf in walk_value_keys(key)
              if isinstance(leaf, (FieldKey, FieldSqlKey)) or (isinstance(leaf, StarKey) and not leaf.path)
              for route in (_anchor_route(leaf),) if route is not None]
    routes += [route for node in walk_parsed(parsed) if wildcard_ref(node)
               for route in (_star_anchor_route(node, reader=reader, scope=scope, bundle=bundle),) if route is not None]
    if not routes:
        return None
    prefix = routes[0]
    for route in routes[1:]:
        n = 0
        while n < min(len(prefix), len(route)) and prefix[n] == route[n]:
            n += 1
        prefix = prefix[:n]
    return prefix


def _anchor_route(leaf: FieldKey | FieldSqlKey | StarKey) -> Optional[KeyPath]:
    """The route from the reader to the dataset ``leaf`` is anchored at; ``None`` for a time-spine reference."""
    path = tuple(leaf.path or ())
    if path and path[0] in (TIME_SPINE_DATASET, SPINE_TOKEN):  # NOSONAR(S6466) — guarded by `path and`
        return None
    anchor = getattr(leaf, "anchor", None)
    if anchor is None:
        return ()
    return path[:max(0, len(path) - (len(anchor) - 1))]


def _star_anchor_route(
    node: DottedRef, *, reader: SlayerDataset, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> Optional[KeyPath]:
    """The route from ``reader`` to the dataset a dotted star is anchored at; ``None`` for the time spine."""
    quoted = dotted_quoting(node)
    anchor = find_anchor(node.parts[0], quoted=bool(quoted) and quoted[0], reader=reader,
                         datasets_by_name=bundle.datasets_by_name)
    if anchor is None or anchor.name == reader.name:
        return ()
    if is_spine(anchor):
        return None
    path = _resolve_dotted_star(node.parts, scope=scope, bundle=bundle, quoted=quoted).path
    return tuple(path[:max(0, len(path) - (len(node.parts) - 2))])


def _bind_array_literal(parsed: ArrayLit, *, sub: Callable[[ParsedExpr], ValueKey]) -> ArrayLiteralKey:
    """A literal list: every element a literal (its NULL / type-family rules are the checker's)."""
    values = []
    for element in parsed.elements:
        key = sub(element)
        if isinstance(key, ArithmeticKey) and key.op == "-" and len(key.operands) == 1 \
                and isinstance(key.operands[0], LiteralKey) and isinstance(key.operands[0].value, Decimal):
            key = LiteralKey(value=-key.operands[0].value)
        if not isinstance(key, LiteralKey):
            raise ScalarArgumentError(
                summary=f"Every element of the list literal `{canonical_metric_text(parsed)}` must be a literal; "
                f"`{canonical_metric_text(element)}` is not.",
                suggestion="Compare a list with another list field through contains_any / contains_all instead.",
            )
        values.append(key)
    return ArrayLiteralKey(values=tuple(values))


def _bind_leaf(
    parsed: ParsedExpr,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> Optional[ValueKey]:
    """A literal, reference or ``*`` leaf bound; ``None`` for a composite node."""
    if isinstance(parsed, Literal):
        return LiteralKey(value=normalize_scalar(parsed.value))
    if isinstance(parsed, TemporalLiteral):
        value = _temporal_literal_value(parsed)
        if isinstance(value, time):
            bundle_dialect(bundle).time_of_day_type()  # refused where the database has no time of day
        return LiteralKey(value=value)
    if isinstance(parsed, StarSource):
        return _bare_star(scope=scope)
    if not isinstance(parsed, (Ref, DottedRef)):
        return None
    if parsed.evaluated:
        return _bind_evaluated(parsed, scope=scope, bundle=bundle, metric_ctx=metric_ctx)
    ref = parsed

    def resolve() -> ValueKey:
        if isinstance(ref, Ref):
            return _resolve_ref(ref.name, scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=ref.quoted)
        return _resolve_dotted(ref.parts, scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=dotted_quoting(ref))

    try:
        return _named_or_resolved(ref, names=names, scope=scope, bundle=bundle, resolve=resolve)
    except UnknownReferenceError as e:
        raise _with_hint(e, hint=_QUOTE_HINT.format(name=e.name)) if ref.quoted else e


def _bind_evaluated(
    parsed: Ref | DottedRef,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    """``AGG(ref)``: the dataset metric ``ref`` names, bound as the reference itself; ``AGG(source.m)`` on a measure
    relation, the engine's measure; anything else is refused."""
    plain = parsed.model_copy(update={"evaluated": False})
    key = _bind_leaf(plain, scope=scope, bundle=bundle, names=None, metric_ctx=metric_ctx)
    evaluated = _source_measure(key, parsed=parsed, scope=scope, bundle=bundle, metric_ctx=metric_ctx)
    if evaluated is not None:
        return evaluated
    if key is None or isinstance(key, (FieldKey, FieldSqlKey)):
        raise AggArgumentError(expression=canonical_metric_text(parsed),
                               reason=f"{canonical_metric_text(plain)!r} is a field")
    return key


def _source_measure(
    key: Optional[ValueKey], *, parsed: Ref | DottedRef, scope: DatasetScope, bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
) -> Optional[SourceMeasureKey]:
    """``AGG(source.x)`` on a measure relation: the engine's measure ``x`` (a catalog read showing ``x`` is no measure
    refuses it); ``None`` for any other ``AGG``."""
    host = scope.population
    if not isinstance(key, FieldSqlKey) or key.path or host is None:
        return None
    source = host.get_field(key.field_name, exact=True)
    role = source.role if source is not None else None
    reader = measure_reader(host, source) if source is not None else None
    if reader is None or role is None or role.column is None:
        return None
    read = role.column if role.quoted else bundle_dialect(bundle).unquoted_identifier(role.column)
    catalog = bundle.measure_columns.get(host.name)
    if catalog is not None and catalog_measure([c.name for c in catalog if c.is_measure], read) is None:
        owner = f"Metric {metric_ctx.chain[-1][1]!r}: " if metric_ctx.chain else ""
        raise AggArgumentError(expression=f"{owner}{canonical_metric_text(parsed)}",
                               reason=f"{read!r} is not a measure of its source")
    return SourceMeasureKey(source=key.model_copy(update={"field_name": reader.name}))


def _bind_cmp(
    parsed: Cmp,
    *,
    sub: Callable[[ParsedExpr], ValueKey],
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    in_filter: bool,
    names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    time_point = _time_point_comparison(parsed, units=bundle.granularities)
    if time_point is not None:
        operand, op, point, literal_on_left = time_point
        return TimePointCmpKey(op=op, point=point, literal_on_left=literal_on_left, operand=sub(operand))
    # ``IN`` / ``NOT IN`` fold into a single ``InKey`` (structured
    # field + literal-tuple handle for the generator).
    if parsed.op in _MEMBERSHIP_OP:
        return _bind_in(
            parsed,
            scope=scope, bundle=bundle, in_filter=in_filter,
            names=names, metric_ctx=metric_ctx,
        )
    return ArithmeticKey(op=parsed.op, operands=(sub(parsed.left), sub(parsed.right)))


_QUOTE_HINT = "{name!r} was written in double quotes, which name a field; strings use single quotes ('…')."


def _with_hint(error: UnknownReferenceError, *, hint: str) -> UnknownReferenceError:
    """``error`` with ``hint`` leading its suggestion."""
    return UnknownReferenceError(
        name=error.name, scope_kind=error.scope_kind, scope_summary=error.scope_summary,
        suggestion=f"{hint} {error.suggestion}" if error.suggestion else hint,
    )


def _temporal_literal_value(parsed: TemporalLiteral):
    """A ``DATE '…'`` / ``TIMESTAMP '…'`` / ``TIME '…'`` literal's value, checked like an ISO literal in its position."""
    if parsed.kind == "time":
        moment = parse_time_of_day(parsed.text)
        if moment is None:
            raise TimeLiteralError(
                summary=f"TIME '{parsed.text}' is not a valid time literal.",
                suggestion=f"write a time of day: {TIME_OF_DAY_FORMS}.",
            )
        return moment
    value = parse_temporal_value(parsed.text)
    if parsed.kind == "date" and isinstance(value, datetime):
        value = None
    if value is None:
        raise TimeLiteralError(
            summary=f"{parsed.kind.upper()} '{parsed.text}' is not a valid {parsed.kind} literal.",
            suggestion="write an ISO time point: DATE 'YYYY-MM-DD' or TIMESTAMP 'YYYY-MM-DD HH:MM[:SS]'.",
        )
    if parsed.kind == "timestamp" and not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    return value


def _cast_source(source: ValueKey, *, field_type: FieldTypeFn) -> Optional[DataType]:
    """What a cast reads ``source`` as: integer text (``INT``), another number (``DOUBLE``), else text."""
    if integer_text_valued(source, field_type=field_type):
        return DataType.INTEGER
    return DataType.FLOAT if numeric_valued(source, field_type=field_type) else None


def _bind_cast(
    parsed: Cast, *, source: ValueKey, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> CastKey:
    if parsed.try_ and cast_type_parts(parsed.type_text).array_rank:
        raise CastTypeError(
            summary=f"TRY_CAST to the array type {parsed.type_text} is not supported.",
            suggestion="use CAST(x AS <type>[]), whose invalid input is the database's own.",
        )
    dialect = bundle_dialect(bundle)
    try:
        build_cast_type(parsed.type_text, dialect=dialect)
    except ValueError as e:
        raise CastTypeError(summary=str(e), suggestion="cast to a type this database has.") from None
    data_type, element_type = cast_slayer_type(parsed.type_text, dialect=dialect)
    typing = SlotTyping(scope=scope, bundle=bundle)
    field_type = typing.field_type
    temporal_source = _time_cast_source(parsed, source=source, data_type=data_type, field_type=field_type)
    if temporal_source is None and data_type in (DataType.DATE, DataType.DATETIME):
        source_type = typing.value_type(source)
        temporal_source = source_type if source_type in _MOMENT_SOURCES else None
    if parsed.try_ and data_type in NUMERIC_DATATYPES and boolean_valued(source, field_type=field_type):
        source = CastKey(source=source, type_text="INT", data_type=DataType.INTEGER)  # a boolean reads as its 1 / 0
    return CastKey(
        source=source, type_text=parsed.type_text, data_type=data_type, try_=parsed.try_,
        element_type=element_type,
        numeric_source=_cast_source(source, field_type=field_type),
        temporal_source=temporal_source,
        decimal_source=typing.value_type(source) is DataType.DECIMAL,
    )


#: The date and timestamp sources a cast to a date or timestamp records (``CastKey.temporal_source``).
_MOMENT_SOURCES = frozenset({DataType.DATE, DataType.DATETIME, DataType.DATETIME_TZ})
#: What converts to a time of day: text (or an untyped value), a timestamp, a time of day.
_TIME_CAST_SOURCES = frozenset({DataType.STRING, DataType.DATETIME, DataType.DATETIME_TZ, DataType.TIME, DataType.OPAQUE})


def _time_cast_source(
    parsed: Cast, *, source: ValueKey, data_type: DataType, field_type: FieldTypeFn,
) -> Optional[DataType]:
    """The source type a cast to or from a time of day converts by (``None``: text, or no time of day involved);
    refuses a source that names no time of day, and a time of day cast to anything but text."""
    source_type = value_type(source, field_type=field_type)
    written = canonical_metric_text(parsed)
    if data_type is DataType.TIME:
        if source_type is not None and source_type not in _TIME_CAST_SOURCES:
            raise CastTypeError(
                summary=f"`{written}` casts a {source_type.value} value to a time of day.",
                suggestion="cast text ('HH:MM:SS'), a timestamp or a time of day.",
            )
        return source_type if source_type in (DataType.DATETIME, DataType.DATETIME_TZ, DataType.TIME) else None
    if source_type is not DataType.TIME:
        return None
    if data_type is not DataType.STRING:
        raise CastTypeError(
            summary=f"`{written}` casts a time of day (Time) to {parsed.type_text}.",
            suggestion="a time of day casts to TIME or to a character type; read its parts with hour(), minute() "
            "and second().",
        )
    return DataType.TIME


def _reject_placeholders(parsed: ParsedExpr, *, text: Optional[str] = None) -> None:
    """Raise ``UnresolvedPlaceholderError`` for the first unsubstituted ``{name}`` in ``parsed``."""
    names = placeholder_names(parsed)
    if names:
        raise UnresolvedPlaceholderError(name=names[0], expression=text or canonical_metric_text(parsed))


_OPERAND_LEFT_OP: Dict[str, TimePointOp] = {
    "==": "=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">=",
}
_NOT_IN: Final = "not in"
_MEMBERSHIP_OP: Dict[str, TimePointOp] = {"in": "in", _NOT_IN: _NOT_IN}


def _is_time_point_literal(node: ParsedExpr, *, units: Mapping[str, CustomGranularity]) -> TypeGuard[Literal]:
    return isinstance(node, Literal) and isinstance(node.value, str) and is_time_point(node.value, units=units)


def _time_point_comparison(
    parsed: Cmp, *, units: Mapping[str, CustomGranularity],
) -> Optional[Tuple[ParsedExpr, TimePointOp, str, bool]]:
    """``(operand, operand-left op, point, literal_on_left)`` when ``parsed`` compares a
    non-literal with a time-point string (or is a single-string ``in``), else ``None``."""
    left, right = parsed.left, parsed.right
    if parsed.op in _MEMBERSHIP_OP:
        if isinstance(right, Literal) and isinstance(right.value, str):
            return left, _MEMBERSHIP_OP[parsed.op], right.value, False
        return None
    op = _OPERAND_LEFT_OP.get(parsed.op)
    if op is None:
        return None
    if _is_time_point_literal(right, units=units) and isinstance(right.value, str) and not isinstance(left, Literal):
        return left, op, right.value, False
    if _is_time_point_literal(left, units=units) and isinstance(left.value, str) and not isinstance(right, Literal):
        return right, MIRRORED_TIME_POINT_OP[op], left.value, True
    return None


def _in_item(elt: Literal | TemporalLiteral | Placeholder, *, parsed: Cmp) -> LiteralKey:
    """One item of the ``IN`` list of ``parsed``; an unsubstituted ``{name}`` is refused."""
    if isinstance(elt, Placeholder):
        raise UnresolvedPlaceholderError(name=elt.name, expression=canonical_metric_text(parsed))
    if isinstance(elt, TemporalLiteral):
        return LiteralKey(value=_temporal_literal_value(elt))
    return LiteralKey(value=normalize_scalar(elt.value))


def _bind_in(
    parsed: Cmp,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    in_filter: bool,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    """Bind an ``IN`` / ``NOT IN`` predicate into an ``InKey``.

    LHS binds through the normal field-resolution path; RHS is a ``TupleLit``
    of ``Literal`` nodes, each bound to a ``LiteralKey`` after normalization. A
    ``BoundVariable`` RHS is one list beside a list LHS, else the whole list."""
    if isinstance(parsed.right, Placeholder):
        _reject_placeholders(parsed.right)
    ctx: Dict[str, Any] = {"scope": scope, "bundle": bundle, "in_filter": in_filter, "names": names,
                           "metric_ctx": metric_ctx}
    if isinstance(parsed.right, BoundVariable):
        listed = list_valued(_bind(parsed.left, **ctx), field_type=scope_field_type(scope=scope, bundle=bundle))
        rewritten = _variable_in(parsed, right=parsed.right, list_left=listed)
        if not isinstance(rewritten, Cmp) or rewritten.op not in _MEMBERSHIP_OP:
            return _bind(rewritten, **ctx)
        parsed = rewritten
    if not isinstance(parsed.right, TupleLit):
        # Defensive: the parser guarantees a TupleLit RHS for in / not in.
        raise ValueError(
            f"_bind_in: expected TupleLit on RHS of {parsed.op!r}, got "
            f"{type(parsed.right).__name__}."
        )
    field = _bind(parsed.left, **ctx)
    values = tuple(_in_item(elt, parsed=parsed) for elt in parsed.right.elements)
    # SQL three-valued logic makes NULL in the list a silent trap:
    # ``col NOT IN (a, NULL)`` is NULL for every row (zero rows returned).
    if any(v.value is None for v in values):
        raise ValueError(
            f"NULL is not allowed inside an {parsed.op!r} list: SQL compares "
            f"it by three-valued logic, so 'not in' with a NULL matches NO "
            f"rows at all. Test for null separately — e.g. "
            f"`col is null` / `col is not null` — combined with the "
            f"{parsed.op!r} over the non-null values."
        )
    return InKey(
        field=field,
        values=values,
        negated=(parsed.op == _NOT_IN),
    )


def _variable_in(parsed: Cmp, *, right: BoundVariable, list_left: bool) -> ParsedExpr:
    """``L IN ({v})`` over a list ``L`` is ``L = v``; over a scalar, ``v``'s values fill the whole list."""
    elements = tuple(_variable_literal(right.name, v) for v in right.values)
    if list_left:
        same = Cmp(op="==", left=parsed.left, right=ArrayLit(elements=elements) if right.listed else elements[0])
        return UnaryOp(op="not", operand=same) if parsed.op == _NOT_IN else same
    if not elements:
        raise ValueError(
            f"Variable '{right.name}' cannot be an empty list; 'IN ()' is invalid SQL. "
            f"For 'no filter' semantics, use a sentinel default."
        )
    return parsed.model_copy(update={"right": TupleLit(elements=elements)})


def _variable_literal(name: str, value: object) -> Literal:
    """One value of variable ``name`` as a literal (a string, number or boolean)."""
    scalar = normalize_scalar(value) if isinstance(value, (str, int, float, bool, Decimal)) else value
    if not isinstance(scalar, (str, Decimal, bool)):
        raise ValueError(f"Variable '{name}' must hold strings, numbers or booleans, got {type(value).__name__}.")
    return Literal(value=scalar)


def _name_suggestion(*, name: str, dataset: "SlayerDataset") -> str | None:
    """A ``Did you mean 'X'?`` clause over the dataset's fields + named metrics, hidden ones included."""
    known = sorted(
        {c.name for c in dataset.fields}
        | {m.name for m in dataset.metrics if m.name is not None}
    )
    return did_you_mean(name=name, candidates=known)


def _resolve_ref(
    name: str,
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
    quoted: bool = False,
) -> ValueKey:
    """Resolve a bare identifier against the scope (``slayer.core.names.match_name``).

    Resolution order: field → saved metric (bound inline as its formula)."""
    if is_anchored(scope):
        owner = _joined_metric_owner(name, scope=scope, bundle=bundle, quoted=quoted)
        if owner is not None:
            return _resolve_anchored((owner, name), scope=scope, bundle=bundle, metric_ctx=metric_ctx,
                                     quoted=(False, quoted))
        raise unknown_metric(name, datasets=_visible_datasets(scope=scope, bundle=bundle))

    if scope.population is None:
        raise UnknownReferenceError(
            name=name,
            scope_kind="DatasetScope",
            scope_summary=_NO_ANCHOR_SCOPE_SUMMARY,
            suggestion=None,
        )
    dataset = scope.population

    # A ``__``-bearing name is not special: it resolves like any other name.
    member = resolve_dataset_member(dataset=dataset, name=name, quoted=quoted)
    if isinstance(member, DatasetField):
        _check_evaluable(member, dataset=dataset)
        return _field_key(member, dataset=dataset, path=())

    # A saved metric resolves inline as its formula.
    if member is not None:
        return _resolve_saved_metric(
            metric=member, terminal_dataset=dataset, scope=scope, bundle=bundle,
            metric_ctx=metric_ctx, host_path=(),
        )
    raise UnknownReferenceError(
        name=name,
        scope_kind="DatasetScope",
        scope_summary=f"{_dataset_label(dataset, bundle=bundle)} fields: {[c.name for c in dataset.fields if not c.hidden]}",
        suggestion=_name_suggestion(name=name, dataset=dataset),
    )


def _joined_metric_owner(
    name: str, *, scope: DatasetScope, bundle: ResolvedSourceBundle, quoted: bool,
) -> Optional[str]:
    """The one alias of a joined population whose rows have metric ``name``; several are ambiguous."""
    host = scope.population
    if host is None or not host.joined_aliases:
        return None
    datasets = bundle.datasets_by_name
    owners = [
        alias for alias in host.joined_aliases
        if (rows := datasets.get(next(j.to for j in host.relationships if j.name == alias))) is not None
        and isinstance(peek_dataset_member(dataset=rows, name=name, quoted=quoted), DatasetMetric)
    ]
    if len(owners) > 1:
        raise AmbiguousReferenceError(name, owners, suggestion=f"Name the alias: {owners[0]}.{name}.")
    return owners[0] if owners else None


def _reads_own_fields(scope: DatasetScope) -> bool:
    """``alias.field`` reads the scope's own column: in a join's ``on``, and over an alias set's joint rows."""
    return scope.operands or (scope.population is not None and bool(scope.population.joint_members))


def _joined_field(parts: Tuple[str, ...], *, host: SlayerDataset,
                  quoted: Tuple[bool, ...]) -> Optional[FieldKey | FieldSqlKey]:
    """``alias.field`` of a joined relation or joint rows, its row identity included: their own column."""
    if not host.joined_aliases or len(parts) != 2:
        return None
    alias = match_name(name=parts[0], declared=host.joined_aliases, quoted=quoted[0])
    if alias is None:
        return None
    held = host.joined_columns[alias]
    own = {**held.fields, identity_token(held.fields): held.identity}
    found = match_name(name=parts[1], declared=own, quoted=quoted[1])
    field = host.get_field(own[found]) if found is not None else None
    return None if field is None else _field_key(field, dataset=host, path=())


def _field_key(field: DatasetField, *, dataset: SlayerDataset, path: KeyPath) -> FieldKey | FieldSqlKey:
    """``field`` of ``dataset`` (reached by ``path``) as a key: through its definition when it needs expanding (the
    path keeps the planner routing it), else its bare column."""
    if field.needs_expansion:
        return FieldSqlKey(path=path, dataset=dataset.name, field_name=field.name)
    return FieldKey(path=path, leaf=field.name, written=field.written)


def _check_evaluable(entity: "DatasetField | DatasetMetric", *, dataset: SlayerDataset) -> None:
    """Refuse reading a document entity SLayer loads but cannot evaluate yet, or a field lacking a variable's value."""
    if isinstance(entity, DatasetField) and entity.binding_error is not None:
        raise entity.binding_error
    if entity.load_warning is not None:
        kind = "Field" if isinstance(entity, DatasetField) else "Metric"
        raise UnevaluableEntityError(entity=f"{kind} '{dataset.spelling}.{entity.name}'", reason=entity.load_warning)


def _visible_datasets(*, scope: DatasetScope, bundle: ResolvedSourceBundle) -> List[SlayerDataset]:
    """The datasets a bare name's suggestions may name: the bundle's, the reading dataset included."""
    found = dict(bundle.datasets_by_name)
    if scope.population is not None:
        found.setdefault(scope.population.name, scope.population)
    return [d for d in found.values() if d.name != TIME_SPINE_DATASET]


def _anchor_of(parts: Tuple[str, ...], *, scope: DatasetScope, bundle: ResolvedSourceBundle,
               quoted: Tuple[bool, ...]) -> SlayerDataset:
    """The dataset a query reference ``parts`` is anchored at."""
    host = scope.population
    assert host is not None
    datasets = bundle.datasets_by_name
    anchor = find_anchor(parts[0], quoted=quoted[0], reader=host, datasets_by_name=datasets)
    if anchor is None:
        raise edge_first_refusal(parts, datasets_by_name={**datasets, host.name: host}) or unknown_dataset(parts)
    return anchor


def _anchored_parts(
    parts: Tuple[str, ...], *, scope: DatasetScope, bundle: ResolvedSourceBundle, quoted: Tuple[bool, ...],
) -> Tuple[KeyPath, Tuple[str, ...], Tuple[bool, ...]]:
    """``(route, rest, flags)``: the reading dataset's canonical route to ``parts``' anchor, then the written rest and
    its quoting."""
    host = scope.population
    assert host is not None
    datasets = bundle.datasets_by_name
    anchor = _anchor_of(parts, scope=scope, bundle=bundle, quoted=quoted)
    reached = anchor_route(reader=host, anchor=anchor, datasets_by_name=datasets, rest=parts[1:])
    if anchor.name != host.name:
        _announce_changed_reference(parts, host=host, anchor=anchor, route=reached.route, datasets=datasets,
                                    quoted=quoted[0])
    return tuple(reached.route), tuple(parts[1:]), tuple(quoted[1:])


def _unrouted_reference(
    parts: Tuple[str, ...], *, anchor: SlayerDataset, error: UnresolvableDimensionRelationshipError,
    bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx, quoted: Tuple[bool, ...],
) -> Optional[ValueKey]:
    """A reference the host reaches by more than one path, read from its anchor's frame, its routing error recorded
    (``deferring_routes``); ``None`` outside an inferred stage's bind or for anything but a field."""
    pending = _unrouted.get()
    if pending is None or anchor.name == TIME_SPINE_DATASET:
        return None
    key = _resolve_anchored(parts, scope=DatasetScope(population=anchor, anchored=True),
                            bundle=bundle.rerooted(anchor), metric_ctx=metric_ctx, quoted=quoted)
    if not isinstance(key, (FieldKey, FieldSqlKey)) or key.anchor is not None:
        return None
    framed = key.model_copy(update={"path": (anchor_token(anchor.name), *key.path), "anchor": (anchor.name, *key.path)})
    pending.setdefault(framed, error)
    return framed


def _deferred_or_raised(
    parts: Tuple[str, ...], *, error: UnresolvableDimensionRelationshipError, scope: DatasetScope,
    bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx, quoted: Tuple[bool, ...],
) -> ValueKey:
    """``error``'s reference deferred to its anchor's frame (``_unrouted_reference``), else ``error`` raised."""
    deferred = _unrouted_reference(parts, anchor=_anchor_of(parts, scope=scope, bundle=bundle, quoted=quoted),
                                   error=error, bundle=bundle, metric_ctx=metric_ctx, quoted=quoted)
    if deferred is None:
        raise error
    return deferred


def _with_anchor(key: ValueKey, *, anchor: SlayerDataset, rest: KeyPath, host: SlayerDataset) -> ValueKey:
    """A query reference keyed by its anchor and canonical route when the reading dataset is not its anchor
    (Principle 1)."""
    if anchor.name == host.name or is_spine(anchor) or not isinstance(key, (FieldKey, FieldSqlKey)):
        return key
    return key.model_copy(update={"anchor": (anchor.name, *rest)})


def _anchored_saved_metric(
    parts: Tuple[str, ...], *, scope: DatasetScope, bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx, quoted: Tuple[bool, ...],
) -> Optional[ValueKey]:
    """A query reference naming a saved metric off the reading dataset, bound from its declaring dataset: the reader's
    route to it is asked only for what is not an aggregation's interior."""
    host = scope.population
    assert host is not None
    if len(parts) < 2:
        return None
    datasets = {**bundle.datasets_by_name, host.name: host}
    anchor = _anchor_of(parts, scope=scope, bundle=bundle, quoted=quoted)
    observe_read(anchor.name)
    try:
        walked = walk_terminal(root=anchor, path=parts[1:-1], datasets_by_name=datasets, quoted=quoted[1:-1],
                               judge_revisits=False)
    except SlayerError:
        return None
    if walked is None:
        return None
    terminal = walked[0]
    if terminal.name == host.name and anchor.name == host.name:
        return None
    metric = peek_dataset_member(dataset=terminal, name=parts[-1], quoted=quoted[-1])
    if not isinstance(metric, DatasetMetric):
        return None

    def host_path() -> KeyPath:
        route, rest, flags = _anchored_parts(parts, scope=scope, bundle=bundle, quoted=quoted)
        return _walk_relationship_chain(
            via=route, hop_path=rest[:-1], host=host, bundle=bundle, parts=parts, leaf=rest[-1], quoted=flags,
            routes_short_form=False, judge_revisits=False,
        )[1]

    return _resolve_saved_metric(
        metric=metric, terminal_dataset=terminal, scope=scope, bundle=bundle, metric_ctx=metric_ctx,
        host_path=host_path, written_from_host=anchor.name == host.name or anchor.alias_key is not None,
    )


def _announce_changed_reference(
    parts: Tuple[str, ...], *, host: SlayerDataset, anchor: SlayerDataset, route: KeyPath,
    datasets: Dict[str, SlayerDataset], quoted: bool,
) -> None:
    """Record the notice of a dataset-first reference whose direct relationship from ``host`` is not its path."""
    records = _bind_records.get()
    if records is None:
        return
    try:
        direct = resolve_hop(current=host, token=parts[0], datasets_by_name={**datasets, host.name: host},
                             quoted=quoted)
    except AmbiguousRelationshipPathError:
        return
    if direct is None or direct.to != anchor.name or route == (canonical_token(direct),):
        return
    reference = ".".join(parts)
    path = " → ".join((host.spelling, *map(display_token, route)))
    spelling = ".".join((host.spelling, display_token(canonical_token(direct)), *parts[1:]))
    message = scheduled_notice(
        f"`{reference}` reads {anchor.spelling!r} along {path}, its only to-one path; before 2.0 it read the direct "
        f"relationship, which `{spelling}` names.",
        removal="3.0",
    )
    records.notices.setdefault(("changed_reference", message), ChangedReferenceWarning(
        reference=reference, path=path, spelling=spelling, message=message,
    ))


def _dataset_label(dataset: SlayerDataset, *, bundle: ResolvedSourceBundle) -> str:
    """How messages name ``dataset``: a stage by its user spelling, else the dataset."""
    display = bundle.stage_displays.get(dataset.name)
    return display.label if display is not None else f"dataset {dataset.spelling!r}"


def _walk_relationship_chain(
    *,
    hop_path: KeyPath,
    host,
    bundle: ResolvedSourceBundle,
    parts: Tuple[str, ...],
    leaf: str,
    original_parts: Optional[Tuple[str, ...]] = None,
    quoted: Tuple[bool, ...] = (),
    original_quoted: Tuple[bool, ...] = (),
    routes_short_form: bool = True,
    anchor: Optional[str] = None,
    via: KeyPath = (),
    judge_revisits: bool,
):
    """Walk ``hop_path`` relationship hops from ``host``, after its canonical route ``via``, through the shared
    bidirectional walker; returns ``(terminal_dataset, canonical effective_hop_path)``. Each token
    resolves as an edge name then a neighbour dataset, in either orientation; ``judge_revisits`` refuses a revisit
    (a definition's frame), else the path is taken as written (a query's).

    When a token resolves to no incident edge, a bare ``Target`` short form
    (``len(hop_path) == 1``) auto-routes to its full datasource-scoped path
    — the effective path is the routed one; a ``len >= 2`` chain is a
    broken chain, rejected (never silently repaired) with a short-form suggestion
    when the target is uniquely routable. ``AmbiguousRelationshipPathError`` from a
    parallel-pair hop propagates untouched; an edge that resolves onto a target
    absent from the bundle stays ``UnknownReferenceError``. A failed walk whose
    remaining tokens spell a flat field raises the flat-spelling refusal instead.
    ``parts`` is the full dotted ref, for error messages; ``quoted`` flags each of
    its segments; ``original_parts`` (pre-self-prefix-strip, defaulting to
    ``parts``) spells the reference in full, ``original_quoted`` flagging its segments; ``anchor`` is an anchored
    reference's written anchor."""
    datasets_by_name = bundle.datasets_by_name
    datasets_by_name.setdefault(host.name, host)
    spelled = parts if original_parts is None else original_parts
    hop_quoted = quoted[:len(hop_path)]
    written = tuple(
        _quoted_segment(t, quoted=q) for t, q in zip(spelled[:len(spelled) - len(parts)], original_quoted)
    )
    refusal = partial(
        _flat_spelling_refusal, host=host, via=via, hop_path=hop_path, leaf=leaf, spelled=spelled,
        written=written, quoted=quoted, datasets_by_name=datasets_by_name, anchor=anchor, judge_revisits=judge_revisits,
    )
    try:
        walked = walk_terminal(root=host, path=hop_path, via=via, datasets_by_name=datasets_by_name, quoted=hop_quoted,
                               judge_revisits=judge_revisits)
    except CircularRelationshipPathError as e:
        raise refusal() or CircularRelationshipPathError(
            reference=".".join(spelled), root_dataset=host.spelling,
            revisited=_dataset_spelling(e.revisited, datasets_by_name=datasets_by_name), hop=e.hop,
            via=_dataset_spelling(e.via, datasets_by_name=datasets_by_name),
        ) from None
    if walked is not None:
        return walked
    miss = walk_miss(root=host, path=hop_path, via=via, datasets_by_name=datasets_by_name, quoted=hop_quoted,
                     judge_revisits=judge_revisits)
    assert miss is not None
    if miss.kind == "unloaded":
        assert miss.target is not None
        match_name(name=miss.target, declared=datasets_by_name, quoted=False)  # raises when several match by case
        raise _target_not_in_bundle(parts=parts, target=miss.target)
    broken = len(via) + len(hop_path) != 1 or not routes_short_form
    flat = refusal() if broken else None
    if flat is not None:
        raise flat
    _reject_opaque_elements(
        host=host, via=via, hop_path=hop_path, index=miss.index, parts=parts, datasets_by_name=datasets_by_name,
        quoted=hop_quoted, judge_revisits=judge_revisits,
    )
    if broken:
        raise _broken_chain_error(
            host=host, via=via, hop_path=hop_path, leaf=leaf, parts=parts, miss=miss, datasets_by_name=datasets_by_name,
            quoted=hop_quoted, judge_revisits=judge_revisits,
        )
    try:
        return _route_edgeless_hop(
            host=host, hop=display_token(miss.token), leaf=leaf, parts=parts,
            datasets_by_name=datasets_by_name, quoted=bool(hop_quoted) and hop_quoted[0],
        )
    except UnresolvableDimensionRelationshipError:
        flat = refusal()
        if flat is not None:
            raise flat from None
        raise


def _dataset_spelling(name: str, *, datasets_by_name: Dict[str, SlayerDataset]) -> str:
    dataset = datasets_by_name.get(name)
    return name if dataset is None else dataset.spelling


def _quoted_segment(name: str, *, quoted: bool) -> str:
    return f'"{name}"' if quoted else name


def _walk_prefix(
    *, host: SlayerDataset, via: KeyPath, hop_path: KeyPath, k: int,
    datasets_by_name: Dict[str, SlayerDataset], quoted: Tuple[bool, ...], judge_revisits: bool,
) -> Optional[Tuple[SlayerDataset, KeyPath]]:
    """:func:`walk_terminal` of the first ``k`` hops of the route ``via`` then ``hop_path``."""
    n = min(k, len(via))
    return walk_terminal(root=host, via=via[:n], path=hop_path[:k - n], datasets_by_name=datasets_by_name,
                         quoted=quoted[:k - n], judge_revisits=judge_revisits)


def _flat_spelling_refusal(
    *,
    host: SlayerDataset,
    hop_path: KeyPath,
    leaf: str,
    spelled: Tuple[str, ...],
    written: Tuple[str, ...],
    quoted: Tuple[bool, ...],
    datasets_by_name: Dict[str, SlayerDataset],
    judge_revisits: bool,
    anchor: Optional[str] = None,
    via: KeyPath = (),
) -> Optional[UnknownReferenceError]:
    """The refusal of a failed walk whose remaining tokens, joined with ``__``, name a field of a dataset on its walked
    prefix (nearest the root first); ``written`` is the dropped root qualifier, if any; ``anchor`` is an anchored
    reference's written anchor, reached by the route ``via``, which the hint spells as written."""
    full = (*via, *hop_path)
    flags = (*(False for _ in via), *quoted)
    tokens = (*full, leaf)
    for k in range(len(full)):
        try:
            walked = _walk_prefix(host=host, via=via, hop_path=hop_path, k=k, datasets_by_name=datasets_by_name,
                                  quoted=quoted, judge_revisits=judge_revisits)
        except CircularRelationshipPathError:
            return None
        if walked is None:
            return None
        dataset = walked[0]
        exact = any(flags[k:])
        rest = tokens[k:]
        names = [t for t in rest if isinstance(t, str)]
        col = peek_dataset_field(dataset=dataset, name="__".join(names), quoted=exact) if len(names) == len(rest) \
            else None
        if col is not None:
            segments = tuple(_quoted_segment(display_token(t), quoted=q) for t, q in zip(full[:k], flags))
            prefix = _flat_prefix(segments, written=written, anchor=anchor, depth=k, via_len=len(via),
                                  dataset=dataset)
            return _flattened_field_refusal(dataset=dataset, field=col.name, spelled=spelled,
                                            flat=".".join((*prefix, _quoted_segment(col.name, quoted=exact))))
    return None


def _flat_prefix(segments: Tuple[str, ...], *, written: Tuple[str, ...], anchor: Optional[str], depth: int,
                 via_len: int, dataset: SlayerDataset) -> Tuple[str, ...]:
    """The hint's qualifier of a flat name found on ``dataset`` ``depth`` hops in, those hops spelled ``segments``."""
    if anchor is None:
        return (*written, *segments)
    return (anchor, *segments[via_len:]) if depth >= via_len else (spelled_name(dataset.spelling),)


def _flattened_field_refusal(*, dataset: SlayerDataset, field: str, spelled: Tuple[str, ...], flat: str,
                             ) -> UnknownReferenceError:
    reference = ".".join(spelled)
    return UnknownReferenceError(
        name=reference, scope_kind="DatasetScope",
        scope_summary=f"dataset {dataset.spelling!r} fields: {[c.name for c in dataset.fields]}",
        suggestion=f"{reference!r} spells the flattened field {field!r}; read it by its flat name {flat!r}.",
    )


def _reject_opaque_elements(
    *, host: SlayerDataset, via: KeyPath, hop_path: KeyPath, index: int, parts: Tuple[str, ...],
    datasets_by_name: Dict[str, SlayerDataset], quoted: Tuple[bool, ...], judge_revisits: bool,
) -> None:
    """A hop (``index`` into ``via`` then ``hop_path``) naming a list of opaque elements: they have no element access."""
    walked = _walk_prefix(host=host, via=via, hop_path=hop_path, k=index, datasets_by_name=datasets_by_name,
                          quoted=quoted, judge_revisits=judge_revisits)
    flags = (*(False for _ in via), *quoted)
    hop_quoted = index < len(flags) and flags[index]
    token = (*via, *hop_path)[index]
    field = (walked[0].get_field(token, quoted=hop_quoted)
             if walked is not None and isinstance(token, str) else None)
    if field is not None and field.datatype is DataType.ARRAY:
        raise UnknownReferenceError(
            name=".".join(parts), scope_kind="DatasetScope",
            scope_summary=f"list field {field.name!r} holds opaque (Opaque) elements, which have no element access",
            suggestion=(
                "Declare the field's element_type to reach its elements; on the list itself, "
                "count() counts non-NULL lists (not elements) and IS NULL tests for a missing list."
            ),
        )


def _route_edgeless_hop(
    *,
    host: SlayerDataset,
    hop: str,
    leaf: str,
    parts: Tuple[str, ...],
    datasets_by_name: Dict[str, SlayerDataset],
    quoted: bool = False,
) -> Tuple[SlayerDataset, KeyPath]:
    """A single-hop short form with no incident edge auto-routes to its datasource-scoped path."""
    found = match_name(name=hop, declared=datasets_by_name, quoted=quoted)
    if found is None and quoted:
        raise _target_not_in_bundle(parts=parts, target=hop)
    hop = found or hop
    route = dimension_routing.route_dotted_target(
        root=host, target_dataset=hop, leaf=leaf, datasets_by_name=datasets_by_name,
    )
    terminal = datasets_by_name.get(hop)
    if terminal is None:
        raise _target_not_in_bundle(parts=parts, target=hop)
    chain = walk(root=host, path=(), via=tuple(route), datasets_by_name=datasets_by_name, judge_revisits=False)
    assert chain is not None  # a safe route walks by construction
    return terminal, canonical_path(chain)


def _target_not_in_bundle(*, parts: Tuple[str, ...], target: str) -> UnknownReferenceError:
    return UnknownReferenceError(
        name=".".join(parts), scope_kind="DatasetScope",
        scope_summary=f"target {target!r} not in source bundle", suggestion=None,
    )


def _broken_chain_error(
    *,
    host: SlayerDataset,
    via: KeyPath,
    hop_path: KeyPath,
    leaf: str,
    parts: Tuple[str, ...],
    miss: WalkMiss,
    datasets_by_name: Dict[str, SlayerDataset],
    quoted: Tuple[bool, ...],
    judge_revisits: bool,
) -> UnresolvableDimensionRelationshipError:
    """A multi-hop dotted chain (the route ``via`` then ``hop_path``) with an unresolvable hop — rejected, never
    auto-repaired. Names the dataset the hop leaves and its fields; suggests the short form ``Target.leaf`` when its
    target (its last hop) is itself uniquely routable."""
    full = (*via, *hop_path)
    target = display_token(full[-1])
    routable = dimension_routing.short_form_route_or_none(
        root=host, target_dataset=target, datasets_by_name=datasets_by_name,
    )
    left = _walk_prefix(host=host, via=via, hop_path=hop_path, k=miss.index, datasets_by_name=datasets_by_name,
                        quoted=quoted, judge_revisits=judge_revisits)
    assert left is not None  # the walk reached the failing hop
    root, chain = host.spelling, full
    if host.joined_aliases and miss.index >= 1:
        # A path past an alias starts at the alias, as the query wrote it.
        first = _walk_prefix(host=host, via=via, hop_path=hop_path, k=1, datasets_by_name=datasets_by_name,
                             quoted=quoted, judge_revisits=judge_revisits)
        if first is not None and first[0].alias_key is not None:
            root, chain = first[0].spelling, full[1:]
    return UnresolvableDimensionRelationshipError(
        reference=".".join(parts),
        root_dataset=root,
        reason=(
            f"'{'.'.join(map(display_token, chain))}' is not a valid relationship chain: hop "
            f"{display_token(miss.token)!r} does not resolve from dataset "
            f"{left[0].spelling!r}, whose fields are {[c.name for c in left[0].fields]}."
        ),
        suggested_path=f"{target}.{leaf}" if routable is not None else None,
    )


def _source_column_key(
    parts: Tuple[str, ...], *, scope: DatasetScope, quoted: Tuple[bool, ...],
) -> FieldSqlKey | None:
    """The key of the runtime reader ``source.column`` names on the scope's population, else ``None``."""
    if scope.population is None or len(parts) != 2:
        return None
    reader = source_reader(scope.population, qualifier=parts[0], column=parts[1], quoted=quoted[1:2] == (True,))
    return None if reader is None else FieldSqlKey(path=(), dataset=scope.population.name, field_name=reader.name)


def _resolve_dotted(
    parts: Tuple[str, ...],
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
    quoted: Tuple[bool, ...] = (),
) -> ValueKey:
    """Resolve a dotted ref against the scope; ``quoted`` flags each double-quoted segment, matched exactly.

    Resolution order: the ``source`` qualifier's source column → root qualifier dropped → relationship walk → leaf
    field → saved metric (re-anchored into host coords). An anchored scope reads the first segment as the reference's
    anchor instead (``queries/references``)."""
    original_parts = parts
    original_quoted = tuple(quoted[:len(parts)]) + (False,) * max(0, len(parts) - len(quoted))
    if is_anchored(scope):
        return _resolve_anchored(parts, scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=original_quoted)
    source_key = _source_column_key(parts, scope=scope, quoted=original_quoted)
    if source_key is not None:
        return source_key
    parts = drop_root_qualifier(parts, root_spelling(scope), quoted=original_quoted)
    quoted = original_quoted[len(original_parts) - len(parts):]

    if len(parts) == 1:
        return _resolve_ref(parts[0], scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=quoted[0])

    if scope.population is None:
        raise UnknownReferenceError(
            name=".".join(parts),
            scope_kind="DatasetScope",
            scope_summary=_NO_ANCHOR_SCOPE_SUMMARY,
            suggestion=None,
        )

    host = scope.population

    # parts[:-1] are relationship targets; parts[-1] is the leaf field.
    hop_path = parts[:-1]
    leaf = parts[-1]
    current, effective_hop_path = _walk_relationship_chain(
        hop_path=hop_path, host=host, bundle=bundle, parts=parts, leaf=leaf,
        original_parts=original_parts, quoted=quoted, original_quoted=original_quoted, judge_revisits=True,
    )

    return _resolve_terminal_leaf(
        current=current, leaf=leaf, hop_path=effective_hop_path,
        original_parts=original_parts, scope=scope, bundle=bundle,
        metric_ctx=metric_ctx, quoted=quoted[-1],
    )


def _resolve_anchored(
    parts: Tuple[str, ...],
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
    quoted: Tuple[bool, ...],
) -> ValueKey:
    """A query's dotted reference, anchored at its first segment."""
    if scope.population is None:
        raise UnknownReferenceError(
            name=".".join(parts), scope_kind="DatasetScope", scope_summary=_NO_ANCHOR_SCOPE_SUMMARY, suggestion=None,
        )
    host = scope.population
    try:
        metric = _anchored_saved_metric(parts, scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=quoted)
    except UnresolvableDimensionRelationshipError as error:
        return _deferred_or_raised(parts, error=error, scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=quoted)
    if metric is not None:
        return metric
    own = _joined_field(parts, host=host, quoted=quoted) if _reads_own_fields(scope) else None
    if own is not None:
        return own
    anchor = _anchor_of(parts, scope=scope, bundle=bundle, quoted=quoted)
    try:
        route, rest, flags = _anchored_parts(parts, scope=scope, bundle=bundle, quoted=quoted)
    except UnresolvableDimensionRelationshipError as error:
        return _deferred_or_raised(parts, error=error, scope=scope, bundle=bundle, metric_ctx=metric_ctx, quoted=quoted)
    leaf = rest[-1]
    if not route and len(rest) == 1:
        return _resolve_terminal_leaf(
            current=host, leaf=leaf, hop_path=(), original_parts=parts, scope=scope, bundle=bundle,
            metric_ctx=metric_ctx, quoted=flags[-1],
        )
    current, effective_hop_path = _walk_relationship_chain(
        via=route, hop_path=rest[:-1], host=host, bundle=bundle, parts=parts, leaf=leaf, quoted=flags,
        routes_short_form=False, anchor=_quoted_segment(parts[0], quoted=quoted[0]), judge_revisits=False,
    )
    if is_spine(current) and len(effective_hop_path) > len(route):  # hops after the anchor's route reach the spine
        raise UnresolvableDimensionRelationshipError(
            reference=".".join(parts), root_dataset=host.spelling,
            reason=f"a route never crosses {TIME_SPINE_DATASET!r}, which is read only as an anchor.",
            suggested_path=f"{TIME_SPINE_DATASET}.{leaf}",
        )
    key = _resolve_terminal_leaf(
        current=current, leaf=leaf, hop_path=effective_hop_path, original_parts=parts, scope=scope,
        bundle=bundle, metric_ctx=metric_ctx, quoted=flags[-1],
    )
    if isinstance(key, (FieldKey, FieldSqlKey)) and not _IN_AGGREGATION_SOURCE.get():
        _announce_returning_reference(parts, quoted=quoted, host=host, route=route, path=tuple(effective_hop_path),
                                      datasets=bundle.datasets_by_name)
    return _with_anchor(key, anchor=anchor, rest=tuple(effective_hop_path[len(route):]), host=host)


def _announce_returning_reference(
    parts: Tuple[str, ...], *, quoted: Tuple[bool, ...], host: SlayerDataset, route: KeyPath, path: KeyPath,
    datasets: Dict[str, SlayerDataset],
) -> None:
    """Record the notice of a field reference whose full ``path`` from ``host`` (its anchor's ``route``, then the
    written hops) crosses a relationship and straight back over it."""
    records = _bind_records.get()
    if records is None or len(path) != len(route) + len(parts) - 2:
        return
    chain = follow(root=host, path=path, datasets_by_name={**datasets, host.name: host}) or []
    turn = next((i for i in range(len(chain) - 1) if returns_over(chain[i], chain[i + 1])), None)
    if turn is None or turn < len(route) - 1:
        return
    hops = tuple(_quoted_segment(t, quoted=q) for t, q in zip(parts[1:-1], quoted[1:-1]))
    leaf = _quoted_segment(parts[-1], quoted=quoted[-1])
    start = _dataset_spelling(chain[turn].source_dataset, datasets_by_name=datasets)
    if turn < len(route):  # the pair joins the anchor's route to the written hops
        segments = (spelled_name(start), *hops[1:], leaf)
    else:
        k = turn - len(route)
        segments = (_quoted_segment(parts[0], quoted=quoted[0]), *hops[:k], *hops[k + 2:], leaf)
    reference = ".".join(parts)
    spelling = ".".join(segments)
    other = _dataset_spelling(chain[turn].to, datasets_by_name=datasets)
    records.notices.setdefault(("returning_reference", reference), ReturningReferenceWarning(
        reference=reference, from_dataset=start, to_dataset=other, spelling=spelling,
        message=f"`{reference}` goes from {start!r} to {other!r} and back over the same relationship; `{spelling}` "
                f"reads the {start!r} row it started from.",
    ))


def _resolve_terminal_leaf(
    *,
    current: SlayerDataset,
    leaf: str,
    hop_path: KeyPath,
    original_parts: Tuple[str, ...],
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
    quoted: bool = False,
) -> ValueKey:
    """Resolve ``leaf`` on terminal dataset ``current``: field (plain or derived)
    → saved metric (re-anchored into host coords) → unresolved error."""
    member = resolve_dataset_member(dataset=current, name=leaf, quoted=quoted)
    if isinstance(member, DatasetField) and member.name in current.shadowed_metrics:
        raise NameCollisionError(
            summary=f"{'.'.join(original_parts)!r} names both a column of {current.spelling!r} and a metric its "
                    f"population carries",
            suggestion="Alias the stage's column under another name.",
        )
    if isinstance(member, DatasetField):
        _check_evaluable(member, dataset=current)
        return _field_key(member, dataset=current, path=tuple(hop_path))
    if member is not None:
        return _resolve_saved_metric(
            metric=member, terminal_dataset=current, scope=scope, bundle=bundle,
            metric_ctx=metric_ctx,
            host_path=tuple(hop_path),
        )
    raise _unresolved_dotted_error(parts=original_parts, terminal_dataset=current, bundle=bundle)


def _qualified(parsed: Any, *, stage: str) -> Any:
    """``parsed``, a metric a stage carries, as its reader reads it: each reference qualified by the stage."""
    if isinstance(parsed, Ref):
        return DottedRef(parts=(stage, parsed.name), quoted_parts=(False, parsed.quoted))
    if isinstance(parsed, StarSource):
        return DottedRef(parts=(stage, "*"))
    if isinstance(parsed, tuple):
        return tuple(_qualified(n, stage=stage) for n in parsed)
    if isinstance(parsed, BaseModel):
        return parsed.model_copy(update={f: _qualified(getattr(parsed, f), stage=stage) for f in type(parsed).model_fields})
    return parsed


def _present_only(bound: ValueKey, *, presence: str) -> ValueKey:
    """``bound``, a metric a restricted stage carries, each aggregate counting only the rows associated with the
    stage's rows: each marked present by ``presence`` (semantics Axiom 14)."""
    present = present_rows(presence)
    mapping: Dict[ValueKey, ValueKey] = {
        k: k.model_copy(update={"filter": present if k.filter is None else ArithmeticKey(
            op="and", operands=(k.filter, present))})
        for k in walk_value_keys(bound) if isinstance(k, AggregateKey)}
    return substitute_value_keys(bound, mapping) if mapping else bound


def _unresolved_dotted_error(
    *, parts: Tuple[str, ...], terminal_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
) -> UnknownReferenceError:
    """Error: a dotted leaf matching neither field nor saved metric; names
    both namespaces and offers close matches."""
    dotted = ".".join(parts)
    fields = [c.name for c in terminal_dataset.fields if not c.hidden]
    metrics = [m.name for m in terminal_dataset.metrics if m.name and not m.hidden]
    # A list child's identity is minted: name it by the list path the user wrote.
    label = ".".join(parts[:-1]) if terminal_dataset.list_of is not None else terminal_dataset.spelling
    detail = (
        f"{dotted!r} is neither a field nor a saved metric on "
        f"{label!r}. Fields: {fields}; saved metrics: {metrics}."
    )
    match = _name_suggestion(name=parts[-1], dataset=terminal_dataset)
    if match:
        detail = f"{detail} {match}"
    return UnknownReferenceError(
        name=dotted,
        scope_kind="DatasetScope",
        scope_summary=(f"dataset {label!r}" if terminal_dataset.list_of is not None
                       else _dataset_label(terminal_dataset, bundle=bundle)),
        suggestion=detail,
    )


def _rerooted_bundle(
    *, bundle: ResolvedSourceBundle, target: SlayerDataset,
) -> ResolvedSourceBundle:
    """A copy of ``bundle`` re-rooted at ``target`` (same referenced datasets), so
    a metric expression binds its filters / gates against the owning dataset."""
    others = [m for m in bundle.referenced_datasets if m.name != target.name]
    return bundle.model_copy(update={
        "population": target,
        "referenced_datasets": [target] + others,
    })


def _metric_descent(metric: DatasetMetric, *, terminal_dataset: SlayerDataset,
                    metric_ctx: MetricResolutionCtx) -> MetricResolutionCtx:
    """``metric_ctx`` one saved ``metric`` deeper, refusing a metric that cannot bind, a cycle or too deep a chain."""
    _check_evaluable(metric, dataset=terminal_dataset)
    if metric.binding_error is not None:
        raise metric.binding_error
    assert metric.name is not None  # a saved metric is named
    distinct = distinct_source_agg(portable_text(metric.expression))
    if distinct is not None:
        raise AggArgumentError(expression=f"Metric {metric.name!r}: AGG(DISTINCT source.{distinct})",
                               reason="AGG takes no DISTINCT; a measure is read only as AGG(source.<measure>)")
    step = (terminal_dataset.name, metric.name)
    if step in metric_ctx.chain:
        raise MetricCycleError(
            chain=_fmt_metric_chain(metric_ctx.chain + (step,)),
        )
    child = metric_ctx.descend(dataset=terminal_dataset.name, metric=metric.name)
    if len(child.chain) > metric_ctx.depth_limit:
        raise MetricRecursionLimitError(
            chain=_fmt_metric_chain(child.chain), limit=metric_ctx.depth_limit,
        )
    return child


def _note_saved_metric_read(metric: DatasetMetric, *, dataset: str, written: bool) -> None:
    """Record a read of the saved ``metric`` of ``dataset``, ``written`` when the reference itself names it."""
    assert metric.name is not None  # a saved metric is named
    reading = _read_saved_metric.get()
    if reading is not None and written:
        reading.append(True)
    records = _bind_records.get()
    if records is not None:
        records.metrics[(dataset, metric.name)] = None
    record_metric_read(metric)


def _resolve_saved_metric(
    *,
    metric: DatasetMetric,
    terminal_dataset: SlayerDataset,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    metric_ctx: MetricResolutionCtx,
    host_path: KeyPath | Callable[[], KeyPath],
    written_from_host: bool = True,
) -> ValueKey:
    """Resolve a saved ``DatasetMetric`` into a bound ``ValueKey``, in any position. ``host_path``
    is the host→terminal relationship path (``()`` for bare/local), the reference's own written one when
    ``written_from_host``; a cross-dataset metric binds against the target, its aggregations read from it (semantics
    Axiom 2.6), any other reference through ``host_path``."""
    child = _metric_descent(metric, terminal_dataset=terminal_dataset, metric_ctx=metric_ctx)
    assert metric.name is not None  # a saved metric is named
    _note_saved_metric_read(metric=metric, dataset=terminal_dataset.name, written=not metric_ctx.chain)
    parsed = parse_bound_expr(metric.text, metric.bound_variables)
    _reject_placeholders(parsed, text=metric.text)
    presence = terminal_dataset.presence if terminal_dataset.counts_present_rows(metric.name) else None
    stored = presence is None and metric.name not in terminal_dataset.query_local_names
    if presence is not None:
        # Read as the query reads its stage, anchored as written.
        parsed = _qualified(parsed, stage=terminal_dataset.spelling)
    elif stored:
        # A stored definition never sees a query's extensions.
        bundle = bundle.definition_view()
        terminal_dataset = terminal_dataset.definition_view()
        if scope.population is not None:
            scope = DatasetScope(population=scope.population.definition_view())
    elif scope.anchored:
        scope = DatasetScope(population=scope.population)
    if host_path == ():
        # Bare/local: metric lives on the host; bind inline at this scope.
        bound = _bind(parsed, scope=scope, bundle=bundle, in_filter=False, metric_ctx=child)
        bound = _stored_literals(bound) if stored else bound
        return bound if presence is None else _present_only(bound, presence=presence)
    # Cross-dataset: bind against the target, then read it from the host.
    target_scope = DatasetScope(population=terminal_dataset)
    target_bundle = _rerooted_bundle(bundle=bundle, target=terminal_dataset)
    bound = _bind(
        parsed, scope=target_scope, bundle=target_bundle, in_filter=False,
        metric_ctx=child,
    )
    return _read_from_host(
        _stored_literals(bound) if stored else bound, frame=terminal_dataset.name, host=scope.population,
        bundle=bundle, host_path=host_path, written_from_host=written_from_host,
    )


def _read_from_host(
    bound: ValueKey,
    *,
    frame: str,
    host: Optional[SlayerDataset],
    bundle: ResolvedSourceBundle,
    host_path: KeyPath | Callable[[], KeyPath],
    written_from_host: bool,
) -> ValueKey:
    """``bound``, bound against the dataset ``frame``, as ``host`` reads it along ``host_path``."""
    route = host_path if callable(host_path) else (lambda: cast(Tuple[str, ...], host_path))
    if written_from_host and host is not None and (host.joined_aliases or host.carried_aliases) and alias_behind(
            (host, route()), datasets_by_name={**bundle.datasets_by_name, host.name: host}):
        # Past an alias, read back along the written path as the same aggregation written by hand is (Axiom 16).
        return prepend_value_key(bound, host_path=route())
    return compose_frame(bound, frame=frame, host_path=route)


def _stored_literals(key: ValueKey) -> ValueKey:
    """``key`` with each literal (and time-point text) marked as a stored definition's."""
    if isinstance(key, (LiteralKey, TimePointCmpKey)) and not key.stored:
        key = key.model_copy(update={"stored": True})
    return key if isinstance(key, LiteralKey) else cast(ValueKey, key.map_children(_stored_literals))


def _resolve_dotted_star(
    parts: Tuple[str, ...],
    *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    quoted: Tuple[bool, ...],
) -> StarKey:
    """Resolve a dotted star (``customers.*``) to a ``StarKey`` whose ``path`` is
    the validated hop chain (empty path = local star)."""
    assert parts and parts[-1] == "*"
    if is_anchored(scope):
        return _resolve_anchored_star(parts, scope=scope, bundle=bundle, quoted=quoted)
    original_parts = parts
    parts = drop_root_qualifier(parts, root_spelling(scope), quoted=quoted)
    quoted = quoted[len(original_parts) - len(parts):]
    if parts == ("*",):
        return StarKey()
    host = scope.population
    if host is None:
        raise UnknownReferenceError(
            name=".".join(parts),
            scope_kind="DatasetScope",
            scope_summary=_NO_ANCHOR_SCOPE_SUMMARY,
            suggestion=None,
        )
    hop_path = parts[:-1]
    # Validate the hop chain (raises on missing / circular relationship, auto-routes a
    # short form); the routed effective path carries the star.
    _, effective_hop_path = _walk_relationship_chain(
        hop_path=hop_path, host=host, bundle=bundle, parts=parts, leaf="*", quoted=quoted, judge_revisits=True,
    )
    return StarKey(path=tuple(effective_hop_path))


def _resolve_anchored_star(
    parts: Tuple[str, ...], *, scope: DatasetScope, bundle: ResolvedSourceBundle, quoted: Tuple[bool, ...],
) -> StarKey:
    """A query's ``<anchor>[.<route>].*``."""
    quoted = tuple(quoted[:len(parts)]) + (False,) * max(0, len(parts) - len(quoted))
    host = scope.population
    if host is None:
        raise UnknownReferenceError(
            name=".".join(parts), scope_kind="DatasetScope", scope_summary=_NO_ANCHOR_SCOPE_SUMMARY, suggestion=None,
        )
    route, rest, flags = _anchored_parts(parts, scope=scope, bundle=bundle, quoted=quoted)
    if not route and len(rest) == 1:
        return StarKey()
    _, effective_hop_path = _walk_relationship_chain(
        via=route, hop_path=rest[:-1], host=host, bundle=bundle, parts=parts, leaf="*", quoted=flags,
        routes_short_form=False, judge_revisits=False,
    )
    return StarKey(path=tuple(effective_hop_path))


def _bare_star(*, scope: DatasetScope) -> StarKey:
    """A bare ``*``: refused in a query's own scope, where a row count names its dataset, bar a joined population's,
    where it counts the joined rows."""
    if is_anchored(scope) and not (scope.population is not None and scope.population.joined_aliases):
        raise unqualified_count(root_spelling(scope))
    return StarKey()


def _grain_bundle(*, scope: DatasetScope, bundle: ResolvedSourceBundle) -> ResolvedSourceBundle:
    """``bundle`` rooted where ``scope``'s grain references bind."""
    host = scope.grain_scope.population
    return bundle if scope.grain is None or host is None else bundle.rerooted(host)


def _anchored_grain_key(
    parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
) -> Optional[ValueKey]:
    """A grain reference the query's population reaches by no single route, keyed by its anchor alone: only the homes
    that group by it read it (each by its own route); ``None`` when it names no one anchor."""
    host = scope.population
    if not scope.anchored or host is None:
        return None
    anchors = {a.name: a for node in walk_parsed_refs(parsed) if isinstance(node, DottedRef)
               if (a := find_anchor(node.parts[0], quoted=dotted_quoting(node)[0], reader=host,
                                    datasets_by_name=bundle.datasets_by_name)) is not None}
    if len(anchors) != 1 or any(not isinstance(n, DottedRef) for n in walk_parsed_refs(parsed)):
        return None
    (anchor,) = anchors.values()
    observe_read(anchor.name)
    bound = _bind(parsed, scope=DatasetScope(population=anchor, anchored=True), bundle=bundle.rerooted(anchor),
                  in_filter=False, metric_ctx=metric_ctx)
    return compose_frame(bound, frame=anchor.name, host_path=lambda: (anchor_token(anchor.name),))


def bind_fill_values(
    parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, names: Optional[QueryNames] = None,
) -> ValueKey:
    """A fill set's values ``V``: read as the query reads it, else at its own dataset or stage, keyed by its anchor."""
    try:
        return bind_expr(parsed, scope=scope, bundle=bundle, names=names).value_key
    except (UnknownReferenceError, UnresolvableDimensionRelationshipError):
        if not isinstance(parsed, DottedRef) or len(parsed.parts) < 2:
            raise
        anchor = find_anchor(parsed.parts[0], quoted=dotted_quoting(parsed)[0], reader=scope.population,
                             datasets_by_name=bundle.datasets_by_name)
        if anchor is None:
            raise
    observe_read(anchor.name)
    bound = _bind(parsed, scope=DatasetScope(population=anchor, anchored=True), bundle=bundle.rerooted(anchor),
                  in_filter=False, metric_ctx=_root_metric_ctx())
    return compose_frame(bound, frame=anchor.name, host_path=lambda: (anchor_token(anchor.name),))


def _bind_partition_keys(
    value, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> Grain:
    """Bind a ``partition_by`` value (aggregation or rank-family transform) to its ``Grain``; a dataset key
    (``D.*``) stands for its primary-key fields, a relative value for its unresolved ``RelativeGrainKey``."""
    check_relative_value(value)
    def bound(elements: Tuple[Any, ...]) -> List[ValueKey]:
        pks = [pk for elem in elements
               for pk in _partition_member(elem, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)]
        return [pk for pk in pks if not _constant(pk)]

    if isinstance(value, RelativeGrain):
        return Grain.of([RelativeGrainKey(op=value.op, keys=tuple(bound(value.keys)))])
    return Grain.of(bound(value if isinstance(value, tuple) else (value,)))


def _partition_member(
    elem: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> List[ValueKey]:
    """One written partition member bound: a filled member ``fill(k, V)`` with its fill set, else its keys."""
    if not isinstance(elem, FillKey):
        return _partition_key(elem, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
    members = _partition_key(elem.key, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
    if len(members) != 1:
        raise misplaced_fill_error(elem)
    (member,) = members
    check_fill_key(elem, member=member)
    if elem.values is None:
        return [FillMemberKey(member=member, values=member.source if isinstance(member, TimeTruncKey) else member)]
    values = _bind(parsed=elem.values, scope=scope, bundle=bundle, in_filter=False, metric_ctx=metric_ctx,
                   names=names)
    if not isinstance(values, (FieldKey, FieldSqlKey)):
        raise fill_values_error(elem)
    return [FillMemberKey(member=member, values=values)]


def _partition_key(
    elem: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> List[ValueKey]:
    """One ``partition_by`` key bound: a dataset's rows as its row identity."""
    if wildcard_ref(elem):
        return _dataset_row_keys(elem, scope=scope, bundle=bundle, metric_ctx=metric_ctx)
    try:
        with _undeferred():
            return [_bind(parsed=elem, scope=scope, bundle=bundle, in_filter=False, metric_ctx=metric_ctx,
                          names=names)]
    except (UnknownReferenceError, UnresolvableDimensionRelationshipError) as exc:
        with _undeferred():
            anchored = _anchored_grain_key(elem, scope=scope, bundle=bundle, metric_ctx=metric_ctx) if isinstance(
                exc, UnresolvableDimensionRelationshipError) else None
        if anchored is not None:
            return [anchored]
        keys = _bare_dataset_keys(elem, scope=scope, bundle=bundle, metric_ctx=metric_ctx)
        if keys is None:
            if isinstance(exc, UnresolvableDimensionRelationshipError) and _unrouted.get() is not None:
                return [_bind(parsed=elem, scope=scope, bundle=bundle, in_filter=False, metric_ctx=metric_ctx,
                              names=names)]
            raise
        return keys


_BoundT = TypeVar("_BoundT")


def bind_dataset_dimension(star: DottedRef, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> List[ValueKey]:
    """A dataset dimension ``D.*``'s grain members: ``D``'s row-identity fields."""
    return _dataset_row_keys(star, scope=scope, bundle=bundle, metric_ctx=_root_metric_ctx())


def or_bare_dataset(
    bind: Callable[[], _BoundT], parsed: Optional[ParsedExpr], *, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> _BoundT | List[ValueKey]:
    """``bind()``; when it binds ``parsed`` as no reference and ``parsed`` names a dataset, that dataset's row keys,
    its star form recorded."""
    try:
        return bind()
    except (UnknownReferenceError, UnresolvableDimensionRelationshipError) as err:
        # A declared member failing on a reference of its own keeps its error.
        own = isinstance(err, UnknownReferenceError) and parsed is not None and not _names_itself(err, parsed)
        found = None if parsed is None or own else _bare_dataset_keys(parsed, scope=scope, bundle=bundle,
                                                                       metric_ctx=_root_metric_ctx())
        if found is None:
            raise
        return found


def _names_itself(err: UnknownReferenceError, parsed: ParsedExpr) -> bool:
    """``err`` is about ``parsed`` itself, not a reference inside a member it names."""
    if isinstance(parsed, Ref):
        parts: Tuple[str, ...] = (parsed.name,)
    elif isinstance(parsed, DottedRef):
        parts = tuple(parsed.parts)
    else:
        return False
    return name_segments(err.name) == parts


def _bare_dataset_keys(
    parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
) -> Optional[List[ValueKey]]:
    """A bare dataset's row keys, its star form recorded; ``None`` when it names no dataset."""
    star = _slack_dataset_key(parsed, scope=scope, bundle=bundle)
    if star is None:
        return None
    written = ".".join(star.parts[:-1])
    record_stale_spelling(original=written, normalized=f"{written}.*", rule_id=DATASET_PARTITION_KEY)
    return _dataset_row_keys(star, scope=scope, bundle=bundle, metric_ctx=metric_ctx)


def dataset_star_spellings(parsed: ParsedExpr, *, recorded: Sequence[StaleSpelling]) -> ParsedExpr:
    """``parsed`` with each ``partition_by=`` key ``recorded`` as a bare dataset spelled as its star form."""
    stars = {s.original for s in recorded if s.rule_id == DATASET_PARTITION_KEY}

    def spell(value: Any) -> Any:
        if isinstance(value, tuple):
            return tuple(spell(v) for v in value)
        if not isinstance(value, (Ref, DottedRef)):
            return value
        parts, quoted = ((value.name,), (value.quoted,)) if isinstance(value, Ref) else (
            value.parts, dotted_quoting(value))
        if ".".join(parts) not in stars:
            return value
        return DottedRef(parts=(*parts, "*"), quoted_parts=(*quoted, False), quoted=any(quoted))

    return map_partition_keys(parsed, spell=spell) if stars else parsed


def _dataset_row_keys(
    star: DottedRef, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
) -> List[ValueKey]:
    """``D.*``: ``D``'s row-identity fields, each reached by the star's path; a keyless ``D``'s rows, which the
    checker refuses (queries/partitioned-aggregates)."""
    quoted = dotted_quoting(star)
    rows = _resolve_dotted_star(star.parts, scope=scope, bundle=bundle, quoted=quoted)
    dataset = resolved_terminal(root=scope.population, path=rows.path, datasets_by_name=bundle.datasets_by_name) \
        if scope.population is not None else None
    keys = dataset.row_identity_key if dataset is not None else []
    if not keys:
        return [rows]
    return [
        _bind(DottedRef(parts=(*star.parts[:-1], key), quoted_parts=(*quoted[:-1], False)), scope=scope,
              bundle=bundle, in_filter=False, metric_ctx=metric_ctx)
        for key in keys
    ]


def _slack_dataset_key(parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[DottedRef]:
    """The star form of a key that binds as nothing else and names a dataset or a path reaching one, else ``None``."""
    if not isinstance(parsed, (Ref, DottedRef)):
        return None
    parts, quoted = ((parsed.name,), (parsed.quoted,)) if isinstance(parsed, Ref) else (
        parsed.parts, dotted_quoting(parsed))
    star = DottedRef(parts=(*parts, "*"), quoted_parts=(*quoted, False), quoted=any(quoted))
    try:
        _resolve_dotted_star(star.parts, scope=scope, bundle=bundle, quoted=dotted_quoting(star))
    except (UnknownReferenceError, UnresolvableDimensionRelationshipError, AmbiguousRelationshipPathError,
            CircularRelationshipPathError):
        return None
    return star


def _constant(key: ValueKey) -> bool:
    """A key over literals alone: it splits no cell, so partitions by nothing (semantics Axiom 5)."""
    return isinstance(key, LiteralKey) or (
        isinstance(key, (ArithmeticKey, CastKey, ScalarCallKey)) and all(_constant(c) for c in key.children()))


def _carries_aggregate(key: ValueKey) -> bool:
    return any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(key))


def _not_an_aggregation_source(bound: ValueKey, *, agg: str) -> AggregationNotAllowedError:
    return AggregationNotAllowedError(
        field=key_display(bound), agg=agg,
        reason=f"an aggregation source must be a field, star, or a row-level expression; "
        f"got {type(bound).__name__}.",
    )


# Null-handling / min-max scalars whose result class follows their arguments.
_ARG_CLASS_SCALARS = frozenset({
    "coalesce", "ifnull", "nullif", "greatest", "least",
})
def _expression_is_confidently_text(key, *, dataset: Optional[SlayerDataset]) -> bool:
    """Best-effort: True only when the expression's value is certainly text."""
    if isinstance(key, str):
        return True
    if isinstance(key, ScalarCallKey):
        if key.name in TEXT_RESULT_SCALARS:
            return True
        if key.name in _ARG_CLASS_SCALARS:
            return any(
                _expression_is_confidently_text(a, dataset=dataset)
                for a in key.args
            )
        return False
    if isinstance(key, LiteralKey):
        return isinstance(key.value, str)
    if isinstance(key, FieldKey) and not key.path and dataset is not None:
        col = dataset.get_field(key.leaf)
        return col is not None and col.datatype == DataType.STRING
    if isinstance(key, FieldSqlKey) and not key.path and dataset is not None:
        col = dataset.get_field(key.field_name)
        return col is not None and col.datatype == DataType.STRING
    # Arithmetic coerces numeric; anything unresolved defaults to numeric.
    return False


def _reject_non_numeric_expression_agg(
    *, source: ValueKey, agg: str,
    scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> None:
    """A numeric-only aggregation over a text or temporal expression fails here, not in the database."""
    if agg not in NUMERIC_ONLY_AGGREGATIONS:
        return
    field_type = scope_field_type(scope=scope, bundle=bundle)
    if boolean_valued(source, field_type=field_type):
        return
    if (temporal := temporal_type(source, field_type=field_type)) is not None:
        kind = temporal.value
    elif _expression_is_confidently_text(
        source, dataset=scope.population,
    ):
        kind = "text"
    else:
        return
    remedy = " (numbers stored as text: TRY_CAST(x AS DOUBLE))" if kind == "text" else ""
    raise AggregationNotAllowedError(
        field=key_display(source), agg=agg,
        reason=f"{agg!r} requires a numeric value, but the aggregated expression is non-numeric ({kind}). Use a "
        f"counting or min/max aggregation, or make the expression numeric{remedy}.",
    )


def _callee_granularity(name: str, *, bundle: Optional[ResolvedSourceBundle]) -> Optional[Granularity]:
    """The granularity a call's callee names (built-in or the datasource's), else ``None``."""
    return resolve_granularity(name, defined=bundle.granularities if bundle is not None else {})


def _binds_to_aggregate(
    node: Ref | DottedRef, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
) -> bool:
    """Whether a reference binds to a value carrying an aggregate or transform (a saved metric whose formula does)."""
    try:
        with _undeferred():
            key = _bind_leaf(node, scope=scope, bundle=bundle, names=None, metric_ctx=metric_ctx)
    except SlayerError:
        return False  # the aggregation's own bind reports it
    return key is not None and _carries_aggregate(key)


def _source_anchors(
    parsed: AggCall, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
) -> Optional[List[SlayerDataset]]:
    """The datasets a query aggregation's row-level source references are anchored at; ``None`` when one is no
    dataset reference (an alias, an unknown name, the spine) or the source reads none."""
    found: List[SlayerDataset] = []
    # Attached constituents (nested aggregations, transforms, and references bound to them) are opaque: only
    # row-level leaves anchor the source.
    attached = {id(n) for t in walk_parsed(parsed.source) if isinstance(t, (AggCall, TransformCall, Filtered))
                for n in walk_parsed(t)}
    for node in walk_parsed_refs(parsed.source):
        if isinstance(node, (AggCall, Filtered)) or id(node) in attached or (
                isinstance(node, (Ref, DottedRef))
                and _binds_to_aggregate(node, scope=scope, bundle=bundle, metric_ctx=metric_ctx)):
            continue
        anchor = _leaf_anchor(node, scope=scope, bundle=bundle) if isinstance(node, DottedRef) else None
        if anchor is None:
            return None
        found.append(anchor)
    return found or None


def _leaf_anchor(node: DottedRef, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[SlayerDataset]:
    """The dataset a row-level dotted reference is anchored at; ``None`` when its head names none (or the spine)."""
    population = scope.population
    if _reads_own_fields(scope) and population is not None and _joined_field(
            node.parts, host=population, quoted=dotted_quoting(node)) is not None:
        return population  # a joined population's own column (semantics Axiom 16)
    anchor = find_anchor(node.parts[0], quoted=dotted_quoting(node)[0], reader=population,
                         datasets_by_name=bundle.datasets_by_name)
    if anchor is None or is_spine(anchor):
        return None
    if population is not None and population.joined_aliases:
        # Several aliases reaching it is the dimension's ambiguity (semantics Axiom 16).
        anchor_route(reader=population, anchor=anchor, datasets_by_name=bundle.datasets_by_name,
                     rest=node.parts[1:])
    observe_read(anchor.name)
    return anchor


def _frame_spelling(
    parsed: AggCall, *, frame: SlayerDataset, bundle: ResolvedSourceBundle,
) -> str:
    """``parsed``'s source with each reference spelled from ``frame``."""
    datasets = {**bundle.datasets_by_name, frame.name: frame}

    def respell(ref: Ref | DottedRef) -> Ref | DottedRef:
        if not isinstance(ref, DottedRef):
            return ref
        anchor = find_anchor(ref.parts[0], quoted=dotted_quoting(ref)[0], reader=None, datasets_by_name=datasets)
        if anchor is None:
            return ref
        route = to_one_route(frame, anchor, datasets_by_name=datasets)
        return ref.model_copy(update={"parts": (spelled_name(frame.spelling), *route, *ref.parts[1:]),
                                      "quoted": False, "quoted_parts": ()})

    return canonical_metric_text(map_refs(parsed.source, respell))


def _joint_rows(anchors: Sequence[SlayerDataset], *, host: SlayerDataset,
                bundle: ResolvedSourceBundle) -> Optional[SlayerDataset]:
    """The joint rows of the aliases of joined population ``host`` whose rows ``anchors`` are (semantics Axiom 16):
    their distinct combinations its rows reach; ``None`` unless ``anchors`` are two or more of its aliases."""
    if not host.joint_rows:
        return None
    rows = {j.to: j.name for j in host.relationships if j.name in host.joined_aliases}
    members = {rows.get(a.name) for a in anchors}
    if None in members or len(members) < 2:
        return None
    name = host.joint_rows.get(frozenset(m for m in members if m is not None))
    return None if name is None else bundle.datasets_by_name.get(name)


def _aggregation_frame(
    parsed: AggCall, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
) -> Optional[SlayerDataset]:
    """The dataset a query aggregation is read from (semantics Axiom 2.6), when its source names one."""
    if not scope.anchored or scope.population is None:
        return None
    with _aggregation_source(True):
        anchors = _source_anchors(parsed, scope=scope, bundle=bundle, metric_ctx=metric_ctx)
    if anchors is None:
        return None
    joint = _joint_rows(anchors, host=scope.population, bundle=bundle)
    if joint is not None:
        return joint
    return source_frame(
        anchors, datasets_by_name={**bundle.datasets_by_name, scope.population.name: scope.population},
        spell=lambda d: _frame_spelling(parsed, frame=d, bundle=bundle),
    )


def _bind_agg_call(
    parsed: AggCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> AggregateKey | TransformKey | TimeTruncKey:
    """Bind an ``AggCall``, its interior read from its own frame (semantics Axiom 2.6), never routed through the
    query's population."""
    if parsed.agg.lower() in SORT_ITEMS:
        raise sort_item_outside_order_by(written=canonical_metric_text(parsed))
    if parsed.agg.lower() == FILL_CALL and len(parsed.args) <= 1 and all(
            aggregation_definition(owner=m, agg=parsed.agg) is None for m in _bundle_datasets(bundle)):
        raise misplaced_fill_error(FillKey(key=parsed.source, values=parsed.args[0] if parsed.args else None))
    frame = _aggregation_frame(parsed, scope=scope, bundle=bundle, metric_ctx=metric_ctx)
    if frame is None:
        return _bind_agg_call_in(
            parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
        )
    host = scope.grain_scope.population
    assert host is not None and scope.population is not None
    query_scope, query_bundle = scope, bundle
    if frame.name != scope.population.name:
        scope = DatasetScope(population=frame, anchored=True, grain=scope.grain_scope) \
            if frame.name != host.name else scope.grain_scope
        bundle = bundle.rerooted(frame)
    key = _bind_agg_call_in(
        parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
    )
    if not isinstance(key, AggregateKey) or is_attached_source(key.source):
        # An aggregation over an attached value (``first(regions.metric)``) reads no rows of its own.
        return key if scope is query_scope else _bind_agg_call_in(
            parsed, scope=query_scope, bundle=query_bundle, names=names, metric_ctx=metric_ctx,
        )
    key = interior_unanchored(key)
    return framed_aggregate(key, frame=frame.name) if frame.name != host.name else key


def _bind_agg_call_in(
    parsed: AggCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> AggregateKey | TransformKey | TimeTruncKey:
    """Bind an ``AggCall`` (a granularity called like a function is refused); a built-in ``first`` / ``last`` over an
    attached operand ranks the operand's cells (semantics Axiom 2.4)."""
    if parsed.agg.lower() in RESERVED_NAMES:
        raise ReservedFunctionNameError(name=parsed.agg, where=f"{canonical_metric_text(parsed)}")
    if parsed.filter is not None:
        return _bind_filtered_agg(
            parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
        )
    if parsed.library_error is not None and _owner_definition(
        parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
    ) is None:
        raise (GranularityCallError if parsed.agg.lower() == "date_trunc" else ValueError)(parsed.library_error)
    parsed = _classified(parsed, bundle=bundle)
    _refuse_granularity_call(parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
    op = normalize_aggregation_name(parsed.agg)
    custom = [a.name for m in _bundle_datasets(bundle) for a in m.aggregations]
    if op not in BUILTIN_AGGREGATIONS and match_name(name=parsed.agg, declared=custom, quoted=False) is None:
        raise _unknown_function_error(parsed.agg, aggregations=BUILTIN_AGGREGATIONS | set(custom), bundle=bundle)
    if op in RANKED_AGGREGATIONS:
        operand = _bind_transform_input(
            parsed.source, scope=scope, bundle=bundle, names=names,
            metric_ctx=metric_ctx,
        )
        owner, _leaf = _resolve_agg_owner(operand, bundle)
        if is_attached_source(operand) and builtin_semantics(aggregation_definition(owner=owner, agg=parsed.agg)):
            return _bind_agg(parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
                             source=cast(AggregateSource, operand))
    return _bind_agg(parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)


def _refuse_granularity_call(
    parsed: AggCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> None:
    """A granularity called like a function, unless an aggregation of that name shadows it, is refused."""
    granularity = _callee_granularity(parsed.agg, bundle=bundle)
    if granularity is not None and _owner_definition(
        parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
    ) is None:
        raise GranularityCallError.no_call_form(
            str(granularity), operand=", ".join(canonical_metric_text(a) for a in (parsed.source, *parsed.args)),
        )


_FILTER_CLAUSE = "FILTER (WHERE …)"


def _filter_error(reason: str) -> AggregationFilterError:
    return AggregationFilterError(
        summary=f"{_FILTER_CLAUSE} {reason}",
        location=_FILTER_CLAUSE,
        suggestion="filter on fields of the aggregated rows, e.g. sum(orders.amount) FILTER (WHERE orders.status = 'paid').",
    )


def _row_condition(
    parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
    names: Optional[QueryNames],
) -> ValueKey:
    """A ``FILTER`` condition bound; one reading an aggregate is refused."""
    condition = _bind(parsed, scope=scope, bundle=bundle, in_filter=False, names=names, metric_ctx=metric_ctx)
    if _carries_aggregate(condition):
        raise _filter_error("needs a row-level condition; it cannot read an aggregate, a transform or a metric.")
    return condition


def _bind_filtered_agg(
    parsed: AggCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> AggregateKey:
    """``agg(…) FILTER (WHERE c)``: the aggregation over the rows (an operand's cells) where ``c`` holds."""
    condition = _row_condition(parsed.filter, scope=scope, bundle=bundle, metric_ctx=metric_ctx, names=names)
    key = _bind_agg_call_in(
        parsed.model_copy(update={"filter": None}), scope=scope, bundle=bundle, names=names,
        metric_ctx=metric_ctx,
    )
    if not isinstance(key, AggregateKey):
        raise _filter_error("applies only to an aggregation over rows.")
    return _conditioned(key, condition=condition)


def _conditioned(key: AggregateKey, *, condition: ValueKey) -> AggregateKey:
    """``key`` over the rows where its own condition and ``condition`` hold. A built-in over rows masks every
    row-level input; an operand's cells, a star source, a ranked pick and a non-built-in carry it on the key."""
    home = source_anchor_path(key.source)
    key, own = without_condition(key)
    if own is not None:
        condition = ArithmeticKey(op="and", operands=(*split_top_level_and(own), *split_top_level_and(condition)))
    carried = key.model_copy(update={"filter": condition})
    if is_attached_source(key.source) or is_ranked(key):
        return carried
    masked = input_masked(key, condition=condition)
    if source_anchor_path(masked.source) == home:
        return masked if key.builtin and not filters_rows(key) else carried
    if isinstance(key.source, StarKey) and not home:
        # The condition reads a joined dataset: the star keeps the count's home.
        return carried
    raise _filter_error("must read the aggregated rows' own dataset or datasets joined to it one-to-one.")


def _bind_filtered_term(
    parsed: Filtered, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    in_filter: bool,
    names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    """``E FILTER (WHERE c)``: ``E`` with ``c``, bound where the clause is written, on every aggregation inside it
    that reads rows; an aggregation over cells takes none, its operand in turn."""
    condition = _row_condition(parsed.condition, scope=scope, bundle=bundle, metric_ctx=metric_ctx, names=names)
    reads = _name_reads.get()
    noted = len(reads or ())
    operand = _bind(parsed.operand, scope=scope, bundle=bundle, in_filter=in_filter, names=names,
                    metric_ctx=metric_ctx)
    filtered = _FilterDistribution(condition=condition, writer=scope.population, bundle=bundle)
    key = filtered.visit(operand)
    if reads is not None:
        # A name read under the clause holds the key the clause leaves it.
        reads[noted:] = [r.model_copy(update={"key": filtered.model_copy().visit(r.key)}) for r in reads[noted:]]
    if not filtered.applied:
        raise _filter_error(f"applies only to a term holding an aggregation over rows; "
                            f"`{canonical_metric_text(parsed.operand)}` holds none.")
    return key


class _FilterDistribution(BaseModel):
    """One ``FILTER`` condition, bound on ``writer``, put on every aggregation of a bound term that reads rows."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    condition: ValueKey
    writer: Optional[InstanceOf[SlayerDataset]] = None
    bundle: InstanceOf[ResolvedSourceBundle]
    applied: int = 0

    def visit(self, key: ValueKey) -> ValueKey:
        if isinstance(key, AggregateKey):
            visited = self._aggregate_children(key)
            if is_attached_source(key.source):
                return visited
            self.applied += 1
            return self._conditioned(visited)
        if isinstance(key, AttachedKey) or not isinstance(key, VALUE_KEY_TYPES):
            return key
        return key.map_children(self.visit)

    def _aggregate_children(self, key: AggregateKey) -> AggregateKey:
        """``key`` with every semantic child visited; never its own ``FILTER``, a row-level condition."""
        update: Dict[str, Any] = {"source": self.visit(key.source), "args": tuple(self._parameter(a) for a in key.args),
                                  "kwargs": tuple((k, self._parameter(v)) for k, v in key.kwargs)}
        if key.partition_keys is not None:
            partition = tuple(self.visit(p) for p in key.partition_keys)
            if any(a is not b for a, b in zip(partition, key.partition_keys)):
                update["partition_keys"] = Grain.of(partition)
        return key.model_copy(update=update)

    def _parameter(self, value: Any) -> Any:
        return self.visit(value) if isinstance(value, VALUE_KEY_TYPES) else value

    def _conditioned(self, key: AggregateKey) -> AggregateKey:
        """``key`` conditioned in its own frame, as its written-out ``FILTER`` is (semantics Axiom 2.6)."""
        frame = aggregate_frame(key)
        if frame is None:
            return _conditioned(key, condition=unanchored_leaves(self.condition))
        local = _conditioned(unframed_aggregate(key, frame=frame), condition=unanchored_leaves(self._in_frame(frame)))
        return framed_aggregate(local, frame=frame)

    def _in_frame(self, frame: str) -> ValueKey:
        """The condition read from dataset ``frame``: each reference by ``frame``'s route to its anchor."""
        writer = self.writer
        if writer is None:
            return self.condition
        datasets = {**self.bundle.datasets_by_name, writer.name: writer}
        reader = datasets[frame]

        def leaf(k: ValueKey) -> ValueKey:
            if isinstance(k, (FieldKey, FieldSqlKey)):
                anchor, hops = (k.anchor[0], k.anchor[1:]) if k.anchor else (writer.name, k.path)
                if not isinstance(anchor, str) or anchor not in datasets or is_spine(datasets[anchor]):
                    return k
                route = anchor_route(reader=reader, anchor=datasets[anchor], datasets_by_name=datasets).route
                return k.model_copy(update={"path": (*route, *hops), "anchor": None})
            return k if isinstance(k, (AggregateKey, TransformKey, AttachedKey)) else k.map_children(leaf)

        return leaf(self.condition)


def _bind_date_trunc(
    parsed: DateTrunc, *, source: ValueKey, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> TimeTruncKey:
    """``date_trunc('<unit>', expr)`` as the bucket of ``expr``, in ``expr``'s phase; a leaf bucketed in another
    zone is refused."""
    granularity = resolve_granularity(parsed.unit, defined=bundle.granularities)
    if granularity is None:
        raise UnknownGranularityError(summary=unknown_granularity_message(
            name=parsed.unit, defined=bundle.granularities.values(), where=canonical_metric_text(parsed),
        ))
    if bundle.time_zone is not None:
        check_bucketed_zones(name=canonical_metric_text(parsed), zone=bundle.time_zone,
                             bucketed_zones=_bucketed_zones(source, scope=scope, bundle=bundle))
    return TimeTruncKey(source=source, granularity=granularity)


def _aggregation_parameters(agg: str, *, bundle: ResolvedSourceBundle) -> List[str]:
    """The keyword names a call of ``agg`` may take: a built-in's, or any dataset definition's, plus the routing ones."""
    names = ["partition_by", "window", *BUILTIN_AGGREGATION_PARAM_ORDER.get(normalize_aggregation_name(agg), ())]
    for dataset in _bundle_datasets(bundle):
        definition = aggregation_definition(owner=dataset, agg=agg)
        if definition is None:
            continue
        names += _declared_agg_param_names(agg=definition.name, source=None, bundle=bundle, definition=definition)
        names += _expression_placeholders(definition, dialect=bundle.dialect)
    return list(dict.fromkeys(names))


def _expression_placeholders(definition: Aggregation, *, dialect: str) -> List[str]:
    """The placeholders ``definition``'s expression reads on ``dialect`` or as generic SQL (a dialect may hide one)."""
    try:
        names = sorted(aggregation_reads(agg=definition.name, definition=definition, dialect=dialect))
    except SqlTemplateError as e:
        raise SqlTemplateError(f"Aggregation '{definition.name}': {e}") from e
    with contextlib.suppress(SqlTemplateError):
        names += sorted(aggregation_reads(agg=definition.name, definition=definition, dialect=""))
    return names


def _classified(parsed: AggCall, *, bundle: ResolvedSourceBundle) -> AggCall:
    """``parsed`` with each ``name = value`` argument a keyword (a parameter of the aggregation) or a comparison."""
    items = (parsed.source, *parsed.args)
    if not any(isinstance(i, NamedArg) for i in items):
        return parsed
    positional, keywords = classify_arguments(
        items, parameters=_aggregation_parameters(parsed.agg, bundle=bundle), call=parsed.agg,
    )
    if not positional:
        raise AggregationArgumentError(
            f"Aggregation '{parsed.agg}' requires a value argument, e.g. {parsed.agg}(field)."
        )
    return parsed.model_copy(update={
        "source": positional[0], "args": positional[1:], "kwargs": (*parsed.kwargs, *keywords),
    })


def _bind_agg_source(
    parsed: AggCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> AggregateSource:
    """An aggregation's operand, classified by what it binds to, never by its spelling: a star, a field, a value
    carrying an attached aggregate or transform (a re-aggregation, axiom 6), or a row-level expression."""
    if isinstance(parsed.source, StarSource):
        return _bare_star(scope=scope)
    if wildcard_ref(parsed.source):
        # ``count(customers.*)``: a StarKey carrying the relationship path the planner routes COUNT(*) through.
        return _resolve_dotted_star(
            parsed.source.parts, scope=scope, bundle=bundle, quoted=dotted_quoting(parsed.source),
        )
    with _aggregation_source(True):
        bound = _bind(
            parsed.source, scope=scope, bundle=bundle, in_filter=False, names=names,
            metric_ctx=metric_ctx,
        )
    if isinstance(bound, (FieldKey, FieldSqlKey, StarKey)):
        return bound
    if _carries_aggregate(bound):
        if isinstance(bound, (SqlFragmentKey, ArrayLiteralKey, RelativeGrainKey, FillMemberKey, AsOfKey)):
            raise _not_an_aggregation_source(bound, agg=parsed.agg)
        return bound
    # A row-level expression; a field carrying ``DatasetField.filter`` desugars to ``CASE WHEN``.
    if not isinstance(bound, EXPRESSION_SOURCE_KINDS) and not (isinstance(bound, WindowKey) and bound.row_level):
        raise _not_an_aggregation_source(bound, agg=parsed.agg)
    return bound


def _bind_agg(
    parsed: AggCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
    source: Optional[AggregateSource] = None,
) -> AggregateKey:
    """Bind an aggregation call; ``source`` is its already-bound operand, when given."""
    if source is None:
        source = _bind_agg_source(parsed, scope=scope, bundle=bundle, names=names,
                                  metric_ctx=metric_ctx)
    with _aggregation_source(False):
        return _bind_agg_parts(parsed, source=source, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)


def _bind_agg_parts(
    parsed: AggCall, *,
    source: AggregateSource,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> AggregateKey:
    """An aggregation call's key around its bound ``source``: its arguments, partition keys and order."""
    # ``partition_by`` is lifted out of kwargs onto ``partition_keys``
    # (``None`` means no partition, ``[]`` means grand total).
    # Gate per-field aggregation eligibility, then store the EFFECTIVE
    # (alias-healed) name so the generator resolves the canonical aggregation.
    effective_agg = _validate_agg_eligibility(
        source=source, agg=parsed.agg, bundle=bundle,
    )
    if builtin_semantics(aggregation_definition(owner=_resolve_agg_owner(source, bundle)[0], agg=effective_agg)):
        check_percentile_fraction(agg=effective_agg, args=parsed.args, kwargs=parsed.kwargs)
    # Names first: no argument value binds before its name is accepted.
    folded = _declared_agg_param_names(agg=effective_agg, source=source, bundle=bundle)[:len(parsed.args)]
    _check_agg_kwarg_names(
        agg=effective_agg, source=source, bundle=bundle,
        names=[*folded, *(k for k, _ in parsed.kwargs if k != "partition_by")],
        keywords=frozenset(k for k, _ in parsed.kwargs),
    )
    _check_slotless_comparisons(parsed, agg=effective_agg, source=source, bundle=bundle)
    args = tuple(
        _bind_agg_arg(a, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
        for a in parsed.args
    )
    partition_keys: Optional[Grain] = None
    kwargs_list: List = []
    for k, v in parsed.kwargs:
        if k == "partition_by":
            partition_keys = _bind_partition_keys(
                value=v, scope=scope.grain_scope, bundle=_grain_bundle(scope=scope, bundle=bundle),
                names=names, metric_ctx=metric_ctx,
            )
            continue
        kwargs_list.append((
            k, _bind_agg_arg(v, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx),
        ))
    kwargs = tuple(kwargs_list)
    args, kwargs = _fold_positional_agg_args(
        agg=effective_agg, source=source, bundle=bundle, args=args, kwargs=kwargs,
    )
    # Numeric-only aggregations over an expression source are rejected when it is
    # confidently non-numeric (per-field gates don't apply).
    if isinstance(source, EXPRESSION_SOURCE_KINDS):
        _reject_non_numeric_expression_agg(
            source=source, agg=effective_agg, scope=scope, bundle=bundle,
        )
    kwargs = bind_aggregation_params(
        agg=effective_agg, source=source, kwargs=kwargs, bundle=bundle,
        bind_quoted=lambda text: _bind_quoted_arg(text, scope=scope, bundle=bundle, names=names,
                                                  metric_ctx=metric_ctx),
    )
    owner, _leaf = _resolve_agg_owner(source, bundle)
    order = tuple(_order_key(item.value, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
                  for item in parsed.order)
    if parsed.distinct and any(o != source for o in order):
        raise ArrayAggOrderError(expression=canonical_metric_text(parsed))
    return AggregateKey(
        source=source,
        agg=effective_agg,
        args=args,
        kwargs=kwargs,
        partition_keys=partition_keys,
        distinct=parsed.distinct,
        order=order,
        descending=tuple(item.descending for item in parsed.order),
        nulls_first=tuple(item.nulls == "first" for item in parsed.order),
        builtin=sql_array_agg(parsed) or builtin_semantics(aggregation_definition(owner=owner, agg=effective_agg)),
    )


def _order_key(
    parsed: ParsedExpr, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
    names: Optional[QueryNames],
) -> ValueKey:
    """An ``ARRAY_AGG`` ``ORDER BY`` key bound; one reading an aggregate is refused."""
    key = _bind(parsed, scope=scope, bundle=bundle, in_filter=False, names=names, metric_ctx=metric_ctx)
    if _carries_aggregate(key):
        raise AggregationArgumentError(
            f"ARRAY_AGG's ORDER BY `{canonical_metric_text(parsed)}` needs a row-level value; it cannot read an "
            f"aggregate, a transform or a metric.")
    return key


def _owner_definition(
    parsed: AggCall, *, scope: DatasetScope, bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> Optional[Aggregation]:
    """The aggregation ``parsed.agg`` its field-reading source's owner declares, else ``None``."""
    if all(aggregation_definition(owner=m, agg=parsed.agg) is None for m in _bundle_datasets(bundle)):
        return None
    try:
        source = _bind_agg_source(
            _classified(parsed, bundle=bundle), scope=scope, bundle=bundle, names=names,
            metric_ctx=metric_ctx,
        )
    except (ValueError, LookupError):
        return None
    if not any(isinstance(k, (FieldKey, FieldSqlKey)) for k in walk_value_keys(source)):
        return None
    owner, _leaf = _resolve_agg_owner(source, bundle)
    return aggregation_definition(owner=owner, agg=parsed.agg)


def _bundle_datasets(bundle: ResolvedSourceBundle) -> List[SlayerDataset]:
    return [*bundle.datasets_by_name.values(), *([bundle.population] if bundle.population is not None else [])]


def _record_shadow(*, owner: SlayerDataset, definition: Aggregation, written: str) -> None:
    records = _bind_records.get()
    if records is not None and shadows_library_function(definition):
        records.shadows[(owner.name, definition.name, written)] = LibraryNameShadowWarning(
            dataset=owner.name, aggregation=definition.name, function=written,
        )


def _gates(dataset: SlayerDataset, *, bundle: ResolvedSourceBundle) -> AggregationEligibility:
    """``dataset``'s aggregation gates, built once per bundle."""
    kept = bundle.aggregation_gates.get(id(dataset))
    if kept is None or kept[0] is not dataset:
        kept = bundle.aggregation_gates[id(dataset)] = (dataset, AggregationEligibility.of(dataset))
    return kept[1]


def _resolve_agg_owner(
    source: ValueKey, bundle: ResolvedSourceBundle,
) -> "tuple[Optional[SlayerDataset], Optional[str]]":
    """``(owning_dataset, gate_leaf)`` for an aggregate source; ``(None, None)`` when
    the owner can't be confirmed (no host dataset, unresolved relationship hop)."""
    owner = aggregation_owner(
        root=bundle.population, source=source, datasets_by_name=bundle.datasets_by_name,
    )
    if owner is None:
        return None, None
    return owner, getattr(source, "leaf", None) or getattr(source, "field_name", None)


def _declared_agg_param_names(
    *, agg: str, source, bundle: ResolvedSourceBundle, definition: Optional[Aggregation] = None,
) -> List[str]:
    """Declared parameter order for ``agg`` — ``definition``, else the owning dataset's custom
    definition, wins over the built-in registry; ``[]`` when none declared."""
    custom = definition
    if custom is None:
        owner, _leaf = _resolve_agg_owner(source, bundle)
        custom = aggregation_definition(owner=owner, agg=agg)
    if custom is not None:
        return [p.name for p in custom.params]
    return list(BUILTIN_AGGREGATION_PARAM_ORDER.get(agg, ()))


def _check_agg_kwarg_names(
    *, agg: str, source, bundle: ResolvedSourceBundle, names: List[str], keywords: frozenset[str],
) -> None:
    """Reject an argument name the rendered ``agg`` never reads (only its placeholders or own parameters, plus ``window``)."""
    if not names:
        return
    owner, _leaf = _resolve_agg_owner(source, bundle)
    definition = aggregation_definition(owner=owner, agg=agg)
    if definition is None and agg not in BUILTIN_AGGREGATIONS:
        return  # unresolved custom aggregation: eligibility / render reports it
    try:
        reads = aggregation_reads(agg=agg, definition=definition, dialect=bundle.dialect)
    except SqlTemplateError as e:
        raise SqlTemplateError(f"Aggregation '{agg}': {e}") from e
    accepted = (reads - {VALUE_PLACEHOLDER}) | {"window"}
    for name in names:
        if name == VALUE_PLACEHOLDER and VALUE_PLACEHOLDER in reads:
            raise SqlTemplateError(reserved_value_param_message(agg))
        if name in accepted:
            continue
        hint = f" Note: {comparison_hint(name)}" if name in keywords else ""
        if accepted == {"window"}:
            raise AggregationArgumentError(
                f"Aggregation '{agg}' takes no args or kwargs other than window; got '{name}'.{hint}"
            )
        raise AggregationArgumentError(
            f"Aggregation '{agg}' does not accept argument '{name}'; "
            f"accepted: {', '.join(sorted(accepted))}.{hint}"
        )


def _check_slotless_comparisons(parsed: AggCall, *, agg: str, source, bundle: ResolvedSourceBundle) -> None:
    """A ``name = value`` comparison past ``agg``'s positional slots fails as the argument it was likely meant as."""
    owner, _leaf = _resolve_agg_owner(source, bundle)
    ranked = agg in RANKED_AGGREGATIONS and builtin_semantics(aggregation_definition(owner=owner, agg=agg))
    slots = len(_declared_agg_param_names(agg=agg, source=source, bundle=bundle)) or int(ranked)
    name = next((n for n in map(keyword_spelling, parsed.args[slots:]) if n is not None), None)
    if name is None:
        return
    accepted = sorted({*_aggregation_parameters(agg, bundle=bundle)} - {VALUE_PLACEHOLDER, "partition_by"})
    takes = "takes no args or kwargs other than window" if accepted == ["window"] else (
        f"takes no further value; its keywords: {', '.join(accepted)}"
    )
    raise AggregationArgumentError(
        f"Aggregation '{agg}' {takes}. `{name} = …` names none of its parameters, so it reads as a comparison."
    )


def _check_ranking_positional(*, agg: str, source, bundle: ResolvedSourceBundle, args: tuple) -> None:
    """A parameterless aggregation's positionals: only a built-in ranked one's single row-level ranking key."""
    owner, _leaf = _resolve_agg_owner(source, bundle)
    if agg not in RANKED_AGGREGATIONS or not builtin_semantics(aggregation_definition(owner=owner, agg=agg)):
        raise ValueError(
            f"Aggregation {agg!r} takes no parameters; got {len(args)} "
            f"positional value(s)."
        )
    if len(args) != 1:
        raise ValueError(
            f"Aggregation {agg!r} ranks by at most one field or expression; got "
            f"{len(args)} positional value(s)."
        )
    if not _reads_a_field(args[0]):
        raise ValueError(
            f"Aggregation {agg!r} ranks by a field, or an expression of fields and aggregates; got "
            f"{key_display(args[0]) if isinstance(args[0], VALUE_KEY_TYPES) else repr(args[0])} "
            f"as its ranking key."
        )


def _fold_positional_agg_args(
    *, agg: str, source, bundle: ResolvedSourceBundle, args: tuple, kwargs: tuple,
) -> "tuple[tuple, tuple]":
    """Fold positional call values onto declared parameter names, Python-call
    style, so ``percentile(x, 0.9)`` interns identically to ``p=0.9``. Ranked
    ``first``/``last`` declare no parameters — their optional positional ranking
    field stays in ``args``; any other parameterless aggregation takes no
    positional, so an attached (aggregate-valued) parameter is always a kwarg
    after binding."""
    if not args:
        return args, kwargs
    names = _declared_agg_param_names(agg=agg, source=source, bundle=bundle)
    if not names:
        _check_ranking_positional(agg=agg, source=source, bundle=bundle, args=args)
        return args, kwargs
    if len(args) > len(names):
        raise ValueError(
            f"Aggregation {agg!r} takes at most {len(names)} parameter(s) "
            f"({', '.join(names)}); got {len(args)} positional value(s)."
        )
    given = {k for k, _ in kwargs}
    folded = list(kwargs)
    for name, value in zip(names, args):
        if name in given:
            raise ValueError(
                f"Aggregation {agg!r} got parameter {name!r} both positionally "
                f"and by name."
            )
        folded.append((name, value))
    return (), tuple(folded)


def _reads_a_field(key: object) -> bool:
    """A ranking key reads a field, directly or through an aggregate; whether its home determines it is judged at
    plan time (semantics Axiom 2.4)."""
    return isinstance(key, VALUE_KEY_TYPES) and not isinstance(key, SqlFragmentKey) and any(
        isinstance(k, (FieldKey, FieldSqlKey, StarKey)) for k in walk_value_keys(cast(ValueKey, key))
    )


def callable_names(*, aggregations: Iterable[str], granularities: Iterable[str]) -> List[str]:
    """Every name a call may have: ``aggregations``, the scalar functions, date parts and transforms, and the time
    granularities plus a datasource's ``granularities``."""
    return sorted({*aggregations, *SCALAR_FUNCTIONS, *DATE_PART_ALIASES, *ALL_TRANSFORMS, *GRANULARITY_NAMES,
                   *granularities})


def unknown_function_error(name: str, *, aggregations: Iterable[str],
                           granularities: Iterable[str]) -> UnknownFunctionError:
    """Unknown callable ``name``: the callable categories and a close match."""
    aggregations = sorted(set(aggregations))
    known_granularities = sorted(GRANULARITY_NAMES | set(granularities))
    guess = did_you_mean(name=name, candidates=callable_names(aggregations=aggregations,
                                                              granularities=known_granularities))
    hint = f" {guess}" if guess else ""
    suggestion = unknown_call_hint(name) or (
        f"Known: aggregations {aggregations}, scalar functions "
        f"{sorted(SCALAR_FUNCTIONS)}, transforms {sorted(ALL_TRANSFORMS)}, time "
        f"granularities {known_granularities}."
    )
    return UnknownFunctionError(
        name=name, location=None, summary=f"Unknown function '{name}'.{hint}", suggestion=suggestion,
    )


def _unknown_function_error(name: str, *, aggregations, bundle: ResolvedSourceBundle) -> UnknownFunctionError:
    return unknown_function_error(name, aggregations=aggregations, granularities=bundle.granularities)


def _validate_agg_eligibility(
    *, source, agg: str, bundle: ResolvedSourceBundle,
) -> str:
    """Heal the aggregation name, validate it globally, and enforce per-field
    eligibility gates, returning the effective (alias-healed) name for
    ``AggregateKey.agg``.

    Healing is skipped when the raw token exactly matches a custom aggregation
    on the owning dataset (a custom ``countd`` wins over the alias). Gate order:
    0. unknown-name-first, for EVERY source shape (field, star, expression),
    so ``bogus(*)`` never escapes to SQL generation;
    1. a sole primary key (an identifier) restricted to
    ``PRIMARY_KEY_AGGREGATIONS`` — composite-key members fall through; 2. explicit
    ``DatasetField.allowed_aggregations`` whitelist; 3. else
    ``DEFAULT_AGGREGATIONS_BY_TYPE`` (custom aggregations exempt).

    Star and expression sources have no field, so the per-field gates (1-3)
    don't apply (gate 0 still validates the name); unresolvable targets pass
    through (best-effort).
    """
    owner_dataset, leaf = _resolve_agg_owner(source, bundle)
    if owner_dataset is None:
        return _known_aggregation(normalize_aggregation_name(agg), BUILTIN_AGGREGATIONS, bundle=bundle)
    # Alias healing — custom aggregation named like an alias wins.
    custom_names = {a.name for a in (owner_dataset.aggregations or [])}
    definition = aggregation_definition(owner=owner_dataset, agg=agg)
    if definition is not None:
        _record_shadow(owner=owner_dataset, definition=definition, written=agg)
    effective = definition.name if definition is not None else normalize_aggregation_name(agg)
    # Gate 0: unknown-name-first (precedence over PK / whitelist / type).
    _known_aggregation(effective, BUILTIN_AGGREGATIONS | custom_names, bundle=bundle)
    if leaf is None:
        return effective
    eligibility = _gates(owner_dataset, bundle=bundle)
    gate = eligibility.fields.get(leaf)
    if gate is None:
        return effective
    shown = shown_field(source) if isinstance(source, (FieldKey, FieldSqlKey)) else leaf
    reason = eligibility.refusal(field=leaf, agg=effective, range_read=_RANGE_READ.get(), shown=shown)
    if reason is not None and gate.datatype is DataType.ARRAY:
        raise ListTypeError(
            summary=f"`{shown}` is a list: an aggregation over a list is only count or count_distinct; {effective}() "
            f"cannot take it.",
            remedies=[list_remedy(kind=RemedyKind.LIST_AGGREGATE, field=shown, op=effective)],
        )
    if reason is not None:
        raise AggregationNotAllowedError(field=shown, agg=effective, reason=reason)
    return effective


def _known_aggregation(name: str, known, *, bundle: ResolvedSourceBundle) -> str:
    if name not in known:
        raise _unknown_function_error(name, aggregations=known, bundle=bundle)
    return name


def _bind_quoted_arg(
    text: str, *, scope: DatasetScope, bundle: ResolvedSourceBundle, metric_ctx: MetricResolutionCtx,
    names: Optional[QueryNames] = None,
):
    """A quoted aggregation argument read as Mode B and bound as its unquoted spelling; a row expression only."""
    try:
        parsed = parse_expr(text)
    except ValueError as exc:
        raise QuotedArgumentRefused(f"it is not a SLayer expression: {exc}") from exc
    nodes = list(walk_parsed(parsed))
    if any(isinstance(node, Positional) for node in nodes):
        raise QuotedArgumentRefused("it contains a positional parameter")
    if any(isinstance(node, WindowCall) for node in nodes):
        raise QuotedArgumentRefused("it contains a window function")
    if any(isinstance(node, (AggCall, TransformCall, Filtered)) for node in nodes):
        raise QuotedArgumentRefused("it contains an aggregate")
    bound = _bind_agg_arg(parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
    if not isinstance(parsed, Literal) and _carries_aggregate(cast(ValueKey, bound)):
        raise QuotedArgumentRefused("it contains an aggregate")
    return bound


def _bind_agg_arg(
    parsed: ParsedExpr, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
):
    """Bind one aggregation arg: a nested aggregate → ``AggregateKey`` (aggregate-valued
    parameter), a grained transform → ``TransformKey`` at its result grain, literals → inline
    scalar via ``normalize_scalar`` (stored inline, not as LiteralKey), anything else as a
    Mode-B expression (a field or a saved metric being the one-leaf case)."""
    if isinstance(parsed, Literal):
        return normalize_scalar(parsed.value)
    if isinstance(parsed, AggCall):
        return _bind_agg_call(
            parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
        )
    if isinstance(parsed, TransformCall):
        return _bind_transform(
            parsed=parsed, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
        )
    return _bind(parsed, scope=scope, bundle=bundle, in_filter=False, names=names,
                 metric_ctx=metric_ctx)


_NOT_SCALAR = object()  # sentinel returned by _fold_to_scalar when the input isn't a literal-resolvable scalar


def _fold_to_scalar(parsed: ParsedExpr):
    """Resolve a parsed expression to a scalar literal if possible.

    Folds ``Literal`` and unary ``-`` over a numeric ``Literal`` (``periods=-1``);
    returns ``_NOT_SCALAR`` otherwise (transform kwargs must be scalar)."""
    if isinstance(parsed, Literal):
        return normalize_scalar(parsed.value)
    if (
        isinstance(parsed, UnaryOp)
        and parsed.op == "-"
        and isinstance(parsed.operand, Literal)
    ):
        inner = parsed.operand.value
        if isinstance(inner, bool):
            # ``-True`` is nonsense; bool is an int subclass, so reject first.
            return _NOT_SCALAR
        if isinstance(inner, (int, float, Decimal)):
            return normalize_scalar(-inner)
    return _NOT_SCALAR


# Per-op kwarg whitelist. ``partition_by`` is handled separately (rank family
# only); every other op takes just the kwargs listed here.
_TRANSFORM_KWARG_RULES: dict = {
    "cumsum": frozenset(),
    "change": frozenset(),
    "change_pct": frozenset(),
    "first": frozenset(),
    "last": frozenset(),
    "time_shift": frozenset({"periods", "granularity"}),
    "lag": frozenset({"periods"}),
    "lead": frozenset({"periods"}),
    "rank": frozenset(),
    "percent_rank": frozenset(),
    "dense_rank": frozenset(),
    "ntile": frozenset({"n"}),
    "consecutive_periods": frozenset(),
}

def _transform_positional_pairs(
    *, op: str, args: Tuple[ParsedExpr, ...], kwargs: Tuple[Tuple[str, ParsedExpr], ...], hint: str = "",
) -> List:
    """Map a transform's extra positional params onto kwarg names; most transforms
    are keyword-only after the value."""
    if not args:
        return []
    pos_names = TRANSFORM_POSITIONAL_KWARGS.get(op)
    if pos_names is None:
        accepted = sorted(_transform_parameters(op))
        rest = f"pass {', '.join(accepted)} by keyword" if accepted else "it takes no other arguments"
        raise ValueError(
            f"Transform {op!r} accepts exactly one positional argument (the value to transform); {rest}.{hint}"
        )
    if len(args) > len(pos_names):
        raise ValueError(
            f"Transform {op!r} accepts at most {len(pos_names)} "
            f"positional argument(s) after the value "
            f"({', '.join(pos_names)}); got {len(args)}.{hint}"
        )
    explicit_kw_names = {k for k, _ in kwargs}
    for k in pos_names[:len(args)]:
        if k in explicit_kw_names:
            raise ValueError(
                f"Transform {op!r} got {k!r} both positionally and "
                f"as a keyword argument."
            )
    return list(zip(pos_names, args))


def _bind_transform(
    parsed: TransformCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> TransformKey:
    parameters = _transform_parameters(parsed.op)
    stray = next((a.name for a in parsed.args if isinstance(a, NamedArg)
                  and match_name(name=a.name, declared=parameters, quoted=False) is None), None)
    positional, keywords = classify_arguments((parsed.input, *parsed.args), parameters=parameters, call=parsed.op)
    kwargs = (*parsed.kwargs, *keywords)
    if parsed.op not in RANK_FAMILY_TRANSFORMS:
        if not positional:
            raise TransformArgumentError(summary=f"Transform {parsed.op!r} requires the value to transform first.")
        sort = RankSortKeys(values=positional[:1], descending=())
    else:
        sort = rank_sort_keys(op=parsed.op, value=positional[0] if positional else None, keywords=kwargs)
        kwargs = tuple((k, v) for k, v in kwargs if k not in RANK_ORDER_KWARGS)
    first, *later = (_bind_transform_input(v, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx)
                     for v in sort.values)
    key = _bind_transform_params(
        op=parsed.op, inp=first, args=positional[1:], kwargs=kwargs,
        scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx, stray=stray,
    )
    return key.model_copy(update={"order": tuple(later), "descending": sort.descending}) if sort.descending else key


def _stray_hint(op: str, stray: Optional[str]) -> str:
    """Why a comparison reached ``op``'s arguments: ``stray = …`` names none of its parameters."""
    if stray is None:
        return ""
    accepted = ", ".join(sorted(_transform_parameters(op))) or "none"
    return f" `{stray} = …` is no parameter of {op}, so it reads as a comparison; its keywords: {accepted}."


def _transform_parameters(op: str) -> frozenset[str]:
    """The keyword names transform ``op`` takes."""
    names = _TRANSFORM_KWARG_RULES.get(op, frozenset()) | frozenset(TRANSFORM_POSITIONAL_KWARGS.get(op, ()))
    return names | {"partition_by", *RANK_ORDER_KWARGS} if op in RANK_FAMILY_TRANSFORMS else names


def _bind_transform_input(
    parsed: ParsedExpr, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames],
    metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    return _bind(
        parsed, scope=scope, bundle=bundle, in_filter=False,
        names=names, metric_ctx=metric_ctx,
    )


def _bind_transform_params(
    *, op: str, inp: ValueKey,
    args: Tuple[ParsedExpr, ...], kwargs: Tuple[Tuple[str, ParsedExpr], ...],
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
    stray: Optional[str] = None,
) -> TransformKey:
    positional_pairs = _transform_positional_pairs(op=op, args=args, kwargs=kwargs, hint=_stray_hint(op, stray))
    bound_kwargs: List = []
    partition_keys: Grain = Grain.EMPTY
    allowed_kwargs = _TRANSFORM_KWARG_RULES.get(op, frozenset())
    seen_kwargs: set = set()
    rank_family = op in RANK_FAMILY_TRANSFORMS
    advertised = with_direction_kwarg(
        op=op, accepted=allowed_kwargs | {"partition_by"} if rank_family else allowed_kwargs,
    )
    for k, v in [*positional_pairs, *kwargs]:
        if k == "partition_by" and rank_family:
            partition_keys = _bind_partition_keys(
                value=v, scope=scope.grain_scope, bundle=_grain_bundle(scope=scope, bundle=bundle),
                names=names, metric_ctx=metric_ctx,
            )
            continue
        if k not in allowed_kwargs:
            raise TransformArgumentError(
                summary=f"Transform {op!r} does not accept keyword "
                f"argument {k!r}. Accepted: {sorted(advertised)}.",
                suggestion=comparison_hint(k),
            )
        seen_kwargs.add(k)
        scalar = _fold_to_scalar(v)
        if scalar is _NOT_SCALAR:
            raise TransformArgumentError(
                summary=f"Transform {op!r} keyword {k!r} must be a "
                f"scalar literal; got expression of kind "
                f"{type(v).__name__}.{_stray_hint(op, stray)}"
            )
        bound_kwargs.append((k, scalar))
    bound_kwargs = _apply_transform_kwarg_defaults(
        op=op, kwargs=bound_kwargs, seen=seen_kwargs,
    )
    return TransformKey(
        op=op,
        input=inp,
        args=(),
        kwargs=tuple(bound_kwargs),
        partition_keys=partition_keys,
    )


def _is_positive_integer(value: object) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, Decimal):
        return value.is_finite() and value == value.to_integral_value() and value > 0
    return isinstance(value, int) and value > 0


def _apply_transform_kwarg_defaults(
    *, op: str, kwargs: list, seen: set,
) -> list:
    """Validate required kwargs and apply per-op defaults for the TransformKey.

    ``ntile`` requires positive-integer ``n``; ``time_shift`` requires integer
    ``periods`` (may be negative); ``lag`` / ``lead`` default ``periods=1``.
    Integer checks accept integral ``Decimal`` (``normalize_scalar`` wraps numbers)."""
    if op == "ntile":
        if "n" not in seen:
            raise TransformArgumentError(
                summary="Transform 'ntile' requires keyword argument n (the "
                "number of buckets, a positive integer)."
            )
        n_value = next(v for k, v in kwargs if k == "n")
        if not _is_positive_integer(n_value):
            raise TransformArgumentError(
                summary=f"Transform {op!r} keyword n must be a positive "
                f"integer; got {n_value!r}."
            )
    if op == "time_shift" and "periods" not in seen:
        raise TransformArgumentError(
            summary="Transform 'time_shift' requires keyword argument periods "
            "(the integer offset, negative for a backward shift)."
        )
    if op in ("lag", "lead") and "periods" not in seen:
        kwargs.append(("periods", normalize_scalar(1)))
    return kwargs


def _bind_scalar(
    parsed: ScalarCall, *,
    scope: DatasetScope,
    bundle: ResolvedSourceBundle,
    in_filter: bool,
    names: Optional[QueryNames] = None,
    metric_ctx: MetricResolutionCtx,
) -> ValueKey:
    reading = aggregation_reading(parsed)
    if reading is not None and _owner_definition(
        reading, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
    ) is not None:
        return _bind_agg_call(
            reading, scope=scope, bundle=bundle, names=names, metric_ctx=metric_ctx,
        )
    spelled = [n for n in map(keyword_spelling, parsed.args) if n is not None]
    _check_scalar_call(parsed, spelled=spelled, bundle=bundle)

    def bind(a: ParsedExpr, *, in_temporal_slot: bool) -> ValueKey:
        key = _bind(
            a, scope=scope, bundle=bundle, in_filter=in_filter, names=names,
            metric_ctx=metric_ctx,
        )
        # ISO string literals in a DATE/TIMESTAMP slot bind as date values.
        return type_date_values(key) if in_temporal_slot else key

    slots = set(DATE_OPERAND_ARGS.get(parsed.name, ()))
    try:
        args = tuple(bind(a, in_temporal_slot=i in slots) for i, a in enumerate(parsed.args))
    except UnknownReferenceError as e:
        if e.name not in spelled:
            raise
        raise _with_hint(e, hint=positional_hint(e.name)) from e
    if parsed.list_membership is not None:
        _check_list_membership(parsed, values=args[0], field_type=scope_field_type(scope=scope, bundle=bundle))
    if parsed.name == "date_add":
        _check_literal_count(args[DATE_ADD_COUNT_ARG])
    if parsed.name in DIGITS_SCALARS and len(args) == 2:
        args = (args[0], _whole_digits(parsed, digits=args[1], field_type=scope_field_type(scope=scope, bundle=bundle)))
    if parsed.name == "json_value":
        args = (_json_input(args[0], scope=scope, bundle=bundle), *args[1:])
    return ScalarCallKey(name=parsed.name, args=args)


def _check_list_membership(parsed: ScalarCall, *, values: ValueKey, field_type: FieldTypeFn) -> None:
    """``x IN y`` / ``x = ANY(y)`` take only a list ``y`` (spec: queries/list-functions › List-membership spellings
    take only lists)."""
    if list_valued(values, field_type=field_type):
        return
    shown, value = (canonical_metric_text(a) for a in parsed.args)
    written = f"{value} = ANY({shown})" if parsed.list_membership == "= ANY" else f"{value} {parsed.list_membership} {shown}"
    raise ListTypeError(
        summary=f"{written} tests membership in a list, and `{shown}` is not a list.",
        suggestion=f"Test for a substring with contains({shown}, {value}), or for one of several values with "
        f"{value} IN ('a', 'b').",
    )


def _check_scalar_call(parsed: ScalarCall, *, spelled: list[str], bundle: ResolvedSourceBundle) -> None:
    """An allowlisted name, its arity and its literal-only arguments; ``spelled`` are ``name = value`` arguments."""
    if parsed.name not in SCALAR_FUNCTIONS:
        # Defence in depth: direct ParsedExpr construction bypasses the parser.
        raise UnknownFunctionError(
            name=parsed.name,
            location="(binder)",
            suggestion=(
                f"Mode-B scalar calls are restricted to "
                f"{sorted(SCALAR_FUNCTIONS)}."
            ),
        )
    # Check arity for every allowlisted scalar: sqlglot's handling is
    # inconsistent (silent arg-drop / DB-rejected SQL), so error clearly here.
    arity_error = check_scalar_arity(
        name=parsed.name, argc=len(parsed.args), written=parsed.written,
    )
    if arity_error is not None and spelled:
        raise ValueError(f"{arity_error} Note: {positional_hint(spelled[0])}")
    if arity_error is not None:
        if parsed.name == "like":
            raise ValueError(
                f"Scalar function 'like' takes exactly 2 arguments "
                f"(value, pattern); got {len(parsed.args)}."
            )
        raise ValueError(arity_error)
    if parsed.name in DIGITS_SCALARS and len(parsed.args) == 2 and keyword_spelling(parsed.args[1]) is not None:
        name = (parsed.written or parsed.name).lower()
        raise ValueError(f"the digits argument of {name}() is positional. Note: {positional_hint(spelled[-1])}")
    _check_library_literals(parsed, bundle=bundle)


def _text_literal(parsed: ScalarCall, pos: int) -> str:
    """The string literal at ``pos`` of a library call's text slot (pattern, replacement, path)."""
    value = _fold_to_scalar(parsed.args[pos])
    if not isinstance(value, str):
        slot = slot_name(parsed.name, pos)
        raise ScalarArgumentError(
            summary=f"the {slot} of {parsed.name}() must be a string literal or a {{variable}}; got "
            f"`{canonical_metric_text(parsed.args[pos])}`.",
            suggestion=f"Write the {slot} as a literal, e.g. '…', or pass it through `variables`.",
        )
    return value


def _check_library_literals(parsed: ScalarCall, *, bundle: ResolvedSourceBundle) -> None:
    """The literal-only arguments of a library call: patterns, replacements, paths, flags, groups, indices, domains."""
    name, args = parsed.name, parsed.args
    if name in LIBRARY_FUNCTIONS and not is_list_fn(name):
        # A refusal outranks argument errors; a list-overloaded name is decided once its arguments are typed.
        require_library(bundle_dialect(bundle), name)
    if name in REGEX_FUNCTIONS:
        pattern = check_pattern(name, _text_literal(parsed, 1))
        if name == "regexp_replace":
            check_replacement(name, _text_literal(parsed, 2), pattern=pattern)
        extra = 3 if name == "regexp_replace" else 2
        if len(args) > extra and name == "regexp_extract":
            check_group(name, _fold_to_scalar(args[extra]), pattern=pattern)
        elif len(args) > extra:
            check_flags(name, _fold_to_scalar(args[extra]))
    elif name == "json_value":
        check_path(name, _text_literal(parsed, 1))
    elif name == "split_part":
        check_split_index(_fold_to_scalar(args[2]))
    check_domain(name, [_fold_to_scalar(arg) for arg in args], texts=[canonical_metric_text(arg) for arg in args])


def _json_input(arg: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> ValueKey:
    """``json_value``'s input: TEXT as is, a native JSON field read as its own type (``CAST(col AS JSONB)``)."""
    field_type = scope_field_type(scope=scope, bundle=bundle)
    db_type = _json_db_type(arg, scope=scope, bundle=bundle)
    if db_type is not None:
        return CastKey(source=arg, type_text=db_type, data_type=DataType.OPAQUE)
    declared = field_type(arg) if isinstance(arg, (FieldKey, FieldSqlKey)) else None
    if declared in (None, DataType.STRING) and not (
        numeric_valued(arg, field_type=field_type) or boolean_valued(arg, field_type=field_type)
        or temporal_type(arg, field_type=field_type) is not None
    ):
        return arg
    raise ScalarOperandTypeError(
        summary=f"json_value() reads JSON text or a JSON field; `{key_display(arg)}` is "
        f"{(declared or DataType.OPAQUE).value if declared not in (None, DataType.STRING) else 'not text'}.",
        suggestion="Pass a TEXT field holding JSON, or a field of the database's JSON type.",
    )


def _json_db_type(arg: ValueKey, *, scope: DatasetScope, bundle: ResolvedSourceBundle) -> Optional[str]:
    """The database JSON type of a field ``arg`` (``JSONB``, ``VARIANT``, …), when it has one."""
    if not isinstance(arg, FieldKey) or scope.population is None:
        return None
    owner = resolved_terminal(root=scope.population, path=arg.path, datasets_by_name=bundle.datasets_by_name)
    col = owner.get_field(arg.leaf) if owner is not None else None
    if col is None or not col.db_type:
        return None
    return native_json_type(col.db_type, dialect=bundle.dialect)


def _whole_digits(parsed: ScalarCall, *, digits: ValueKey, field_type: FieldTypeFn) -> ValueKey:
    """``round`` / ``trunc`` digits: a whole-number literal (as an integer literal), NULL, or an integer value."""
    if isinstance(digits, LiteralKey):
        value = digits.value
        if value is None:
            return digits
        if isinstance(value, Decimal) and value == value.to_integral_value():
            return LiteralKey(value=value.to_integral_value())
        whole = False
    else:
        whole = integer_valued(digits, field_type=field_type)
    if not whole:
        name = (parsed.written or parsed.name).lower()
        raise ScalarArgumentError(
            summary=f"the digits argument of {name}() must be a whole number; got `{key_display(digits)}`.",
            suggestion=f"Write whole digits, e.g. {name}(x, 2), or an INT value.",
        )
    return digits


def _check_literal_count(count: ValueKey) -> None:
    if not isinstance(count, LiteralKey):
        return
    value = count.value
    if not isinstance(value, Decimal) or value != value.to_integral_value():
        raise ValueError(
            f"date_add() / interval() count must be an integer or a numeric expression; "
            f"got the literal {value!r}."
        )
