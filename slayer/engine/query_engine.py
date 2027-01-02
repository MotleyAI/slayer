"""Query engine — central orchestrator for SLayer queries.

Flow: SlayerQuery → plan_query() → PlannedQuery → SQLGenerator → SQL → execute
"""

import asyncio
import concurrent.futures
import functools
import threading
import contextlib
import copy
import decimal
import logging
import tempfile
import warnings as _warnings_module
from collections.abc import AsyncGenerator, Mapping, Sequence
from datetime import datetime
from functools import partial
from zoneinfo import ZoneInfo
from typing import Any, Callable, Coroutine, Dict, FrozenSet, Iterable, Iterator, List, Optional, Protocol, Set, Tuple, TypeVar, Unpack, cast

from sqlglot import exp
from sqlglot.expressions.core import Expr
from typing_extensions import deprecated
from pydantic import (
    BaseModel,
    ConfigDict as PydanticConfigDict,
    Field as PydanticField,
    InstanceOf,
    model_validator,
)

from slayer.sql.bound_source import bound_source
from slayer.sql.minted_columns import minted_in
from slayer.async_utils import run_sync
from slayer.core import probes
from slayer.core.deprecation import outside_stacklevel
from slayer.core.granularity import CustomGranularity
from slayer.core.enums import (
    DEFAULT_AGGREGATIONS_BY_TYPE, RANKED_AGGREGATIONS, Conformance, DataType, RelationshipCardinality, ResultBinding,
    TimeGranularity,
)
from slayer.core.ossie_conformance import parse_conformance, parse_result_binding
from slayer.core.composite import (
    CompositeName, Resolution, ResolvedMember, as_routed_tables, is_copy, resolve as resolve_composite,
)
from slayer.core.errors import (
    CompositeBoundaryError,
    CompositeDatasetInvalidError,
    DatasetKeyError,
    RelationshipConditionError,
    NonCellKey,
    MeasureCatalogError,
    UnevaluableEntityError,
    QueryBackedMetricError,
    SetQueryRefinementError,
    TimeZoneError,
    AggregationArgumentError,
    AmbiguousDatasetError,
    AssociatedGrainWarning,
    BroadcastGrainWarning,
    CircularRelationshipPathError,
    ConceptQueryReason,
    DerivedFieldCircularError,
    ForcedFilterError,
    NoRowSourceError,
    DatasetSqlValidationError,
    PopulationInferenceError,
    QueryBackedCycleError,
    VariableError,
    SchemaDriftError,
    SlayerError,
    StoredDocumentLoadError,
)
from slayer.engine.cardinality.inference import (
    CardinalityVerdict,
    RelationshipCardinalityFinding,
    RelationshipCardinalityReport,
    SideStats,
    classify_cardinality,
    compute_verdict,
    declares_solo_unique,
)
from slayer.core.policy import SessionPolicy
from slayer.core.format import NumberFormat, encode_text, format_number
from slayer.core.minting import mint
from slayer.core.range_keys import RangeKey
from slayer.core.relationship_edges import RelationshipEdgeRef, resolve_relationship_refs, without_relationships
from slayer.core.models import (
    DatasetMetric,
    DatasourceConfig,
    keys_without,
    name_collision_warnings,
    restated_key_warnings,
    SlayerDataset,
    is_identifier,
    _check_relationship_keys,
    relationship_key_error,
    builtin_case_warnings,
    authored,
    set_generated,
)
from slayer.core.query import (
    JoinedRelation,
    OrderItem,
    QueryMetric,
    QueryRefinement,
    SetQuery,
    SlayerQuery,
    broadcast_deprecations,
    dataset_order_text,
    deprecated_inputs_of,
    query_list_entry,
    query_stages,
    mode_a_texts,
    refine_query,
    render_probe_text,
    unfilled_query,
)
from slayer.core.relationship_search import blocking_pairs, shortest_routes, unreachable_target
from slayer.core.relationship_walker import relationship_graph_memo
from slayer.engine.definitions import Reading, needs_live_types, resolved_dataset
from slayer.engine.source_measures import check_measure_reads, read_measure_relations
from slayer.engine.field_dependency import (
    check_definition_ambiguity, check_definition_reach, check_dataset_filters, refuse_filter_cycle,
)
from slayer.engine.population.stage_reading import SiblingStage, read_stage
from slayer.engine.population.inference import (
    DimensionAnchor,
    PopulationChoice,
    ambiguity_resolved_path,
    determined_path,
    infer_rows,
    infer_spine_population,
    item_blockers,
    items_anchor,
    inferred_host,
    select_anchor,
    spine_datasource,
    spine_pin_anchor,
    stage_datasets,
)
from slayer.core.time_points import host_clock
from slayer.core.names import name_taken
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine_query, reads_spine, respell_spine, spine_variant_warnings
from slayer.core.scope import StageDisplay, StageSchema, collect_stale_spellings, peek_dataset_member
from slayer.core.stage_keys import KeyBasis, KeyLoss
from slayer.core.legacy_spellings import collect_legacy_spellings, emit_deprecations
from slayer.core.vocabulary import method_twin, one_document
from slayer.core.warnings import (
    stage_label,
    AnySlayerWarning,
    AssociatedWarningPayload,
    DegenerateReaggregationWarningPayload,
    BroadcastDimension,
    BroadcastGrainWarningPayload,
    broadcast_hint,
    DeprecatedInputWarning,
    LibraryNameShadowWarning,
    NameCollisionWarning,
    BuiltinAggregationCaseWarning,
    RestatedKeyWarning,
    GraphQLNameWarning,
    NarrowedAccessWarning,
    NormalizationWarning,
    SemiJoinPushedWarningPayload,
    SlayerLibraryNameShadowWarning,
    SlayerNameCollisionWarning,
    SlayerBuiltinAggregationCaseWarning,
    SlayerRestatedKeyWarning,
    SlayerGraphQLNameWarning,
    SlayerNarrowedAccessWarning,
    SlayerUnrelatedDatasetWarning,
    SlayerWarning,
    SlayerWholeListWarning,
    SlayerDateOnlyMidnightWarning,
    SlayerTimeZoneUndeclaredWarning,
    SlayerAbsentValueWarning,
    AbsentValueWarning,
    DateOnlyMidnightWarning,
    TimeZoneUndeclaredWarning,
    SlayerWholePeriodsWarning,
    UnrelatedDatasetWarningPayload,
    UntypedFieldsWarning,
    WholeListWarning,
    WholePeriodsNonNestingWarningPayload,
    announced_by_caller,
)
from slayer.core.refs import functional_agg_text
from slayer.core.recommend import (
    CandidateCoverage,
    ItemPath,
    PopulationRecommendation,
)
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.syntax import (
    AggCall, Ref, StarSource, entity_segments, metric_dependency_problems, name_segments, parse_expr,
    split_entity_agg_ref, variable_names,
)
from slayer.engine.cache import (
    CacheConfig,
    NormalizedTable,
    QueryCache,
    RefreshError,
    RefreshKeyValue,
    RefreshResult,
    _CacheEntry,
)
from slayer.engine import profiling
from slayer.engine.normalization import normalize_query, stale_spelling_warnings
from slayer.engine.legacy_references import (
    Conversions, anchor_names, convert_refinement, qualified_input, stage_naming_datasets,
)
from slayer.engine.model_scoped import expand_model_scoped, model_scope
from slayer.engine.ossie_l3 import execute_strict
from slayer.engine.slayer_sql import (
    checked_statement, describe_slayer_sql, describe_slayer_sql_parameters, execute_slayer_sql,
    restates_warnings,
)
from slayer.lang import OutputColumn
from slayer.engine.population.anchors import anchor_route, unknown_metric, unqualified_count
from slayer.engine.population.home_reading import collect_read_notices
from slayer.core.names import qualified_reference, spelled_name
from slayer.core.keys import PathToken, display_token, KeyPath, AggregateKey, CastKey, FieldKey, FieldSqlKey, ListSetKey, Phase, TimeTruncKey, ValueKey
from slayer.ir.prebound import PreboundQuery
from slayer.ir.planned import (
    PlannedQuery,
    _walk_regroup_attaches,
    emitted_plans,
    plans_read_clock,
    planned_keys,
    slots_in_phase,
)
from slayer.live_schema import ingestion, schema_drift
from slayer.engine.dataset_reads import narrowing_datasets
from slayer.live_schema.schema_scope import IngestScopeArgs
from slayer.sql.dialects.schema_names import persisted_schema_location
from slayer.live_schema.type_refinement import live_table_location
from slayer.live_schema.schema_scope import SchemaContext
from slayer.engine.unknown_types import UnknownTypes, untyped_reads
from slayer.engine.response_meta import (
    FieldMetadata as FieldMetadata,  # re-export for slayer_client / tests
    ResponseAttributes,
    ResultColumn,
    build_response_metadata,
    list_columns,
    result_column_types,
    returned_column_types,
    time_of_day_cells,
    time_of_day_columns,
    projection_result_keys,
)
from slayer.sql.definitions import check_forms, with_converted_sql
from slayer.sql.field_expansion import expand_derived_refs_sync
from slayer.ir.source_bundle import (
    ROOT_STAGE,
    ResolvedSourceBundle,
    RowSupply,
    StageAnchor,
    absorb_inherited,
    dataset_from_stage_schema,
)
from slayer.engine.stage_ordering import (
    localize_stages, set_stand_ins, stage_identities, topologically_order_stages, with_sets,
)
from slayer.engine.statement_reads import StatementReads, statement_reads, time_of_day_construct
from slayer.engine.binding import check_relative_keys_bind, collect_bind_records
from slayer.engine.elaborate_env import (
    check_result_has_a_column, check_result_names_case, check_stage_flatten_collision, saved_date_only_notices,
)
from slayer.engine.composite_checks import (
    complete_member_findings, stated_string_problems, with_composite_dependents,
)
from slayer.engine.composite_queries import CompositeReadView, checked
from slayer.engine.concept_queries import read_dataset, rewritten
from slayer.engine.extensions import with_own_extension
from slayer.engine.plan import bind_dataset, bind_read_datasets, bind_root, plan_stages
from slayer.ir.variables import (
    apply_variables_to_query,
    bind_extension_metrics,
    substitute_dataset_sql_surfaces,
)
from slayer.memories.resolver import (
    _all_datasets_in_datasource,
    resolve_entity,
)
from slayer.database.client import (
    ExecutionResult,
    MeasureCatalogClient,
    ResultColumnType,
    SlayerSQLClient,
    SqlClient,
    _is_auth_failure,
    _is_transient_db_error,
    _is_unreachable_db_error,
    classify_dataset_sql,
    render_type_probe,
    sql_dataset_trial_query,
)
from slayer.sql.dialects import SQLGLOT_NAMES, SqlDialect, dialect_for_ds_type, get_dialect
from slayer.sql.ossie_source import measure_relation_of
from slayer.core.source_measures import MeasureRelation, MeasureRelationColumn, source_measure_reason
from slayer.core.field_expression import portable_text
from slayer.core.ossie_validity import reads_source_measure
from slayer.sql.mode_a_variables import bind_mode_a, check_mode_a_placeholders, check_placeholders
from slayer.sql.dialects.base import ServerProfile
from slayer.sql.render.clock import reads_clock
from slayer.sql.render.library import check_library_support
from slayer.sql.naming import as_sql_dialect, is_own_column
from slayer.sql.render.parse import parse_table
from slayer.sql.sql_template import SqlTemplateError, sql_template
from slayer.sql.dialects.reflection import SchemaLocation, TableLocation
from slayer.database.engine_factory import ClientCacheKey, EngineCacheKey, _sql_client_cache_key, client_cache_key
from slayer.database.offline import OfflineClient
from slayer.sql.zoned_reads import collect_zone_warnings
from slayer.core.time_zones import CIVIL
from slayer.sql.generator import (
    PlannedStatement,
    _finish_statement,
    _user_authored_exemptions,
    build_planned_statement,
    read_datasets,
)
from slayer.sql.physical_tables import physical_tables
from slayer.sql.session_policy import HasColumn, ScopedTable, apply_session_policy, policy_column_checks
from slayer.sql.stage_wrapper import build_flat_rename_wrapper
from slayer.ontology.findings import OntologyFinding
from slayer.core.relationship_condition import condition_resolver
from slayer.engine.relationship_conditions import condition_resolver_for
from slayer.live_schema.range_key_check import RangeKeyFinding, range_key_check, rows_query
from slayer.ontology.checks import ontology_checks
from slayer.ontology.readings import rule_findings
from slayer.storage.base import StorageBackend, one_upgrade_pass, report_save_warnings, with_canonical_spellings
from slayer.storage.engine_view import EngineStorage
from slayer.storage.document_loading import DocumentLoadFailures
from slayer.storage.semantic_models import given_dataset
from slayer.storage.dependents import database_driven
from slayer.storage.yaml_storage import YAMLStorage
import slayer.engine.bundle_builder
from slayer.core.models import DatasetRelationship, condition_identity

logger = logging.getLogger(__name__)


_QueryT = TypeVar("_QueryT")
_T = TypeVar("_T")

#: Builds the client an engine uses for one datasource; the default builds ``SlayerSQLClient``.
ClientFactory = Callable[[DatasourceConfig], SqlClient]


class SaveWarningProvider(Protocol):
    """Extra warnings for a dataset save, from the stored datasets by datasource before and after it, and the type of
    each of those datasources that loads."""

    def __call__(
        self, *, before: Dict[str, List[SlayerDataset]], after: Dict[str, List[SlayerDataset]], saved: SlayerDataset,
        data_source_types: Mapping[str, Optional[str]],
    ) -> Sequence[SlayerWarning]: ...

REFINE_REQUIRES_NAME = (
    "refine applies only to a saved query run by name; put these clauses in the query object instead"
)


class SavedQueryRun(BaseModel):
    """A run-by-name input: a query-backed dataset's name and an optional refinement of its final stage."""

    name: str
    refinement: QueryRefinement | None = None


def _read_dataset_collisions(*, reads: StatementReads, bundle: ResolvedSourceBundle) -> List[NameCollisionWarning]:
    """A ``NameCollisionWarning`` per case collision of each dataset the statement reads."""
    read = {m for m, _ in (*reads.fields, *reads.metrics, *reads.aggregations)}
    datasets = {**bundle.datasets_by_name, **({bundle.population.name: bundle.population} if bundle.population else {})}
    variants = [w for m in datasets.values() if m.name in read or m is bundle.population for w in spine_variant_warnings(m)]
    return [*(w for name in sorted(read) if name in datasets for w in name_collision_warnings(datasets[name])), *variants]


def _validated_run_input(run_input: Any) -> Any:
    """``run_input`` with each query mapping validated once, so an input form it converts is reported once."""
    if isinstance(run_input, list):
        with one_document():
            return [query_list_entry(item) if isinstance(item, dict) else item for item in run_input]
    return SlayerQuery.model_validate(run_input) if isinstance(run_input, dict) else run_input


def _check_fresh_result_names(run_input: Any) -> None:
    """The result names a caller writes may not differ only in case; a stored query is never refused."""
    for query in run_input if isinstance(run_input, list) else [run_input]:
        if isinstance(query, SlayerQuery):
            check_result_names_case(names=[
                *(m.alias for m in query.metrics or [] if m.alias),
                *(d.name for d in query.dimensions or [] if d.is_computed and d.name),
                *(td.alias for td in query.time_dimensions or [] if td.alias),
            ])


def resolve_run_input(query: _QueryT, refine: "QueryRefinement | dict | None") -> "_QueryT | SavedQueryRun":
    """Pack a saved-query name with its refinement; a refinement carrying no clause and no deprecation is none."""
    if refine is None:
        return SavedQueryRun(name=query) if isinstance(query, str) else query
    if not isinstance(query, str):
        raise ValueError(REFINE_REQUIRES_NAME)
    refinement = QueryRefinement.model_validate(refine) if isinstance(refine, dict) else refine
    kept = refinement.model_fields_set or refinement.deprecated_inputs
    return SavedQueryRun(name=query, refinement=refinement if kept else None)


class _ResolvedItem(BaseModel):
    input_item: str
    data_source: str
    dataset: str
    leaf: str
    suffix: str | None = None
    # Metrics / aggregation-suffixed items attach (reachability-only)
    # and never steer the recommendation; fields are determination items.
    attachment: bool = False
    #: The composite member exposing ``leaf``.
    member: str | None = None

    def segments(self) -> tuple[str, ...]:
        """What the item reads below its dataset: ``leaf``, under its member when it has one."""
        return (self.member, self.leaf) if self.member else (self.leaf,)


def _anchored_route(
    *, root: SlayerDataset, dataset: str, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[KeyPath]:
    """The route a query rooted at ``root`` takes to the anchor ``dataset``; ``None`` when it refuses it."""
    anchor = datasets_by_name.get(dataset)
    if anchor is None:
        return None
    try:
        return anchor_route(reader=root, anchor=anchor, datasets_by_name=datasets_by_name).route
    except SlayerError:
        return None


def _attachment_route(
    *, root: SlayerDataset, item: "_ResolvedItem", routed: Dict[str, Any], datasets_by_name: Dict[str, SlayerDataset],
) -> KeyPath:
    """An attachment's route from ``root``: the anchor's route, else the tie-break-best route."""
    anchored = _anchored_route(root=root, dataset=item.dataset, datasets_by_name=datasets_by_name)
    return anchored if anchored is not None else routed[item.dataset].tokens


def _emit_recommend_path(
    hops: Sequence[PathToken], item: "_ResolvedItem", *, root: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> str:
    """``item`` as written when a query rooted at ``root`` reads it along ``hops``, else its explicit route from the
    root, re-aggregated functionally."""
    if _anchored_route(root=root, dataset=item.dataset, datasets_by_name=datasets_by_name) == tuple(hops):
        entity, _ = split_entity_agg_ref(item.input_item)
        if _entity_parts(entity) != (item.data_source, item.dataset, *item.segments()):
            return item.input_item
        core = _leaf_reference(item.dataset, *item.segments()[:-1], leaf=item.leaf)  # a datasource prefix is no query reference
        return core if item.suffix is None else functional_agg_text(source=core, suffix=item.suffix)
    core = _leaf_reference(root.spelling, *map(display_token, hops), *item.segments()[:-1], leaf=item.leaf)
    return core if item.suffix is None else functional_agg_text(source=core, suffix=item.suffix)


def _entity_parts(entity: str) -> Optional[Tuple[str, ...]]:
    """An entity reference's segments, a trailing ``.*`` kept as ``*``."""
    head, star = (entity[:-2], ("*",)) if entity.endswith(".*") else (entity, ())
    parts = entity_segments(head)
    return None if parts is None else (*parts, *star)


def _leaf_reference(*names: str, leaf: str) -> str:
    """The reference to ``leaf`` along ``names``; a ``*`` leaf the row-count source."""
    return f"{qualified_reference(*names)}.*" if leaf == "*" else qualified_reference(*names, leaf)


def _bare_metrics_recommendation(scoped: Dict[str, ModelScopedMetric]) -> PopulationRecommendation:
    """Every item a model-scoped metric: each reads its own datasets, so no population is needed."""
    sources = sorted({m.data_source for m in scoped.values()})
    if len(sources) > 1:
        raise ValueError(f"items span multiple datasources {sources}; pass items from a single datasource "
                         f"(optionally set data_source=...).")
    return PopulationRecommendation(
        data_source=sources[0], population=None, reachable=True,
        item_paths=[ItemPath(input_item=raw, path=m.name, attachment=True) for raw, m in scoped.items()],
        message="Every item is a model-scoped metric, which reads its own datasets: no population is needed.",
    )


def _resolve_root_hint(
    raw_hint: str | None, *, data_source: str, all_names: list[str]
) -> tuple[str, str] | None:
    """Resolve ``root_hint`` to ``(dataset, display)`` (display verbatim in diagnostics); raises if malformed."""
    if raw_hint is None:
        return None
    display = raw_hint.strip()
    if not display:
        return None
    *qualifier, dataset = entity_segments(display) or (display,)
    if qualifier and qualifier != [data_source]:
        raise ValueError(
            f"root_hint '{display}' must be a bare dataset name or "
            f"'{data_source}.<dataset>' within datasource '{data_source}'."
        )
    if dataset not in all_names:
        raise ValueError(
            f"root_hint '{display}' is not a dataset in datasource '{data_source}'."
        )
    return dataset, display


def _auto_root(
    valid: list[str], *, det: list["_ResolvedItem"], mentioned: set[str], datasets_by_name: dict[str, SlayerDataset],
) -> tuple[str | None, list[str]]:
    """The recommended root among ``valid`` roots, with the tied candidates when none is closest: the dimension
    anchor's rule over the field items; attachments alone prefer a mentioned dataset, then the name."""
    if not valid:
        return None, []
    if not det:
        return min(valid, key=lambda n: (0 if n in mentioned else 1, n)), []
    try:
        return select_anchor(items=[qualified_reference(r.dataset, *r.segments()) for r in det], viable=valid,
                             datasets_by_name=datasets_by_name, associate=True), []
    except PopulationInferenceError as e:
        return None, list(e.candidates)


def _build_recommend_coverage(
    all_names: list[str],
    items: list["_ResolvedItem"],
    reach_by_candidate: dict[str, dict[str, KeyPath]],
    *,
    force_include: set[str] | None = None,
) -> list[CandidateCoverage]:
    """Pareto frontier of partial-root candidates over ``items``.

    ``reach_by_candidate`` maps each candidate to input item → its path;
    ``force_include`` rows appear even if dominated.
    """
    forced = force_include or set()
    items_in_order = [r.input_item for r in items]

    candidates: list[tuple[str, set[str], dict[str, int]]] = []
    for name in all_names:
        paths = reach_by_candidate[name]
        reach = {it for it in items_in_order if it in paths}
        if not reach and name not in forced:
            continue
        candidates.append((name, reach, {it: len(paths[it]) for it in reach}))

    def dominates(a: tuple, b: tuple) -> bool:
        _an, ar, ah = a
        _bn, br, bh = b
        if ar > br:  # strict superset → covers strictly more
            return True
        if ar == br:  # same coverage, no path longer, at least one shorter
            return all(ah[m] <= bh[m] for m in ar) and any(ah[m] < bh[m] for m in ar)
        return False

    frontier = [
        c for c in candidates
        if c[0] in forced
        or not any(dominates(o, c) for o in candidates if o[0] != c[0])
    ]

    entries: list[tuple[CandidateCoverage, int]] = []
    for name, reach, hops in frontier:
        entries.append((
            CandidateCoverage(
                dataset_name=name,
                reachable_items=[it for it in items_in_order if it in reach],
                unreachable_items=[it for it in items_in_order if it not in reach],
            ),
            sum(hops.values()),
        ))
    entries.sort(key=lambda e: (-len(e[0].reachable_items), e[1], e[0].dataset_name))
    return [e[0] for e in entries]


def _merge_query_variables(
    *,
    outer: Optional[Dict[str, Any]],
    stage: Optional[Dict[str, Any]],
    runtime: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Merge variable layers per precedence ``runtime > stage > outer``."""
    return {**(outer or {}), **(stage or {}), **(runtime or {})}


def _refuse_view_source_measures(dataset: SlayerDataset) -> None:
    """Refuse a metric of query-backed ``dataset`` evaluating a source measure: its source is no measure relation."""
    found = measure_relation_of(dataset, dialect=dialect_for_ds_type(None))
    for metric in dataset.metrics:
        if reads_source_measure(portable_text(metric.expression)) and not isinstance(found, MeasureRelation):
            raise UnevaluableEntityError(entity=f"Metric {metric.name!r}", reason=source_measure_reason(found.reason))


def _check_view_metrics(dataset: SlayerDataset, *, fields: List[str]) -> None:
    """Each metric of query-backed ``dataset`` reads only the fields its final stage outputs."""
    heads = {n for r in dataset.relationships for n in (r.name, r.to) if n}
    problems = metric_dependency_problems(
        [(m.name, m.text) for m in dataset.metrics], aggregations=frozenset(a.name for a in dataset.aggregations),
        fields=frozenset(fields), relationship_path=lambda parts: parts[0] in heads,
    )
    for metric, problem in zip(dataset.metrics, problems):
        if problem is not None:
            raise QueryBackedMetricError(dataset=dataset.name, metric=metric.name or metric.text, reason=problem,
                                         fields=fields)


def _refuse_generated_annotations(dataset: SlayerDataset) -> None:
    """Refuse an annotation of query-backed ``dataset`` setting what its save generates, naming field and attributes."""
    for field in dataset.annotated_columns:
        if generated := set_generated(field):
            raise ValueError(
                f"Dataset '{dataset.name}': field '{field.name}' annotates an output column, whose "
                f"{', '.join(generated)} the backing query generates; remove {', '.join(generated)}, or declare a "
                f"field under another name.")


def _refuse_unmatched_annotations(dataset: SlayerDataset, *, columns: Iterable[str]) -> None:
    """Refuse an annotation of query-backed ``dataset`` naming no output column among ``columns``."""
    missing = [f.name for f in dataset.annotated_columns if f.name not in set(columns)]
    if missing:
        raise ValueError(f"Dataset '{dataset.name}': {', '.join(repr(n) for n in missing)} annotate(s) no output "
                         f"column of its backing query.")


def _refuse_undetermined_keys(dataset: SlayerDataset, *, determined: List[List[str]],
                              basis: Optional[KeyBasis] = None) -> None:
    """A ``DatasetKeyError`` for a key of query-backed ``dataset`` that its backing query does not determine, naming
    what stops it: a member a declared field takes the name of, else what its last stage's key ``basis`` tells."""
    taken = {f.name for f in dataset.declared_fields}
    keys = {frozenset(k) for k in determined}
    given = [("primary_key", list(dataset.primary_key))] if dataset.primary_key else []
    given += [(f"unique_keys[{i}]", list(k)) for i, k in enumerate(dataset.unique_keys)]
    for label, members in given:
        if frozenset(members) not in keys:
            loss, text = _key_cause(members, taken=taken, basis=basis)
            reason = "its backing query does not determine it"
            raise DatasetKeyError(dataset=dataset.name, key=label, members=members,
                                  reason=reason if text is None else f"{reason}: {text}",
                                  suggestion="declare only a key the backing query determines, or none",
                                  **(loss.model_dump(exclude_none=True) if loss is not None else {}))


def _key_cause(members: List[str], *, taken: Set[str], basis: Optional[KeyBasis],
               ) -> Tuple[Optional[KeyLoss], Optional[str]]:
    """What stops ``members`` being a key, and its text: a member a declared field takes (``taken``) the name of, else
    what ``basis`` tells."""
    rewritten = next((m for m in members if m in taken), None)
    if rewritten is not None:
        return KeyLoss(member=rewritten), f"a declared field takes member {rewritten!r}'s name"
    loss = basis.loss(members) if basis is not None else None
    return loss, loss.text if loss is not None else None


def _stored_rows(bundle: ResolvedSourceBundle) -> ResolvedSourceBundle:
    """``bundle`` with each stored inferred stage it may splice anchored at its pin (an unpinned stage with no
    dimensions at the unit; a pin of the spine at its other dimensions' anchor)."""
    supplies: Dict[Tuple[str, str], RowSupply] = {}
    anchors: Dict[Tuple[str, str], StageAnchor] = {}
    datasets = bundle.datasets_by_name
    taken = {*datasets, *bundle.query_backed}
    stored_identities: Dict[str, Dict[str, str]] = {}
    for name, dataset in bundle.query_backed.items():
        stages = topologically_order_stages(list(dataset.source_queries or []))
        identities = stored_identities[name] = stage_identities(
            [s.name for s in stages[:-1] if s.name], dataset=name, taken=taken)
        taken |= set(identities.values())
        for stage in query_stages(stages):
            siblings = {n: i for n, i in identities.items() if n != stage.name}
            found = _stored_stage_rows(stage, datasets_by_name=datasets, siblings=siblings)
            if found is not None:
                key = (name, stage.name or ROOT_STAGE)
                supplies[key], anchor = found
                if anchor is not None:
                    anchors[key] = anchor
    return bundle.model_copy(update={"stored_supplies": supplies, "stored_anchors": anchors,
                                     "stored_identities": stored_identities})


def _stored_stage_rows(
    stage: SlayerQuery, *, datasets_by_name: Dict[str, SlayerDataset], siblings: Dict[str, str],
) -> Optional[Tuple[RowSupply, Optional[StageAnchor]]]:
    """A stored inferred stage's row supply flags, and its anchor when its metrics plan its rows; ``None`` for an
    anchored stage (whose rows are its population's). ``siblings``: its sibling stages' names → identities."""
    pin = stage.population_name
    spine = is_spine_query(stage)
    if isinstance(stage.population, JoinedRelation):
        return None
    if pin is None:
        if spine or stage.dimensions or stage.time_dimensions:
            return None
        host = inferred_host(stage, anchor=DimensionAnchor(), siblings=siblings)
        return (RowSupply(unit=True), StageAnchor(host=host)) if host is not None else None
    if not stage.population_inferred or (pin not in datasets_by_name and pin != TIME_SPINE_DATASET):
        return None
    if spine:
        return _stored_spine_rows(stage, pin=pin, datasets_by_name=datasets_by_name)
    if not stage.distinct_dimension_values or not stage.metrics:
        return RowSupply(anchor=pin), None
    return RowSupply(), StageAnchor(datasets=(pin,), host=pin)


def _stored_spine_rows(
    stage: SlayerQuery, *, pin: str, datasets_by_name: Dict[str, SlayerDataset],
) -> Tuple[RowSupply, Optional[StageAnchor]]:
    """A stored inferred spine stage: anchored at its pin, a pin of the spine at its other dimensions' anchor (none:
    the spine's own rows)."""
    if pin != TIME_SPINE_DATASET:
        return RowSupply(), StageAnchor(datasets=(pin,), host=pin)
    found = spine_pin_anchor(stage, datasets_by_name=datasets_by_name)
    datasets = found.required()
    return RowSupply(), StageAnchor(datasets=datasets, linkages=found.linkages,
                                    host=datasets[0]) if datasets else None


#: ``row_sources`` of a stage with no dimensions.
UNIT_ROWS = "unit"


def _row_sources(inference: "_Inference", *, planned: PlannedQuery, displays: Dict[str, StageDisplay],
                 root: str) -> List[str]:
    """The datasets supplying the main query's rows: its row plan's when its metrics plan them."""
    fills = [f.cells.source_relation for f in planned.row_supply.fills] if planned.row_supply is not None else []
    if root not in inference.anchors or planned.row_plan is None:
        sources = list(inference.row_sources)
    else:
        sources = list(planned.row_plan.row_sources)
    return list(dict.fromkeys(displays[s].name if s in displays else s for s in [*sources, *fills]))


def _inferred_rows(
    found: "_StageInference", *, free: SlayerQuery, anchor: DimensionAnchor, siblings: Dict[str, str],
) -> "_StageInference":
    """An inferred stage's host, with its rows decided here when its metrics play no part (raw rows, no
    metrics), else its anchor for its row plan. ``siblings``: its sibling stages' names → identities."""
    query = found.query

    def hosted(host: str, **update: Any) -> "_StageInference":
        return found.model_copy(update={
            "query": query.model_copy(update={"population": host, "population_inferred": True}), **update})

    if not free.distinct_dimension_values:
        (host, *_rest) = anchor.required()
        return hosted(host, supply=RowSupply(anchor=host), row_sources=[host], reported=host)
    if not (free.dimensions or free.time_dimensions):
        host = inferred_host(free, anchor=anchor, siblings=siblings)
        if host is None:
            anchor.required()
            raise NoRowSourceError(metrics=[m.alias or m.metric for m in free.metrics or []])
        return hosted(host, supply=RowSupply(unit=True), anchor=StageAnchor(host=host), reported=None)
    if not free.metrics:
        datasets = anchor.required()
        if anchor.linkages:
            # A linkage's cells are a supply of their own, read from its reader.
            return hosted(datasets[0], supply=RowSupply(), anchor=StageAnchor(
                datasets=datasets, linkages=anchor.linkages, host=datasets[0]))
        return hosted(datasets[0], supply=RowSupply(product=len(datasets) > 1,
                                                    anchor=datasets[0] if len(datasets) == 1 else None),
                      row_sources=sorted(datasets))
    host = inferred_host(free, anchor=anchor, siblings=siblings)
    if host is None:
        anchor.required()
        raise ValueError("an inferred query with metrics names no dataset")
    return hosted(host, supply=RowSupply(), anchor=StageAnchor(
        datasets=anchor.datasets, linkages=anchor.linkages, error=anchor.error, host=host))


def _displayed(anchor: DimensionAnchor, *, names: Mapping[str, str]) -> Optional[str]:
    """``anchor``'s display, each sibling stage named by its name, not its identity."""
    def name(dataset: str) -> str:
        return names.get(dataset, dataset)

    return anchor.model_copy(update={
        "datasets": tuple(map(name, anchor.datasets)),
        "linkages": tuple(link.model_copy(update={"reader": name(link.reader), "datasets": tuple(map(name, link.datasets))})
                          for link in anchor.linkages)}).display


def _reported_population(reported: Optional[str], *, query: SlayerQuery,
                         displays: "Mapping[str, StageDisplay]") -> Optional[str]:
    """The population a statement reports: a stage by its name, a spine query's as the spine × it."""
    population = displays[reported].name if reported is not None and reported in displays else reported
    if is_spine_query(query) and population != TIME_SPINE_DATASET:
        return f"{TIME_SPINE_DATASET} × {population}"
    return population


def _filled_population(population: Optional[str], *, query: SlayerQuery) -> Optional[str]:
    """A query's reported population: each filled dimension as written, then its rows' population (semantics 12.6)."""
    unfilled = unfilled_query(query)
    fills = [e.fill.written for e in [*(unfilled.dimensions or []), *(unfilled.time_dimensions or [])]
             if e.fill is not None and not (e.fill.values is None and reads_spine(e.field))]
    if not fills:
        return population
    return " × ".join([*fills, *([population] if population is not None else [])])


class _SiblingLender:
    """Each stage's siblings as inference reads them; a sibling naming no population lends its inferred one (as
    written when inference fails, or on a cycle: refused where the stage plans)."""

    def __init__(self, engine: "SlayerQueryEngine", *, named: Mapping[str, SlayerQuery],
                 displays: "Mapping[str, StageDisplay]", data_source: Optional[str],
                 reads: Dict[str, Set[str]], sets: FrozenSet[str] = frozenset()) -> None:
        self.engine, self.named, self.data_source, self.reads, self.sets = engine, named, data_source, reads, sets
        self.displays = {ident: d.name for ident, d in displays.items()}
        self.lent: Dict[str, Optional[SlayerQuery]] = {}
        self._naming: Dict[FrozenSet[str], Dict[str, SlayerDataset]] = {}

    async def siblings(self, own: Optional[str], *, visiting: FrozenSet[str] = frozenset()) -> Dict[str, SiblingStage]:
        others = [(ident, name) for ident, name in self.displays.items() if own not in (ident, name)]
        stages = dict(self.named)
        for ident, _ in others:
            if (stage := await self._stage(ident, visiting=visiting)) is not None:
                stages[ident] = stage
        naming = await self._datasets(list(stages.values())) if others else {}
        return {name: read_stage(ident, stage=stages.get(ident), named=stages, displays=self.displays, sets=self.sets,
                                 naming=naming)
                for ident, name in others}

    async def _datasets(self, stages: List[SlayerQuery]) -> Dict[str, SlayerDataset]:
        """The datasets ``stages``' output names are read over (lent populations included), loaded once per set of
        populations."""
        populations = frozenset(p for s in stages if (p := s.population_name))
        if populations not in self._naming:
            self._naming[populations] = await stage_naming_datasets(self.engine.storage, stages,
                                                                    data_source=self.data_source)
        return self._naming[populations]

    async def _stage(self, ident: str, *, visiting: FrozenSet[str]) -> Optional[SlayerQuery]:
        stage = self.named.get(ident)
        if stage is None or stage.population is not None or ident in visiting:
            return stage
        if ident not in self.lent:
            self.lent[ident] = await self._lent(stage, ident=ident, visiting=visiting)
        return self.lent[ident]

    async def _lent(self, stage: SlayerQuery, *, ident: str, visiting: FrozenSet[str]) -> SlayerQuery:
        try:
            found = await self.engine._infer_population_of(
                query=stage, data_source=self.data_source, reads=self.reads,
                siblings=await self.siblings(ident, visiting=visiting | {ident}),
            )
        except SlayerError:  # raised where the stage itself is inferred
            return stage
        return stage if found.pin is None else stage.model_copy(update={"population": found.pin})


def _collect_rows(key: str, inferred: "_StageInference", *, supplies: Dict[str, RowSupply],
                  anchors: Dict[str, StageAnchor], pins: Dict[str, Optional[str]]) -> None:
    """Record stage ``key``'s inferred row supply, pin and anchor."""
    if inferred.supply is not None:
        supplies[key] = inferred.supply
        pins[key] = inferred.pin
    if inferred.anchor is not None:
        anchors[key] = inferred.anchor


def _composite_item_boundary(*, composite: str, parts: Sequence[str], name: CompositeName | None,
                             member: ResolvedMember | None, resolution: Resolution) -> CompositeBoundaryError:
    """The refusal of a recommend item ``parts`` reading past what composite ``composite`` reaches."""
    if name is None:
        place, segment = composite, parts[1]
    else:
        place, segment = f"{composite}.{parts[1]}", parts[2] if len(parts) > 2 else parts[1]
    return CompositeBoundaryError(composite=composite, place=place, segment=segment,
                                  reachable=resolution.reachable() if member is None else member.fields)


def _with_default_order(query: SlayerQuery) -> SlayerQuery:
    """``query`` ordered by its projected dimensions, ascending, in result-column order, when it has no order.

    Each item is spelled as its dimension is declared, so it binds onto the projected value.
    """
    if query.order or query.distinct_dimension_values is False:
        return query
    dimensions = [
        dataset_order_text(d) or (
            ref.spelling if (ref := d.ref) is not None and not d.is_computed else spelled_name(d.alias) if d.alias
            else d.field)
        for d in query.dimensions or []
    ]
    time_dimensions = [
        f"date_trunc('{td.granularity.value if isinstance(td.granularity, TimeGranularity) else td.granularity}', "
        f"{td.field})"
        for td in query.time_dimensions or []
    ]
    fields = [*dimensions, *time_dimensions]
    if not fields:
        return query
    return query.model_copy(update={"order": [OrderItem.model_validate({"field": c, "implied": True}) for c in fields]})


def _sql_safety_reject_reason(safety: str) -> str | None:
    """Save-time reject reason for a classified ``dataset.sql``, or None to admit it."""
    if safety == "modifying":
        return "dataset SQL must be a read-only query; it is not a plain SELECT"
    if safety == "unparseable":
        return "dataset SQL could not be parsed for a read-only check"
    return None


def _substitute_dataset_sql_surfaces(
    *, dataset: SlayerDataset, variables: dict[str, Any], dialect: SqlDialect
) -> SlayerDataset:
    """Copy of ``dataset`` with ``{var}`` bound as literals into its four Mode-A surfaces (no-op when unneeded; never
    mutates input)."""
    return substitute_dataset_sql_surfaces(dataset=dataset, variables=variables,
                                           bind_mode_a=partial(bind_mode_a, dialect=dialect), runs=dialect.sqlglot_name)


def _render_probe_dataset(dataset: SlayerDataset, *, dialect: SqlDialect) -> SlayerDataset:
    """Substitute a template dataset's own ``query_variables`` defaults for type-probing (raises on
    an undefaulted Mode-A variable); metrics are dropped, since the probe reads fields only."""
    dataset = dataset.model_copy(update={"metrics": []}) if dataset.metrics else dataset
    if dataset.source_dataset_origin is not None:
        return dataset
    bound = _substitute_dataset_sql_surfaces(dataset=dataset, variables=dataset.query_variables, dialect=dialect)
    error = bound.binding_error or next((f.binding_error for f in bound.fields if f.binding_error), None)
    if error is not None:
        raise error
    return bound


def _stage_labels(*, stages, displays=None) -> List[str]:
    """Each stage's user-facing pointer; part of the dedup identity (distinguishes same-text stages)."""
    displays = displays or {}
    return [
        displays[q.name].label if q.name in displays else stage_label(name=q.name, index=i)
        for i, q in enumerate(stages)
    ]


def _collect_broadcast_warnings(
    *, planned_list, stages=None, displays=None, labels=None,
) -> List[BroadcastGrainWarningPayload]:
    """One broadcast payload per ``(stage location, metric label)``; dimensions unioned, the first attach's
    replacement named."""
    dims_by_key: "dict[tuple[str, str], list[tuple[str, str]]]" = {}
    replacement_of: "dict[tuple[str, str], tuple[Optional[str], list[str]]]" = {}
    if labels is None:
        labels = _stage_labels(stages=stages, displays=displays)
    for planned, location in zip(planned_list, labels):
        for attach in _walk_regroup_attaches(planned):
            metric = attach.broadcast_metric
            if not metric:
                continue
            dims = dims_by_key.setdefault((location, metric), [])
            replacement_of.setdefault((location, metric), (attach.broadcast_call, attach.broadcast_partition_by))
            seen = {d for d, _ in dims}
            for dim, reason in attach.broadcast_dimensions:
                if dim not in seen:
                    dims.append((dim, reason))
                    seen.add(dim)
    return [
        _broadcast_payload(
            metric=metric, location=location, dims=dims, replacement=replacement_of[(location, metric)],
        )
        for (location, metric), dims in dims_by_key.items()
    ]


def _broadcast_payload(
    *, metric: str, location: str, dims: "list[tuple[str, str]]", replacement: "tuple[Optional[str], list[str]]",
) -> BroadcastGrainWarningPayload:
    call, partition_by = replacement
    payload = BroadcastGrainWarningPayload(
        metric=metric, location=location, partition_by=partition_by,
        dimensions=[BroadcastDimension(dimension=d, reason=r) for d, r in dims],
    )
    if call is not None:
        payload.hint = broadcast_hint(call=call, partition_by=partition_by)
    return payload


def _collect_associated_warnings(
    *, planned_list, stages=None, displays=None, labels=None,
) -> List[AssociatedWarningPayload]:
    """One associated payload per ``(stage location, metric label)``; dimensions unioned."""
    dims_by_key: "dict[tuple[str, str], list[str]]" = {}
    keys_by_key: "dict[tuple[str, str], list[NonCellKey]]" = {}
    if labels is None:
        labels = _stage_labels(stages=stages, displays=displays)
    for planned, location in zip(planned_list, labels):
        for attach in _walk_regroup_attaches(planned):
            metric = attach.associated_metric
            if not metric:
                continue
            dims = dims_by_key.setdefault((location, metric), [])
            for dim in attach.associated_dimensions:
                if dim not in dims:
                    dims.append(dim)
            keys = keys_by_key.setdefault((location, metric), [])
            keys.extend(k for k in attach.associated_non_cell_keys if k not in keys)
    return [
        AssociatedWarningPayload(metric=metric, location=location, dimensions=dims,
                                 non_cell_keys=keys_by_key[(location, metric)])
        for (location, metric), dims in dims_by_key.items()
    ]


def _metrics_as_written(warnings: List[AnySlayerWarning], *, plans: List[PlannedQuery]) -> List[AnySlayerWarning]:
    """``warnings`` with each metric a hidden aggregate names by a generated dataset name spelled as its query spells
    that dataset (a joined population's alias), one warning per text."""
    spelled = {d.name: d.spelling for p in plans if p.stage_bundle is not None
               for d in p.stage_bundle.referenced_datasets if d.spelling != d.name}
    out: Dict[str, AnySlayerWarning] = {}
    for w in warnings:
        metric = getattr(w, "metric", None)
        head = next((n for n in spelled if isinstance(metric, str) and metric.startswith(f"{n}.")), None)
        if head is not None and isinstance(metric, str):
            w = w.model_copy(update={"metric": f"{spelled[head]}{metric[len(head):]}"})
        out.setdefault(f"{type(w).__name__} {w.model_dump_json()}", w)
    return list(out.values())


def _collect_unrelated_warnings(*, planned_list, labels) -> List[UnrelatedDatasetWarningPayload]:
    """One unrelated-dataset payload per ``(stage location, dataset)``; metrics unioned."""
    found: "dict[tuple[str, str], tuple[str, list[str]]]" = {}
    for planned, location in zip(planned_list, labels):
        for attach in _walk_regroup_attaches(planned):
            if attach.unrelated_dataset is None:
                continue
            _population, metrics = found.setdefault(
                (location, attach.unrelated_dataset), (attach.unrelated_population or "", []),
            )
            metrics.extend(m for m in attach.unrelated_metrics if m not in metrics)
        _dimensionless_components(planned, location=location, found=found)
    return [
        UnrelatedDatasetWarningPayload(dataset=dataset, population=population or None, metrics=metrics,
                                       location=location)
        for (location, dataset), (population, metrics) in found.items()
    ]


def _dimensionless_components(
    planned: PlannedQuery, *, location: str, found: "dict[tuple[str, str], tuple[str, list[str]]]",
) -> None:
    """In an inferred stage without dimensions, unrelated measure homes are symmetric: one entry per home, none
    naming a population (the host is the planner's choice)."""
    supply = planned.stage_bundle.row_supply if planned.stage_bundle is not None else None
    host = planned.render_source_dataset
    entries = [k for k in found if k[0] == location]
    if supply is None or not supply.unit or not entries or host is None:
        return
    unrelated = {m for k in entries for m in found[k][1]}
    slots = {s.id: s for s in planned.slots}
    own = [name for sid in planned.projection if (name := slots[sid].public_name) and name not in unrelated]
    for k in entries:
        found[k] = ("", found[k][1])
    found[(location, host.name)] = ("", own)


def _collect_degenerate_warnings(
    *, planned_list, stages=None, displays=None, labels=None,
) -> List[DegenerateReaggregationWarningPayload]:
    """One degenerate-re-aggregation payload per ``(location, metric)``."""
    seen: set = set()
    out: List[DegenerateReaggregationWarningPayload] = []
    if labels is None:
        labels = _stage_labels(stages=stages, displays=displays)
    for planned, location in zip(planned_list, labels):
        for attach in _walk_regroup_attaches(planned):
            metric = attach.degenerate_metric
            if not metric:
                continue
            identity = (location, metric)
            if identity in seen:
                continue
            seen.add(identity)
            out.append(DegenerateReaggregationWarningPayload(
                metric=metric, location=location,
                operand_grain=list(attach.degenerate_operand_grain),
                outer_grain=list(attach.degenerate_outer_grain),
            ))
    return out


def _attach_semi_join_texts(attach) -> Iterator[str]:
    """Non-empty semi-join-pushed filter texts on an attach's producer plan, plus
    an association producer's inlined reachable-but-unsafe conjunct texts — both
    surface the same informational entry."""
    for group in getattr(attach.producer_plan, "semi_join_filters", None) or ():
        yield from (text for text in group.filter_texts if text)
    yield from (
        text
        for text in getattr(attach, "association_restricted_filter_texts", None) or ()
        if text
    )


def _population_pushed_entries(planned) -> Iterator[Tuple[Optional[str], str]]:
    """The population's own restriction: a top-level plan's semi-join groups name
    no aggregate (metric=None)."""
    for group in getattr(planned, "semi_join_filters", None) or ():
        for text in group.filter_texts:
            if text:
                yield None, text


def _attach_pushed_entries(planned) -> Iterator[Tuple[str, str]]:
    """Semi-join-pushed entries for each regroup attach, one per (public metric,
    filter text) — a producer may carry several public metrics under one push."""
    for attach in _walk_regroup_attaches(planned):
        metrics = attach.population_semi_join_metrics or [
            attach.semi_join_metric or attach.broadcast_metric
            or attach.associated_metric or attach.alias_hint or "<aggregate>"
        ]
        for text in _attach_semi_join_texts(attach):
            for metric in metrics:
                yield metric, text


def _collect_semi_join_pushed_warnings(
    *, planned_list, stages=None, displays=None, labels=None,
) -> List[SemiJoinPushedWarningPayload]:
    """Response-only informational entries for semi-join-pushed conjuncts; one per
    ``(location, aggregate, filter text)``."""
    seen: set = set()
    out: List[SemiJoinPushedWarningPayload] = []
    if labels is None:
        labels = _stage_labels(stages=stages, displays=displays)
    for planned, location in zip(planned_list, labels):
        entries = (
            *_population_pushed_entries(planned),
            *_attach_pushed_entries(planned),
        )
        for metric, text in entries:
            identity = (location, metric, text)
            if identity in seen:
                continue
            seen.add(identity)
            out.append(SemiJoinPushedWarningPayload(
                metric=metric, location=location, filter_text=text,
            ))
    return out


#: Each response warning payload type with the Python ``UserWarning`` carrying it, matched in order.
_PYTHON_CARRIERS: Tuple[Tuple[type, Callable[[Any], Warning]], ...] = (
    (BroadcastGrainWarningPayload, lambda w: BroadcastGrainWarning(
        metric=w.metric, reason=w.dimensions[0].reason if w.dimensions else "", payload=w)),
    (AssociatedWarningPayload, lambda w: AssociatedGrainWarning(
        metric=w.metric, dimensions=", ".join(w.dimensions), payload=w)),
    (WholePeriodsNonNestingWarningPayload, SlayerWholePeriodsWarning),
    (WholeListWarning, SlayerWholeListWarning),
    (UnrelatedDatasetWarningPayload, SlayerUnrelatedDatasetWarning),
    (LibraryNameShadowWarning, SlayerLibraryNameShadowWarning),
    (NameCollisionWarning, SlayerNameCollisionWarning),
    (DateOnlyMidnightWarning, SlayerDateOnlyMidnightWarning),
    (TimeZoneUndeclaredWarning, SlayerTimeZoneUndeclaredWarning),
    (AbsentValueWarning, SlayerAbsentValueWarning),
)


def _emit_python_warnings(response) -> None:
    """Emit one Python ``UserWarning`` per response warning that has a carrier; a SLayer SQL statement raises its
    absent-value and whole-list warnings itself."""
    for w in response.warnings or ():
        if isinstance(w, (AbsentValueWarning, WholeListWarning)) and restates_warnings():
            continue
        carrier = next((make for kind, make in _PYTHON_CARRIERS if isinstance(w, kind)), None)
        if carrier is not None:
            _warnings_module.warn(carrier(w), stacklevel=outside_stacklevel())


def _projection_ordered(expected: List[str], rows: List[Dict[str, Any]]) -> List[str]:
    """The result's columns in projection order, never a row's key order: the expected ones a row carries, then any
    others it carries."""
    if not rows:
        return list(expected)
    keys = list(rows[0])
    return [c for c in expected if c in rows[0]] + [k for k in keys if k not in expected]


class SlayerResponse(BaseModel):
    """Response from a SLayer query."""

    data: List[Dict[str, Any]]
    columns: List[str] = PydanticField(default_factory=list)
    #: The rows by position, in column order: a strict SQL result binding's, whose names may repeat.
    rows: List[List[Any]] = PydanticField(default_factory=list)
    #: A strict result's columns in order, with their expressions, SQL names, labels and formats.
    result_columns: List[ResultColumn] = PydanticField(default_factory=list)
    sql: Optional[str] = None
    attributes: ResponseAttributes = PydanticField(default_factory=ResponseAttributes)
    # Query advisories, discriminated on ``kind``; empty for a clean query.
    warnings: List[AnySlayerWarning] = PydanticField(default_factory=list)
    # The effective population dataset and whether it was inferred.
    population: Optional[str] = None
    population_inferred: bool = False
    # The datasets supplying the rows (``["unit"]`` with no dimensions).
    row_sources: List[str] = PydanticField(default_factory=list)
    # The query's time zone (its final stage's): the wall clock timestamps are bucketed and returned in.
    time_zone: Optional[str] = None
    # The datasource the query ran on; never serialized.
    datasource: Optional[DatasourceConfig] = PydanticField(default=None, exclude=True, repr=False)
    # Each result column's planned datatype; never serialized.
    column_types: Dict[str, DataType] = PydanticField(default_factory=dict, exclude=True, repr=False)
    # The result columns of a SLayer SQL statement that are measure columns; never serialized.
    measure_columns: List[str] = PydanticField(default_factory=list, exclude=True, repr=False)

    @model_validator(mode="after")
    def _populate_fields(self) -> "SlayerResponse":
        if not self.columns and self.data:
            self.columns = list(self.data[0].keys())
        return self

    @property
    def row_count(self) -> int:
        return len(self.rows) if self.rows else len(self.data)

    def positional_rows(self) -> List[List[Any]]:
        """Every row's values in column order."""
        if self.rows:
            return self.rows
        return [[row.get(c, "") for c in self.columns] for row in self.data]

    def column_formats(self) -> List[Optional[NumberFormat]]:
        """Each column's number format, by position."""
        if self.result_columns:
            return [c.format for c in self.result_columns]
        return [fm.format if (fm := self.attributes.get(c)) is not None else None for c in self.columns]

    def displayed(self) -> "SlayerResponse":
        """A copy whose numeric cells with a number format hold their display text instead."""
        formats = self.column_formats()
        by_name = dict(zip(self.columns, formats))
        data = [{k: _display_value(v, by_name.get(k)) for k, v in row.items()} for row in self.data]
        rows = [[_display_value(v, fmt) for v, fmt in zip(row, formats)] for row in self.rows]
        return self.model_copy(update={"data": data, "rows": rows})

    def text_rows(self) -> List[List[str]]:
        """Every row's cells in their text form, in column order."""
        return [[encode_text(value) for value in row] for row in self.positional_rows()]

    def formatted_rows(self) -> List[List[str]]:
        """Every row's cells as text in column order, each number in its column's format."""
        formats = self.column_formats()
        return [[encode_text(_display_value(v, fmt)) for v, fmt in zip(row, formats)] for row in self.positional_rows()]

    def to_markdown(self, *, formatted: bool = False) -> str:
        """The rows as a Markdown table: exact cells, or display-formatted numbers with ``formatted``."""
        if not self.data and not self.rows:
            return "No results."
        header = "| " + " | ".join(self.columns) + " |"
        separator = "| " + " | ".join("---" for _ in self.columns) + " |"
        cells = self.formatted_rows() if formatted else self.text_rows()
        body_lines = ["| " + " | ".join(row) + " |" for row in cells]
        return "\n".join([header, separator] + body_lines)


def _display_value(value: Any, fmt: Optional[NumberFormat]) -> Any:
    if fmt is not None and isinstance(value, (int, float, decimal.Decimal)) and not isinstance(value, bool):
        return format_number(value=value, format_spec=fmt)
    return value


class _StatementDatasources:
    """A statement's datasources, each pinned at its first lookup, so all its reads of one share one reading."""

    def __init__(self, storage: StorageBackend, *, pinned: Optional[DatasourceConfig] = None) -> None:
        self._storage = storage
        self._found: Dict[str, Optional[DatasourceConfig]] = {} if pinned is None else {pinned.name: pinned}

    async def get(self, name: str) -> Optional[DatasourceConfig]:
        if name not in self._found:
            found = await self._storage.get_datasource(name)
            self._found[name] = found.pinned() if found is not None else None
        return self._found[name]


class _Prepared(BaseModel):
    """DB-free product of ``_prepare_pipeline``; ``sql`` is the final rewritten SQL, ds-fingerprint computed lazily."""

    model_config = PydanticConfigDict(arbitrary_types_allowed=True)

    sql: str
    dialect: str
    datasource: DatasourceConfig
    #: The physical tables the executed statement reads (cache invalidation).
    tables: List[NormalizedTable] = PydanticField(default_factory=list)
    resolved_data_source: Optional[str] = None
    attributes: Any
    expected_columns: List[str]
    #: The result columns planned as a time of day.
    time_columns: List[str] = PydanticField(default_factory=list)
    #: Each result column's planned datatype.
    column_types: Dict[str, DataType] = PydanticField(default_factory=dict)
    #: The result columns planned as a list, each with its element type.
    list_columns: Dict[str, Optional[DataType]] = PydanticField(default_factory=dict)
    # The persisted datasets the statement reads (drift-attribution scope).
    touched: Set[str]
    # The elements of those datasets it reads (drift attribution).
    reads: StatementReads = PydanticField(default_factory=StatementReads)
    dataset: InstanceOf[SlayerDataset]
    slack_warnings: List[Any] = PydanticField(default_factory=list)
    population: Optional[str] = None
    population_inferred: bool = False
    row_sources: List[str] = PydanticField(default_factory=list)
    #: The SQL evaluates ``now()`` / ``current_date()`` / ``current_time()``: its result must never be cached.
    reads_clock: bool = False
    time_zone: Optional[str] = None
    #: The zones the statement converts between.
    zones: List[str] = PydanticField(default_factory=list)


def _zones_in_play(rendered: "_Rendered") -> set[str]:
    """Every zone a statement may convert between: its stages' zones and the source zones its datasets declare."""
    bundles = [rendered.bundle, *(b for p in rendered.emitted_list if (b := p.statement_bundle) is not None)]
    zones = {b.time_zone for b in bundles} | {rendered.datasource.time_zone}
    zones |= {f.time_zone for b in bundles for d in b.datasets_by_name.values() for f in d.fields}
    return {z for z in zones if z is not None and z != CIVIL}


class _Rendered(BaseModel):
    """One planned statement tree, before policy, response metadata and its render."""

    model_config = PydanticConfigDict(arbitrary_types_allowed=True)

    built: PlannedStatement
    dialect: str
    datasource: DatasourceConfig
    bundle: ResolvedSourceBundle
    planned_list: List[PlannedQuery]
    # The stages the SQL emits (a spliced stage nothing reads is pruned).
    emitted_list: List[PlannedQuery]
    dataset: InstanceOf[SlayerDataset]
    # Datasets whose relations the final statement contains, plus the spliced ones.
    reads: Set[str] = PydanticField(default_factory=set)
    element_reads: StatementReads = PydanticField(default_factory=StatementReads)
    warnings: List[Any] = PydanticField(default_factory=list)
    population: Optional[str] = None
    population_inferred: bool = False
    row_sources: List[str] = PydanticField(default_factory=list)

    @property
    def statement(self) -> exp.Select:
        return self.built.statement


class _PreparedStatement(BaseModel):
    """One statement as planning takes it: its final ``query`` and ``named`` stages (``sets`` its set queries), the
    bundle they bind against (``unresolved``: before its types were resolved), and what preparing it found."""

    model_config = PydanticConfigDict(arbitrary_types_allowed=True)

    query: InstanceOf[SlayerQuery]
    named: Dict[str, InstanceOf[SlayerQuery]]
    sets: Dict[Optional[str], Any]
    unresolved: ResolvedSourceBundle
    bundle: ResolvedSourceBundle
    datasource: DatasourceConfig
    dialect: str
    warnings: List[Any] = PydanticField(default_factory=list)
    inference: Any = None
    stage_displays: Dict[str, Any] = PydanticField(default_factory=dict)
    dataset: InstanceOf[SlayerDataset]


class _StageInference(BaseModel):
    """One stage planned from its population; ``supply`` set when its rows are inferred (semantics 12.4)."""

    query: InstanceOf[SlayerQuery]
    data_source: Optional[str] = None
    reported: Optional[str] = None
    supply: Optional[RowSupply] = None
    # Its anchor, when its metrics plan its rows (and its row sources).
    anchor: Optional[StageAnchor] = None
    row_sources: List[str] = PydanticField(default_factory=list)
    # The anchor a save pins as the stage's population.
    pin: Optional[str] = None


class _Inference(BaseModel):
    """A statement's stages planned from their populations, and what the main query reports."""

    query: InstanceOf[SlayerQuery]
    named_queries: Dict[str, InstanceOf[SlayerQuery]]
    population: Optional[str] = None
    population_inferred: bool = False
    data_source: Optional[str] = None
    row_sources: List[str] = PydanticField(default_factory=list)
    supplies: Dict[str, RowSupply] = PydanticField(default_factory=dict)
    anchors: Dict[str, StageAnchor] = PydanticField(default_factory=dict)
    pins: Dict[str, Optional[str]] = PydanticField(default_factory=dict)


class _QueryBackedExpansion(BaseModel):
    """A query-backed dataset planned as one statement tree, read as a virtual dataset over its root stage."""

    model_config = PydanticConfigDict(arbitrary_types_allowed=True)

    name: str
    rendered: _Rendered
    stage_schema: StageSchema
    #: Canonical field name → its length-fitted alias.
    fit_map: Dict[str, str]
    #: The names its declared fields take, which no key it reads as may use.
    declared: FrozenSet[str] = frozenset()

    def virtual_dataset(self, *, sql: Optional[str] = None) -> SlayerDataset:
        """The virtual dataset over the root stage, reading ``sql`` (else the stage relation)."""
        source = self.rendered.bundle.population
        assert source is not None
        return dataset_from_stage_schema(
            name=self.name,
            schema=self.stage_schema,
            data_source=source.data_source,
            sql=sql,
            field_sql={c.name: self.fit_map.get(c.name, c.name) for c in self.stage_schema.fields},
            default_time_dimension=source.effective_default_time_dimension,
            declared_names=self.declared,
        )


def _granularity_conflict_warnings(
    *, planned_list: List[PlannedQuery], labels: List[str],
) -> List[WholePeriodsNonNestingWarningPayload]:
    """One payload per non-nesting ``whole_periods_only`` granularity pair, per stage."""
    return [
        WholePeriodsNonNestingWarningPayload(
            field=c.field, granularities=[str(g) for g in c.granularities], location=location,
        )
        for planned, location in zip(planned_list, labels)
        for c in planned.granularity_conflicts
    ]


def _plan_label(*, planned: PlannedQuery, index: int, root: Optional[SlayerQuery]) -> str:
    """A planned stage's user-facing pointer (``root`` given for the root plan)."""
    if root is not None:
        return stage_label(name=root.name, index=index)
    return planned.stage_schema.label if planned.stage_schema is not None else stage_label(name=None, index=index)


def _bare_source_name(key: ValueKey) -> Optional[str]:
    """The field ``key``'s source reads directly (a bare field), else ``None``."""
    src = key.source if isinstance(key, (AggregateKey, TimeTruncKey, CastKey, ListSetKey)) else None
    if isinstance(src, FieldKey):
        return src.leaf or None
    return src.field_name if isinstance(src, FieldSqlKey) else None


def _reject_expressions_unparseable_everywhere(dataset: SlayerDataset) -> None:
    for agg in dataset.aggregations:
        if not agg.expression:
            continue
        if agg.name in RANKED_AGGREGATIONS:
            raise AggregationArgumentError(
                f"Dataset '{dataset.name}', aggregation '{agg.name}': a ranked aggregation cannot take an expression."
            )
        errors: list[SqlTemplateError] = []
        for dialect in SQLGLOT_NAMES:
            try:
                sql_template(text=agg.expression, dialect=dialect)
                break
            except SqlTemplateError as e:
                errors.append(e)
        else:
            raise SqlTemplateError(f"Dataset '{dataset.name}', aggregation '{agg.name}': {errors[0]}")


#: The connection identity of every datasource on an offline engine.
_OFFLINE_IDENTITY: EngineCacheKey = ("offline", "", "")


class SlayerQueryEngine:
    """Central orchestrator: resolves queries via storage, generates SQL, executes."""

    def __init__(
        self,
        storage: StorageBackend,
        *,
        policy: Optional[SessionPolicy] = None,
        cache_config: Optional[CacheConfig] = None,
        clock: Optional[Callable[[], datetime]] = None,
        client_factory: Optional[ClientFactory] = None,
        offline: bool = False,
    ):
        self.storage: StorageBackend = EngineStorage(storage, client_source=self.client_for)
        # The store as a query reads it: every composite its reading.
        self._reads = cast(StorageBackend, CompositeReadView(self.storage))
        self._client_factory = client_factory
        # Offline: one client refusing every call, and one constant connection identity.
        self._offline_client = OfflineClient() if offline else None
        # Read once per execution; relative time points resolve against it.
        self._clock = clock if clock is not None else host_clock()
        # Per-engine, opt-in query result cache (defaults to cache-indefinitely).
        self._cache = QueryCache(config=cache_config or CacheConfig())
        # One client per datasource name and connection identity, built only by ``client_for``.
        self._sql_clients: dict[ClientCacheKey, SqlClient] = {}
        self._policy = policy
        # Column-presence facts; an unconfirmable ``None`` is re-probed, never cached.
        self._column_presence_cache: dict[tuple, bool] = {}
        # A present column's database type, by its presence-cache key.
        self._column_db_types: dict[tuple, Optional[str]] = {}
        # The presence-cache key a table spelling's column check resolved to.
        self._column_keys: dict[tuple, tuple] = {}
        # Live-schema facts reused by query-time drift attribution.
        self._drift_snapshots = schema_drift.LiveSnapshotCache()
        # Live source-column types a portable definition's undeclared columns read, by table.
        self._source_column_types: dict[tuple, dict[str, DataType]] = {}
        # Each measure relation's columns as its engine's catalog describes them, by client and relation.
        self._measure_catalogs: dict[tuple, tuple[MeasureRelationColumn, ...]] = {}
        # Per client: each zone the server was checked to resolve, with the error it raises when it cannot.
        self._zone_checks: dict[tuple, dict[str, concurrent.futures.Future[Optional[TimeZoneError]]]] = {}
        self._zone_lock = threading.Lock()
        self._unknown_types = UnknownTypes()
        # Called after each dataset save; empty unless a surface registers one.
        self.save_warning_providers: List[SaveWarningProvider] = []

    async def _resolve_unknown_types(
        self, dataset: SlayerDataset, *, datasources: _StatementDatasources,
    ) -> SlayerDataset:
        """``dataset`` as a query reads it: only the samples its caller may see, its concept queries rewritten, its
        unknown field types resolved over ``datasources``."""
        dataset = await self._read_dataset(profiling.visible_samples(dataset, engine=self))
        return await self._unknown_types.resolve(
            dataset, storage=self.storage, datasource_for=datasources.get, client_for=self.client_for,
            identity_of=lambda ds: "|".join(self._client_identity(ds)),
        )

    async def _read_dataset(self, dataset: SlayerDataset) -> SlayerDataset:
        """A stored query-backed ``dataset`` as a query reads it: its concept queries rewritten, then pinned as a saved
        query's root-less stages are."""
        read = await self._read_stored(dataset)
        if read is dataset:
            return dataset
        return await self._pin_populations(dataset=read, prefer_data_source=read.data_source or None)

    def _measure_relation(self, dataset: SlayerDataset, *, datasource: DatasourceConfig) -> Optional[MeasureRelation]:
        """The measure relation ``dataset``'s source is on ``datasource``, if it is one."""
        if dataset.source_queries:
            return None
        found = measure_relation_of(dataset, dialect=dialect_for_ds_type(datasource.type))
        return found if isinstance(found, MeasureRelation) else None

    def _cached_measure_columns(
        self, dataset: SlayerDataset, *, datasource: DatasourceConfig,
    ) -> Optional[tuple[MeasureRelationColumn, ...]]:
        relation = self._measure_relation(dataset, datasource=datasource)
        return None if relation is None else self._measure_catalogs.get((self._client_identity(datasource), relation))

    async def _read_measure_catalog(self, relation: MeasureRelation, *, datasource: DatasourceConfig) -> None:
        """Read ``relation``'s catalog into the cache, once per client; a failed read is a ``MeasureCatalogError``."""
        key = (self._client_identity(datasource), relation)
        if key in self._measure_catalogs:
            return
        client = self.client_for(datasource)
        try:
            if not isinstance(client, MeasureCatalogClient):
                raise TypeError(f"its client {type(client).__name__} does not describe measure relations")
            columns = await client.describe_measure_relation(relation)
        except Exception as exc:
            raise MeasureCatalogError(data_source=datasource.name, graph=relation.graph, cause=str(exc)) from exc
        self._measure_catalogs[key] = tuple(columns)

    async def _measure_planned(
        self, *, queries: Sequence[SlayerQuery | SetQuery], unresolved: ResolvedSourceBundle, bundle: ResolvedSourceBundle,
        datasource: DatasourceConfig,
    ) -> "tuple[List[PlannedQuery], ResolvedSourceBundle]":
        """``queries`` planned over the catalog of every measure relation they read: a missing one is read, then they
        are planned again over it (every unread one of ``bundle``'s when a plan without them fails, whose error stands
        when such a read fails); refused where they read a source measure outside ``AGG``."""
        dialect = dialect_for_ds_type(datasource.type)
        unplanned: Exception | None = None
        try:
            planned_list = plan_stages(queries=queries, bundle=bundle)
        except Exception as exc:
            missing = [r for d in bundle.datasets_by_name.values() if d.name not in bundle.measure_columns
                       and (r := self._measure_relation(d, datasource=datasource)) is not None]
            if not missing:
                raise
            unplanned = exc
        else:
            needed = read_measure_relations(planned_list, bundle=bundle, dialect=dialect)
            missing = [r for name, r in needed.items() if name not in bundle.measure_columns]
        if missing:
            try:
                for relation in dict.fromkeys(missing):
                    await self._read_measure_catalog(relation, datasource=datasource)
            except MeasureCatalogError:
                if unplanned is not None:
                    raise unplanned  # the catalog was never shown to be needed
                raise
            bundle = await self._resolved_bundle(unresolved, datasource=datasource)
            planned_list = plan_stages(queries=queries, bundle=bundle)
        check_measure_reads(planned_list, bundle=bundle)
        return planned_list, bundle

    async def _live_column_types(self, *, datasource: DatasourceConfig, dataset: SlayerDataset) -> dict[str, DataType]:
        """``dataset``'s live source columns and their types, when a definition needs them; a measure relation's from
        its catalog, once read; empty when unknown."""
        measured = self._cached_measure_columns(dataset, datasource=datasource)
        if measured is not None:
            return {c.name: c.datatype for c in measured}
        table = dataset.source_table(dialect_for_ds_type(datasource.type))
        if table is None or not needs_live_types(dataset, ds_type=datasource.type):
            return {}
        key = (self._client_identity(datasource), table)
        if key not in self._source_column_types:
            client = self.client_for(datasource)
            try:
                location = await live_table_location(table, datasource, client)
                columns = await client.reflect_columns(location) if location is not None else []
            except Exception as exc:  # unreachable: source columns stay Opaque
                logger.warning("Could not read the columns of %s: %s", table, exc)
                return {}
            self._source_column_types[key] = {c.name: c.narrowed_type for c in columns}
        return self._source_column_types[key]

    async def _resolved(
        self, dataset: SlayerDataset, *, datasource: DatasourceConfig, datasets: Sequence[SlayerDataset],
        layers: Optional[Mapping[str, Any]] = None, now: Optional[datetime] = None,
        units: Optional[Mapping[str, CustomGranularity]] = None,
    ) -> SlayerDataset:
        """``dataset`` as it runs on ``datasource`` (each field carrying its native SQL); with ``layers``, the query's
        variable layers, a portable expression's ``{var}`` is bound under them over the dataset's own defaults; a
        relative time point reads ``now`` (``None``: the engine's clock) in the custom granularities ``units``."""
        if dataset.source_queries:
            return dataset
        live = await self._live_column_types(datasource=datasource, dataset=dataset)
        variables = None if layers is None else {**(dataset.query_variables or {}), **layers}
        return resolved_dataset(dataset, ds_type=datasource.type, datasets=datasets, live=live, reading=Reading(
            variables=variables, now=now or self._clock(), units=units or {}))

    async def resolved_datasets(
        self, datasets: Sequence[SlayerDataset], *, datasource: DatasourceConfig,
    ) -> dict[str, SlayerDataset | Exception]:
        """Each of ``datasets`` as it runs on ``datasource``, or why it does not resolve, by name."""
        out: dict[str, SlayerDataset | Exception] = {}
        for dataset in datasets:
            try:
                out[dataset.name] = await self._resolved(dataset, datasource=datasource, datasets=datasets,
                                                         units=datasource.granularity_definitions)
            except Exception as exc:  # noqa: BLE001 — reported by the caller per dataset
                out[dataset.name] = exc
        return out

    async def _resolved_bundle(
        self, bundle: ResolvedSourceBundle, *, datasource: DatasourceConfig,
    ) -> ResolvedSourceBundle:
        """``bundle`` with every dataset's row definitions resolved for ``datasource``; a definition reading a
        query-backed dataset binds against its stored output columns."""
        held = {d.name for d in bundle.referenced_datasets}
        peers = [*bundle.referenced_datasets, *(d for n, d in bundle.query_backed.items() if n not in held)]
        done: Dict[str, SlayerDataset] = {}

        async def one(dataset: SlayerDataset) -> SlayerDataset:
            if dataset.name not in done:
                done[dataset.name] = await self._resolved(dataset, datasource=datasource, datasets=peers,
                                                          layers=bundle.variable_layers, now=bundle.now,
                                                          units=bundle.granularities)
            return done[dataset.name]

        population = await one(bundle.population) if bundle.population is not None else None
        referenced = [population if population is not None and d.name == population.name else await one(d)
                      for d in bundle.referenced_datasets]
        stages = {name: await self._resolved(d, datasource=datasource, datasets=peers,
                                             layers=bundle.stage_variable_layers.get(name, bundle.variable_layers),
                                             now=bundle.now, units=bundle.granularities)
                  for name, d in bundle.stage_source_datasets.items()}
        # A stage rebinding a dataset from its stored definition resolves it with the same live types.
        live = {d.name: await self._live_column_types(datasource=datasource, dataset=d)
                for d in bundle.unbound_datasets.values() if not d.source_queries}
        measured = {d.name: columns for d in [*peers, *bundle.stage_source_datasets.values(),
                                               *bundle.unbound_datasets.values()]
                    if (columns := self._cached_measure_columns(d, datasource=datasource)) is not None}
        resolved = bundle.model_copy(update={
            "population": population, "referenced_datasets": referenced, "stage_source_datasets": stages,
            "live_source_types": live, "unresolved_datasets": {d.name: d for d in peers},
            "measure_columns": measured,
        })
        return _stored_rows(resolved)

    @property
    def policy(self) -> Optional[SessionPolicy]:
        """Engine-global forced-filter policy; read-only, so engine-scoped caches are policy-scoped."""
        return self._policy

    @property
    def cache_config(self) -> CacheConfig:
        """The active :class:`CacheConfig` (read-only view of ``_cache``)."""
        return self._cache.config

    @cache_config.setter
    def cache_config(self, config: CacheConfig) -> None:
        """Reassign the cache policy; clears the cache (preserving the clock)."""
        self._cache = QueryCache(config=config, clock=self._cache._clock)

    @property
    def cache_size(self) -> int:
        return self._cache.size()

    def clear_cache(self) -> None:
        self._cache.clear()

    @probes.probe(name="query.policy")
    async def _apply_policy(
        self, *, statement: Expr, dialect: str, datasource: DatasourceConfig
    ) -> Expr:
        """``statement`` rewritten to enforce the forced-filter policy; unchanged when no policy."""
        if not self.policy:
            return statement
        has_column = await self._has_column(statement=statement, datasource=datasource, policy=self.policy)
        return apply_session_policy(
            statement, sql_dialect=get_dialect(dialect), policy=self.policy, has_column=has_column,
            column_db_type=lambda scoped, column: self._column_db_type(datasource, scoped=scoped, column=column),
        )

    def _column_db_type(self, datasource: DatasourceConfig, *, scoped: ScopedTable, column: str) -> Optional[str]:
        """The database type ``_column_present`` found for ``column`` on ``scoped``, else ``None``."""
        if not self._column_db_types:
            return None
        key = self._column_keys.get((self._client_identity(datasource), scoped, column.lower()))
        return None if key is None else self._column_db_types.get(key)

    async def _has_column(
        self, *, statement: Expr, datasource: DatasourceConfig, policy: SessionPolicy,
    ) -> HasColumn:
        """The column presence facts the policy rewrite of ``statement`` asks for, read up front."""
        present = {
            check: await self._column_present(datasource=datasource, scoped_table=check[0], column=check[1])
            for check in policy_column_checks(
                statement, sql_dialect=dialect_for_ds_type(datasource.type), policy=policy,
            )
        }
        return lambda scoped, column: present.get((scoped, column))

    async def _time_of_day_dialect(
        self, sql_dialect: SqlDialect, *, datasource: DatasourceConfig, construct: str,
    ) -> SqlDialect:
        """``sql_dialect`` for a statement with a time of day, on a database that gates one: refused where the
        server or the user cannot run it, else carrying the profile and whether to send the time-type setting."""
        try:
            profile = await self.client_for(datasource).server_profile()
        except Exception:  # noqa: BLE001 — an unreadable profile is refused like an unknown server; the next query re-probes
            profile = ServerProfile()
        refusal = sql_dialect.time_of_day_refusal(profile, construct=construct)
        if refusal is not None:
            raise refusal
        return sql_dialect.model_copy(update={
            "server_profile": profile, "sends_time_setting": sql_dialect.time_setting_needed(profile)})

    async def _render_dialect(
        self, *, dialect: str, datasource: DatasourceConfig, planned_list, bundle: ResolvedSourceBundle,
    ) -> "str | SqlDialect":
        """The datasource's own dialect (a MariaDB source renders through ``MariadbDialect``, not its sqlglot
        name's), carrying the server profile when rendering the plan reads it; an unreadable profile renders
        as an unknown server. A library call the dialect does not translate is refused first."""
        sql_dialect = dialect_for_ds_type(datasource.type)
        if sql_dialect.sqlglot_name != dialect:
            sql_dialect = get_dialect(dialect)
        check_library_support(sql_dialect, planned_keys(planned_list))
        construct = time_of_day_construct(plans=planned_list, bundle=bundle) if sql_dialect.time_of_day_gated else None
        if construct is not None:
            return await self._time_of_day_dialect(sql_dialect, datasource=datasource, construct=construct)
        gated_sets = sql_dialect.set_operations_profiled and any(
            p.set_relation is not None and p.set_relation.operation != "union" for p in planned_list)
        if not (sql_dialect.profile_needed(planned_keys(planned_list)) or gated_sets):
            return sql_dialect
        try:
            profile = await self.client_for(datasource).server_profile()
        except Exception:  # noqa: BLE001 — an unknown server gets the plain cast
            profile = ServerProfile()
        return sql_dialect.model_copy(update={"server_profile": profile})

    async def _require_conditioned_joins(self, *, dialect: str, datasource: DatasourceConfig, built: Any) -> None:
        """Fail closed where the database cannot run the statement's conditioned hops (sql/conditioned-joins)."""
        sql_dialect = get_dialect(dialect)
        if not sql_dialect.conditioned_joins_gated:
            return
        profile = ServerProfile()
        if not built.keyless:
            try:
                profile = await self.client_for(datasource).server_profile()
            except Exception:  # noqa: BLE001 — an unreadable profile is refused like an unknown version
                profile = ServerProfile()
        reason = sql_dialect.conditioned_join_refusal(profile, conditioned=built.conditioned, keyless=built.keyless)
        if reason is not None:
            raise RelationshipConditionError(summary=reason)

    async def _own_catalog(self, datasource: DatasourceConfig, *, catalog: str) -> tuple[bool, str | None]:
        """Whether ``catalog`` is the connection's own (read, else the configured ``database``), by the database's
        name equality (unreadable: no), and its spelling as reads take it."""
        client = self.client_for(datasource)
        try:
            ctx = await SchemaContext.read(client)
        except Exception:  # noqa: BLE001 — unknown: fail closed
            logger.debug("Reading the connection's catalog failed", exc_info=True)
            return False, None
        if ctx.current_catalog is None:
            ctx = ctx.model_copy(update={"current_catalog": client.datasource.database})
        if ctx.current_catalog is None or ctx.catalog_key(catalog) is not None:
            return False, None
        return True, ctx.readable(SchemaLocation(name="", catalog=catalog)).catalog

    async def _column_present(
        self,
        *,
        datasource: DatasourceConfig,
        scoped_table: ScopedTable,
        column: str,
    ) -> bool | None:
        """Whether ``column`` exists on ``scoped_table``: ``True``/``False``/``None`` (only confirmed results cached)."""
        client = self.client_for(datasource)
        if not self.offline:
            datasource = client.datasource
        default = persisted_schema_location(
            datasource.schema_name, dialect=dialect_for_ds_type(datasource.type), catalog=datasource.database,
        )
        schema = scoped_table.schema_name or (default.name if default is not None else None)
        catalog = scoped_table.catalog
        if catalog:
            # Another catalog's refs can't be confirmed — fail closed rather than risk an under-filter.
            own, catalog = await self._own_catalog(datasource, catalog=catalog)
            if not own:
                return None
        # Catalog in the key so BigQuery-style catalog twins never share a fact.
        key = (
            self._client_identity(datasource),
            catalog,
            schema,
            scoped_table.name,
            column,
        )
        self._column_keys[(key[0], scoped_table, column.lower())] = key
        if key in self._column_presence_cache:
            return self._column_presence_cache[key]
        try:
            # Carry the catalog so a same-named twin in another catalog never unions in.
            cols = await client.reflect_columns(
                TableLocation(name=scoped_table.name, schema_name=schema, catalog=catalog),
            )
        except Exception as exc:  # introspection failed -> cannot confirm
            logger.warning(
                "Forced filter: column-presence probe failed for %s.%s "
                "(column %r): %s",
                schema or "<default>",
                scoped_table.name,
                column,
                exc,
            )
            return None
        if not cols:
            return None  # no columns resolved -> cannot confirm
        found = next((c for c in cols if c.name.lower() == column.lower()), None)
        present = found is not None
        self._column_presence_cache[key] = present
        if found is not None:
            self._column_db_types[key] = found.db_type
        return present

    @classmethod
    def _topologically_order_queries(
        cls,
        queries: List["SlayerQuery"],
    ) -> List["SlayerQuery"]:
        """Shim delegating to :func:`topologically_order_stages`; reads populations and extensions only — the planner,
        with the datasets, orders by expressions too."""
        return topologically_order_stages(queries, expressions=False)

    async def aclose(self) -> None:
        """Release every client's loop-bound resources; the clients stay cached and usable."""
        self._drift_snapshots.clear()
        for client in list(self._sql_clients.values()):  # NOSONAR(S7504) — snapshot: a concurrent client_for may add a client during the await
            try:
                await client.aclose()
            except Exception:
                logger.warning("Failed to release a SQL client during engine aclose.", exc_info=True)

    async def release_local_connections(self) -> None:
        """Free the clients' idle connections holding a local database file; a client without that release is skipped."""
        for client in list(self._sql_clients.values()):  # NOSONAR(S7504) — snapshot: a concurrent client_for may add a client during the await
            release = getattr(client, "release_local_connections", None)
            if release is None:
                continue
            try:
                await release()
            except Exception:
                logger.warning("Failed to release a SQL client's local connections.", exc_info=True)

    def run_sync(self, workflow: Coroutine[Any, Any, _T]) -> _T:
        """Run one whole synchronous workflow on the bridge loop, releasing idle local-file connections at
        its end — also when it raises or is cancelled; networked connections stay open."""

        async def _run() -> _T:
            try:
                return await workflow
            finally:
                await asyncio.shield(self.release_local_connections())

        return run_sync(_run())

    def close(self) -> None:
        """Close every client this engine built and forget them; a later query rebuilds its clients.

        Idempotent; continues past a client that fails to close. Clients release their bridge-loop
        connections here; other loops' async resources are released by ``aclose()`` on their loop.
        """
        try:
            for client in list(self._sql_clients.values()):  # NOSONAR(S7504) — snapshot: another thread's client_for may add a client meanwhile
                try:
                    client.close()
                except Exception:
                    logger.warning(
                        "Failed to close a SQL client during engine close.",
                        exc_info=True,
                    )
        finally:
            self._sql_clients.clear()
            self._drift_snapshots.clear()

    @probes.probe(
        name="query",
        params={"query.dry_run": "dry_run", "query.explain": "explain"},
        result=lambda response: {"query.rows": response.row_count},
    )
    async def execute(
        self,
        query: "SlayerQuery | dict | list[SlayerQuery | dict] | str",
        variables: Optional[Dict[str, Any]] = None,
        *,
        dry_run: bool = False,
        explain: bool = False,
        data_source: Optional[str] = None,
        cache: bool = False,
        refine: "QueryRefinement | dict | None" = None,
        conformance: "Conformance | str" = Conformance.SLAYER,
        result_binding: "ResultBinding | str | None" = None,
    ) -> SlayerResponse:
        chosen = parse_conformance(conformance)
        deprecated = chosen.warnings()  # emitted before the query is read, so a refused query reports it too
        binding = parse_result_binding(result_binding, conformance=chosen.conformance)
        if binding is not None:
            response = await execute_strict(self, query, variables=variables, dry_run=dry_run, explain=explain,
                                            data_source=data_source, cache=cache, refine=refine, binding=binding,
                                            run=SlayerQueryEngine._execute_native)
        else:
            response = await self._execute_native(query, variables, dry_run=dry_run, explain=explain,
                                                  data_source=data_source, cache=cache, refine=refine)
        if deprecated:
            response = response.model_copy(update={"warnings": [*response.warnings, *deprecated]})
        # The one Python-warnings emission: after the response is built (under
        # ``-W error`` this raises) and path-independent (dry_run/explain/execute).
        _emit_python_warnings(response)
        return response

    async def _execute_native(
        self,
        query: "SlayerQuery | dict | list[SlayerQuery | dict] | str",
        variables: Optional[Dict[str, Any]] = None,
        *,
        dry_run: bool,
        explain: bool,
        data_source: Optional[str],
        cache: bool,
        refine: "QueryRefinement | dict | None",
    ) -> SlayerResponse:
        """``execute`` under ``conformance="slayer"``, its advisory Python warnings left to the caller."""
        runtime_kwarg = variables or {}
        deprecations: List[DeprecatedInputWarning] = []
        with collect_legacy_spellings() as legacy, announced_by_caller(), one_upgrade_pass(), relationship_graph_memo():
            run_input = _validated_run_input(resolve_run_input(query, refine))
            _check_fresh_result_names(run_input)
            main_query, named_queries, prefer_data_source, splice_chain = await self._normalize_input(
                run_input, runtime_kwarg=runtime_kwarg, prefer_data_source=data_source,
                deprecations_out=deprecations,
            )
            deprecations.extend(broadcast_deprecations([*named_queries.values(), main_query]))
            response = await self._execute_pipeline(
                query=main_query,
                named_queries=named_queries,
                splice_chain=splice_chain,
                runtime_kwarg=runtime_kwarg,
                dry_run=dry_run,
                explain=explain,
                prefer_data_source=prefer_data_source,
                cache=cache,
                original_input=run_input,
                original_data_source=data_source,
            )
        if deprecations:
            response = response.model_copy(update={"warnings": [*response.warnings, *deprecations]})
        response.warnings.extend(emit_deprecations(legacy))
        return response

    @probes.probe(name="query.normalize")
    async def _normalize_input(  # NOSONAR S3776 — public dispatch over str/dict/list/SlayerQuery; splitting hides the input-shape contract
        self,
        query: "SlayerQuery | dict | list[SlayerQuery | dict] | str | SavedQueryRun",
        *,
        runtime_kwarg: Dict[str, Any],
        prefer_data_source: Optional[str],
        deprecations_out: Optional[List[DeprecatedInputWarning]] = None,
    ) -> "tuple[SlayerQuery, Dict[str, SlayerQuery], Optional[str], Tuple[str, ...]]":
        """Resolve the user input union into ``(main_query, named_queries, prefer_data_source,
        splice_chain)``; running a query-backed dataset by name seeds the chain with it.
        The deprecations of the query objects and refinement it consumed go to ``deprecations_out``."""
        out = deprecations_out if deprecations_out is not None else []
        # Run-by-name: ``execute("dataset_name", ...)`` runs the backing query.
        if isinstance(query, str):
            query = SavedQueryRun(name=query)
        if isinstance(query, SavedQueryRun):
            return await self._normalize_by_name(
                run=query,
                runtime_kwarg=runtime_kwarg,
                prefer_data_source=prefer_data_source,
                deprecations_out=out,
            )

        if isinstance(query, dict):
            query = SlayerQuery.model_validate(query)
        if isinstance(query, SlayerQuery) and query.ontology:
            query = [query]
        if isinstance(query, list):
            if not query:
                raise ValueError(
                    "'query' must be a non-empty list when passing staged queries."
                )
            with one_document():
                queries = [query_list_entry(q) if isinstance(q, dict) else q for q in query]
            out.extend(deprecated_inputs_of(query_stages(queries)))
            queries, prefer_data_source = await rewritten(queries, storage=self.storage,
                                                          data_source=prefer_data_source)
            queries = await qualified_input(queries, storage=self._reads, data_source=prefer_data_source, deprecations_out=out)
            queries = await checked(queries, storage=self.storage, data_source=prefer_data_source)
            # Reorder so each stage follows the siblings it references (last stays
            # the entry point); validates names / dups / self-refs / cycles.
            queries = self._topologically_order_queries(queries)
            main_query = queries[-1]
            named_queries = {q.name: q for q in queries[:-1] if q.name}
        else:
            out.extend(deprecated_inputs_of([query] if isinstance(query, SlayerQuery) else []))
            [main_query] = await qualified_input([query], storage=self._reads, data_source=prefer_data_source, deprecations_out=out)
            [main_query] = await checked([main_query], storage=self.storage, data_source=prefer_data_source)
            named_queries = {}

        # Merge ``variables=`` kwarg into query.variables (runtime wins); a set query's stages layer it themselves.
        if runtime_kwarg and isinstance(main_query, SlayerQuery):
            merged_top = {**(main_query.variables or {}), **runtime_kwarg}
            if merged_top != (main_query.variables or {}):
                main_query = main_query.model_copy(update={"variables": merged_top})

        return main_query, named_queries, prefer_data_source, ()

    async def saved_query_stages(
        self, name: str, *, refine: "QueryRefinement | dict | None" = None, data_source: Optional[str] = None,
    ) -> "tuple[List[SlayerQuery], Optional[str], Dict[str, Any]]":
        """A saved query's stages after ``refine`` as stored (variables unlayered), its final stage last, the datasource
        it runs on, and the dataset's variable defaults."""
        run = resolve_run_input(name, refine)
        assert isinstance(run, SavedQueryRun)
        defaults: Dict[str, Any] = {}
        main, named, pinned, _chain = await self._normalize_by_name(
            run=run, runtime_kwarg={}, prefer_data_source=data_source, deprecations_out=[], defaults_out=defaults)
        return [*named.values(), main], pinned, defaults

    async def _normalize_by_name(
        self,
        *,
        run: SavedQueryRun,
        runtime_kwarg: Dict[str, Any],
        prefer_data_source: Optional[str],
        deprecations_out: List[DeprecatedInputWarning],
        defaults_out: Optional[Dict[str, Any]] = None,
    ) -> "tuple[SlayerQuery, Dict[str, SlayerQuery], Optional[str], Tuple[str, ...]]":
        """Normalize a run-by-name input into the shared prepare tuple (``prefer_data_source`` pins the lookup).
        The deprecations of the stored stages and the refinement go to ``deprecations_out``; given ``defaults_out``,
        the dataset's variable defaults go there instead of into the final stage."""
        name = run.name
        dataset = await self.storage.get_dataset(name, data_source=prefer_data_source)
        if dataset is None:
            raise ValueError(f"Dataset '{name}' not found")
        if not dataset.source_queries:
            raise ValueError(
                f"Dataset '{name}' is not query-backed; pass a SlayerQuery "
                f"with population='{name}'."
            )
        deprecations_out.extend(deprecated_inputs_of([*dataset.source_queries, run.refinement]))
        prefer_data_source = dataset.data_source or prefer_data_source
        if run.refinement is not None and run.refinement.model_fields_set:
            # Legacy unpinned stages pin from the unrefined stage, so a refinement never moves the source.
            dataset = await self._pin_populations(dataset=dataset, prefer_data_source=prefer_data_source)
            *earlier, final = dataset.source_queries or []
            if isinstance(final, SetQuery):
                raise SetQueryRefinementError(dataset=dataset.name)
            conversions = Conversions()
            # A concept query's clauses read concepts, which no pre-2.0 spelling names.
            refinement = run.refinement if final.ontology else convert_refinement(
                run.refinement, saved=final, conversions=conversions,
                anchors=await anchor_names(self._reads, query_stages(dataset.source_queries or []),
                                           data_source=prefer_data_source, refinement=run.refinement),
            )
            deprecations_out.extend(conversions.payloads)
            dataset = dataset.model_copy(update={
                "source_queries": [*earlier, refine_query(saved=final, refinement=refinement)],
            })
        if defaults_out is not None:
            defaults_out.update(dataset.query_variables)
            dataset = dataset.model_copy(update={"query_variables": {}})
            main_query, named_queries = self._stages_of_dataset(dataset=dataset, runtime_kwarg=runtime_kwarg)
        else:
            main_query, named_queries = await self._read_stages(dataset, runtime_kwarg=runtime_kwarg)
        return main_query, named_queries, prefer_data_source, (dataset.name,)

    async def _read_stages(
        self, dataset: SlayerDataset, *, runtime_kwarg: Dict[str, Any],
    ) -> "tuple[SlayerQuery, Dict[str, SlayerQuery]]":
        """A stored query-backed ``dataset``'s stages as a query plans them: its concept queries rewritten, then
        ``(main_query, named_queries)``, variables layered."""
        return self._stages_of_dataset(dataset=await self._read_stored(dataset), runtime_kwarg=runtime_kwarg)

    async def _read_stored(self, dataset: SlayerDataset) -> SlayerDataset:
        """A stored query-backed ``dataset`` with its concept queries rewritten, its reads through composites checked
        against their boundaries."""
        read = await read_dataset(dataset, storage=self.storage)
        await checked(list(read.source_queries or []), storage=self.storage, data_source=read.data_source or None)
        return read

    @staticmethod
    def _stages_of_dataset(
        *, dataset: SlayerDataset, runtime_kwarg: Dict[str, Any],
    ) -> "tuple[SlayerQuery, Dict[str, SlayerQuery]]":
        """A query-backed dataset's stages as ``(main_query, named_queries)``, variables layered."""
        # Stored ``source_queries`` may be non-topological for
        # ``relationships[].to`` deps; topo-sort to match save-time semantics.
        stages = topologically_order_stages(list(dataset.source_queries or []), expressions=False)
        if not stages:
            raise ValueError(f"Dataset {dataset.name!r} has no source_queries")
        main_query = stages[-1]
        named_queries = {q.name: q for q in stages[:-1] if q.name}
        # Precedence ``runtime > stage > model_defaults`` (no outer query here,
        # so ``dataset.query_variables`` is the lowest layer); a final set query's inputs take that layer.
        layered = [main_query] if isinstance(main_query, SlayerQuery) else query_stages(named_queries.values())
        for stage in layered:
            merged = _merge_query_variables(outer=dataset.query_variables, stage=stage.variables, runtime=runtime_kwarg)
            if merged != (stage.variables or {}):
                stage = stage.model_copy(update={"variables": merged})
                if stage.name in named_queries and stage is not main_query:
                    named_queries[stage.name] = stage
                else:
                    main_query = stage
        return main_query, named_queries

    @probes.probe(
        name="query.prepare",
        result=lambda prepared: {"datasource.name": prepared.datasource.name,
                                 "datasource.type": prepared.datasource.type or ""},
    )
    async def _prepare_pipeline(  # NOSONAR S3776 — linear pipeline (resolve→bind→generate→policy); breaking it up obscures the order of operations
        self,
        query: SlayerQuery,
        named_queries: Dict[str, SlayerQuery],
        runtime_kwarg: Dict[str, Any],
        *,
        prefer_data_source: Optional[str] = None,
        override_datasource: Optional[DatasourceConfig] = None,
        splice_chain: Tuple[str, ...] = (),
    ) -> _Prepared:
        """Prepare portion shared by execute / evict / refresh (resolve→…→response-metadata).

        Produces the final executed SQL; no SQL client on the no-policy path (so
        ``evict()`` recomputes a key without connecting).
        """
        rendered = await self._plan_and_render(
            query=query, named_queries=named_queries, runtime_kwarg=runtime_kwarg,
            prefer_data_source=prefer_data_source, override_datasource=override_datasource,
            splice_chain=splice_chain, result_order=True,
        )
        built, dialect, datasource = rendered.built, rendered.dialect, rendered.datasource
        planned_list = rendered.planned_list
        root_planned = planned_list[-1]
        if built.conditioned:
            await self._require_conditioned_joins(dialect=dialect, datasource=datasource, built=built)
        # Forced-filter rewrite before dry-run / explain / execute so all three
        # (and the cache key) see the policy-rewritten SQL; no-op without a policy.
        statement = await self._apply_policy(statement=built.statement, dialect=dialect, datasource=datasource)
        attributes, expected_columns = build_response_metadata(
            root_planned=root_planned, bundle=root_planned.statement_bundle or rendered.bundle,
            statement=statement,
        )
        lists = list_columns(root_planned=root_planned)
        statement = get_dialect(dialect).result_statement(statement, lists=lists)
        tables = [
            QueryCache._normalize_table_expr(t, dialect)
            for t in physical_tables(statement, sql_dialect=get_dialect(dialect))
        ]
        sql = built.model_copy(update={"statement": statement}).render(policy_scoped=self.policy is not None)
        logger.debug("Generated SQL:\n%s", sql)
        warnings = [*rendered.warnings, *self._untyped_warnings(rendered)]

        return _Prepared(
            sql=sql,
            dialect=dialect,
            datasource=datasource,
            tables=tables,
            resolved_data_source=datasource.name,
            attributes=attributes,
            expected_columns=list(expected_columns),
            time_columns=time_of_day_columns(root_planned=root_planned),
            column_types=result_column_types(root_planned=root_planned),
            list_columns=lists,
            touched=rendered.reads,
            reads=rendered.element_reads,
            dataset=rendered.dataset,
            slack_warnings=warnings,
            population=rendered.population,
            population_inferred=rendered.population_inferred,
            row_sources=rendered.row_sources,
            reads_clock=plans_read_clock(rendered.emitted_list) or reads_clock(statement, dialect=get_dialect(dialect)),
            time_zone=root_planned.stage_bundle.time_zone if root_planned.stage_bundle is not None else None,
            zones=get_dialect(dialect).converted_zones(statement, zones=_zones_in_play(rendered)),
        )

    def _untyped_warnings(self, rendered: _Rendered) -> List[UntypedFieldsWarning]:
        """Offline, the untyped fields the statement reads, which no probe typed."""
        if not self.offline:
            return []
        bundles = [p.statement_bundle or rendered.bundle for p in rendered.emitted_list]
        datasets = [d for b in bundles for d in (*b.datasets_by_name.values(), *([b.population] if b.population else []))]
        fields = untyped_reads(rendered.element_reads.fields, datasets=datasets)
        return [UntypedFieldsWarning(fields=fields)] if fields else []

    async def _plan_and_render(self, **kwargs: Any) -> _Rendered:
        """Plan and render one statement (see ``_plan_and_render_statement``), with the elements it reads."""
        with collect_bind_records() as records, collect_read_notices() as read_notices, relationship_graph_memo():
            rendered = await self._plan_and_render_statement(**kwargs)
        reads = statement_reads(plans=rendered.emitted_list, bundle=rendered.bundle, metrics=records.metrics)
        # A pruned stage's shadowing call is not made by the statement.
        shadows = [w for w in records.shadows.values() if (w.dataset, w.aggregation) in reads.aggregations]
        collisions = _read_dataset_collisions(reads=reads, bundle=rendered.bundle)
        # Only a fresh query naming its population announces a home's changed reading (never a run by name).
        fresh = not kwargs.get("splice_chain")
        changed = [] if not fresh or rendered.population_inferred or rendered.population is None else [
            n.warning for n in read_notices.values() if n.host == rendered.population]
        return rendered.model_copy(update={
            "element_reads": reads,
            "warnings": [*rendered.warnings, *shadows, *collisions, *records.notices.values(), *changed],
        })

    async def _plan_and_render_statement(  # NOSONAR S3776 — linear pipeline (localize→infer→bundle→normalize→variables→plan→render); splitting hides the order of operations
        self,
        *,
        query: SlayerQuery,
        named_queries: Dict[str, SlayerQuery],
        runtime_kwarg: Dict[str, Any],
        prefer_data_source: Optional[str],
        override_datasource: Optional[DatasourceConfig] = None,
        splice_chain: Tuple[str, ...] = (),
        result_order: bool = False,
        type_probe: bool = False,
        definition: bool = False,
        datasources: Optional[_StatementDatasources] = None,
    ) -> _Rendered:
        """Plan one statement and compose its tree, splicing the stored query-backed datasets
        it reads; warnings come from the stages the statement emits. ``result_order`` marks a
        request's result (default-ordered); ``type_probe`` bounds it as a type probe; ``definition``, a query-backed
        dataset's definition, whose root is a stage; ``datasources``, the caller's lookups to share."""
        prepared = await self._prepared_statement(
            query=query, named_queries=named_queries, runtime_kwarg=runtime_kwarg,
            prefer_data_source=prefer_data_source, override_datasource=override_datasource,
            splice_chain=splice_chain, datasources=datasources)
        query, bundle, datasource, dialect = prepared.query, prepared.bundle, prepared.datasource, prepared.dialect
        warnings, inference, stage_displays = list(prepared.warnings), prepared.inference, prepared.stage_displays
        dataset, population, population_inferred = prepared.dataset, inference.population, inference.population_inferred
        if result_order:
            query = _with_default_order(query)

        # Plan the DAG (root last) and compose the whole chain as one statement.
        queries = with_sets([*prepared.named.values(), query], prepared.sets)
        planned_list, bundle = await self._measure_planned(
            queries=queries, unresolved=prepared.unresolved, bundle=bundle, datasource=datasource)
        # Only dataset dimensions (``D.*`` or a bare ``D``) leave a dimensioned query without a column.
        check_result_has_a_column(
            has_column=definition or bool(planned_list[-1].projection) or not query.dimensions)
        render_dialect = await self._render_dialect(
            dialect=dialect, datasource=datasource, planned_list=planned_list, bundle=bundle)
        with collect_stale_spellings() as render_stale_spellings, collect_zone_warnings() as zone_warnings, \
                condition_resolver(condition_resolver_for(ds_type=datasource.type)):
            built = build_planned_statement(
                planned_list, bundle=bundle, dialect=render_dialect,
                # Plan-derived canonical projection keys drive the write-side length
                # fit; the read side decodes against the same set.
                projection_aliases=projection_result_keys(root_planned=planned_list[-1]),
                type_probe=type_probe, keep_root_keys=definition,
            )
        kept = built.kept_stages
        reads: Set[str] = {*bundle.splice_chain, *read_datasets(built.statement)}

        # Warnings come from the stages the SQL emits (a spliced stage nothing reads is pruned).
        plans = emitted_plans(planned_list, kept_stages=kept)
        reads |= {
            p.stage_schema.display.dataset for p in plans
            if p.stage_schema is not None and p.stage_schema.display is not None
            and p.stage_schema.display.dataset is not None
        }
        emitted_ids = {id(p) for p in plans}
        labels = [
            _plan_label(planned=p, index=i, root=query if p is planned_list[-1] else None)
            for i, p in enumerate(planned_list) if id(p) in emitted_ids
        ]
        warnings.extend(_collect_broadcast_warnings(planned_list=plans, labels=labels))
        warnings.extend(_collect_associated_warnings(planned_list=plans, labels=labels))
        warnings.extend(_collect_unrelated_warnings(planned_list=plans, labels=labels))
        warnings.extend(_collect_semi_join_pushed_warnings(planned_list=plans, labels=labels))
        warnings.extend(_collect_degenerate_warnings(planned_list=plans, labels=labels))
        warnings.extend(_granularity_conflict_warnings(planned_list=plans, labels=labels))
        warnings.extend(WholeListWarning(operation=r.operation, list=r.list)
                        for r in dict.fromkeys(r for p in plans for r in p.whole_list_reads))
        warnings.extend({n.message: n for p in plans for n in p.date_only_notices}.values())
        warnings.extend(w for p in plans for w in p.repeated_rows)
        warnings[:] = _metrics_as_written(warnings, plans=plans)
        absent: Dict[Tuple[str, str], AbsentValueWarning] = {}
        for n in (n for p in plans for n in p.absent_values):
            absent.setdefault((n.field, n.value), n)
        warnings.extend(absent.values())
        warnings.extend(zone_warnings)
        warnings.extend(stale_spelling_warnings(list(dict.fromkeys([
            *(s for p in plans for s in p.stale_spellings), *render_stale_spellings,
        ]))))
        # Stored datasets the statement reads that dropped keys SLayer does not read.
        warnings.extend(
            dropped for name in sorted(reads)
            if (read := bundle.datasets_by_name.get(name)) is not None and (dropped := read.unknown_stored_keys)
        )
        # Stored query-backed datasets the statement reads: their stages' input deprecations.
        read_stages = [
            stage for name in sorted(reads) if name in bundle.query_backed
            for stage in bundle.query_backed[name].source_queries or []
        ]
        warnings.extend(deprecated_inputs_of(read_stages))
        warnings.extend(broadcast_deprecations(read_stages))
        return _Rendered(
            built=built, dialect=dialect, datasource=datasource, bundle=bundle,
            planned_list=planned_list, emitted_list=plans, dataset=dataset, reads=reads,
            warnings=warnings, population=population, population_inferred=population_inferred,
            row_sources=_row_sources(inference, planned=planned_list[-1], displays=stage_displays,
                                     root=query.name or ROOT_STAGE),
        )

    async def bound_query(
        self, query: "SlayerQuery | dict | list[SlayerQuery | dict]", *, data_source: Optional[str] = None,
    ) -> Optional[PreboundQuery]:
        """The final query of ``query`` bound over its stages, unchecked and unplanned; ``None`` for a set query.
        Reads no database."""
        with collect_legacy_spellings(), announced_by_caller(), one_upgrade_pass():
            run_input = _validated_run_input(resolve_run_input(query, None))
            main_query, named_queries, prefer_data_source, splice_chain = await self._normalize_input(
                run_input, runtime_kwarg={}, prefer_data_source=data_source)
            with collect_bind_records(), collect_read_notices(), relationship_graph_memo():
                prepared = await self._prepared_statement(
                    query=main_query, named_queries=named_queries, runtime_kwarg={},
                    prefer_data_source=prefer_data_source, splice_chain=splice_chain)
                queries = with_sets([*prepared.named.values(), prepared.query], prepared.sets)
                return bind_root(queries=queries, bundle=prepared.bundle)

    async def _prepared_statement(  # NOSONAR S3776 — linear pipeline (localize→infer→bundle→normalize→variables); splitting hides the order of operations
        self,
        *,
        query: SlayerQuery,
        named_queries: Dict[str, SlayerQuery],
        runtime_kwarg: Dict[str, Any],
        prefer_data_source: Optional[str],
        override_datasource: Optional[DatasourceConfig] = None,
        splice_chain: Tuple[str, ...] = (),
        datasources: Optional[_StatementDatasources] = None,
    ) -> "_PreparedStatement":
        """One statement as planning takes it: its stages localized, their populations inferred, the bundle they
        bind against resolved, and each stage normalized with its variables substituted."""
        pinned_override = override_datasource.pinned() if override_datasource is not None else None
        if datasources is None:
            datasources = _StatementDatasources(self.storage, pinned=pinned_override)
        # Stage names are query-local: mint identities before anything resolves a name.
        entries, stage_displays = localize_stages([*named_queries.values(), query],
                                                  taken=await self._stage_taken(named_queries.values())
                                                  | set(splice_chain))
        # A set query is planned from its inputs' schemas; until then a stand-in resolves its population.
        localized, sets = set_stand_ins(entries)
        localized, respelled_spine = await self._respell_spine(
            queries=localized, stage_names={d.name for d in stage_displays.values()}, data_source=prefer_data_source,
        )
        scope = await model_scope(self._reads, localized, data_source=prefer_data_source)
        localized = [expand_model_scoped(q, scope=scope) for q in localized]
        query = localized[-1]
        named_queries = {q.name: q for q in localized[:-1] if q.name}
        # Infer the population of any rootless stage (main + each named
        # stage independently) BEFORE prefix-strip, so the chosen dataset flows
        # through the untouched pipeline byte-identically to its explicit twin.
        inference = await self._infer_populations(
            query=query,
            named_queries=named_queries,
            prefer_data_source=prefer_data_source,
            stage_displays=stage_displays,
            sets=sets,
        )
        query, named_queries = inference.query, inference.named_queries
        inferred_data_source = inference.data_source
        # Pin bundle resolution to the inferred datasource (anchor voting already
        # fixed exactly one), so the winning bare dataset name can't re-resolve to a
        # same-named dataset in another datasource.
        if inferred_data_source is not None:
            prefer_data_source = inferred_data_source

        # Build the resolved bundle once — the only storage consult; the binder
        # then reads from the bundle purely.
        failures = DocumentLoadFailures()
        bundle = await slayer.engine.bundle_builder.build_resolved_source_bundle(
            query=query,
            storage=self._reads,
            data_source=prefer_data_source,
            runtime_variables=runtime_kwarg,
            named_queries=named_queries,
            stage_displays=stage_displays,
            splice_chain=splice_chain,
            now=self._clock(),
            resolve_types=functools.partial(self._resolve_unknown_types, datasources=datasources),
            failures=failures,
            respelled_spine=respelled_spine,
        )
        # Plan the stages as the bundle resolved them (extension dataset names respelled).
        query, named_queries = bundle.query or query, bundle.named_queries
        if inference.supplies:
            bundle = bundle.model_copy(update={"row_supplies": inference.supplies, "stage_anchors": inference.anchors})
        # ``build_resolved_source_bundle`` raises if unresolved, so it's populated.
        dataset = bundle.population
        assert dataset is not None

        # ``override_datasource`` pins the connection identity (refresh re-exec):
        # re-run against the exact datasource the entry was cached under, so a
        # same-name repoint can't migrate the entry. Resolved here (before Mode-A
        # substitution) because escaping is dialect-aware; safe since substitution
        # never touches ``dataset.data_source``.
        datasource = pinned_override or await self._resolve_datasource(dataset=dataset, datasources=datasources)
        dialect = self._dialect_for_type(datasource.type)
        bundle = bundle.model_copy(update={"dialect": dialect, "datasource_type": datasource.type})

        # Every dataset the statement reads binds its Mode-A surfaces before anything parses them.
        bundle = bind_read_datasets(bundle, layers=bundle.variable_layers)
        dataset = bundle.population
        assert dataset is not None

        # Slack-normalization: rewrite slack-but-unambiguous input (func-style
        # aggs, misplaced metrics) to canonical form, each stage against its
        # own resolved dataset.
        sibling_names = set(named_queries)
        query, _norm_warnings = self._normalize_stage(
            query=query, bundle=bundle, sibling_names=sibling_names,
        )
        warnings: List[AnySlayerWarning] = [*failures.warnings, *_norm_warnings]
        normed_named: Dict[str, SlayerQuery] = {}
        for nm, nq in named_queries.items():
            nq2, nq_warnings = self._normalize_stage(
                query=nq, bundle=bundle, sibling_names=sibling_names,
            )
            normed_named[nm] = nq2
            warnings.extend(nq_warnings)

        # Substitute variables into every Mode-B surface. Root uses the bundle's
        # merged variables; each sibling re-merges its own stage layer.
        query = bind_extension_metrics(
            query=apply_variables_to_query(query=query, variables=bundle.query_variables),
            variables=bundle.query_variables,
        )
        root_vars = query.variables
        # Sibling-sourced stages fall back to the root dataset's defaults (a
        # query-backed root's own defaults layer only its spliced stages).
        fallback_vars = {} if dataset.source_queries else dataset.query_variables
        stage_sources = dict(bundle.stage_source_datasets)
        stage_layers: Dict[str, Dict[str, Any]] = {}
        for nm, nq in list(normed_named.items()):
            source = stage_sources.get(nm)
            layers = stage_layers[nm] = {**(root_vars or {}), **(nq.variables or {}), **(runtime_kwarg or {})}
            # The stage's text reads its own source-dataset defaults as the lowest layer.
            stage_vars = {**((source.query_variables if source is not None else fallback_vars) or {}), **layers}
            normed_named[nm] = bind_extension_metrics(
                query=apply_variables_to_query(query=nq, variables=stage_vars), variables=stage_vars,
            )
            if source is not None:
                stage_sources[nm] = bind_dataset(source, layers=layers, bundle=bundle)
        unresolved = bundle.model_copy(update={
            "stage_source_datasets": stage_sources, "stage_variable_layers": stage_layers})
        bundle = await self._resolved_bundle(unresolved, datasource=datasource)

        return _PreparedStatement(
            query=query, named=normed_named, sets=dict(sets), unresolved=unresolved, bundle=bundle,
            datasource=datasource, dialect=dialect, warnings=warnings, inference=inference,
            stage_displays=stage_displays, dataset=dataset)

    async def _respell_spine(
        self, *, queries: List[SlayerQuery], stage_names: Set[str], data_source: Optional[str],
    ) -> "tuple[List[SlayerQuery], frozenset[str]]":
        """Each query reaching the spine in any case; a stage's name or a stored dataset's exact name keeps its spelling
        (the pinned datasource's, else any's). Also the spellings respelled."""
        candidates: Set[str] = set()

        def collect(spelling: str) -> bool:
            candidates.add(spelling)
            return True

        for q in queries:
            respell_spine(q, keep=collect)
        if not candidates:
            return queries, frozenset()
        stored = {n for ds, n in await self.storage._list_all_dataset_identities() if data_source in (None, ds)}
        kept = {s for s in candidates if s in stored or name_taken(s, stage_names)}
        out = [respell_spine(q, keep=kept.__contains__) for q in queries]
        return [q for q, _ in out], frozenset().union(*(found for _, found in out))

    async def _infer_populations(
        self,
        *,
        query: SlayerQuery,
        named_queries: Dict[str, SlayerQuery],
        prefer_data_source: Optional[str],
        stage_displays: "Dict[str, StageDisplay]",
        sets: "Mapping[Optional[str], SetQuery]",
    ) -> "_Inference":
        """Plan the rows of the main query and of each named stage without a population (semantics 12); ``sets`` are
        the list's set queries by name, each standing in ``named_queries`` as a read of its first input.

        Runs before prefix-strip. Sibling checks compare user spellings; identities are minted, so an inferred
        dataset name never resolves to a stage. The inferred datasource pins bundle resolution, so the chosen
        dataset name can't resolve to a same-named dataset in another datasource."""
        stage_names = {*named_queries, *(d.name for d in stage_displays.values())}
        if prefer_data_source is None and any(map(is_spine_query, [*named_queries.values(), query])):
            prefer_data_source = await self._spine_list_datasource(
                queries=[*named_queries.values(), query], stage_names=stage_names,
            )
        reads = stage_datasets(
            named_queries, names={d.name: ident for ident, d in stage_displays.items()},
            inputs={name: q.inputs for name, q in sets.items() if name},
        )

        lender = _SiblingLender(self, named=named_queries, displays=stage_displays, data_source=prefer_data_source,
                                reads=reads, sets=frozenset(name for name in sets if name))
        main = await self._infer_population_of(
            query=query, data_source=prefer_data_source, siblings=await lender.siblings(query.name), reads=reads,
        )
        inferred_data_source = main.data_source
        supplies: Dict[str, RowSupply] = {}
        anchors: Dict[str, StageAnchor] = {}
        pins: Dict[str, Optional[str]] = {}
        _collect_rows(query.name or ROOT_STAGE, main, supplies=supplies, anchors=anchors, pins=pins)
        rewritten: Dict[str, SlayerQuery] = {}
        for name, stage in named_queries.items():
            inferred = await self._infer_population_of(
                query=stage, data_source=prefer_data_source or inferred_data_source, siblings=await lender.siblings(name),
                reads=reads,
            )
            rewritten[name] = inferred.query
            _collect_rows(name, inferred, supplies=supplies, anchors=anchors, pins=pins)
            # Pin bundle resolution even when only a stage was rootless, so its bare
            # dataset name can't resolve to a same-named dataset in another datasource.
            inferred_data_source = inferred_data_source or inferred.data_source

        row_sources = [stage_displays[s].name if s in stage_displays else s for s in main.row_sources]
        return _Inference(
            query=main.query, named_queries=rewritten, population=_filled_population(population=_reported_population(
                reported=main.reported, query=query, displays=stage_displays), query=query),
            population_inferred=main.supply is not None, data_source=inferred_data_source,
            row_sources=row_sources, supplies=supplies, anchors=anchors, pins=pins,
        )

    async def _infer_population_of(
        self, *, query: SlayerQuery, data_source: Optional[str], siblings: Dict[str, SiblingStage],
        reads: Dict[str, Set[str]],
    ) -> "_StageInference":
        """``query``'s rows inferred with each filled dimension read as its key (semantics 12.6); the stage keeps its
        filled dimensions as written."""
        unfilled = unfilled_query(query)
        found = await self._infer_unfilled_population_of(query=unfilled, data_source=data_source, siblings=siblings,
                                                         reads=reads)
        if unfilled is query:
            return found
        return found.model_copy(update={"query": query.model_copy(update={
            "population": found.query.population, "population_inferred": found.query.population_inferred})})

    async def _infer_unfilled_population_of(
        self, *, query: SlayerQuery, data_source: Optional[str], siblings: Dict[str, SiblingStage],
        reads: Dict[str, Set[str]],
    ) -> "_StageInference":
        """``query`` planned from its population, with its row supply when it has none (or a pinned anchor); rows are
        planned from inference's spelling of it (each dataset head as declared), the stage keeps it as written.
        ``siblings`` are the other stages by display name, ``reads`` the stored datasets each identity reads."""
        sibling_datasets = {name: reads.get(s.identity, set()) for name, s in siblings.items()}
        if query.population is not None and not query.population_inferred:
            return await self._named_population_of(query=query, data_source=data_source,
                                                   sibling_stage_names=set(siblings),
                                                   sibling_datasets=sibling_datasets)
        free = query.model_copy(update={"population": None, "population_inferred": False})
        if is_spine_query(query):
            return await self._spine_population_of(query=query, free=free, data_source=data_source, siblings=siblings,
                                                   sibling_datasets=sibling_datasets)
        rows = await infer_rows(query=free, storage=self._reads, data_source=data_source, sibling_stages=siblings,
                                sibling_datasets=sibling_datasets, raw_rows=not query.distinct_dimension_values)
        anchor = DimensionAnchor(datasets=(query.population_name,)) if query.population_name else rows.anchor
        named = {stage.identity: name for name, stage in siblings.items()}
        found = _StageInference(query=query, data_source=rows.data_source, reported=_displayed(anchor, names=named),
                                pin=anchor.single)
        return _inferred_rows(found, free=rows.query, anchor=anchor,
                              siblings={n: s.identity for n, s in siblings.items()})

    async def _named_population_of(
        self, *, query: SlayerQuery, data_source: Optional[str], sibling_stage_names: Set[str],
        sibling_datasets: Dict[str, Set[str]],
    ) -> "_StageInference":
        """``query`` under the population it names; rows are planned from its heads as declared."""
        spine_ds = None
        if query.population_name == TIME_SPINE_DATASET:
            spine_ds = await spine_datasource(
                queries=[query], storage=self._reads, data_source=data_source,
                sibling_stage_names=sibling_stage_names, sibling_datasets=sibling_datasets,
            )
        name = query.population_name
        return _StageInference(query=query, data_source=spine_ds, reported=name,
                               row_sources=[name] if name is not None else [])

    async def _spine_population_of(
        self, *, query: SlayerQuery, free: SlayerQuery, data_source: Optional[str], siblings: Dict[str, SiblingStage],
        sibling_datasets: Dict[str, Set[str]],
    ) -> "_StageInference":
        """A spine-reading ``query`` planned from its pinned or inferred population; an inferred pin of the spine itself
        anchors nothing, so its anchor is inferred as unpinned."""
        spine_pin = query.population_inferred and query.population_name == TIME_SPINE_DATASET
        choice = (
            PopulationChoice(datasets=(query.population_name or "",), data_source=data_source or "")
            if query.population is not None and not spine_pin else
            await infer_spine_population(query=free, storage=self._reads, data_source=data_source,
                                         sibling_stages=siblings, sibling_datasets=sibling_datasets)
        )
        p = choice.dataset_name
        data_source_p = choice.data_source or None
        if p == TIME_SPINE_DATASET and data_source_p is None:
            data_source_p = await spine_datasource(queries=[query], storage=self._reads, data_source=data_source,
                                                   sibling_stage_names=set(siblings),
                                                   sibling_datasets=sibling_datasets)
        inferred = query.model_copy(update={"population": p, "population_inferred": True})
        if p == TIME_SPINE_DATASET:
            return _StageInference(query=inferred, data_source=data_source_p, reported=choice.display,
                                   supply=RowSupply(), row_sources=[UNIT_ROWS], pin=p)
        return _StageInference(
            query=inferred, data_source=data_source_p, reported=choice.display, supply=RowSupply(),
            anchor=StageAnchor(datasets=tuple(choice.datasets), linkages=choice.linkages, host=p),
            pin=p if choice.single else None,
        )

    async def _spine_list_datasource(self, *, queries: List[SlayerQuery], stage_names: Set[str]) -> Optional[str]:
        """The one datasource every dataset a spine-reading query list names lives in, if there is one."""
        try:
            return await spine_datasource(
                queries=queries, storage=self._reads, data_source=None, sibling_stage_names=stage_names,
            )
        except PopulationInferenceError:
            return None

    @property
    def offline(self) -> bool:
        """This engine opens no database: its one client refuses every call."""
        return self._offline_client is not None

    def _client_identity(self, datasource: DatasourceConfig) -> EngineCacheKey:
        """``datasource``'s connection identity, the one every engine cache keys on; a constant offline."""
        return _OFFLINE_IDENTITY if self.offline else _sql_client_cache_key(datasource)

    def _client_key(self, datasource: DatasourceConfig) -> ClientCacheKey:
        """``datasource``'s client-cache key: its name and connection identity."""
        return (datasource.name, _OFFLINE_IDENTITY) if self.offline else client_cache_key(datasource)

    def _ds_fingerprint(self, datasource: DatasourceConfig) -> str:
        """Cache-key datasource fingerprint (the connection identity's digests)."""
        return "|".join(self._client_identity(datasource))

    def viewing(self, storage: StorageBackend) -> "SlayerQueryEngine":
        """This engine reading ``storage``: its clients, caches, policy and clock shared."""
        engine = copy.copy(self)
        engine.storage = EngineStorage(storage, client_source=self.client_for)
        engine._reads = cast(StorageBackend, CompositeReadView(engine.storage))
        return engine

    def client_for(self, datasource: DatasourceConfig) -> SqlClient:
        """The one construction point: the cached client for ``datasource``, built by the factory on a miss; offline,
        the one offline client."""
        if self._offline_client is not None:
            return self._offline_client
        connected = datasource.resolve_env_vars()
        key = self._client_key(connected)
        client = self._sql_clients.get(key)
        if client is None:
            factory = self._client_factory
            client = factory(connected) if factory is not None else SlayerSQLClient(datasource=connected)
            self._sql_clients[key] = client
        return client

    async def ingest(
        self, datasource: DatasourceConfig, **scope: Unpack[IngestScopeArgs],
    ) -> List[SlayerDataset]:
        """The datasets a scan of ``datasource`` finds, read through this engine's client."""
        return await ingestion.ingest_datasource_async(datasource, client=self.client_for(datasource), **scope)

    def ingest_sync(self, datasource: DatasourceConfig, **scope: Unpack[IngestScopeArgs]) -> List[SlayerDataset]:
        return self.run_sync(self.ingest(datasource, **scope))

    async def ingest_idempotent(
        self, datasource: DatasourceConfig, **scope: Unpack[IngestScopeArgs],
    ) -> "schema_drift.IdempotentIngestResult":
        """Idempotent ingestion of ``datasource`` into this engine's storage, through this engine's client."""
        return await ingestion.ingest_datasource_idempotent(
            datasource=datasource, storage=self.storage, client=self.client_for(datasource), **scope,
        )

    def ingest_idempotent_sync(
        self, datasource: DatasourceConfig, **scope: Unpack[IngestScopeArgs],
    ) -> "schema_drift.IdempotentIngestResult":
        return self.run_sync(self.ingest_idempotent(datasource, **scope))

    async def _execute_pipeline(
        self,
        query: SlayerQuery,
        named_queries: Dict[str, SlayerQuery],
        runtime_kwarg: Dict[str, Any],
        *,
        splice_chain: Tuple[str, ...] = (),
        dry_run: bool = False,
        explain: bool = False,
        prefer_data_source: Optional[str] = None,
        cache: bool = False,
        original_input: Any = None,
        original_data_source: Optional[str] = None,
    ) -> SlayerResponse:
        """Prepare then dry-run / explain / cache-hook / execute (a miss scans baselines first, then stores)."""
        prepared = await self._prepare_pipeline(
            query=query,
            named_queries=named_queries,
            runtime_kwarg=runtime_kwarg,
            prefer_data_source=prefer_data_source,
            splice_chain=splice_chain,
        )

        # dry_run: return SQL without executing. NEVER cached.
        if dry_run:
            return SlayerResponse(
                data=[], columns=prepared.expected_columns, sql=prepared.sql,
                attributes=prepared.attributes, warnings=prepared.slack_warnings,
                population=prepared.population,
                population_inferred=prepared.population_inferred,
                row_sources=prepared.row_sources,
                time_zone=prepared.time_zone,
                column_types=prepared.column_types,
            )

        # A dialect without EXPLAIN refuses before any database access.
        explain_statements = get_dialect(prepared.dialect).explain_statements(prepared.sql) if explain else None

        use_cache = cache and not dry_run and not explain and not prepared.reads_clock
        # Bind the cache once so a concurrent ``cache_config`` reassignment can't
        # split the get / put across two caches.
        cache_obj = self._cache
        # One resolved snapshot keys the cache, picks the client and records the entry.
        connected = prepared.datasource if self.offline else prepared.datasource.resolve_env_vars()
        key: Optional[str] = None
        if use_cache:
            key = QueryCache.make_key(prepared.sql, self._ds_fingerprint(connected))
            entry = await cache_obj.get(key)
            if entry is not None:
                # Deep copy so caller mutation can't poison the cached response.
                # Population metadata and warnings are per-query, not per-SQL (an
                # explicit and an inferred twin, or two spellings, share a cache key),
                # so report the current query's.
                return entry.response.model_copy(deep=True, update={
                    "population": prepared.population,
                    "population_inferred": prepared.population_inferred,
                    "row_sources": prepared.row_sources,
                    "time_zone": prepared.time_zone,
                    "warnings": list(prepared.slack_warnings),
                })

        # Miss (or cache=False) → a SQL client is required.
        client = self.client_for(connected)

        # explain: run dialect-appropriate EXPLAIN on the query. NEVER cached.
        if explain_statements is not None:
            try:
                explained = await client.explain(explain_statements)
            except Exception as exc:
                await self._maybe_raise_schema_drift(
                    err=exc, datasource=prepared.datasource, read_set=prepared.touched,
                    reads=prepared.reads,
                )
                raise
            return SlayerResponse(
                data=explained.rows, sql=prepared.sql, attributes=prepared.attributes,
                warnings=[*prepared.slack_warnings, *explained.warnings],
                population=prepared.population,
                population_inferred=prepared.population_inferred,
                row_sources=prepared.row_sources,
                time_zone=prepared.time_zone,
                datasource=prepared.datasource,
            )

        # Capture refresh-key baselines before the data query (cached data then
        # reflects a state >= the baseline); a scan failure propagates.
        applicable: list[tuple[str, str]] = []
        refresh_key_values: list[RefreshKeyValue] = []
        if use_cache:
            applicable, refresh_key_values = await self._scan_refresh_key_baselines(
                prepared=prepared, client=client, cache=cache_obj
            )

        response = await self._data_response(prepared=prepared, client=client)

        if use_cache:
            assert key is not None
            entry = self._build_cache_entry(
                prepared=prepared,
                connected=connected,
                response=response,
                original_input=original_input,
                variables=runtime_kwarg,
                data_source=original_data_source,
                created_at=cache_obj.now(),
                applicable=applicable,
                refresh_key_values=refresh_key_values,
            )
            await cache_obj.put(key, entry)
        return response

    async def _check_zones(self, *, prepared: _Prepared, client: SqlClient) -> None:
        """Before the statement runs, the server resolves each zone it converts to: checked once per client and zone
        through the client (concurrent statements share the one check), a failure raised every time."""
        if not prepared.zones:
            return
        dialect = get_dialect(prepared.dialect)
        key = self._client_identity(client.datasource)
        for zone in prepared.zones:
            failure = await self._zone_check(key=key, zone=zone, dialect=dialect, client=client)
            if failure is not None:
                raise failure

    async def _zone_check(
        self, *, key: tuple, zone: str, dialect: SqlDialect, client: SqlClient,
    ) -> Optional[TimeZoneError]:
        """``zone``'s cached check, probing it when none is cached or in flight; a cancelled probe is retried."""
        while True:
            check, owner = self._claim_zone_check(key=key, zone=zone)
            if owner:
                await self._settle_zone_check(check, key=key, zone=zone, dialect=dialect, client=client)
            try:
                return await asyncio.shield(asyncio.wrap_future(check))
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if owner or (task is not None and task.cancelling()):
                    raise  # this statement itself was cancelled

    def _claim_zone_check(
        self, *, key: tuple, zone: str,
    ) -> tuple[concurrent.futures.Future[Optional[TimeZoneError]], bool]:
        """The cached or in-flight check of ``zone``, else a new one this caller owns (and whether it does)."""
        with self._zone_lock:
            checks = self._zone_checks.setdefault(key, {})
            check = checks.get(zone)
            if check is not None:
                return check, False
            check = checks[zone] = concurrent.futures.Future()
            return check, True

    async def _settle_zone_check(
        self, check: concurrent.futures.Future[Optional[TimeZoneError]], *, key: tuple, zone: str,
        dialect: SqlDialect, client: SqlClient,
    ) -> None:
        """Probe ``zone`` into ``check``; on any failure uncache it (the next statement retries) and re-raise."""
        try:
            check.set_result(await self._probe_zone(dialect=dialect, zone=zone, client=client))
        except BaseException as exc:
            with self._zone_lock:
                checks = self._zone_checks.get(key, {})
                if checks.get(zone) is check:
                    del checks[zone]
            check.set_exception(exc)
            raise

    @staticmethod
    async def _probe_zone(*, dialect: SqlDialect, zone: str, client: SqlClient) -> Optional[TimeZoneError]:
        probe = dialect.zone_probe(ZoneInfo(zone))
        if probe is None:
            return None
        result = await client.execute(sql=probe.sql(dialect=dialect.sqlglot_name))
        value = next(iter(result.rows[0].values()), None) if result.rows else None
        return dialect.unresolved_zone_error(ZoneInfo(zone)) if value is None else None

    async def _data_response(self, *, prepared: _Prepared, client: SqlClient) -> SlayerResponse:
        """The prepared data query's response."""
        result = await self._run_data_query(prepared=prepared, client=client)
        return SlayerResponse(
            data=result.rows, columns=_projection_ordered(prepared.expected_columns, result.rows), sql=prepared.sql,
            attributes=prepared.attributes, warnings=[*prepared.slack_warnings, *result.warnings],
            population=prepared.population,
            population_inferred=prepared.population_inferred,
            row_sources=prepared.row_sources,
            time_zone=prepared.time_zone,
            datasource=prepared.datasource,
            column_types=prepared.column_types,
        )

    @probes.probe(name="query.run", result=lambda executed: {"query.rows": len(executed.rows)})
    async def _run_data_query(
        self, *, prepared: _Prepared, client: SqlClient
    ) -> ExecutionResult:
        """Run the prepared data query (schema-drift attribution on error); decodes result keys."""
        await self._check_zones(prepared=prepared, client=client)
        try:
            result = await client.execute(sql=prepared.sql)
        except Exception as exc:
            await self._maybe_raise_schema_drift(
                err=exc, datasource=prepared.datasource, read_set=prepared.touched,
                reads=prepared.reads,
            )
            raise
        dialect = get_dialect(prepared.dialect)
        # Pass canonical aliases so length-fitted keys are restored.
        rows = dialect.decode_result_keys(result.rows, aliases=prepared.expected_columns)
        rows = dialect.list_cells(rows, columns=prepared.list_columns)
        decimals = [c for c, t in prepared.column_types.items() if t is DataType.DECIMAL]
        rows = dialect.decimal_cells(time_of_day_cells(rows, columns=prepared.time_columns), columns=decimals)
        rows = dialect.planned_cells(rows, column_types=prepared.column_types)
        return result.model_copy(update={"rows": rows})

    async def _scan_one_table_values(
        self,
        *,
        table: str,
        exprs: "list[str]",
        dialect: str,
        datasource: DatasourceConfig,
        client: SqlClient,
    ) -> "dict[str, Any]":
        """One batched refresh-key scan → ``{expression: value}``; policy-rewritten like the data query."""
        scan = self._cache.build_refresh_key_sql(table, exprs, dialect)
        scan = await self._apply_policy(statement=scan, dialect=dialect, datasource=datasource)
        rows = (await client.execute(sql=scan.sql(dialect=dialect))).rows
        row0 = rows[0] if rows else {}
        return {e: row0.get(self._cache.rk_alias(i)) for i, e in enumerate(exprs)}

    async def _scan_refresh_key_baselines(
        self, *, prepared: _Prepared, client: SqlClient, cache: QueryCache
    ) -> "tuple[list[tuple[str, str]], list[RefreshKeyValue]]":
        """Capture write-time refresh-key baselines ``(applicable, refresh_key_values)`` (same order; failures propagate)."""
        applicable = cache.applicable_keys(tables=prepared.tables, dialect=prepared.dialect)
        if not applicable:
            return [], []
        by_table = self._group_expressions_by_table(applicable)
        scanned: dict[str, dict[str, Any]] = {}
        for table, exprs in by_table.items():
            scanned[table] = await self._scan_one_table_values(
                table=table, exprs=exprs, dialect=prepared.dialect,
                datasource=prepared.datasource, client=client,
            )
        values = [
            RefreshKeyValue(table=t, expression=e, value=scanned[t][e])
            for (t, e) in applicable
        ]
        return applicable, values

    @staticmethod
    def _group_expressions_by_table(
        applicable: "list[tuple[str, str]]",
    ) -> "dict[str, list[str]]":
        """Collate ``(table, expression)`` pairs into ``{table: [exprs]}``, deduped, order-stable."""
        by_table: dict[str, list[str]] = {}
        for table, expr in applicable:
            exprs = by_table.setdefault(table, [])
            if expr not in exprs:
                exprs.append(expr)
        return by_table

    def _build_cache_entry(
        self,
        *,
        prepared: _Prepared,
        connected: DatasourceConfig,
        response: SlayerResponse,
        original_input: Any,
        variables: Optional[Dict[str, Any]],
        data_source: Optional[str],
        created_at: float,
        applicable: "list[tuple[str, str]]",
        refresh_key_values: "list[RefreshKeyValue]",
    ) -> _CacheEntry:
        """Build a ``_CacheEntry`` with deep copies of the response and original input; ``connected`` is the resolved
        datasource the response was read from."""
        ds_key = self._client_identity(connected)
        return _CacheEntry(
            response=response.model_copy(deep=True),
            sql=prepared.sql,
            ds_fingerprint="|".join(ds_key),
            dialect=prepared.dialect,
            ds_key=ds_key,
            resolved_data_source=prepared.resolved_data_source,
            original_input=copy.deepcopy(original_input),
            # Deep copy so nested values can't be mutated into a refresh replay.
            variables=copy.deepcopy(dict(variables)) if variables else None,
            data_source=data_source,
            created_at=created_at,
            applicable=list(applicable),
            refresh_key_values=list(refresh_key_values),
        )

    async def evict(
        self,
        query: "SlayerQuery | dict | list[SlayerQuery | dict] | str",
        variables: Optional[Dict[str, Any]] = None,
        *,
        data_source: Optional[str] = None,
        refine: "QueryRefinement | dict | None" = None,
    ) -> bool:
        """Remove one cached entry, recomputing its key DB-free; ``True`` if present."""
        runtime_kwarg = variables or {}
        main_query, named_queries, prefer_ds, splice_chain = await self._normalize_input(
            resolve_run_input(query, refine), runtime_kwarg=runtime_kwarg, prefer_data_source=data_source
        )
        prepared = await self._prepare_pipeline(
            query=main_query,
            named_queries=named_queries,
            splice_chain=splice_chain,
            runtime_kwarg=runtime_kwarg,
            prefer_data_source=prefer_ds,
        )
        key = QueryCache.make_key(prepared.sql, self._ds_fingerprint(prepared.datasource))
        return await self._cache.delete(key)

    def evict_sync(
        self,
        query: "SlayerQuery | dict | list[SlayerQuery | dict] | str",
        variables: Optional[Dict[str, Any]] = None,
        *,
        data_source: Optional[str] = None,
        refine: "QueryRefinement | dict | None" = None,
    ) -> bool:
        """Synchronous wrapper for :meth:`evict`."""

        return self.run_sync(self.evict(query, variables=variables, data_source=data_source, refine=refine))

    async def _reexecute_entry(self, entry: _CacheEntry, now: float) -> Optional[_CacheEntry]:
        """Re-prepare + re-execute a stale entry, pinning its connection identity via
        ``override_datasource`` so no config change migrates it; raises if the client is gone.
        ``None`` when the query now reads the clock (never cached)."""
        client = self._sql_clients.get(_entry_client_key(entry))
        if client is None:
            raise RuntimeError(
                f"no cached SQL client for datasource fingerprint {entry.ds_key!r}; "
                "cannot pin re-execution to the entry's connection identity"
            )
        main_query, named_queries, prefer_ds, splice_chain = await self._normalize_input(
            entry.original_input,
            runtime_kwarg=entry.variables or {},
            prefer_data_source=entry.resolved_data_source,
        )
        prepared = await self._prepare_pipeline(
            query=main_query,
            named_queries=named_queries,
            splice_chain=splice_chain,
            runtime_kwarg=entry.variables or {},
            prefer_data_source=prefer_ds,
            override_datasource=client.datasource,
        )
        if prepared.reads_clock:
            return None
        applicable, refresh_key_values = await self._scan_refresh_key_baselines(
            prepared=prepared, client=client, cache=self._cache
        )
        response = await self._data_response(prepared=prepared, client=client)
        return self._build_cache_entry(
            prepared=prepared,
            connected=client.datasource,
            response=response,
            original_input=entry.original_input,
            variables=entry.variables,
            data_source=entry.data_source,
            created_at=now,
            applicable=applicable,
            refresh_key_values=refresh_key_values,
        )

    async def refresh(self) -> RefreshResult:  # NOSONAR S3776 — Cube-style refresh: snapshot → collate scans → per-entry TTL/refresh-key decision
        """Cube-style explicit refresh over all cached entries.

        Per entry: TTL-expired ⇒ re-exec (``expired_refreshed``); applicable scan
        failed ⇒ ``unchanged``; a refresh-key value moved ⇒ re-exec (``refreshed``);
        else ``unchanged``. Errors become :class:`RefreshError`, keeping the entry.
        """
        result = RefreshResult()
        snapshot = await self._cache.snapshot()
        if not snapshot:
            return result

        # Collate {client key: {table: ordered exprs}} so each entry scans through its own client.
        collate: dict[ClientCacheKey, dict[str, list[str]]] = {}
        for entry in snapshot.values():
            if not entry.applicable:
                continue
            tables = collate.setdefault(_entry_client_key(entry), {})
            for table, expr in entry.applicable:
                exprs = tables.setdefault(table, [])
                if expr not in exprs:
                    exprs.append(expr)

        # One batched scan per (ds_key, table), continue-on-error per table,
        # through the write-time client (no name re-resolution).
        scanned: dict[tuple[ClientCacheKey, str], dict[str, Any]] = {}
        failed: set[tuple[ClientCacheKey, str]] = set()
        for ds_key, tables in collate.items():
            client = self._sql_clients.get(ds_key)
            for table, exprs in tables.items():
                if client is None:
                    # Write-time client gone (shouldn't happen). Fail-soft: keep
                    # the entry rather than scan a re-resolved, wrong database.
                    failed.add((ds_key, table))
                    result.errors.append(RefreshError(
                        key=table, phase="refresh_key_scan",
                        message=f"no cached SQL client for datasource fingerprint {ds_key!r}",
                    ))
                    continue
                try:
                    datasource = client.datasource
                    dialect = self._dialect_for_type(datasource.type)
                    scanned[(ds_key, table)] = await self._scan_one_table_values(
                        table=table, exprs=exprs, dialect=dialect,
                        datasource=datasource, client=client,
                    )
                except Exception as exc:
                    failed.add((ds_key, table))
                    result.errors.append(RefreshError(
                        key=table, phase="refresh_key_scan", message=str(exc),
                    ))

        for key, entry in snapshot.items():
            now = self._cache.now()
            ttl = self._cache.config.ttl_seconds
            ttl_expired = ttl is not None and (now - entry.created_at) > ttl
            if ttl_expired:
                bucket = result.expired_refreshed
            else:
                dk = _entry_client_key(entry)
                if any((dk, t) in failed for (t, _e) in entry.applicable):
                    result.unchanged.append(key)
                    continue
                moved = any(
                    QueryCache.values_differ(
                        scanned.get((dk, rkv.table), {}).get(rkv.expression),
                        rkv.value,
                    )
                    for rkv in entry.refresh_key_values
                )
                if not moved:
                    result.unchanged.append(key)
                    continue
                bucket = result.refreshed

            # Bucket only after a successful re-exec AND a landed commit: a
            # failure or a guard-skipped commit must not report as refreshed.
            try:
                new_entry = await self._reexecute_entry(entry, now)
            except Exception as exc:
                result.errors.append(RefreshError(
                    key=key, phase="re_execute", message=str(exc),
                ))
                continue
            if new_entry is None:
                await self._cache.delete(key)
                continue
            new_key = QueryCache.make_key(new_entry.sql, new_entry.ds_fingerprint)
            replaced = await self._cache.commit_replace(
                old_key=key, expected=entry, new_key=new_key, new_entry=new_entry,
            )
            if replaced:
                bucket.append(key)

        return result

    def refresh_sync(self) -> RefreshResult:
        """Synchronous wrapper for :meth:`refresh`."""

        return self.run_sync(self.refresh())

    def _normalize_stage(
        self,
        *,
        query: SlayerQuery,
        bundle: ResolvedSourceBundle,
        sibling_names: "set[str]",
    ) -> "tuple[SlayerQuery, list[NormalizationWarning]]":
        """Slack-normalize one stage against its resolved dataset (sibling-sourced → ``dataset=None``)."""
        sm = query.population
        dataset: Optional[SlayerDataset] = None
        if query.name and query.name in bundle.stage_source_datasets:
            # A named non-root stage normalizes against its own source dataset, not
            # the root; sibling-sourced stages fall through to dataset=None.
            dataset = bundle.stage_source_datasets[query.name]
        elif isinstance(sm, str):
            if sm not in sibling_names:
                dataset = bundle.get_referenced_dataset(sm)
                if dataset is None and (
                    bundle.population is not None
                    and bundle.population.name == sm
                ):
                    dataset = bundle.population
        else:
            dataset = bundle.population
        if dataset is not None and dataset.source_queries:
            dataset = None  # a query-backed source is read as a spliced stage
        norm = normalize_query(query, dataset=with_own_extension(dataset, query))
        out = norm.query if norm.query is not None else query
        return out, list(norm.warnings)

    async def _validate_read_set(
        self, *, datasource: DatasourceConfig, read_set: "Set[str]",
        findings_out: "Optional[List[schema_drift.RetypeFinding | schema_drift.UntypedFinding]]" = None,
    ) -> "List[schema_drift.ToDeleteEntry]":
        """Drift entries for the read persisted datasets of ``datasource``, over reused live facts."""
        identities = await self.storage._list_all_dataset_identities()
        available = {n for d, n in identities if d == datasource.name}
        datasets: List[SlayerDataset] = []
        for name in sorted(read_set & available):
            m = await self.storage.get_dataset(name, data_source=datasource.name)
            if m is not None:
                datasets.append(m)
        async with self._drift_snapshots.acquire(datasource, key=self._client_key(datasource)) as snapshot:
            return await schema_drift.validate_datasource(
                datasource=datasource,
                datasets=datasets,
                client=self.client_for(datasource),
                available_in_ds=available,
                snapshot=snapshot,
                findings_out=findings_out,
            )

    async def _maybe_raise_schema_drift(
        self,
        *,
        err: BaseException,
        datasource: DatasourceConfig,
        read_set: "Set[str]",
        reads: StatementReads,
    ) -> None:
        """Raise ``SchemaDriftError`` if ``err`` is attributable to drift touching what the
        statement reads; else return so the caller re-raises. Attribution errors are swallowed."""
        try:
            found: List[schema_drift.RetypeFinding | schema_drift.UntypedFinding] = []
            entries = await self._validate_read_set(
                datasource=datasource, read_set=read_set, findings_out=found,
            )
            # An "invalid_sql" entry restates the query failure itself, so it is no drift evidence.
            filtered = [
                e for e in entries
                if schema_drift.touches(reads, e) and getattr(e, "cause", "schema_drift") != "invalid_sql"
            ]
            findings = [f for f in found if schema_drift.touches(reads, f)]
            if filtered or findings:
                raise SchemaDriftError(
                    datasets=sorted({e.dataset_name for e in filtered} | {f.dataset_name for f in findings}),
                    to_delete=filtered,
                    original=err,
                    findings=findings,
                )
        except SchemaDriftError:
            raise
        except Exception as inner:
            logger.debug(
                "schema-drift attribution swallowed an internal error: %s",
                inner,
            )

    def _build_type_probe_query(self, dataset: SlayerDataset, *, population: Optional[str] = None) -> SlayerQuery:
        """SlayerQuery type-probing a dataset's fields (prefers ``max``, skips identifiers), read from ``population``
        (default: the dataset)."""
        population = population or dataset.name
        metrics: List[QueryMetric] = []
        for c in dataset.fields:
            if c.hidden or is_identifier(field=c, dataset=dataset):
                continue
            if c.allowed_aggregations is not None:
                allowed = list(c.allowed_aggregations)
            else:
                allowed = sorted(DEFAULT_AGGREGATIONS_BY_TYPE.get(c.datatype, frozenset()) if c.datatype else ())
            if not allowed:
                continue
            agg = "max" if "max" in allowed else allowed[0]
            metrics.append(QueryMetric(metric=f"{agg}({qualified_reference(population, c.name)})"))
        return SlayerQuery(population=population, metrics=metrics)

    async def _plan_type_probe(
        self, *, stored: SlayerDataset, dataset: SlayerDataset, datasource: DatasourceConfig,
        datasources: _StatementDatasources,
    ) -> "tuple[PlannedStatement, str, PlannedQuery]":
        """The type probe of ``dataset`` as a statement tree, its dialect and root plan. A query-backed
        ``stored`` dataset is probed by one more stage over its own stages, as run-by-name splices them."""
        probe_query = self._build_type_probe_query(dataset=dataset)
        if stored.source_queries:
            main_query, named_queries = await self._read_stages(stored, runtime_kwarg={})
            root_name = main_query.name or stored.name
            rendered = await self._plan_and_render(
                query=self._build_type_probe_query(dataset=dataset, population=root_name),
                named_queries={**named_queries, root_name: main_query.model_copy(update={"name": root_name})},
                runtime_kwarg={}, prefer_data_source=None, type_probe=True, datasources=datasources,
            )
            return rendered.built, rendered.dialect, rendered.planned_list[-1]
        # Render a template dataset's Mode-A {var} surfaces from its own
        # defaults before probe SQL; an undefaulted {var} degrades to {}.
        dataset = _render_probe_dataset(dataset, dialect=dialect_for_ds_type(datasource.type))
        bundle = await slayer.engine.bundle_builder.build_resolved_source_bundle(
            query=probe_query,
            storage=self._reads,
            data_source=dataset.data_source or None,
            runtime_variables={},
            named_queries={},
            now=self._clock(),
            resolve_types=functools.partial(self._resolve_unknown_types, datasources=datasources),
        )
        dialect = self._dialect_for_type(datasource.type)
        bundle = await self._resolved_bundle(bundle.model_copy(update={
            "dialect": dialect, "datasource_type": datasource.type, "population": dataset,
            "referenced_datasets": [dataset if m.name == dataset.name else m for m in bundle.referenced_datasets],
        }), datasource=datasource)
        planned = plan_stages(queries=[probe_query], bundle=bundle)
        root = planned[-1]
        render_dialect = await self._render_dialect(
            dialect=dialect, datasource=datasource, planned_list=planned, bundle=bundle,
        )
        with condition_resolver(condition_resolver_for(ds_type=datasource.type)):
            built = build_planned_statement(
                planned, bundle=bundle, dialect=render_dialect,
                projection_aliases=projection_result_keys(root_planned=root), type_probe=True,
            )
        return built, dialect, root

    async def get_result_column_types(  # NOSONAR(S3776) — linear probe pipeline: query-backed prelude → bundle → expand-nested → plan → render → execute → result-key map-back. Splitting hides the order; each step is its own try/except + early-return so flatness is the easier read.
        self,
        dataset_name: str,
        data_source: Optional[str] = None,
    ) -> Dict[str, ResultColumnType]:
        """The probed SLayer type and database type name of each non-identifier field of a dataset."""
        stored = await self.storage.get_dataset(dataset_name, data_source=data_source)
        if stored is None or stored.composite is not None:
            # A composite's types are its members'.
            return {}

        # Expand query-backed datasets first so the resolved virtual dataset (fresh
        # data_source + inner fields) drives datasource + probeable-fields, not
        # a stale stored value.
        dataset = stored
        datasources = _StatementDatasources(self.storage)
        if stored.source_queries:
            try:
                # No caller variables here; an undefaulted {var} degrades to {} below.
                dataset = (await self._query_backed_expansion(dataset=stored, datasources=datasources)).virtual_dataset()
            except QueryBackedCycleError:
                raise
            except Exception:
                logger.warning(
                    "get_result_column_types: failed to resolve query-backed dataset '%s'",
                    dataset_name,
                )
                return {}

        probeable = [
            c for c in dataset.fields
            if not c.hidden and not is_identifier(field=c, dataset=dataset)
        ]
        if not probeable:
            return {}

        try:
            datasource = await self._resolve_datasource(dataset=dataset, datasources=datasources)
        except ValueError:
            return {}

        client = self.client_for(datasource)

        try:
            built, dialect, root = await self._plan_type_probe(
                stored=stored, dataset=dataset, datasource=datasource, datasources=datasources,
            )
            # Type probing honours the forced-filter policy too; a policy failure
            # degrades to {} rather than leaking an unscoped probe.
            statement = await self._apply_policy(statement=built.statement, dialect=dialect, datasource=datasource)
            probe = built.model_copy(update={"statement": statement}).mint_probe(policy_scoped=self.policy is not None)
        except Exception:
            logger.warning(
                "get_result_column_types plan/generate failed for dataset '%s'",
                dataset_name,
            )
            return {}

        try:
            raw_types = await client.get_result_column_types(probe)
        except Exception:
            logger.warning(
                "get_result_column_types probe failed for dataset '%s'", dataset_name,
            )
            return {}

        # Decode emitted (alias-mangled / length-fitted) keys back to canonical
        # dotted form for the ``full`` lookups below.
        raw_types = get_dialect(dialect).decode_result_keys(
            [raw_types], aliases=projection_result_keys(root_planned=root),
        )[0]

        # Map qualified aliases back to bare metric names.
        result: Dict[str, ResultColumnType] = {}
        source_relation = root.source_relation
        for slot in slots_in_phase(root.slots, phase=Phase.AGGREGATE):
            if slot.hidden:
                continue
            bare = _bare_source_name(slot.key)
            if bare is None:
                continue
            full = slot.public_name or f"{source_relation}.{slot.declared_name}"
            if full in raw_types:
                result[bare] = raw_types[full]
        # A metric answered by a regroup producer surfaces as a placeholder ROW
        # slot; its source lives on the substitution's original key.
        slot_by_key = {s.key: s for s in slots_in_phase(root.slots, phase=Phase.ROW)}
        for attach in root.regroup_attach_plans:
            for sub in attach.substitutions:
                ph_slot = slot_by_key.get(sub.placeholder)
                if ph_slot is None or ph_slot.hidden:
                    continue
                bare = _bare_source_name(sub.original_key)
                if bare is None or bare in result:
                    continue
                full = ph_slot.public_name or f"{source_relation}.{ph_slot.declared_name}"
                if full in raw_types:
                    result[bare] = raw_types[full]
        return result

    def execute_sync(
        self,
        query: "SlayerQuery | dict | list[SlayerQuery | dict] | str",
        variables: Optional[Dict[str, Any]] = None,
        *,
        dry_run: bool = False,
        explain: bool = False,
        data_source: Optional[str] = None,
        cache: bool = False,
        refine: "QueryRefinement | dict | None" = None,
        conformance: "Conformance | str" = Conformance.SLAYER,
        result_binding: "ResultBinding | str | None" = None,
    ) -> SlayerResponse:
        """Synchronous wrapper for execute(), run through ``run_sync``."""
        return self.run_sync(self.execute(
            query, variables=variables, dry_run=dry_run, explain=explain, data_source=data_source, cache=cache,
            refine=refine, conformance=conformance, result_binding=result_binding,
        ))

    async def execute_slayer_sql(
        self,
        text: str,
        variables: Optional[Dict[str, Any]] = None,
        *,
        parameters: Optional[Sequence[Any]] = None,
        dry_run: bool = False,
        explain: bool = False,
        data_source: Optional[str] = None,
        conformance: "Conformance | str" = Conformance.SLAYER,
        row_cap: Optional[int] = None,
        forgiving: bool = False,
    ) -> SlayerResponse:
        """Run SLayer SQL statement ``text`` (``conformance`` ``slayer`` or ``ossie``) as the native query it
        converts to, ``parameters`` bound to its positional placeholders; result columns follow its select list.
        ``row_cap`` bounds the rows of a statement that sets no row limit of its own; ``forgiving`` reads a refusal
        that carries a reading."""
        return await execute_slayer_sql(self, text, variables=variables, parameters=parameters, dry_run=dry_run,
                                        explain=explain, data_source=data_source, conformance=conformance,
                                        row_cap=row_cap, forgiving=forgiving)

    def execute_slayer_sql_sync(
        self,
        text: str,
        variables: Optional[Dict[str, Any]] = None,
        *,
        parameters: Optional[Sequence[Any]] = None,
        dry_run: bool = False,
        explain: bool = False,
        data_source: Optional[str] = None,
        conformance: "Conformance | str" = Conformance.SLAYER,
        row_cap: Optional[int] = None,
        forgiving: bool = False,
    ) -> SlayerResponse:
        """Synchronous wrapper for execute_slayer_sql(), run through ``run_sync``."""
        return self.run_sync(self.execute_slayer_sql(
            text, variables=variables, parameters=parameters, dry_run=dry_run, explain=explain,
            data_source=data_source, conformance=conformance, row_cap=row_cap, forgiving=forgiving,
        ))

    async def describe_slayer_sql(
        self, text: str, *, data_source: Optional[str] = None, conformance: "Conformance | str" = Conformance.SLAYER,
    ) -> List[OutputColumn]:
        """SLayer SQL statement ``text``'s result columns in order, each with its datatype and whether it is a
        measure column; reads no database."""
        return await describe_slayer_sql(self, text, data_source=data_source, conformance=conformance)

    def describe_slayer_sql_sync(
        self, text: str, *, data_source: Optional[str] = None, conformance: "Conformance | str" = Conformance.SLAYER,
    ) -> List[OutputColumn]:
        """Synchronous wrapper for describe_slayer_sql(), run through ``run_sync``."""
        return self.run_sync(self.describe_slayer_sql(text, data_source=data_source, conformance=conformance))

    async def describe_slayer_sql_parameters(
        self, text: str, *, data_source: Optional[str] = None, conformance: "Conformance | str" = Conformance.SLAYER,
    ) -> List[Optional[DataType]]:
        """The datatype of each positional placeholder of statement ``text`` (``None`` where it has none); reads no
        database."""
        return await describe_slayer_sql_parameters(self, text, data_source=data_source, conformance=conformance)

    async def planned_column_types(
        self, query: "SlayerQuery | dict | list[SlayerQuery | dict]", *, data_source: Optional[str] = None,
    ) -> List[Optional[DataType]]:
        """The planned datatype of each result column of ``query``, in result order; reads no database."""
        rendered = await self._rendered_unrun(query, data_source=data_source)
        types = result_column_types(root_planned=rendered.planned_list[-1])
        return [types.get(name) for name in rendered.statement.named_selects]

    async def returned_column_types(
        self, query: "SlayerQuery | dict", *, data_source: Optional[str] = None,
    ) -> List[Optional[Tuple[DataType, Optional[DataType]]]]:
        """The type of the value each result column of ``query`` returns (its projection cast's), with a list's
        element type, in result order; reads no database."""
        rendered = await self._rendered_unrun(query, data_source=data_source)
        types = returned_column_types(root_planned=rendered.planned_list[-1], dialect=get_dialect(rendered.dialect))
        return [types.get(name) for name in rendered.statement.named_selects]

    async def _rendered_unrun(
        self, query: "SlayerQuery | dict | list[SlayerQuery | dict]", *, data_source: Optional[str],
    ) -> _Rendered:
        """``query`` planned and rendered in result order, without running it."""
        with collect_legacy_spellings(), announced_by_caller(), one_upgrade_pass():
            run_input = _validated_run_input(resolve_run_input(query, None))
            main_query, named_queries, prefer_data_source, splice_chain = await self._normalize_input(
                run_input, runtime_kwarg={}, prefer_data_source=data_source)
            return await self._plan_and_render(
                query=main_query, named_queries=named_queries, runtime_kwarg={},
                prefer_data_source=prefer_data_source, splice_chain=splice_chain, result_order=True)

    async def query_backed_column_types(self, dataset: SlayerDataset) -> Dict[str, DataType]:
        """Each column of query-backed ``dataset`` with the datatype of its final stage's field; reads no database."""
        expansion = await self._query_backed_expansion(dataset=dataset, prefer_data_source=dataset.data_source or None)
        return {f.name: f.datatype for f in expansion.stage_schema.fields}

    @staticmethod
    def rows_response(rows: List[Dict[str, Any]], *, columns: Dict[str, DataType]) -> SlayerResponse:
        """A response of ``rows`` no query produced, under typed ``columns``."""
        return SlayerResponse(data=rows, columns=list(columns), column_types=dict(columns))

    async def _scope_bare_name_to_datasource(
        self, *, raw: str, name: str, data_source: str
    ) -> "tuple[str, str, str]":
        """Resolve a dotless item within one datasource → ``(ds, dataset, leaf)``."""
        datasets = await _all_datasets_in_datasource(self.storage, data_source)
        if any(m.name == name for m in datasets):
            raise ValueError(
                f"'{raw}' resolves to dataset '{name}' in '{data_source}', which "
                f"is not a field or metric. recommend_population needs "
                f"'dataset.field' / 'dataset.metric' items."
            )
        # Ownership is field/metric only; a same-named custom aggregation drives
        # only the aggregation-specific error below, never ambiguity.
        owners = [
            m for m in datasets
            if m.get_field(name) is not None or m.get_metric(name) is not None
        ]
        if len(owners) == 1:
            return data_source, owners[0].name, name
        if len(owners) > 1:
            names = sorted(m.name for m in owners)
            raise ValueError(
                f"'{raw}' is ambiguous in datasource '{data_source}' — matches "
                f"{names}. Qualify it as '<dataset>.{name}'."
            )
        if any(m.get_aggregation(name) is not None for m in datasets):
            raise ValueError(
                f"'{raw}' names a custom aggregation in datasource "
                f"'{data_source}'. Aggregations are operators applied to "
                f"fields, not relationship-path targets — pass the field."
            )
        raise ValueError(
            f"'{raw}' does not name a field or metric in datasource "
            f"'{data_source}'."
        )

    async def _resolve_recommend_item(
        self, *, raw: str, data_source: str | None
    ) -> "tuple[_ResolvedItem, list[str]]":
        """Resolve + validate one recommend_population item; must be a qualified field, metric or row count."""
        await self._refuse_unqualified_item(raw, data_source=data_source)
        entity_ref, suffix = split_entity_agg_ref(raw)
        warnings: list[str] = []
        if entity_ref.endswith(".*"):
            return await self._resolve_recommend_row_count(raw=raw, entity_ref=entity_ref, suffix=suffix,
                                                           data_source=data_source), warnings
        through = await self._recommend_composite_item(raw=raw, entity_ref=entity_ref, suffix=suffix,
                                                       data_source=data_source)
        if through is not None:
            return through, warnings
        if data_source and len(name_segments(entity_ref)) == 1:
            ds, dataset_name, leaf = await self._scope_bare_name_to_datasource(
                raw=raw, name=entity_ref, data_source=data_source,
            )
        else:
            (ds, dataset_name, leaf), warnings = await self._resolve_dotted_recommend_item(
                raw=raw, entity_ref=entity_ref, data_source=data_source)
        owning = await self.storage.get_dataset(dataset_name, data_source=ds)
        if owning is None:
            raise ValueError(
                f"'{raw}' resolves to dataset '{dataset_name}' in '{ds}', which "
                f"is not a saved dataset."
            )
        member = peek_dataset_member(dataset=owning, name=leaf)
        if member is None:
            if owning.get_aggregation(leaf) is not None:
                raise ValueError(
                    f"'{raw}' names the custom aggregation '{leaf}' on "
                    f"'{dataset_name}'. Aggregations are operators applied to "
                    f"fields, not relationship-path targets — pass the field."
                )
            raise ValueError(
                f"'{raw}' does not name a field or metric on '{dataset_name}'."
            )
        # An aggregation suffix or a saved-metric leaf makes this an
        # attachment (reachability-only); a plain field is a determination item.
        attachment = suffix is not None or isinstance(member, DatasetMetric)
        item = _ResolvedItem(
            input_item=raw, data_source=ds, dataset=dataset_name,
            leaf=leaf, suffix=suffix, attachment=attachment,
        )
        return item, warnings

    async def _recommend_composite_item(
        self, *, raw: str, entity_ref: str, suffix: str | None, data_source: str | None,
    ) -> "Optional[_ResolvedItem]":
        """An item read through a composite, on the composite: its own name, or a name a member exposes under the
        member's alias; anything past what it reaches is refused. ``None`` when ``entity_ref`` reads no composite."""
        parts = name_segments(entity_ref)
        if data_source is not None and parts and parts[0] == data_source and len(parts) > 2:
            parts = parts[1:]
        if len(parts) < 2:
            return None
        head = await self.storage.get_dataset(parts[0], data_source=data_source)
        if head is None or head.composite is None:
            return None
        loaded = DocumentLoadFailures().skip(await self.storage.load_datasets(data_source=head.data_source))
        resolution = resolve_composite(head, peers={d.name: d for d in loaded})
        name = resolution.name(parts[1])
        member = resolution.member(parts[1])
        if len(parts) == 2 and name is not None and name.kind != "member":
            metric = name.kind in ("metric", "flat_metric")
            return _ResolvedItem(input_item=raw, data_source=head.data_source, dataset=head.name, leaf=parts[1],
                                 suffix=suffix, attachment=suffix is not None or metric)
        if len(parts) == 3 and member is not None and parts[2] in [*member.fields, *member.metrics]:
            return _ResolvedItem(input_item=raw, data_source=head.data_source, dataset=head.name, leaf=parts[2],
                                 member=parts[1], suffix=suffix,
                                 attachment=suffix is not None or parts[2] in member.metrics)
        raise _composite_item_boundary(composite=head.name, parts=parts, name=name, member=member,
                                       resolution=resolution)

    async def _resolve_dotted_recommend_item(
        self, *, raw: str, entity_ref: str, data_source: str | None,
    ) -> "tuple[tuple[str, str, str], list[str]]":
        """``(datasource, dataset, leaf)`` of a dotted item, and the resolution's warnings."""
        # Force a dotted item into ``data_source`` unless it already leads
        # with it, so a dataset colliding with a datasource name still resolves
        # and a foreign-datasource ref fails as cross-datasource.
        resolution_input = entity_ref
        if data_source and (entity_segments(entity_ref) or (entity_ref,))[0] != data_source:
            resolution_input = f"{data_source}.{entity_ref}"
        res = await resolve_entity(resolution_input, storage=self.storage)
        segs = list(entity_segments(res.canonical_forms[0]) or ())
        if len(segs) < 3:
            raise ValueError(
                f"'{raw}' resolves to '{res.canonical_forms[0]}', which is "
                f"not a field or metric. recommend_population needs "
                f"'dataset.field' / 'dataset.metric' items."
            )
        return (segs[0], segs[1], segs[2]), res.warnings

    async def _refuse_unqualified_item(self, raw: str, *, data_source: str | None) -> None:
        """A bare name or ``count(*)`` item is refused as a query refuses it, suggesting the qualified spellings."""
        try:
            node = parse_expr(raw)
        except ValueError:
            return
        source = node.source if isinstance(node, AggCall) else node
        if isinstance(source, StarSource):
            raise unqualified_count()
        if isinstance(source, Ref):
            datasets: list[SlayerDataset] = []
            for ds in [d for d in await self.storage.list_datasources() if data_source in (None, d)]:
                datasets.extend(await _all_datasets_in_datasource(self.storage, ds))
            raise unknown_metric(source.name, datasets=datasets)

    async def _resolve_recommend_row_count(
        self, *, raw: str, entity_ref: str, suffix: str | None, data_source: str | None,
    ) -> "_ResolvedItem":
        """``count(<dataset>.*)``: an attachment on its dataset."""
        dataset_ref = entity_ref[:-2]
        if data_source and (entity_segments(dataset_ref) or (dataset_ref,))[0] != data_source:
            dataset_ref = f"{data_source}.{dataset_ref}"
        res = await resolve_entity(dataset_ref, storage=self.storage)
        segs = list(entity_segments(res.canonical_forms[0]) or ())
        if len(segs) != 2:
            raise ValueError(f"'{raw}' is not a row count of one dataset; write count(<dataset>.*).")
        return _ResolvedItem(input_item=raw, data_source=segs[0], dataset=segs[1], leaf="*", suffix=suffix,
                             attachment=True)

    async def _recommend_resolve_items(
        self, *, items: list[str], data_source: str | None
    ) -> "tuple[list[_ResolvedItem], list[str]]":
        """Resolve every input item, then enforce single-datasource + dedup."""
        resolved: list[_ResolvedItem] = []
        warnings: list[str] = []
        seen_inputs: set[str] = set()
        for original in items:
            raw = original.strip()
            if not raw or raw in seen_inputs:
                continue
            seen_inputs.add(raw)
            item, item_warnings = await self._resolve_recommend_item(
                raw=raw, data_source=data_source,
            )
            resolved.append(item)
            warnings.extend(item_warnings)

        if not resolved:
            raise ValueError("recommend_population requires at least one item.")
        datasources = {r.data_source for r in resolved}
        if len(datasources) > 1:
            raise ValueError(
                f"items span multiple datasources {sorted(datasources)}; "
                f"cross-datasource queries are not supported. Pass items from "
                f"a single datasource (optionally set data_source=...)."
            )
        deduped_warnings: list[str] = []
        seen_w: set[str] = set()
        for w in warnings:
            if w not in seen_w:
                seen_w.add(w)
                deduped_warnings.append(w)
        return resolved, deduped_warnings

    async def recommend_population(  # NOSONAR(S3776) — cohesive: small named reach/validity closures over shared state read clearer inline than hoisted
        self,
        items: list[str],
        *,
        data_source: str | None = None,
        root_hint: str | None = None,
    ) -> PopulationRecommendation:
        """Recommend the query root for ``dataset.field`` / ``dataset.metric`` items, plus each item's path.

        Selection is the dimension anchor's rule over the field items — the root Ossie qualifies, else the closest
        root determining them (an unproven hop by association); saved metrics and aggregation-suffixed items are
        attachments, needing only (cardinality-blind) reachability, and never steer the choice. No common
        determiner, or several closest, ⇒ ``reachable=False`` with a Pareto ``coverage`` over the
        determination items. A feasible ``root_hint`` overrides the auto-pick; an
        infeasible one falls back with a warning, a malformed one raises.
        """
        scope = await model_scope(self.storage, [], data_source=data_source)
        scoped = {raw: m for raw in dict.fromkeys(i.strip() for i in items)
                  if raw and (m := scope.bare(raw, aliases=())) is not None}
        if scoped and all(not i.strip() or i.strip() in scoped for i in items):
            rec = _bare_metrics_recommendation(scoped)
            if root_hint is None:
                return rec
            names = sorted(d.name for d in await _all_datasets_in_datasource(self.storage, rec.data_source))
            hint = _resolve_root_hint(root_hint, data_source=rec.data_source, all_names=names)
            return rec if hint is None else rec.model_copy(update={
                "population": hint[0], "message": f"Every item is a model-scoped metric; '{hint[0]}' as requested."})
        resolved, base_warnings = await self._recommend_resolve_items(
            items=[i for i in items if i.strip() not in scoped], data_source=data_source
        )
        ds = resolved[0].data_source
        if any(m.data_source != ds for m in scoped.values()):
            raise ValueError(
                f"items span multiple datasources {sorted({ds, *(m.data_source for m in scoped.values())})}; "
                f"pass items from a single datasource (optionally set data_source=...)."
            )
        scoped_paths = [ItemPath(input_item=raw, path=m.name, attachment=True) for raw, m in scoped.items()]
        datasets = as_routed_tables(await _all_datasets_in_datasource(self.storage, ds))
        datasets_by_name = {m.name: m for m in datasets}
        all_names = sorted(n for n, d in datasets_by_name.items() if not is_copy(d))
        warnings = list(base_warnings)

        det = [r for r in resolved if not r.attachment]
        attach = [r for r in resolved if r.attachment]
        mentioned = {r.dataset for r in resolved}
        # Fields: the population probe; attachments: the shortest route. ``lenient`` adds the
        # fan-out-free path of an item blocked only by ambiguity (used when nothing is viable, or by a hint).
        strict: dict[str, dict[str, KeyPath]] = {}
        lenient: dict[str, dict[str, KeyPath]] = {}
        # With determination items, an attachment no relationship path reaches meets the root as a product.
        unrelated: dict[str, set[str]] = {}
        for name in all_names:
            routed = shortest_routes(root=datasets_by_name[name], datasets_by_name=datasets_by_name)
            paths = {r.input_item: _attachment_route(root=datasets_by_name[name], item=r, routed=routed,
                                                     datasets_by_name=datasets_by_name)
                     for r in attach if r.dataset in routed}
            unrelated[name] = {
                r.input_item for r in attach
                if det and r.dataset not in routed and unreachable_target(
                    root=datasets_by_name[name], token=r.dataset, datasets_by_name=datasets_by_name,
                ) is not None
            }
            paths.update({item: (datasets_by_name[r.dataset].spelling,) for r in attach
                          if (item := r.input_item) in unrelated[name]})
            fallback: dict[str, KeyPath] = {}
            for r in det:
                item = qualified_reference(r.dataset, *r.segments())
                path = determined_path(root=name, item=item, datasets_by_name=datasets_by_name)
                if path is not None:
                    paths[r.input_item] = path
                elif (alt := ambiguity_resolved_path(root=name, item=item, datasets_by_name=datasets_by_name)) is not None:
                    fallback[r.input_item] = alt
            strict[name] = paths
            lenient[name] = {**paths, **fallback}

        def valid_under(reach: dict[str, dict[str, KeyPath]], root: str) -> bool:
            return all(r.input_item in reach[root] for r in resolved)

        reach = strict if any(valid_under(strict, n) for n in all_names) else lenient

        def is_valid(root: str) -> bool:
            return valid_under(reach, root)

        def unmet(root: str) -> list[str]:
            return sorted({r.dataset for r in resolved if r.input_item not in lenient[root]})

        hint = _resolve_root_hint(root_hint, data_source=ds, all_names=all_names)
        hint_dataset = hint[0] if hint is not None else None
        hint_display = hint[1] if hint is not None else None

        valid = [n for n in all_names if is_valid(n)]
        # A feasible hint is always among the valid roots (``reach`` is lenient whenever no root is strictly valid).
        hinted = hint_dataset if hint_dataset is not None and valid_under(lenient, hint_dataset) else None
        auto, tied = _auto_root(valid, det=det, mentioned=mentioned, datasets_by_name=datasets_by_name)
        if (root := hinted or auto) is not None:
            if hinted is not None:
                reach = lenient
                message = f"All items are reachable from '{root}' (requested via root_hint)."
            else:
                if hint_dataset is not None:
                    missing = ", ".join(unmet(hint_dataset))
                    warnings.append(
                        f"root_hint '{hint_display}' cannot reach {{{missing}}}; "
                        f"fell back to '{auto}'."
                    )
                message = f"All items are reachable from '{root}'."
            item_paths = [
                ItemPath(
                    input_item=r.input_item,
                    path=_emit_recommend_path(list(reach[root][r.input_item]), r, root=datasets_by_name[root],
                                              datasets_by_name=datasets_by_name),
                    attachment=r.attachment,
                    unrelated=r.input_item in unrelated[root],
                )
                for r in resolved
            ]
            return PopulationRecommendation(
                data_source=ds, population=root, reachable=True,
                item_paths=[*item_paths, *scoped_paths], warnings=warnings, message=message,
            )

        force_include = {hint_dataset} if hint_dataset is not None else None
        # An attachment-only request ranks partial roots by attachment reachability.
        coverage = _build_recommend_coverage(all_names, det or attach, reach, force_include=force_include)
        for entry in coverage:
            root_dataset = datasets_by_name[entry.dataset_name]
            for r in resolved:
                if r.input_item in entry.unreachable_items or r.attachment and r.input_item not in reach[root_dataset.name]:
                    pairs = (blocking_pairs(root=root_dataset, target=r.dataset, datasets_by_name=datasets_by_name)
                             if r.attachment else
                             item_blockers(root=root_dataset.name, item=qualified_reference(r.dataset, *r.segments()),
                                           datasets_by_name=datasets_by_name))
                    warnings.extend(p.describe() for p in pairs if p.describe() not in warnings)
        linked = items_anchor([qualified_reference(r.dataset, *r.segments()) for r in det], datasets_by_name=datasets_by_name)
        if linked.linkages and linked.error is None:
            warnings.append(f"No single dataset determines the items; a query omitting `population` reads their "
                            f"linkage {linked.display}.")
        none_closest = f"several datasets determine every item and none is closest: {', '.join(tied)}"
        if tied:
            warnings.append(f"{none_closest[0].upper()}{none_closest[1:]}; name one as root_hint.")
        if hint_dataset is not None:
            missing = ", ".join(unmet(hint_dataset))
            warnings.append(
                f"root_hint '{hint_display}' cannot reach {{{missing}}}; "
                f"{none_closest if tied else 'no single dataset reaches every item'} — see coverage."
            )
        return PopulationRecommendation(
            data_source=ds, population=None, reachable=False, item_paths=[],
            coverage=coverage, warnings=warnings,
            message=(
                f"{none_closest[0].upper()}{none_closest[1:]}. Name one as root_hint, or as the query's `population`."
                if tied else
                "No single dataset determines every requested item. See 'coverage' "
                "for the best partial roots — split the request into a "
                "multi-stage query rooted at those datasets."
            ),
        )

    def recommend_population_sync(
        self,
        items: list[str],
        *,
        data_source: str | None = None,
        root_hint: str | None = None,
    ) -> PopulationRecommendation:
        """Synchronous wrapper for :meth:`recommend_population`."""
        return self.run_sync(self.recommend_population(items, data_source=data_source, root_hint=root_hint))


    async def edit_dataset_remove(
        self,
        *,
        dataset_name: str,
        data_source: Optional[str],
        remove_fields: Optional[List[str]] = None,
        remove_metrics: Optional[List[str]] = None,
        remove_aggregations: Optional[List[str]] = None,
        remove_relationships: Optional[List[str]] = None,
        remove_filters: Optional[List[str]] = None,
        remove_relationship_edges: Optional[List[RelationshipEdgeRef]] = None,
        remove_enforced_keys: Optional[List[List[str]]] = None,
        remove_enforced_not_null: Optional[List[str]] = None,
    ) -> SlayerDataset:
        """Apply surgical removals (by name; relationships by edge reference or exact ref; filters verbatim; enforced
        key sets and non-null entries) to a persisted dataset."""
        existing = await self.storage.get_dataset(dataset_name, data_source=data_source)
        if existing is None:
            raise ValueError(
                f"Dataset {dataset_name!r} not found in datasource {data_source!r}."
            )
        if existing.source_queries:
            # Query-backed datasets manage fields as cache; bypassing save_dataset
            # would persist a stale, mismatched cache.
            raise ValueError(
                f"edit_dataset_remove() does not support query-backed datasets "
                f"({dataset_name!r}); edit source_queries via engine.save_dataset() "
                f"instead."
            )
        cols_to_remove = set(remove_fields or [])
        metrics_to_remove = set(remove_metrics or [])
        aggs_to_remove = set(remove_aggregations or [])
        relationships_to_remove = resolve_relationship_refs(
            dataset=existing, refs=[*(remove_relationships or []), *(remove_relationship_edges or [])],
        )
        filters_to_remove = list(remove_filters or [])

        new_fields = [c for c in existing.fields if c.name not in cols_to_remove]
        new_metrics = [
            m for m in existing.metrics if m.name not in metrics_to_remove
        ]
        new_aggs = [a for a in existing.aggregations if a.name not in aggs_to_remove]
        new_relationships = without_relationships(dataset=existing, relationships=relationships_to_remove)
        new_filters = [f for f in existing.filters if f not in filters_to_remove]
        keys_to_remove = [sorted(k) for k in remove_enforced_keys or []]
        kept_names = {c.name for c in new_fields}
        new_enforced = [k for k in existing.enforced_keys if sorted(k) not in keys_to_remove and set(k) <= kept_names]
        new_keys = keys_without(existing, removed=cols_to_remove)
        held = {n for k in new_keys["unique_keys"] for n in k}
        new_not_null = [n for n in existing.enforced_not_null
                        if n not in (remove_enforced_not_null or []) and n in held]

        updated = existing.model_copy(
            update={
                "fields": new_fields,
                "metrics": new_metrics,
                "aggregations": new_aggs,
                "relationships": new_relationships,
                "filters": new_filters,
                "enforced_keys": new_enforced,
                "enforced_not_null": new_not_null,
                **new_keys,
            }
        )
        SlayerDataset.model_validate(updated.model_dump())
        await self.storage.save_dataset(updated)
        # Cascade-strip dropped leaves from memory entity tags. Relationships/filters
        # don't cascade (a joined-leaf ref canonicalizes to the target's own id).
        existing_ds = existing.data_source
        for removed in (
            list(cols_to_remove)
            + list(metrics_to_remove)
            + list(aggs_to_remove)
        ):
            await self.storage.strip_dangling_entities_from_memories(
                canonical_id=f"{existing_ds}.{dataset_name}.{removed}",
            )
        return updated

    async def delete_dataset_by_name(
        self, *, dataset_name: str, data_source: Optional[str]
    ) -> bool:
        """Delete a persisted dataset by name. Returns True if the dataset existed."""
        return await self.storage.delete_dataset(dataset_name, data_source=data_source)

    async def apply_untyped_findings(self, findings: "Sequence[schema_drift.UntypedFinding]") -> List[str]:
        """Write each untyped finding's live type into its document field (a database-driven change); returns one
        message per failed write."""
        with database_driven():
            return await self._apply_untyped_findings(findings)

    async def _apply_untyped_findings(self, findings: "Sequence[schema_drift.UntypedFinding]") -> List[str]:
        errors: List[str] = []
        for finding in findings:
            try:
                dataset = await self.storage.get_dataset(finding.dataset_name, data_source=finding.data_source)
                if dataset is None:
                    raise LookupError(f"dataset {finding.dataset_name!r} is gone")
                await self.storage.save_dataset(dataset.model_copy(update={"fields": [
                    f.model_copy(update={"datatype": finding.live_type, "element_type": finding.live_element_type})
                    if f.name == finding.field else f for f in dataset.fields]}))
            except Exception as exc:  # noqa: BLE001 — one failed write never stops the others
                errors.append(f"{finding.dataset_name}.{finding.field}: {exc}")
        return errors

    async def apply_drift_deletes(
        self,
        deletes: "Sequence[schema_drift.DriftReportEntry]",
    ) -> "schema_drift.ApplyDriftResult":
        """Apply each ``ToDeleteEntry`` (a database-driven change) → ``ApplyDriftResult``; per-entry failures land in
        ``errors``, ``residual`` from a re-validate."""
        with database_driven():
            return await self._apply_drift_deletes(deletes)

    async def _apply_drift_deletes(
        self, deletes: "Sequence[schema_drift.DriftReportEntry]",
    ) -> "schema_drift.ApplyDriftResult":
        applied: List[schema_drift.AppliedEntry] = []
        errors: List[schema_drift.ApplyError] = []
        touched_ds: set[str] = set()

        for entry in deletes:
            if isinstance(entry, schema_drift.REPORT_ONLY_FINDINGS):
                continue  # report-only
            # Track the datasource up front so re-validation runs even if every
            # mutation on it fails.
            touched_ds.add(entry.data_source)
            try:
                if entry.tool == "delete_dataset":
                    await self.delete_dataset_by_name(
                        dataset_name=entry.dataset_name,
                        data_source=entry.data_source,
                    )
                elif entry.tool == "edit_dataset":
                    await self.edit_dataset_remove(
                        dataset_name=entry.dataset_name,
                        data_source=entry.data_source,
                        remove_fields=list(entry.remove.fields),
                        remove_metrics=list(entry.remove.metrics),
                        remove_aggregations=list(entry.remove.aggregations),
                        remove_relationships=list(entry.remove.relationships),
                        remove_filters=list(entry.remove_filters),
                        remove_relationship_edges=list(entry.remove.relationship_edges),
                        remove_enforced_keys=list(entry.remove.enforced_keys),
                        remove_enforced_not_null=list(entry.remove.enforced_not_null),
                    )
                else:
                    raise ValueError(f"Unknown delete tool: {entry.tool!r}")
                applied.append(
                    schema_drift.AppliedEntry(
                        tool=entry.tool,
                        dataset_name=entry.dataset_name,
                        data_source=entry.data_source,
                    )
                )
            except Exception as exc:  # noqa: BLE001 — best-effort per-entry isolation
                errors.append(
                    schema_drift.ApplyError(
                        tool=entry.tool,
                        dataset_name=entry.dataset_name,
                        data_source=entry.data_source,
                        error=str(exc),
                    )
                )

        # Re-validate the touched datasources to compute residual drift.
        residual: List[Any] = []
        for ds_name in touched_ds:
            try:
                residual.extend(
                    e for e in await self.validate_datasets(data_source=ds_name)
                    if not isinstance(e, schema_drift.REPORT_ONLY_FINDINGS)
                )
            except Exception as inner:
                logger.debug(
                    "post-apply validate_datasets failed for ds=%r: %s",
                    ds_name,
                    inner,
                )
        return schema_drift.ApplyDriftResult(
            applied=applied,
            errors=errors,
            residual=list(residual),
        )

    async def detect_relationship_cardinality(
        self,
        *,
        data_source: str | None = None,
        dataset: str | None = None,
        persist: bool = False,
    ) -> RelationshipCardinalityReport:
        """Profile each relationship's two sides and classify its cardinality (report-only unless ``persist``).

        Only ``sql_table`` datasets with bare-field relationship keys are profiled; the rest
        report ``SKIPPED_UNSUPPORTED``.
        """
        ds_names = (
            [data_source] if data_source
            else await self.storage.list_datasources()
        )
        findings: list[RelationshipCardinalityFinding] = []
        persist_map: dict[tuple[str, str], list[tuple]] = {}

        for ds_name in ds_names:
            ds_findings, ds_persist = await self._detect_datasource_relationships(
                ds_name=ds_name, dataset=dataset,
            )
            findings.extend(ds_findings)
            for dataset_name, signature, detected in ds_persist:
                persist_map.setdefault((ds_name, dataset_name), []).append(
                    (signature, detected)
                )

        if persist:
            for (ds_name, dataset_name), items in persist_map.items():
                await self._persist_relationship_cardinality(
                    data_source=ds_name, dataset_name=dataset_name, items=items,
                )
        return RelationshipCardinalityReport(findings=findings)

    async def _resolve_detection_scope(self, *, ds_name, dataset):
        """In-scope datasets + a whole-datasource name lookup (relationship targets must still resolve)."""
        all_datasets = await _all_datasets_in_datasource(self.storage, ds_name)
        by_name = {m.name: m for m in all_datasets}
        if dataset is None:
            return all_datasets, by_name
        return ([by_name[dataset]] if dataset in by_name else []), by_name

    async def _detect_datasource_relationships(
        self, *, ds_name, dataset,
    ) -> "tuple[list[RelationshipCardinalityFinding], list[tuple]]":
        """Profile every relationship of every in-scope dataset → ``(findings, persist_entries)``."""
        scope, by_name = await self._resolve_detection_scope(
            ds_name=ds_name, dataset=dataset,
        )
        if not scope:
            return [], []
        ds_cfg = await self.storage.get_datasource(ds_name)
        if ds_cfg is None:
            return [], []

        sqlglot_name = dialect_for_ds_type(ds_cfg.type).sqlglot_name
        findings: list[RelationshipCardinalityFinding] = []
        persist_entries: list[tuple] = []
        client = self.client_for(ds_cfg)
        for m in scope:
            for relationship in m.relationships:
                try:
                    finding, detected = await self._detect_one_relationship(
                        dataset=m, relationship=relationship, by_name=by_name,
                        client=client, sqlglot_name=sqlglot_name,
                        data_source=ds_name, datasource_cfg=ds_cfg,
                    )
                except ForcedFilterError:
                    # Fail-closed: a report line would leak unscoped stats.
                    raise
                except Exception as exc:  # noqa: BLE001
                    # Contain per relationship: one unreadable table mustn't fail all.
                    findings.append(
                        _scan_failed_finding(
                            data_source=ds_name, dataset=m, relationship=relationship, exc=exc,
                        )
                    )
                    continue
                findings.append(finding)
                if detected is not None:
                    persist_entries.append(
                        (m.name, _relationship_signature(relationship), detected)
                    )
        return findings, persist_entries

    async def _detect_one_relationship(
        self, *, dataset: SlayerDataset, relationship: DatasetRelationship, by_name, client, sqlglot_name,
        data_source, datasource_cfg: DatasourceConfig,
    ) -> "tuple[RelationshipCardinalityFinding, RelationshipCardinality | None]":
        pairs = list(relationship.column_pairs)
        src_cols = [p[0] for p in relationship.column_pairs]
        tgt_cols = [p[1] for p in relationship.column_pairs]
        target = by_name.get(relationship.to)

        def skipped(note: str) -> "tuple[RelationshipCardinalityFinding, None]":
            return RelationshipCardinalityFinding(
                data_source=data_source, dataset=dataset.name,
                to=relationship.to, column_pairs=pairs,
                stored=relationship.cardinality, detected=None,
                verdict=CardinalityVerdict.SKIPPED_UNSUPPORTED, note=note,
            ), None

        if relationship.condition is not None:
            return skipped("a conditioned relationship's cardinality depends on its condition; cardinality profiling "
                           "reads key fields only")
        note = _detection_skip_reason(dataset=dataset, target=target, src_cols=src_cols, tgt_cols=tgt_cols)
        if note is not None:
            return skipped(note)
        # Keys are read in the form each side runs on this datasource; no other field, relationship or range key is
        # resolved.
        peers = list(by_name.values())
        src_keyed, tgt_keyed = [
            await self._resolved(side.model_copy(update={
                "fields": [f for f in side.fields if f.name in keys], "metrics": [], "relationships": [],
                "range_keys": [],
                **keys_without(side, removed={f.name for f in side.fields if f.name not in keys})}),
                datasource=datasource_cfg, datasets=peers)
            for side, keys in ((dataset, src_cols), (target, tgt_cols))
        ]
        note = _filtered_window_key_reason(sides=((src_keyed, src_cols), (tgt_keyed, tgt_cols)), dialect=sqlglot_name)
        if note is not None:
            return skipped(note)

        src_side = await self._side_stats(
            client=client, table=dataset.source_table(dialect_for_ds_type(datasource_cfg.type)),
            key_cols=_key_reads(dataset=src_keyed, keys=src_cols, dialect=sqlglot_name), sqlglot_name=sqlglot_name,
            datasource=datasource_cfg,
        )
        tgt_side = await self._side_stats(
            client=client, table=target.source_table(dialect_for_ds_type(datasource_cfg.type)),
            key_cols=_key_reads(dataset=tgt_keyed, keys=tgt_cols, dialect=sqlglot_name), sqlglot_name=sqlglot_name,
            datasource=datasource_cfg,
        )
        # 0 == 0 reads as observed_unique, so an empty side would falsely detect
        # one_to_one; no rows is no evidence.
        empty_sides = [
            name
            for name, side in (("source", src_side), ("target", tgt_side))
            if side.row_count == 0
        ]
        if empty_sides:
            return RelationshipCardinalityFinding(
                data_source=data_source, dataset=dataset.name,
                to=relationship.to, column_pairs=pairs,
                stored=relationship.cardinality, detected=None,
                source_side=src_side, target_side=tgt_side,
                verdict=CardinalityVerdict.NO_EVIDENCE,
                note=(
                    f"no non-null key rows on the {' and '.join(empty_sides)} "
                    f"side; an empty scan is no evidence of arity"
                ),
            ), None

        detected = classify_cardinality(
            source_unique=src_side.observed_unique,
            target_unique=tgt_side.observed_unique,
        )
        verdict = compute_verdict(
            stored=relationship.cardinality, detected=detected,
            source_observed_unique=src_side.observed_unique,
            target_observed_unique=tgt_side.observed_unique,
        )
        contradictions = _unique_contradictions(
            dataset=dataset, target=target, src_cols=src_cols, tgt_cols=tgt_cols,
            src_side=src_side, tgt_side=tgt_side,
        )
        return RelationshipCardinalityFinding(
            data_source=data_source, dataset=dataset.name,
            to=relationship.to, column_pairs=pairs,
            stored=relationship.cardinality, detected=detected,
            source_side=src_side, target_side=tgt_side,
            verdict=verdict, unique_contradictions=contradictions,
        ), detected

    @staticmethod
    def _side_stats_sql(*, table, key_cols, sqlglot_name) -> tuple[exp.Select, exp.Select]:
        """(row-count, distinct-count) profiling statements reading the table and keys as SLayer reads them; NULL key
        rows excluded from both."""
        tbl: Expr = parse_table(name=table, dialect=get_dialect(sqlglot_name))
        cols = [exp.column(c) if isinstance(c, exp.Identifier) else c for c in key_cols]
        if any(c.find(exp.Window) is not None for c in cols):
            # A windowed key is computed over the table's rows first; every key is then read as a column.
            names: list[str] = []
            for i in range(len(cols)):
                names.append(minted_in(f"key_{i}", tbl, *cols, taken=names))
            inner = exp.select(*(exp.alias_(c.copy(), n) for c, n in zip(cols, names))).from_(tbl)
            tbl = inner.subquery(minted_in("t", inner))
            cols = [exp.column(n) for n in names]
        predicate = None
        for col in cols:
            term = exp.Not(this=exp.Is(this=col.copy(), expression=exp.null()))
            predicate = term if predicate is None else exp.and_(predicate, term)
        # A relationship's key lists are validated non-empty.
        assert predicate is not None

        count_star = exp.func("COUNT", exp.Star()).as_("c")
        rows_q = exp.select(count_star).from_(tbl.copy()).where(predicate)
        inner = (
            exp.select(*[c.copy() if isinstance(c, exp.Column) else exp.alias_(c.copy(), f"k{i}")
                         for i, c in enumerate(cols)])
            .from_(tbl.copy())
            .where(predicate.copy())
            .distinct()
        )
        dist_q = exp.select(count_star.copy()).from_(inner.subquery("d"))
        return (
            rows_q,
            dist_q,
        )

    async def _side_stats(
        self, *, client, table, key_cols, sqlglot_name, datasource,
    ) -> SideStats:
        """Full-scan one side of a relationship: non-null key rows vs distinct key-tuples."""
        rows_q, dist_q = self._side_stats_sql(
            table=table, key_cols=key_cols, sqlglot_name=sqlglot_name,
        )
        # Profile the tenant-scoped rows, like every execution path (no-op without a policy).
        rows_q = await self._apply_policy(statement=rows_q, dialect=sqlglot_name, datasource=datasource)
        dist_q = await self._apply_policy(statement=dist_q, dialect=sqlglot_name, datasource=datasource)
        rows_sql, dist_sql = rows_q.sql(dialect=sqlglot_name), dist_q.sql(dialect=sqlglot_name)
        row_rows = (await client.execute(sql=rows_sql)).rows
        dist_rows = (await client.execute(sql=dist_sql)).rows
        row_count = int(next(iter(row_rows[0].values())))
        distinct_count = int(next(iter(dist_rows[0].values())))
        return SideStats(
            row_count=row_count,
            distinct_count=distinct_count,
            observed_unique=(row_count == distinct_count),
        )

    async def _persist_relationship_cardinality(
        self, *, data_source, dataset_name, items,
    ) -> None:
        m = await self.storage.get_dataset(dataset_name, data_source=data_source)
        if m is None:
            return
        sig_to_detected = dict(items)
        changed = False
        new_relationships = []
        for j in m.relationships:
            d = sig_to_detected.get(_relationship_signature(j))
            if d is not None and j.cardinality != d and j.condition is None:
                new_relationships.append(j.model_copy(update={"cardinality": d}))
                changed = True
            else:
                new_relationships.append(j)
        if changed:
            await self.storage.save_dataset(m.model_copy(update={"relationships": new_relationships}))

    async def validate_datasets(
        self, data_source: Optional[str] = None
    ) -> "List[schema_drift.DriftReportEntry]":
        """Diff persisted datasets against live schemas → minimal deletes (read-only; ``None`` = all datasources)."""
        ds_names = [data_source] if data_source is not None else await self.storage.list_datasources()
        if not ds_names:
            return []
        everything, _ = await self.storage.load_datasets()  # a reader's narrowing datasets may live elsewhere
        narrowed = narrowing_datasets(everything)
        if data_source is not None:
            return await self._validate_datasource(data_source, narrowed=narrowed)

        results = await asyncio.gather(
            *(self._validate_datasource(n, narrowed=narrowed) for n in ds_names), return_exceptions=True
        )
        out: List[schema_drift.DriftReportEntry] = []
        for r in results:
            if isinstance(r, BaseException):
                logger.warning("validate_datasets: per-DS validation failed: %s", r)
                continue
            out.extend(r)
        return out

    async def _validate_datasource(
        self, data_source: str, *, narrowed: Dict[Tuple[str, str], List[Tuple[str, str]]],
    ) -> "List[schema_drift.DriftReportEntry]":
        """One datasource's drift deletes, unloadable datasets and narrowed-access findings."""
        ds = await self.storage.get_datasource(data_source)
        if ds is None:
            return []
        datasets, unloadable = await self.storage.load_datasets(data_source=data_source)
        retypes: List[schema_drift.RetypeFinding | schema_drift.UntypedFinding] = []
        not_checked: List[schema_drift.SourceNotCheckedFinding] = []
        entries = await schema_drift.validate_datasource(
            datasource=ds, datasets=datasets, client=self.client_for(ds), findings_out=retypes,
            not_checked_out=not_checked,
        )
        findings = [
            schema_drift.NarrowedAccessFinding(dataset_name=name, data_source=ds_name, narrowed_by=[f"{d}.{n}" for d, n in by])
            for (ds_name, name), by in sorted(narrowed.items())
            if ds_name == data_source
        ]
        entries = with_composite_dependents(entries, datasets=datasets)
        complete = await complete_member_findings(datasets, data_source=data_source,
                                                  execute=lambda q: self._rows_of(q, data_source=data_source))
        return [*entries, *(schema_drift.unloadable_dataset_delete(error=e) for e in unloadable), *retypes,
                *not_checked, *findings, *complete, *await self._ontology_findings(data_source),
                *await self._range_key_findings(ds, datasets=datasets)]

    async def _rows_of(self, queries: List[Dict[str, Any]], *, data_source: str) -> List[Dict[str, Any]]:
        return (await self.execute(query=[*queries], data_source=data_source)).data

    async def _range_key_findings(
        self, ds: DatasourceConfig, *, datasets: Sequence[SlayerDataset],
    ) -> List[RangeKeyFinding]:
        """Each range key's violating rows in ``ds``, one finding per range key and kind; its rows are read as a query
        under this engine's policies, a check that cannot run is listed as not checked."""
        return [f for dataset in datasets for entry in dataset.range_keys
                for f in await self._range_key_finding(ds, dataset=dataset, entry=entry)]

    async def _range_key_finding(
        self, ds: DatasourceConfig, *, dataset: SlayerDataset, entry: RangeKey,
    ) -> List[RangeKeyFinding]:
        """``entry``'s findings over ``dataset``'s rows, or one not-checked finding."""
        as_of_key = dataset.as_of_key(entry)
        head = {"data_source": ds.name, "dataset_name": dataset.name, "range_key": entry}
        try:
            rendered = await self._rendered_unrun(
                rows_query(dataset=dataset.name, entry=entry, as_of_key=as_of_key), data_source=ds.name)
            rows = await self._apply_policy(statement=rendered.statement.copy(), dialect=rendered.dialect,
                                            datasource=rendered.datasource)
            check = range_key_check(rows=rows, entry=entry, as_of_key=as_of_key)

            def text(tree: exp.Select, built: PlannedStatement = rendered.built) -> str:
                return built.model_copy(update={"statement": tree, "aliases": []}).render(
                    policy_scoped=bool(self.policy))

            client = self.client_for(rendered.datasource)
            counts = (await client.execute(text(check.counts))).rows
            totals = counts[0] if counts else {}
            out: List[RangeKeyFinding] = []
            for kind, sample in check.samples.items():
                count = totals.get(kind)
                if count:
                    sampled = (await client.execute(text(sample))).rows
                    out.append(RangeKeyFinding(**head, kind=kind, violations=int(count), samples=[
                        next(iter(r.values())) if len(r) == 1 else list(r.values()) for r in sampled]))
            return out
        except Exception as exc:  # noqa: BLE001 — report-only: a check the engine or database refuses is listed
            return [RangeKeyFinding(**head, kind="not_checked", detail=_first_line(exc))]

    async def _ontology_findings(self, data_source: str) -> List[OntologyFinding]:
        """``data_source``'s ontology findings: the model checks, what is not checked, and the data checks run as
        queries under this engine's policies."""
        if not await self.storage.list_ontology_mappings(data_source):
            return []
        use = await self.storage.ontology_use(data_source)
        findings, plans = ontology_checks(use)
        findings += rule_findings(use)
        for plan in plans:
            try:
                count = await self.execute(query=plan.count, data_source=data_source)
                sample = await self.execute(query=plan.sample, data_source=data_source) if plan.sample else None
            except Exception as exc:  # noqa: BLE001  # a check the engine or the database refuses is listed, not fatal
                findings.append(plan.finding.model_copy(update={
                    "check": "not_checked", "reason": ConceptQueryReason.QUERY_FAILED.value, "detail": str(exc)}))
                continue
            rows = [[row.get(f"s{i}") for i in range(plan.width)] for row in (sample.data if sample else [])]
            findings.append(plan.finding.model_copy(update={
                "violations": int(count.data[0]["n"]) if count.data else 0,
                "samples": [r[0] if plan.width == 1 else r for r in rows]}))
        return findings

    def create_dataset_from_query_sync(
        self,
        query: "SlayerQuery | Sequence[SlayerQuery | SetQuery] | dict | Sequence[dict]",
        name: str,
        description: Optional[str] = None,
        variables: Optional[Dict[str, Any]] = None,
        save: bool = True,
        access_tags: Optional[List[str]] = None,
        warnings_out: Optional[List[SlayerWarning]] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> SlayerDataset:
        """Synchronous wrapper for create_dataset_from_query()."""

        return self.run_sync(
            self.create_dataset_from_query(
                query=query,
                name=name,
                description=description,
                variables=variables,
                save=save,
                access_tags=access_tags,
                warnings_out=warnings_out,
                attributes=attributes,
            )
        )

    async def _query_backed_expansion(
        self,
        *,
        dataset: SlayerDataset,
        runtime_kwarg: Optional[Dict[str, Any]] = None,
        prefer_data_source: Optional[str] = None,
        datasources: Optional[_StatementDatasources] = None,
    ) -> "_QueryBackedExpansion":
        """Plan a query-backed ``dataset``'s stages as a run-by-name statement tree, read as a
        virtual dataset over its root stage; ``datasources``, the caller's lookups to share. An undefaulted variable
        raises, exactly as execution does."""
        main_query, named_queries = await self._read_stages(dataset, runtime_kwarg=runtime_kwarg or {})
        # No hint by default, so inner resolution uses the priority list — letting
        # ``get_result_column_types`` recover from a stale persisted ``data_source``.
        rendered = await self._plan_and_render(
            query=main_query, named_queries=named_queries, runtime_kwarg=runtime_kwarg or {},
            prefer_data_source=prefer_data_source, splice_chain=(dataset.name,), definition=True,
            datasources=datasources,
        )
        schema = rendered.planned_list[-1].stage_schema
        assert schema is not None
        if schema.flatten_collision is not None:
            flat, first, second = schema.flatten_collision
            check_stage_flatten_collision(flat_name=flat, collides=True, entries=(first, second))
        # ``DatasetField.sql`` carries the length-fitted alias; ``DatasetField.name`` stays canonical.
        fit_map = get_dialect(rendered.dialect).alias_rewrite_map([c.name for c in schema.fields])
        return _QueryBackedExpansion(name=dataset.name, rendered=rendered, stage_schema=schema, fit_map=fit_map,
                                     declared=frozenset(f.name for f in dataset.declared_fields))

    async def _expand_query_backed_dataset(
        self,
        *,
        dataset: SlayerDataset,
        runtime_kwarg: Optional[Dict[str, Any]] = None,
        prefer_data_source: Optional[str] = None,
        notices_out: Optional[List[DateOnlyMidnightWarning]] = None,
        schema_out: Optional[List[StageSchema]] = None,
    ) -> SlayerDataset:
        """Render a query-backed ``dataset`` as a virtual ``sql``-mode dataset (save-time cache): its
        stages, wrapped in a flat-rename SELECT, rendered once through the statement validators; its final stage's
        schema to ``schema_out``."""
        expansion = await self._query_backed_expansion(
            dataset=dataset, runtime_kwarg=runtime_kwarg, prefer_data_source=prefer_data_source,
        )
        if schema_out is not None:
            schema_out.append(expansion.stage_schema)
        rendered = expansion.rendered
        if notices_out is not None:
            notices_out.extend(w for w in rendered.warnings if isinstance(w, DateOnlyMidnightWarning))
        root_planned = rendered.planned_list[-1]
        dialect, bundle = rendered.dialect, rendered.bundle
        # Wrap the stage AST with a flat-renamed SELECT over the root stage's output columns, then render once.
        wrapped_ast = build_flat_rename_wrapper(
            stage=dataset.name,
            source_relation=root_planned.stage_field_relation,
            inner=rendered.statement,
            expected_columns=[c.name for c in expansion.stage_schema.fields],
            dialect=dialect,
            population=(root_planned.stage_bundle or bundle).population,
        )
        # A flat name equals the user-authored field name, which the finishing pass exempts, so the output
        # aliases are fitted here.
        for alias in wrapped_ast.expressions:
            fitted = expansion.fit_map.get(alias.alias)
            if fitted is not None:
                alias.set("alias", exp.to_identifier(fitted, quoted=True))
        wrapped_sql = _finish_statement(
            wrapped_ast,
            dialect=dialect,
            aliases=projection_result_keys(root_planned=root_planned),
            exempt=_user_authored_exemptions(bundle=bundle, dialect=dialect),
            minted=rendered.built.minted,
        )
        return expansion.virtual_dataset(sql=wrapped_sql)

    async def expand_query_backed_dataset(self, dataset: SlayerDataset) -> SlayerDataset:
        """The sql-mode dataset a query-backed ``dataset`` renders as, under its default variables, in its datasource."""
        return await self._expand_query_backed_dataset(dataset=dataset, prefer_data_source=dataset.data_source or None)

    async def relationships_as_read(self, dataset: SlayerDataset) -> Tuple[List[DatasetRelationship], Optional[str]]:
        """``dataset``'s relationships as a query reads them — a query-backed one's inherited edges merged in under its
        default variables — and why inherited edges could not be derived (``None`` when they were)."""
        if not dataset.source_queries:
            return list(dataset.relationships), None
        try:
            expansion = await self._query_backed_expansion(dataset=dataset, prefer_data_source=dataset.data_source or None)
            view = dataset_from_stage_schema(
                name=dataset.name, schema=expansion.stage_schema, data_source=dataset.data_source or "_stage",
                saved=dataset,
            )
        except ValueError as exc:  # SlayerError included
            return list(dataset.relationships), str(exc)
        # An identical edge a peer declares back absorbs the inherited one, as in execution.
        if not dataset.data_source:
            return list(view.relationships), None
        peers = await self._preload_relationship_targets(view, failures=DocumentLoadFailures())
        loaded = {n: d for n, d in peers.items() if d is not None}
        return list(absorb_inherited(loaded)[view.name].relationships), None

    async def create_dataset_from_query(
        self,
        query: "SlayerQuery | Sequence[SlayerQuery | SetQuery] | dict | Sequence[dict]",
        name: str,
        description: Optional[str] = None,
        variables: Optional[Dict[str, Any]] = None,
        save: bool = True,
        access_tags: Optional[List[str]] = None,
        warnings_out: Optional[List[SlayerWarning]] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> SlayerDataset:
        """Create a query-backed dataset; cache fields come from a save-time dry-run, ``save=False`` skips persisting;
        ``attributes``: further dataset attributes (keys, ``ai_context``, ``meta``, ...)."""
        raw = query if isinstance(query, list) else [query]
        with one_document():
            stages: List[SlayerQuery | SetQuery] = [query_list_entry(q) for q in raw]
        if not save:
            stages = await self.stored_stages(stages, name=name, data_source=None)
        dataset = SlayerDataset.model_validate({
            **(attributes or {}),
            "name": name,
            "description": description,
            "source_queries": stages,
            "query_variables": variables or {},
            "access_tags": access_tags or [],
        })
        if save:
            return await self.save_dataset(dataset, warnings_out=warnings_out)
        return await self._validate_and_populate_cache(await self._own_fields_checked(dataset))

    @method_twin("save_dataset", arguments={"model": "dataset"})
    @deprecated("save_model is deprecated; use save_dataset", category=None)
    async def save_model(
        self, dataset: SlayerDataset, *, warnings_out: Optional[List[SlayerWarning]] = None,
    ) -> SlayerDataset: ...

    @method_twin("create_dataset_from_query")
    @deprecated("create_model_from_query is deprecated; use create_dataset_from_query", category=None)
    async def create_model_from_query(
        self, query: "SlayerQuery | list[SlayerQuery] | dict | list[dict]", name: str,
        description: Optional[str] = None, variables: Optional[Dict[str, Any]] = None, save: bool = True,
        access_tags: Optional[List[str]] = None, warnings_out: Optional[List[SlayerWarning]] = None,
    ) -> SlayerDataset: ...

    @method_twin("create_dataset_from_query_sync")
    @deprecated("create_model_from_query_sync is deprecated; use create_dataset_from_query_sync", category=None)
    def create_model_from_query_sync(
        self, query: "SlayerQuery | list[SlayerQuery] | dict | list[dict]", name: str,
        description: Optional[str] = None, variables: Optional[Dict[str, Any]] = None, save: bool = True,
        access_tags: Optional[List[str]] = None, warnings_out: Optional[List[SlayerWarning]] = None,
    ) -> SlayerDataset: ...

    @method_twin("delete_dataset_by_name", arguments={"model_name": "dataset_name"})
    @deprecated("delete_model_by_name is deprecated; use delete_dataset_by_name", category=None)
    async def delete_model_by_name(self, *, dataset_name: str, data_source: Optional[str]) -> bool: ...

    @method_twin("detect_relationship_cardinality", arguments={"model": "dataset"})
    @deprecated("detect_join_cardinality is deprecated; use detect_relationship_cardinality", category=None)
    async def detect_join_cardinality(
        self, *, data_source: str | None = None, dataset: str | None = None, persist: bool = False,
    ) -> RelationshipCardinalityReport: ...

    @method_twin("edit_dataset_remove", arguments={
        "model_name": "dataset_name", "remove_columns": "remove_fields", "remove_measures": "remove_metrics",
        "remove_joins": "remove_relationships", "remove_join_edges": "remove_relationship_edges",
    })
    @deprecated("edit_model_remove is deprecated; use edit_dataset_remove", category=None)
    async def edit_model_remove(
        self, *, dataset_name: str, data_source: Optional[str], remove_fields: Optional[List[str]] = None,
        remove_metrics: Optional[List[str]] = None, remove_aggregations: Optional[List[str]] = None,
        remove_relationships: Optional[List[str]] = None, remove_filters: Optional[List[str]] = None,
        remove_relationship_edges: Optional[List[RelationshipEdgeRef]] = None,
    ) -> SlayerDataset: ...

    @method_twin("expand_query_backed_dataset", arguments={"model": "dataset"})
    @deprecated("expand_query_backed_model is deprecated; use expand_query_backed_dataset", category=None)
    async def expand_query_backed_model(self, dataset: SlayerDataset) -> SlayerDataset: ...

    @method_twin("recommend_population")
    @deprecated("recommend_root_model is deprecated; use recommend_population", category=None)
    async def recommend_root_model(
        self, items: list[str], *, data_source: str | None = None, root_hint: str | None = None,
    ) -> PopulationRecommendation: ...

    @method_twin("recommend_population_sync")
    @deprecated("recommend_root_model_sync is deprecated; use recommend_population_sync", category=None)
    def recommend_root_model_sync(
        self, items: list[str], *, data_source: str | None = None, root_hint: str | None = None,
    ) -> PopulationRecommendation: ...

    @method_twin("validate_datasets")
    @deprecated("validate_models is deprecated; use validate_datasets", category=None)
    async def validate_models(self, data_source: Optional[str] = None) -> "List[schema_drift.DriftReportEntry]": ...

    @method_twin("validate_sql_dataset_source", arguments={"model": "dataset"})
    @deprecated("validate_sql_model_source is deprecated; use validate_sql_dataset_source", category=None)
    async def validate_sql_model_source(self, dataset: SlayerDataset) -> None: ...

    async def save_dataset(
        self, dataset: SlayerDataset, *, warnings_out: Optional[List[SlayerWarning]] = None,
    ) -> SlayerDataset:
        """Persist a SlayerDataset, each deprecated spelling stored as its twin; query-backed datasets reject cache fields and validate via dry-run.
        The source queries' input deprecations, the spelling deprecations and narrowed-access warnings go to
        ``warnings_out`` when given; without it, narrowed-access warnings are emitted as Python warnings."""
        deprecated_inputs = [
            *deprecated_inputs_of([dataset, *(dataset.source_queries or [])]),
            *broadcast_deprecations(dataset.source_queries or []),
        ]
        if dataset.given_entity is not None:
            ds = await self.storage.get_datasource(dataset.data_source) if dataset.data_source else None
            dataset = given_dataset(dataset.given_entity, ds_type=ds.type if ds is not None else None)
        dataset, spellings = with_canonical_spellings(dataset)
        if dataset.source_queries:
            stages = await self.stored_stages(dataset.source_queries, name=dataset.name, data_source=dataset.data_source,
                                              deprecations_out=deprecated_inputs)
            dataset = dataset.model_copy(update={"source_queries": stages})
            await checked_statement(self, dataset)
        if warnings_out is not None:
            warnings_out.extend([*deprecated_inputs, *spellings])
        with announced_by_caller():
            return await self._save_dataset(dataset, warnings_out=warnings_out)

    async def _save_dataset(
        self, dataset: SlayerDataset, *, warnings_out: Optional[List[SlayerWarning]],
    ) -> SlayerDataset:
        if dataset.composite is not None:
            return await self._save_composite(dataset, warnings_out=warnings_out)
        notices: List[DateOnlyMidnightWarning] = []
        columns: Dict[str, DataType] = {}
        # Save preserves the author's expression spelling — no slack
        # rewriting; both aggregation spellings are first-class parser input.
        if dataset.source_queries:
            dataset = await self._own_fields_checked(dataset)
        prior_data_source = await self._prior_data_source(dataset)
        # Fail fast before any trial run / expansion; storage re-checks in the saved dialect.
        _reject_expressions_unparseable_everywhere(dataset)
        if dataset.source_queries:
            dataset = await self._validate_and_populate_cache(dataset, notices_out=notices, columns_out=columns)
        failures = DocumentLoadFailures()
        loaded = await self._preload_relationship_targets(dataset, failures=failures)
        ds = await self.storage.get_datasource(dataset.data_source) if dataset.data_source else None
        dataset, resolved = await self._resolved_for_save(dataset, datasource=ds, loaded=loaded, columns=columns)
        notices.extend(saved_date_only_notices(dataset, datasets_by_name=loaded))
        _validate_relationship_keys(dataset=resolved, loaded=loaded)
        check_relative_keys_bind(resolved, datasets=[d for d in loaded.values() if d is not None],
                                 dialect=dialect_for_ds_type(ds.type if ds else None).sqlglot_name,
                                 granularities=ds.granularity_definitions if ds else {})
        check_placeholders(mode_a_texts(dataset), dialect=dialect_for_ds_type(ds.type if ds else None))
        await self._validate_mode_a_relationship_paths(resolved, loaded=loaded)
        await self.validate_sql_dataset_source(dataset)
        try:
            prior = await self.storage.get_dataset(dataset.name, data_source=prior_data_source or dataset.data_source)
        except StoredDocumentLoadError:
            prior = None
        moved_from = prior_data_source if prior_data_source not in (None, dataset.data_source) else None
        if moved_from is not None:
            await self.storage.guard_dataset_deletion(name=dataset.name, data_source=moved_from)
        await self.storage.save_dataset(dataset, failures=failures)
        # Clean up the stale entry if the dataset moved datasource.
        if moved_from is not None:
            await self.storage.delete_dataset(dataset.name, data_source=moved_from)
        await self._report_save(dataset, prior=prior, notices=notices, warnings_out=warnings_out)
        return dataset

    async def _own_fields_checked(self, dataset: SlayerDataset) -> SlayerDataset:
        """Query-backed ``dataset``'s own fields as its cache reads them; refuses a supplied output column and an
        annotation setting what the backing query generates."""
        dataset = await self._with_own_columns_unset(dataset)
        _refuse_generated_annotations(dataset)
        supplied = [f.name for f in dataset.generated_columns]
        if supplied:
            raise ValueError(
                f"Dataset '{dataset.name}' is query-backed; its output columns are "
                f"auto-generated and must not be supplied "
                f"(got {supplied}, each a field with no expression)."
            )
        return dataset

    async def _with_own_columns_unset(self, dataset: SlayerDataset) -> SlayerDataset:
        """Query-backed ``dataset`` with each expression that is its field's own output column unset, as a load reads
        it; a field with a ``filter`` stays derived."""
        ds = await self.storage.get_datasource(dataset.data_source) if dataset.data_source else None
        dialect = dialect_for_ds_type(ds.type) if ds is not None else None
        fields = [f.model_copy(update={"expression": None})
                  if is_own_column(f.expression, name=f.name, dialect=dialect) else f for f in dataset.fields]
        return dataset if fields == dataset.fields else dataset.model_copy(update={"fields": fields})

    async def _report_save(
        self, dataset: SlayerDataset, *, prior: Optional[SlayerDataset], notices: List[DateOnlyMidnightWarning],
        warnings_out: Optional[List[SlayerWarning]],
    ) -> None:
        """The warnings of stored ``dataset``, which replaced ``prior``."""
        loaded, _ = await self.storage.load_datasets()
        payloads = _narrowed_access(dataset=dataset, prior=prior, loaded=loaded)
        unique = list({n.message: n for n in notices}.values())
        mismatches = await self.storage.ontology_mismatches(data_source=dataset.data_source, datasets=[dataset.name]) \
            if dataset.data_source else []
        provided = await self._provided_warnings(loaded=loaded, prior=prior, saved=dataset) \
            if self.save_warning_providers else []
        _report_saved_dataset_warnings(
            notices=unique, payloads=payloads, mismatches=mismatches,
            names=[*builtin_case_warnings(dataset), *restated_key_warnings(dataset), *provided],
            warnings_out=warnings_out,
        )

    async def _save_composite(
        self, dataset: SlayerDataset, *, warnings_out: Optional[List[SlayerWarning]],
    ) -> SlayerDataset:
        """A composite saved as storage validates it, then planned: one read of its rows and fields; a composite that
        does not plan is put back as it was, unless another save replaced it meanwhile."""
        prior = await self.storage.get_dataset(dataset.name, data_source=dataset.data_source)
        await self.storage.save_dataset(dataset)
        trial = await self.storage.get_dataset(dataset.name, data_source=dataset.data_source)
        try:
            fields = [f.name for f in (await self._composite_resolution(dataset.name,
                                                                        data_source=dataset.data_source)).fields]
            # A variable with no default has no value until a query gives one: the plan takes a stand-in.
            texts = [t for f in dataset.fields if (t := portable_text(f.expression))] + list(dataset.filters)
            unset = {n: 0 for t in texts for n in variable_names(t) if n not in dataset.query_variables}
            read = await self.execute(
                {"population": dataset.name, "metrics": [f"count({spelled_name(dataset.name)}.*)"],
                 "dimensions": [qualified_reference(dataset.name, f) for f in fields]}, dry_run=True,
                data_source=dataset.data_source, variables=unset or None)
            if problems := stated_string_problems(dataset, types=read.column_types, unset=unset):
                raise CompositeDatasetInvalidError(dataset=dataset.name, reasons=problems)
        except Exception:
            if await self.storage.get_dataset(dataset.name, data_source=dataset.data_source) == trial:
                if prior is None:
                    await self.storage.delete_dataset(dataset.name, data_source=dataset.data_source)
                else:
                    await self.storage.save_dataset(prior, _validate=False)
            raise
        await self._report_save(dataset, prior=prior, notices=[], warnings_out=warnings_out)
        return dataset

    async def _composite_resolution(self, name: str, *, data_source: str) -> Resolution:
        loaded, _ = await self.storage.load_datasets(data_source=data_source)
        peers = {d.name: d for d in loaded}
        return resolve_composite(peers[name], peers=peers)

    async def expand_composite_dataset(self, name: str, *, data_source: str) -> Optional[SlayerDataset]:
        """Stored composite ``name`` as the sql-mode dataset of its rows, one typed column per field of it and its
        primary key; ``None`` for a composite with no field of its own."""
        resolution = await self._composite_resolution(name, data_source=data_source)
        if not resolution.fields:
            return None
        taken = await self.storage.list_datasets(data_source)
        rows = SlayerDataset.model_validate({
            "name": mint(f"rows_{name}", taken=taken), "data_source": data_source, "source_queries": [{
                "population": name, "distinct_dimension_values": False,
                "dimensions": [{"field": qualified_reference(name, f.name), "alias": f.name}
                               for f in resolution.fields]}]})
        expanded = await self._expand_query_backed_dataset(dataset=rows, prefer_data_source=data_source)
        return expanded.model_copy(update={"name": name, "description": resolution.dataset.description,
                                           "access_tags": list(resolution.dataset.access_tags),
                                           "primary_key": list(resolution.primary_key), "unique_keys": []})

    async def _resolved_for_save(
        self, dataset: SlayerDataset, *, datasource: Optional[DatasourceConfig],
        loaded: Dict[str, Optional[SlayerDataset]], columns: Mapping[str, DataType],
    ) -> Tuple[SlayerDataset, SlayerDataset]:
        """``(dataset with its sql converted, dataset resolved)`` for its datasource; raises the first field whose
        definition cannot be resolved. A query-backed dataset's declared fields resolve over ``columns``, its output
        columns' types."""
        if datasource is None or (dataset.source_queries and not dataset.declared_fields):
            return dataset, dataset
        check_forms(dataset, ds_type=datasource.type)  # the dataset tools refuse a field only a load's translation runs
        dataset = with_converted_sql(dataset, ds_type=datasource.type)
        peers = [d for d in loaded.values() if d is not None]
        if dataset.source_queries:
            resolved = resolved_dataset(dataset, ds_type=datasource.type, datasets=peers, live=columns,
                                        reading=Reading(closed=True, now=self._clock(),
                                                        units=datasource.granularity_definitions))
        else:
            resolved = await self._resolved(dataset, datasource=datasource, datasets=peers,
                                            units=datasource.granularity_definitions)
        unresolved = next((f.binding_error for f in resolved.fields
                           if f.binding_error is not None and not isinstance(f.binding_error, VariableError)), None)
        if unresolved is not None:
            raise unresolved
        return dataset, resolved

    async def _provided_warnings(
        self, *, loaded: List[SlayerDataset], prior: Optional[SlayerDataset], saved: SlayerDataset,
    ) -> List[SlayerWarning]:
        """The save-warning providers' warnings; a provider that raises is logged and skipped."""
        others = [d for d in loaded if (d.data_source, d.name) != (saved.data_source, saved.name)]
        before = _by_datasource([*others, *([prior] if prior else [])])
        after = _by_datasource(loaded)
        types = await self._data_source_types(sorted({*before, *after}))
        found: List[SlayerWarning] = []
        for provider in self.save_warning_providers:
            try:
                found.extend(provider(before=before, after=after, saved=saved, data_source_types=types))
            except Exception:  # a provider never fails a save that already happened
                logger.exception("A save-warning provider failed for dataset %r", saved.name)
        return found

    async def _data_source_types(self, names: List[str]) -> Dict[str, Optional[str]]:
        """The type of each of the datasources ``names`` that loads."""
        out: Dict[str, Optional[str]] = {}
        for name in names:
            try:
                config = await self.storage.get_datasource(name)
            except ValueError:  # a datasource that does not load has no type to read with
                continue
            if config is not None:
                out[name] = config.type
        return out

    async def _prior_data_source(self, dataset: SlayerDataset) -> Optional[str]:
        """A query-backed dataset's stored datasource, so a move cleans up its stale entry; ``None`` when ambiguous, so
        nothing is mass-deleted."""
        if not dataset.source_queries:
            return None
        try:
            identity = await self.storage.resolve_dataset_identity(dataset.name)
        except AmbiguousDatasetError:
            return None
        return identity[0] if identity is not None else None

    async def validate_sql_dataset_source(self, dataset: SlayerDataset) -> None:
        """Statically classify a raw-``sql`` source, then trial-execute it bound without variables: a placeholder
        outside a literal position, a non-read-only or an unparseable source is rejected with no DB call; a reachable
        backend's rejection also blocks. A source that cannot be bound is classified but not trial-run."""
        ds = (
            await self.storage.get_datasource(dataset.data_source)
            if dataset.data_source and dataset.source is not None
            else None
        )
        dialect = dialect_for_ds_type(ds.type if ds else None)
        query = dataset.source_query(dialect if ds else None)
        if query is None:
            return
        sqlglot_name = dialect.sqlglot_name if ds else None
        check_mode_a_placeholders(query, dialect=dialect, field=f"Dataset {dataset.name!r} source")
        # render_probe_text is SLayer's canonical Mode-A probe render (blocks → (1=1), {var} → 0).
        safety = classify_dataset_sql(render_probe_text(query), dialect=sqlglot_name)
        reject_reason = _sql_safety_reject_reason(safety)
        if reject_reason:
            raise DatasetSqlValidationError(
                dataset_name=dataset.name,
                data_source=dataset.data_source or "",
                ds_type=ds.type if ds else None,
                reason=reject_reason,
            )
        bound = bound_source(dataset=dataset, dialect=dialect)
        if bound.sql is None:
            logger.info("Skipping save-time SQL trial-execute for dataset %r: %s", dataset.name, bound.reason)
            return
        if ds is None:
            logger.warning(
                "Skipping save-time SQL validation for dataset %r: datasource "
                "%r is unset or not configured.", dataset.name, dataset.data_source,
            )
            return
        await self._trial_execute_sql_source(dataset, ds, query=bound.sql)

    async def _trial_execute_sql_source(self, dataset: SlayerDataset, ds: DatasourceConfig, *, query: str) -> None:
        """Trial-execute ``dataset``'s read-only bound source ``query`` against ``ds``: raise on a
        reachable rejection, warn-and-return on an inconclusive verdict."""
        dialect = dialect_for_ds_type(ds.type)
        try:
            if self._measure_relation(dataset, datasource=ds) is not None:
                # A measure relation returns no measure: its trial projects none, and needs no column types.
                trial = sql_dataset_trial_query(query, dialect=dialect, columns=False)
                await self.client_for(ds).execute(trial.sql(dialect=dialect.sqlglot_name))
            else:
                await self.client_for(ds).get_result_column_types(
                    render_type_probe(sql_dataset_trial_query(query, dialect=dialect), dialect=dialect))
        except Exception as exc:
            if (
                _is_transient_db_error(exc)
                or _is_auth_failure(exc)
                or _is_unreachable_db_error(exc)
            ):
                logger.warning(
                    "Save-time SQL validation for dataset %r was inconclusive "
                    "(datasource %r, type %r): %s. Saving anyway.",
                    dataset.name, dataset.data_source, ds.type,
                    getattr(exc, "orig", exc),
                )
                return
            raise DatasetSqlValidationError(
                dataset_name=dataset.name,
                data_source=dataset.data_source,
                ds_type=ds.type,
                reason=str(getattr(exc, "orig", exc)),
            ) from exc

    async def _validate_mode_a_relationship_paths(
        self, dataset: SlayerDataset, *, loaded: Dict[str, Optional[SlayerDataset]],
    ) -> None:
        """Reject a broken dotted chain / legacy ``__`` split-alias at save time via
        the generator's resolver; a revisiting field surface becomes the same
        ``DerivedFieldCircularError`` the storage door raises, while a dataset-level
        filter propagates the base ``CircularRelationshipPathError`` (it is not a field)."""

        # Parse with the datasource's own dialect (matching generation), else
        # valid non-Postgres Mode-A SQL could be mis-rejected. Missing → postgres.
        datasource = await self.storage.get_datasource(dataset.data_source)
        ds_type = datasource.type if datasource else None
        dialect = self._dialect_for_type(ds_type)
        datasets_by_name = {k: v for k, v in loaded.items() if v is not None}
        own = dialect_for_ds_type(ds_type)
        check_definition_reach(dataset=dataset, reachable=datasets_by_name, dialect=own)
        check_definition_ambiguity(dataset=dataset, reachable=datasets_by_name, dialect=own)
        check_dataset_filters(dataset=dataset, reachable=datasets_by_name, dialect=own)

        def _expand(sql: str) -> None:
            expand_derived_refs_sync(
                sql=sql, dataset=dataset, alias_path=dataset.name,
                datasets_by_name=datasets_by_name, dialect=dialect,
            )

        for col in dataset.fields:
            for fragment in (col.definition_sql if col.resolved else None, col.filter):
                if not fragment:
                    continue
                try:
                    _expand(fragment)
                except CircularRelationshipPathError as exc:
                    # A revisit inside a referenced derived field names that inner
                    # field and its declaring dataset.
                    raise DerivedFieldCircularError(
                        field=exc.field or col.name,
                        reference=exc.reference, root_dataset=exc.root_dataset,
                        revisited=exc.revisited, hop=exc.hop, via=exc.via,
                    ) from exc
        for sql in dataset.filters or []:
            _expand(sql)

    async def _preload_relationship_targets(
        self, dataset: SlayerDataset, *, failures: DocumentLoadFailures,
    ) -> Dict[str, Optional[SlayerDataset]]:
        """The datasource's loadable datasets by name as a query reads them, a composite as its reading (``dataset``
        itself in place of its stored copy) — the bidirectional closure is the connected component."""
        peers = failures.skip(await self._reads.load_datasets(data_source=dataset.data_source, exclude=dataset.name))
        return {**{m.name: m for m in peers}, dataset.name: dataset}

    async def _validate_and_populate_cache(
        self, dataset: SlayerDataset, *, notices_out: Optional[List[DateOnlyMidnightWarning]] = None,
        columns_out: Optional[Dict[str, DataType]] = None,
    ) -> SlayerDataset:
        """Dry-run-validate a query-backed dataset → copy with its output columns generated and its declared fields
        kept (an undefaulted ``{var}`` its stages read refuses); its date-only notices go to ``notices_out``, each
        output column's type to ``columns_out``."""
        if not (dataset.source_queries or []):
            return dataset
        _refuse_view_source_measures(dataset)
        await self._refuse_stage_filter_cycle(dataset)
        schemas: List[StageSchema] = []
        virtual = await self._expand_query_backed_dataset(dataset=dataset, notices_out=notices_out,
                                                          schema_out=schemas)
        declared = {f.name for f in dataset.declared_fields}
        if columns_out is not None:
            columns_out.update({c.name: c.datatype or DataType.OPAQUE for c in virtual.fields})
        columns = [c for c in virtual.fields if c.name not in declared]
        _refuse_unmatched_annotations(dataset, columns=[c.name for c in columns])
        annotations = {f.name: authored(f) for f in dataset.annotated_columns}
        fields = [*(c.model_copy(update=annotations.get(c.name, {})) for c in columns), *dataset.declared_fields]
        _check_view_metrics(dataset, fields=[c.name for c in fields])
        _refuse_undetermined_keys(dataset, determined=virtual.key_sets,
                                  basis=schemas[0].key_basis if schemas else None)
        merged = dataset.model_copy(update={"fields": fields})
        merged.check_allowed_aggregations(deferring=False)  # an annotation's, against its column's type
        return dataset.model_copy(update={
            "fields": fields,
            "primary_key": list(virtual.primary_key),
            "unique_keys": [list(k) for k in virtual.unique_keys],
            # Refreshed from the resolved virtual dataset: the backing query may now
            # resolve through a different datasource, which downstream callers read
            # before expanding the dataset.
            "data_source": virtual.data_source,
        })

    async def _refuse_stage_filter_cycle(self, dataset: SlayerDataset) -> None:
        """Refuse a filter cycle query-backed ``dataset``'s stages close, which its trial run would meet as a
        query-backed cycle."""
        peers = await self._preload_relationship_targets(dataset, failures=DocumentLoadFailures())
        datasource = await self.storage.get_datasource(dataset.data_source) if dataset.data_source else None
        refuse_filter_cycle(dataset=dataset, reachable={n: m for n, m in peers.items() if m is not None},
                            dialect=dialect_for_ds_type(datasource.type) if datasource is not None else None)

    async def _stage_taken(self, stages: Iterable[Any]) -> frozenset[str]:
        """The dataset names a statement's stage identities must differ from: every saved one, when it names a stage."""
        if not any(getattr(s, "name", None) for s in stages):
            return frozenset()
        return frozenset(await self.storage.dataset_names())

    async def _pin_populations(self, *, dataset: SlayerDataset, prefer_data_source: Optional[str]) -> SlayerDataset:
        """``dataset`` with its stages pinned (``_pinned_stages``)."""
        stages = list(dataset.source_queries or [])
        pinned = await self._pinned_stages(stages, name=dataset.name, prefer_data_source=prefer_data_source)
        return dataset if pinned is stages else dataset.model_copy(update={"source_queries": pinned})

    async def stored_stages(
        self, stages: "Sequence[SlayerQuery | SetQuery]", *, name: str, data_source: Optional[str],
        deprecations_out: Optional[List[DeprecatedInputWarning]] = None,
    ) -> "List[SlayerQuery | SetQuery]":
        """``stages`` as a save of dataset ``name`` stores them: references qualified in ``data_source``, then pinned;
        input deprecations to ``deprecations_out``."""
        out: List[DeprecatedInputWarning] = [] if deprecations_out is None else deprecations_out
        qualified = await qualified_input(list(stages), storage=self.storage, data_source=data_source,
                                          deprecations_out=out)
        return await self._pinned_stages(qualified, name=name, prefer_data_source=None)

    async def lent_stages(
        self, stages: "Sequence[SlayerQuery | SetQuery]", *, data_source: Optional[str],
    ) -> "List[SlayerQuery | SetQuery]":
        """``stages`` (final last), each root-less one under the population planning lends it (``_pinned_stages``); as
        written where inference refuses."""
        name = mint("lent", taken={s.name for s in stages if s.name})
        try:
            return await self._pinned_stages(list(stages), name=name, prefer_data_source=data_source)
        except ValueError:  # a SlayerError included: refused where the statement plans
            return list(stages)

    async def _pinned_stages(
        self, stages: "List[SlayerQuery | SetQuery]", *, name: str, prefer_data_source: Optional[str],
    ) -> "List[SlayerQuery | SetQuery]":
        """Dataset ``name``'s ``stages`` with each rootless stage's dimension anchor written as its ``population``,
        marked ``population_inferred`` (a unit or undefined anchor stays unpinned); ``stages`` itself when none is."""
        # A list holding a concept query is stored as written: its rows are inferred each time it is rewritten.
        if any(isinstance(stage, SlayerQuery) and stage.ontology for stage in stages) or all(
                isinstance(stage, SetQuery) or stage.population is not None for stage in stages):
            return stages
        ordered = topologically_order_stages(stages, expressions=False)
        entries, displays = localize_stages(ordered, taken=await self._stage_taken(ordered[:-1]) | {name})
        localized, sets = set_stand_ins(entries)
        localized, _ = await self._respell_spine(
            queries=localized, stage_names={d.name for d in displays.values()}, data_source=prefer_data_source,
        )
        inference = await self._infer_populations(
            query=localized[-1], named_queries={q.name: q for q in localized[:-1] if q.name},
            prefer_data_source=prefer_data_source, stage_displays=displays, sets=sets,
        )
        inferred = {id(ordered[-1]): inference.pins.get(localized[-1].name or ROOT_STAGE)}
        inferred.update(
            (id(stage), inference.pins.get(loc.name))
            for stage, loc in zip(ordered, localized[:-1]) if loc.name is not None
        )
        stage_names = {stage.name for stage in stages if stage.name}
        pinned: "List[SlayerQuery | SetQuery]" = []
        for stage in stages:
            if isinstance(stage, SlayerQuery) and stage.population is None \
                    and (population := inferred.get(id(stage))) is not None:
                if population in displays:
                    population = displays[population].name
                elif population in stage_names:
                    raise ValueError(
                        f"Stage {stage.name or '(final)'!r} of saved query {name!r} reads dataset "
                        f"{population!r}, which is also a stage name in that query; rename the stage "
                        f"{population!r} so the population can be saved."
                    )
                stage = stage.model_copy(update={"population": population, "population_inferred": True})
            pinned.append(stage)
        return pinned

    async def _resolve_datasource(
        self, dataset: SlayerDataset, *, datasources: Optional[_StatementDatasources] = None,
    ) -> DatasourceConfig:
        """``dataset``'s datasource as ``datasources`` (else a fresh lookup) pinned it for the statement."""
        datasources = datasources or _StatementDatasources(self.storage)
        ds_name = dataset.data_source
        if not ds_name:
            raise ValueError(
                f"Dataset '{dataset.name}' has no data_source configured. "
                f"Set data_source on the dataset or ensure the source dataset has one."
            )
        ds = await datasources.get(ds_name)
        if ds is None:
            raise ValueError(f"Datasource '{ds_name}' not found for dataset '{dataset.name}'")
        return ds

    @staticmethod
    def _dialect_for_type(ds_type: Optional[str]) -> str:
        """Map a datasource ``type`` to its sqlglot dialect name (unknown/None → postgres)."""
        return dialect_for_ds_type(ds_type).sqlglot_name


@contextlib.asynccontextmanager
async def short_lived_engine(
    storage: Optional[StorageBackend] = None, *, client_factory: Optional[ClientFactory] = None,
) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine for one call that brought no client (a temporary store when none is given), closed on exit."""
    with contextlib.ExitStack() as stack:
        if storage is None:
            storage = YAMLStorage(base_dir=stack.enter_context(tempfile.TemporaryDirectory()))
        engine = SlayerQueryEngine(storage=storage, client_factory=client_factory)
        try:
            yield engine
        finally:
            try:
                await asyncio.shield(engine.aclose())
            finally:
                engine.close()


def _entry_client_key(entry: _CacheEntry) -> ClientCacheKey:
    """The key of the client that wrote ``entry``."""
    return (entry.resolved_data_source or "", entry.ds_key)


# Relationship-cardinality detection helpers


def _relationship_signature(relationship: DatasetRelationship) -> tuple:
    """Stable identity for a relationship: (to, sorted key pairs, condition)."""
    return (relationship.to, tuple(sorted((p[0], p[1]) for p in relationship.column_pairs)),
            condition_identity(relationship.condition))


def _first_line(exc: BaseException) -> str:
    """``exc``'s first message line, else its class name."""
    return next(iter(str(exc).splitlines()), type(exc).__name__)


def _scan_failed_finding(*, data_source, dataset, relationship: DatasetRelationship, exc) -> RelationshipCardinalityFinding:
    """Report a relationship whose profiling scan raised, instead of aborting."""
    logger.warning(
        "detect_relationship_cardinality: %s -> %s failed: %s",
        dataset.name, relationship.to, exc,
    )
    return RelationshipCardinalityFinding(
        data_source=data_source,
        dataset=dataset.name,
        to=relationship.to,
        column_pairs=list(relationship.column_pairs),
        stored=relationship.cardinality,
        detected=None,
        verdict=CardinalityVerdict.SCAN_FAILED,
        note=f"profiling scan failed: {str(exc) or type(exc).__name__}",
    )


def _detection_skip_reason(
    *, dataset: SlayerDataset, target: SlayerDataset | None, src_cols: List[str], tgt_cols: List[str],
) -> str | None:
    """Why a relationship can't be profiled; ``None`` when it can."""
    if dataset.source_table() is None:
        return (
            f"dataset {dataset.name!r} is not table-backed (sql/query-backed); "
            f"cardinality profiling supports table-backed datasets only"
        )
    if target is None or target.source_table() is None:
        tn = target.name if target is not None else "?"
        return f"relationship target {tn!r} is not a table-backed dataset; skipped"
    for mdl, cols in ((dataset, src_cols), (target, tgt_cols)):
        for c in cols:
            err = relationship_key_error(dataset=dataset.name, target=target.name, key=c,
                                 side=mdl.name, fields=mdl.fields)
            if err is not None:
                return (
                    f"{_first_line(err)}; cardinality profiling "
                    f"supports keys over each dataset's own source only"
                )
    return None


def _filtered_window_key_reason(*, sides, dialect: str) -> str | None:
    """Why a windowed key of a filtered dataset can't be profiled: its values depend on the filtered rows."""
    for dataset, keys in sides:
        if dataset.filters and any(r.find(exp.Window) for r in _key_reads(dataset=dataset, keys=keys, dialect=dialect)):
            return (f"a key of dataset {dataset.name!r} is windowed and the dataset has filters; cardinality profiling "
                    f"computes windows over the unfiltered table, so it skips this relationship")
    return None


def _key_reads(*, dataset: SlayerDataset, keys: List[str], dialect: str) -> List[Expr]:
    """Each key as SLayer reads it from the dataset's table: its column, or a computed key's expression."""
    by_name = {c.name: c for c in dataset.fields}
    reader = as_sql_dialect(dialect)
    return [
        exp.column(f.column(reader)) if f.is_base else exp.maybe_parse(f.running_sql(reader), dialect=dialect)
        for f in (by_name[k] for k in keys)
    ]


def _narrowed_access(
    *, dataset: SlayerDataset, prior: Optional[SlayerDataset], loaded: List[SlayerDataset],
) -> List[NarrowedAccessWarning]:
    """The saved dataset, if narrowed, and — when its tags changed — each reader it newly narrows, in any datasource;
    ``loaded`` is every stored dataset after the save."""
    retagged = prior if prior is not None and prior.access_tags != dataset.access_tags else None
    if retagged is None and not any(m.access_tags for m in loaded):
        return []
    key = (dataset.data_source, dataset.name)
    after = narrowing_datasets(loaded)
    flagged = {key} & set(after)
    if retagged is not None:
        replaced = {key, (retagged.data_source, retagged.name)}
        before = narrowing_datasets([*(m for m in loaded if (m.data_source, m.name) not in replaced), retagged])
        flagged |= set(after) - set(before)
    return [
        NarrowedAccessWarning(data_source=ds, dataset=name, narrowed_by=[f"{d}.{n}" for d, n in after[(ds, name)]])
        for ds, name in sorted(flagged)
    ]


def _by_datasource(datasets: List[SlayerDataset]) -> Dict[str, List[SlayerDataset]]:
    """``datasets`` grouped by their datasource; one without a datasource is in none."""
    grouped: Dict[str, List[SlayerDataset]] = {}
    for d in datasets:
        if d.data_source:
            grouped.setdefault(d.data_source, []).append(d)
    return grouped


def _report_saved_dataset_warnings(
    *, notices: Sequence[DateOnlyMidnightWarning], payloads: Sequence[NarrowedAccessWarning],
    mismatches: Sequence[SlayerWarning], names: Sequence[SlayerWarning], warnings_out: Optional[List[SlayerWarning]],
) -> None:
    """A dataset save's warnings into ``warnings_out``, else emitted — last, so under ``-W error`` they raise after the save."""
    if warnings_out is not None:
        warnings_out.extend([*notices, *payloads, *mismatches, *names])
        return
    report_save_warnings(None, mismatches)
    for notice in notices:
        _warnings_module.warn(SlayerDateOnlyMidnightWarning(notice), stacklevel=3)
    for payload in payloads:
        _warnings_module.warn(SlayerNarrowedAccessWarning(payload), stacklevel=3)
    for name in names:
        _warnings_module.warn(_carrier(name), stacklevel=3)


def _carrier(warning: SlayerWarning) -> UserWarning:
    """The Python warning that carries ``warning``."""
    if isinstance(warning, GraphQLNameWarning):
        return SlayerGraphQLNameWarning(warning)
    if isinstance(warning, BuiltinAggregationCaseWarning):
        return SlayerBuiltinAggregationCaseWarning(warning)
    if isinstance(warning, RestatedKeyWarning):
        return SlayerRestatedKeyWarning(warning)
    return UserWarning(warning.human_message())


def _validate_relationship_keys(
    *, dataset: SlayerDataset, loaded: Dict[str, Optional[SlayerDataset]],
) -> None:
    """Every relationship's keys name valid key fields on both sides (source re-checked for a populated query-backed dataset)."""
    _check_relationship_keys(dataset_name=dataset.name, fields=dataset.fields, relationships=dataset.relationships)
    for relationship in dataset.relationships:
        target = loaded.get(relationship.to)
        if target is None:
            continue
        for _, key in relationship.column_pairs:
            err = relationship_key_error(dataset=dataset.name, target=relationship.to, key=key,
                                 side=target.name, fields=target.fields)
            if err is not None:
                raise err


def _unique_contradictions(
    *, dataset: SlayerDataset, target: SlayerDataset, src_cols: List[str], tgt_cols: List[str],
    src_side: SideStats, tgt_side: SideStats,
) -> list[str]:
    """Single-field relationship keys declared unique/PK but observed to have dups."""
    out: list[str] = []
    for mdl, cols, side in (
        (dataset, src_cols, src_side),
        (target, tgt_cols, tgt_side),
    ):
        if len(cols) != 1 or side.observed_unique:
            continue
        c = cols[0]
        col = next((x for x in mdl.fields if x.name == c), None)
        if col is not None and declares_solo_unique(dataset=mdl, field=col):
            out.append(
                f"{mdl.name}.{c} is declared unique but the data has duplicates"
            )
    return out
