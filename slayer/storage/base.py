"""Abstract storage protocol and factory."""

import asyncio
import contextlib
import copy
import functools
from functools import partial
import json
import logging
import os
import sys
import uuid
import re
import warnings

import yaml
from abc import ABC, abstractmethod
from contextvars import ContextVar
from pathlib import Path
from types import MappingProxyType
from typing import Any
from collections.abc import Awaitable, Callable, Generator, Hashable, Iterable, Mapping, Sequence, Set as AbstractSet

from pydantic import BaseModel, ConfigDict
from typing_extensions import deprecated

from slayer.core.deprecation import deprecated_input, deprecated_stored_upgrade, outside_stacklevel
from slayer.core.enums import DataType, RESERVED_NAMES, TimeGranularity
from slayer.core.granularity import granularity_key, resolve_granularity, unknown_granularity_message
from slayer.core.stored_rewrites import collecting_rewrites
from slayer.core.time_spine import (
    TIME_SPINE_DATASET, check_default_time_dimension, is_spine_spelling, spine_dataset, spine_variant_warnings,
)
from slayer.core.composite import members_first, resolve as resolve_composite
from slayer.core.errors import (
    CompositeDatasetInvalidError,
    AmbiguousDatasetError,
    AmbiguousReferenceError,
    BrokenDependent,
    CaseCollisionError,
    ColonSpellingError,
    DatasetNotFoundError,
    EnforcedKeyError,
    EnforcedNotNullError,
    GranularityDefinitionError,
    IdCollisionError,
    ModelResolutionError,
    NamespaceCollisionError,
    OntologiesUnsupportedError,
    OntologyDocumentInvalidError,
    OntologyMappingInvalidError,
    OssieDocumentInvalidError,
    ReadOnlyStorageError,
    RelationshipTargetCaseError,
    ResolvedDatasourceSaveError,
    UndeterminedDatasourceError,
    UnreadableDocumentError,
    SemanticModelNotFoundError,
    SemanticModelsUnsupportedError,
    MemoryNotFoundError,
    ReservedFunctionNameError,
    ReservedDatasetNameError,
    StoredDocumentLoadError,
    TimeSpineError,
    UnknownGranularityError,
)
from slayer.core.source_measures import MeasureRelation
from slayer.engine.definitions import check_portable_fields
from slayer.engine.joined import check_unnest_operands
from slayer.engine.field_dependency import (
    check_dataset_filters, check_evaluated_metrics, check_field_agg, check_metric_filters, check_metric_fractions,
    check_model_metric_filters, check_source_measures, refuse_filter_cycle, validate_derived_fields,
    warn_broken_dependents,
)
from slayer.core.relationship_condition import refuse_stray_as_of
from slayer.engine.population.stage_reading import named_by_backing_query
from slayer.engine.relationship_conditions import check_relationship_conditions
from slayer.core.relationship_walker import edges_between
from slayer.core.names import check_name, entity_reference, folded_collisions, match_name
from slayer.core.legacy_spellings import LegacySpan, emit_deprecations
from slayer.core.field_expression import stored_definition_text
from slayer.core.models import (
    DatasourceConfig,
    DatasetField,
    DatasetRelationship,
    SlayerDataset,
    checked_document_index,
    check_range_keys,
    case_collisions,
    name_collision_warnings,
    is_base_field_sql,
    physical_column_sql,
    shadows_library_function,
)
from slayer.core.query import JoinedRelation, SlayerQuery, check_joined_population, mode_a_texts
from slayer.core.semantic_model import OSSIE_VERSION, ModelScopedMetric, SemanticModelDocument, ossie_validity_errors
from slayer.core.syntax import entity_segments, parse_expr, text_references
from slayer.core.vocabulary import Spellings, bridge_renamed_hooks, method_twin
from slayer.core.warnings import (
    SlayerCompositeDatasetWarning,
    SlayerUnaddressableRelationshipWarning,
    SlayerUnreadConnectionFieldWarning,
    DeprecatedSpellingWarning,
    IgnoredStoredEntityWarning,
    LibraryNameShadowWarning,
    OntologyMismatchWarning,
    RuleNotEvaluatedWarning,
    SlayerIgnoredStoredEntityWarning,
    SlayerLibraryNameShadowWarning,
    SlayerOntologyMismatchWarning,
    SlayerWarning,
    SlayerNameCollisionWarning,
    SlayerSpineRelationshipDroppedWarning,
    SlayerStoredUpgradeNeededWarning,
    SpineRelationshipDroppedWarning,
    StoredUpgradeNeededWarning,
    caller_announces,
)
from slayer.embeddings.models import Embedding
from slayer.sql import connection_policy
from slayer.memories.models import (
    MEMORY_CANONICAL_PREFIX as _MEMORY_PREFIX,
    Memory,
    _validate_memory_id_charset,
)
from slayer.storage import migrations as _mig
from slayer.storage.date_only_migration import (
    UPGRADED_AT, StoredDatasets, holds_extension_date_literal, is_exact_inverse_relationship, needs_typing, stored_type,
    typing_with,
)
from slayer.storage.document_keys import (
    CURRENT_KEYS,
    LEGACY_KEYS,
    dataset_in,
    keys_for,
    relationship_pairs,
    with_relationship_pairs,
)
from slayer.storage.document_loading import DocumentLoadFailures, Loaded, stored_document_boundary
from slayer.storage.field_expression_migration import FIELD_EXPRESSION_VERSION, respell_source_paths
from slayer.storage.instant_field_migration import INSTANT_FIELD_VERSION, typed_instant_fields
from slayer.storage.granularity_rename import (
    Renames,
    Written,
    below_a_rename_gate,
    datasource_renames,
    memory_source_dataset,
    pending_renames,
    rename_in_dataset,
    rename_in_query,
    renamed_datasource,
)
from slayer.storage.mode_b_texts import (
    canonical_spellings,
    custom_buckets_as_date_trunc,
    rewrite_dataset_doc,
    rewrite_query_doc,
)
from slayer.storage.legacy_alias_rewrite import (
    apply_dunder_rewrite_to_dataset_dict,
    extract_dunder_chains,
    mode_a_surface_texts,
)
from slayer.database.client import MeasureCatalogClient, SqlClient
from slayer.sql.definitions import check_forms, with_converted_sql
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.ossie_source import measure_relation_of
from slayer.sql.mode_a_variables import check_placeholders
from slayer.storage.extension_fields import holds_removed_forms, inline_extension_fields, without_extension_fields
from slayer.storage.qualified_references import qualified_stages, stage_readings
from slayer.storage.stored_datasource import (
    entity_pins, memory_fallback_population, raw_memory_datasource, uses_fallback_datasource,
)
from slayer.storage.stored_literals import LiteralGates, typed_stage
from slayer.storage.document_mapping import (
    stored_source, validity_errors, with_dataset, with_metrics_in_slayer, without_dataset,
)
from slayer.storage.document_upgrade import (
    expression_key_conflicts, fresh_document_text, fresh_expression, upgraded_document, uses_earlier_expression_key,
)
from slayer.storage.declared_aggregations import refuse_undeclared_aggregations
from slayer.storage.model_metric_rules import DocumentScope, check_model_metric, metric_cycle
from slayer.storage.array_agg_documents import ARRAY_AGG_HOLD_VERSION, held_collect_write, held_collects
from slayer.storage.label_copy import LABEL_COPY_VERSION, copied_document, label_copy_write
from slayer.storage.semantic_model_edits import UNSET, MetricSpec, edited_document, metric_spec, with_datasets
from slayer.core.document_text import edit_text, parse_document_text
from slayer.core.portable_sql import portable_expression
from slayer.storage.semantic_models import (
    Decomposition, DocumentIndex, Ignored, build_index, check_document_sources, checked_document, decompose,
    expression_datasets, metric_graph, unevaluable_targets,
)
from slayer.storage.folder_documents import (
    BATCH, Batch, FolderDocuments, Reading, StaleBatch, dataset_file_patch, document_text, merged_document, move_datasets, placed_split,
    replaced_model, replacement,
    settle_crossing, stored_entities, strip_relationships,
)
from slayer.storage.ossie_render import Admission, admission
from slayer.storage.stored_layout import (
    LAYOUTS, Folder, FolderWrite, Layout, Workspace, applied, classify, files_datasets, held_dataset_names, merged,
    resolve, shared_model, upgraded_first,
)
from slayer.sql.sql_template import check_aggregation_definition
from slayer.ontology.documents import (
    checked_mapping_shape, colliding_name_reasons, edited_mapping, edited_ontology, pair_reasons, read_ontology,
    upgraded_ontology_text,
    ref_name, stored_name_reasons,
)
from slayer.ontology.ontology import CONCEPTS, Ontology
from slayer.ontology.readings import entry_warnings, mapping_findings
from slayer.ontology.scope import check_mapping
from slayer.ontology.use import MappingDocument, StoredUse, UnresolvedMapping, model_findings
from slayer.core.datasource_scope import DatasourceScope
from slayer.storage.ontology_documents import (
    MAPPING_NAME, ONTOLOGY_NAME, StoredMapping, StoredOntology, broken_mappings, is_old_shape, loaded_ontology,
    stored_data,
)
from slayer.storage.dependents import broken_composites, broken_model_metrics, report_broken
from slayer.live_schema.type_refinement import (
    has_refineable_fields,
    has_sqlite_widenable_fields,
    refine_dict_with_live_schema,
)

#: Supplies the loading query engine's client for a datasource.
ClientSource = Callable[[DatasourceConfig], SqlClient]


def report_save_warnings(warnings_out: list[SlayerWarning] | None, found: Sequence[SlayerWarning]) -> None:
    """``found`` into ``warnings_out``; without it, each ontology mismatch and rule reading as a Python warning."""
    if warnings_out is not None:
        warnings_out.extend(found)
        return
    for warning in found:
        if isinstance(warning, (OntologyMismatchWarning, RuleNotEvaluatedWarning)):
            warnings.warn(SlayerOntologyMismatchWarning(warning), stacklevel=outside_stacklevel())



_TO_ONE_CARDINALITIES = {"many_to_one", "one_to_one"}
# v8 is the first version written only by ingest that refined both DOUBLE and SQLite INT
# fields; older documents are refined against the live schema on load.
_LIVE_REFINEMENT_BELOW_VERSION = 8
_DATASET_LOAD_CONCURRENCY = 8
_MEMORY_FILTER_REPAIR_BELOW_VERSION = 4
# Below v25 a stored relationship target may reach its dataset only by case, or target the spine.
_RELATIONSHIP_TARGET_REPAIR_BELOW_VERSION = 25
#: The Memory version from which stored extension fields are inlined.
_EXTENSION_FIELDS_INLINED_AT = 10
# Raw document reads of the enclosing ``load_datasets`` pass, by ``(backend, data_source, name)``.
#: Set while reading the backend's own (standalone) datasets, bypassing the document layer.
_STANDALONE_ONLY: ContextVar[bool] = ContextVar("_STANDALONE_ONLY", default=False)
_RAW_PASS: ContextVar[dict[tuple[object, str, str], asyncio.Future[dict | None]] | None] = ContextVar(
    "_RAW_PASS", default=None)
#: Dialects supplied for datasources the store holds no config for (``slayer storage upgrade --datasource-type``).
DATASOURCE_TYPES: ContextVar[Mapping[str, str]] = ContextVar("DATASOURCE_TYPES", default=MappingProxyType({}))
# Upgraded datasets of the enclosing top-level load, by ``(backend, data_source, name)``: the raw read, the dataset
# and whether the upgrade changes it.
_UPGRADE_PASS: ContextVar[dict[tuple[object, str, str], tuple[Any, Any, bool]] | None] = ContextVar(
    "_UPGRADE_PASS", default=None)
# The granularity rename table of the enclosing top-level load and the datasources whose labels await their copy, by
# backend.
_RENAME_PASS: ContextVar[dict[object, tuple[Mapping[str, Renames], Mapping[str, int]]] | None] = ContextVar(
    "_RENAME_PASS", default=None)
# The stored datasets whose extension fields are being inlined (their own loads must not recurse into them).
_INLINING: ContextVar[frozenset[tuple[str, str]]] = ContextVar("_INLINING", default=frozenset())
# The stored datasets whose upgrade is in progress (never read back as loaded meanwhile).
_UPGRADING: ContextVar[frozenset[tuple[str, str]]] = ContextVar("_UPGRADING", default=frozenset())
#: The versions whose saves wrote qualified references.
_QUALIFIED_AT = {"SlayerModel": 28, "SlayerQuery": 17, "Memory": 13}


def _stage_below(query: Any, *, document_version: int, entity: str, at: Mapping[str, int]) -> bool:
    """Whether a raw stored query was written below the versions ``at`` (a version-less one, by its document)."""
    if not isinstance(query, dict):
        return False
    version = query.get("version")
    if version is not None:
        return int(version) < at["SlayerQuery"]
    return document_version < at[entity]


def _unqualified(query: Any, *, document_version: int, entity: str) -> bool:
    """Whether a raw stored query was written before qualified references."""
    return _stage_below(query, document_version=document_version, entity=entity, at=_QUALIFIED_AT)


def _stage_gates(query: Any, *, document_version: int, entity: str, legacy: bool) -> LiteralGates:
    """The literal rewrites a raw stored query calls for; ``legacy`` when its document's own gate repairs them."""
    return LiteralGates(legacy=legacy, whole_day=_stage_below(
        query, document_version=document_version, entity=entity, at=UPGRADED_AT))
class LiveRefinementRequiredError(ValueError):
    """A stored dataset below v8 cannot upgrade without refining its types against its live datasource."""


# The loading query engine's client source, set by its storage view around each call it delegates.
CLIENT_SOURCE: ContextVar[ClientSource | None] = ContextVar("CLIENT_SOURCE", default=None)


async def _check_live_source_measures(dataset: SlayerDataset, *, datasource: DatasourceConfig | None) -> None:
    """Ossie rule 9 against a measure relation's catalog, read through the loading engine's client
    (``CLIENT_SOURCE``); skipped without a client or when the read fails, as every query checks it again."""
    client_source = CLIENT_SOURCE.get()
    if client_source is None or datasource is None or dataset.source_queries:
        return
    relation = measure_relation_of(dataset, dialect=dialect_for_ds_type(datasource.type))
    if not isinstance(relation, MeasureRelation):
        return
    client = client_source(datasource)
    if not isinstance(client, MeasureCatalogClient):
        return
    try:
        catalog = await client.describe_measure_relation(relation)
    except Exception:  # noqa: BLE001 — an unreachable catalog defers the check to query time
        return
    check_source_measures(dataset, columns=catalog, dialect=dialect_for_ds_type(datasource.type))


def _inverse_survivor(
    *, dataset_a: str, relationship_a: dict, dataset_b: str, relationship_b: dict,
) -> str:
    """Which dataset keeps its half of an exact-inverse pair: to-one side, else cardinality-carrying side, else lexicographic — a pure function of both halves, so load orders agree."""
    a_card, b_card = relationship_a.get("cardinality"), relationship_b.get("cardinality")
    a_to_one = a_card in _TO_ONE_CARDINALITIES
    b_to_one = b_card in _TO_ONE_CARDINALITIES
    if a_to_one != b_to_one:
        return dataset_a if a_to_one else dataset_b
    if (a_card is None) != (b_card is None):
        return dataset_a if a_card is not None else dataset_b
    return min((dataset_a, dataset_b), (dataset_b, dataset_a))[0]


def _canonical_key(*, key: Any, fields: Any) -> Any:
    """``key`` unless it names no declared field but is exactly one base field's physical rename."""
    if not isinstance(key, str) or not isinstance(fields, list):
        return key
    cols = [c for c in fields if isinstance(c, dict) and isinstance(c.get("name"), str)]
    if any(c["name"] == key for c in cols):
        return key
    renames = [
        c["name"] for c in cols
        if isinstance(text := stored_definition_text(c), str) and is_base_field_sql(text)
        and physical_column_sql(sql=text, name=c["name"]) == key
    ]
    return renames[0] if len(renames) == 1 else key


def canonical_relationship_keys(*, relationship: dict, source_fields: Any, target_fields: Any) -> dict:
    """A raw relationship with its stored physical key spellings rewritten to ``DatasetField.name``."""
    pairs = relationship_pairs(relationship)
    if not pairs:
        return relationship
    return with_relationship_pairs(relationship, [
        (_canonical_key(key=a, fields=source_fields), _canonical_key(key=b, fields=target_fields)) for a, b in pairs
    ])


def _undeclared_key(*, key: Any, fields: list) -> bool:
    """A valid field name that no field of ``fields`` declares or spells physically; a stored key holding ``.`` or
    ``:`` is the qualified spelling of a store that never held such names, never a field to declare."""
    if not isinstance(key, str) or "." in key or ":" in key:
        return False
    try:
        check_name(key, label="relationship key name")
    except ValueError:
        return False
    return not any(
        isinstance(c, dict) and isinstance(c.get("name"), str) and (
            c["name"] == key
            or (isinstance(text := stored_definition_text(c), (str, type(None))) and is_base_field_sql(text)
                and physical_column_sql(sql=text, name=c["name"]) == key)
        )
        for c in fields
    )


def _stage_names(data: dict) -> frozenset[str]:
    """The names of a stored dataset's own stages."""
    queries = data.get("source_queries")
    return frozenset(q["name"] for q in queries if isinstance(q, dict) and isinstance(q.get("name"), str)) if isinstance(
        queries, list) else frozenset()


@contextlib.contextmanager
def one_upgrade_pass() -> Generator[None]:
    """Within the block (one query), each stored document read unchanged is upgraded in memory once, against one
    reading of the stored datasources' granularity renames."""
    token = _UPGRADE_PASS.set({}) if _UPGRADE_PASS.get() is None else None
    rename_token = _RENAME_PASS.set({}) if _RENAME_PASS.get() is None else None
    try:
        yield
    finally:
        if rename_token is not None:
            _RENAME_PASS.reset(rename_token)
        if token is not None:
            _UPGRADE_PASS.reset(token)


@contextlib.contextmanager
def every_dataset_listed() -> Generator[None]:
    """Within the block, dataset listings include document datasets, even inside a standalone-only listing."""
    token = _STANDALONE_ONLY.set(False)
    try:
        yield
    finally:
        _STANDALONE_ONLY.reset(token)


def _stored_spelling(name: str | None, *, identities: Sequence[tuple[str, str]]) -> str | None:
    """The stored dataset name ``name`` reaches by SLayer's name rule; ``name`` itself when none or several do."""
    if name is None:
        return None
    try:
        return match_name(name=name, declared=[n for _, n in identities], quoted=False) or name
    except AmbiguousReferenceError:
        return name


def _memory_in_datasource(
    data: dict, *, data_source: str, identities: Sequence[tuple[str, str]], priority: Sequence[str],
) -> bool:
    """Whether a raw stored memory's query reads ``data_source`` (the granularity rename's scope); a population several
    datasources hold reads the one datasource its entities pin, else the first priority-listed one."""
    inline_data_source, source = memory_source_dataset(data)
    if inline_data_source is not None:
        return inline_data_source == data_source
    if memory_fallback_population(data, identities=identities)[0]:
        return raw_memory_datasource(data, identities=identities) == data_source
    source = _stored_spelling(source, identities=identities)
    if (data_source, source) not in identities:
        return False
    holders = {d for d, n in identities if n == source}
    if holders == {data_source}:
        return True
    pinned = {d for d, n in entity_pins(data, identities=identities) if n == source}
    if len(pinned) == 1:
        return data_source in pinned
    return next((d for d in priority if d in holders), None) == data_source


def _incoming_keys(*, sibling: dict, target: str, target_fields: list) -> list[tuple[Any, str | None]]:
    """``target``-side keys of ``sibling``'s relationships into ``target``, each typed like its source key."""
    relationships = sibling.get("relationships")
    out: list[tuple[Any, str | None]] = []
    for relationship in relationships if isinstance(relationships, list) else []:
        if not isinstance(relationship, dict) or relationship.get("to") != target:
            continue
        canonical = canonical_relationship_keys(
            relationship=relationship, source_fields=sibling.get("fields"), target_fields=target_fields,
        )
        out.extend((tgt, stored_type(key=src, fields=sibling.get("fields"), keys=CURRENT_KEYS))
                   for src, tgt in relationship_pairs(canonical))
    return out


def _stored_counterpart(*, relationship: dict, name: str, peer: dict | None, fields: Any):
    """The exact-inverse of ``relationship`` in ``peer``'s raw relationships (canonicalised against ``fields``, this document's), or ``None``."""
    peer_relationships = peer.get("relationships") if isinstance(peer, dict) else None
    if not isinstance(peer, dict) or not isinstance(peer_relationships, list):
        return None
    return next(
        (
            j for j in peer_relationships
            if isinstance(j, dict) and j.get("to") == name
            and is_exact_inverse_relationship(relationship, canonical_relationship_keys(
                relationship=j, source_fields=peer.get("fields"), target_fields=fields,
            ))
        ),
        None,
    )


def _repaired_target(target: str, *, names: set[str]) -> str:
    """``target`` respelled to the one dataset of ``names`` it reaches only by case, else unchanged."""
    if target in names:
        return target
    hits = [n for n in names if n.casefold() == target.casefold()]
    return hits[0] if len(hits) == 1 else target


def _with_repaired_targets(raw: Any, *, names: set[str]) -> Any:
    """A raw peer document's relationships as its pre-v23 target repair will read them."""
    relationships = raw.get("relationships") if isinstance(raw, dict) else None
    if not isinstance(relationships, list):
        return raw
    try:
        if int(raw.get("version", 1)) >= _RELATIONSHIP_TARGET_REPAIR_BELOW_VERSION:
            return raw
    except (TypeError, ValueError):  # a malformed version is reported at that document's own load
        return raw
    return {**raw, "relationships": [
        {**j, "to": _repaired_target(j["to"], names=names)}
        if isinstance(j, dict) and isinstance(j.get("to"), str) else j
        for j in relationships
    ]}


def _document_name(text: str) -> str:
    """The ``name`` an Ossie document's text declares; raises ``OssieDocumentInvalidError`` when it does not read."""
    try:
        data = parse_document_text(text)
    except UnreadableDocumentError as exc:
        raise OssieDocumentInvalidError(name=exc.name or "(unnamed)", reasons=exc.reasons) from exc
    name = data.get("name") if isinstance(data, dict) else None
    if not isinstance(name, str) or not name:
        raise ValueError("The semantic model's content declares no name; pass one")
    return name


def _checked_relationship_names(dataset: SlayerDataset) -> list[str]:
    """Names of ``dataset``'s named edges; raises on duplicates."""
    names = [j.name for j in dataset.relationships if j.name]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise ValueError(
            f"Dataset '{dataset.name}': duplicate relationship names {dupes}. Each "
            f"edge name incident to a dataset must be unique."
        )
    return names


def _check_edges_against_peers(
    *, dataset: SlayerDataset, peers: dict[str, SlayerDataset],
) -> None:
    """Reject edge-name reuse across incident edges and exact-inverse twins."""
    incident_to_self = {
        j.name for p in peers.values() for j in p.relationships
        if j.to == dataset.name and j.name
    }
    for relationship in dataset.relationships:
        target = peers.get(relationship.to)
        if relationship.name:
            _check_edge_name_free(
                dataset=dataset, relationship=relationship, target=target, peers=peers,
                incident_to_self=incident_to_self,
            )
        if target is not None:
            _check_not_exact_inverse(dataset=dataset, relationship=relationship, target=target)


def _check_edge_name_free(
    *, dataset: SlayerDataset, relationship: DatasetRelationship, target: SlayerDataset | None,
    peers: dict[str, SlayerDataset], incident_to_self: set,
) -> None:
    target_incident = set(incident_to_self)
    if target is not None:
        target_incident |= {j2.name for j2 in target.relationships if j2.name}
        target_incident |= {
            j3.name for p in peers.values() for j3 in p.relationships
            if j3.to == relationship.to and j3.name
        }
    if relationship.name in target_incident:
        raise ValueError(
            f"Dataset '{dataset.name}': relationship name '{relationship.name}' is "
            f"already used by another edge incident to "
            f"'{dataset.name}' or '{relationship.to}'."
        )


def _check_not_exact_inverse(
    *, dataset: SlayerDataset, relationship, target: SlayerDataset,
) -> None:
    raw = relationship.model_dump(mode="json")
    for j2 in target.relationships:
        if j2.to != dataset.name:
            continue
        if is_exact_inverse_relationship(raw, j2.model_dump(mode="json")):
            raise ValueError(
                f"Dataset '{dataset.name}': relationship to '{target.name}' is "
                f"the exact inverse of the edge already declared on "
                f"'{target.name}' — reverse traversal is automatic; "
                f"remove this declaration."
            )


def _check_list_hop_collisions(*, dataset: SlayerDataset, peers: dict[str, SlayerDataset]) -> None:
    """A list field ``L`` is the hop ``L`` to its elements, so no other hop from its dataset may share the name — checked
    on this dataset's list fields and on the peers its new edges reach (design D12)."""
    incident = [(j.name or j.to, j.to) for j in dataset.relationships] + [
        (j.name or p.name, p.name) for p in peers.values() for j in p.relationships if j.to == dataset.name
    ]
    for field in dataset.fields:
        hop = next((target for token, target in incident if token == field.name), None)
        if field.datatype is DataType.ARRAY and hop is not None:
            raise ValueError(
                f"Dataset '{dataset.name}': list field '{field.name}' has the name of its hop to '{hop}'; the list's "
                f"elements are reached as '{field.name}.value', so rename the field or name the edge."
            )
    for relationship in dataset.relationships:
        peer = peers.get(relationship.to)
        token = relationship.name or dataset.name
        field = peer.get_field(token) if peer is not None else None
        if field is not None and field.datatype is DataType.ARRAY:
            raise ValueError(
                f"Dataset '{dataset.name}': its relationship to '{relationship.to}' is the hop '{token}' from "
                f"'{relationship.to}', which collides with the list field '{relationship.to}.{token}'; "
                "name the edge differently."
            )


def check_relationship_target_spellings(
    dataset: SlayerDataset, *, names: Iterable[str], peers: dict[str, SlayerDataset],
) -> None:
    """Refuse a relationship of ``dataset`` whose target reaches a dataset of ``names`` (its datasource's) only by case or targets
    the spine, and a name of ``dataset`` that a relationship of ``peers`` reaches only by case."""
    declared = {*names, dataset.name}
    for relationship in dataset.relationships:
        if relationship.to not in declared:
            _check_relationship_target(dataset=dataset, relationship=relationship, declared=declared)
    for peer in sorted(peers.values(), key=lambda p: p.name):
        for relationship in peer.relationships:
            target = relationship.to
            if target not in declared and target.casefold() == dataset.name.casefold():
                raise RelationshipTargetCaseError(
                    dataset=peer.name, relationship=relationship.name, target=target, declared=dataset.name, saving=True,
                )


def _check_relationship_target(*, dataset: SlayerDataset, relationship: DatasetRelationship, declared: set[str]) -> None:
    """Refuse ``relationship``, whose target names no dataset of ``declared`` exactly, if it targets the spine or one by case."""
    target = relationship.to
    if is_spine_spelling(target):
        edge = f"relationship {relationship.name!r}" if relationship.name else f"the unnamed relationship to {target!r}"
        raise TimeSpineError(
            summary=f"Dataset {dataset.name!r}: {edge} targets the built-in time spine.",
            suggestion="Remove the relationship: the spine joins each dataset through its time axis, so a declared relationship "
            "to it is never needed.",
        )
    hits = sorted(n for n in declared if n.casefold() == target.casefold())
    if len(hits) > 1:
        raise AmbiguousReferenceError(target, hits, suggestion="Write the relationship target exactly as one of them.")
    if hits:
        raise RelationshipTargetCaseError(dataset=dataset.name, relationship=relationship.name, target=target, declared=hits[0])


def _warn_unnamed_parallel_edges(
    *, dataset: SlayerDataset, peers: dict[str, SlayerDataset],
) -> None:
    for peer_name in {j.to for j in dataset.relationships}:
        target = peers.get(peer_name)
        if target is None:
            continue
        edges = edges_between(source=dataset, target=target)
        unnamed = [e for e in edges if e.name is None]
        # An unnamed edge in a parallel set is unaddressable (bare token ambiguous).
        if len(edges) >= 2 and unnamed:
            warnings.warn(
                f"Dataset '{dataset.name}': {len(edges)} parallel edges connect "
                f"'{dataset.name}' and '{peer_name}' and {len(unnamed)} of "
                f"them are unnamed — the bare path token is ambiguous and "
                f"an unnamed edge has no token of its own. Name the edges "
                f"to make them addressable.",
                SlayerUnaddressableRelationshipWarning,
                stacklevel=2,
            )


def _write_dataset_sample(
    data: dict[str, Any],
    *,
    data_source: str,
    dataset_name: str,
    field_name: str,
    sampled: str | None,
    sampled_values: list[str] | None,
    distinct_count: int | None,
) -> None:
    """Write a field's sample keys into stored dataset dict ``data`` in place (``None`` pops a key); shared by every
    backend's ``update_field_sampled``."""
    version = data.get("version")
    fields_key = keys_for(entity="SlayerModel", version=version if isinstance(version, int) else 1).fields
    col = next((c for c in data.get(fields_key) or [] if isinstance(c, dict) and c.get("name") == field_name), None)
    if col is None:
        raise ValueError(
            f"update_field_sampled: field {field_name!r} not found "
            f"on dataset {dataset_name!r} in datasource {data_source!r}."
        )
    for key, value in (("sampled", sampled), ("sampled_values", sampled_values), ("distinct_count", distinct_count)):
        if value is None:
            col.pop(key, None)
        else:
            col[key] = value


#: The versions below which a stored document's custom-granularity calls are bucket calls.
_CUSTOM_BUCKET_CALLS_BELOW = {"SlayerModel": 20, "SlayerQuery": 11, "Memory": 9}


def _raw_values(value: Any) -> Any:
    """``value`` with every nested model turned into its raw field values, runtime-only fields included."""
    if isinstance(value, BaseModel):
        return {name: _raw_values(value.__dict__.get(name)) for name in type(value).model_fields}
    if isinstance(value, list):
        return [_raw_values(v) for v in value]
    if isinstance(value, tuple):
        return tuple(_raw_values(v) for v in value)
    if isinstance(value, dict):
        return {k: _raw_values(v) for k, v in value.items()}
    return value


def _pairs(held: Any, rebuilt: Any) -> list[tuple[Any, Any]]:
    """The (held, rebuilt) values one level down: list items, dict entries, or model fields (a dict may rebuild as one)."""
    if isinstance(rebuilt, BaseModel) and isinstance(held, (BaseModel, dict)):
        values = held.__dict__ if isinstance(held, BaseModel) else held
        return [(values.get(n), rebuilt.__dict__.get(n)) for n in type(rebuilt).model_fields if n in values]
    if isinstance(held, (list, tuple)) and isinstance(rebuilt, (list, tuple)):
        return list(zip(held, rebuilt))
    if isinstance(held, dict) and isinstance(rebuilt, dict):
        return [(held[k], rebuilt[k]) for k in held.keys() & rebuilt.keys()]
    return []


def _wrong_class(held: Any, rebuilt: Any) -> bool:
    """Whether ``held`` holds a model, directly or below plain values, whose class its rebuild does not give."""
    if isinstance(held, BaseModel):
        return isinstance(rebuilt, BaseModel) and type(held) is not type(rebuilt)  # a model where none is declared passes
    return any(_wrong_class(h, r) for h, r in _pairs(held, rebuilt))


def _check_same_classes(held: Any, rebuilt: Any) -> None:
    """Refuse a model in ``held`` whose class differs from the one its place declares (as ``rebuilt`` holds)."""
    if isinstance(held, BaseModel) and isinstance(rebuilt, BaseModel):
        cls = type(rebuilt)
        values = {name: held.__dict__.get(name) for name in cls.model_fields}
        if any(_wrong_class(h, r) for h, r in _pairs(held, rebuilt)):
            cls.model_validate(values)  # construction's refusal of the held objects
            raise TypeError(f"{cls.__name__} holds a model of another class than it declares")
    for h, r in _pairs(held, rebuilt):
        _check_same_classes(h, r)


def check_whole(obj: SlayerDataset | DatasourceConfig) -> None:
    """Refuse ``obj`` unless rebuilding it from its raw values passes every check construction applies."""
    _check_same_classes(obj, type(obj).model_validate(_raw_values(obj)))


def with_canonical_spellings(dataset: SlayerDataset) -> tuple[SlayerDataset, list[DeprecatedSpellingWarning]]:
    """``dataset`` with each deprecated spelling in its Mode-B texts replaced by its twin, and one warning per spelling."""
    found: dict[str, LegacySpan] = {}
    dumped = dataset.model_dump(mode="json", exclude_none=True)
    rewritten = rewrite_dataset_doc(dumped, lambda text: canonical_spellings(text, found=found), keys=CURRENT_KEYS)
    if not found:
        return dataset, []
    return SlayerDataset.model_validate(rewritten), emit_deprecations(found)


def with_portable_sql(dataset: SlayerDataset) -> SlayerDataset:
    """``dataset`` with each field and metric expression's portable text in the canonical writer's spelling."""
    fields = [f.model_copy(update={"expression": portable_expression(f.expression)}) if f.expression is not None else f
              for f in dataset.fields]
    metrics = [m.model_copy(update={"expression": portable_expression(m.expression)}) for m in dataset.metrics]
    if [f.expression for f in fields] == [f.expression for f in dataset.fields] and \
            [m.expression for m in metrics] == [m.expression for m in dataset.metrics]:
        return dataset
    return dataset.model_copy(update={"fields": fields, "metrics": metrics})


def warn_library_shadows(dataset: SlayerDataset) -> None:
    """One warning per aggregation of ``dataset`` that shadows a library function."""
    for agg in dataset.aggregations:
        if shadows_library_function(agg):
            warnings.warn(SlayerLibraryNameShadowWarning(LibraryNameShadowWarning(
                dataset=dataset.name, aggregation=agg.name, function=agg.name,
            )), stacklevel=outside_stacklevel())


class GatedFiles(BaseModel):
    """The files a datasource's gated document upgrades wrote: its label copy, then its held ``ARRAY_AGG``
    readings."""

    labels: list[str] = []
    collects: list[str] = []


def stamped_datasource(raw: dict[str, Any], *, version: int) -> dict[str, Any]:
    """A stored datasource config upgraded and stamped ``version`` (never below its stored one)."""
    stored = raw.get("version")
    with collecting_rewrites():
        datasource = DatasourceConfig.model_validate(renamed_datasource(copy.deepcopy(raw)))
    return {**without_none(datasource.model_dump(mode="json")),
            "version": max(version, stored if isinstance(stored, int) else 1)}


def without_none(value: Any) -> Any:
    """``value`` with every ``None`` mapping entry dropped, recursively: an unset field is never persisted."""
    if isinstance(value, dict):
        return {k: without_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [without_none(v) for v in value]
    return value


_SQLITE_SUFFIXES = (".db", ".sqlite", ".sqlite3")


def _sqlite_uri_path(remainder: str) -> str:
    """The file a ``sqlite://`` URI names: ``///abs`` is ``/abs``, ``//rel`` is ``rel``."""
    return remainder if remainder.startswith("/") else remainder.lstrip("/")


def storage_base_dir(path: str) -> str:
    """The on-disk directory for a storage path or URI, where callers colocate auxiliary files: a SQLite file's parent,
    a YAML directory, or ``.`` for a registered scheme with no local directory."""
    if "://" in path:
        scheme, _, remainder = path.partition("://")
        scheme = scheme.lower()
        if scheme == "yaml":
            return remainder
        if scheme == "sqlite":
            return os.path.dirname(_sqlite_uri_path(remainder)) or "."
        return "."
    if path.endswith(_SQLITE_SUFFIXES):
        return os.path.dirname(path) or "."
    return path


def default_storage_path() -> str:
    """Default storage dir: $SLAYER_STORAGE, else the platform data dir (XDG on Linux, Application Support on macOS, LOCALAPPDATA on Windows)."""
    current = os.environ.get("SLAYER_STORAGE")
    if current:
        return current
    if os.name == "nt":
        base = Path(os.getenv("LOCALAPPDATA", Path.home() / "AppData" / "Local"))
    elif sys.platform == "darwin":
        base = Path.home() / "Library" / "Application Support"
    else:
        base = Path(os.getenv("XDG_DATA_HOME", Path.home() / ".local" / "share"))

    return str(base / "slayer")


_PATH_COMPONENT_DISALLOWED = ("/", "\\", "\x00", ".")


def _live_member(dataset: SlayerDataset, *, name: str) -> tuple[str, str | None] | None:
    """The kind and description of ``dataset``'s field, metric or aggregation ``name``."""
    for kind, member in (("field", dataset.get_field(name)), ("metric", dataset.get_metric(name)),
                         ("aggregation", dataset.get_aggregation(name))):
        if member is not None:
            return kind, member.description
    return None


def _entity_matches_cascade(
    *, entry: str, canonical_id: str, is_memory_ref: bool,
) -> bool:
    """Cascade match: ``memory:<id>`` refs exact-only; ``<ds>[.<dataset>[.<leaf>]]`` refs exact or strict dotted descendant."""
    if is_memory_ref:
        return entry == canonical_id
    if entry == canonical_id:
        return True
    return entry.startswith(f"{canonical_id}.")


def _fs_equivalence_key(value: str) -> str:
    """Key under which two ids collide on a case-insensitive filesystem."""
    return value.casefold()


def _find_case_colliding_id(
    candidate: str, existing: Iterable[str],
) -> str | None:
    """An existing id that casefold-equals ``candidate`` but is spelled differently, else ``None`` (exact matches are upserts, never collisions)."""
    key = _fs_equivalence_key(candidate)
    for entry in existing:
        if entry != candidate and _fs_equivalence_key(entry) == key:
            return entry
    return None


DATASOURCE_NAME = "datasource name"
SEMANTIC_MODEL_NAME = "semantic model name"


def _validate_path_component(value: str, *, kind: str) -> None:
    """Reject a user-supplied path component that could traverse the storage tree
    or cross the canonical-id namespace: empty/whitespace, ``..``, path separators,
    NULs, and ``.`` (the id delimiter — ``prod.db`` as a datasource name would let
    ``delete_datasource('prod')`` nuke ``prod.db.*``). Guards the raw-string
    read/delete paths that bypass Pydantic."""
    if not isinstance(value, str) or not value or not value.strip():
        raise ValueError(
            f"Invalid {kind} {value!r}: must be a non-empty string."
        )
    if value.strip() != value:
        raise ValueError(
            f"Invalid {kind} {value!r}: leading/trailing whitespace is not allowed."
        )
    if value == ".." or value.startswith("..") or "/.." in value or "\\.." in value:
        raise ValueError(
            f"Invalid {kind} {value!r}: path traversal sequences are not allowed."
        )
    for ch in _PATH_COMPONENT_DISALLOWED:
        if ch in value:
            raise ValueError(
                f"Invalid {kind} {value!r}: must not contain {ch!r}."
            )


def _metric_reads(text: str, *, dataset: SlayerDataset, names: list[str]) -> set[str]:
    """The metrics of ``dataset`` (named ``names``) that metric ``text`` reads, each matched as a reference matches."""
    out: set[str] = set()
    for parts, quoted in text_references(text):
        own = len(parts) == 2 and match_name(name=parts[0], declared=[dataset.name], quoted=quoted[0]) is not None
        if len(parts) == 1 or own:
            try:
                found = match_name(name=parts[-1], declared=names, quoted=quoted[-1])
            except AmbiguousReferenceError:
                continue
            if found is not None:
                out.add(found)
    return out


def _validate_entity_name(value: str, *, kind: str) -> None:
    """Reject a raw entity name a lookup could not have stored: empty, a NUL, or a path traversal sequence."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"Invalid {kind} {value!r}: must be a non-empty string.")
    if "\x00" in value or value.startswith("..") or "/.." in value or "\\.." in value:
        raise ValueError(f"Invalid {kind} {value!r}: path traversal sequences and NUL bytes are not allowed.")


def _refuse_metric_cycles(dataset: SlayerDataset) -> None:
    """A dataset metric reading itself through its siblings fails the save."""
    names = [m.name for m in dataset.metrics if m.name]
    metric_cycle({m.name: _metric_reads(m.text, dataset=dataset, names=names) - {m.name}
                  for m in dataset.metrics if m.name and m.text})


def _refuse_colon_metrics(dataset: SlayerDataset) -> None:
    """A metric expression in a removed colon spelling fails the save; other parse errors surface at binding."""
    for metric in dataset.metrics:
        try:
            parse_expr(metric.text)
        except ColonSpellingError:
            raise
        except Exception:  # noqa: BLE001, S112 — reported when a query binds it
            continue


def check_enforced_keys(dataset: SlayerDataset) -> None:
    """Every enforced key is a declared key of a table-backed dataset."""
    declared = [sorted(k) for k in dataset.key_sets]
    for key in dataset.enforced_keys:
        if dataset.source_table() is None:
            raise EnforcedKeyError(dataset=dataset.name, key=key,
                                   reason="is recorded on a dataset not backed by a table (a source query or stages)")
        if sorted(key) not in declared:
            raise EnforcedKeyError(dataset=dataset.name, key=key,
                                   reason="is not a declared key (its primary key or one of its unique keys)")
        computed = [name for name in key if not (field := dataset.get_field(name)) or not field.is_base]
        if computed:
            raise EnforcedKeyError(dataset=dataset.name, key=key,
                                   reason=f"names fields that are not base columns: {computed}")


def check_enforced_not_null(dataset: SlayerDataset) -> None:
    """Every ``enforced_not_null`` entry names, once, a unique-key member's unfiltered base column of a table-backed
    dataset."""
    members = {n for k in dataset.unique_keys for n in k}
    seen: set[str] = set()
    for name in dataset.enforced_not_null:
        if dataset.source_table() is None:
            raise EnforcedNotNullError(dataset=dataset.name, field=name,
                                       reason="is recorded on a dataset not backed by a table (a source query or stages)")
        if name in seen:
            raise EnforcedNotNullError(dataset=dataset.name, field=name, reason="is named twice")
        seen.add(name)
        if name not in members:
            raise EnforcedNotNullError(dataset=dataset.name, field=name, reason="is not a member of a unique key")
        field = dataset.get_field(name, exact=True)
        if field is None or not field.is_base:
            raise EnforcedNotNullError(dataset=dataset.name, field=name, reason="is not a base column")
        if field.filter is not None:
            raise EnforcedNotNullError(dataset=dataset.name, field=name,
                                       reason="has a filter, which reads NULL on the rows it excludes")


def _repointed_key_field(*, old: DatasetField | None, new: DatasetField | None) -> bool:
    """A stored base key field that is no longer a base column, or reads a different one."""
    if old is None or new is None or not old.is_base:
        return False
    return not new.is_base or new.physical_name != old.physical_name


def _catalog_entity(canonical: str) -> bool:
    """Whether ``canonical`` is a prefixed id the store does not hold (``help:<topic>``): not ``memory:``, not dotted."""
    head = canonical.partition(".")[0]
    return ":" in head and not canonical.startswith(_MEMORY_PREFIX)


def _with_document_index(dataset: SlayerDataset, *, stored: SlayerDataset | None) -> SlayerDataset:
    """``dataset`` keeping ``stored``'s document index when it was given none, checked by ``checked_document_index``."""
    if "document_index" not in dataset.model_fields_set and stored is not None and stored.document_index is not None:
        dataset = dataset.model_copy(update={"document_index": stored.document_index})
    return checked_document_index(dataset)


def _without_repointed_enforced_keys(dataset: SlayerDataset, *, stored: SlayerDataset | None) -> SlayerDataset:
    """``dataset`` without the enforced keys and enforced non-null entries a changed source, or a re-pointed field,
    leaves describing ``stored``; and without the non-null entries of fields it gives a filter."""
    if not (dataset.enforced_keys or dataset.enforced_not_null) or stored is None:
        return dataset
    if (stored.ossie_source(), stored.source_queries) != (dataset.ossie_source(), dataset.source_queries):
        return dataset.model_copy(update={"enforced_keys": [], "enforced_not_null": []})

    def repointed(name: str) -> bool:
        return _repointed_key_field(old=stored.get_field(name), new=dataset.get_field(name))

    def filtered(name: str) -> bool:
        old, new = stored.get_field(name), dataset.get_field(name)
        return old is not None and new is not None and old.filter is None and new.filter is not None

    keys = [key for key in dataset.enforced_keys if not any(repointed(name) for name in key)]
    not_null = [name for name in dataset.enforced_not_null if not repointed(name) and not filtered(name)]
    if (keys, not_null) == (dataset.enforced_keys, dataset.enforced_not_null):
        return dataset
    return dataset.model_copy(update={"enforced_keys": keys, "enforced_not_null": not_null})


#: The 1.x methods and hooks a custom backend may still override, by their 2.0 names.
HOOK_RENAMES = {
    "get_model": "get_dataset", "save_model": "save_dataset", "delete_model": "delete_dataset",
    "list_models": "list_datasets", "get_model_or_builtin": "get_dataset_or_builtin",
    "resolve_model_identity": "resolve_dataset_identity", "load_models": "load_datasets",
    "builtin_models": "builtin_datasets", "update_column_sampled": "update_field_sampled",
    "_save_model_impl": "_save_dataset_impl", "_list_all_model_identities": "_list_all_dataset_identities",
    "_delete_model_row": "_delete_dataset_row",
}
#: A 1.x override's keywords, by the 2.0 name (new → old).
HOOK_ARGUMENTS = {
    "save_dataset": {"dataset": "model"}, "_save_dataset_impl": {"dataset": "model"},
    "update_field_sampled": {"dataset_name": "model_name", "field_name": "column_name"},
}


def _documents_first(get: Callable[..., Any]) -> Callable[..., Any]:
    """``get_dataset`` answering a document dataset first, then the backend's own."""

    @functools.wraps(get)
    async def get_dataset(self: StorageBackend, name: str, data_source: str | None = None) -> SlayerDataset | None:
        if not _STANDALONE_ONLY.get() and self._supports_semantic_models():
            found = await self._document_dataset(name, data_source=data_source)
            if found is not None:
                return found
        legacy = await get(self, name, data_source=data_source)
        if legacy is not None and self._supports_stored_format():
            self._warn_upgrade_needed(StoredUpgradeNeededWarning(document_kind="dataset", data_source=legacy.data_source,
                                                                 name=legacy.name))
        return legacy

    setattr(get_dataset, "__documents__", True)
    return get_dataset


def _with_document_identities(identities: Callable[..., Any]) -> Callable[..., Any]:
    """``_list_all_dataset_identities`` listing every loadable document dataset too."""

    @functools.wraps(identities)
    async def listed(self: StorageBackend) -> list[tuple[str, str]]:
        own = await identities(self)
        if _STANDALONE_ONLY.get() or not self._supports_semantic_models():
            return own
        out, seen = list(own), set(own)
        for ds in sorted({d for d, _ in await self._list_semantic_model_identities()}):
            for dataset in (await self._document_index(ds)).datasets.values():
                if (ds, dataset.name) not in seen:
                    seen.add((ds, dataset.name))
                    out.append((ds, dataset.name))
        return out

    setattr(listed, "__documents__", True)
    return listed


def _sampled_into_documents(update: Callable[..., Any]) -> Callable[..., Any]:
    """``update_field_sampled`` patching the owning document of a document dataset."""

    @functools.wraps(update)
    async def update_field_sampled(self: StorageBackend, *, data_source: str, dataset_name: str, field_name: str,
                                   sampled: str | None, sampled_values: list[str] | None,
                                   distinct_count: int | None) -> None:
        owner = None if _STANDALONE_ONLY.get() else await self._owner_of(dataset_name, data_source=data_source)
        if owner is None:
            await update(self, data_source=data_source, dataset_name=dataset_name, field_name=field_name,
                         sampled=sampled, sampled_values=sampled_values, distinct_count=distinct_count)
            return

        def sample(old: SlayerDataset | None) -> SlayerDataset:
            if old is None or old.get_field(field_name) is None:
                raise ValueError(f"Field {field_name!r} of dataset {dataset_name!r} not found")
            values = {"sampled": sampled, "sampled_values": sampled_values, "distinct_count": distinct_count}
            return old.model_copy(update={"fields": [f.model_copy(update=values) if f.name == field_name else f
                                                     for f in old.fields]})

        await self._write_document_dataset(data_source=data_source, document=owner, name=dataset_name, mutate=sample)

    setattr(update_field_sampled, "__documents__", True)
    return update_field_sampled


def _handed_out(dataset: SlayerDataset) -> SlayerDataset:
    """A copy of a document dataset remembering the form it was read as, the base its save merges from."""
    out = dataset.model_copy(deep=True)
    out._read_as = dataset  # shared and only ever read
    return out


def _resolved_documents(folder: Folder, layout: Layout) -> tuple[list[tuple[str, dict[str, Any]]],
                                                                 list[StoredDocumentLoadError]]:
    """Each model of ``folder`` as its resolved document, or why it does not load."""
    data_source = folder.data_source
    documents: list[tuple[str, dict[str, Any]]] = []
    failures: list[StoredDocumentLoadError] = []
    for name, file in layout.models.items():
        cause: Exception
        files = layout.clashes.get(name, [file])
        if name in layout.clashes:
            cause = ValueError(f"the files {files} all declare the semantic model {name!r}")
        else:
            try:
                documents.append((name, shared_model(folder, file).document))
                continue
            except ModelResolutionError as exc:
                cause = exc
        failures.append(StoredDocumentLoadError(kind="semantic_model", name=name, data_source=data_source, cause=cause,
                                                datasets=files_datasets(folder, files)))
    failures += [StoredDocumentLoadError(kind="semantic_model", name=name, data_source=data_source,
                                         cause=UnreadableDocumentError(reasons=[reason], name=name))
                 for name, reason in layout.unreadable.items()]
    return documents, failures


def _valid_edited_document(doc: dict[str, Any], *, name: str, reader: str, **edits: Any) -> dict[str, Any]:
    """``doc`` with ``edits`` applied (see ``edited_document``); ``OssieDocumentInvalidError`` when not Ossie-valid.
    Unedited parts may keep an older stored form, which every load upgrades (``reader``: the datasource's dialect)."""
    out = edited_document(doc, **edits)
    reasons = ossie_validity_errors(upgraded_document(out, reader=reader))
    if reasons:
        raise OssieDocumentInvalidError(name=name, reasons=reasons)
    return out


def _adopt_standalone(index: DocumentIndex, *, standalone: Sequence[str], data_source: str) -> None:
    """Make each 2.0 standalone dataset no document declares a member of the datasource model."""
    for name in standalone:
        if name not in index.owners and name not in index.quarantined:
            index.owners[name] = data_source
            index.members[name] = data_source
            index.legacy.add(name)


def _write_base(*, old: SlayerDataset | None, new: SlayerDataset | None) -> SlayerDataset | None:
    """The form a dataset was read as is its base only where it is stored: a copy saved elsewhere is new there."""
    if old is not None and new is not None and new._read_as is not None:
        return new._read_as
    return old


class _DatasetPatch:
    """Model ``document``'s content with dataset ``name`` made ``mutate(current)`` (``None`` removes it)."""

    def __init__(self, *, document: str, name: str, mutate: Callable[[SlayerDataset | None], SlayerDataset | None],
                 legacy_old: SlayerDataset | None, reader: str, core: bool, dialect_known: bool,
                 admit: Callable[[SlayerDataset], Admission] | None, moved: set[str], exact: bool) -> None:
        self.document = document
        self.name = name
        self.mutate = mutate
        self.legacy_old = legacy_old
        self.reader = reader
        self.core = core
        self.dialect_known = dialect_known
        self.admit = admit
        self.moved = moved
        self.exact = exact
        #: The datasource's dataset names, as stored (set by a folder write).
        self.known: Sequence[str] = ()
        #: A write planned twice (its own document alone, then the whole workspace) warns and admits once.
        self._warned = False
        self._admitted: tuple[SlayerDataset, Admission] | None = None

    def _admission(self, new: SlayerDataset) -> Admission | None:
        if self.admit is None:
            return None
        if self._admitted is None or self._admitted[0] is not new:
            self._admitted = (new, self.admit(new))
        return self._admitted[1]

    def _current(self, current: list[SlayerDataset]) -> SlayerDataset | None:
        if self.exact:
            return next((d for d in current if d.name == self.name), None)
        folded = self.name.casefold()
        return next((d for d in current if d.name.casefold() == folded), None)

    def __call__(self, doc: dict[str, Any], current: list[SlayerDataset]) -> dict[str, Any]:
        old = self._current(current)
        new = self.mutate(old if old is not None else self.legacy_old)  # a 2.0 dataset's write is its first as a member
        if new is None:
            out = without_dataset(doc, name=self.name, reader=self.reader)
        else:
            base = _write_base(old=old, new=new)
            out = with_dataset(doc, old=with_canonical_spellings(base)[0] if base is not None else None, new=new,
                               reader=self.reader, core=self.core, dialect_known=self.dialect_known,
                               admission=self._admission(new), known=self.known, warn=not self._warned)
            self._warned = True
        out = with_metrics_in_slayer(out, names=self.moved)
        # Unedited parts may keep an older stored form, which every load upgrades.
        upgraded = upgraded_document(out, reader=self.reader)
        if out["datasets"] and validity_errors(upgraded):
            raise OssieDocumentInvalidError(name=self.document, reasons=ossie_validity_errors(upgraded))
        return out




async def _loaded_datasets(storage: "StorageBackend", *, data_source: str | None, exclude: str | None,
                           shared: bool) -> Loaded[SlayerDataset]:
    """``load_datasets``; ``shared``: document datasets not copied, never to be changed."""
    sem = asyncio.Semaphore(_DATASET_LOAD_CONCURRENCY)

    async def _load(ds: str, name: str) -> SlayerDataset | StoredDocumentLoadError | None:
        async with sem:
            try:
                return await storage.get_dataset(name, data_source=ds)
            except StoredDocumentLoadError as exc:
                return exc

    indexes = {ds: await storage._document_index(ds) for ds in await storage._document_data_sources()
               if data_source is None or ds == data_source}
    token = _RAW_PASS.set({}) if _RAW_PASS.get() is None else None
    try:
        with one_upgrade_pass():
            loaded = await asyncio.gather(*(
                _load(ds, name) for ds, name in await storage._standalone_identities()
                if (data_source is None or ds == data_source) and name != exclude
                and (ds not in indexes or name not in indexes[ds].quarantined)
            ))
    finally:
        if token is not None:
            _RAW_PASS.reset(token)
    for index in indexes.values():
        loaded += [d if shared else _handed_out(d) for d in index.datasets.values() if d.name != exclude]
        loaded += index.failures
    return (
        [m for m in loaded if isinstance(m, SlayerDataset)],
        [e for e in loaded if isinstance(e, StoredDocumentLoadError)],
    )


#: How many times a bulk save is planned again when another writer changed the folder meanwhile.
_BATCH_TRIES = 3
#: The once-per-instance warnings a bulk save attempt marked as shown, while it plans: forgotten when it is discarded.
_ATTEMPT_MARKS: ContextVar[list[tuple[str, Any]] | None] = ContextVar("_ATTEMPT_MARKS", default=None)
#: The filters in force here: this context's under Python 3.14's context-aware warnings, else the module's.
_active_filters: Callable[[], Sequence[Any]] = getattr(warnings, "_get_filters", lambda: warnings.filters)


def _mark_shown(owner: Any, attr: str, key: Any) -> bool:
    """Mark the once-per-instance warning ``key`` in ``owner.<attr>`` as shown; ``False`` when it already was."""
    shown = getattr(owner, attr, None)
    if shown is None:
        shown = set()
        setattr(owner, attr, shown)
    if key in shown:
        return False
    shown.add(key)
    attempt = _ATTEMPT_MARKS.get()
    if attempt is not None:
        attempt.append((attr, key))
    return True


class DatasetSaveFailure(BaseModel):
    """A dataset a bulk save did not save, and why."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    data_source: str
    error: Exception


def _hold_back_warnings() -> None:
    """Inside ``catch_warnings(record=True)``: record each warning the caller's filters show, raising those they make
    errors and dropping those they ignore."""
    outer = list(_active_filters())
    warnings.resetwarnings()
    for action, message, category, module, lineno in outer:
        warnings.filterwarnings(action if action in ("error", "ignore") else "always",
                                message=_filter_pattern(message, message=True), category=category,  # type: ignore[arg-type]
                                module=_filter_pattern(module, message=False), lineno=lineno, append=True)
    warnings.simplefilter("always", append=True)


def _filter_pattern(spec: Any, *, message: bool) -> str:
    """A filter entry's message or module as ``filterwarnings`` takes it; a plain string there matches exactly."""
    if spec is None:
        return ""
    if isinstance(spec, str):
        exact = re.escape(spec) + r"\Z"
        return f"(?-i:{exact})" if message else exact
    return spec.pattern


def _reported(outcomes: list[tuple[SlayerDataset, Exception | None, list[warnings.WarningMessage]]], *,
              data_source: str) -> list[DatasetSaveFailure]:
    """A written batch's held-back warnings raised in order, and its failures."""
    out: list[DatasetSaveFailure] = []
    for dataset, error, caught in outcomes:
        for w in caught:
            warnings.warn_explicit(w.message, w.category, w.filename, w.lineno, source=w.source)
        if error is not None:
            out.append(DatasetSaveFailure(name=dataset.name, data_source=data_source, error=error))
    return out


_DOCUMENT_WRAPPERS = {"get_dataset": _documents_first, "_list_all_dataset_identities": _with_document_identities,
                      "update_field_sampled": _sampled_into_documents}

#: Every operation that writes the store: its public writes, then the write hooks every write reaches.
WRITE_OPERATIONS = (
    "save_dataset", "save_datasets", "delete_dataset", "save_dataset_extensions", "save_datasource",
    "delete_datasource", "set_datasource_priority", "update_field_sampled", "save_semantic_model_text",
    "create_semantic_model", "adopt_semantic_model", "store_split_model", "store_upgraded_model",
    "edit_semantic_model", "delete_semantic_model", "save_ontology_text", "edit_ontology", "delete_ontology",
    "save_ontology_mapping_text", "edit_ontology_mapping", "delete_ontology_mapping", "save_memory", "delete_memory",
    "strip_dangling_entities_from_memories", "save_embedding", "save_embeddings", "delete_embeddings_for_canonical",
    "replace_embeddings",
    "_save_dataset_impl", "_delete_dataset_row", "_save_datasource_impl", "_delete_datasource_row",
    "_set_datasource_priority_raw", "_save_memory_row", "_delete_memory_row", "_next_memory_seq",
    "_save_semantic_model_text_impl", "_delete_semantic_model_row", "_patch_semantic_model_text",
    "_save_ontology_text_impl", "_delete_ontology_row", "_save_ontology_mapping_text_impl",
    "_delete_ontology_mapping_row", "_write_folder", "_complete_pending", "_write_raw_dataset_dict",
    "_write_raw_datasource_dict", "_write_raw_memory_dict", "_write_raw_if_unchanged",
    "_write_ontology_text_if_unchanged",
)
#: The pre-2.0 names of write operations, which a 1.x override still binds.
_LEGACY_WRITE_OPERATIONS = tuple(old for old, new in HOOK_RENAMES.items() if new in WRITE_OPERATIONS)


def _refused_when_read_only(write: Callable[..., Any]) -> Callable[..., Any]:
    """``write`` raising ``ReadOnlyStorageError`` before it runs while its store is opened read-only."""

    @functools.wraps(write)
    async def guarded(self: StorageBackend, *args: Any, **kwargs: Any) -> Any:
        store = self.opened_read_only()
        if store is not None:
            raise ReadOnlyStorageError(store)
        return await write(self, *args, **kwargs)

    setattr(guarded, "__write_guard__", True)
    return guarded


def _guard_writes(cls: type) -> None:
    for name in (*WRITE_OPERATIONS, *_LEGACY_WRITE_OPERATIONS):
        found = getattr(cls, name, None)
        if found is not None and not getattr(found, "__write_guard__", False):
            setattr(cls, name, _refused_when_read_only(found))


class StorageBackend(ABC):
    """Abstract async storage backend keyed by ``(data_source, name)``. Concrete backends implement the composite-key CRUD; this class supplies shared validation and the priority-aware bare-name resolver."""

    #: True on filename-backed backends (YAML): saves reject ids differing only
    #: by case (they alias on case-insensitive filesystems). Wrappers copy it.
    _ids_collide_as_filenames = False
    _instance_identity: str | None = None
    #: A wrapper whose dataset reads already see its inner store's documents.
    _delegates_documents = False
    #: The store's name while it is opened read-only.
    _opened_read_only: str | None = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        bridge_renamed_hooks(cls, HOOK_RENAMES, arguments=HOOK_ARGUMENTS)
        if not cls.__dict__.get("_delegates_documents", False):
            for attr, wrap in _DOCUMENT_WRAPPERS.items():
                own = cls.__dict__.get(attr)
                if own is not None and not getattr(own, "__documents__", False):
                    setattr(cls, attr, wrap(own))
        _guard_writes(cls)

    def opened_read_only(self) -> str | None:
        """The store's name while it is opened read-only, else ``None``."""
        return self._opened_read_only

    @method_twin("get_dataset")
    @deprecated("get_model is deprecated; use get_dataset", category=None)
    async def get_model(self, name: str, data_source: str | None = None) -> SlayerDataset | None: ...

    @method_twin("save_dataset", arguments={"model": "dataset"})
    @deprecated("save_model is deprecated; use save_dataset", category=None)
    async def save_model(
        self, dataset: SlayerDataset, *, _validate: bool = True, failures: DocumentLoadFailures | None = None,
    ) -> None: ...

    @method_twin("delete_dataset")
    @deprecated("delete_model is deprecated; use delete_dataset", category=None)
    async def delete_model(self, name: str, data_source: str | None = None) -> bool: ...

    @method_twin("list_datasets")
    @deprecated("list_models is deprecated; use list_datasets", category=None)
    async def list_models(self, data_source: str | None = None) -> list[str]: ...

    @method_twin("resolve_dataset_identity")
    @deprecated("resolve_model_identity is deprecated; use resolve_dataset_identity", category=None)
    async def resolve_model_identity(
        self, name: str, *, prefer_data_source: str | None = None,
    ) -> tuple[str, str] | None: ...

    @method_twin("get_dataset_or_builtin")
    @deprecated("get_model_or_builtin is deprecated; use get_dataset_or_builtin", category=None)
    async def get_model_or_builtin(self, name: str, data_source: str | None = None) -> SlayerDataset | None: ...

    @method_twin("load_datasets")
    @deprecated("load_models is deprecated; use load_datasets", category=None)
    async def load_models(
        self, *, data_source: str | None = None, exclude: str | None = None,
    ) -> Loaded[SlayerDataset]: ...

    @method_twin("builtin_datasets")
    @deprecated("builtin_models is deprecated; use builtin_datasets", category=None)
    async def builtin_models(
        self, data_source: str, *, detailed: bool = False, failures: DocumentLoadFailures | None = None,
    ) -> list[SlayerDataset]: ...

    @method_twin("update_field_sampled", arguments={"model_name": "dataset_name", "column_name": "field_name"})
    @deprecated("update_column_sampled is deprecated; use update_field_sampled", category=None)
    async def update_column_sampled(
        self, *, data_source: str, dataset_name: str, field_name: str, sampled: str | None,
        sampled_values: list[str] | None, distinct_count: int | None,
    ) -> None: ...

    # ---- dataset CRUD (composite key) --------------------------------------

    async def save_dataset(
        self, dataset: SlayerDataset, *, _validate: bool = True, failures: DocumentLoadFailures | None = None,
    ) -> None:
        """Persist a dataset after ``validate_for_save`` (skipped by ``_validate=False``, migration write-back only), each
        deprecated Mode-B spelling stored as its twin and a deprecated field ``sql`` as its datasource's entry. Backends
        must NOT override this."""
        with one_upgrade_pass():  # every read of the save precedes its write: a peer is upgraded once per save
            await self._save_dataset(dataset, validate=_validate, failures=failures)

    async def _save_dataset(self, dataset: SlayerDataset, *, validate: bool,
                            failures: DocumentLoadFailures | None) -> None:
        if validate:
            dataset = await self._validated_for_save(dataset, failures=failures)
        saved = dataset
        broken = await self._guard_dependents(change=f"Saving dataset {dataset.name!r}", data_source=dataset.data_source,
                                              changed=lambda scope: scope.with_dataset(saved.name, saved))
        owner = await self._owner_of(dataset.name, data_source=dataset.data_source)
        if self._supports_stored_format():
            named = dataset.semantic_model
            if named is not None and named != dataset.data_source and named in await self.list_datasources() and (
                    dataset.data_source, named) not in await self.list_semantic_models(dataset.data_source):
                named = None  # another datasource's datasource model: a copy joins its own datasource's
            await self._write_document_dataset(data_source=dataset.data_source,
                                               document=owner or named or dataset.data_source,
                                               name=dataset.name, mutate=lambda _old: dataset, broken=broken)
            self._forget_raw(data_source=dataset.data_source, name=dataset.name)
            return
        moving = owner is None and dataset.semantic_model is not None
        owner = owner or dataset.semantic_model
        if owner is None:
            await self._save_dataset_impl(dataset)
        else:
            await self._write_document_dataset(data_source=dataset.data_source, document=owner, name=dataset.name,
                                               mutate=lambda _old: dataset, broken=broken)
            if moving:
                await self._delete_dataset_row(data_source=dataset.data_source, name=dataset.name)
        self._forget_raw(data_source=dataset.data_source, name=dataset.name)

    async def save_datasets(self, datasets: Sequence[SlayerDataset], *, failures: DocumentLoadFailures | None = None,
                            stop_at_first_failure: bool = False) -> list[DatasetSaveFailure]:
        """Save each dataset with ``save_dataset`` in turn, reporting each that fails; with ``stop_at_first_failure``,
        the rest are neither validated nor saved."""
        return await self._save_in_turn(datasets, failures=failures, stop=stop_at_first_failure)

    async def _save_in_turn(self, datasets: Sequence[SlayerDataset], *, failures: DocumentLoadFailures | None,
                            stop: bool) -> list[DatasetSaveFailure]:
        out: list[DatasetSaveFailure] = []
        for dataset in members_first(datasets):
            # Each dataset's failure is reported, the rest saved.
            try:
                await self.save_dataset(dataset, failures=failures)
            except Exception as exc:  # noqa: BLE001
                out.append(DatasetSaveFailure(name=dataset.name, data_source=dataset.data_source, error=exc))
                if stop:
                    break
        return out

    async def _save_run(self, run: list[SlayerDataset], *, failures: DocumentLoadFailures | None,
                        stop: bool) -> list[DatasetSaveFailure]:
        """One datasource's datasets saved in memory against the folder as read, then written at once while the folder
        is still that one; saved in turn when the write fails before anything is written."""
        data_source = run[0].data_source
        for _ in range(_BATCH_TRIES):
            try:
                base = await self._read_folder(data_source)
            except Exception:  # noqa: BLE001 — an unreadable folder is reported per dataset
                return await self._save_in_turn(run, failures=failures, stop=stop)
            batch = Batch(owner=self, data_source=data_source, base=base)
            marks: list[tuple[str, Any]] = []
            token = _ATTEMPT_MARKS.set(marks)
            try:
                outcomes = await self._planned(run, batch=batch, failures=failures, stop=stop)
            finally:
                _ATTEMPT_MARKS.reset(token)
            write = batch.combined()
            try:
                if not write.empty():
                    await self._write_documents(data_source, batch.checked)
            except StaleBatch:
                self._unmark(marks)
                continue
            except Exception:  # noqa: BLE001 — a write that left a journal completes; one that left nothing replays
                if not await self._write_pending(data_source):
                    self._unmark(marks)
                    return await self._save_in_turn(run, failures=failures, stop=stop)
                await self._complete_pending(data_source)
            return _reported(outcomes, data_source=data_source)
        return await self._save_in_turn(run, failures=failures, stop=stop)

    def _unmark(self, marks: list[tuple[str, Any]]) -> None:
        """Forget once-per-instance warnings a discarded attempt marked: it never showed them."""
        for attr, key in marks:
            getattr(self, attr).discard(key)

    async def _planned(self, run: list[SlayerDataset], *, batch: Batch, failures: DocumentLoadFailures | None,
                       stop: bool) -> list[tuple[SlayerDataset, Exception | None, list[warnings.WarningMessage]]]:
        """Each dataset of ``run`` saved into ``batch``: its error and the warnings it raised, held back."""
        outcomes: list[tuple[SlayerDataset, Exception | None, list[warnings.WarningMessage]]] = []
        token = BATCH.set(batch)
        try:
            for dataset in run:
                error: Exception | None = None
                with warnings.catch_warnings(record=True) as caught:
                    _hold_back_warnings()
                    try:
                        with one_upgrade_pass():
                            await self._save_dataset(dataset, validate=True, failures=failures)
                    except Exception as exc:  # noqa: BLE001 — reported as this dataset's failure
                        error = exc
                outcomes.append((dataset, error, list(caught)))
                if error is not None and stop:
                    break
        finally:
            BATCH.reset(token)
        return outcomes

    async def _validated_for_save(self, dataset: SlayerDataset, *,
                                  failures: DocumentLoadFailures | None) -> SlayerDataset:
        """``dataset`` in its stored spellings, checked by ``validate_for_save``."""
        check_whole(dataset)
        stored = await self._stored_copy(dataset)
        dataset = _with_document_index(dataset, stored=stored)
        dataset = with_portable_sql(with_canonical_spellings(dataset)[0])
        datasource = await self.get_datasource(dataset.data_source) if dataset.data_source else None
        if datasource is not None and not dataset.source_queries:
            dataset = with_converted_sql(dataset, ds_type=datasource.type)
        dataset = _without_repointed_enforced_keys(dataset, stored=stored)
        await self.validate_for_save(dataset, failures=failures)
        warn_library_shadows(dataset)
        return dataset

    async def _stored_copy(self, dataset: SlayerDataset) -> SlayerDataset | None:
        """The stored copy a save of ``dataset`` replaces, when the save reads it (no document index given, or
        enforced keys): the form it was read as, else read; a failed read raises."""
        if "document_index" in dataset.model_fields_set and not (dataset.enforced_keys or dataset.enforced_not_null):
            return None
        base = dataset._read_as
        if base is not None and (base.name, base.data_source) == (dataset.name, dataset.data_source):
            return base
        return await self.get_dataset(dataset.name, data_source=dataset.data_source)

    async def _owner_of(self, name: str, *, data_source: str) -> str | None:
        """The one owner lookup: the model holding dataset ``name`` (a 2.0 standalone one: its datasource model, on a
        store holding the stored format); ``None`` for a standalone or new one."""
        if self._supports_stored_format():
            return (await self._document_index(data_source)).members.get(name)
        if not self._supports_semantic_models() or not await self._document_data_sources():
            return None
        return (await self._document_index(data_source)).owners.get(name)

    async def save_dataset_extensions(self, dataset: SlayerDataset) -> None:
        """Write a document dataset's SLayer content as ``SLAYER`` entries, leaving its document's Ossie core as it is
        but for a field's label and extended metadata, which only core holds."""
        check_whole(dataset)
        stored = await self._stored_copy(dataset)
        dataset = _without_repointed_enforced_keys(_with_document_index(dataset, stored=stored), stored=stored)
        check_enforced_keys(dataset)
        check_enforced_not_null(dataset)
        owner = await self._owner_of(dataset.name, data_source=dataset.data_source)
        if owner is None:
            raise ValueError(f"Dataset {dataset.name!r} is not declared by a semantic model")
        broken = await self._guard_dependents(
            change=f"Saving the SLayer extensions of dataset {dataset.name!r}", data_source=dataset.data_source,
            changed=lambda scope: scope.with_dataset(dataset.name, dataset))
        await self._write_document_dataset(data_source=dataset.data_source, document=owner, name=dataset.name,
                                           mutate=lambda _old: dataset, core=False, broken=broken)

    async def _write_document_dataset(self, *, data_source: str, document: str, name: str,
                                      mutate: Callable[[SlayerDataset | None], SlayerDataset | None],
                                      core: bool = True, broken: Sequence[BrokenDependent] = ()) -> None:
        """Patch document ``document``: dataset ``name`` becomes ``mutate(current)`` (``None`` removes it), read and
        written as one serialized step; each ``broken`` metric of it written in Ossie core moves to its ``SLAYER``
        entry."""
        moved = {b.name.casefold() for b in broken if b.kind == "metric" and b.semantic_model == document}
        datasource = await self.get_datasource(data_source)
        ds_type, granularities = (datasource.type, datasource.granularities) if datasource is not None else (None, [])
        reader = dialect_for_ds_type(ds_type).sqlglot_name
        legacy_old: SlayerDataset | None = None
        if self._supports_stored_format() and name in (await self._document_index(data_source)).legacy:
            legacy_old = await self.get_dataset(name, data_source=data_source)
        admit = await self._admitter(data_source, config=datasource) if datasource is not None and core else None
        written = _DatasetPatch(document=document, name=name, mutate=mutate, legacy_old=legacy_old, reader=reader,
                                core=core, dialect_known=ds_type is not None, admit=admit, moved=moved,
                                exact=self._supports_stored_format())
        if self._supports_stored_format():
            reading = Reading(data_source=data_source, ds_type=ds_type, granularities=granularities, reader=reader)
            await self._write_folder_dataset(reading, document=document, name=name, written=written)
            return

        def patch(text: str) -> str:
            current = decompose(text=text, name=document, data_source=data_source, ds_type=ds_type,
                                granularities=granularities, stored=True)
            return edit_text(text, lambda doc: written(doc, current.datasets))

        if self._supports_semantic_models() and await self.get_semantic_model_text(document, data_source=data_source) is None:
            raise SemanticModelNotFoundError(document, data_source=data_source)
        await self._patch_semantic_model_text(data_source=data_source, name=document, patch=patch)

    async def _write_folder_dataset(self, reading: Reading, *, document: str, name: str, written: _DatasetPatch) -> None:
        """:meth:`_write_document_dataset` on the stored format: the datasource model is created on its first write."""
        data_source = reading.data_source
        legacy = name in (await self._document_index(data_source)).legacy

        def edit(ws: Workspace) -> None:
            model = ws.model(document)
            if model is None:
                if document != data_source:
                    raise SemanticModelNotFoundError(document, data_source=data_source)
                model = ws.create(document, version=OSSIE_VERSION, split=True)
            written.known = ws.dataset_names()
            model.document = written(model.document, list(reading.datasets(model).values()))
            if model.datasets():
                settle_crossing(model, reading, known=written.known)

        def patch(folder: Folder) -> FolderWrite | None:
            written.known = held_dataset_names(folder)
            return dataset_file_patch(folder, model=document, name=name, reading=reading, write=written)

        await self._edit_folder(data_source, edit, retired=[name] if legacy else [], patch=None if legacy else patch)

    async def _admitter(self, data_source: str, *, config: DatasourceConfig) -> Callable[[SlayerDataset], Admission]:
        """What core holds of a dataset saved to ``data_source``: its rendering among the datasource's datasets."""
        peers: dict[str, SlayerDataset] = {}
        stored: dict[str, dict[str, Any]] = {}
        if self._supports_stored_format() or self._supports_semantic_models():
            index = await self._document_index(data_source)
            peers.update(index.datasets)
            for legacy in sorted(index.legacy):
                try:
                    found = await self.get_dataset(legacy, data_source=data_source)
                except StoredDocumentLoadError:
                    continue  # an unloadable peer is skipped, as every enumeration skips it
                if found is not None:
                    peers[legacy] = found
        if self._supports_stored_format():
            stored = stored_entities(await self._read_folder(data_source))
        reader = dialect_for_ds_type(config.type).sqlglot_name
        return lambda dataset: admission(dataset, config=config, source=stored_source(
            dataset, reader=reader, held=(stored.get(dataset.name) or {}).get("source")), peers=peers, stored=stored)

    async def _edit_folder(self, data_source: str, edit: Callable[[Workspace], Any], *, retired: Sequence[str] = (),
                           patch: Callable[[Folder], FolderWrite | None] | None = None) -> Any:
        """Apply ``edit`` to ``data_source``'s models as one serialised write, retiring the 2.0 standalone datasets
        ``retired``; ``edit``'s result. ``patch``: the same write planned without the whole workspace, when it can."""
        result: list[Any] = []

        def plan(folder: Folder) -> FolderWrite:
            planned = patch(folder) if patch is not None else None
            if planned is not None:
                return planned
            ws = Workspace(folder)
            result.append(edit(ws))
            return ws.plan(retired=retired)

        batch = BATCH.get()
        if batch is not None and batch.holds(self, data_source):
            batch.apply(plan)
        else:
            await self._write_documents(data_source, plan)
        for name in retired:
            self._forget_raw(data_source=data_source, name=name)
        return result[0] if result else None

    async def validate_for_save(self, dataset: SlayerDataset, *, failures: DocumentLoadFailures | None = None) -> None:
        """Reserved-name and case-collision rejection, derived-field and dataset-filter well-formedness (reference arity + cycles) and relationship validation against this store's peers; then a warning per dependent the save breaks, unless ``failures`` is unreported."""
        identities = await self._list_all_dataset_identities()
        if is_spine_spelling(dataset.name) and (dataset.data_source, dataset.name) not in identities:
            raise ReservedDatasetNameError(name=dataset.name)
        if dataset.composite is not None:
            await self._check_case_collisions(dataset)
            await self._validate_composite(dataset, failures=failures or DocumentLoadFailures())
            return
        _refuse_colon_metrics(dataset)
        _refuse_metric_cycles(dataset)
        check_enforced_keys(dataset)
        check_enforced_not_null(dataset)
        _check_table_range_keys(dataset)
        refuse_stray_as_of(dataset)
        datasource = await self.get_datasource(dataset.data_source) if dataset.data_source else None
        stored = await self.get_dataset(dataset.name, data_source=dataset.data_source)
        if datasource is not None and not dataset.source_queries:
            check_forms(dataset, ds_type=datasource.type, opaque_kept=True)
        if self._ids_collide_as_filenames:
            await self._check_dataset_identity_collision(dataset)
        await self._check_case_collisions(dataset)
        # A skipped (unloadable) peer is invisible to these checks; its edge names go unchecked.
        failures = failures or DocumentLoadFailures()
        dialect = dialect_for_ds_type(datasource.type if datasource is not None else None)
        loaded, unloaded = await self._peers(data_source=dataset.data_source, exclude=dataset.name)
        peers = {m.name: m for m in failures.skip((loaded, unloaded))}
        check_relationship_target_spellings(dataset, names=[n for ds, n in identities if ds == dataset.data_source], peers=peers)
        if datasource is not None and not dataset.source_queries:
            check_portable_fields(dataset, datasets=list(peers.values()), ds_type=datasource.type)
        await self._validate_mode_a_placeholders(dataset)
        check_field_agg(dataset)
        refuse_undeclared_aggregations(dataset, stored=stored, peers=peers)
        check_metric_fractions(dataset=dataset, peers=peers)
        validate_derived_fields(dataset=dataset, peers=peers, unloaded=frozenset(e.name for e in unloaded),
                                dialect=dialect)
        check_dataset_filters(dataset=dataset, reachable=peers, dialect=dialect if datasource is not None else None)
        check_evaluated_metrics(
            dataset=dataset, reachable=peers, stored=stored, dialect=dialect,
            model_metrics={m.name for m in await self.list_model_scoped_metrics(dataset.data_source)})
        check_metric_filters(dataset=dataset, reachable=peers, dialect=dialect.sqlglot_name)
        await _check_live_source_measures(dataset, datasource=datasource)
        self._validate_relationship_edges(dataset, peers=peers)
        _check_range_keys_by_backing_query(dataset, peers=peers)
        check_relationship_conditions(named_by_backing_query(dataset, datasets=peers),
                                      peers=_conditioned_targets_by_backing_query(dataset, peers=peers),
                                      ds_type=datasource.type if datasource is not None else None)
        await self._validate_aggregations(dataset)
        await self._validate_field_granularities(dataset)
        check_default_time_dimension(dataset)
        _check_joined_populations(dataset, peers=peers)
        if failures.report:
            warn_broken_dependents(dataset=dataset, stored=stored, peers=peers, dialect=dialect)

    async def _validate_composite(self, dataset: SlayerDataset, *, failures: DocumentLoadFailures) -> None:
        """A composite refused with every problem a read through it would hit; its warnings warned."""
        loaded, unloaded = await self._peers(data_source=dataset.data_source, exclude=dataset.name)
        peers = {**{m.name: m for m in failures.skip((loaded, unloaded))}, dataset.name: dataset}
        resolution = resolve_composite(dataset, peers=peers)
        if resolution.problems:
            raise CompositeDatasetInvalidError(dataset=dataset.name, reasons=resolution.problems)
        datasource = await self.get_datasource(dataset.data_source) if dataset.data_source else None
        refuse_filter_cycle(dataset=dataset, reachable=peers,
                            dialect=dialect_for_ds_type(datasource.type) if datasource is not None else None)
        for message in resolution.warnings:
            warnings.warn(message, SlayerCompositeDatasetWarning, stacklevel=outside_stacklevel())

    async def _check_case_collisions(self, dataset: SlayerDataset) -> None:
        """Refuse a name that newly collides by case with another in its namespace (the datasource's dataset names
        included); a collision the stored document already holds is grandfathered, with a warning."""
        identities = await self._list_all_dataset_identities()
        peers = [n for d, n in identities if d == dataset.data_source]
        new = [g for g in folded_collisions([*peers, dataset.name]) if dataset.name in g] if dataset.name not in peers else []
        if new:
            raise CaseCollisionError(names=new[0], namespace=f"datasource {dataset.data_source!r}'s datasets")
        stored = None
        with contextlib.suppress(Exception):
            stored = await self.get_dataset(dataset.name, data_source=dataset.data_source)
        held = {(w, tuple(g)) for w, g in case_collisions(stored)} if stored is not None else set()
        for where, group in case_collisions(dataset):
            if (where, tuple(group)) not in held:
                raise CaseCollisionError(names=group, namespace=f"dataset {dataset.name!r}'s {where}")
        for payload in [*name_collision_warnings(dataset), *spine_variant_warnings(dataset)]:
            warnings.warn(SlayerNameCollisionWarning(payload), stacklevel=outside_stacklevel())

    async def _validate_mode_a_placeholders(self, dataset: SlayerDataset) -> None:
        ds = await self.get_datasource(dataset.data_source) if dataset.data_source else None
        check_placeholders(mode_a_texts(dataset), dialect=dialect_for_ds_type(ds.type if ds else None))

    async def _validate_field_granularities(self, dataset: SlayerDataset) -> None:
        named = [(c, c.granularity) for c in dataset.fields if c.granularity is not None and not isinstance(c.granularity, TimeGranularity)]
        if not named:
            return
        ds = await self.get_datasource(dataset.data_source) if dataset.data_source else None
        defined = ds.granularity_definitions if ds is not None else {}
        for field, granularity in named:
            if resolve_granularity(granularity, defined=defined) is None:
                raise UnknownGranularityError(summary=unknown_granularity_message(
                    name=str(granularity), defined=defined.values(),
                    where=f"field {field.name!r} of dataset {dataset.name!r}",
                ))

    async def _validate_aggregations(self, dataset: SlayerDataset) -> None:
        if not dataset.aggregations:
            return
        ds = await self.get_datasource(dataset.data_source) if dataset.data_source else None
        dialect = dialect_for_ds_type(ds.type).sqlglot_name if ds else ""
        for agg in dataset.aggregations:
            check_aggregation_definition(
                where=f"Dataset '{dataset.name}', aggregation '{agg.name}'", agg=agg, dialect=dialect,
            )
            if agg.name.lower() in RESERVED_NAMES:
                raise ReservedFunctionNameError(name=agg.name, where=f"Dataset '{dataset.name}', aggregation")

    @staticmethod
    def _validate_relationship_edges(dataset: SlayerDataset, *, peers: dict[str, SlayerDataset]) -> None:
        """Save-time relationship validation against the loaded datasource ``peers``: reject duplicate incident edge
        names and exact-inverse re-declarations; warn on unnamed parallel edges."""
        _check_list_hop_collisions(dataset=dataset, peers=peers)
        if not dataset.relationships:
            return
        names = _checked_relationship_names(dataset)
        # Relationship targets always; every peer when a named edge must be checked against incident edges.
        if not names:
            targets = {j.to for j in dataset.relationships}
            peers = {n: p for n, p in peers.items() if n in targets}
        _check_edges_against_peers(dataset=dataset, peers=peers)
        _warn_unnamed_parallel_edges(dataset=dataset, peers=peers)

    async def _check_dataset_identity_collision(self, dataset: SlayerDataset) -> None:
        """Reject a dataset whose ``data_source`` or ``name`` case-collides with an existing one (both are YAML filename components)."""
        identities = await self._list_all_dataset_identities()
        known_ds = {ds for ds, _ in identities}
        known_ds.update(await self.list_datasources())
        collide = _find_case_colliding_id(
            candidate=dataset.data_source, existing=known_ds,
        )
        if collide is not None:
            raise IdCollisionError(
                kind="datasource", new_id=dataset.data_source, existing_id=collide,
            )
        names_in_ds = [n for ds, n in identities if ds == dataset.data_source]
        collide = _find_case_colliding_id(
            candidate=dataset.name, existing=names_in_ds,
        )
        if collide is not None:
            raise IdCollisionError(
                kind="dataset",
                new_id=dataset.name,
                existing_id=collide,
                data_source=dataset.data_source,
            )

    async def loadable_datasource(self, name: str) -> DatasourceConfig | None:
        """Datasource ``name``; ``None`` when absent or when its document fails to load."""
        try:
            return await self.get_datasource(name)
        except ValueError:
            return None

    async def loadable_datasources(self) -> dict[str, DatasourceConfig]:
        """Every stored datasource that loads, by name; one whose document fails to load is left out."""
        loaded: dict[str, DatasourceConfig] = {}
        for name in await self.list_datasources():
            datasource = await self.loadable_datasource(name)
            if datasource is not None:
                loaded[name] = datasource
        return loaded

    async def builtin_datasets(
        self, data_source: str, *, detailed: bool = False, failures: DocumentLoadFailures | None = None,
    ) -> list[SlayerDataset]:
        """The datasource's built-in datasets (the time spine, unless a stored dataset shadows it);
        ``detailed`` describes its wiring, else its description points at ``inspect``. Empty for an unknown datasource,
        or one that fails to load."""
        if await self.loadable_datasource(data_source) is None:
            return []
        if (data_source, TIME_SPINE_DATASET) in await self._list_all_dataset_identities():
            return []
        if not detailed:
            return [spine_dataset(data_source=data_source)]
        peers = (failures or DocumentLoadFailures()).skip(await self.load_datasets(data_source=data_source))
        return [spine_dataset(data_source=data_source, wired=peers)]

    async def load_datasets(self, *, data_source: str | None = None, exclude: str | None = None) -> Loaded[SlayerDataset]:
        """Every stored dataset (of ``data_source`` when given, bar ``exclude``), and the ones that failed to load."""
        return await _loaded_datasets(self, data_source=data_source, exclude=exclude, shared=False)

    async def _peers(self, *, data_source: str | None, exclude: str | None = None) -> Loaded[SlayerDataset]:
        """:meth:`load_datasets` for a check that only reads them: document datasets shared, never to be changed."""
        if type(self).load_datasets is not StorageBackend.load_datasets:
            return await self.load_datasets(data_source=data_source, exclude=exclude)
        return await _loaded_datasets(self, data_source=data_source, exclude=exclude, shared=True)

    # ---- semantic-model documents ------------------------------------------

    def _supports_semantic_models(self) -> bool:
        return type(self)._get_semantic_model_text_impl is not StorageBackend._get_semantic_model_text_impl

    def _supports_stored_format(self) -> bool:
        """Whether the store keeps every dataset in its datasource's folder of Ossie documents."""
        return isinstance(self, FolderDocuments)

    async def _read_folder(self, data_source: str) -> Folder:
        raise self._unsupported()

    async def _write_folder(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                            legacy: Sequence[str] = ()) -> None:
        raise self._unsupported()

    async def _write_documents(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                               legacy: Sequence[str] = ()) -> None:
        """:meth:`_write_folder`; on a datasource whose documents await a gated upgrade, the same write persists it in
        every document and stores the datasource config stamped, last, ``plan`` writing over it as fresh input."""
        upgrade = await self._document_upgrade(data_source)
        await self._write_folder(data_source, plan if upgrade is None else upgraded_first(plan, upgrade=upgrade),
                                 legacy=legacy)

    async def _stored_below(self, data_source: str, version: int) -> bool:
        """Whether ``data_source``'s stored config predates datasource config ``version``."""
        if not self._supports_stored_format():
            return False
        stored = (await self._stored_datasource_facts())[1].get(data_source)
        return stored is not None and stored < version

    async def _labels_pending(self, data_source: str) -> bool:
        """Whether ``data_source``'s stored config predates the label copy (``label_copy``)."""
        return await self._stored_below(data_source, LABEL_COPY_VERSION)

    async def _collects_pending(self, data_source: str) -> bool:
        """Whether ``data_source``'s stored config predates ``ARRAY_AGG``'s SQL meaning (``array_agg_documents``)."""
        return await self._stored_below(data_source, ARRAY_AGG_HOLD_VERSION)

    async def _document_upgrade(self, data_source: str, *,
                                written: GatedFiles | None = None) -> Callable[[Folder], FolderWrite] | None:
        """The write persisting every gated upgrade ``data_source``'s documents await (``label_copy``, then
        ``array_agg_documents``) and stamping its config as read under the write; ``None`` when none is pending.
        ``written`` records the files each one writes."""
        labels = await self._labels_pending(data_source)
        collects = await self._collects_pending(data_source)
        if not labels and not collects:
            return None
        datasource = await self.get_datasource(data_source) if collects else None
        ds_type = datasource.type if datasource is not None else None
        reader = await self._reader(data_source) if collects else ""
        version = ARRAY_AGG_HOLD_VERSION if collects else LABEL_COPY_VERSION
        files = written if written is not None else GatedFiles()

        def upgrade(folder: Folder) -> FolderWrite:
            copy_write = label_copy_write(folder) if labels else FolderWrite()
            hold = held_collect_write(applied(folder, copy_write), ds_type=ds_type, reader=reader) \
                if collects else FolderWrite()
            files.labels[:] = [f for f, _ in copy_write.ordered_writes()]
            files.collects[:] = [f for f, _ in hold.ordered_writes()]
            stamped = None if folder.datasource is None else stamped_datasource(folder.datasource, version=version)
            return merged(copy_write, hold).model_copy(update={"datasource": stamped})

        return upgrade

    async def _store_document_upgrades(self, data_source: str) -> GatedFiles:
        """Persist every gated upgrade ``data_source``'s documents await and stamp its config; the files each wrote."""
        written = GatedFiles()
        upgrade = await self._document_upgrade(data_source, written=written)
        if upgrade is not None:
            await self._write_folder(data_source, upgrade)
        return written

    async def _kept_pending_version(self, datasource: DatasourceConfig) -> DatasourceConfig:
        """``datasource`` at its stored version while its documents await a gated upgrade: only a document write, or
        ``slayer storage upgrade``, stamps it."""
        if datasource.name not in await self._folder_data_sources() or not await self._collects_pending(
                datasource.name):
            return datasource
        return datasource.model_copy(update={"version": (await self._stored_datasource_facts())[1][datasource.name]})

    async def _complete_pending(self, data_source: str) -> None:
        """Complete a write a crash left pending in ``data_source``'s documents; a no-op when none is."""
        await asyncio.sleep(0)

    async def _write_pending(self, data_source: str) -> bool:
        """Whether a write stopped after its journal awaits completion."""
        await asyncio.sleep(0)
        return False

    async def _folder_data_sources(self) -> list[str]:
        """Every datasource holding a document folder; a backend without the stored format has none."""
        await asyncio.sleep(0)
        return []

    async def _folder_index(self, data_source: str) -> DocumentIndex:
        """``data_source``'s models resolved and decomposed, its 2.0 standalone datasets members of its datasource
        model."""
        folder = await self._read_folder(data_source)
        retired = {n.casefold() for n in folder.retired}
        standalone = [n for ds, n in await self._standalone_identities()
                      if ds == data_source and n.casefold() not in retired]
        datasource = await self.loadable_datasource(data_source)
        copying = await self._labels_pending(data_source)
        holding = await self._collects_pending(data_source)
        key = (tuple(standalone), datasource.model_dump_json() if datasource else None, copying, holding)
        cache: dict[str, tuple[Folder, Any, tuple[tuple[str, str], ...], DocumentIndex]] | None = getattr(
            self, "_folder_indexes", None)
        if cache is None:
            cache = self._folder_indexes = {}
        cached = cache.get(data_source)
        if cached is not None and cached[0] is folder and cached[1] == key and (not cached[2] or await self._stored_peers(
                data_source, names=[n for n, _ in cached[2]]) == cached[2]):
            self._warn_ignored(data_source, cached[3].ignored)
            self._warn_upgraded(data_source, cached[3])
            return cached[3]
        layout = classify(folder)
        documents, failures = _resolved_documents(folder, layout)
        copied = [(name, copied_document(document)) for name, document in documents] if copying else documents
        if holding:
            ds_type = datasource.type if datasource is not None else None
            reader = dialect_for_ds_type(ds_type).sqlglot_name
            copied = [(name, held_collects(document, ds_type=ds_type, reader=reader)) for name, document in copied]
        index = build_index(data_source=data_source, documents=copied, standalone=standalone,
                            ds_type=datasource.type if datasource is not None else None,
                            granularities=datasource.granularities if datasource is not None else [])
        index.upgraded += [name for (name, read), (_, held) in zip(copied, documents)
                           if read is not held and name not in index.upgraded]
        index.failures.extend(failures)
        _adopt_standalone(index, standalone=standalone, data_source=data_source)
        index.ignored += [Ignored(name=file, reason="no semantic model references it from its datasets")
                          for file in layout.datasets if file not in layout.referenced]
        read = await self._qualify_document_stages(index)
        if read is not None:
            cache[data_source] = (folder, key, read, index)
        self._warn_ignored(data_source, index.ignored)
        self._warn_upgraded(data_source, index)
        return index

    def _warn_ignored(self, data_source: str, ignored: list[Ignored]) -> None:
        """One structured warning per ignored dataset document, per storage instance."""
        for item in ignored:
            if _mark_shown(self, "_ignored_warned", (data_source, item.name)):
                warnings.warn(SlayerIgnoredStoredEntityWarning(IgnoredStoredEntityWarning(
                    data_source=data_source, name=item.name, reason=item.reason)), stacklevel=outside_stacklevel())

    async def ignored_entities(self, data_source: str) -> list[str]:
        """Why each dataset document of ``data_source`` SLayer keeps as written but does not load is ignored."""
        if not self._supports_stored_format() and not self._supports_semantic_models():
            return []
        index = await self._document_index(data_source)
        return [IgnoredStoredEntityWarning(data_source=data_source, name=i.name, reason=i.reason).human_message()
                for i in index.ignored]

    def _unsupported(self) -> SemanticModelsUnsupportedError:
        return SemanticModelsUnsupportedError(backend=type(self).__name__)

    async def _save_semantic_model_text_impl(self, *, data_source: str, name: str, text: str) -> None:
        """Durably store a document's text verbatim (backends implement this to support documents)."""
        raise self._unsupported()

    async def _get_semantic_model_text_impl(self, *, data_source: str, name: str) -> str | None:
        """A stored document's text, ``None`` when absent."""
        raise self._unsupported()

    async def _list_semantic_model_identities(self) -> list[tuple[str, str]]:
        """Every stored ``(data_source, name)`` document; a backend without documents lists none."""
        await asyncio.sleep(0)
        return []

    async def _delete_semantic_model_row(self, *, data_source: str, name: str) -> bool:
        raise self._unsupported()

    async def _patch_semantic_model_text(self, *, data_source: str, name: str, patch: Callable[[str], str]) -> str:
        """Read, ``patch`` and write a document as one serialized step; the written text. Every document content or
        membership change must change ``graph_fingerprint``."""
        raise self._unsupported()

    async def _standalone_identities(self) -> list[tuple[str, str]]:
        # A wrapper reads its inner store's documents through its own listing, so it lists everything.
        token = _STANDALONE_ONLY.set(not getattr(self, "_delegates_documents", False))
        try:
            return await self._list_all_dataset_identities()
        finally:
            _STANDALONE_ONLY.reset(token)

    async def _document_data_sources(self) -> list[str]:
        if not self._supports_semantic_models():
            return []
        return sorted({ds for ds, _ in await self._list_semantic_model_identities()})

    async def _document_index(self, data_source: str) -> DocumentIndex:
        """``data_source``'s documents resolved against its namespace."""
        if self._supports_stored_format():
            return await self._folder_index(data_source)
        names = [n for ds, n in await self._list_semantic_model_identities() if ds == data_source] \
            if self._supports_semantic_models() else []
        if not names:
            return DocumentIndex(data_source=data_source)
        documents, unreadable = [], []
        for name in names:
            try:
                text = await self._get_semantic_model_text_impl(data_source=data_source, name=name)
            except UnreadableDocumentError as exc:
                unreadable.append(StoredDocumentLoadError(kind="semantic_model", name=name, data_source=data_source,
                                                          cause=exc))
                continue
            if text is not None:
                documents.append((name, text))
        standalone = [n for ds, n in await self._standalone_identities() if ds == data_source]
        datasource = await self.loadable_datasource(data_source)
        index = build_index(data_source=data_source, documents=documents, standalone=standalone,
                            ds_type=datasource.type if datasource is not None else None,
                            granularities=datasource.granularities if datasource is not None else [])
        index.failures.extend(unreadable)
        await self._qualify_document_stages(index)
        self._warn_upgraded(data_source, index)
        return index

    async def _qualify_document_stages(self, index: DocumentIndex) -> tuple[tuple[str, str], ...] | None:
        """Qualify the references of each document dataset's stages written before qualified references, against
        the datasource's loaded datasets, as a 2.0 dataset's upgrade does; the 2.0 peers it read, as stored (``None``
        when they changed while read)."""
        pending = {n: [v is not None and int(v) < _QUALIFIED_AT["SlayerQuery"] for v in d.stage_versions]
                   for n, d in index.datasets.items() if d.source_queries}
        pending = {n: p for n, p in pending.items()
                   if any(p) and len(p) == len(index.datasets[n].source_queries or [])}
        if not pending:
            return ()
        read = await self._stored_peers(index.data_source, names=sorted(index.legacy))
        priority = await self.get_datasource_priority()
        peers = {index.data_source: {**await self._legacy_peers(index), **index.datasets}}
        for name, stages in pending.items():
            dataset = index.datasets[name]
            raw = self._qualified_queries(queries=list(dataset.source_queries or []), pending=stages,
                                          datasets_by_ds=peers, data_source=index.data_source, priority=priority,
                                          document=name)
            index.datasets[name] = dataset.model_copy(
                update={"source_queries": [SlayerQuery.model_validate(q) for q in raw]}).with_stage_versions(())
        return read if await self._stored_peers(index.data_source, names=sorted(index.legacy)) == read else None

    async def _stored_peers(self, data_source: str, *, names: Sequence[str]) -> tuple[tuple[str, str], ...]:
        """The 2.0 standalone datasets ``names`` of ``data_source`` as stored, each as canonical JSON."""
        out = []
        for name in names:
            try:
                raw = await self._load_raw_dataset_dict(name=name, data_source=data_source)
                stored = json.dumps(raw, sort_keys=True, default=str)
            except Exception as exc:  # noqa: BLE001  # an unreadable peer is part of the state, not a failure here
                stored = json.dumps({"unreadable": repr(exc)})
            out.append((name, stored))
        return tuple(out)

    async def _legacy_peers(self, index: DocumentIndex) -> dict[str, SlayerDataset]:
        """``index``'s datasets still stored in the 2.0 form, read without the index being built."""
        peers: dict[str, SlayerDataset] = {}
        token = _STANDALONE_ONLY.set(True)
        try:
            for name in sorted(index.legacy):
                try:
                    found = await self.get_dataset(name, data_source=index.data_source)
                except StoredDocumentLoadError:
                    continue  # an unloadable peer is skipped, as every enumeration skips it
                if found is not None:
                    peers[found.name] = found
        finally:
            _STANDALONE_ONLY.reset(token)
        return peers

    async def _readable_text(self, *, data_source: str, name: str) -> str | None:
        """A stored document's text; ``None`` when absent or unreadable."""
        try:
            return await self._get_semantic_model_text_impl(data_source=data_source, name=name)
        except UnreadableDocumentError:
            return None

    async def _document_dataset(self, name: str, *, data_source: str | None) -> SlayerDataset | None:
        """The document dataset ``name`` (case-insensitive), ``None`` when no document declares it; raises
        ``StoredDocumentLoadError`` when the name is quarantined."""
        if data_source is None:
            if not await self._document_data_sources():
                return None
            identity = await self.resolve_dataset_identity(name)
            if identity is None:
                return None
            data_source, name = identity
        index = await self._document_index(data_source)
        if name in index.broken:
            raise index.broken[name]
        cause = index.quarantined.get(name)
        if cause is not None:
            raise StoredDocumentLoadError(kind="dataset", name=name, data_source=data_source, cause=ValueError(
                f"{name!r} is declared by {cause}; rename one of them"))
        found = index.datasets.get(name)
        if found is not None and not caller_announces():
            warn_library_shadows(found)
            for payload in [*name_collision_warnings(found), *spine_variant_warnings(found)]:
                warnings.warn(SlayerNameCollisionWarning(payload), stacklevel=outside_stacklevel())
        return _handed_out(found) if found is not None else None

    def _check_model_name(self, name: str) -> None:
        """A model name the store can hold: any non-empty string on the stored format, else a path component."""
        if not self._supports_stored_format():
            _validate_path_component(name, kind=SEMANTIC_MODEL_NAME)
        elif not isinstance(name, str) or not name:
            raise ValueError(f"{SEMANTIC_MODEL_NAME} must be a non-empty string; got {name!r}")

    async def _resolve_document(self, name: str, data_source: str | None) -> tuple[str, str] | None:
        self._check_model_name(name)
        if data_source is not None:
            _validate_path_component(data_source, kind=DATASOURCE_NAME)
            return data_source, name
        matches = [(ds, n) for ds, n in await self.list_semantic_models() if n == name]
        if len(matches) > 1:
            raise AmbiguousDatasetError(name=name, candidates=[ds for ds, _ in matches])
        return matches[0] if matches else None

    async def list_semantic_models(self, data_source: str | None = None) -> list[tuple[str, str]]:
        """Every stored document as ``(data_source, name)``, of ``data_source`` when given; on the stored format, a
        datasource whose 2.0 standalone datasets await the upgrade lists its datasource model too."""
        if not self._supports_semantic_models():
            return []
        listed = set(await self._list_semantic_model_identities())
        if self._supports_stored_format():
            listed |= {(ds, ds) for ds, _ in await self._standalone_identities()}
        return sorted(i for i in listed if data_source in (None, i[0]))

    async def _resolved_text(self, *, data_source: str, name: str) -> str | None:
        """Model ``name``'s resolved document as decomposition reads it (its stored text off the stored format);
        ``None`` when absent."""
        if not self._supports_stored_format():
            return await self.get_semantic_model_text(name, data_source=data_source)
        found = self._model_in(await self._read_folder(data_source), name=name)
        return document_text(found[1]) if found is not None else None

    @staticmethod
    def _model_in(folder: Folder, *, name: str) -> tuple[str, dict[str, Any]] | None:
        """Model ``name``'s stored text and resolved document in ``folder``; ``None`` when absent."""
        layout = classify(folder)
        if name in layout.unreadable:
            raise OssieDocumentInvalidError(name=name, reasons=[layout.unreadable[name]])
        file = layout.models.get(name)
        if file is None:
            return None
        try:
            return folder.texts[file], resolve(folder, file).document
        except ModelResolutionError as exc:
            raise OssieDocumentInvalidError(name=name, reasons=exc.reasons) from exc

    async def get_semantic_model_text(self, name: str, data_source: str | None = None) -> str | None:
        """A stored document's text as written; ``None`` when absent."""
        if not self._supports_semantic_models():
            raise self._unsupported()
        target = await self._resolve_document(name, data_source)
        return await self._get_semantic_model_text_impl(data_source=target[0], name=target[1]) if target else None

    async def save_semantic_model_text(self, *, data_source: str, name: str, text: str,
                                       warnings_out: list[SlayerWarning] | None = None) -> None:
        """Store ``text`` verbatim as document ``name`` of ``data_source`` after the Ossie validity and namespace checks;
        replaces a stored document of that name. Its datasets' ontology mismatches go to ``warnings_out``; the
        model-scoped metrics it drops leave every memory's tags."""
        before = await self._document_metric_names(data_source=data_source, name=name)
        datasets = await self._store_semantic_model_text(data_source=data_source, name=name, text=text)
        await self._strip_dropped_metrics(data_source=data_source, name=name, before=before)
        report_save_warnings(warnings_out, await self.ontology_mismatches(data_source=data_source, datasets=datasets))

    async def _store_semantic_model_text(self, *, data_source: str, name: str, text: str) -> list[str]:
        """``save_semantic_model_text`` without its warnings; the stored document's dataset names."""
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        self._check_model_name(name)
        if not self._supports_semantic_models():
            raise self._unsupported()
        if self._supports_stored_format():
            _, resolved = replacement(await self._read_folder(data_source), name=name, text=text)
            text_read = document_text(resolved.document)
        else:
            text_read = text
        doc = checked_document(text=text_read, name=name)
        await self._check_document_sources(doc, data_source=data_source)
        await self._check_document_namespace(
            name=name, data_source=data_source, datasets=[d.name for d in doc.datasets],
            metrics=[m.name for m in doc.metrics or []],
        )
        await self._guard_document(change=f"Saving semantic model {name!r}", data_source=data_source, name=name,
                                   text=text_read)
        await self._save_semantic_model_text_impl(data_source=data_source, name=name, text=text)
        return [d.name for d in doc.datasets]

    async def _check_document_indexes(self, *, data_source: str, name: str, text: str) -> None:
        """Refuse ``text`` when a dataset's document index names a field the dataset lacks or has no id."""
        try:
            decomposed = await self._decomposed_document(data_source=data_source, name=name, text=text)
        except Exception:  # noqa: BLE001 — a text that does not decompose is refused by the checks that read it
            return
        _check_decomposed_indexes(decomposed)

    async def _check_document_sources(self, doc: SemanticModelDocument, *, data_source: str) -> None:
        """Refuse a dataset source of ``doc`` that ``data_source``'s dialect reads as neither a name nor a query."""
        datasource = await self.get_datasource(data_source)
        check_document_sources(doc, ds_type=datasource.type if datasource is not None else None)

    async def _check_document_composites(self, *, data_source: str, name: str, datasets: list[SlayerDataset]) -> None:
        """Refuse a composite that document ``name``'s ``datasets`` add or change and that does not resolve against the
        datasource as the document leaves it, as its own save would."""
        before = await self._datasource_scope(data_source)
        held = {d.name: d.model_copy(update={"semantic_model": None}) for d in before.datasets}
        peers = {d.name: d for d in before.with_document(name, datasets).datasets}
        for dataset in datasets:
            if dataset.composite is None or held.get(dataset.name) == dataset.model_copy(update={"semantic_model": None}):
                continue
            problems = resolve_composite(dataset, peers=peers).problems
            if problems:
                raise CompositeDatasetInvalidError(dataset=dataset.name, reasons=problems)

    async def _guard_document(self, *, change: str, data_source: str, name: str, text: str) -> None:
        """Refuse storing ``text`` as document ``name`` when that breaks a stored dependent; a text that does not
        decompose loads holding nothing."""
        try:
            decomposed = await self._decomposed_document(data_source=data_source, name=name, text=text)
        except Exception:  # noqa: BLE001 — as build_index reads it
            decomposed = None
        if decomposed is not None:
            _check_decomposed_indexes(decomposed)
            await self._check_document_composites(data_source=data_source, name=name, datasets=decomposed.datasets)
        await self._guard_dependents(change=change, data_source=data_source, changed=lambda scope: scope.with_document(
            name, None) if decomposed is None else scope.with_document(name, decomposed.datasets, decomposed.metrics))

    async def adopt_semantic_model(self, *, data_source: str, name: str, text: str, replacing: list[str],
                                   datasets: Mapping[str, str] | None = None, file: str | None = None,
                                   warnings_out: list[SlayerWarning] | None = None) -> None:
        """Store document ``name`` in place of the standalone datasets ``replacing`` (same names, so references keep
        resolving); the standalone datasets are restored when the document is refused. A split ``text`` comes with its
        dataset documents ``datasets`` (texts by file name) and keeps the file names ``file`` and theirs where free."""
        if datasets and not self._supports_stored_format():
            source = file or "model"
            text = yaml.safe_dump(resolve(Folder(data_source=data_source, texts={**datasets, source: text}),
                                          source).document, sort_keys=False, allow_unicode=True)
        if self._supports_stored_format():
            stored_names = await self._adopt_into_folder(data_source=data_source, name=name, text=text,
                                                         replacing=replacing, datasets=datasets or {}, file=file)
            report_save_warnings(warnings_out, await self.ontology_mismatches(data_source=data_source,
                                                                              datasets=stored_names))
            return
        replaced = [d for n in replacing if (d := await self.get_dataset(n, data_source=data_source)) is not None]
        stored: list[str] = []

        async def write() -> None:
            stored.extend(await self._store_semantic_model_text(data_source=data_source, name=name, text=text))

        await self._moving_standalone(data_source=data_source, datasets=replaced, write=write)
        report_save_warnings(warnings_out, await self.ontology_mismatches(data_source=data_source, datasets=stored))

    async def _adopt_into_folder(self, *, data_source: str, name: str, text: str, replacing: list[str],
                                 datasets: Mapping[str, str], file: str | None) -> list[str]:
        """:meth:`adopt_semantic_model` on the stored format: the replaced datasets leave their models in the write
        that stores the document; the document's dataset names."""
        self._check_model_name(name)
        await self._refuse_datasource_model_name(name, data_source=data_source)
        if datasets:
            text, datasets = placed_split(await self._read_folder(data_source), name=name, text=text,
                                          datasets=datasets)
        _, resolved = replacement(await self._read_folder(data_source), name=name, text=text, file=file,
                                  datasets=datasets)
        doc = checked_document(text=document_text(resolved.document), name=name)
        await self._check_document_sources(doc, data_source=data_source)
        moving = {n.casefold() for n in replacing}
        await self._check_document_namespace(name=name, data_source=data_source, datasets=[d.name for d in doc.datasets],
                                             metrics=[m.name for m in doc.metrics or []], moving=moving)
        await self._guard_document(change=f"Saving semantic model {name!r}", data_source=data_source, name=name,
                                   text=document_text(resolved.document))
        legacy = await self._legacy_members(replacing, data_source=data_source)

        def plan(folder: Folder) -> FolderWrite:
            ws = Workspace(folder)
            for member in replacing:
                owner = ws.owner(member)
                if owner is not None and owner != name and member.casefold() not in legacy:
                    model = ws.model(owner)
                    if model is not None:
                        model.take(member)
                        strip_relationships(model, {member.casefold()})
            first = ws.plan(retired=[d.name for d in legacy.values()])
            placed, own = placed_split(applied(folder, first), name=name, text=text, datasets=datasets) \
                if datasets else (text, {})
            second = replaced_model(applied(folder, first), name=name, text=placed, file=file, datasets=own)
            return FolderWrite(writes={**first.writes, **second.writes},
                               model_writes={**first.model_writes, **second.model_writes},
                               deletes=[*first.deletes, *second.deletes], retired=first.retired)

        await self._write_documents(data_source, plan)
        return [d.name for d in doc.datasets]

    async def store_split_model(self, *, data_source: str, document: dict[str, Any], merge: bool = False) -> None:
        """Store the flat Ossie ``document`` as model ``document["name"]`` with each dataset in its own dataset document;
        ``merge`` adds its datasets, relationships and model-level SLAYER relationships to the stored model instead of
        replacing it."""
        name = str(document.get("name"))
        reasons = ossie_validity_errors(document)
        if reasons:
            raise OssieDocumentInvalidError(name=name, reasons=reasons)
        if not self._supports_stored_format():
            await self.save_semantic_model_text(data_source=data_source, name=name, text=yaml.safe_dump(
                document, sort_keys=False, allow_unicode=True))
            return
        self._check_model_name(name)
        await self._check_document_sources(SemanticModelDocument.model_validate(document), data_source=data_source)
        await self._check_document_indexes(data_source=data_source, name=name,
                                           text=yaml.safe_dump(document, sort_keys=False, allow_unicode=True))
        await self._check_document_namespace(name=name, data_source=data_source,
                                             datasets=[str(d["name"]) for d in document["datasets"]],
                                             metrics=[str(m["name"]) for m in document.get("metrics") or []])

        def edit(ws: Workspace) -> None:
            model = ws.model(name)
            if model is None:
                model = ws.create(name, version=OSSIE_VERSION, split=True)
                model.document = copy.deepcopy(document)
            elif merge:
                model.document = merged_document(model.document, document)
            else:
                model.document = copy.deepcopy(document)
                model.inline.clear()
            model.split = True
            reasons = ossie_validity_errors(model.document)
            if reasons:
                raise OssieDocumentInvalidError(name=name, reasons=reasons)

        await self._edit_folder(data_source, edit)

    async def _moving_standalone(self, *, data_source: str, datasets: list[SlayerDataset],
                                 write: Callable[[], Awaitable[Any]]) -> None:
        """Delete ``datasets``' standalone rows, then ``write`` the document taking them; any failure restores them."""
        try:
            for dataset in datasets:
                await self._delete_dataset_row(data_source=data_source, name=dataset.name)
            await write()
        except BaseException:  # cancellation too: the moved rows must come back
            for dataset in datasets:
                await self._save_dataset_impl(dataset)
            raise

    async def standalone_datasets_of(self, *, text: str, data_source: str, names: list[str]) -> list[SlayerDataset]:
        """Datasets ``names`` of document ``text`` (its ``SLAYER`` entries applied) as unsaved standalone datasets."""
        name = str((parse_document_text(text) or {}).get("name"))
        checked_document(text=text, name=name)
        datasource = await self.get_datasource(data_source)
        decomposed = decompose(text=text, name=name, data_source=data_source,
                               ds_type=datasource.type if datasource is not None else None,
                               granularities=datasource.granularities if datasource is not None else [])
        wanted = {n.casefold() for n in names}
        return [d.model_copy(deep=True, update={"semantic_model": None})
                for d in decomposed.datasets if d.name.casefold() in wanted]

    async def _check_document_namespace(self, *, name: str, data_source: str, datasets: list[str],
                                        metrics: list[str], moving: AbstractSet[str] = frozenset()) -> None:
        """Refuse a dataset or model-scoped metric name the datasource already uses elsewhere, in any case; ``moving``
        names datasets this write moves into the document."""
        owner = f"semantic model {name!r}"
        if self._supports_stored_format():
            taken, other_metrics = await self._namespace_of(data_source, besides=name, moving=moving)
        else:
            taken, other_metrics = await self._document_namespace(data_source, besides=name, moving=moving)
        for dataset in datasets:
            if dataset.casefold() in taken:
                raise NamespaceCollisionError(name=dataset, owner=owner, existing=taken[dataset.casefold()],
                                              data_source=data_source)
        own = {d.casefold(): f"dataset {d!r} of {owner}" for d in datasets}
        for metric in metrics:
            existing = other_metrics.get(metric.casefold()) or taken.get(metric.casefold()) or own.get(metric.casefold())
            if existing is not None:
                raise NamespaceCollisionError(name=metric, owner=owner, existing=existing, data_source=data_source)

    async def _document_namespace(self, data_source: str, *, besides: str,
                                  moving: AbstractSet[str]) -> tuple[dict[str, str], dict[str, str]]:
        """The dataset and model-scoped metric names (case-folded) the datasource's standalone datasets and its
        documents other than ``besides`` hold, each with what holds it."""
        taken: dict[str, str] = {n.casefold(): f"standalone dataset {n!r}"
                                 for ds, n in await self._standalone_identities()
                                 if ds == data_source and n.casefold() not in moving}
        others = [(n, t) for n, t in [
            (n, await self._readable_text(data_source=data_source, name=n))
            for ds, n in await self._list_semantic_model_identities() if ds == data_source and n != besides] if t]
        datasource = await self.get_datasource(data_source)
        other_metrics: dict[str, str] = {}
        for other, text in others:
            with contextlib.suppress(Exception):
                index = build_index(data_source=data_source, documents=[(other, text)], standalone=[],
                                    ds_type=datasource.type if datasource else None,
                                    granularities=datasource.granularities if datasource else [])
                taken.update({k.casefold(): f"dataset {d.name!r} of semantic model {other!r}"
                              for k, d in index.datasets.items()})
                other_metrics.update({m.name.casefold(): f"metric {m.name!r} of semantic model {other!r}"
                                      for m in index.stored_metrics.get(other, [])})
        return taken, other_metrics

    async def _namespace_of(self, data_source: str, *, besides: str,
                            moving: AbstractSet[str]) -> tuple[dict[str, str], dict[str, str]]:
        """:meth:`_document_namespace` on the stored format, read from the datasource's index."""
        index = await self._document_index(data_source)
        taken = {k.casefold(): f"dataset {k!r} of semantic model {o!r}"
                 for k, o in index.owners.items() if o != besides and k.casefold() not in moving}
        metrics = {m.name.casefold(): f"metric {m.name!r} of semantic model {doc!r}"
                   for doc, held in index.stored_metrics.items() if doc != besides for m in held}
        return taken, metrics

    async def _reading(self, data_source: str) -> Reading:
        datasource = await self.get_datasource(data_source)
        ds_type = datasource.type if datasource is not None else None
        return Reading(data_source=data_source, ds_type=ds_type,
                       granularities=datasource.granularities if datasource is not None else [],
                       reader=dialect_for_ds_type(ds_type).sqlglot_name)

    async def _legacy_members(self, names: Sequence[str], *, data_source: str) -> dict[str, SlayerDataset]:
        """The 2.0 standalone datasets among ``names``, by case-folded name."""
        legacy = (await self._document_index(data_source)).legacy
        out: dict[str, SlayerDataset] = {}
        for name in names:
            if name in legacy:
                dataset = await self.get_dataset(name, data_source=data_source)
                if dataset is not None:
                    out[name.casefold()] = dataset
        return out

    async def _moved_datasets(self, names: Sequence[str], *, data_source: str) -> list[SlayerDataset]:
        """Datasets ``names`` of any model of the datasource, as loaded."""
        out = []
        for name in names:
            dataset = await self.get_dataset(name, data_source=data_source)
            if dataset is None:
                raise ValueError(f"Dataset {name!r} not found in datasource {data_source!r}")
            out.append(dataset)
        return out

    async def create_semantic_model(self, *, data_source: str, name: str | None = None, content: str | dict[str, Any] | None = None,
                                    datasets: list[str] | None = None, layout: str | None = None,
                                    warnings_out: list[SlayerWarning] | None = None) -> None:
        """Create document ``name`` (default: the content's own ``name``) from Ossie ``content`` (text or mapping), or
        from the standalone ``datasets``, which move into it under the same names; ``layout`` (``flat`` or ``split``)
        stores it so, else content keeps its layout and datasets are split."""
        if (content is None) == (datasets is None):
            raise ValueError("Give a semantic model either its Ossie content or the standalone datasets it takes")
        self._check_layout(layout)
        if content is not None:
            await self._create_from_content(data_source=data_source, name=name, content=content, layout=layout,
                                            warnings_out=warnings_out)
            return
        if name is None:
            raise ValueError("A semantic model made from standalone datasets needs a name")
        await self._create_from_datasets(data_source=data_source, name=name, datasets=datasets or [], layout=layout,
                                         warnings_out=warnings_out)

    async def _create_from_content(self, *, data_source: str, name: str | None, content: str | dict[str, Any],
                                   layout: str | None, warnings_out: list[SlayerWarning] | None) -> None:
        text = content if isinstance(content, str) else yaml.safe_dump(content, sort_keys=False, allow_unicode=True)
        text, deprecations = fresh_document_text(text)
        name = name or _document_name(text)
        await self._refuse_datasource_model_name(name, data_source=data_source)
        await self.save_semantic_model_text(data_source=data_source, name=name, text=text, warnings_out=warnings_out)
        report_save_warnings(warnings_out, deprecations)
        if layout is not None:
            await self.edit_semantic_model(name, data_source=data_source, layout=layout)

    async def _create_from_datasets(self, *, data_source: str, name: str, datasets: list[str], layout: str | None,
                                    warnings_out: list[SlayerWarning] | None) -> None:
        if self._supports_stored_format():
            self._check_model_name(name)
            if (data_source, name) in await self.list_semantic_models(data_source):
                raise NamespaceCollisionError(name=name, owner=f"semantic model {name!r}",
                                              existing=f"semantic model {name!r}", data_source=data_source)
            await self._move_into(name, data_source=data_source, names=datasets or [], create=True,
                                  then=(lambda model: model.set_layout(layout)) if layout is not None else None)
            report_save_warnings(warnings_out, await self.ontology_mismatches(data_source=data_source,
                                                                              datasets=list(datasets or [])))
            return
        moved = await self._standalone_members(datasets or [], data_source=data_source)
        reader = await self._reader(data_source)
        doc = with_datasets({"version": OSSIE_VERSION, "name": name, "datasets": []}, moved, reader=reader)
        reasons = ossie_validity_errors(doc)
        if reasons:
            raise OssieDocumentInvalidError(name=name, reasons=reasons)
        await self.adopt_semantic_model(data_source=data_source, name=name, replacing=[d.name for d in moved],
                                        text=yaml.safe_dump(doc, sort_keys=False, allow_unicode=True),
                                        warnings_out=warnings_out)

    def _check_layout(self, layout: str | None) -> None:
        if layout is None:
            return
        if layout not in LAYOUTS:
            raise ValueError(f"layout {layout!r} is not one of {', '.join(LAYOUTS)}")
        if not self._supports_stored_format():
            raise ValueError(f"layout {layout!r}: this storage backend keeps no model layout")

    async def _refuse_datasource_model_name(self, name: str, *, data_source: str) -> None:
        """A new document may not take the name of the datasource's existing datasource model."""
        if self._supports_stored_format() and name == data_source and (
                (data_source, name) in await self.list_semantic_models(data_source)):
            raise NamespaceCollisionError(name=name, owner=f"semantic model {name!r}",
                                          existing=f"the datasource model {name!r}", data_source=data_source)

    async def _move_into(self, name: str, *, data_source: str, names: Sequence[str], create: bool,
                         then: Callable[[Any], None] | None = None) -> None:
        """Move datasets ``names`` of any model of the datasource into model ``name``; ``then(model)`` edits it after."""
        moving = await self._moved_datasets(names, data_source=data_source)
        current = await self._resolved_text(data_source=data_source, name=name)
        members = [d.name for d in moving]
        if current is not None:
            members += [d["name"] for d in parse_document_text(current).get("datasets") or []]
        await self._check_document_namespace(name=name, data_source=data_source, datasets=members, metrics=[],
                                             moving={n.casefold() for n in names})
        legacy = await self._legacy_members(names, data_source=data_source)
        reading = await self._reading(data_source)

        def edit(ws: Workspace) -> None:
            move_datasets(ws, target=name, names=names, legacy=legacy, reading=reading, create=create)
            model = ws.model(name)
            if then is not None and model is not None:
                then(model)

        await self._edit_folder(data_source, edit, retired=[d.name for d in legacy.values()])

    async def _standalone_members(self, names: list[str], *, data_source: str) -> list[SlayerDataset]:
        out = []
        for name in names:
            if await self._owner_of(name, data_source=data_source) is not None:
                raise ValueError(f"Dataset {name!r} already belongs to a semantic model")
            dataset = await self.get_dataset(name, data_source=data_source)
            if dataset is None:
                raise ValueError(f"Dataset {name!r} not found in datasource {data_source!r}")
            out.append(dataset)
        return out

    async def respelled_document(self, doc: dict[str, Any], *, data_source: str) -> tuple[dict[str, Any], bool]:
        """``doc`` (a document of ``data_source``) in its current stored form when an expression spells its dialect
        entries ``dialects``, and whether one does; ``OssieDocumentInvalidError`` when one spells them both ways."""
        conflicts = expression_key_conflicts(doc)
        if conflicts:
            raise OssieDocumentInvalidError(name=str(doc.get("name")), reasons=conflicts)
        if not uses_earlier_expression_key(doc):
            return doc, False
        return upgraded_document(doc, reader=await self._reader(data_source)), True

    async def _reader(self, data_source: str) -> str:
        datasource = await self.get_datasource(data_source)
        return dialect_for_ds_type(datasource.type if datasource is not None else None).sqlglot_name

    async def edit_semantic_model(self, name: str, *, data_source: str, description: Any = UNSET,
                                  ai_context: Any = UNSET, metrics: list[dict[str, Any]] | None = None,
                                  remove_metrics: list[str] | None = None,
                                  relationships: list[dict[str, Any]] | None = None,
                                  remove_relationships: list[str] | None = None,
                                  add_datasets: list[str] | None = None, layout: str | None = None,
                                  warnings_out: list[SlayerWarning] | None = None) -> None:
        """Edit document ``name`` in place: its description and AI context, upserted or removed model-scoped metrics and
        relationships, datasets moved into it (standalone ones; on the stored format, of any model), and its
        ``layout`` (``flat`` or ``split``). Every model-scoped metric written is checked first; the ones it drops leave
        every memory's tags."""
        self._check_layout(layout)
        stored = self._supports_stored_format()
        text = await self._resolved_text(data_source=data_source, name=name)
        datasource = await self.get_datasource(data_source)
        reader = dialect_for_ds_type(datasource.type if datasource is not None else None).sqlglot_name
        current, adding = await self._model_being_edited(name, data_source=data_source, text=text,
                                                         datasource=datasource, adding=list(add_datasets or []))
        held = {d.name.casefold() for d in current.datasets}
        adding = [n for n in adding if n.casefold() not in held]
        moved = await (self._moved_datasets(adding, data_source=data_source) if stored
                       else self._standalone_members(adding, data_source=data_source))
        spellings = Spellings(stored=False)
        specs = [metric_spec({**m, "expression": fresh_expression(m.get("expression"), spellings)})
                 if isinstance(m, dict) else metric_spec(m) for m in metrics or []]
        members = [*current.datasets, *moved]
        other_metrics = [m for m in await self.list_model_scoped_metrics(data_source) if m.semantic_model != name]
        others = [m.name for m in other_metrics]
        kept = [m.name for m in current.metrics if m.name.casefold() not in {
            n.casefold() for n in [*(remove_metrics or []), *(s["name"] for s in specs)]}]
        kept_metrics = [m for m in current.metrics if m.name in kept]
        scope = DocumentScope(
            fields={d.name.casefold(): {f.name.casefold() for f in d.fields} for d in members},
            dataset_metrics={d.name.casefold(): {m.name.casefold() for m in d.metrics} for d in members},
            datasource_datasets={n.casefold() for ds, n in await self._list_all_dataset_identities() if ds == data_source},
            model_metrics={n.casefold() for n in [*others, *kept, *(s["name"] for s in specs)]},
            # Chain warnings may run through a metric this edit replaces; the graph re-derives the live ones.
            unevaluable=unevaluable_targets(
                [*other_metrics, *(m for m in kept_metrics if m.name.casefold() not in current.chained)],
                datasets=members),
            metric_graph=metric_graph([*other_metrics, *kept_metrics]),
            datasets={d.name.casefold(): d for d in members},
        )
        written = [MetricSpec(s, slayer_only=check_model_metric(name=s["name"], text=MetricSpec(s, slayer_only=False).text,
                                                                scope=scope)) for s in specs]
        readable = [*other_metrics, *kept_metrics, *(ModelScopedMetric(
            name=w.name, semantic_model=name, data_source=data_source, expression=w.text) for w in written)]
        for w in written:
            check_model_metric_filters(name=w.name, text=w.text, datasets=members, metrics=readable, dialect=reader)
        dependencies = {m.name.casefold(): expression_datasets(m.expression)[1] for m in current.metrics
                        if m.name.casefold() in {k.casefold() for k in kept}}
        dependencies.update({w.name.casefold(): expression_datasets(w.text)[1] for w in written})
        metric_cycle({k: v & set(dependencies) for k, v in dependencies.items()})
        await self._check_document_namespace(
            name=name, data_source=data_source, datasets=[d.name for d in members],
            metrics=[*kept, *(w.name for w in written)], moving={d.name.casefold() for d in moved})

        edited = partial(_valid_edited_document, name=name, reader=reader, description=description, ai_context=ai_context,
                         metrics=written, remove_metrics=remove_metrics or [], relationships=relationships or [],
                         remove_relationships=remove_relationships or [])
        if stored:
            await self._edit_stored_model(name, data_source=data_source, edited=edited, moved=moved, adding=adding,
                                          create=text is None, layout=layout, reader=reader)
        else:
            def patch(raw: str) -> str:
                return edit_text(raw, lambda doc: edited(with_datasets(doc, moved, reader=reader)))

            assert text is not None  # only the stored format's datasource model is edited before it has a text
            await self._guard_document(change=f"Editing semantic model {name!r}", data_source=data_source, name=name,
                                       text=patch(text))
            await self._moving_standalone(data_source=data_source, datasets=moved,
                                          write=lambda: self._patch_semantic_model_text(
                                              data_source=data_source, name=name, patch=patch))
        await self._strip_dropped_metrics(data_source=data_source, name=name, before=[m.name for m in current.metrics])
        report_save_warnings(warnings_out, [*spellings.report(), *await self.ontology_mismatches(
            data_source=data_source, datasets=[d.name for d in members])])

    async def _edit_stored_model(self, name: str, *, data_source: str, edited: Callable[[dict[str, Any]], dict[str, Any]],
                                 moved: list[SlayerDataset], adding: list[str], create: bool, layout: str | None,
                                 reader: str) -> None:
        """Stored-format half of ``edit_semantic_model``: guard the edited document, then write it in one edit."""
        def then(model: Any) -> None:
            model.document = edited(model.document)
            if layout is not None:
                model.set_layout(layout)

        found = await self.semantic_model_document(name, data_source=data_source)
        before = found[1] if found is not None else {"version": OSSIE_VERSION, "name": name, "datasets": []}
        await self._guard_document(change=f"Editing semantic model {name!r}", data_source=data_source, name=name,
                                   text=document_text(edited(with_datasets(before, moved, reader=reader))))
        await self._move_into(name, data_source=data_source, names=adding, create=create, then=then)

    async def _model_being_edited(self, name: str, *, data_source: str, text: str | None,
                                  datasource: DatasourceConfig | None,
                                  adding: list[str]) -> tuple[Decomposition, list[str]]:
        """Model ``name`` decomposed, and the datasets to add to it: on the stored format, a datasource model not yet
        written also takes in its datasource's 2.0 standalone datasets."""
        if text is not None:
            return decompose(text=text, name=name, data_source=data_source,
                             ds_type=datasource.type if datasource is not None else None,
                             granularities=datasource.granularities if datasource is not None else [],
                             stored=True), adding
        if not self._supports_stored_format() or name != data_source:
            raise SemanticModelNotFoundError(name, data_source=data_source)
        index = await self._document_index(data_source)
        adding = adding + [n for ds, n in await self._standalone_identities()
                           if ds == data_source and n in index.legacy and n not in adding]
        return Decomposition(name=name, data_source=data_source, datasets=[], metrics=[]), adding

    async def delete_semantic_model(self, name: str, data_source: str | None = None) -> bool:
        """Delete a document, cascading every member's embeddings and memory entities; ``False`` when absent."""
        if not self._supports_semantic_models():
            raise self._unsupported()
        target = await self._resolve_document(name, data_source)
        if target is None:
            return False
        ds, name = target
        await self._guard_dependents(change=f"Deleting semantic model {name!r}", data_source=ds,
                                   changed=lambda scope: scope.with_document(name, None))
        return await self._drop_document(data_source=ds, name=name)

    async def _drop_document(self, *, data_source: str, name: str) -> bool:
        """Delete document ``name`` (on the stored format, with the 2.0 datasets its datasource model presents),
        cascading every member's and model-scoped metric's embeddings and every member's memory entities; ``False``
        when absent."""
        index = await self._document_index(data_source)
        members = [d.name for k, d in index.datasets.items() if index.owners.get(k) == name]
        metrics = [m.name for m in index.stored_metrics.get(name, [])]
        if self._supports_stored_format():
            legacy = [n for d, n in await self._standalone_identities()
                      if d == data_source and index.owners.get(n) == name and n in index.legacy]
            members += legacy

            def edit(ws: Workspace) -> bool:
                found = name in ws.layout.models or name in ws.layout.unreadable
                if found:
                    ws.delete(name)
                return found or bool(legacy)

            if not await self._edit_folder(data_source, edit, retired=legacy):
                return False
        elif not await self._delete_semantic_model_row(data_source=data_source, name=name):
            return False
        for entity in [*members, *metrics]:
            await self.delete_embeddings_for_canonical(canonical_id_prefix=f"{data_source}.{entity}")
        for member in members:
            await self.strip_dangling_entities_from_memories(canonical_id=f"{data_source}.{member}")
        for metric in metrics:
            await self.strip_dangling_entities_from_memories(canonical_id=entity_reference(data_source, metric))
        return True

    async def _document_metric_names(self, *, data_source: str, name: str) -> list[str]:
        """The model-scoped metrics document ``name`` of ``data_source`` declares."""
        return [m.name for m in await self.list_model_scoped_metrics(data_source) if m.semantic_model == name]

    async def _strip_dropped_metrics(self, *, data_source: str, name: str, before: list[str]) -> None:
        """Strip from every memory's tags each metric of ``before`` that document ``name`` no longer declares."""
        after = {n.casefold() for n in await self._document_metric_names(data_source=data_source, name=name)}
        for metric in before:
            if metric.casefold() not in after:
                await self.strip_dangling_entities_from_memories(canonical_id=entity_reference(data_source, metric))

    async def store_upgraded_model(self, name: str, *, data_source: str, read: dict[str, Any],
                                   upgraded: dict[str, Any]) -> bool:
        """Store model ``name`` as ``upgraded``, each unchanged part as written, while it still resolves to ``read``;
        whether it did."""
        if self._supports_stored_format():
            def edit(ws: Workspace) -> bool:
                model = ws.model(name)
                if model is None or model.document != read:
                    return False
                model.document = copy.deepcopy(upgraded)
                return True

            return bool(await self._edit_folder(data_source, edit))

        def patch(current: str) -> str:
            return edit_text(current, lambda _doc: upgraded) if parse_document_text(current) == read else current

        written = await self._patch_semantic_model_text(data_source=data_source, name=name, patch=patch)
        return parse_document_text(written) == upgraded

    async def semantic_model_document(self, name: str, data_source: str) -> tuple[str, dict[str, Any]] | None:
        """Model ``name``'s stored text and its resolved document (a split model's datasets inlined); ``None`` when
        absent. Raises ``OssieDocumentInvalidError`` when it does not resolve."""
        if self._supports_stored_format():  # one read: the text and what it resolves to are of one revision
            found = self._model_in(await self._read_folder(data_source), name=name)
            return (found[0], parse_document_text(document_text(found[1]))) if found is not None else None
        text = await self.get_semantic_model_text(name, data_source=data_source)
        return (text, parse_document_text(text)) if text is not None else None

    async def semantic_model_members(self, name: str, data_source: str) -> list[str]:
        """The datasets model ``name`` holds, in document order."""
        index = await self._document_index(data_source)
        return [dataset for dataset, owner in index.members.items() if owner == name]

    async def semantic_model_owner(self, name: str, data_source: str) -> str | None:
        """The document declaring dataset ``name``, ``None`` for a standalone or absent one."""
        return (await self._document_index(data_source)).owners.get(name)

    async def list_model_scoped_metrics(self, data_source: str) -> list[ModelScopedMetric]:
        """``data_source``'s loadable model-scoped metrics, in document order."""
        return [m.model_copy(deep=True) for m in (await self._document_index(data_source)).metrics.values()]

    # ---- ontology and mapping documents ------------------------------------

    def _supports_ontologies(self) -> bool:
        return type(self)._get_ontology_text_impl is not StorageBackend._get_ontology_text_impl

    def _ontologies_unsupported(self) -> OntologiesUnsupportedError:
        return OntologiesUnsupportedError(backend=type(self).__name__)

    def _require_ontologies(self) -> None:
        if not self._supports_ontologies():
            raise self._ontologies_unsupported()

    async def _save_ontology_text_impl(self, *, name: str, text: str) -> None:
        """Durably store an ontology's text verbatim (backends implement this to support ontologies)."""
        raise self._ontologies_unsupported()

    async def _get_ontology_text_impl(self, *, name: str) -> str | None:
        raise self._ontologies_unsupported()

    async def _write_ontology_text_if_unchanged(self, *, name: str, expected: str, text: str) -> bool:
        """Store ontology ``name`` as ``text`` when it still reads ``expected``; ``False`` on a conflict."""
        if await self._get_ontology_text_impl(name=name) != expected:
            return False
        await self._save_ontology_text_impl(name=name, text=text)
        return True

    async def _list_ontology_names(self) -> list[str]:
        """Every stored ontology name; a backend without ontologies lists none. Every ontology or mapping change must
        change ``graph_fingerprint``."""
        await asyncio.sleep(0)
        return []

    async def _delete_ontology_row(self, *, name: str) -> bool:
        raise self._ontologies_unsupported()

    async def _save_ontology_mapping_text_impl(self, *, data_source: str, name: str, text: str) -> None:
        raise self._ontologies_unsupported()

    async def _get_ontology_mapping_text_impl(self, *, data_source: str, name: str) -> str | None:
        raise self._ontologies_unsupported()

    async def _list_ontology_mapping_identities(self) -> list[tuple[str, str]]:
        await asyncio.sleep(0)
        return []

    async def _delete_ontology_mapping_row(self, *, data_source: str, name: str) -> bool:
        raise self._ontologies_unsupported()

    async def list_ontologies(self) -> list[str]:
        """Every stored ontology's name."""
        return sorted(await self._list_ontology_names()) if self._supports_ontologies() else []

    async def get_ontology_text(self, name: str) -> str | None:
        """A stored ontology's text as written; ``None`` when absent."""
        self._require_ontologies()
        _validate_path_component(name, kind=ONTOLOGY_NAME)
        return await self._get_ontology_text_impl(name=name)

    async def save_ontology_text(self, *, name: str, text: str,
                                 warnings_out: list[SlayerWarning] | None = None) -> None:
        """Store ontology ``name`` verbatim after its checks; refused when it would break a stored mapping. The
        ontology mismatches of the mappings using it go to ``warnings_out``."""
        _validate_path_component(name, kind=ONTOLOGY_NAME)
        self._require_ontologies()
        data, reasons = read_ontology(text)
        reasons = reasons or stored_name_reasons(data, name=name) or colliding_name_reasons(
            name, stored=await self._list_ontology_names())
        if isinstance(data, dict) and CONCEPTS in data:
            await self._guard_dependents(change=f"Saving ontology {name!r}", own=reasons,
                                       changed=lambda scope: scope.with_ontology(name, data))
        if reasons:
            raise OntologyDocumentInvalidError(name=name, reasons=reasons)
        await self._save_ontology_text_impl(name=name, text=text)
        report_save_warnings(warnings_out, [*await self.ontology_mismatches(ontology=name),
                                            *entry_warnings(Ontology.of(data))])

    async def delete_ontology(self, name: str) -> bool:
        """Delete ontology ``name``; refused while a stored mapping resolves against it; ``False`` when absent."""
        self._require_ontologies()
        _validate_path_component(name, kind=ONTOLOGY_NAME)
        text = await self._get_ontology_text_impl(name=name)
        if text is None:
            return False
        if loaded_ontology(text)[0] is not None:
            await self._guard_dependents(change=f"Deleting ontology {name!r}",
                                       changed=lambda scope: scope.with_ontology(name, None))
        return await self._delete_ontology_row(name=name)

    async def edit_ontology(self, name: str, *, warnings_out: list[SlayerWarning] | None = None, **edits: Any) -> None:
        """Apply ``edited_ontology``'s edits to ontology ``name`` and save it through every check."""
        text = await self.get_ontology_text(name)
        if text is None:
            raise ValueError(f"Ontology {name!r} not found")
        unloadable = loaded_ontology(text)[1]
        if unloadable is not None:
            raise OntologyDocumentInvalidError(name=name, reasons=[unloadable])
        current = upgraded_ontology_text(text) if is_old_shape(text) else text
        await self.save_ontology_text(name=name, text=edited_ontology(current, **edits), warnings_out=warnings_out)

    async def list_ontology_mappings(self, data_source: str | None = None) -> list[tuple[str, str]]:
        """Every stored mapping as ``(data_source, name)``, of ``data_source`` when given."""
        if not self._supports_ontologies():
            return []
        return sorted(i for i in await self._list_ontology_mapping_identities() if data_source in (None, i[0]))

    async def get_ontology_mapping_text(self, name: str, data_source: str) -> str | None:
        """A stored mapping's text as written; ``None`` when absent."""
        self._require_ontologies()
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        _validate_path_component(name, kind=MAPPING_NAME)
        return await self._get_ontology_mapping_text_impl(data_source=data_source, name=name)

    async def save_ontology_mapping_text(self, *, data_source: str, name: str, text: str,
                                         warnings_out: list[SlayerWarning] | None = None) -> list[str]:
        """Store mapping ``name`` of ``data_source`` verbatim once it resolves; the informational notes of the save.
        Its ontology mismatches go to ``warnings_out``."""
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        _validate_path_component(name, kind=MAPPING_NAME)
        self._require_ontologies()
        if await self.get_datasource(data_source) is None:
            raise ValueError(f"Datasource {data_source!r} not found; a mapping belongs to a stored datasource")
        data = checked_mapping_shape(text, name=name, data_source=data_source)
        resolution = check_mapping(data, scope=await self._datasource_scope(data_source))
        reasons = [str(p) for p in resolution.problems] + pair_reasons(
            data, others=await self._other_mappings(data_source, name=name))
        if reasons:
            raise OntologyMappingInvalidError(name=name, data_source=data_source, reasons=reasons)
        await self._save_ontology_mapping_text_impl(data_source=data_source, name=name, text=text)
        report_save_warnings(warnings_out, await self.ontology_mismatches(data_source=data_source, mapping=name))
        note = resolution.note(name)
        return [note] if note else []

    async def edit_ontology_mapping(self, name: str, *, data_source: str,
                                    warnings_out: list[SlayerWarning] | None = None, **edits: Any) -> list[str]:
        """Apply ``edited_mapping``'s edits to mapping ``name`` of ``data_source`` and save it through every check."""
        text = await self.get_ontology_mapping_text(name, data_source)
        if text is None:
            raise ValueError(f"Mapping {name!r} not found in datasource {data_source!r}")
        return await self.save_ontology_mapping_text(data_source=data_source, name=name,
                                                     text=edited_mapping(text, **edits), warnings_out=warnings_out)

    async def delete_ontology_mapping(self, name: str, data_source: str) -> bool:
        """Delete a stored mapping; ``False`` when absent."""
        self._require_ontologies()
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        _validate_path_component(name, kind=MAPPING_NAME)
        return await self._delete_ontology_mapping_row(data_source=data_source, name=name)

    async def ontology_mapping_problems(self, name: str, data_source: str) -> list[str]:
        """Why stored mapping ``name`` of ``data_source`` does not resolve now; empty when it does."""
        text = await self.get_ontology_mapping_text(name, data_source)
        if text is None:
            raise ValueError(f"Mapping {name!r} not found in datasource {data_source!r}")
        return await self._stored_mapping_problems(text, data_source=data_source, name=name)

    async def _stored_mapping_problems(self, text: str, *, data_source: str, name: str,
                                       scope: DatasourceScope | None = None,
                                       others: list[tuple[str, Any]] | None = None) -> list[str]:
        try:
            data = checked_mapping_shape(text, name=name, data_source=data_source)
        except OntologyMappingInvalidError as exc:
            return exc.reasons
        resolution = check_mapping(data, scope=scope or await self._datasource_scope(data_source))
        if others is None:
            others = await self._other_mappings(data_source, name=name)
        return [str(p) for p in resolution.problems] + pair_reasons(data, others=others)

    async def _stored_mappings(self, data_source: str) -> list[tuple[str, Any]]:
        """The ``(name, data)`` of every stored mapping of ``data_source``."""
        return [(n, stored_data(await self._get_ontology_mapping_text_impl(data_source=d, name=n)))
                for d, n in await self._list_ontology_mapping_identities() if d == data_source]

    async def _other_mappings(self, data_source: str, *, name: str) -> list[tuple[str, Any]]:
        return [(n, d) for n, d in await self._stored_mappings(data_source) if n != name]

    async def load_ontology_mappings(self, *, data_source: str | None = None) -> Loaded[StoredMapping]:
        """Every stored mapping that resolves (of ``data_source`` when given), and the ones that do not."""
        loaded: list[StoredMapping] = []
        errors: list[StoredDocumentLoadError] = []
        scopes: dict[str, DatasourceScope] = {}
        peers: dict[str, list[tuple[str, Any]]] = {}
        for ds, name in await self.list_ontology_mappings(data_source):
            text = await self._get_ontology_mapping_text_impl(data_source=ds, name=name)
            if text is None:
                continue
            if ds not in scopes:
                scopes[ds] = await self._datasource_scope(ds)
                peers[ds] = await self._stored_mappings(ds)
            problems = await self._stored_mapping_problems(text, data_source=ds, name=name, scope=scopes[ds],
                                                           others=[(n, d) for n, d in peers[ds] if n != name])
            if problems:
                errors.append(StoredDocumentLoadError(kind="ontology_mapping", name=name, data_source=ds,
                                                      cause=ValueError("; ".join(problems))))
            else:
                loaded.append(StoredMapping(name=name, data_source=ds, text=text))
        return loaded, errors

    async def load_ontologies(self) -> Loaded[StoredOntology]:
        """Every stored ontology that loads, and the ones that do not; a load never rewrites one."""
        loaded: list[StoredOntology] = []
        errors: list[StoredDocumentLoadError] = []
        for name in await self.list_ontologies():
            text = await self.get_ontology_text(name)
            if text is None:
                continue
            data, reason = self._loaded_ontology(name, text)
            if data is not None:
                loaded.append(StoredOntology(name=name, data=data))
            else:
                errors.append(StoredDocumentLoadError(kind="ontology", name=name, data_source=None,
                                                      cause=ValueError(reason)))
        return loaded, errors

    def _loaded_ontology(self, name: str, text: str) -> tuple[dict[str, Any] | None, str | None]:
        """``loaded_ontology``, warning once when ``text`` loads upgraded from the shape before Ossie 0.3.0."""
        data, reason = loaded_ontology(text)
        if data is not None and is_old_shape(text):
            self._warn_upgrade_needed(StoredUpgradeNeededWarning(document_kind="ontology", name=name))
        return data, reason

    async def stored_ontology_problems(self, name: str) -> list[str]:
        """Why stored ontology ``name`` cannot be loaded; empty when it can."""
        text = await self.get_ontology_text(name)
        if text is None:
            raise ValueError(f"Ontology {name!r} not found")
        reason = loaded_ontology(text)[1]
        return [reason] if reason else []

    async def ontology_use(self, data_source: str) -> StoredUse:
        """``data_source``'s mappings, the ontologies and semantic models they read, as this storage's caller sees
        them."""
        loaded, errors = await self.load_ontology_mappings(data_source=data_source)
        ontologies = {o.name: o.data for o in (await self.load_ontologies())[0]}
        datasets, _ = await self.load_datasets(data_source=data_source)
        documents = {n: [d for d in datasets if d.semantic_model == n]
                     for _, n in await self.list_semantic_models(data_source)}
        unresolved = []
        for error in errors:
            data = stored_data(await self.get_ontology_mapping_text(error.name, data_source))
            unresolved.append(UnresolvedMapping(name=error.name, ontology=ref_name(data, "ontology_ref"),
                                                problems=[error.cause_text]))
        mappings = [MappingDocument(name=m.name, data=data) for m in loaded
                    if isinstance(data := stored_data(m.text), dict)]
        return StoredUse(data_source=data_source, ontologies=ontologies, documents=documents, datasets=datasets,
                         mappings=mappings, unresolved=unresolved)

    async def ontology_mismatches(self, *, data_source: str | None = None, mapping: str | None = None,
                                  ontology: str | None = None,
                                  datasets: Iterable[str] | None = None,
                                  ) -> list[OntologyMismatchWarning | RuleNotEvaluatedWarning]:
        """The identifier and multiplicity mismatches of the stored mappings (of ``data_source``, named ``mapping``,
        of ``ontology``, on ``datasets``, when given), as save warnings; for ``mapping``, also the members it leaves
        unreadable."""
        identities = await self.list_ontology_mappings(data_source)
        wanted = {d.casefold() for d in datasets} if datasets is not None else None
        out: list[OntologyMismatchWarning | RuleNotEvaluatedWarning] = []
        for ds in sorted({ds for ds, n in identities if mapping in (None, n)}):
            use = await self.ontology_use(ds)
            for finding in model_findings(use):
                if (mapping is None or finding.mapping == mapping) and ontology in (None, finding.ontology) and (
                        wanted is None or (finding.dataset_name or "").casefold() in wanted):
                    out.append(finding.as_warning())
            if mapping is not None:
                out += [f.as_warning() for f in mapping_findings(use, mapping=mapping)]
        return out

    async def _datasource_scope(self, data_source: str) -> DatasourceScope:
        """What a mapping of ``data_source`` resolves against now."""
        ontologies: dict[str, dict[str, Any]] = {}
        unloadable: dict[str, str] = {}
        for name in await self._list_ontology_names():
            text = await self._get_ontology_text_impl(name=name)
            if text is None:
                continue
            data, reason = self._loaded_ontology(name, text)
            if data is not None:
                ontologies[name] = data
            elif reason is not None:
                unloadable[name] = reason
        index = await self._document_index(data_source)
        documents: dict[str, list[SlayerDataset]] = {
            n: [] for ds, n in (await self._list_semantic_model_identities() if self._supports_semantic_models() else [])
            if ds == data_source}
        for key, dataset in index.datasets.items():
            documents.setdefault(index.owners[key], []).append(dataset)
        loaded, _ = await self._peers(data_source=data_source)
        return DatasourceScope(data_source=data_source, ontologies=ontologies, documents=documents, datasets=loaded,
                               metrics={n: index.stored_metrics.get(n, []) for n in documents},
                               unloadable_ontologies=unloadable)

    async def _guard_dependents(self, *, change: str, changed: Callable[[DatasourceScope], DatasourceScope],
                                data_source: str | None = None, own: list[str] | None = None) -> list[BrokenDependent]:
        """Refuse ``change`` (``changed`` maps a scope to its state after it) when it breaks a stored mapping, of
        ``data_source`` when given, or a model-scoped metric of ``data_source``, listing the changed document's ``own``
        problems too; a database-driven change warns instead, and gets what it breaks."""
        identities = await self.list_ontology_mappings(data_source)
        sources = {ds for ds, _ in identities}
        metric_source = data_source if data_source is not None and any(
            (await self._document_index(data_source)).stored_metrics.values()) else None
        broken: list[BrokenDependent] = []
        if data_source is not None:
            before = await self._datasource_scope(data_source)
            broken += broken_composites(before=before, after=changed(before))
        for ds in sorted(sources | ({metric_source} if metric_source else set())):
            mappings = [(n, data) for d, n in identities if d == ds and isinstance(
                data := stored_data(await self._get_ontology_mapping_text_impl(data_source=d, name=n)), dict)]
            before = await self._datasource_scope(ds)
            after = changed(before)
            broken += broken_mappings(mappings, before=before, after=after)
            if ds == metric_source:
                broken += broken_model_metrics(before=before, after=after)
        report_broken(change=change, broken=broken, own=own)
        return broken

    async def _decomposed_document(self, *, data_source: str, name: str, text: str) -> Decomposition:
        datasource = await self.get_datasource(data_source)
        return decompose(text=text, name=name, data_source=data_source,
                         ds_type=datasource.type if datasource is not None else None,
                         granularities=datasource.granularities if datasource is not None else [])

    async def get_dataset_or_builtin(self, name: str, data_source: str | None = None) -> SlayerDataset | None:
        """``get_dataset``, falling back to a built-in dataset of the datasource (the only one when unnamed)."""
        dataset = await self.get_dataset(name, data_source=data_source)
        if dataset is not None or name != TIME_SPINE_DATASET:
            return dataset
        datasources = [data_source] if data_source is not None else await self.list_datasources()
        if len(datasources) != 1:
            return None
        return next(iter(await self.builtin_datasets(datasources[0], detailed=True)), None)

    @abstractmethod
    async def _save_dataset_impl(self, dataset: SlayerDataset) -> None:
        """Backend-specific durable write of ``dataset`` (backends implement this, not ``save_dataset``)."""

    @abstractmethod
    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        """Every saved ``(data_source, name)`` pair (backends pick the cheapest enumeration)."""

    async def dataset_names(self) -> set[str]:
        """Every saved dataset's name, in any datasource."""
        return {name for _, name in await self._list_all_dataset_identities()}

    @abstractmethod
    async def get_dataset(
        self,
        name: str,
        data_source: str | None = None,
    ) -> SlayerDataset | None: ...

    async def _load_raw_dataset_dict(
        self, *, name: str, data_source: str,
    ) -> dict | None:
        """The persisted dataset dict verbatim — no migration, no validation; ``None`` when absent. The legacy-``__`` rewrite reads sibling datasets raw through this to avoid recursing their load pipeline; YAML/SQLite override, the default ``None`` limits the rewrite to first-hop walks."""
        await asyncio.sleep(0)  # awaited protocol hook; async impls override
        return None

    async def _raw_datasource_dicts(self) -> dict[str, dict]:
        """Every stored datasource dict verbatim, keyed by the name ``get_datasource`` reads it under; backends without
        raw access store none."""
        await asyncio.sleep(0)
        return {}

    async def _write_raw_datasource_dict(self, *, name: str, data: dict) -> None:
        raise NotImplementedError

    async def _write_raw_dataset_dict(self, *, name: str, data_source: str, data: dict) -> None:
        raise NotImplementedError

    async def _raw_memory_dicts(self) -> dict[str, dict]:
        """Every stored memory dict verbatim; backends without raw access store none."""
        await asyncio.sleep(0)
        return {}

    async def _write_raw_memory_dict(self, *, memory_id: str, data: dict) -> None:
        raise NotImplementedError

    async def _custom_bucket_calls(self, *, data_sources: list[str]) -> Callable[[str], str]:
        """The text rewrite spelling a call of one of ``data_sources``' granularities ``date_trunc``."""
        units: set[str] = set()
        for name in data_sources:
            with contextlib.suppress(Exception):
                ds = await self.get_datasource(name)
                units |= set(ds.granularity_definitions) if ds is not None else set()
        return partial(custom_buckets_as_date_trunc, units=frozenset(units))

    async def _memory_data_sources(self, data: dict) -> list[str]:
        """The datasources a stored memory's query reads: its inline dataset's, else (no stored population) its pinned
        one, else those holding its root dataset."""
        inline_data_source, source = memory_source_dataset(data)
        if inline_data_source is not None:
            return [inline_data_source]
        identities = await self._list_all_dataset_identities()
        if memory_fallback_population(data, identities=identities)[0]:
            pinned = raw_memory_datasource(data, identities=identities)
            return [pinned] if pinned is not None else []
        source = _stored_spelling(source, identities=identities)
        return sorted({d for d, n in identities if n == source})

    async def _granularity_renames(self) -> Mapping[str, Renames]:
        """Each stored datasource's library-name granularity renames (storage P3.2), a function of the stored
        datasources alone, read once per top-level load; every load applies them in memory."""
        return (await self._stored_datasource_facts())[0]

    def _warn_pending_renames(self, name: str, data: Any) -> None:
        """Warn once per backend for each custom granularity of datasource ``name`` a library name now reserves."""
        logged: set[tuple[str, str]] | None = getattr(self, "_logged_granularity_renames", None)
        if logged is None:
            logged = set()
            setattr(self, "_logged_granularity_renames", logged)
        for old, new in pending_renames(data).items():
            if (name, old) not in logged:
                logged.add((name, old))
                logging.getLogger(__name__).warning(
                    "datasource %r: custom granularity %r is now a reserved library name; read as %r with every "
                    "reference to it (`slayer storage upgrade` stores the rename)", name, old, new,
                )

    async def _stored_datasource_facts(self) -> tuple[Mapping[str, Renames], Mapping[str, int]]:
        """The granularity rename table and each stored datasource config's version, from one read of the stored
        datasources per top-level load."""
        memo = _RENAME_PASS.get()
        if memo is not None and self in memo:
            return memo[self]
        table: dict[str, Renames] = {}
        versions: dict[str, int] = {}
        for name, data in (await self._raw_datasource_dicts()).items():
            if isinstance(data, dict):
                versions[name] = v if isinstance(v := data.get("version"), int) else 1
            renames = datasource_renames(data)
            if renames:
                table[name] = renames
            self._warn_pending_renames(name, data)
        facts = (table, MappingProxyType(versions))
        if memo is not None:
            memo[self] = facts
        return facts

    def _forget_granularity_renames(self) -> None:
        memo = _RENAME_PASS.get()
        if memo is not None:
            memo.pop(self, None)

    async def _with_library_granularities_renamed(self, *, name: str, data: Any) -> Any:
        """Stored datasource ``name``'s dict with each granularity a library name reserves renamed."""
        del name  # the renames are a function of the document alone
        await asyncio.sleep(0)
        return renamed_datasource(data) if isinstance(data, dict) else data

    async def _query_renames(self, probes: list[dict], *, data_source: str | None, below_gate: bool) -> list[Renames]:
        """The granularity renames of each datasource stored queries read (``data_source``, else as the memory dicts
        ``probes`` read): stored, else, below a rename gate, its loaded config's records."""
        table, stored = await self._stored_datasource_facts()
        if not table and not below_gate:
            return []
        if data_source is not None:
            read = [data_source]
        else:
            identities = await self._list_all_dataset_identities()
            priority = await self.get_datasource_priority()
            unstored = sorted({d for d, _ in identities} - set(table) - set(stored)) if below_gate else []
            read = [ds for ds in [*table, *unstored]
                    if any(_memory_in_datasource(p, data_source=ds, identities=identities, priority=priority)
                           for p in probes)]
        out: list[Renames] = []
        for ds in read:
            if ds in table or ds in stored:
                renames = table.get(ds)
            elif below_gate:
                renames = await self._loaded_renames(ds)
            else:
                renames = None
            if renames:
                out.append(renames)
        return out

    async def _loaded_renames(self, data_source: str) -> Renames | None:
        """The rename records of ``data_source``'s loaded config, for a backend without its stored dict."""
        loaded = await self.get_datasource(data_source)
        return datasource_renames(loaded.model_dump(mode="json")) if loaded is not None else None

    def _warn_upgraded(self, data_source: str, index: DocumentIndex) -> None:
        """One upgrade-needed warning per model ``index`` read in an older stored form."""
        for name in index.upgraded:
            self._warn_upgrade_needed(StoredUpgradeNeededWarning(document_kind="semantic_model", data_source=data_source,
                                                                 name=name))

    def _warn_upgrade_needed(self, payload: StoredUpgradeNeededWarning, *, pre_2_0: bool = False) -> None:
        """One upgrade-needed warning per document per storage instance; a 3.0 deprecation for a ``pre_2_0`` form."""
        if not _mark_shown(self, "_upgrade_warned", (payload.document_kind, payload.data_source, payload.name)):
            return
        if pre_2_0:
            deprecated_stored_upgrade(payload, removal="3.0")
        else:
            warnings.warn(SlayerStoredUpgradeNeededWarning(payload), stacklevel=outside_stacklevel())

    async def _cached_raw_dataset_dict(self, *, name: str, data_source: str) -> dict | None:
        """``_load_raw_dataset_dict``, read once per ``load_datasets`` pass (callers must not mutate it)."""
        memo = _RAW_PASS.get()
        if memo is None:
            return await self._load_raw_dataset_dict(name=name, data_source=data_source)
        read = memo.get((self, data_source, name))
        if read is None:
            read = memo[(self, data_source, name)] = asyncio.ensure_future(
                self._load_raw_dataset_dict(name=name, data_source=data_source))
        return await asyncio.shield(read)  # one waiter's cancellation must not fail the others

    async def _peer_dataset_dict(self, *, name: str, data_source: str) -> dict | None:
        """A peer's raw stored dataset, read once per pass, spelled in the current vocabulary."""
        return dataset_in(await self._cached_raw_dataset_dict(name=name, data_source=data_source), CURRENT_KEYS)

    def _forget_raw(self, *, data_source: str, name: str) -> None:
        """Drop ``(data_source, name)`` from the enclosing pass's raw reads after a write to it."""
        memo = _RAW_PASS.get()
        if memo is not None:
            memo.pop((self, data_source, name), None)

    async def delete_dataset(
        self,
        name: str,
        data_source: str | None = None,
    ) -> bool:
        """Delete one dataset by ``(data_source, name)`` and cascade-delete its embeddings. Bare ``name`` resolves via the priority list; ``False`` (no cascade) when no dataset matches."""
        target = await self._resolve_target_or_none(name, data_source=data_source)
        if target is None:
            return False
        resolved_data_source, resolved_name = target
        broken = await self.guard_dataset_deletion(name=resolved_name, data_source=resolved_data_source)
        owner = await self._owner_of(resolved_name, data_source=resolved_data_source)
        if owner is not None:
            deleted = await self._delete_document_dataset(data_source=resolved_data_source, document=owner,
                                                          name=resolved_name, broken=broken)
        else:
            deleted = await self._delete_dataset_row(
                data_source=resolved_data_source, name=resolved_name,
            )
        if deleted:
            self._forget_raw(data_source=resolved_data_source, name=resolved_name)
            canonical = f"{resolved_data_source}.{resolved_name}"
            await self.delete_embeddings_for_canonical(
                canonical_id_prefix=canonical,
            )
            await self.strip_dangling_entities_from_memories(
                canonical_id=canonical,
            )
            await self._drop_inbound_relationships(data_source=resolved_data_source, name=resolved_name)
        return deleted

    async def _drop_inbound_relationships(self, *, data_source: str, name: str) -> None:
        """Remove every relationship of the datasource's other datasets that targets the deleted dataset ``name``: one
        naming it in any case that no surviving dataset answers to."""
        loaded, _ = await self.load_datasets(data_source=data_source)
        surviving = {p.name.casefold() for p in loaded}
        gone = {name.casefold()} - surviving
        for peer in loaded:
            kept = [r for r in peer.relationships if r.to != name and r.to.casefold() not in gone]
            if len(kept) != len(peer.relationships):
                await self.save_dataset(peer.model_copy(update={"relationships": kept}), _validate=False)

    async def guard_dataset_deletion(self, *, name: str, data_source: str) -> list[BrokenDependent]:
        """Refuse deleting dataset ``name`` of ``data_source`` when that breaks a stored dependent; under a
        database-driven change, what it breaks. Deleting a document's last dataset deletes the document."""
        index = await self._document_index(data_source)
        owner = index.owners.get(name)
        last = owner is not None and sum(o == owner for o in index.owners.values()) <= 1
        return await self._guard_dependents(change=f"Deleting dataset {name!r}", data_source=data_source,
                                            changed=lambda scope: scope.with_document(owner, None) if last and owner
                                            else scope.with_dataset(name, None))

    async def _delete_document_dataset(self, *, data_source: str, document: str, name: str,
                                       broken: Sequence[BrokenDependent]) -> bool:
        """Remove dataset ``name`` from ``document`` (the document itself with its last dataset)."""
        index = await self._document_index(data_source)
        members = [d for k, d in index.owners.items() if d == document]
        if self._supports_stored_format():
            if name in index.legacy:
                return await self._delete_dataset_row(data_source=data_source, name=name)
            if len(members) <= 1:
                return await self._drop_document(data_source=data_source, name=document)
            await self._write_document_dataset(data_source=data_source, document=document, name=name,
                                               mutate=lambda _old: None, broken=broken)
            return True
        if len(members) <= 1:
            return await self._drop_document(data_source=data_source, name=document)
        await self._write_document_dataset(data_source=data_source, document=document, name=name,
                                           mutate=lambda _old: None, broken=broken)
        return True

    @abstractmethod
    async def _delete_dataset_row(
        self, *, data_source: str, name: str,
    ) -> bool:
        """Delete the persisted row for ``(data_source, name)`` (``True`` if removed); the embedding cascade is the public ``delete_dataset`` wrapper's job."""

    @abstractmethod
    async def update_field_sampled(
        self,
        *,
        data_source: str,
        dataset_name: str,
        field_name: str,
        sampled: str | None,
        sampled_values: list[str] | None,
        distinct_count: int | None,
    ) -> None:
        """Patch a field's ``sampled``/``sampled_values``/``distinct_count`` as one read-modify-write (``None`` drops the key; other fields untouched). Raises ``ValueError`` when the dataset or field is absent."""

    # ---- shared dataset lookup / load helpers ------------------------------

    async def _resolve_target_or_none(
        self,
        name: str,
        *,
        data_source: str | None,
    ) -> tuple[str, str] | None:
        """Sanitize inputs and resolve a bare ``name`` to its ``(data_source, name)`` identity via the priority list; ``None`` when ``data_source`` is omitted and no such bare name exists."""
        _validate_entity_name(name, kind="dataset name")
        if data_source is not None:
            _validate_path_component(data_source, kind="data_source")
            return (data_source, name)
        identity = await self.resolve_dataset_identity(name)
        if identity is None:
            return None
        return identity

    async def _apply_refinement_or_raise(
        self, *, name: str, data: dict, data_source: str,
    ) -> None:
        """Refine ``data`` against its live table through the loading engine's client (``CLIENT_SOURCE``).

        DOUBLE base fields require it: a missing datasource, or no loading engine, raises
        ``ValueError``. SQLite-INT widening is best-effort (warn and skip). No-op when neither applies.
        """
        needs_double = has_refineable_fields(data)
        needs_sqlite_int = has_sqlite_widenable_fields(data)
        if not (needs_double or needs_sqlite_int):
            return
        ds = await self.get_datasource(data_source)
        client_source = CLIENT_SOURCE.get()
        if ds is not None and client_source is None and needs_double:
            raise LiveRefinementRequiredError(
                f"Cannot migrate dataset {name!r}: its DOUBLE fields are refined against datasource "
                f"{data_source!r}, so the dataset must be loaded through a query engine "
                f"(SlayerQueryEngine(storage=...).storage)."
            )
        if ds is not None and client_source is not None:
            try:
                await refine_dict_with_live_schema(data, ds, client_source(ds))
            except Exception:
                # Unreachable DS: DOUBLE narrowing is required (propagate); INT
                # widening is advisory (persisted INT is safe) — warn and skip.
                if needs_double:
                    raise
                self._warn_skipped_int_probe(name=name, data_source=data_source)
            return
        if ds is None and needs_double:
            raise LiveRefinementRequiredError(
                f"Cannot migrate dataset {name!r}: datasource "
                f"{data_source!r} is unavailable for type "
                f"refinement. Restore the datasource entry or "
                f"remove the stale dataset file."
            )
        self._warn_skipped_int_probe(name=name, data_source=data_source)

    @staticmethod
    def _warn_skipped_int_probe(*, name: str, data_source: str) -> None:
        # Sanitize CR/LF before logging (log injection, S5145).
        safe_ds = data_source.replace("\r", "\\r").replace("\n", "\\n")
        safe_name = name.replace("\r", "\\r").replace("\n", "\\n")
        logging.getLogger(__name__).warning(
            "Datasource '%s' unavailable; skipping SQLite "
            "affinity probe for INT base fields on '%s'. "
            "Re-run `slayer ingest` once the datasource is "
            "back to widen any mis-typed fields.",
            safe_ds,
            safe_name,
        )

    async def _migrate_and_refine_on_load(
        self,
        *,
        name: str,
        data: Any,
        data_source: str,
    ) -> SlayerDataset:
        """A stored dataset dict upgraded in memory (``_loaded_dataset``) and validated; never written back."""
        return (await self._loaded_dataset(name=name, data=data, data_source=data_source))[0]

    async def _loaded_dataset(self, *, name: str, data: Any, data_source: str) -> tuple[SlayerDataset, bool]:
        """``_migrate_and_refine_on_load``, and whether the upgrade changes the stored document. Within one top-level
        load, a document read again unchanged (a peer of several loads) is upgraded once."""
        with one_upgrade_pass():
            dataset, changes = await self._passed_dataset(name=name, data=data, data_source=data_source)
        if not caller_announces():
            warn_library_shadows(dataset)
            for payload in [*name_collision_warnings(dataset), *spine_variant_warnings(dataset)]:
                warnings.warn(SlayerNameCollisionWarning(payload), stacklevel=2)
        if changes:
            self._warn_upgrade_needed(StoredUpgradeNeededWarning(
                document_kind="dataset", data_source=data_source, name=name), pre_2_0=_mig.is_pre_2_0("SlayerModel", data))
        return dataset, changes

    async def _passed_dataset(self, *, name: str, data: Any, data_source: str) -> tuple[SlayerDataset, bool]:
        """``_upgraded_dataset`` through the enclosing load's memo."""
        memo = _UPGRADE_PASS.get()
        key = (self, data_source, name)
        kept = memo.get(key) if memo is not None else None
        if kept is not None and kept[0] == data:
            return kept[1].model_copy(deep=True), kept[2]
        read = copy.deepcopy(data)
        dataset, changes = await self._upgraded_dataset(name=name, data=data, data_source=data_source)
        if memo is not None:
            memo[key] = (read, dataset.model_copy(deep=True), changes)
        return dataset, changes

    async def _upgraded_dataset(self, *, name: str, data: Any, data_source: str) -> tuple[SlayerDataset, bool]:
        """A stored dataset dict migrated, renamed, repaired, converted and (below v8) refined against its live table
        through the loading engine; and whether the upgrade changes the stored document. Writes nothing."""
        if not isinstance(data, dict):
            # e.g. a zero-byte/corrupt YAML file (safe_load -> None): give the
            # remediation, not a bare Pydantic model_type error.
            raise ValueError(
                f"Dataset {name!r} in datasource {data_source!r} has an empty or "
                f"corrupt stored definition (got {type(data).__name__} instead "
                f"of a mapping). Delete the stored entry (YAML layout: "
                f"models/{data_source}/{name}.yaml) and re-run `slayer ingest` "
                f"to recreate it."
            )
        renames = (await self._granularity_renames()).get(data_source)
        renamed = rename_in_dataset(data, renames=renames) if renames else data
        settled = renamed != data
        data = _mig.stamp_stored(renamed)
        pre_version = int(data["version"])
        if pre_version < _CUSTOM_BUCKET_CALLS_BELOW["SlayerModel"]:
            data = rewrite_dataset_doc(
                data, await self._custom_bucket_calls(data_sources=[data_source]),
                keys=keys_for(entity="SlayerModel", version=pre_version),
            )
        token = _UPGRADING.set(_UPGRADING.get() | {(data_source, name)})
        try:
            typing = StoredDatasets()
            if needs_typing(data):
                typing = (await self._stored_datasets(data_source)).model_copy(update={"stages": _stage_names(data)})
            with typing_with(typing):
                dataset, changes = await self._migrated_dataset(name=name, data=data, data_source=data_source)
        finally:
            _UPGRADING.reset(token)
        return dataset, changes or settled

    async def _migrated_dataset(self, *, name: str, data: dict, data_source: str) -> tuple[SlayerDataset, bool]:
        """A stamped stored dataset dict migrated, repaired and validated; and whether that changed it."""
        changes = False
        pre_version = int(data["version"])
        queries = data.get("source_queries")
        pending = [_unqualified(q, document_version=pre_version, entity="SlayerModel")
                   for q in queries] if isinstance(queries, list) else []
        gates = [_stage_gates(q, document_version=pre_version, entity="SlayerModel", legacy=p)
                 for q, p in zip(queries, pending)] if isinstance(queries, list) else []
        if pre_version < _mig.CURRENT_VERSIONS["SlayerModel"]:
            data = _mig.migrate("SlayerModel", data)
            if pre_version < _RELATIONSHIP_TARGET_REPAIR_BELOW_VERSION:
                await self._repair_relationship_targets(name=name, data=data, data_source=data_source)
            # Rewrite legacy ``__`` split-alias qualifiers to dotted on the RAW
            # dict, before validation (every forward migration may carry them).
            data = await self._rewrite_legacy_join_aliases(
                name=name, data=data, data_source=data_source,
            )
            await self._canonicalize_relationship_key_spellings(data=data, data_source=data_source)
            await self._declare_relationship_keys(name=name, data=data, data_source=data_source)
            data = await self._converted_source_queries(name=name, data=data, data_source=data_source, gates=gates,
                                                        pending=pending)
            # Collapse stored exact-inverse mirror pairs.
            data = await self._dedup_exact_inverse_relationships(
                name=name, data=data, data_source=data_source,
            )
            if pre_version < FIELD_EXPRESSION_VERSION:
                data = respell_source_paths(data, peer_relationships=await self._peer_relationships(
                    data=data, data_source=data_source))
            if pre_version < INSTANT_FIELD_VERSION:
                data = typed_instant_fields(data, ds_type=await self._datasource_type(data_source))
            changes = True
            if pre_version < _LIVE_REFINEMENT_BELOW_VERSION:
                await self._apply_refinement_or_raise(
                    name=name, data=data, data_source=data_source,
                )
        elif any(pending) or any(g.any for g in gates) or any(map(holds_removed_forms, queries if isinstance(queries, list) else [])):
            # A current document can hold an older nested stage: its own version decides.
            data = await self._converted_source_queries(name=name, data=data, data_source=data_source, gates=gates,
                                                        pending=pending)
            changes = True
        with collecting_rewrites() as collected:
            validated = SlayerDataset.model_validate(data)
        dataset, converted = await self._with_dialect_sql(validated, data_source=data_source)
        return dataset, changes or converted or collected.rewritten

    async def _datasource_type(self, data_source: str) -> str | None:
        """The datasource's type: stored, else the enclosing upgrade's, else unknown."""
        datasource = await self.get_datasource(data_source)
        return datasource.type if datasource is not None else DATASOURCE_TYPES.get().get(data_source)

    async def _with_dialect_sql(self, dataset: SlayerDataset, *, data_source: str) -> tuple[SlayerDataset, bool]:
        """``dataset`` with its field ``sql`` converted once its datasource's dialect is known; whether it was."""
        if all(c.sql is None for c in dataset.fields):
            return dataset, False
        ds_type = await self._datasource_type(data_source)
        if ds_type is None:
            return dataset, False
        return with_converted_sql(dataset, ds_type=ds_type), True

    async def _peer_relationships(self, *, data: dict, data_source: str) -> dict[str, list]:
        """Each relationship target's own stored relationships, by target name."""
        out: dict[str, list] = {}
        for relationship in data.get("relationships") or []:
            target = relationship.get("to") if isinstance(relationship, dict) else None
            if isinstance(target, str) and target not in out:
                peer = await self._peer_dataset_dict(name=target, data_source=data_source)
                rels = peer.get("relationships") if isinstance(peer, dict) else None
                out[target] = rels if isinstance(rels, list) else []
        return out

    async def _dataset_names(self, data_source: str) -> set[str]:
        return {n for ds, n in await self._list_all_dataset_identities() if ds == data_source}

    async def _repair_relationship_targets(self, *, name: str, data: dict, data_source: str) -> None:
        """Respell each relationship target of ``data`` naming no dataset exactly but one by case to that dataset; drop each relationship
        into the spine, with a warning."""
        relationships = data.get("relationships")
        if not isinstance(relationships, list):
            return
        names = await self._dataset_names(data_source) | {name}
        kept: list = []
        for relationship in relationships:
            target = relationship.get("to") if isinstance(relationship, dict) else None
            if not isinstance(target, str) or target in names:
                kept.append(relationship)
                continue
            if is_spine_spelling(target):
                warnings.warn(SlayerSpineRelationshipDroppedWarning(SpineRelationshipDroppedWarning(
                    dataset=name, relationship=str(relationship.get("name") or target),
                )), stacklevel=2)
                continue
            relationship["to"] = _repaired_target(target, names=names)
            kept.append(relationship)
        data["relationships"] = kept

    async def _canonicalize_relationship_key_spellings(self, *, data: dict, data_source: str) -> None:
        """Rewrite stored physical relationship-key spellings in ``data`` to ``DatasetField.name``, both sides."""
        relationships = data.get("relationships")
        if not isinstance(relationships, list):
            return
        for i, relationship in enumerate(relationships):
            if not isinstance(relationship, dict) or not isinstance(relationship.get("to"), str):
                continue
            peer = await self._peer_dataset_dict(name=relationship["to"], data_source=data_source)
            relationships[i] = canonical_relationship_keys(
                relationship=relationship, source_fields=data.get("fields"),
                target_fields=peer.get("fields") if isinstance(peer, dict) else None,
            )

    async def _declare_relationship_keys(self, *, name: str, data: dict, data_source: str) -> None:
        """Declare each relationship key naming no field of this table- or SQL-backed document as its hidden base field:
        source keys from its own relationships, target keys from its siblings' relationships into it. Typed like the opposite key."""
        fields = data.get("fields")
        if data.get("source_queries") or not isinstance(fields, list):
            return
        keys = await self._outgoing_keys(relationships=data.get("relationships"), data_source=data_source)
        keys += await self._sibling_keys_into(name=name, fields=fields, data_source=data_source)
        for key, key_type in keys:
            if _undeclared_key(key=key, fields=fields):
                fields.append({"name": key, "hidden": True, **({"datatype": key_type} if key_type else {})})

    async def _outgoing_keys(self, *, relationships: Any, data_source: str) -> list[tuple[Any, str | None]]:
        """Source-side keys of ``relationships``, each typed like its target key."""
        keys: list[tuple[Any, str | None]] = []
        for relationship in relationships if isinstance(relationships, list) else []:
            target = relationship.get("to") if isinstance(relationship, dict) else None
            peer = await self._peer_dataset_dict(name=target, data_source=data_source) if isinstance(target, str) else None
            peer_fields = peer.get("fields") if isinstance(peer, dict) else None
            keys.extend((src, stored_type(key=tgt, fields=peer_fields, keys=CURRENT_KEYS)) for src, tgt in relationship_pairs(relationship))
        return keys

    async def _sibling_keys_into(self, *, name: str, fields: list, data_source: str) -> list[tuple[Any, str | None]]:
        """Target-side keys of every same-datasource sibling's relationships into ``name``."""
        keys: list[tuple[Any, str | None]] = []
        identities = await self._list_all_dataset_identities()
        names = {n for ds, n in identities if ds == data_source}
        for sibling_name in [n for ds, n in identities if ds == data_source and n != name]:
            sibling = _with_repaired_targets(
                await self._peer_dataset_dict(name=sibling_name, data_source=data_source), names=names,
            )
            if sibling is not None:
                keys.extend(_incoming_keys(sibling=sibling, target=name, target_fields=fields))
        return keys

    async def _converted_source_queries(
        self, *, name: str, data: dict, data_source: str, gates: list[LiteralGates], pending: list[bool],
    ) -> dict:
        """``data`` with its stages converted (``_converted_queries``), the document itself out of its own reads."""
        queries = data.get("source_queries")
        if not isinstance(queries, list) or not all(isinstance(q, dict) for q in queries) or len(queries) != len(pending):
            return data
        token = _INLINING.set(_INLINING.get() | {(data_source, name)})
        try:
            converted = await self._converted_queries(queries=queries, gates=gates, pending=pending,
                                                      data_source=data_source, document=name)
        finally:
            _INLINING.reset(token)
        return {**data, "source_queries": converted}

    async def _upgraded_stages(
        self, stages: list[Any], *, written: Written, renames: Sequence[Renames],
        bucket_sources: Callable[[], Awaitable[list[str]]], data_source: str | None, legacy: bool | None,
        convert: bool, document: str,
    ) -> tuple[list[Any], bool]:
        """A stored stage list with its granularity renames and custom bucket calls applied, then converted
        (``_converted_queries``) where a gate calls for it or ``convert``; and whether that changed it. ``written``
        judges a version-less stage; ``legacy=None`` repairs legacy literals where qualification is pending."""
        entity, version = written
        assert version is not None
        keys = keys_for(entity=entity, version=version)
        out = list(stages)
        for table in renames:
            out = [rename_in_query(q, renames=table, keys=keys, enclosing=written) if isinstance(q, dict) else q
                   for q in out]
        below = [_stage_below(q, document_version=version, entity=entity, at=_CUSTOM_BUCKET_CALLS_BELOW) for q in out]
        if any(below):
            calls = await self._custom_bucket_calls(data_sources=await bucket_sources())
            out = [rewrite_query_doc(q, calls, keys=keys) if b else q for q, b in zip(out, below)]
        changed = out != list(stages)
        pending = [_unqualified(q, document_version=version, entity=entity) for q in out]
        gates = [_stage_gates(q, document_version=version, entity=entity, legacy=p if legacy is None else legacy)
                 for q, p in zip(out, pending)]
        if not (convert or any(pending) or any(g.any for g in gates) or any(map(holds_removed_forms, out))):
            return out, changed
        converted = await self._converted_queries(queries=out, gates=gates, pending=pending, data_source=data_source,
                                                  document=document)
        return converted, True

    async def _upgraded_stored_stages(
        self, stages: list[dict], *, data_source: str | None, document: str,
    ) -> list[SlayerQuery]:
        """Stored stages a host keeps upgraded and validated, read in ``data_source``, else as a memory's query."""
        stamped = [_mig.stamp_stored(s) for s in stages]
        probes = [{"query": s} for s in stamped]
        current = _mig.CURRENT_VERSIONS["SlayerQuery"]
        renames = await self._query_renames(probes, data_source=data_source, below_gate=any(
            below_a_rename_gate(s, enclosing=("SlayerQuery", current)) for s in stamped))
        if data_source is not None:
            qualify_in = data_source
        else:
            pinned = {await self._memory_upgrade_data_source(p) for p, s in zip(probes, stamped)
                      if _unqualified(s, document_version=current, entity="SlayerQuery")} - {None}
            qualify_in = next(iter(pinned)) if len(pinned) == 1 else None

        async def bucket_sources() -> list[str]:
            if data_source is not None:
                return [data_source]
            return sorted({ds for p in probes for ds in await self._memory_data_sources(p)})

        upgraded, _ = await self._upgraded_stages(
            stamped, written=("SlayerQuery", current), renames=renames,
            bucket_sources=bucket_sources, data_source=qualify_in, legacy=None, convert=True, document=document)
        await self._check_stage_populations(stamped, data_source=data_source)
        with _mig.migrating_document(document, stored=True):
            return [SlayerQuery.model_validate(q) for q in upgraded]

    async def _check_stage_populations(self, stamped: list[dict], *, data_source: str | None) -> None:
        """Refuse a stored stage list a stage of which reads no visible stored dataset (in ``data_source``, when
        named), or, without one, a dataset whose datasource neither a single holder nor the priority decides."""
        identities = await self._list_all_dataset_identities()
        held = [n for d, n in identities if data_source in (None, d)]
        earlier: list[str] = []
        for stage in stamped:
            population = memory_source_dataset({"query": stage})[1]
            if not (population is None or uses_fallback_datasource(population, stored_names={n for _, n in identities})
                    or match_name(name=population, declared=earlier, quoted=False) is not None):
                name = match_name(name=population, declared=held, quoted=False)
                if name is None:
                    raise DatasetNotFoundError(population)
                if data_source is None:
                    await self.resolve_dataset_identity(name)  # raises when neither one holder nor the priority decides
            if isinstance(stage_name := stage.get("name"), str):
                earlier.append(stage_name)

    async def _converted_queries(
        self, *, queries: list[dict], gates: list[LiteralGates], pending: list[bool], data_source: str | None,
        document: str,
    ) -> list:
        """Raw stored ``queries`` (one query list) migrated, then over one read of the datasets they read: their gated
        literals typed, their extension fields inlined, and each ``pending`` one's references qualified."""
        with _mig.migrating_document(document, stored=True):
            migrated = [_mig.migrate("SlayerQuery", _mig.stamp_stored(q)) for q in queries]
        removed = any(holds_removed_forms(q) for q in migrated)
        if not (removed or any(pending) or any(g.any for g in gates)):
            return migrated
        datasets_by_ds = await self._converting_datasets(data_source)
        priority = await self.get_datasource_priority()
        if any(g.any for g in gates):
            migrated = await self._typed_queries(migrated, gates=gates, datasets_by_ds=datasets_by_ds,
                                                 data_source=data_source, priority=priority, document=document)
        if removed:
            converted = inline_extension_fields(migrated, datasets_by_ds=datasets_by_ds, data_source=data_source,
                                                priority=priority, document=document)
            migrated = [without_none(q.model_dump(mode="json")) for q in converted]
        if not any(pending):
            return migrated
        return self._qualified_queries(queries=migrated, pending=pending, datasets_by_ds=datasets_by_ds,
                                       data_source=data_source, priority=priority, document=document)

    async def _typed_queries(
        self, queries: list[dict], *, gates: list[LiteralGates], datasets_by_ds: dict[str, dict[str, SlayerDataset]],
        data_source: str | None, priority: list[str], document: str,
    ) -> list[dict]:
        """Migrated raw stored ``queries`` with their gated literals typed as the binder reads them."""
        try:
            with _mig.migrating_document(document, stored=True):
                validated = [SlayerQuery.model_validate(without_extension_fields(q)) for q in queries]
        except ValueError:
            return queries  # the conversion after it refuses the document
        readings = stage_readings(validated, datasets_by_ds=datasets_by_ds, data_source=data_source, priority=priority)
        stages = _stage_names({"source_queries": queries})
        out: list[dict] = []
        for query, gate, reading in zip(queries, gates, readings):
            if not gate.any:
                out.append(query)
                continue
            types = None
            if gate.whole_day and holds_extension_date_literal(query):
                types = (await self._stored_datasets(reading.data_source)).model_copy(update={"stages": stages})
            label = query.get("name") if isinstance(query.get("name"), str) and query.get("name") else document
            out.append(typed_stage(query, gates=gate, reading=reading, extension_types=types, label=label))
        return out

    async def _converting_datasets(self, data_source: str | None) -> dict[str, dict[str, SlayerDataset]]:
        """The loadable datasets a stored query's conversion reads, by datasource (the documents converting excluded)."""
        datasets_by_ds: dict[str, dict[str, SlayerDataset]] = {}
        for ds, dataset_name in await self._list_all_dataset_identities():
            if (data_source is not None and ds != data_source) or (ds, dataset_name) in _INLINING.get():
                continue
            try:
                dataset = await self.get_dataset(dataset_name, data_source=ds)
            except StoredDocumentLoadError:
                continue
            if dataset is not None:
                datasets_by_ds.setdefault(ds, {})[dataset.name] = dataset
        return datasets_by_ds

    async def incident_edge_names(self, name: str, *, data_source: str) -> frozenset[str]:
        """The names of the stored edges incident to dataset ``name`` of ``data_source``, declared on either side."""
        names = set((await self._stored_datasets(data_source)).incident_names(name))
        inner = getattr(self, "inner", self)
        if isinstance(inner, StorageBackend) and inner._supports_semantic_models():
            for dataset in (await inner._document_index(data_source)).datasets.values():
                names |= {r.name for r in dataset.relationships if r.name is not None and name.casefold() in (
                    dataset.name.casefold(), r.to.casefold())}
        return frozenset(names)

    async def qualified_stored_queries(
        self, queries: list[SlayerQuery], *, versions: list[int | None], data_source: str | None, document: str,
    ) -> list[SlayerQuery]:
        """``queries`` (stages read from a stored document, each written at ``versions``) with the pre-2.0 ones'
        references qualified, keeping their meaning; an unversioned stage counts as current. Deprecated."""
        deprecated_input("slayer.storage.base.StorageBackend.qualified_stored_queries",
                         "slayer.storage.upgrade.upgrade_queries", removal="3.0")
        pending = [v is not None and int(v) < _QUALIFIED_AT["SlayerQuery"] for v in versions]
        if len(pending) != len(queries) or not any(pending):
            return queries
        qualified = self._qualified_queries(
            queries=list(queries), pending=pending, datasets_by_ds=await self._converting_datasets(data_source),
            data_source=data_source, priority=await self.get_datasource_priority(), document=document)
        return [SlayerQuery.model_validate(q) for q in qualified]

    def _qualified_queries(
        self, *, queries: list[Any], pending: list[bool], datasets_by_ds: dict[str, dict[str, SlayerDataset]],
        data_source: str | None, priority: list[str], document: str,
    ) -> list[Any]:
        """Raw stored ``queries`` with each ``pending`` one's references qualified, keeping their meaning."""
        with _mig.migrating_document(document, stored=True):
            validated = [q if isinstance(q, SlayerQuery) else SlayerQuery.model_validate(
                _mig.stamp_stored(q) if isinstance(q, dict) else q) for q in queries]
        converted = qualified_stages(validated, pending=pending, datasets_by_ds=datasets_by_ds,
                                     data_source=data_source, priority=priority)
        return [without_none(q.model_dump(mode="json")) for q in converted]

    async def _stored_datasets(self, data_source: str | None) -> StoredDatasets:
        """Every raw stored dataset dict of ``data_source``; a dataset without one, as loaded (never one inlining)."""
        if data_source is None:
            return StoredDatasets()
        datasets: dict[str, dict] = {}
        for ds, name in await self._list_all_dataset_identities():
            if ds != data_source:
                continue
            raw = await self._cached_raw_dataset_dict(name=name, data_source=ds)
            if raw is None and (ds, name) not in _INLINING.get() | _UPGRADING.get():
                raw = await self._loaded_dataset_dict(name=name, data_source=ds)
            if isinstance(raw, dict):
                datasets[name] = dataset_in(raw, LEGACY_KEYS)
        return StoredDatasets(data_source=data_source, datasets=datasets)

    async def _loaded_dataset_dict(self, *, name: str, data_source: str) -> dict | None:
        """The loaded dataset dumped, for a backend without its raw stored dict; ``None`` when it does not load."""
        try:
            dataset = await self.get_dataset(name, data_source=data_source)
        except StoredDocumentLoadError:
            return None
        return without_none(dataset.model_dump(mode="json")) if dataset is not None else None

    async def _dedup_exact_inverse_relationships(
        self, *, name: str, data: dict, data_source: str,
    ) -> dict:
        """Drop this document's half of a stored exact-inverse relationship pair when the counterpart holds the surviving half. Load-order-independent (survivor reads only the two halves); a missing/drifted peer leaves the document untouched."""
        relationships = data.get("relationships")
        if not isinstance(relationships, list) or not relationships:
            return data
        cache: dict[str, dict | None] = {}
        names = await self._dataset_names(data_source)
        kept = [
            relationship for relationship in relationships
            if await self._survives_stored_inverse(
                relationship=relationship, name=name, data_source=data_source, cache=cache,
                fields=data.get("fields"), names=names,
            )
        ]
        if len(kept) != len(relationships):
            data["relationships"] = kept
        return data

    async def _survives_stored_inverse(
        self, *, relationship, name: str, data_source: str,
        cache: dict[str, dict | None], fields: Any, names: set[str],
    ) -> bool:
        """True when ``relationship`` has no stored exact-inverse counterpart, or wins
        against it."""
        peer_name = relationship.get("to") if isinstance(relationship, dict) else None
        if not isinstance(peer_name, str) or peer_name == name:
            return True
        if peer_name not in cache:
            cache[peer_name] = _with_repaired_targets(await self._peer_dataset_dict(
                name=peer_name, data_source=data_source,
            ), names=names)
        counterpart = _stored_counterpart(
            relationship=relationship, name=name, peer=cache[peer_name], fields=fields,
        )
        return counterpart is None or _inverse_survivor(
            dataset_a=name, relationship_a=relationship,
            dataset_b=peer_name, relationship_b=counterpart,
        ) == name

    async def _rewrite_legacy_join_aliases(
        self, *, name: str, data: dict, data_source: str,
    ) -> dict:
        """Rewrite legacy ``__`` split-alias qualifiers to dotted across every Mode-A surface on the raw dict. Each ``a__b__c`` is naive-split and resolved as a relationship walk (first hop against ``data``'s relationships, deeper hops against sibling raw dicts); only fully resolvable walks are rewritten, an unresolvable ``__`` is left verbatim. Mutates and returns ``data``."""
        all_chains: set[tuple[str, ...]] = set()
        for text in mode_a_surface_texts(data):
            all_chains |= extract_dunder_chains(text)
        if not all_chains:
            return data

        raw_cache: dict[str, dict | None] = {name: data}
        names = await self._dataset_names(data_source)
        resolvable: set[tuple[str, ...]] = set()
        for chain in all_chains:
            if await self._dunder_chain_is_relationship_walk(
                chain=chain, host=data, data_source=data_source, cache=raw_cache, names=names,
            ):
                resolvable.add(chain)
        if not resolvable:
            return data

        apply_dunder_rewrite_to_dataset_dict(data, resolvable=resolvable)
        return data

    async def _dunder_chain_is_relationship_walk(
        self,
        *,
        chain: tuple[str, ...],
        host: dict,
        data_source: str,
        cache: dict[str, dict | None],
        names: set[str],
    ) -> bool:
        """True iff every hop in ``chain`` is a relationship target on the preceding dataset (host first, then each hop's own dataset), a hop matching its target by case as a target repair would; sibling dicts loaded raw, target-repaired and memoised, a broken intermediate collapses the chain."""
        # An exact ``__``-named relationship target beats a split-alias reading: a host
        # relationship to a dataset literally named ``"__".join(chain)`` is exact, not a walk.
        host_relationships = host.get("relationships")
        host_targets = {
            j.get("to")
            for j in host_relationships if isinstance(j, dict)
        } if isinstance(host_relationships, list) else set()
        if "__".join(chain) in host_targets:
            return False

        current: dict | None = host
        for i, hop in enumerate(chain):
            if current is None:
                return False
            relationships = current.get("relationships")
            targets = {
                t for j in relationships if isinstance(j, dict) and isinstance(t := j.get("to"), str)
            } if isinstance(relationships, list) else set()
            target = _repaired_target(hop, names=targets)
            if target not in targets:
                return False
            if i == len(chain) - 1:
                return True
            if target not in cache:
                cache[target] = _with_repaired_targets(await self._peer_dataset_dict(
                    name=target, data_source=data_source,
                ), names=names)
            current = cache[target]
        return True

    # ---- datasource CRUD ---------------------------------------------------

    async def save_datasource(self, datasource: DatasourceConfig) -> None:
        """Persist a datasource config (upsert by exact name), keeping the stored granularity rename records, once it re-validates and its custom granularities pass the save-time rules. Backends must NOT override this."""
        if datasource.is_resolved_copy:
            raise ResolvedDatasourceSaveError(datasource_name=datasource.name)
        check_whole(datasource)
        for message in datasource.check_connection():
            warnings.warn(SlayerUnreadConnectionFieldWarning(message), stacklevel=2)
        datasource = await self._kept_pending_version(await self._with_stored_rename_records(datasource))
        datasource.check_granularities()
        connection_policy.check_transaction_pooler(datasource)
        await self._save_datasource_impl(datasource)
        self._forget_granularity_renames()

    async def _with_stored_rename_records(self, datasource: DatasourceConfig) -> DatasourceConfig:
        """``datasource`` with ``renamed_from`` on each new name of a stored rename (pending or recorded) it records
        nowhere; refused when that granularity records another former name."""
        renames = datasource_renames(await self._stored_raw(kind="datasource", data_source=None, name=datasource.name))
        recorded = {granularity_key(g.renamed_from) for g in datasource.granularities if g.renamed_from is not None}
        former_of = {
            granularity_key(new): former for former, new in reversed(list(renames.items()))
            if granularity_key(former) not in recorded
        }
        for g in datasource.granularities:
            if g.renamed_from is not None and granularity_key(g.name) in former_of:
                raise GranularityDefinitionError(name=g.name, rule=(
                    f"renamed_from {g.renamed_from!r} would drop the stored record of {former_of[granularity_key(g.name)]!r}"))
        granularities = [
            g.model_copy(update={"renamed_from": former_of[granularity_key(g.name)]})
            if granularity_key(g.name) in former_of else g
            for g in datasource.granularities
        ]
        if granularities == datasource.granularities:
            return datasource
        return datasource.model_copy(update={"granularities": granularities})

    async def _datasource_from_stored(self, *, name: str, data: Any) -> DatasourceConfig:
        """A stored datasource dict upgraded in memory and validated (env vars unresolved); never written back."""
        datasource, changes = await self._upgraded_datasource(name=name, data=data)
        if changes:
            self._warn_upgrade_needed(StoredUpgradeNeededWarning(document_kind="datasource", name=name),
                                      pre_2_0=_mig.is_pre_2_0("DatasourceConfig", data))
        return datasource

    async def _upgraded_datasource(self, *, name: str, data: Any) -> tuple[DatasourceConfig, bool]:
        """A stored datasource dict upgraded and validated; and whether the upgrade changes the stored document."""
        renamed = await self._with_library_granularities_renamed(name=name, data=data)
        stamped = _mig.stamp_stored(renamed)
        changes = renamed != data or (
            isinstance(stamped, dict) and int(stamped["version"]) < _mig.CURRENT_VERSIONS["DatasourceConfig"])
        with collecting_rewrites() as collected:
            datasource = DatasourceConfig.model_validate(renamed)
        return datasource, changes or collected.rewritten

    async def _stored_raw(self, *, kind: str, data_source: str | None, name: str) -> dict | None:
        """One stored document's raw dict by ``kind`` (``dataset``, ``memory`` or ``datasource``)."""
        if kind == "dataset" and data_source is not None:
            return await self._load_raw_dataset_dict(name=name, data_source=data_source)
        if kind == "memory":
            return (await self._raw_memory_dicts()).get(name)
        return (await self._raw_datasource_dicts()).get(name)

    async def _write_raw_if_unchanged(
        self, *, kind: str, data_source: str | None, name: str, expected: dict, data: dict,
    ) -> bool:
        """Write ``data`` as a stored document's raw dict when it still reads ``expected``; ``False`` on a conflict."""
        if await self._stored_raw(kind=kind, data_source=data_source, name=name) != expected:
            return False
        if kind == "dataset" and data_source is not None:
            await self._write_raw_dataset_dict(name=name, data_source=data_source, data=data)
        elif kind == "memory":
            await self._write_raw_memory_dict(memory_id=name, data=data)
        else:  # the run's rename table stays: its datasource writes must not change what later decisions read
            await self._write_raw_datasource_dict(name=name, data=data)
        return True

    @abstractmethod
    async def _save_datasource_impl(self, datasource: DatasourceConfig) -> None:
        """Backend-specific durable write; filename-backed backends should call ``check_datasource_id_collision`` first."""

    async def check_datasource_id_collision(self, name: str) -> None:
        """Raise :class:`IdCollisionError` when ``name`` case-collides with an existing datasource name or a saved dataset's ``data_source`` (public so backends call it from ``_save_datasource_impl``)."""
        existing = set(await self.list_datasources())
        existing.update(ds for ds, _ in await self._list_all_dataset_identities())
        collide = _find_case_colliding_id(candidate=name, existing=existing)
        if collide is not None:
            raise IdCollisionError(
                kind="datasource", new_id=name, existing_id=collide,
            )

    @abstractmethod
    async def get_datasource(self, name: str) -> DatasourceConfig | None: ...

    @abstractmethod
    async def list_datasources(self) -> list[str]: ...

    async def delete_datasource(self, name: str) -> bool:
        """Delete the datasource config and cascade-delete every embedding under its canonical prefix. Datasets in the datasource are NOT deleted — they become orphans; re-creating the datasource and re-ingesting repopulates embeddings."""
        # Sanitize the raw name before it composes a path / cascade prefix.
        _validate_path_component(name, kind=DATASOURCE_NAME)
        deleted = await self._delete_datasource_row(name)
        self._forget_granularity_renames()
        for ds, mapping in await self.list_ontology_mappings(name):
            await self._delete_ontology_mapping_row(data_source=ds, name=mapping)
        if deleted:
            await self.delete_embeddings_for_canonical(
                canonical_id_prefix=name,
            )
            await self.strip_dangling_entities_from_memories(
                canonical_id=name,
            )
        return deleted

    @abstractmethod
    async def _delete_datasource_row(self, name: str) -> bool:
        """Delete the datasource config row (``True`` when removed); cascade is the public ``delete_datasource`` wrapper's job."""

    # ---- datasource priority (bare-name disambiguation) -------------------

    @abstractmethod
    async def get_datasource_priority(self) -> list[str]:
        """The configured priority order (most-preferred first); empty = none, so a bare name in ≥2 datasources raises ``AmbiguousModelError``."""

    @abstractmethod
    async def _set_datasource_priority_raw(self, priority: list[str]) -> None:
        """Persist the priority list verbatim (validation is in the public wrapper)."""

    async def set_datasource_priority(self, priority: list[str]) -> None:
        """Validate (each entry must be a saved ``DatasourceConfig``, else ``ValueError``) and persist the priority list; ``[]`` clears it."""
        if priority:
            known = set(await self.list_datasources())
            unknown = [p for p in priority if p not in known]
            if unknown:
                raise ValueError(
                    f"set_datasource_priority: unknown datasource(s) "
                    f"{sorted(unknown)}; known datasources: {sorted(known) or '[]'}."
                )
        await self._set_datasource_priority_raw(list(priority))

    # ---- list_models with auto-detect or required arg ----------------------

    async def list_datasets(self, data_source: str | None = None) -> list[str]:
        """Dataset names within one datasource. With ``data_source``: datasets stored under it (accepted if registered OR referenced by any saved dataset, so orphans list; unknown names raise ``ValueError``). Without it: the sole datasource's datasets, ``[]`` when empty, or a ``ValueError`` naming the datasources when ≥2 hold datasets."""
        identities = await self._list_all_dataset_identities()
        if data_source is not None:
            known = set(await self.list_datasources())
            existing_sources = {ds for ds, _ in identities}
            if data_source not in known and data_source not in existing_sources:
                raise ValueError(
                    f"list_datasets: unknown data_source {data_source!r}; "
                    f"known datasources: {sorted(known | existing_sources) or '[]'}."
                )
            return sorted(name for ds, name in identities if ds == data_source)
        distinct_sources = sorted({ds for ds, _ in identities})
        if not distinct_sources:
            return []
        if len(distinct_sources) == 1:
            return sorted(name for _, name in identities)
        raise ValueError(
            f"list_datasets: datasets exist in multiple datasources "
            f"{distinct_sources}; supply data_source=... to pick one."
        )

    # ---- bare-name resolver (priority-aware) ------------------------------

    async def resolve_dataset_identity(
        self,
        name: str,
        *,
        prefer_data_source: str | None = None,
    ) -> tuple[str, str] | None:
        """Resolve a bare dataset name to ``(data_source, name)``: ``None`` if no match, the sole match, ``prefer_data_source`` when it is a candidate, else the first priority-listed datasource holding it, else raise ``AmbiguousDatasetError``. ``prefer_data_source`` is the internal relationship-target hint; explicit callers use ``get_dataset(..., data_source=...)``."""
        identities = await self._list_all_dataset_identities()
        candidates = [ds for ds, n in identities if n == name]
        if not candidates:
            return None
        if len(candidates) == 1:
            return (candidates[0], name)
        if prefer_data_source is not None and prefer_data_source in candidates:
            return (prefer_data_source, name)
        priority = await self.get_datasource_priority()
        for ds in priority:
            if ds in candidates:
                return (ds, name)
        raise AmbiguousDatasetError(name=name, candidates=candidates)

    # ---- memories ----
    # Ids are non-empty strings; auto-allocation walks max(int-shaped id)+1
    # (pure-digit, no leading zero). User ids share the namespace and upsert
    # (original ``created_at`` preserved). delete_memory cascades embeddings
    # and drops ``memory:<id>`` refs from every other memory's ``entities``.

    @abstractmethod
    async def _save_memory_row(self, memory: Memory) -> None:
        """Persist a fully-populated ``Memory`` (upsert by id; preserve any existing ``created_at``)."""

    @abstractmethod
    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        """Read a ``Memory`` by id; return ``None`` when not present."""

    async def get_memory_row(self, memory_id: str) -> Memory | None:
        """Non-raising fetch/existence check (public so the resolver and ingest cleanup can probe)."""
        return await self._get_memory_row(memory_id)

    @abstractmethod
    async def _list_memories_rows(
        self, *, entities: list[str] | None
    ) -> Loaded[Memory]:
        """Every ``Memory`` whose entity set intersects ``entities`` (``None`` = all rows, ``[]`` = none), and the rows that failed to load."""

    async def _memory_from_stored(self, *, memory_id: str, decode: Callable[[], Any]) -> Memory:
        """Decode, upgrade in memory and validate one stored memory inside its load boundary; never written back."""
        with stored_document_boundary(kind="memory", name=memory_id), one_upgrade_pass():
            data = decode()
            memory, changes = await self._upgraded_memory(memory_id=memory_id, data=data)
        if changes:
            self._warn_upgrade_needed(StoredUpgradeNeededWarning(document_kind="memory", name=memory_id),
                                      pre_2_0=_mig.is_pre_2_0("Memory", data))
        return memory

    async def _upgraded_memory(self, *, memory_id: str, data: Any) -> tuple[Memory, bool]:
        """A stored memory dict upgraded and validated; and whether the upgrade changes the stored document."""
        changes = False
        if isinstance(data, dict):
            data = _mig.stamp_stored(data)
            version = int(data["version"])
            changes = version < _mig.CURRENT_VERSIONS["Memory"]
            query = data.get("query")
            if isinstance(query, dict):
                renames = await self._query_renames([data], data_source=None, below_gate=below_a_rename_gate(
                    query, enclosing=("Memory", version)))
                pending = _unqualified(query, document_version=version, entity="Memory")
                stages, changed = await self._upgraded_stages(
                    [query], written=("Memory", version), renames=renames,
                    bucket_sources=partial(self._memory_data_sources, data),
                    data_source=await self._memory_upgrade_data_source(data) if pending else None,
                    legacy=version < _MEMORY_FILTER_REPAIR_BELOW_VERSION,
                    convert=version < _EXTENSION_FIELDS_INLINED_AT, document=memory_id)
                data = {**data, "query": stages[0]}
                changes = changes or changed
        with collecting_rewrites() as collected:
            memory = Memory.model_validate(data)
        return memory, changes or collected.rewritten

    async def _memory_upgrade_data_source(self, data: dict) -> str | None:
        """The datasource a stored memory's qualification reads: pinned when its population names no stored dataset
        (refused when undetermined), else none."""
        identities = await self._list_all_dataset_identities()
        triggered, population = memory_fallback_population(data, identities=identities)
        if not triggered:
            return None
        pinned = raw_memory_datasource(data, identities=identities)
        if pinned is None:
            raise UndeterminedDatasourceError(population=population)
        return pinned

    @abstractmethod
    async def _delete_memory_row(self, memory_id: str) -> bool:
        """Delete by id; ``True`` if a row was removed, ``False`` when absent."""

    @abstractmethod
    async def _next_memory_seq(self) -> str:
        """Next int-shaped memory id (string), above every int-shaped id held — pure-digit, no leading zero (``"42abc"``/``"001"`` ignored); empty corpus → ``"1"``."""

    async def save_memory(
        self,
        *,
        learning: str,
        entities: list[str],
        query: SlayerQuery | None = None,
        id: str | None = None,  # noqa: A002 — public kwarg matching MCP / REST
        description: str | None = None,
        query_statement: str | None = None,
    ) -> Memory:
        """Persist a memory. ``id=None`` allocates the next int-shaped id; a supplied id is charset-checked and upserts (original ``created_at`` preserved; a case-collision raises :class:`IdCollisionError` on YAML backends). ``description`` is an optional compact preview (capped on the model)."""
        if id is not None:
            _validate_memory_id_charset(id)
            if self._ids_collide_as_filenames:
                ids = await self._memory_ids()
                collide = _find_case_colliding_id(candidate=id, existing=ids)
                if collide is not None:
                    raise IdCollisionError(
                        kind="memory", new_id=id, existing_id=collide,
                    )
            existing = await self._get_memory_row(id)
            assigned_id = id
            preserved_created_at = (
                existing.created_at if existing is not None else None
            )
        else:
            assigned_id = await self._next_memory_seq()
            preserved_created_at = None
        kwargs: dict[str, Any] = {
            "id": assigned_id,
            "learning": learning,
            "description": description,
            "entities": list(entities),
            "query": query,
            "query_statement": query_statement,
        }
        if preserved_created_at is not None:
            kwargs["created_at"] = preserved_created_at
        memory = Memory(**kwargs)
        await self._save_memory_row(memory)
        return memory

    async def withheld_link_destinations(self, memory_id: str) -> frozenset[str]:  # NOSONAR(S7503) — async hook a view overrides
        """The link destinations of stored memory ``memory_id`` this store withholds from its reader; none by default."""
        return frozenset()

    async def get_memory(self, memory_id: str) -> Memory:
        row = await self._get_memory_row(memory_id)
        if row is None:
            raise MemoryNotFoundError(memory_id)
        return row

    async def _memory_ids(self) -> list[str]:
        """Every stored memory id, loadable or not."""
        memories, errors = await self._list_memories_rows(entities=None)
        return [m.id for m in memories] + [e.name for e in errors]

    async def load_memories(self, *, entities: list[str] | None = None) -> Loaded[Memory]:
        """The memories ``list_memories`` returns, and the ones that failed to load; a memory matched by ``entities``
        only through its links is kept when one of them names a live entity, so a link to a deleted entity matches
        nothing (a ``help:`` topic is a surface's, not the store's, and always counts as live)."""
        with one_upgrade_pass():
            rows, failed = await self._list_memories_rows(entities=entities)
        if entities is None:
            return rows, failed
        wanted = set(entities)
        live = {e for e in wanted if _catalog_entity(e) or await self.live_entity(e) is not None}
        return [m for m in rows if wanted & set(m.entities) or live & set(m.link_entities)], failed

    async def live_entity(self, canonical: str) -> tuple[str, str | None] | None:
        """The kind and description of the ``<ds>[.<dataset>[.<leaf>]]``, ``<ds>.<model-scoped metric>`` or
        ``memory:<id>`` entity ``canonical`` names in this store; ``None`` when it names none. Looked up, never
        resolved."""
        if canonical.startswith(_MEMORY_PREFIX):
            row = await self._get_memory_row(canonical[len(_MEMORY_PREFIX):])
            return None if row is None else ("memory", row.description)
        segments = list(entity_segments(canonical) or ())
        if not segments or len(segments) > 3 or segments[0] not in await self.list_datasources():
            return None
        ds, rest = segments[0], segments[1:]
        if not rest:
            config = await self.loadable_datasource(ds)
            return None if config is None else ("datasource", config.description)
        dataset = await self.get_dataset_or_builtin(rest[0], data_source=ds)
        if dataset is None:
            return await self._live_model_scoped_metric(ds, name=rest[0]) if len(rest) == 1 else None
        return ("dataset", dataset.description) if len(rest) == 1 else _live_member(dataset, name=rest[1])

    async def _live_model_scoped_metric(self, data_source: str, *, name: str) -> tuple[str, str | None] | None:
        found = next((m for m in await self.list_model_scoped_metrics(data_source) if m.name == name), None)
        return None if found is None else ("metric", found.description)

    async def list_memories(
        self, *, entities: list[str] | None = None, failures: DocumentLoadFailures | None = None,
    ) -> list[Memory]:
        return (failures or DocumentLoadFailures()).skip(await self.load_memories(entities=entities))

    async def delete_memory(self, memory_id: str) -> None:
        if not await self._delete_memory_row(memory_id):
            raise MemoryNotFoundError(memory_id)
        # Cascade: drop embeddings tagged with this memory's canonical id...
        await self.delete_embeddings_for_canonical(
            canonical_id_prefix=f"{_MEMORY_PREFIX}{memory_id}",
        )
        # ...and drop ``memory:<id>`` refs from every other memory's entities.
        await self.strip_dangling_entities_from_memories(
            canonical_id=f"{_MEMORY_PREFIX}{memory_id}",
        )

    async def strip_dangling_entities_from_memories(
        self, *, canonical_id: str,
    ) -> int:
        """Remove ``canonical_id`` from every memory's ``entities`` list; returns the count rewritten. Match: ``memory:<id>`` exact-only, ``<ds>[.<dataset>[.<leaf>]]`` exact or strict dotted descendant. Per-row read-modify-write via ``_save_memory_row`` (not the service); learning-only embeddings mean no refresh fires."""
        if not canonical_id:
            return 0
        is_memory_ref = canonical_id.startswith(_MEMORY_PREFIX)
        memories = await self.list_memories()
        rewritten = 0
        for memory in memories:
            if not self._memory_has_cascade_candidate(
                memory=memory,
                canonical_id=canonical_id,
                is_memory_ref=is_memory_ref,
            ):
                continue
            if await self._rewrite_memory_dropping_entity(
                memory_id=memory.id,
                canonical_id=canonical_id,
                is_memory_ref=is_memory_ref,
            ):
                rewritten += 1
        return rewritten

    @staticmethod
    def _memory_has_cascade_candidate(
        *, memory: Memory, canonical_id: str, is_memory_ref: bool,
    ) -> bool:
        """Cheap snapshot check: does ``memory.entities`` hold anything the cascade would strip? (skips the round-trip when not)."""
        if not memory.entities:
            return False
        return any(
            _entity_matches_cascade(
                entry=e,
                canonical_id=canonical_id,
                is_memory_ref=is_memory_ref,
            )
            for e in memory.entities
        )

    async def _rewrite_memory_dropping_entity(
        self, *, memory_id: str, canonical_id: str, is_memory_ref: bool,
    ) -> bool:
        """Re-fetch the row, drop matching entities, write back (``True`` if written). The re-fetch makes the cascade safe under concurrent saves — it always writes the freshest state."""
        fresh = await self._get_memory_row(memory_id)
        if fresh is None:
            return False  # concurrent delete won the race
        fresh_kept = [
            e for e in fresh.entities
            if not _entity_matches_cascade(
                entry=e,
                canonical_id=canonical_id,
                is_memory_ref=is_memory_ref,
            )
        ]
        if fresh_kept == fresh.entities:
            return False
        await self._save_memory_row(
            fresh.model_copy(update={"entities": fresh_kept})
        )
        return True

    # ---- cache keys ----

    async def graph_fingerprint(self) -> str | None:
        """A string that changes whenever storage content changes; ``None`` (the default) = unknown, so no cache entry is ever reused. May raise ``OSError`` — callers force a rebuild."""
        await asyncio.sleep(0)
        return None

    async def cache_identity(self) -> Hashable:
        """Key under which caches derived from this store's content are kept (default: one per instance)."""
        await asyncio.sleep(0)
        if self._instance_identity is None:
            self._instance_identity = uuid.uuid4().hex
        return self._instance_identity

    # ---- embeddings sidecar ----
    # One row per ``(canonical_id, embedding_model_name)``; the active model
    # (``SLAYER_EMBEDDING_MODEL``) selects which rows search reads.

    @abstractmethod
    async def save_embedding(self, row: Embedding) -> None:
        """Upsert one embedding row keyed by
        ``(canonical_id, embedding_model_name)``."""

    @abstractmethod
    async def get_embedding(
        self, *, canonical_id: str, embedding_model_name: str,
    ) -> Embedding | None:
        """Fetch one embedding row; ``None`` when no row matches."""

    @abstractmethod
    async def list_embeddings(
        self, *, embedding_model_name: str,
    ) -> list[Embedding]:
        """Every row for ``embedding_model_name`` (search loads the whole corpus into a numpy matrix)."""

    @abstractmethod
    async def delete_embeddings_for_canonical(
        self, *, canonical_id_prefix: str,
    ) -> int:
        """Cascade-delete embedding rows whose ``canonical_id`` is exactly ``canonical_id_prefix`` or a strict dotted descendant (never a character prefix — ``"orders"`` ≠ ``"orders_archive"``, ``"memory:4"`` ≠ ``"memory:42"``). Returns the count deleted; used by delete_dataset/_memory/_datasource."""

    # Batched helpers: defaults call the single-row methods M times so any
    # backend works unchanged; bundled backends override with one round-trip.

    async def save_embeddings(self, rows: list[Embedding]) -> None:
        """Persist many embedding rows in one round-trip (default: one :meth:`save_embedding` per row)."""
        for row in rows:
            await self.save_embedding(row)

    async def get_embeddings_under(self, *, canonical_id: str, embedding_model_name: str) -> dict[str, Embedding]:
        """The ``embedding_model_name`` rows of ``canonical_id`` and of its sections (``<canonical_id>#…``)."""
        return {r.canonical_id: r for r in await self.list_embeddings(embedding_model_name=embedding_model_name)
                if r.canonical_id == canonical_id or r.canonical_id.startswith(f"{canonical_id}#")}

    async def replace_embeddings(self, *, rows: list[Embedding], delete: list[str]) -> None:
        """Delete the rows of the ``delete`` canonical ids under every model, then persist ``rows``; callers pass every
        row to keep under a deleted ``memory:<id>`` (default: deleting it cascades to its sections)."""
        for canonical_id in delete:
            await self.delete_embeddings_for_canonical(canonical_id_prefix=canonical_id)
        await self.save_embeddings(rows)

    async def get_embeddings_for_canonical_ids(
        self,
        *,
        canonical_ids: list[str],
        embedding_model_name: str,
    ) -> dict[str, "Embedding"]:
        """Fetch every ``canonical_ids`` row under ``embedding_model_name`` in one round-trip, keyed by ``canonical_id`` (missing ids absent; default: one :meth:`get_embedding` per id)."""
        out: dict[str, Embedding] = {}
        for canonical_id in canonical_ids:
            row = await self.get_embedding(
                canonical_id=canonical_id,
                embedding_model_name=embedding_model_name,
            )
            if row is not None:
                out[canonical_id] = row
        return out


# ---- storage factory (pluggable registry) ----

_STORAGE_REGISTRY: dict[str, Callable[[str], StorageBackend]] = {}


def register_storage(scheme: str, factory: Callable[[str], StorageBackend]) -> None:
    """Register a storage backend factory for a URI scheme."""
    _STORAGE_REGISTRY[scheme.lower().strip()] = factory


def resolve_storage(path: str, *, read_only: bool = False) -> StorageBackend:
    """Create a ``StorageBackend`` from a path/URI: a registered URI scheme first, then ``.db``/``.sqlite``/``.sqlite3`` → SQLite, else a YAML directory. Third-party backends register via ``register_storage()``; ``read_only`` opens the store read-only."""
    if "://" in path:
        scheme, _, remainder = path.partition("://")
        scheme = scheme.lower()
        if scheme in _STORAGE_REGISTRY:
            storage = _STORAGE_REGISTRY[scheme](remainder)
            if read_only:
                storage._opened_read_only = path
            return storage
        if scheme == "yaml":
            from slayer.storage.yaml_storage import YAMLStorage  # ALLOW(import-not-top): circular — backend modules import from this module

            return YAMLStorage(base_dir=remainder, read_only=read_only)
        if scheme == "sqlite":
            from slayer.storage.sqlite_storage import SQLiteStorage  # ALLOW(import-not-top): circular — backend modules import from this module

            return SQLiteStorage(db_path=_sqlite_uri_path(remainder), read_only=read_only)
        raise ValueError(
            f"Unknown storage scheme '{scheme}'. "
            f"Built-in: yaml, sqlite. "
            f"Registered: {', '.join(_STORAGE_REGISTRY) or 'none'}. "
            f"Use register_storage() to add custom backends."
        )

    if path.endswith(_SQLITE_SUFFIXES):
        from slayer.storage.sqlite_storage import SQLiteStorage  # ALLOW(import-not-top): circular — backend modules import from this module

        return SQLiteStorage(db_path=path, read_only=read_only)

    from slayer.storage.yaml_storage import YAMLStorage  # ALLOW(import-not-top): circular — backend modules import from this module

    return YAMLStorage(base_dir=path, read_only=read_only)


def _check_decomposed_indexes(decomposed: Decomposition) -> None:
    """Refuse a document one of whose datasets has a document index naming a field it lacks or no id."""
    for dataset in decomposed.datasets:
        checked_document_index(dataset)


def _check_table_range_keys(dataset: SlayerDataset) -> None:
    """Refuse a range key of ``dataset`` naming what it may not; a query-backed one is checked by its backing query."""
    if not dataset.source_queries:
        check_range_keys(dataset)


def _check_range_keys_by_backing_query(dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset]) -> None:
    """Refuse a range key of a query-backed ``dataset`` naming neither a column its backing query defines nor a field
    it declares."""
    if dataset.source_queries and dataset.range_keys:
        check_range_keys(named_by_backing_query(dataset, datasets=peers))


def _conditioned_targets_by_backing_query(
    dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset],
) -> dict[str, SlayerDataset]:
    """``peers`` with each query-backed target of a conditioned relationship of ``dataset`` read by its backing
    query's names."""
    targets = {r.to for r in dataset.relationships if r.condition is not None}
    return {n: named_by_backing_query(p, datasets=peers) if n in targets else p for n, p in peers.items()}


def _check_joined_populations(dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset]) -> None:
    """Each joined population of ``dataset``'s source queries reads stored datasets or sibling stages, on fields, and
    each ``unnest`` path reaches a dataset or a list field."""
    stages = {q.name for q in dataset.source_queries or [] if q.name}
    for query in dataset.source_queries or []:
        if isinstance(query, SlayerQuery) and isinstance(query.population, JoinedRelation):
            check_joined_population(query.population, datasets=peers, stages=stages)
            check_unnest_operands(query.population, datasets=peers, stages=stages)
