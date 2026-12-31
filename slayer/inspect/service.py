"""Shared entity-inspection service behind the MCP, REST, CLI and client ``inspect`` surfaces.

``entity_type`` disambiguates a 3-part canonical id shared by, e.g., a field and an aggregation; ``None`` reads it from
the reference, raising ``UntoldKindError`` when it cannot be told.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any, NamedTuple, TypeVar

from slayer.core.document_text import parse_document_text
from slayer.core.time_spine import TIME_SPINE_DATASET
from slayer.core.vocabulary import DATASET_KEYS, ENTITY_KINDS, deprecated_spelling, respelled_token
from slayer.core.errors import (
    AmbiguousDatasetError,
    AmbiguousEntityError,
    EntityResolutionError,
    MeasureCatalogError,
    MemoryNotFoundError,
    OssieDocumentInvalidError,
    SlayerError,
    UnreadableDocumentError,
    UntoldKindError,
)
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.ossie_content import AIContext, ai_instructions
from slayer.core.enums import DataType, McpFlavor
from slayer.core.field_expression import portable_text
from slayer.core.ossie_validity import reads_source_measure
from slayer.core.warnings import DeprecatedInputWarning
from slayer.engine.profiling import ensure_samples_fresh
from slayer.inspect.collection_render import (
    BLOCK_SEP,
    datasource_skeleton_fields,
    render_datasource_list,
    render_dataset_oneliner_index,
    render_datasource_summary,
    with_relationships_as_read,
)
from slayer.inspect.dataset_render import (
    _resolve_inspect_sections,
    load_visible_datasets,
    dataset_skeleton_fields,
    ModelContext,
    agent_context_lines,
    agent_context_payload,
    model_context_line,
    model_context_payload,
    render_dataset_inspection,
    render_dataset_skeleton,
    saved_queries_index,
)
from slayer.inspect.composite_render import (
    CompositeInspection, composite_inspection, composite_markdown, composite_payload,
)
from slayer.inspect.learnings import (
    Learnings, ShownStatement, dataset_ids, find_learnings, query_markdown, query_payload, shown_statement, stored_json,
)
from slayer.inspect.truncation import truncate_description
from slayer.core.markdown import section_anchors, section_subtree, split_anchor
from slayer.help import (
    HELP_KIND, HELP_PREFIX, HelpCatalog, current_anchor, default_catalog, help_links, retired_links,
)
from slayer.memories.links import LinkedEntity, linked_entities
from slayer.memories.models import MEMORY_CANONICAL_PREFIX, Memory
from slayer.memories.resolver import help_form, help_spelling, named_help_topic, resolve_entity
from slayer.core.syntax import entity_segments
from slayer.core.names import entity_reference, match_name, qualified_reference
from slayer.search.render import (
    RenderedEntity,
    collect_dataset_entity_pairs,
    label_lines,
    compact_description_from_learning,
    render_memory_text,
    document_ai_context,
    document_description,
    expression_text,
    render_metric_text,
    render_model_scoped_metric_text,
    time_role_text,
)
from slayer.inspect.ontology_render import (
    capped_descriptions, dataset_concept_lines, dataset_concepts_payload, field_concept_lines, ontology_document_view,
    relationship_concept_lines,
)
from slayer.ontology.use import DatasetAnnotations, FieldAnnotation, RelationshipAnnotation
from slayer.search.concepts import concept_annotations
from slayer.storage.base import StorageBackend

try:  # SlayerQueryEngine is only needed for the dataset sample-data path.
    from slayer.engine.query_engine import SlayerQueryEngine
except Exception:  # pragma: no cover - engine import always succeeds in-repo
    SlayerQueryEngine = None  # type: ignore[assignment, misc]

VALID_ENTITY_TYPES: tuple[str, ...] = (
    "datasource", "dataset", "field", "metric", "aggregation", "memory", "semantic_model", "ontology",
    "ontology_mapping", HELP_KIND,
)
VALID_FORMATS: tuple[str, ...] = ("markdown", "json")
#: Appended to every refusal to infer a kind.
KIND_HINT = f"Pass --type ({', '.join(VALID_ENTITY_TYPES)}) to say which."
_DOCUMENT_LABELS = {"semantic_model": "semantic model; pass '<datasource>.<name>'", "ontology": "ontology",
                    "ontology_mapping": "mapping; pass '<datasource>.<name>'"}

_LEAF_KINDS = {"field", "metric", "aggregation"}

# Kinds for which a null/empty reference renders the collection.
_COLLECTION_KINDS = {"dataset", "datasource", HELP_KIND}
_COLLECTION_UNSUPPORTED = (
    "Collection view (null reference) is only supported for entity_type "
    "'dataset', 'datasource' or 'help'."
)

_Cuttable = TypeVar("_Cuttable", DatasetField, DatasetMetric, Aggregation, ModelScopedMetric)


def _cut_ai_context(value: AIContext | None, max_chars: int | None) -> AIContext | None:
    if isinstance(value, str):
        return truncate_description(value, max_chars)
    if value is None or value.instructions is None:
        return value
    return value.model_copy(update={"instructions": truncate_description(value.instructions, max_chars)})


def _cut(member: _Cuttable, max_chars: int | None) -> _Cuttable:
    """``member`` with its description and ``ai_context`` instructions cut, to render a capped view from."""
    if max_chars is None:
        return member
    update: dict[str, Any] = {"description": truncate_description(member.description, max_chars)}
    if not isinstance(member, Aggregation):
        update["ai_context"] = _cut_ai_context(member.ai_context, max_chars)
    return member.model_copy(update=update)


def _with_cut_leaf(dataset: SlayerDataset, *, leaf: str, max_chars: int | None) -> SlayerDataset:
    """``dataset`` with its member ``leaf`` cut (see ``_cut``)."""
    if max_chars is None:
        return dataset
    return dataset.model_copy(update={
        "fields": [_cut(f, max_chars) if f.name == leaf else f for f in dataset.fields],
        "metrics": [_cut(m, max_chars) if m.name == leaf else m for m in dataset.metrics],
        "aggregations": [_cut(a, max_chars) if a.name == leaf else a for a in dataset.aggregations],
    })

# A rule, not a heading: block bodies may carry their own ``##`` headings.
_BATCH_BLOCK_SEP = "\n\n---\n\n"


def _leaf_member(dataset: SlayerDataset, *, entity_type: str, leaf: str) -> DatasetField | DatasetMetric | None:
    """The field or metric a leaf view shows; ``None`` for an aggregation."""
    if entity_type == "field":
        return dataset.get_field(leaf)
    return dataset.get_metric(leaf) if entity_type == "metric" else None


def _leaf_entry(entry: Any, *, dataset: SlayerDataset, member: DatasetField | DatasetMetric | None, compact: bool,
                typed: DataType | None) -> Any:
    """A leaf's rendered entry: a compact metric's text with only its instructions, and its planned type."""
    if compact and isinstance(member, DatasetMetric):
        entry = entry.model_copy(update={"text": render_metric_text(dataset=dataset, metric=member, compact=True)})
    if typed is not None:
        entry = entry.model_copy(update={"text": f"{entry.text}\nType: {typed.value}"})
    return entry


def _leaf_agent_payload(member: DatasetField | DatasetMetric | None, *, compact: bool,
                        max_chars: int | None) -> dict[str, Any]:
    """A leaf's JSON ``name``, agent context and (a field's) ``dimension``."""
    if member is None:
        return {}
    out = {"name": member.name, **agent_context_payload(member.ai_context, compact=compact, max_chars=max_chars)}
    if isinstance(member, DatasetField) and member.dimension is not None and member.dimension.is_time is not None:
        out["dimension"] = {"is_time": member.dimension.is_time}
    return out


def _with_composite(result: "_OneResult", *, composite: CompositeInspection | None, fmt: str) -> "_OneResult":
    """A compact inspection with a composite's part added."""
    if composite is None or result.is_error:
        return result
    if fmt == "json":
        payload = json.loads(result.serialized)
        payload.update(composite_payload(composite))
        return result._replace(serialized=json.dumps(payload, indent=2, default=str))
    return result._replace(serialized=f"{result.serialized}\n\n{composite_markdown(composite)}")


class _KindReading(NamedTuple):
    """The kinds that find a reference, the resolver's refusal when it read none, and the warnings of reading it."""

    reference: str
    kinds: tuple[str, ...]
    refusal: str | None = None
    warnings: tuple[str, ...] = ()
    ambiguous: bool = False

    @property
    def kind(self) -> str | None:
        return self.kinds[0] if len(self.kinds) == 1 and not self.ambiguous else None

    @property
    def found_twice(self) -> bool:
        """Whether two kinds, or two entities of one kind, find the reference."""
        return self.ambiguous or len(self.kinds) > 1

    @property
    def reason(self) -> str:
        """Why the kind cannot be told."""
        if len(self.kinds) > 1:
            return f"'{self.reference}' names a {' and a '.join(self.kinds)}."
        return f"Cannot tell what '{self.reference}' is" + (f": {self.refusal}" if self.refusal else ".")


class _OneResult(NamedTuple):
    """Outcome of inspecting a single id; ``is_error`` is set explicitly, never inferred."""

    canonical_id: str | None
    is_error: bool
    serialized: str


def load_warnings(dataset: SlayerDataset, *, kind: str | None = None, name: str | None = None) -> list[str]:
    """A dataset's load warnings and unapplied ``SLAYER`` entries; with ``kind`` and ``name``, one entity's."""
    def wanted(k: str, entity: str) -> bool:
        return kind is None or (k == kind and entity.casefold() == (name or "").casefold())

    out = [f"{k} {e.name!r}: {e.load_warning}" for k, entities in (("field", dataset.fields), ("metric", dataset.metrics))
           for e in entities if e.load_warning and wanted(k, e.name)]
    return out + [n.message for n in dataset.extension_notes if wanted(n.kind, n.entity)]


def _with_concepts(payload: dict[str, Any], *, dataset: SlayerDataset, held: DatasetAnnotations) -> dict[str, Any]:
    """A full dataset json ``payload`` with its, its fields' and its relationships' concepts."""
    payload.update(dataset_concepts_payload(held))
    for entry in payload.get("fields") or []:
        entry["concepts"] = [a.model_dump() for a in held.of_field(entry["name"])]
    for entry in payload.get("relationships") or []:
        entry["concepts"] = [a.model_dump() for a in held.of_relationship(
            dataset=dataset.name, to=entry["to"], from_columns=entry["from_columns"], to_columns=entry["to_columns"])]
    return payload


def _field_concepts(held: DatasetAnnotations, *, dataset: SlayerDataset, ontology: str) -> list[tuple[str, str]]:
    """Each ``(concept, field name)`` of ``dataset`` annotated from ``ontology``, entity concepts included."""
    return [(concept, field.name) for field in dataset.fields for a in held.of_field(field.name)
            if a.ontology == ontology for concept in (a.concept, a.entity) if concept is not None]


def _documents_refusal(reference: str, *, kind: str, found: int) -> str:
    """Why ``reference`` names no document, or more than one, of ``kind``."""
    return f"'{reference}' names {'no' if not found else 'more than one'} {_DOCUMENT_LABELS[kind]}."


def _hinted_name(reference: str) -> tuple[str, str, bool]:
    """``(datasource hint, name, quoted)`` of ``[<datasource>.]<name>``, the name bare or double-quoted."""
    parts = entity_segments(reference)
    if parts is not None:
        *hint, name = parts
        if len(hint) <= 1:
            return (hint[0] if hint else ""), name, reference.rstrip().endswith('"')
    hint_text, _, name = reference.rpartition(".")
    return hint_text, name, False


def _memory_full_text(memory: Memory, *, descriptions_max_chars: int | None) -> str:
    """``memory`` as a full inspect renders it; only the learning body is truncated, the tags line stays intact."""
    if descriptions_max_chars is not None:
        learning = truncate_description(text=memory.learning, max_chars=descriptions_max_chars) or ""
        memory = memory.model_copy(update={"learning": learning})
    return render_memory_text(memory=memory)


def _with_query(text: str, query: SlayerQuery | None, *, flavor: McpFlavor, shown: ShownStatement | None = None) -> str:
    """``text`` followed by ``query`` as a code block, when there is one."""
    return text if query is None else "\n\n".join([text, query_markdown(query, flavor=flavor, shown=shown)])


def _with_linked_entities(body: str, linked: list[LinkedEntity]) -> str:
    """``body`` followed by its linked entities, each with its kind and description, flagged when dangling or not
    written as a canonical id."""
    if not linked:
        return body
    lines = ["## Linked entities", ""]
    for entity in linked:
        flags = [f for f, on in (("dangling", entity.dangling), ("not canonical", not entity.canonical)) if on]
        label = ", ".join([*([entity.kind] if entity.kind else []), *flags])
        description = f" — {entity.description}" if entity.description else ""
        lines.append(f"- `{entity.id}` ({label}){description}")
    return "\n\n".join(p for p in (body, "\n".join(lines)) if p)


def _warn_line(*, arg: str, entity_type: str) -> str:
    """Dataset-only-arg warning text (the ``> Warning:`` prefix is added at render time)."""
    return (
        f"'{arg}' is ignored for entity_type "
        f"'{entity_type}' (only applies to datasets)."
    )


def _validated_format(*, entity_type: str, format: str, descriptions_max_chars: int | None) -> str:
    """The normalised output format, after refusing an invalid entity type, format or char cap."""
    if entity_type not in VALID_ENTITY_TYPES:
        raise ValueError(
            f"Invalid entity_type '{entity_type}'. Must be one of: "
            f"{', '.join(sorted(VALID_ENTITY_TYPES))}."
        )
    fmt = format.lower().strip()
    if fmt not in VALID_FORMATS:
        raise ValueError(
            f"Invalid format '{format}'. Must be 'markdown' or 'json'."
        )
    if descriptions_max_chars is not None and descriptions_max_chars < 0:
        raise ValueError(
            f"descriptions_max_chars must be >= 0, got "
            f"{descriptions_max_chars}."
        )
    return fmt


class InspectService:
    """Shared single-entity point-lookup core."""

    def __init__(
        self,
        *,
        storage: StorageBackend,
        engine: SlayerQueryEngine | None = None,
        help_catalog: HelpCatalog | None = None,
        flavor: McpFlavor = McpFlavor.JSON,
    ) -> None:
        """``help_catalog`` defaults to the process default catalog; ``flavor`` is the language stored queries print
        in; the ``sql`` flavour needs ``engine``, which checks the stored statements it shows."""
        if flavor is McpFlavor.SQL and engine is None:
            raise ValueError("an sql-flavour InspectService needs an engine to check the stored statements it shows")
        self._storage = storage
        self._engine = engine
        self._help_catalog = help_catalog
        self._flavor = flavor

    @property
    def help_catalog(self) -> HelpCatalog:
        return self._help_catalog or default_catalog()

    async def inspect(
        self,
        *,
        reference: str | list[str] | None,
        entity_type: str | None = None,
        compact: bool = True,
        format: str = "markdown",
        num_rows: int = 3,
        show_sql: bool = False,
        sections: list[str] | None = None,
        descriptions_max_chars: int | None = None,
    ) -> str:
        """Inspect one entity (``str``), a same-kind batch (list), or the collection (``None``/``[]``).

        Batch blocks keep input order with per-id errors isolated; collections support dataset/datasource only.
        """
        if isinstance(reference, list) and any(not isinstance(ref, str) for ref in reference):
            raise ValueError("reference list must contain only strings.")
        if reference is not None and not isinstance(reference, (str, list)):
            raise ValueError("reference must be a string or a list of strings.")
        refs = [reference] if isinstance(reference, str) else reference or []
        readings: list[_KindReading] = []
        if entity_type is None:
            entity_type, readings = await self._inferred_kind(refs)
        renamed: list[DeprecatedInputWarning] = []
        entity_type = respelled_token(entity_type, ENTITY_KINDS, renamed)
        if sections:
            sections = [respelled_token(section, DATASET_KEYS, renamed) for section in sections]
        renamed_lines = [r.human_message() for r in renamed]
        fmt = _validated_format(
            entity_type=entity_type, format=format, descriptions_max_chars=descriptions_max_chars,
        )

        if not refs:
            collection = await self._collection(entity_type=entity_type, compact=compact, fmt=fmt,
                                                descriptions_max_chars=descriptions_max_chars)
            return self._with_renamed(collection, renamed_lines, fmt=fmt)

        # Seeds every batch id; each id appends its resolver warnings to a copy.
        warnings: list[str] = renamed_lines + self._dataset_only_arg_warnings(
            entity_type=entity_type,
            num_rows=num_rows,
            show_sql=show_sql,
            sections=sections,
        )
        seeds = [[*warnings, *r.warnings] for r in readings] if readings else [warnings] * len(refs)

        if isinstance(reference, str):
            result = await self._inspect_one(
                reference=reference, entity_type=entity_type, compact=compact,
                fmt=fmt, num_rows=num_rows, show_sql=show_sql,
                sections=sections, descriptions_max_chars=descriptions_max_chars,
                warnings=seeds[0],
            )
            return result.serialized
        return await self._inspect_batch(
            references=refs, entity_type=entity_type, compact=compact,
            fmt=fmt, num_rows=num_rows, show_sql=show_sql, sections=sections,
            descriptions_max_chars=descriptions_max_chars, seeds=seeds,
            refusals=[f"{r.reason} {KIND_HINT}" if r.found_twice else None for r in readings] or [None] * len(refs),
        )

    async def _collection(self, *, entity_type: str, compact: bool, fmt: str,
                          descriptions_max_chars: int | None) -> str:
        """Every entity of ``entity_type``: the help topics, datasets or datasources."""
        if entity_type not in _COLLECTION_KINDS:
            raise ValueError(_COLLECTION_UNSUPPORTED)
        if entity_type == HELP_KIND:
            return self._help_listing(fmt=fmt, descriptions_max_chars=descriptions_max_chars)
        if entity_type == "dataset":
            return await self._inspect_collection_dataset(compact=compact, fmt=fmt,
                                                          descriptions_max_chars=descriptions_max_chars)
        return await self._inspect_collection_datasource(compact=compact, fmt=fmt,
                                                         descriptions_max_chars=descriptions_max_chars)

    async def _inferred_kind(self, references: list[str]) -> tuple[str, list[_KindReading]]:
        """The one kind ``references`` share and each reference's reading; ``dataset`` for none."""
        if not references:
            return "dataset", []
        readings = [await self._kind_reading(ref) for ref in references]
        told = sorted({r.kind for r in readings if r.kind is not None})
        if len(told) == 1:
            return told[0], readings
        if len(readings) == 1:
            raise UntoldKindError(readings[0].reason)
        if told:
            raise UntoldKindError("The references are of different kinds: " + ", ".join(
                f"'{r.reference}' ({r.kind or 'unknown'})" for r in readings) + ".")
        raise UntoldKindError(" ".join(r.reason for r in readings))

    async def _kind_reading(self, reference: str) -> _KindReading:
        """Every kind that finds ``reference``, each as its ``entity_type`` finds it."""
        if reference.startswith(HELP_PREFIX) or named_help_topic(reference, catalog=self.help_catalog) is not None:
            return _KindReading(reference, (HELP_KIND,))
        if reference.startswith(MEMORY_CANONICAL_PREFIX):
            return _KindReading(reference, ("memory",))
        refusal, warnings, kinds, own_document = None, [], [], None
        try:
            resolved = await resolve_entity(reference, storage=self._storage, help_catalog=self.help_catalog)
        except (AmbiguousEntityError, AmbiguousDatasetError) as exc:
            return _KindReading(reference, (), str(exc), ambiguous=True)
        except SlayerError as exc:
            refusal = str(exc)
            if await self._finds_dataset_unresolved(reference):
                kinds.append("dataset")
        else:
            warnings = list(resolved.warnings)
            kinds += await self._resolved_kinds(resolved.canonical_forms)
            if kinds == ["datasource"]:
                own_document = (resolved.canonical_forms[0], resolved.canonical_forms[0])
        documents: dict[str, list[tuple[str | None, str]]] = {"semantic_model": [m for m in await self._semantic_models_named(reference) if m != own_document]}
        for kind in ("ontology", "ontology_mapping"):
            documents[kind] = await self._ontology_documents_named(reference, kind=kind)
        for kind, found in documents.items():
            if len(found) > 1:
                return _KindReading(reference, (), _documents_refusal(reference, kind=kind, found=len(found)),
                                    ambiguous=True)
        kinds += [kind for kind, found in documents.items() if found]
        return _KindReading(reference, tuple(kinds), refusal, tuple(warnings))

    async def _finds_dataset_unresolved(self, reference: str) -> bool:
        """Whether ``--type dataset`` finds a ``reference`` the resolver refuses, the time spine included."""
        try:
            return await self._inspected_canonical(reference) is not None
        except SlayerError:
            return False

    async def _resolved_kinds(self, canonical_forms: list[str]) -> list[str]:
        """The kinds of the resolver's one canonical id: a datasource, a dataset or a model-scoped metric, or each of
        field, metric and aggregation its leaf is."""
        if len(canonical_forms) != 1:
            return []
        segments = entity_segments(canonical_forms[0]) or ()
        if len(segments) == 1:
            return ["datasource"]
        if len(segments) == 2:
            ds, name = segments
            return ["dataset" if await self._storage.get_dataset_or_builtin(name, data_source=ds) else "metric"]
        if len(segments) != 3:
            return []
        ds, name, leaf = segments
        dataset = await self._storage.get_dataset_or_builtin(name, data_source=ds)
        if dataset is None:
            return []
        found = (("field", dataset.get_field), ("metric", dataset.get_metric), ("aggregation", dataset.get_aggregation))
        return [kind for kind, get in found if get(leaf) is not None]

    async def _inspect_one(  # NOSONAR(S3776) — single linear dispatch over the six entity kinds; per-kind helpers would obscure the shared output-assembly flow
        self,
        *,
        reference: str,
        entity_type: str,
        compact: bool,
        fmt: str,
        num_rows: int,
        show_sql: bool,
        sections: list[str] | None,
        descriptions_max_chars: int | None,
        warnings: list[str],
    ) -> _OneResult:
        """Dispatch a single id to its per-kind helper."""
        if entity_type == "dataset":
            return await self._inspect_dataset(
                reference=reference, compact=compact, fmt=fmt,
                num_rows=num_rows, show_sql=show_sql, sections=sections,
                descriptions_max_chars=descriptions_max_chars,
                warnings=warnings,
            )
        if entity_type == HELP_KIND:
            return await self._inspect_help(reference=reference, fmt=fmt,
                                            descriptions_max_chars=descriptions_max_chars, warnings=warnings)
        if entity_type == "memory":
            return await self._inspect_memory(
                reference=reference, compact=compact, fmt=fmt,
                descriptions_max_chars=descriptions_max_chars,
                warnings=warnings,
            )
        if entity_type == "datasource":
            return await self._inspect_datasource(
                reference=reference, compact=compact, fmt=fmt,
                descriptions_max_chars=descriptions_max_chars,
                warnings=warnings,
            )
        if entity_type == "semantic_model":
            return await self._inspect_semantic_model(reference=reference, compact=compact, fmt=fmt,
                                                      descriptions_max_chars=descriptions_max_chars, warnings=warnings)
        if entity_type in ("ontology", "ontology_mapping"):
            return await self._inspect_ontology_document(reference=reference, kind=entity_type, compact=compact,
                                                         fmt=fmt, warnings=warnings)
        # field / metric / aggregation
        return await self._inspect_leaf(
            reference=reference, entity_type=entity_type, compact=compact,
            fmt=fmt, descriptions_max_chars=descriptions_max_chars,
            warnings=warnings,
        )

    async def _inspect_batch(
        self,
        *,
        references: list[str],
        entity_type: str,
        compact: bool,
        fmt: str,
        num_rows: int,
        show_sql: bool,
        sections: list[str] | None,
        descriptions_max_chars: int | None,
        seeds: list[list[str]],
        refusals: list[str | None],
    ) -> str:
        """Render a same-kind batch: order preserved, no dedup, per-id errors isolated; ``seeds`` are each id's
        warnings, a ``refusals`` entry fails its id alone."""
        results: list[tuple[str, _OneResult]] = []
        for ref, seed, refusal in zip(references, seeds, refusals, strict=True):
            if refusal is not None:
                results.append((ref, _OneResult(None, True, refusal)))
                continue
            r = await self._inspect_one(
                reference=ref, entity_type=entity_type, compact=compact,
                fmt=fmt, num_rows=num_rows, show_sql=show_sql,
                sections=sections,
                descriptions_max_chars=descriptions_max_chars,
                warnings=seed,
            )
            results.append((ref, r))

        if fmt == "json":
            elements: list[Any] = []
            for ref, r in results:
                if r.is_error:
                    # Keyed by the input ref so the array stays objects-only.
                    elements.append({"reference": ref, "error": r.serialized})
                else:
                    elements.append(json.loads(r.serialized))
            return json.dumps(elements, default=str)

        blocks: list[str] = []
        for ref, r in results:
            header = ref if r.is_error else (r.canonical_id or ref)
            blocks.append(f"## {header}\n{r.serialized}")
        return _BATCH_BLOCK_SEP.join(blocks)

    @staticmethod
    def _dataset_only_arg_warnings(
        *,
        entity_type: str,
        num_rows: int,
        show_sql: bool,
        sections: list[str] | None,
    ) -> list[str]:
        if entity_type == "dataset":
            return []
        out: list[str] = []
        if num_rows != 3:
            out.append(_warn_line(arg="num_rows", entity_type=entity_type))
        if sections:
            out.append(_warn_line(arg="sections", entity_type=entity_type))
        # show_sql is a silent no-op for leaf kinds.
        if show_sql and entity_type in ("datasource", "memory"):
            out.append(_warn_line(arg="show_sql", entity_type=entity_type))
        return out


    @classmethod
    def _with_renamed(cls, rendered: str, renamed: list[str], *, fmt: str) -> str:
        """A collection render with the pre-2.0 spellings it read reported (a JSON object's ``warnings``)."""
        if not renamed:
            return rendered
        if fmt != "json":
            return cls._markdown_with_warnings(rendered, renamed)
        payload = json.loads(rendered)
        payload["warnings"] = [*payload.get("warnings", []), *renamed]
        return json.dumps(payload, indent=2)

    @staticmethod
    def _markdown_with_warnings(body: str, warnings: list[str]) -> str:
        if not warnings:
            return body
        warn_block = "\n".join(f"> Warning: {w}" for w in warnings)
        if body:
            return f"{body}\n\n{warn_block}"
        return warn_block

    # Collection views (null / [] reference)

    async def _load_visible_datasets(self, ds_name: str) -> list[SlayerDataset]:
        """Visible, name-sorted datasets of one datasource, built-in datasets included."""
        datasets = await load_visible_datasets(self._storage, ds_name)
        datasets.extend(await self._storage.builtin_datasets(ds_name))
        datasets.sort(key=lambda m: m.name)
        return datasets

    async def _inspect_collection_dataset(
        self,
        *,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
    ) -> str:
        ds_names = await self._storage.list_datasources()
        if not ds_names:
            if fmt == "json":
                return json.dumps({
                    "entity_type": "dataset",
                    "collection": True,
                    "datasources": [],
                    "warnings": [],
                }, indent=2)
            return "No datasets found."

        # Build per-DS groups; ``datasets is None`` marks an invalid-config DS.
        groups: list[tuple[str, list[SlayerDataset] | None]] = []
        inherited_errors: dict[str, dict[str, str]] = {}
        for ds in ds_names:
            try:
                await self._storage.get_datasource(ds)
            except Exception:  # noqa: BLE001 — invalid config: mark + continue
                groups.append((ds, None))
                continue
            datasets, inherited_errors[ds] = await with_relationships_as_read(
                await self._load_visible_datasets(ds), self._engine,
            )
            groups.append((ds, datasets))

        if compact:
            return render_dataset_oneliner_index(
                groups=groups, fmt=fmt, warnings=[], inherited_errors=inherited_errors,
            )
        if fmt == "json":
            return await self._collection_dataset_verbose_json(
                groups=groups, descriptions_max_chars=descriptions_max_chars, inherited_errors=inherited_errors,
            )
        return await self._collection_dataset_verbose_markdown(
            groups=groups, descriptions_max_chars=descriptions_max_chars, inherited_errors=inherited_errors,
        )

    async def _collection_dataset_verbose_json(
        self,
        *,
        groups: list[tuple[str, list[SlayerDataset] | None]],
        descriptions_max_chars: int | None,
        inherited_errors: dict[str, dict[str, str]],
    ) -> str:
        entries: list[dict[str, Any]] = []
        for ds, datasets in groups:
            if datasets is None:
                entries.append(
                    {"data_source": ds, "error": "invalid config", "datasets": []}
                )
            else:
                entries.append(json.loads(await render_datasource_summary(
                    storage=self._storage, datasource_name=ds, datasets=datasets, fmt="json",
                    compact=False, descriptions_max_chars=descriptions_max_chars,
                    inherited_errors=inherited_errors.get(ds),
                )))
        return json.dumps({
            "entity_type": "dataset",
            "collection": True,
            "datasources": entries,
            "warnings": [],
        }, indent=2, default=str)

    async def _collection_dataset_verbose_markdown(
        self,
        *,
        groups: list[tuple[str, list[SlayerDataset] | None]],
        descriptions_max_chars: int | None,
        inherited_errors: dict[str, dict[str, str]],
    ) -> str:
        blocks: list[str] = []
        for ds, datasets in groups:
            if datasets is None:
                blocks.append(f"Datasource '{ds}' has an invalid config.")
                continue
            blocks.append(await render_datasource_summary(
                storage=self._storage, datasource_name=ds, datasets=datasets, fmt="markdown",
                compact=False, descriptions_max_chars=descriptions_max_chars,
                inherited_errors=inherited_errors.get(ds),
            ))
        return BLOCK_SEP.join(blocks)

    async def _inspect_collection_datasource(
        self,
        *,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
    ) -> str:
        ds_names = await self._storage.list_datasources()
        if not ds_names:
            return render_datasource_list(pairs=[], fmt=fmt, warnings=[],
                                          read_only=self._storage.opened_read_only() is not None)

        if compact:
            pairs: list[tuple[str, str | None]] = []
            for name in ds_names:
                try:
                    cfg = await self._storage.get_datasource(name)
                    pairs.append((name, cfg.type if cfg is not None else "unknown"))
                except Exception:  # noqa: BLE001 — invalid config sentinel
                    pairs.append((name, None))
            return render_datasource_list(pairs=pairs, fmt=fmt, warnings=[])

        if fmt == "json":
            return await self._collection_datasource_verbose_json(
                ds_names=ds_names, descriptions_max_chars=descriptions_max_chars,
            )
        return await self._collection_datasource_verbose_markdown(
            ds_names=ds_names, descriptions_max_chars=descriptions_max_chars,
        )

    async def _collection_datasource_verbose_json(
        self,
        *,
        ds_names: list[str],
        descriptions_max_chars: int | None,
    ) -> str:
        entries: list[dict[str, Any]] = []
        for ds in ds_names:
            try:
                cfg = await self._storage.get_datasource(ds)
            except Exception:  # noqa: BLE001 — invalid config: error entry
                entries.append({"name": ds, "error": "invalid config"})
                continue
            entries.append(datasource_skeleton_fields(
                name=ds,
                description=cfg.description if cfg is not None else None,
                datasets=await self._load_visible_datasets(ds),
                descriptions_max_chars=descriptions_max_chars,
            ))
        return json.dumps({
            "entity_type": "datasource",
            "collection": True,
            "datasources": entries,
            "warnings": [],
        }, indent=2, default=str)

    async def _collection_datasource_verbose_markdown(
        self,
        *,
        ds_names: list[str],
        descriptions_max_chars: int | None,
    ) -> str:
        blocks: list[str] = []
        for ds in ds_names:
            try:
                await self._storage.get_datasource(ds)
            except Exception:  # noqa: BLE001 — invalid config: error block
                blocks.append(f"Datasource: {ds}\nERROR: invalid config")
                continue
            blocks.append(await self._render_datasource(
                ds_name=ds, compact=False, fmt="markdown",
                descriptions_max_chars=descriptions_max_chars, warnings=[], learnings=Learnings.none(),
            ))
        return BLOCK_SEP.join(blocks)

    async def _inspect_memory(
        self,
        *,
        reference: str,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
        warnings: list[str],
    ) -> _OneResult:
        if not reference.startswith(MEMORY_CANONICAL_PREFIX):
            return _OneResult(None, True, (
                f"entity_type='memory' requires a 'memory:<id>' reference; "
                f"got '{reference}'. Memory references must start with "
                f"'memory:'."
            ))
        if named_help_topic(reference, catalog=self.help_catalog) is not None:
            return await self._inspect_help(reference=reference, fmt=fmt,
                                            descriptions_max_chars=descriptions_max_chars, warnings=warnings)
        memory_id, anchor = split_anchor(reference[len(MEMORY_CANONICAL_PREFIX):])
        try:
            mem = await self._storage.get_memory(memory_id)
        except MemoryNotFoundError:
            return _OneResult(None, True, (
                f"No memory with id '{memory_id}' found "
                f"(reference '{reference}')."
            ))
        canonical = f"memory:{mem.id}"
        if anchor is not None:
            return self._section_result(text=mem.learning, reference=f"{canonical}#{anchor}", anchor=anchor,
                                        entity_type="memory", fmt=fmt, max_chars=descriptions_max_chars,
                                        warnings=warnings)
        description = truncate_description(
            text=mem.description or compact_description_from_learning(mem.learning), max_chars=descriptions_max_chars,
        )
        full_text = "" if compact else _memory_full_text(mem, descriptions_max_chars=descriptions_max_chars)
        query = None if compact else mem.query
        linked = await linked_entities(mem.learning, tags=mem.entities, storage=self._storage,
                                       help_catalog=self.help_catalog)
        learnings = await self._learnings([canonical], compact=compact, max_chars=descriptions_max_chars,
                                          exclude=mem.id)
        shown, warnings = await self._shown(mem.query_statement, [query] if query is not None else None,
                                            warnings=warnings, entity=canonical)

        if fmt == "json":
            payload: dict[str, Any] = {
                "canonical_id": canonical,
                "entity_type": "memory",
                "description": description,
            }
            if full_text:
                payload["text"] = full_text
            if query is not None:
                payload["query"] = query_payload(query, flavor=self._flavor, shown=shown)
                payload.update(stored_json(query, shown=shown))
            payload["linked_entities"] = [e.model_dump() for e in linked]
            learnings.into(payload)
            payload["warnings"] = warnings
            return _OneResult(canonical, False, json.dumps(payload))
        text = description if compact else _with_query(full_text, query, flavor=self._flavor, shown=shown)
        body = learnings.with_markdown(_with_linked_entities(text or "", linked))
        return _OneResult(canonical, False, self._markdown_with_warnings(body, warnings))

    async def _shown(self, text: str | None, stored: Sequence[Any] | None, *, warnings: list[str], entity: str,
                     dataset: str | None = None,
                     data_source: str | None = None) -> tuple[ShownStatement | None, list[str]]:
        """The statement shown for ``stored``, and ``warnings`` plus its mismatch warning."""
        shown = await shown_statement(self._engine, text, stored, entity=entity, flavor=self._flavor, dataset=dataset,
                                      data_source=data_source)
        return shown, warnings if shown is None or shown.warning is None else [*warnings, shown.warning]

    async def _learnings(self, wanted: list[str], *, compact: bool, max_chars: int | None,
                         exclude: str | None = None) -> Learnings:
        return await find_learnings(self._storage, wanted=wanted, compact=compact, max_chars=max_chars,
                                    exclude=exclude, flavor=self._flavor, engine=self._engine)

    def _section_result(self, *, text: str, reference: str, anchor: str, entity_type: str, fmt: str,
                        max_chars: int | None, warnings: list[str]) -> _OneResult:
        """The section ``anchor`` of ``text`` with its nested sections, capped at ``max_chars``; an unknown anchor
        lists the text's anchors."""
        subtree = section_subtree(text, anchor)
        if subtree is None:
            anchors = section_anchors(text)
            known = f"its anchors: {', '.join(anchors)}" if anchors else "it has no headings"
            return _OneResult(None, True, f"No section '{anchor}' in '{reference.partition('#')[0]}'; {known}.")
        section = truncate_description(text=subtree, max_chars=max_chars) or ""
        if fmt == "json":
            return _OneResult(reference, False, json.dumps({
                "canonical_id": reference, "entity_type": entity_type, "text": section, "warnings": warnings}))
        return _OneResult(reference, False, self._markdown_with_warnings(section, warnings))

    def _help_listing(self, *, fmt: str, descriptions_max_chars: int | None) -> str:
        """Every topic of the catalog in order, with its id and description."""
        listed = [(t.reference, truncate_description(text=t.description, max_chars=descriptions_max_chars))
                  for t in self.help_catalog.topics]
        if fmt == "json":
            return json.dumps({"entity_type": HELP_KIND, "topics": [
                {"canonical_id": ref, "description": description} for ref, description in listed]}, indent=2)
        return "\n".join(["# Help topics", "", *(f"- `{ref}` — {description}" for ref, description in listed)])

    async def _inspect_help(self, *, reference: str, fmt: str, descriptions_max_chars: int | None,
                            warnings: list[str]) -> _OneResult:
        """A help topic's full body and the topics it links, whatever ``compact`` is, or one section of it by
        ``#<anchor>``; ``memory:help.<topic>`` reads it, deprecated."""
        catalog = self.help_catalog
        reference, anchor = split_anchor(reference)
        if catalog.redirected(help_form(reference)):
            anchor = None
        try:
            spelled = help_spelling(reference, catalog=catalog)
        except EntityResolutionError as exc:
            return _OneResult(None, True, str(exc))
        if spelled is None:
            topic = catalog.get(reference)
            if topic is None:
                return _OneResult(None, True, (f"No help topic {reference!r}; known topics: "
                                               f"{', '.join(t.reference for t in catalog.topics)}."))
        else:
            topic = catalog.require(spelled[0])
            warnings = [*warnings, *spelled[1]]
        if anchor is not None:
            current = current_anchor(topic.id, anchor)
            if current != anchor:
                warnings = [*warnings, deprecated_spelling(f"{topic.reference}#{anchor}",
                                                           f"{topic.reference}#{current}").human_message()]
            return self._section_result(text=topic.body, reference=f"{topic.reference}#{current}", anchor=current,
                                        entity_type=HELP_KIND, fmt=fmt, max_chars=descriptions_max_chars,
                                        warnings=warnings)
        body = truncate_description(text=topic.body, max_chars=descriptions_max_chars) or ""
        linked = [LinkedEntity(id=t.reference, kind=HELP_KIND, description=t.description)
                  for t in help_links(topic, catalog=catalog)]
        warnings = [*warnings, *(deprecated_spelling(old, new).human_message() for old, new in retired_links(topic))]
        learnings = await self._learnings([topic.reference], compact=False, max_chars=descriptions_max_chars)
        if fmt == "json":
            return _OneResult(topic.reference, False, json.dumps(learnings.into({
                "canonical_id": topic.reference, "entity_type": HELP_KIND,
                "description": truncate_description(text=topic.description, max_chars=descriptions_max_chars),
                "text": body, "linked_entities": [e.model_dump() for e in linked]}) | {"warnings": warnings}))
        return _OneResult(topic.reference, False, self._markdown_with_warnings(
            learnings.with_markdown(_with_linked_entities(body, linked)), warnings))

    async def _resolve_single_canonical(
        self, *, reference: str, warnings: list[str],
    ) -> tuple[str, list[str]] | _OneResult:
        """``(canonical, warnings)`` for a single-canonical reference, else an error ``_OneResult``."""
        try:
            res = await resolve_entity(
                reference, storage=self._storage, source_dataset=None,
            )
        except (EntityResolutionError, AmbiguousDatasetError) as exc:
            # AmbiguousDatasetError is not an EntityResolutionError subclass.
            return _OneResult(None, True, str(exc))
        warnings = warnings + [w for w in res.warnings if w not in warnings]
        if len(res.canonical_forms) != 1:
            return _OneResult(None, True, (
                f"Internal error: reference '{reference}' resolved to "
                f"{len(res.canonical_forms)} canonical forms; expected 1."
            ))
        return res.canonical_forms[0], warnings

    async def _inspect_datasource(
        self,
        *,
        reference: str,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
        warnings: list[str],
    ) -> _OneResult:
        resolved = await self._resolve_single_canonical(
            reference=reference, warnings=warnings,
        )
        if isinstance(resolved, _OneResult):
            return resolved
        canonical, warnings = resolved

        known = set(await self._storage.list_datasources())
        ds_name: str | None = None
        if "." not in canonical and canonical in known:
            ds_name = canonical
        elif reference in known:
            ds_name = reference
        if ds_name is None:
            return _OneResult(None, True, (
                f"'{reference}' is not a datasource (resolved to "
                f"'{canonical}'). Known datasources: "
                f"{', '.join(sorted(known))}."
            ))
        body = await self._render_datasource(
            ds_name=ds_name, compact=compact, fmt=fmt,
            descriptions_max_chars=descriptions_max_chars, warnings=warnings,
            learnings=await self._learnings([ds_name], compact=compact, max_chars=descriptions_max_chars),
        )
        return _OneResult(ds_name, False, body)

    async def _render_datasource(
        self,
        *,
        ds_name: str,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
        warnings: list[str],
        learnings: Learnings,
    ) -> str:
        """A datasource's view; ``learnings`` follow its body."""
        cfg = await self._storage.get_datasource(ds_name)
        description = cfg.description if cfg is not None else None
        trunc_desc = truncate_description(
            text=description, max_chars=descriptions_max_chars,
        )

        if compact:
            if fmt == "json":
                return json.dumps(learnings.into({
                    "canonical_id": ds_name,
                    "entity_type": "datasource",
                    "description": trunc_desc,
                }) | {"warnings": warnings})
            return self._markdown_with_warnings(learnings.with_markdown(trunc_desc or ""), warnings)

        datasets = await self._load_visible_datasets(ds_name)
        granularities = [g.model_dump(mode="json") for g in (cfg.granularities if cfg is not None else [])]
        saved = saved_queries_index(datasets, max_chars=descriptions_max_chars)

        if fmt == "json":
            return json.dumps(learnings.into({
                "canonical_id": ds_name,
                "entity_type": "datasource",
                "description": trunc_desc,
                **({"time_zone": cfg.time_zone} if cfg is not None and cfg.time_zone else {}),
                "granularities": granularities,
                "datasets": [
                    dataset_skeleton_fields(
                        dataset=m, max_chars=descriptions_max_chars, saved_queries=saved.get(m.name),
                    )
                    for m in datasets
                ],
            }) | {"warnings": warnings}, indent=2, default=str)

        md_lines: list[str] = [f"Datasource: {ds_name}"]
        if trunc_desc:
            md_lines.append(f"Description: {trunc_desc}")
        if cfg is not None and cfg.time_zone:
            md_lines.append(f"Time zone: {cfg.time_zone}")
        if granularities:
            md_lines.append("Custom granularities: " + ", ".join(
                f"`{g['name']}` ({g['multiple']} × {g['base']} from {g['origin']})" for g in granularities
            ))
        for m in datasets:
            md_lines.append(f"\n## `{m.name}`")
            md_lines.append(
                render_dataset_skeleton(
                    dataset=m, max_chars=descriptions_max_chars, saved_queries=saved.get(m.name),
                )
            )
        return self._markdown_with_warnings(learnings.with_markdown("\n".join(md_lines)), warnings)

    async def _inspected_canonical(self, reference: str) -> str | None:
        """``reference``'s canonical dataset id, the time spine's included; ``None`` when it names no dataset."""
        canonical = await self._resolve_dataset_canonical(reference)
        read = entity_segments(reference) or (reference,)
        if canonical is None and read[-1] == TIME_SPINE_DATASET:
            spine = await self._storage.get_dataset_or_builtin(
                TIME_SPINE_DATASET, data_source=read[0] if len(read) > 1 else None,
            )
            canonical = entity_reference(spine.data_source, TIME_SPINE_DATASET) if spine is not None else None
        return canonical

    async def _inspect_dataset(
        self,
        *,
        reference: str,
        compact: bool,
        fmt: str,
        num_rows: int,
        show_sql: bool,
        sections: list[str] | None,
        descriptions_max_chars: int | None,
        warnings: list[str],
    ) -> _OneResult:
        try:
            canonical = await self._inspected_canonical(reference)
        except AmbiguousDatasetError as exc:
            return _OneResult(None, True, str(exc))
        if canonical is None:
            return _OneResult(None, True, (
                f"'{reference}' does not resolve to a dataset. Pass a "
                f"datasource-qualified dataset id (e.g. '<ds>.<dataset>') or a "
                f"bare dataset name."
            ))
        ds_name, dataset_name, *_ = entity_segments(canonical) or (canonical, "")
        dataset = await self._storage.get_dataset_or_builtin(dataset_name, data_source=ds_name)
        if dataset is None:
            return _OneResult(None, True, (
                f"Dataset '{canonical}' not found "
                f"(reference '{reference}')."
            ))
        warnings = [*warnings, *load_warnings(dataset)]
        held = await self._dataset_concepts(dataset, max_chars=descriptions_max_chars)
        model_context = await self._model_context(dataset)
        composite = await composite_inspection(dataset, storage=self._storage) if dataset.composite else None
        if composite is not None:
            dataset = composite.view
        if compact:
            result = await self._compact_dataset(dataset=dataset, data_source=ds_name, canonical=canonical, held=held,
                                                 fmt=fmt, descriptions_max_chars=descriptions_max_chars,
                                                 warnings=warnings, model_context=model_context, sections=sections)
            return _with_composite(result, composite=composite, fmt=fmt)
        shown, warnings = await self._shown(dataset.source_statement, dataset.source_queries, warnings=warnings,
                                            entity=f"dataset {dataset.name!r}", dataset=dataset.name,
                                            data_source=dataset.data_source)
        rendered = await render_dataset_inspection(
            model_context=model_context,
            dataset=dataset,
            shown=shown,
            storage=self._storage,
            engine=self._engine if composite is None else None,
            statement_engine=self._engine,
            num_rows=num_rows,
            show_sql=show_sql,
            format=fmt,
            sections=sections,
            descriptions_max_chars=descriptions_max_chars,
            flavor=self._flavor,
        )
        if fmt == "json":
            payload = _with_concepts(json.loads(rendered), dataset=dataset, held=held)
            payload["canonical_id"] = canonical
            payload["warnings"] = warnings
            if composite is not None:
                payload.update(composite_payload(composite))
            return _OneResult(
                canonical, False, json.dumps(payload, indent=2, default=str),
            )
        concepts = await self._dataset_concept_markdown(dataset, held, sections=sections)
        shown = [rendered, *([composite_markdown(composite)] if composite is not None else []), *concepts]
        return _OneResult(
            canonical, False, self._markdown_with_warnings("\n\n".join(shown), warnings),
        )

    async def _model_context(self, dataset: SlayerDataset) -> ModelContext | None:
        """The semantic model declaring ``dataset``, with its instructions when its document reads and has any; the
        datasource model only when it has instructions."""
        if not dataset.data_source:
            return None
        name = await self._storage.semantic_model_owner(dataset.name, dataset.data_source)
        if name is None:
            return None
        instructions = await self._document_instructions(name, dataset=dataset)
        if name == dataset.data_source and not instructions:
            return None
        return ModelContext(name=name, instructions=instructions)

    async def _document_instructions(self, name: str, *, dataset: SlayerDataset) -> str | None:
        try:
            text = await self._storage.get_semantic_model_text(name, data_source=dataset.data_source)
            doc = parse_document_text(text) if text else {}
        except (UnreadableDocumentError, OssieDocumentInvalidError):
            return None
        return ai_instructions(document_ai_context(doc if isinstance(doc, dict) else {})) or None

    async def _compact_dataset(self, *, dataset: SlayerDataset, data_source: str, canonical: str,
                               held: DatasetAnnotations, fmt: str, descriptions_max_chars: int | None,
                               warnings: list[str], model_context: ModelContext | None = None,
                               sections: list[str] | None = None) -> _OneResult:
        """The skeleton and its learnings; runs no query against the datasource."""
        shown, _ = _resolve_inspect_sections(sections)
        learnings = (await self._learnings(dataset_ids(dataset), compact=True, max_chars=descriptions_max_chars)
                     if "learnings" in shown else Learnings.none())
        saved_queries = saved_queries_index(
            await self._load_visible_datasets(data_source), max_chars=descriptions_max_chars,
        ).get(dataset.name)
        if fmt == "json":
            payload = dict(dataset_skeleton_fields(
                dataset=dataset, max_chars=descriptions_max_chars, saved_queries=saved_queries, flavor=self._flavor,
            ))
            payload.update(dataset_concepts_payload(held))
            payload.update(model_context_payload(model_context, max_chars=descriptions_max_chars))
            payload["canonical_id"] = canonical
            payload["entity_type"] = "dataset"
            learnings.into(payload)
            payload["warnings"] = warnings
            return _OneResult(
                canonical, False, json.dumps(payload, indent=2, default=str),
            )
        body = "\n".join([render_dataset_skeleton(
            dataset=dataset, max_chars=descriptions_max_chars, saved_queries=saved_queries, flavor=self._flavor,
        ), *model_context_line(model_context, max_chars=descriptions_max_chars), *dataset_concept_lines(held)])
        return _OneResult(canonical, False, self._markdown_with_warnings(
            learnings.with_markdown(f"# `{dataset.name}`\n{body}"), warnings,
        ))

    async def _dataset_concepts(self, dataset: SlayerDataset, *, max_chars: int | None = None) -> DatasetAnnotations:
        """``dataset``'s concept annotations as the caller sees them, descriptions cut to ``max_chars``."""
        held = await concept_annotations(self._storage, dataset.data_source) if dataset.data_source else None
        return capped_descriptions(held.of(dataset.name), max_chars) if held is not None else DatasetAnnotations()

    async def _dataset_concept_markdown(self, dataset: SlayerDataset, held: DatasetAnnotations, *,
                                        sections: list[str] | None) -> list[str]:
        """The ontology section of a full dataset view: its concepts, and its visible fields' and its relationships'
        when those sections are shown."""
        if held.empty and not held.lineups:
            return []
        shown, _ = _resolve_inspect_sections(sections)
        lines = [*dataset_concept_lines(held)]
        for field in (f for f in dataset.fields if not f.hidden and "fields" in shown):
            found = field_concept_lines(held.of_field(field.name))
            lines += [f"Field `{field.name}`:", *found[1:]] if found else []
        if "relationships" in shown:
            peers, _ = await self._storage.load_datasets(data_source=dataset.data_source)
            for name, lined_up in self._relationship_concepts(dataset, held, peers=peers):
                lines += relationship_concept_lines(name, lined_up)
        return ["## Ontology concepts\n" + "\n".join(lines)] if lines else []

    @staticmethod
    def _relationship_concepts(dataset: SlayerDataset, held: DatasetAnnotations, *,
                               peers: list[SlayerDataset]) -> list[tuple[str, list[RelationshipAnnotation]]]:
        """Each relationship to or from ``dataset`` and the ontology relationships it lines up with."""
        out: list[tuple[str, list[RelationshipAnnotation]]] = []
        declared = [(dataset, r) for r in dataset.relationships] + [
            (p, r) for p in peers if p.name != dataset.name for r in p.relationships if r.to == dataset.name]
        for owner, relationship in declared:
            found = held.of_relationship(dataset=owner.name, to=relationship.to,
                                         from_columns=[a for a, _ in relationship.column_pairs],
                                         to_columns=[b for _, b in relationship.column_pairs])
            if found:
                out.append((relationship.name or f"{owner.name} → {relationship.to}", found))
        return out

    async def _resolve_dataset_canonical(self, reference: str) -> str | None:
        """Resolve ``reference`` to a ``<ds>.<dataset>`` id, even when the resolver picked a same-named datasource."""
        try:
            res = await resolve_entity(
                reference, storage=self._storage, source_dataset=None,
            )
        except AmbiguousDatasetError:
            raise
        except EntityResolutionError:
            res = None
        if res is not None and len(res.canonical_forms) == 1:
            canonical = res.canonical_forms[0]
            if len(entity_segments(canonical) or ()) == 2:
                return canonical
        # Only the whole reference is a dataset candidate, never a dotted ref's last segment.
        try:
            ident = await self._storage.resolve_dataset_identity(reference)
        except AmbiguousDatasetError:
            raise
        except Exception:
            ident = None
        if ident is not None:
            return entity_reference(ident[0], ident[1])
        return None

    async def _leaf_annotations(self, *, dataset: SlayerDataset, entity_type: str, leaf: str,
                                descriptions_max_chars: int | None) -> tuple[list[FieldAnnotation], list[str]]:
        """A leaf's concept annotations (fields only) and its label lines."""
        if entity_type == "field":
            held = await self._dataset_concepts(dataset, max_chars=descriptions_max_chars)
            member = dataset.get_field(leaf)
            return held.of_field(leaf), label_lines(member) if member is not None else []
        member = dataset.get_metric(leaf) if entity_type == "metric" else None
        return [], label_lines(member) if member is not None else []

    async def _inspect_leaf(
        self,
        *,
        reference: str,
        entity_type: str,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
        warnings: list[str],
    ) -> _OneResult:
        if entity_type == "metric" and len(entity_segments(reference) or (reference,)) <= 2:
            scoped = await self._inspect_model_scoped(reference=reference, compact=compact, fmt=fmt,
                                                      descriptions_max_chars=descriptions_max_chars, warnings=warnings)
            if scoped is not None:
                return scoped
        resolved = await self._resolve_single_canonical(
            reference=reference, warnings=warnings,
        )
        if isinstance(resolved, _OneResult):
            return resolved
        canonical, warnings = resolved
        segments = entity_segments(canonical) or ()
        if len(segments) != 3:
            return _OneResult(canonical, True, (
                f"'{reference}' resolved to '{canonical}', which is not a "
                f"{entity_type} (expected a '<ds>.<dataset>.<leaf>' id)."
            ))
        ds_name, dataset_name, leaf = segments
        dataset = await self._storage.get_dataset(dataset_name, data_source=ds_name)
        if dataset is None:
            return _OneResult(None, True, (
                f"Dataset '{ds_name}.{dataset_name}' not found "
                f"(reference '{reference}')."
            ))

        dataset = await self._maybe_refresh_leaf_sample(
            dataset=dataset, entity_type=entity_type, compact=compact, leaf=leaf,
        )
        warnings = [*warnings, *load_warnings(dataset, kind=entity_type, name=leaf)]

        cut = _with_cut_leaf(dataset, leaf=leaf, max_chars=descriptions_max_chars)
        pairs = collect_dataset_entity_pairs(dataset=cut, include_hidden=True)
        matches = [
            p for p in pairs
            if p.canonical_id == canonical and p.kind == entity_type
        ]
        if len(matches) == 1:
            return await self._matched_leaf(
                match=matches[0], dataset=dataset, cut=cut, canonical=canonical, entity_type=entity_type, leaf=leaf,
                compact=compact, fmt=fmt, descriptions_max_chars=descriptions_max_chars, warnings=warnings)
        return _OneResult(canonical, True, self._leaf_lookup_error(
            canonical=canonical, entity_type=entity_type, leaf=leaf,
            ds_name=ds_name, dataset_name=dataset_name, pairs=pairs,
            match_count=len(matches),
        ))

    async def _matched_leaf(
        self, *, match: RenderedEntity, dataset: SlayerDataset, cut: SlayerDataset, canonical: str, entity_type: str,
        leaf: str, compact: bool, fmt: str, descriptions_max_chars: int | None, warnings: list[str],
    ) -> _OneResult:
        """The one entity ``canonical`` names (``cut``: ``dataset`` with its texts cut), rendered with its annotations
        and, for a metric, its planned type."""
        concepts, labels = await self._leaf_annotations(
            dataset=dataset, entity_type=entity_type, leaf=leaf, descriptions_max_chars=descriptions_max_chars)
        typed, unread = (await self._source_measure_type(dataset=dataset, leaf=leaf) if entity_type == "metric"
                         else (None, None))
        if unread is not None:
            warnings = [*warnings, unread]
        member = _leaf_member(dataset, entity_type=entity_type, leaf=leaf)
        entry = _leaf_entry(match, dataset=cut, member=_leaf_member(cut, entity_type=entity_type, leaf=leaf),
                            compact=compact, typed=typed)
        body = self._render_leaf_entry(
            entry=entry, canonical=canonical, entity_type=entity_type, compact=compact, fmt=fmt,
            descriptions_max_chars=descriptions_max_chars, warnings=warnings, concepts=concepts, labels=labels,
            member=member,
            learnings=await self._learnings([canonical], compact=compact, max_chars=descriptions_max_chars),
        )
        return _OneResult(canonical, False, body)

    async def _source_measure_type(self, *, dataset: SlayerDataset, leaf: str) -> tuple[DataType | None, str | None]:
        """The type of metric ``leaf`` when it evaluates a source measure, as the engine plans it from the measure
        relation's catalog (``None`` when it does not plan), and a warning when that catalog cannot be read."""
        metric = dataset.get_metric(leaf)
        if metric is None or metric.name is None or self._engine is None or metric.load_warning is not None \
                or not reads_source_measure(portable_text(metric.expression)):
            return None, None
        try:
            found = await self._engine.planned_column_types(
                {"population": dataset.name, "metrics": [qualified_reference(dataset.name, metric.name)]},
                data_source=dataset.data_source)
        except MeasureCatalogError as error:
            return None, f"Metric {metric.name!r} is shown without its type: {error}"
        except SlayerError:  # a metric that does not plan is reported without a type
            return None, None
        return (found[0] if found else None), None

    async def _inspect_semantic_model(self, *, reference: str, compact: bool, fmt: str,
                                      descriptions_max_chars: int | None, warnings: list[str]) -> _OneResult:
        """A document: its description, the datasets, relationships and model-scoped metrics the caller sees."""
        found = await self._semantic_models_named(reference)
        if len(found) != 1:
            return _OneResult(None, True, _documents_refusal(reference, kind="semantic_model", found=len(found)))
        ds, name = found[0]
        try:
            text = await self._storage.get_semantic_model_text(name, data_source=ds) or ""
            doc = parse_document_text(text) if text else {}
        except (UnreadableDocumentError, OssieDocumentInvalidError) as exc:
            doc = {}
            warnings = [*warnings, f"Semantic model '{ds}.{name}' does not load: {exc}"]
        doc = doc if isinstance(doc, dict) else {}
        loaded, _ = await self._storage.load_datasets(data_source=ds)
        members = [d for d in loaded if d.semantic_model == name]
        metrics = [m for m in await self._storage.list_model_scoped_metrics(ds) if m.semantic_model == name]
        relationships = [f"{qualified_reference(d.name, r.name or r.to)} → {qualified_reference(r.to)}"
                         for d in members for r in d.relationships]
        canonical = entity_reference(ds, name)
        ai_context = document_ai_context(doc)
        payload: dict[str, Any] = {
            "canonical_id": canonical, "entity_type": "semantic_model", "name": name,
            "description": truncate_description(text=document_description(doc), max_chars=descriptions_max_chars),
            **agent_context_payload(ai_context, compact=compact, max_chars=descriptions_max_chars),
            "datasets": [d.name for d in members], "relationships": relationships,
            "metrics": [{"name": m.name, "expression": expression_text(m.expression)} for m in metrics],
            "warnings": warnings,
        }
        if fmt == "json":
            return _OneResult(canonical, False, json.dumps(payload))
        lines = [f"# Semantic model `{name}` (datasource `{ds}`)"]
        lines += [payload["description"]] if payload["description"] else []
        lines += agent_context_lines(ai_context, compact=compact, max_chars=descriptions_max_chars)
        lines += ["", "Datasets: " + (", ".join(f"`{d}`" for d in payload["datasets"]) or "_(none)_"),
                  "Relationships: " + (", ".join(f"`{r}`" for r in relationships) or "_(none)_"),
                  "Model-scoped metrics:" if metrics else "Model-scoped metrics: _(none)_",
                  *(f"- `{m.name}`: {expression_text(m.expression)}" for m in metrics)]
        return _OneResult(canonical, False, self._markdown_with_warnings("\n".join(lines), warnings))

    async def _semantic_models_named(self, reference: str) -> list[tuple[str, str]]:
        """The ``(datasource, name)`` of each semantic model ``reference`` names, the name matched in any case."""
        ds_hint, name, _ = _hinted_name(reference)
        return [(ds, n) for ds, n in await self._storage.list_semantic_models(data_source=ds_hint or None)
                if n.casefold() == name.casefold()]

    async def _inspect_ontology_document(self, *, reference: str, kind: str, compact: bool, fmt: str,
                                         warnings: list[str]) -> _OneResult:
        """An ontology (``Name``) or a mapping (``<datasource>.<name>``): compact, its description, what it names and,
        for a mapping, whether it resolves; full, its stored text."""
        found = await self._ontology_documents_named(reference, kind=kind)
        if len(found) != 1:
            return _OneResult(None, True, _documents_refusal(reference, kind=kind, found=len(found)))
        ds, name = found[0]
        text = await (self._storage.get_ontology_text(name) if ds is None
                      else self._storage.get_ontology_mapping_text(name, ds)) or ""
        problems = await (self._storage.ontology_mapping_problems(name, ds) if ds is not None
                          else self._storage.stored_ontology_problems(name))
        fields = await self._concept_fields(name) if ds is None else None
        rendered = ontology_document_view(kind=kind, name=name, data_source=ds, text=text, problems=problems,
                                          compact=compact, fmt=fmt, fields=fields)
        canonical = name if ds is None else entity_reference(ds, name)
        return _OneResult(canonical, False, rendered if fmt == "json" else self._markdown_with_warnings(rendered,
                                                                                                       warnings))

    async def _ontology_documents_named(self, reference: str, *, kind: str) -> list[tuple[str | None, str]]:
        """The ``(datasource, name)`` of each ontology (datasource ``None``) or mapping ``reference`` names."""
        if kind == "ontology":
            return [(None, n) for n in await self._storage.list_ontologies() if n == reference]
        ds_hint, name, _ = _hinted_name(reference)
        return [(ds, n) for ds, n in await self._storage.list_ontology_mappings(ds_hint or None) if n == name]

    async def _concept_fields(self, ontology: str) -> dict[str, list[str]]:
        """The canonical ids of the visible fields annotated with each concept of ``ontology``."""
        out: dict[str, set[str]] = {}
        for data_source in sorted({ds for ds, _ in await self._storage.list_ontology_mappings()}):
            held = await concept_annotations(self._storage, data_source)
            if held is None:
                continue
            for dataset in (await self._storage.load_datasets(data_source=data_source))[0]:
                for concept, field_name in _field_concepts(held.of(dataset.name), dataset=dataset, ontology=ontology):
                    out.setdefault(concept, set()).add(entity_reference(data_source, dataset.name, field_name))
        return {concept: sorted(ids) for concept, ids in out.items()}

    async def _inspect_model_scoped(self, *, reference: str, compact: bool, fmt: str,
                                    descriptions_max_chars: int | None, warnings: list[str]) -> _OneResult | None:
        """A model-scoped metric named bare or as ``<datasource>.<name>``, rendered as such; ``None`` when no datasource
        declares one."""
        hint, bare, quoted = _hinted_name(reference)
        found = []
        for ds in await self._storage.list_datasources():
            if hint and ds != hint:
                continue
            metrics = await self._storage.list_model_scoped_metrics(ds)
            name = match_name(name=bare, declared=[m.name for m in metrics], quoted=quoted)
            found.extend(m for m in metrics if m.name == name)
        if not found:
            return None
        if len(found) > 1:
            places = sorted(entity_reference(m.data_source, m.semantic_model) for m in found)
            return _OneResult(None, True, f"Model-scoped metric '{reference}' is declared in several datasources: "
                                          f"{places}.")
        metric = found[0]
        canonical = entity_reference(metric.data_source, metric.name)
        text = render_model_scoped_metric_text(metric=_cut(metric, descriptions_max_chars), compact=compact)
        learnings = await self._learnings([canonical], compact=compact, max_chars=descriptions_max_chars)
        if fmt == "json":
            return _OneResult(canonical, False, json.dumps(learnings.into({
                "canonical_id": canonical, "entity_type": "metric", "name": metric.name,
                "semantic_model": metric.semantic_model,
                "description": truncate_description(text=metric.description, max_chars=descriptions_max_chars),
                **agent_context_payload(metric.ai_context, compact=compact, max_chars=descriptions_max_chars),
                "text": text,
            }) | {"warnings": warnings}))
        return _OneResult(canonical, False, self._markdown_with_warnings(learnings.with_markdown(text), warnings))

    async def _maybe_refresh_leaf_sample(
        self,
        *,
        dataset: SlayerDataset,
        entity_type: str,
        compact: bool,
        leaf: str,
    ) -> SlayerDataset:
        """Lazily back-fill a field's sample on a ``compact=False`` field read (engine-guarded).

        Returns ``dataset`` unchanged when nothing changed, else a copy with the returned field.
        """
        if entity_type != "field" or compact or self._engine is None:
            return dataset
        col = dataset.get_field(leaf)
        if col is None:
            return dataset
        outcome = await ensure_samples_fresh(
            dataset=dataset, fields=[col], engine=self._engine, storage=self._storage,
        )
        refreshed = outcome.fields[0]
        if refreshed is col:
            return dataset
        return dataset.model_copy(update={
            "fields": [
                refreshed if c.name == col.name else c
                for c in dataset.fields
            ],
        })

    def _render_leaf_entry(
        self,
        *,
        entry,
        canonical: str,
        entity_type: str,
        compact: bool,
        fmt: str,
        descriptions_max_chars: int | None,
        warnings: list[str],
        learnings: Learnings,
        concepts: list[FieldAnnotation] | None = None,
        labels: list[str] | None = None,
        member: DatasetField | DatasetMetric | None = None,
    ) -> str:
        trunc_desc = truncate_description(
            text=entry.description, max_chars=descriptions_max_chars,
        )
        ai_context = member.ai_context if member is not None else None
        full_text = entry.text
        # Metric/aggregation text is essential and sample-free, so shown even when compact.
        show_full = bool(full_text) and (
            not compact or entity_type in {"metric", "aggregation"}
        )
        if fmt == "json":
            payload: dict[str, Any] = {
                "canonical_id": canonical,
                "entity_type": entity_type,
                "description": trunc_desc,
                **_leaf_agent_payload(member, compact=compact, max_chars=descriptions_max_chars),
            }
            if show_full:
                payload["text"] = full_text
            if concepts:
                payload["concepts"] = [a.model_dump() for a in concepts]
            learnings.into(payload)
            payload["warnings"] = warnings
            return json.dumps(payload)
        role = time_role_text(member) if isinstance(member, DatasetField) else None
        compact_lines = [*agent_context_lines(ai_context, compact=True, max_chars=descriptions_max_chars),
                         *([f"Time role: {role}"] if role else []), *(labels or [])]
        body = "\n".join(p for p in [full_text if show_full else (trunc_desc or ""),
                                     *([] if show_full else compact_lines),
                                     *field_concept_lines(concepts or [])] if p)
        return self._markdown_with_warnings(learnings.with_markdown(body), warnings)

    @staticmethod
    def _leaf_lookup_error(
        *,
        canonical: str,
        entity_type: str,
        leaf: str,
        ds_name: str,
        dataset_name: str,
        pairs,
        match_count: int,
    ) -> str:
        if match_count > 1:
            return (
                f"'{canonical}' matches {match_count} {entity_type}s on "
                f"dataset '{ds_name}.{dataset_name}'; cannot uniquely identify "
                f"which to inspect."
            )
        other_kinds = sorted({
            p.kind for p in pairs if p.canonical_id == canonical
        })
        if other_kinds:
            return (
                f"'{canonical}' is a {', '.join(other_kinds)}, not a "
                f"{entity_type}. Available here: {', '.join(other_kinds)}."
            )
        return (
            f"No {entity_type} '{leaf}' found on dataset "
            f"'{ds_name}.{dataset_name}'."
        )
