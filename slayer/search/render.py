"""Entity-text rendering for the search index.

Each entity kind (datasource / dataset / field / metric / aggregation /
memory) gets a ``render_*_text`` helper that returns the full plain-text
content the tantivy ``text`` field is built from.

Spec rules pinned by ``tests/test_search_render.py``:

* Named children (fields / metrics / aggregations / relationship targets) are
  mentioned by name + kind only — never with their descriptions, since
  each one has its own indexed doc.
* Non-named children (dataset filters, dataset sql, relationship keys, aggregation
  params) get their full text content included so the search-text is
  self-contained and an agent searching for a literal SQL fragment can
  find the dataset.
* Leaf entities include parent dataset + datasource name in their text so
  searches like ``"orders amount"`` surface ``orders.amount``.
* ``meta`` is excluded from indexed text in v1 — arbitrary user JSON,
  tracked as DEV-1377 follow-up.
* Hidden fields / hidden datasets are skipped at the *call site*; these
  helpers expect their input to already be filtered. The dataset renderer
  itself also filters hidden fields out of its CSV (see
  ``render_dataset_text``'s ``visible_fields`` filter), so a hidden
  field will never appear in the indexed text of any entity.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel
from typing_extensions import deprecated

from slayer.core.field_expression import Expression, ExpressionObject, portable_text
from slayer.core.range_keys import range_key_text
from slayer.core.enums import TIME_ROLE_DATATYPES
from slayer.core.models import (
    Aggregation,
    DatasetField,
    DatasetMetric,
    SlayerDataset,
    checked_ai_context,
    field_type_text,
    listed,
)
from slayer.core.ossie_content import AIContext, AIContextObject, ai_instructions
from slayer.core.markdown import markdown_sections, section_anchors
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.vocabulary import name_twins
from slayer.core.names import entity_reference, spelled_name
from slayer.help import HelpTopic
from slayer.memories.models import Memory
from slayer.ontology.use import Annotations
from slayer.search.concepts import dataset_concept_lines, field_concept_lines


class RenderedEntity(BaseModel):
    """One (canonical_id, kind, text) triple produced by the unified
    dispatch. Carries the indexed text + the entity-kind tag
    every caller needs (corpus build, embedding refresh, named-entity
    surfacing). Single source of truth for "what counts as an indexable
    entity" — filter rules (hidden dataset -> empty list, hidden field
    skipped, unnamed metric skipped) live in ``collect_dataset_entity_pairs``
    and ``render_datasource_pair`` only.

    ``description`` carries the entity's structured description
    field (``None`` when the entity has none). The search service surfaces
    it as ``SearchHit.description`` under compact mode.
    """

    canonical_id: str
    kind: str
    text: str
    description: str | None = None
    #: The entity's ``ai_context`` synonyms, indexed with their own weight.
    synonyms: list[str] = []
    #: The entity's ``ai_context`` instructions, carried on its search hit.
    instructions: str | None = None
    #: The memory or help topic a section document belongs to, and the section's place in its text.
    owner: str | None = None
    order: int = 0


def _named_children_csv(items: list[tuple[str, str]]) -> str:
    """Render ``[("a", "field"), ("b", "field")]`` as ``"a (field), b (field)"``."""
    return ", ".join(f"{name} ({kind})" for name, kind in items)


# ---------------------------------------------------------------------------
# Datasource
# ---------------------------------------------------------------------------


def render_datasource_text(
    *,
    name: str,
    datasets: list[SlayerDataset],
    description: str | None = None,
) -> str:
    """Datasource doc: name + own description (when set) + named-child
    mentions for each dataset.

    No dataset descriptions are included here — each dataset has its own
    indexed doc.

    ``description`` is included so the lexical BM25 / tantivy
    channels can match terms that live only in the datasource's
    ``DatasourceConfig.description`` field, in parity with the other
    entity render helpers.
    """
    lines: list[str] = [f"Datasource: {name}"]
    if description:
        lines.append(f"Description: {description}")
    visible = [m for m in datasets if not m.hidden]
    if visible:
        lines.append(
            "Datasets: " + _named_children_csv(
                [(m.name, "dataset") for m in visible]
            )
        )
    return "\n".join(lines)


def render_datasource_pair(
    *,
    name: str,
    datasets: list[SlayerDataset],
    description: str | None = None,
) -> RenderedEntity:
    """Unified dispatch for the datasource doc. Used by both
    the tantivy corpus builder and the embedding refresh path so the
    visibility filter is applied in exactly one place.

    ``description`` is the datasource's free-form description
    (DatasourceConfig.description), surfaced as ``SearchHit.description``
    under compact mode AND woven into the indexed text so lexical /
    embedding channels can match terms that live only there.
    """
    return RenderedEntity(
        canonical_id=name,
        kind="datasource",
        text=render_datasource_text(
            name=name, datasets=datasets, description=description,
        ),
        description=description,
    )


# ---------------------------------------------------------------------------
# Dataset
# ---------------------------------------------------------------------------


def _source_and_key_lines(dataset: SlayerDataset) -> list[str]:
    lines: list[str] = []
    if dataset.source_table() is not None:
        lines.append(f"source: {dataset.source}")
    if (query := dataset.source_query()) is not None:
        # Non-named child: the SQL block in full.
        lines.append(f"SQL block: {query}")
    if dataset.primary_key:
        lines.append(f"Primary key: {', '.join(dataset.primary_key)}")
    lines += [f"Unique key: {', '.join(key)}" for key in dataset.unique_keys]
    return lines


def render_dataset_text(*, dataset: SlayerDataset, concepts: Annotations | None = None) -> str:
    """Dataset doc: own metadata, non-named children in full, named children
    by name + kind only, then its ontology concepts."""
    lines: list[str] = [
        f"Dataset: {dataset.data_source}.{dataset.name}",
    ]
    if dataset.description:
        lines.append(f"Description: {dataset.description}")
    lines.extend(ai_context_lines(dataset.ai_context))
    lines += _source_and_key_lines(dataset)
    if dataset.source_queries:
        # Non-named child: stage names so a search for the stage name
        # surfaces the parent.
        stage_names = [
            getattr(s, "name", None) or "" for s in dataset.source_queries
        ]
        lines.append(
            "Backing query stages: "
            + ", ".join(n for n in stage_names if n)
        )
    if dataset.default_time_dimension:
        lines.append(f"default_time_dimension: {dataset.default_time_dimension}")
    if dataset.filters:
        # Non-named children: include each filter expression in full.
        lines.append("Filters: " + "; ".join(dataset.filters))
    visible_fields = dataset.listed_fields
    if visible_fields:
        lines.append(
            "Fields: " + _named_children_csv(
                [(c.name, "field") for c in visible_fields]
            )
        )
    if dataset.listed_metrics:
        lines.append(
            "Metrics: " + _named_children_csv(
                [(m.name or "", "metric") for m in dataset.listed_metrics if m.name]
            )
        )
    if dataset.aggregations:
        lines.append(
            "Aggregations: " + _named_children_csv(
                [(a.name, "aggregation") for a in dataset.aggregations]
            )
        )
    lines.extend(_relationship_lines(dataset))
    if dataset.range_keys:
        lines.append("Range keys: " + "; ".join(range_key_text(k) for k in dataset.range_keys))
    lines.extend(dataset_concept_lines(concepts, dataset=dataset))
    return "\n".join(lines)


def _relationship_lines(dataset: SlayerDataset) -> list[str]:
    """The relationships' targets, conditions, keys in full and agent context."""
    if not dataset.relationships:
        return []
    # Named-child mentions (target dataset name + kind).
    lines = ["Relationships: " + _named_children_csv([(j.to, "dataset") for j in dataset.relationships])]
    conditions = [f"{j.name or j.to}: {text}" for j in dataset.relationships
                  if j.condition is not None and (text := expression_text(j.condition))]
    if conditions:
        lines.append("Relationship conditions: " + "; ".join(conditions))
    for j in dataset.relationships:
        pairs = "; ".join(f"{src}={tgt}" for src, tgt in j.column_pairs)
        lines.append(f"Relationship keys to {j.to}: {pairs}")
        lines.extend(f"Relationship {j.name or j.to} {line}" for line in ai_context_lines(j.ai_context))
    return lines


# ---------------------------------------------------------------------------
# Field
# ---------------------------------------------------------------------------


def _definition_lines(field: DatasetField) -> list[str]:
    """The field's definition: portable text, each dialect entry, a deprecated ``sql``; a self-name read is omitted."""
    expression = field.expression
    portable = expression.sql if expression is not None and not isinstance(expression, str) else expression
    lines: list[str] = []
    if portable and portable.strip() != field.name:
        lines.append(f"Expression: {portable}")
    if expression is not None and not isinstance(expression, str):
        lines.extend(f"Expression ({e.dialect}): {e.expression}" for e in expression.nonportable_dialects or [])
    if field.sql:
        lines.append(f"SQL: {field.sql}")
    return lines


def _sample_lines(field: DatasetField) -> list[str]:
    """Sample values: the structured list wins (``[]`` is authoritative), else the legacy ``sampled`` text."""
    if field.sampled_values is None:
        # ``sampled`` is a min/max range for numeric/temporal fields, or legacy data.
        return [f"Sample values: {field.sampled}"] if field.sampled else []
    if not field.sampled_values:
        return []
    # JSON keeps values containing commas unambiguous.
    lines = ["Sample values: " + json.dumps(field.sampled_values, ensure_ascii=False)]
    # Overflow signal only when the true cardinality strictly exceeds what we returned.
    if field.distinct_count is not None and field.distinct_count > len(field.sampled_values):
        lines.append(f"Distinct count: {field.distinct_count}")
    return lines


def render_field_text(*, dataset: SlayerDataset, field: DatasetField, concepts: Annotations | None = None) -> str:
    """Field doc: parent qualifier + per-field metadata + cached sample + ontology concepts."""
    lines: list[str] = [
        f"Field: {dataset.data_source}.{dataset.name}.{field.name}",
        f"Type: {field_type_text(field)}",
    ]
    if field.description:
        lines.append(f"Description: {field.description}")
    lines.extend(ai_context_lines(field.ai_context))
    if role := time_role_text(field):
        lines.append(f"Time role: {role}")
    lines.extend(label_lines(field))
    lines.extend(presentation_lines(field))
    if field.format:
        lines.append(f"Format: {field.format}")
    if field.time_zone:
        lines.append(f"Time zone: {field.time_zone}")
    if field.allowed_aggregations:
        lines.append("Allowed aggregations: " + ", ".join(field.allowed_aggregations))
    lines.extend(_definition_lines(field))
    if field.filter:
        lines.append(f"Filter: {field.filter}")
    lines.extend(_sample_lines(field))
    if field.name in dataset.primary_key:
        lines.append("Primary key: yes")
    if field.load_warning:
        lines.append(f"Load warning: {field.load_warning}")
    lines.extend(field_concept_lines(concepts, dataset=dataset, field=field.name))
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Metric
# ---------------------------------------------------------------------------


def render_metric_text(*, dataset: SlayerDataset, metric: DatasetMetric, compact: bool = False) -> str:
    """Metric doc; ``compact`` shows only the instructions of its ``ai_context``."""
    name = metric.name or ""
    lines: list[str] = [
        f"Metric: {dataset.data_source}.{dataset.name}.{name}",
        f"Expression: {metric.text}",
    ]
    if metric.description:
        lines.append(f"Description: {metric.description}")
    lines.extend(instruction_lines(metric.ai_context) if compact else ai_context_lines(metric.ai_context))
    if metric.label:
        lines.append(f"Label: {metric.label}")
    lines.extend(presentation_lines(metric))
    if metric.load_warning:
        lines.append(f"Load warning: {metric.load_warning}")
    return "\n".join(lines)


def expression_text(expression: Expression | None) -> str:
    """An Ossie expression as text: its portable SQL, else each dialect's entry."""
    portable = portable_text(expression)
    if portable is not None or not isinstance(expression, ExpressionObject):
        return portable or ""
    return "; ".join(f"{e.dialect}: {e.expression}" for e in expression.nonportable_dialects or [])


def document_ai_context(document: dict[str, Any]) -> AIContext | None:
    """A semantic-model document's root ``ai_context``; ``None`` when unset or malformed."""
    try:
        return checked_ai_context(document.get("ai_context"), owner="semantic model")
    except ValueError:
        return None


def document_description(document: dict[str, Any]) -> str | None:
    """A semantic-model document's ``description``; ``None`` when unset or not a string."""
    description = document.get("description")
    return description if isinstance(description, str) else None


def ai_context_lines(ai_context: AIContext | None) -> list[str]:
    """An ``ai_context`` on labelled lines: ``AI context`` for the string form, else ``Instructions``, ``Synonyms``
    and ``Examples``, each when set."""
    if ai_context is None or isinstance(ai_context, str):
        return [f"AI context: {ai_context}"] if ai_context else []
    out = [f"Instructions: {ai_context.instructions}"] if ai_context.instructions else []
    if ai_context.synonyms:
        out.append("Synonyms: " + ", ".join(ai_context.synonyms))
    if ai_context.examples:
        out.append("Examples: " + "; ".join(ai_context.examples))
    return out


def instruction_lines(ai_context: AIContext | None) -> list[str]:
    """The ``Instructions`` line of an ``ai_context`` (its string form whole), when it has instructions."""
    instructions = ai_instructions(ai_context)
    return [f"Instructions: {instructions}"] if instructions else []


def ai_synonyms(ai_context: AIContext | None) -> list[str]:
    return list(ai_context.synonyms or []) if isinstance(ai_context, AIContextObject) else []


def time_role_text(field: DatasetField) -> str | None:
    """The field's time role, when it differs from Ossie's default for its datatype."""
    if field.time_role == (field.datatype in TIME_ROLE_DATATYPES):
        return None
    return "time dimension" if field.time_role else "not a time dimension"


def render_semantic_model_text(*, data_source: str, name: str, document: dict[str, Any]) -> str:
    """A semantic-model document: its name, description and ``ai_context``."""
    lines = [f"Semantic model: {data_source}.{name}"]
    description = document_description(document)
    if description:
        lines.append(f"Description: {description}")
    lines.extend(ai_context_lines(document_ai_context(document)))
    return "\n".join(lines)


def render_model_scoped_metric_text(*, metric: ModelScopedMetric, compact: bool = False) -> str:
    """Model-scoped metric doc; ``compact`` shows only the instructions of its ``ai_context``."""
    lines: list[str] = [
        f"Metric: {metric.name} (model-scoped, semantic model {metric.semantic_model!r} "
        f"of datasource {metric.data_source!r})",
        f"Expression: {expression_text(metric.expression)}",
    ]
    if metric.description:
        lines.append(f"Description: {metric.description}")
    if metric.label:
        lines.append(f"Label: {metric.label}")
    lines.extend(presentation_lines(metric))
    lines.extend(instruction_lines(metric.ai_context) if compact else ai_context_lines(metric.ai_context))
    if metric.load_warning:
        lines.append(f"Load warning: {metric.load_warning}")
    return "\n".join(lines)


def label_lines(member: Any) -> list[str]:
    """A field's or metric's display label and its Ossie ``label`` (a categorization), each when set."""
    out = [f"Label: {member.label}"] if getattr(member, "label", None) else []
    ossie = (getattr(member, "meta", None) or {}).get("osi_label")
    return [*out, f"Ossie label: {ossie}"] if ossie else out


def presentation_lines(member: Any) -> list[str]:
    """A field's or metric's set presentation metadata, one line each."""
    out = []
    if groups := getattr(member, "group_labels", None):
        out.append("Groups: " + ", ".join(groups))
    if suggested := getattr(member, "default_aggregation", None):
        out.append(f"Suggested aggregation: {suggested}")
    if bucket := getattr(member, "default_time_granularity", None):
        out.append(f"Suggested time bucket: {bucket}")
    if direction := getattr(member, "desired_direction", None):
        out.append(f"Desired direction: {direction}")
    return out


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------


def render_aggregation_text(*, dataset: SlayerDataset, aggregation: Aggregation) -> str:
    lines: list[str] = [
        f"Aggregation: {dataset.data_source}.{dataset.name}.{aggregation.name}",
    ]
    if aggregation.expression:
        lines.append(f"Expression: {aggregation.expression}")
    if aggregation.description:
        lines.append(f"Description: {aggregation.description}")
    if aggregation.params:
        # Non-named children: param name=sql pairs in full.
        params = "; ".join(f"{p.name}={p.sql}" for p in aggregation.params)
        lines.append(f"Params: {params}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Memory
# ---------------------------------------------------------------------------


def render_memory_text(*, memory: Memory) -> str:
    """Memory doc for tantivy: learning text + optional description +
    tagged canonical entities so the memory surfaces both via
    natural-language search and via exact-entity search.

    ``description`` is included here so the lexical BM25 /
    tantivy channels can match terms that live only in
    ``Memory.description``. Without this, installs without the optional
    embedding extra would lose recall for the new field.
    """
    lines: list[str] = [memory.learning]
    if memory.description:
        lines.append(memory.description)
    if memory.entities:
        lines.append("Tagged entities: " + ", ".join(memory.entities))
    return "\n".join(lines)


def first_paragraph(learning: str) -> str:
    """The first non-empty paragraph of ``learning``: its text up to the first blank line."""
    para: list[str] = []
    for line in learning.splitlines():
        if line.strip():
            para.append(line)
        elif para:
            break
    return "\n".join(para)


def compact_description_from_learning(learning: str) -> str:
    """Compact-mode fallback: ``learning``'s first paragraph, capped at 500 chars (no ellipsis)."""
    return first_paragraph(learning)[:500]


def section_entities(sections: list[SectionDocument], *, kind: str, description: str | None) -> list[RenderedEntity]:
    """``sections`` as corpus documents of ``kind``."""
    return [RenderedEntity(canonical_id=s.reference, kind=kind, text=s.lexical, description=description,
                           owner=s.owner, order=s.order) for s in sections]


class SectionDocument(BaseModel):
    """One section of a memory or help topic as searched: its reference, its owner (``memory:<id>`` or
    ``help:<topic>``), its place in the text, and the texts the lexical and embedding channels index."""

    reference: str
    owner: str
    order: int
    lexical: str
    embedding: str


def _section_documents(*, owner: str, text: str, description: str | None,
                       tags: list[str] | None = None) -> list[SectionDocument]:
    """One document per section; ``tags`` join only the lexical text, so a tag edit leaves embeddings unchanged."""
    out: list[SectionDocument] = []
    tagged = "Tagged entities: " + ", ".join(tags) if tags else ""
    for order, section in enumerate(markdown_sections(text)):
        body = "\n".join(p for p in (*section.heading_trail, section.text.strip(), description or "") if p)
        reference = owner if section.anchor is None else f"{owner}#{section.anchor}"
        lexical = "\n".join(p for p in (body, tagged) if p)
        out.append(SectionDocument(reference=reference, owner=owner, order=order, lexical=lexical, embedding=body))
    return out


def memory_section_documents(memory: Memory) -> list[SectionDocument]:
    """A memory's search documents: the whole memory when it has no headings, else one per section."""
    owner = f"memory:{memory.id}"
    if not section_anchors(memory.learning):
        return [SectionDocument(reference=owner, owner=owner, order=0, lexical=render_memory_text(memory=memory),
                                embedding=render_memory_text_for_embedding(memory=memory))]
    return _section_documents(owner=owner, text=memory.learning, description=memory.description,
                              tags=memory.entities)


def help_section_documents(topic: HelpTopic) -> list[SectionDocument]:
    """A help topic's search documents: the whole topic when it has no headings, else one per section."""
    if not section_anchors(topic.body):
        text = f"{topic.description}\n\n{topic.body}"
        return [SectionDocument(reference=topic.reference, owner=topic.reference, order=0, lexical=text,
                                embedding=text)]
    return _section_documents(owner=topic.reference, text=topic.body, description=topic.description)


def render_memory_text_for_embedding(*, memory: Memory) -> str:
    """Memory doc for embeddings: learning text + optional description.

    Entity tags are excluded so the cascade-strip path (which
    only rewrites ``entities``) does not change the embedding content
    hash. The cascade still skips embedding work for free.

    When ``description`` is set, append it so the
    user-supplied summary contributes to semantic recall. Cascade-strip
    only touches ``entities``, so the hash skip on tag-only mutations is
    preserved.
    """
    if memory.description:
        return f"{memory.learning}\n\n{memory.description}"
    return memory.learning


# ---------------------------------------------------------------------------
# Unified entity-pair dispatch
# ---------------------------------------------------------------------------


def collect_dataset_entity_pairs(
    *, dataset: SlayerDataset, include_hidden: bool = False, concepts: Annotations | None = None,
) -> list[RenderedEntity]:
    """Walk a dataset's subtree (dataset + fields + named metrics
    + custom aggregations) into the unified ``RenderedEntity`` shape.

    Filter rules (single source of truth):

    * Hidden dataset -> returns ``[]`` (unless ``include_hidden``).
    * Hidden field skipped (unless ``include_hidden``).
    * ``DatasetMetric`` whose ``name is None`` skipped (defensive: the
      Pydantic validator already rejects unnamed metrics, but the skip
      keeps the helper aligned with the documented filter set).

    ``include_hidden=True`` is the ``inspect`` escape hatch:
    it emits the hidden dataset + hidden fields so a deliberate
    point-lookup can render them. The default (``False``) preserves the
    search/index corpus behavior — hidden entities never leak.

    Used by the tantivy corpus build, the embedding refresh path, and
    the new named-entity surfacing path. The leaf ``render_*_text``
    helpers are still the single source of truth for *what* each kind's
    text looks like; this helper is the single source of truth for
    *which* entities exist and at which canonical id."""
    if dataset.hidden and not include_hidden:
        return []
    qualifier = entity_reference(dataset.data_source, dataset.name)
    out: list[RenderedEntity] = [RenderedEntity(
        canonical_id=qualifier,
        kind="dataset",
        text=render_dataset_text(dataset=dataset, concepts=concepts),
        description=dataset.description,
        synonyms=ai_synonyms(dataset.ai_context),
        instructions=ai_instructions(dataset.ai_context),
    )]
    for field in dataset.fields:
        if not listed(field) and not include_hidden:
            continue
        out.append(RenderedEntity(
            canonical_id=f"{qualifier}.{spelled_name(field.name)}",
            kind="field",
            text=render_field_text(dataset=dataset, field=field, concepts=concepts),
            description=field.description,
            synonyms=ai_synonyms(field.ai_context),
            instructions=ai_instructions(field.ai_context),
        ))
    for metric in dataset.metrics:
        if metric.name is None or (not listed(metric) and not include_hidden):
            continue
        out.append(RenderedEntity(
            canonical_id=f"{qualifier}.{spelled_name(metric.name)}",
            kind="metric",
            text=render_metric_text(dataset=dataset, metric=metric),
            description=metric.description,
            synonyms=ai_synonyms(metric.ai_context),
            instructions=ai_instructions(metric.ai_context),
        ))
    for aggregation in dataset.aggregations:
        out.append(RenderedEntity(
            canonical_id=f"{qualifier}.{spelled_name(aggregation.name)}",
            kind="aggregation",
            text=render_aggregation_text(dataset=dataset, aggregation=aggregation),
            description=aggregation.description,
        ))
    return out


if TYPE_CHECKING:
    @deprecated("collect_model_entity_pairs is deprecated; use collect_dataset_entity_pairs", category=None)
    def collect_model_entity_pairs(
        *, dataset: SlayerDataset, include_hidden: bool = False,
    ) -> list[RenderedEntity]: ...


__getattr__ = name_twins(
    namespace=globals(), renames={"collect_model_entity_pairs": "collect_dataset_entity_pairs"},
    arguments={"collect_model_entity_pairs": {"model": "dataset"}},
)
