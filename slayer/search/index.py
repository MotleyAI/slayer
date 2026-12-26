"""In-memory tantivy index over memories + searchable entities.

Schema (per ``tests/test_search_index.py``):

* ``id`` — raw exact-match: ``"memory:<int>"`` for memories, the
  canonical entity string otherwise. Used internally for hit
  identification.
* ``kind`` — raw exact-match: ``"memory"`` / ``"datasource"`` / ``"dataset"``
  / ``"field"`` / ``"metric"`` / ``"aggregation"``.
* ``canonical`` — raw exact-match. Same value as ``id`` for entities;
  for memories, the stringified memory id. Lets agents search the
  literal canonical string and get the doc back.
* ``text`` — analyzed with ``LEXICAL_ANALYZER`` (simple tokenizer splitting on
  punctuation including ``.`` and ``_``, lower-casing, English stop words dropped,
  Porter stemming). Holds the rendered text from ``slayer.search.render``.
* ``synonyms`` — analyzed like ``text``: the entity's ``ai_context`` synonyms,
  searched with ``text`` and boosted by ``SYNONYM_BOOST``.

The index is rebuilt fresh per ``search`` call (no persistence in v1).
"""

from __future__ import annotations


import tantivy
from pydantic import BaseModel, ConfigDict

from slayer.core.composite import is_composite, resolve as resolve_composite
from slayer.core.models import SlayerDataset, listed
from slayer.core.names import entity_reference, spelled_name
from slayer.memories.models import Memory
from slayer.ontology.use import Annotations
from slayer.search.render import (
    RenderedEntity,
    collect_dataset_entity_pairs,
    memory_section_documents,
    render_datasource_pair,
    render_field_text,
    section_entities,
)

#: The fields a lexical question is parsed against, and the weight of a synonym match over a text match.
LEXICAL_FIELDS = ["text", "synonyms"]
SYNONYM_BOOST = 3.0
#: ``en_stem`` with English stop words dropped; questions are parsed with it too.
LEXICAL_ANALYZER = "en_stop_stem"
_MAX_TOKEN_CHARS = 40


def _lexical_analyzer() -> tantivy.TextAnalyzer:
    return (tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.simple())
            .filter(tantivy.Filter.remove_long(_MAX_TOKEN_CHARS))
            .filter(tantivy.Filter.lowercase())
            .filter(tantivy.Filter.stopword("english"))
            .filter(tantivy.Filter.stemmer("english"))
            .build())


# ---------------------------------------------------------------------------
# Hit shape
# ---------------------------------------------------------------------------


class IndexHit(BaseModel):
    """One result from ``search_index``. Type-discriminated by ``kind``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    id: str
    kind: str
    canonical: str
    text: str
    score: float
    memory_id: str | None = None  # populated only when kind == "memory"


# ---------------------------------------------------------------------------
# Schema + index construction
# ---------------------------------------------------------------------------


def _build_schema() -> tantivy.Schema:
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("id", stored=True, tokenizer_name="raw")
    builder.add_text_field("kind", stored=True, tokenizer_name="raw")
    builder.add_text_field("canonical", stored=True, tokenizer_name="raw")
    builder.add_text_field("text", stored=True, tokenizer_name=LEXICAL_ANALYZER)
    builder.add_text_field("synonyms", stored=False, tokenizer_name=LEXICAL_ANALYZER)
    return builder.build()


def _add_doc(
    *,
    writer: "tantivy.IndexWriter",
    doc_id: str,
    kind: str,
    canonical: str,
    text: str,
    synonyms: list[str] | None = None,
) -> None:
    doc = tantivy.Document()
    doc.add_text("id", doc_id)
    doc.add_text("kind", kind)
    doc.add_text("canonical", canonical)
    doc.add_text("text", text)
    for synonym in synonyms or []:
        doc.add_text("synonyms", synonym)
    writer.add_document(doc)


def build_in_memory_index(
    *,
    memories: list[Memory],
    datasets: list[SlayerDataset],
    datasources: list[str],
    datasource_descriptions: dict[str, str | None] | None = None,
) -> tantivy.Index:
    """Build a fresh in-RAM tantivy index covering the corpus.

    Hidden datasets and hidden fields are skipped entirely. The caller is
    expected to pass datasource names + every dataset in scope; this
    function does *not* call into storage.

    ``datasource_descriptions`` mirrors the symmetric kwarg on
    :func:`build_in_memory_corpus` so direct callers of this helper can
    also surface datasource-description text in the lexical index.

    Returns just the tantivy index for callers that don't need the
    canonical-text lookups. ``build_in_memory_corpus`` returns both.
    """
    corpus = build_in_memory_corpus(
        memories=memories,
        datasets=datasets,
        datasources=datasources,
        datasource_descriptions=datasource_descriptions,
    )
    return corpus.index


class Corpus(BaseModel):
    """The tantivy index plus the parallel ``canonical_id → text`` and
    ``canonical_id → kind`` maps. The embedding channel uses
    the maps to recover hit text without re-rendering the entity or
    round-tripping through the raw ``canonical`` tantivy field.

    ``canonical_to_description`` lets the search service
    surface the entity's structured description on ``SearchHit`` without
    re-loading the entity at hit-construction time.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    index: "tantivy.Index"
    canonical_to_text: dict[str, str]
    canonical_to_kind: dict[str, str]
    canonical_to_description: dict[str, str | None] = {}
    #: Each entity's ``ai_context`` instructions, surfaced as ``SearchHit.instructions``.
    canonical_to_instructions: dict[str, str | None] = {}
    #: Each section document's memory or help topic (``memory:<id>`` / ``help:<topic>``) and place in its text.
    section_owner: dict[str, str] = {}
    section_order: dict[str, int] = {}

    def owner(self, document: str) -> str:
        """The memory or help topic a section document belongs to; any other document is its own."""
        return self.section_owner.get(document, document)

    def best_sections(self, scored: list[tuple[str, float]]) -> list[tuple[str, str, float]]:
        """``scored`` documents reduced to one ``(owner, best section, score)`` per owner, best-first; equal scores go
        to the section first in its text, other ties keep ``scored``'s order."""
        best: dict[str, tuple[str, str, float]] = {}
        for document, score in sorted(scored, key=lambda p: -p[1]):
            owner = self.owner(document)
            held = best.get(owner)
            if held is None or (score == held[2] and self.section_order.get(document, 0)
                                < self.section_order.get(held[1], 0)):
                best[owner] = (owner, document, score)
        return list(best.values())


def _collect_render_pairs(
    *,
    memories: list[Memory],
    visible_datasets: list[SlayerDataset],
    datasources: list[str],
    datasource_descriptions: dict[str, str | None] | None = None,
    concepts: dict[str, Annotations] | None = None,
) -> list[RenderedEntity]:
    """Every doc that goes into the index, through the unified dispatch helpers in ``slayer.search.render``. Hidden
    datasets and hidden fields are skipped inside the helpers."""
    out: list[RenderedEntity] = []
    datasets_by_ds: dict[str, list[SlayerDataset]] = {}
    for m in visible_datasets:
        datasets_by_ds.setdefault(m.data_source, []).append(m)
    descriptions = datasource_descriptions or {}
    for ds in datasources:
        pair = render_datasource_pair(
            name=ds,
            datasets=datasets_by_ds.get(ds, []),
            description=descriptions.get(ds),
        )
        out.append(pair)
    for dataset in visible_datasets:
        held = (concepts or {}).get(dataset.data_source)
        if is_composite(dataset):
            out.extend(_composite_entity_pairs(dataset, peers=datasets_by_ds.get(dataset.data_source, []),
                                               concepts=held))
            continue
        out.extend(collect_dataset_entity_pairs(dataset=dataset, concepts=held))
    for memory in memories:
        out.extend(section_entities(memory_section_documents(memory), kind="memory", description=memory.description))
    return out


def _composite_entity_pairs(dataset: SlayerDataset, *, peers: list[SlayerDataset],
                            concepts: Annotations | None) -> list[RenderedEntity]:
    """A composite's entries: its own names, then each name a member exposes, under the member's alias."""
    resolution = resolve_composite(dataset, peers={d.name: d for d in peers})
    view = dataset.model_copy(update={"fields": resolution.fields, "metrics": resolution.metrics})
    out = collect_dataset_entity_pairs(dataset=view, concepts=concepts)
    qualifier = entity_reference(dataset.data_source, dataset.name)
    for member in resolution.members:
        if member.dataset is None or member.dataset.composite is not None:
            continue
        for name in member.fields:
            field = member.dataset.get_field(name)
            if field is None or not listed(field):
                continue
            out.append(RenderedEntity(
                canonical_id=f"{qualifier}.{spelled_name(member.alias)}.{spelled_name(name)}", kind="field",
                text=render_field_text(dataset=member.dataset, field=field, concepts=concepts),
                description=field.description))
    return out


def build_in_memory_corpus(
    *,
    memories: list[Memory],
    datasets: list[SlayerDataset],
    datasources: list[str],
    datasource_descriptions: dict[str, str | None] | None = None,
    extra_pairs: list[RenderedEntity] | None = None,
    concepts: dict[str, Annotations] | None = None,
) -> Corpus:
    """Build the index AND the parallel canonical lookup maps in one walk.

    The embedding channel reads from the same render pipeline
    as tantivy, so rendering once here keeps the two channels in sync
    without paying for two traversals.

    ``datasource_descriptions`` is an optional
    ``{ds_name → description}`` map (``None`` description when the
    datasource has none). When omitted, datasource hits get
    ``description=None``.
    """
    schema = _build_schema()
    index = tantivy.Index(schema=schema)
    index.register_tokenizer(LEXICAL_ANALYZER, _lexical_analyzer())
    # `num_threads=1` pins doc-id assignment to insertion order so the
    # tantivy tiebreak (lower internal doc id wins on equal scores) is
    # deterministic across rebuilds. The default
    # ``num_threads=0`` lets tantivy auto-pick a thread count, and with
    # multiple writer threads the order in which threads commit their
    # local segments determines doc-id assignment — which is
    # non-deterministic for small in-RAM corpora that finish
    # processing within microseconds.
    writer = index.writer(num_threads=1)

    visible_datasets = [m for m in datasets if not m.hidden]
    pairs = _collect_render_pairs(
        memories=memories,
        visible_datasets=visible_datasets,
        datasources=datasources,
        datasource_descriptions=datasource_descriptions,
        concepts=concepts,
    ) + list(extra_pairs or [])
    canonical_to_text: dict[str, str] = {}
    canonical_to_kind: dict[str, str] = {}
    canonical_to_description: dict[str, str | None] = {}
    canonical_to_instructions: dict[str, str | None] = {}
    section_owner: dict[str, str] = {}
    section_order: dict[str, int] = {}
    for pair in pairs:
        canonical, kind, text = pair.canonical_id, pair.kind, pair.text
        if pair.owner is not None:
            section_owner[canonical], section_order[canonical] = pair.owner, pair.order
        # Memory docs carry ``canonical="<memory id>"``; entity docs the same string as ``id``.
        if kind == "memory":
            _add_doc(
                writer=writer, doc_id=canonical, kind="memory",
                canonical=(pair.owner or canonical).split(":", 1)[1], text=text,
            )
        else:
            _add_doc(
                writer=writer, doc_id=canonical, kind=kind,
                canonical=canonical, text=text, synonyms=pair.synonyms,
            )
        canonical_to_text[canonical] = text
        canonical_to_kind[canonical] = kind
        canonical_to_description[canonical] = pair.description
        canonical_to_instructions[canonical] = pair.instructions

    writer.commit()
    index.reload()
    return Corpus(
        index=index,
        canonical_to_text=canonical_to_text,
        canonical_to_kind=canonical_to_kind,
        canonical_to_description=canonical_to_description,
        canonical_to_instructions=canonical_to_instructions,
        section_owner=section_owner,
        section_order=section_order,
    )


# ---------------------------------------------------------------------------
# Query
# ---------------------------------------------------------------------------


def _apply_kind_filter(
    *,
    query: "tantivy.Query",
    schema: "tantivy.Schema",
    kind_filter: str | None,
    exclude_kind: str | None,
) -> "tantivy.Query":
    """Wrap ``query`` in a boolean query that ``Must`` includes (or
    ``MustNot`` excludes) docs whose ``kind`` field exactly equals the
    supplied value. Returns ``query`` unchanged when neither argument
    is set. The caller has already validated mutual exclusivity."""
    if kind_filter is None and exclude_kind is None:
        return query
    target = kind_filter if kind_filter is not None else exclude_kind
    occur = (
        tantivy.Occur.Must if kind_filter is not None
        else tantivy.Occur.MustNot
    )
    # Unscored, so hits of the two kind-filtered queries compare by score.
    kind_term = tantivy.Query.const_score_query(tantivy.Query.term_query(schema, "kind", target), 0.0)
    return tantivy.Query.boolean_query([
        (tantivy.Occur.Must, query),
        (occur, kind_term),
    ])


def search_index(
    *,
    index: tantivy.Index,
    question: str,
    limit: int = 20,
    fields: list[str] | None = None,
    field_boosts: dict[str, float] | None = None,
    kind_filter: str | None = None,
    exclude_kind: str | None = None,
) -> list[IndexHit]:
    """Run a tantivy query against ``index``.

    Args:
        index: The index built by :func:`build_in_memory_index`.
        question: The query text (parsed by tantivy's default query parser
            against ``fields``).
        limit: Max hits to return.
        fields: Which schema fields to query against (default: ``["text"]``).
            Pass ``["canonical"]`` for an exact-match canonical lookup.
        field_boosts: Per-field weights of a match (e.g. ``{"synonyms": SYNONYM_BOOST}``).
        kind_filter: When set, restrict results to docs whose ``kind``
            field exactly equals this value (e.g. ``"memory"``,
            ``"dataset"``). Combined with the text query via ``Must``.
        exclude_kind: When set, exclude docs whose ``kind`` field equals
            this value. Combined with the text query via ``MustNot``.
        ``kind_filter`` and ``exclude_kind`` are mutually exclusive:
        one is for keeping a single kind, the other for
        dropping a single kind. Pass at most one.

    Returns:
        List of :class:`IndexHit` in score-desc order.
    """
    if kind_filter is not None and exclude_kind is not None:
        raise ValueError(
            "kind_filter and exclude_kind are mutually exclusive; pass "
            "at most one."
        )
    if not question or not question.strip():
        return []
    if fields is None:
        fields = ["text"]
    try:
        query = index.parse_query(question, fields, field_boosts or {})
    except (ValueError, RuntimeError):
        return []
    query = _apply_kind_filter(
        query=query,
        schema=index.schema,
        kind_filter=kind_filter,
        exclude_kind=exclude_kind,
    )
    searcher = index.searcher()
    raw_hits = searcher.search(query, limit).hits
    out: list[IndexHit] = []
    for score, address in raw_hits:
        doc = searcher.doc(address)
        kind = str(doc.get_first("kind"))
        canonical = str(doc.get_first("canonical"))
        memory_id: str | None = None
        if kind == "memory":
            memory_id = canonical or None
        out.append(IndexHit(
            id=str(doc.get_first("id")),
            kind=kind,
            canonical=canonical,
            text=str(doc.get_first("text")),
            score=float(score),
            memory_id=memory_id,
        ))
    return out
