"""SearchService: facade over the registered retrievers, RRF-fused into one flat hit list.

A search validates inputs, resolves entities leniently (failures warn), keeps only the hits of the ``kinds`` in force
(and of the deprecated ``cypher_filter``) before the ``max_results`` cap, surfaces user-named entities as themselves,
fans out to retrievers in parallel and refreshes surfaced field samples. Each retriever's one ranking over every kind
is fused (``unified``), or its memory and entity rankings apart (``per_kind``). Retriever rankings are never
truncated, so changing ``max_results`` never reorders hits. Writes fan out to every retriever with failures isolated
as warnings; deletes stay with ``StorageBackend``.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer

from slayer.core.deprecation import deprecated_input
from slayer.core.document_text import parse_document_text
from slayer.core.markdown import markdown_sections, split_anchor
from slayer.core.errors import (
    AmbiguousDatasetError, EntityResolutionError, OssieDocumentInvalidError, UnreadableDocumentError,
)
from slayer.core.models import SlayerDataset, listed
from slayer.core.query import SlayerQuery
from slayer.core.syntax import entity_segments
from slayer.core.names import entity_reference
from slayer.core.vocabulary import ENTITY_KINDS, respelled_token
from slayer.core.warnings import DeprecatedInputWarning
from slayer.engine.profiling import ensure_samples_fresh, refresh_table_backed_dataset_sampled
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StatementQueries
from slayer.help import HELP_KIND, HELP_PREFIX, HelpCatalog, HelpTopic, default_catalog
from slayer.memories.models import MEMORY_CANONICAL_PREFIX as _MEMORY_PREFIX
from slayer.memories.models import Memory
from slayer.memories.resolver import (
    canonical_id_rooted_at,
    extract_entities_from_query,
    help_form,
    resolve_entity,
)
from slayer.search import graph as _search_graph
from slayer.ontology.use import Annotations
from slayer.search.concepts import CONCEPT_PREFIX, concept_annotations, concept_matches
from slayer.search.cypher_labels import graph_labels, renamed_labels
from slayer.search.cypher_naive import parse_naive_label_filter as _parse_naive_cypher
from slayer.search.index import Corpus, build_in_memory_corpus
from slayer.core.ossie_content import ai_instructions
from slayer.search.render import (
    RenderedEntity,
    ai_synonyms,
    collect_dataset_entity_pairs,
    document_ai_context,
    document_description,
    render_model_scoped_metric_text,
    render_semantic_model_text,
    compact_description_from_learning,
    render_field_text,
    render_datasource_pair,
    help_section_documents,
    section_entities,
)
from slayer.search.retriever import RetrievalResult, Retriever
from slayer.search.retrievers import (
    BM25Retriever,
    EmbeddingRetriever,
    TantivyRetriever,
)
from slayer.search.rrf import rrf_fuse
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures


logger = logging.getLogger(__name__)


_RRF_K = 60

#: The kinds of hit ``kinds`` selects; unset, every kind but ``help``.
SEARCH_KINDS: tuple[str, ...] = (
    "datasource", "dataset", "field", "metric", "aggregation", "semantic_model", "memory", HELP_KIND,
)
DEFAULT_KINDS: frozenset[str] = frozenset(SEARCH_KINDS) - {HELP_KIND}
SEARCH_FUSION_ENV = "SLAYER_SEARCH_FUSION"
FUSION_METHODS: tuple[str, ...] = ("unified", "per_kind")
_MEMORY_KIND = "memory"


def fusion_method(fusion: str | None) -> str:
    """``fusion``, else ``SLAYER_SEARCH_FUSION`` (unset or empty: ``unified``); any other method is refused."""
    if fusion is None:
        value = os.environ.get(SEARCH_FUSION_ENV, "").strip()
        if value and value not in FUSION_METHODS:
            raise ValueError(f"{SEARCH_FUSION_ENV}={value!r} is not a search fusion method; use one of: "
                             f"{', '.join(FUSION_METHODS)}.")
        return value or "unified"
    if fusion not in FUSION_METHODS:
        raise ValueError(f"unknown search fusion method {fusion!r}; use one of: {', '.join(FUSION_METHODS)}.")
    return fusion


def cypher_filter_deprecation(*, emit: bool = True) -> DeprecatedInputWarning:
    """The deprecation of ``cypher_filter`` in favour of ``kinds``; reported as a warning unless ``emit`` is off."""
    return deprecated_input("cypher_filter", "kinds", removal="3.0", emit=emit)


def kinds_in_force(kinds: Sequence[str] | None, *, warnings: list[str]) -> frozenset[str]:
    """The kinds a search returns; pre-2.0 kind names convert with a warning, unknown ones are refused."""
    if kinds is None:
        return DEFAULT_KINDS
    valid = f"valid kinds: {', '.join(SEARCH_KINDS)}"
    if isinstance(kinds, str) or not kinds or not all(isinstance(k, str) for k in kinds):
        raise ValueError(f"kinds must be a non-empty list of kinds; {valid}.")
    renamed: list[DeprecatedInputWarning] = []
    out = [respelled_token(k.strip(), ENTITY_KINDS, renamed) for k in kinds]
    unknown = [k for k in out if k not in SEARCH_KINDS]
    if unknown:
        raise ValueError(f"unknown search kind(s): {', '.join(unknown)}; {valid}.")
    warnings.extend(r.human_message() for r in renamed)
    return frozenset(out)


class _SectionHit(BaseModel):
    """What a memory or help hit carries of its best section."""

    section: str | None = None
    heading_trail: list[str] = Field(default_factory=list)
    text: str | None = None


def _section_hit(text: str, *, reference: str | None) -> _SectionHit:
    """The section ``reference`` (``<owner>`` or ``<owner>#<anchor>``) of ``text``; nothing for a text without
    headings or an unknown section."""
    sections = markdown_sections(text)
    if reference is None or all(s.anchor is None for s in sections):
        return _SectionHit()
    anchor = split_anchor(reference)[1]
    found = next((s for s in sections if s.anchor == anchor), None)
    if found is None:
        return _SectionHit()
    return _SectionHit(section=reference if anchor is not None else None, heading_trail=found.heading_trail,
                       text=found.text)


def _help_hit(*, topic: HelpTopic, score: float, compact: bool, section: str | None = None) -> SearchHit:
    best = _section_hit(topic.body, reference=section)
    text = best.text if best.text is not None else topic.body
    return SearchHit(kind=HELP_KIND, id=topic.reference, score=score, text="" if compact else text,
                     description=topic.description, section=best.section, heading_trail=best.heading_trail)


def _help_pairs(catalog: HelpCatalog) -> list[RenderedEntity]:
    """The catalog's topics as corpus documents, one per section."""
    return [pair for t in catalog.topics
            for pair in section_entities(help_section_documents(t), kind=HELP_KIND, description=t.description)]


# --- Hit & response models ---


class SearchHit(BaseModel):
    """A unified search result. ``kind`` is ``"memory"`` for
    memories, ``"help"`` for help topics (``id`` ``help:<topic>``), or the entity kind string
    (``"datasource"``, ``"dataset"``, ``"field"``, ``"metric"``, ``"aggregation"``,
    ``"semantic_model"``) for entity hits.

    ``id`` is the raw storage id for memories (suitable for
    ``forget_memory(id=hit.id)``) and the canonical entity string for
    entity hits. ``score`` is always the Reciprocal-Rank-Fusion score
    (``Σ 1 / (k + rank)``, ``k=60``); even single-channel searches go
    through RRF, so the value is comparable across channels but is not
    directly the raw BM25 / tantivy / cosine score.

    ``matched_entities`` and ``query`` are populated for memory hits
    only; entity hits carry empty / ``None`` defaults.

    ``description`` carries a compact preview. For memory
    hits in compact mode it is ``Memory.description`` (or a
    first-paragraph fallback computed from ``learning``); for entity
    hits in any mode it is the entity's structured ``description``
    field. Under compact mode ``text`` is left empty for both kinds.
    """

    kind: str
    id: str
    score: float
    text: str
    description: str | None = None
    #: An entity's ``ai_context`` instructions (the string form whole); ``None`` when it has none.
    instructions: str | None = None
    matched_entities: list[str] = Field(default_factory=list)
    query: SlayerQuery | None = None
    #: The SLayer SQL statement a memory hit's ``query`` was saved from, as written.
    query_statement: str | None = None
    #: A memory or help hit's best section, ``<id>#<anchor>``; ``None`` when that section has no anchor.
    section: str | None = None
    #: The headings above and including the hit's best section.
    heading_trail: list[str] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def _statement_when_held(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        """A hit without a stored statement dumps without ``query_statement``."""
        out = handler(self)
        if out.get("query_statement") is None:
            out.pop("query_statement", None)
        return out


# --- Named-entity lookup results ---


class LookupFound(BaseModel):
    """A resolved entity: what its ``SearchHit`` carries besides id and score."""

    kind: str
    text: str
    description: str | None = None
    instructions: str | None = None


class LookupHidden(BaseModel):
    """The canonical resolved but is gated by a ``hidden`` flag (on the
    dataset or on the field). ``reason`` is a short human-readable hint
    used to compose the caller-facing warning."""

    reason: str


class LookupMissing(BaseModel):
    """The canonical resolved at ``_resolve_inputs`` time but the
    underlying datasource / dataset / leaf is no longer present at lookup
    time (race between resolve and lookup, or the entity was deleted)."""

    pass


LookupResult = LookupFound | LookupHidden | LookupMissing


class SearchResponse(BaseModel):
    """Unified search response. ``results`` is a single flat
    list ranked by RRF score; consumers partition by ``kind`` (or by
    ``query is None`` for the memory subset) at the call site."""

    results: list[SearchHit] = Field(default_factory=list)
    resolved_input_entities: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


# --- Helpers ---


def _coerce_query(query: SlayerQuery | dict) -> SlayerQuery:
    if isinstance(query, SlayerQuery):
        return query
    if isinstance(query, dict):
        return SlayerQuery.model_validate(query)
    raise ValueError(
        f"query must be a SlayerQuery or dict; got {type(query).__name__}."
    )


def _dedup(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for x in items:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _filter_memories_by_datasource(
    *, memories: list[Memory], datasource: str | None, live: set[str],
) -> list[Memory]:
    """Keep memories with a ``live`` entity rooted at ``datasource``; ``None`` is a no-op."""
    if datasource is None:
        return memories
    return [
        m for m in memories
        if any(
            e in live and canonical_id_rooted_at(canonical_id=e, datasource=datasource)
            for e in m.effective_entities
        )
    ]


def _tag_read_on(entity: str, *, catalog: HelpCatalog) -> str:
    """Tag ``entity`` as ``catalog`` reads it: an old ``memory:help.<topic>`` of a topic it holds as ``help:``."""
    form = help_form(entity)
    if form != entity and catalog.get(split_anchor(form)[0]) is None:
        return entity
    return catalog.read_as(form) if form.startswith(HELP_PREFIX) else entity


def _read_on(*, memory: Memory, catalog: HelpCatalog) -> Memory:
    """``memory`` with each help entity, tagged or linked, as ``catalog`` reads it."""
    helps = [f for f in map(help_form, memory.link_entities) if f.startswith(HELP_PREFIX)]
    redirected = [catalog.read_as(f) for f in helps if catalog.redirected(f)]
    entities = list(dict.fromkeys([*(_tag_read_on(e, catalog=catalog) for e in memory.entities), *redirected]))
    return memory if entities == memory.entities else memory.model_copy(update={"entities": entities})


def _collect_memory_canonicals(memories: list[Memory]) -> set:
    return {f"{_MEMORY_PREFIX}{m.id}" for m in memories}


def _backfill_memory_by_id(
    *,
    memory_by_id: dict,
    all_memories_by_id: "dict[str, Memory]",
    mem_ids,
) -> None:
    """Add each ``mem_ids`` entry missing from ``memory_by_id`` (mutated) from ``all_memories_by_id``."""
    for mem_id in mem_ids:
        if mem_id in memory_by_id:
            continue
        mem = all_memories_by_id.get(mem_id)
        if mem is not None:
            memory_by_id[mem_id] = mem


def _build_memory_hit(
    *,
    mem: Memory,
    memory_id: str,
    score: float,
    text_by_id: dict[str, str],
    canonical_input_entities: list[str],
    valid_canonicals: set | None = None,
    compact: bool = True,
    section: str | None = None,
) -> SearchHit:
    """Build a memory SearchHit carrying its best ``section``.

    ``matched_entities`` uses only live canonicals plus the implicit ``memory:<self_id>`` ref.
    Compact mode falls back to the learning's first paragraph for ``description`` and leaves ``text`` empty.
    """
    if valid_canonicals is not None:
        live_entities = [e for e in mem.effective_entities if e in valid_canonicals]
    else:
        live_entities = list(mem.effective_entities)
    best = _section_hit(mem.learning, reference=section)
    self_ref = f"{_MEMORY_PREFIX}{memory_id}"
    if self_ref not in live_entities:
        live_entities.append(self_ref)
    wanted_set = set(canonical_input_entities)
    matched = sorted(wanted_set & set(live_entities)) if wanted_set else []
    if compact:
        description = (
            mem.description
            if mem.description
            else compact_description_from_learning(mem.learning)
        )
        text = ""
    else:
        description = mem.description
        text = best.text if best.text is not None else (text_by_id.get(memory_id) or mem.learning)
    return SearchHit(
        kind="memory",
        id=memory_id,
        score=score,
        text=text,
        description=description,
        matched_entities=matched,
        query=mem.query,
        query_statement=mem.query_statement,
        section=best.section,
        heading_trail=best.heading_trail,
    )


def _corpus_lookup(*, canonical: str, corpus: Corpus | None) -> LookupFound | None:
    """The corpus entry for ``canonical``, or ``None`` when the corpus lacks it."""
    if corpus is None:
        return None
    kind = corpus.canonical_to_kind.get(canonical)
    text = corpus.canonical_to_text.get(canonical)
    if kind is None or text is None:
        return None
    return LookupFound(
        kind=kind,
        text=text,
        description=corpus.canonical_to_description.get(canonical),
        instructions=corpus.canonical_to_instructions.get(canonical),
    )


def _resolve_entity_hit(
    *,
    canonical: str,
    corpus: Corpus | None,
    named_entities: dict[str, LookupFound] | None,
) -> LookupFound | None:
    """Resolve a canonical from the corpus, else from ``named_entities``."""
    found = _corpus_lookup(canonical=canonical, corpus=corpus)
    if found is None and named_entities is not None:
        found = named_entities.get(canonical)
    return found


def _help_key_hit(key: str, *, score: float, kinds: frozenset[str], catalog: HelpCatalog, compact: bool,
                  section: str | None) -> SearchHit | None:
    """The help hit of fused key ``key``; ``None`` when ``help`` is not among the ``kinds`` or the topic is gone."""
    topic = catalog.get(key) if HELP_KIND in kinds else None
    return _help_hit(topic=topic, score=score, compact=compact, section=section) if topic is not None else None


def _build_hit_from_fused_key(
    *,
    key: str,
    score: float,
    memory_by_id: dict,
    text_by_id: dict[str, str],
    canonical_input_entities: list[str],
    corpus: Corpus | None,
    named_entities: dict[str, LookupFound] | None,
    valid_canonicals: set | None,
    candidate_ids: frozenset[str] | None,
    kinds: frozenset[str],
    catalog: HelpCatalog,
    compact: bool = True,
    section_by_id: dict[str, str] | None = None,
) -> SearchHit | None:
    """Build one SearchHit from a fused key, or ``None`` when ``kinds`` or the cypher_filter allowlist exclude it."""
    section = (section_by_id or {}).get(key)
    if key.startswith(HELP_PREFIX):
        return _help_key_hit(key, score=score, kinds=kinds, catalog=catalog, compact=compact, section=section)
    if candidate_ids is not None and key not in candidate_ids:
        return None
    if key.startswith(_MEMORY_PREFIX):
        memory_id = key[len(_MEMORY_PREFIX):]
        mem = memory_by_id.get(memory_id) if _MEMORY_KIND in kinds else None
        if mem is None:
            return None
        return _build_memory_hit(
            mem=mem,
            memory_id=memory_id,
            score=score,
            text_by_id=text_by_id,
            canonical_input_entities=canonical_input_entities,
            valid_canonicals=valid_canonicals,
            compact=compact,
            section=section,
        )
    resolved = _resolve_entity_hit(
        canonical=key,
        corpus=corpus,
        named_entities=named_entities,
    )
    if resolved is None or resolved.kind not in kinds:
        return None
    return SearchHit(
        id=key,
        kind=resolved.kind,
        score=score,
        text="" if compact else resolved.text,
        description=resolved.description,
        instructions=resolved.instructions,
    )


def _fused_rankings(*, named: list[str], results: list[RetrievalResult], method: str) -> list[list[str]]:
    """The rankings fusion merges: the named entities', then each retriever's one ranking (``unified``, when it gives
    one) or its memory and entity rankings apart (``per_kind``)."""
    out = [named]
    for result in results:
        if method == "unified" and result.ranking:
            out.append(result.ranking)
        else:
            out += [[f"{_MEMORY_PREFIX}{m}" for m in result.memory_ranking], result.entity_ranking]
    return [r for r in out if r]


def _fuse_all_hits(
    *,
    rankings: list[list[str]],
    memory_by_id: dict,
    text_by_id: dict[str, str],
    canonical_input_entities: list[str],
    corpus: Corpus | None,
    named_entities: dict[str, LookupFound] | None,
    max_results: int,
    kinds: frozenset[str],
    catalog: HelpCatalog,
    valid_canonicals: set | None = None,
    candidate_ids: frozenset[str] | None = None,
    compact: bool = True,
    section_by_id: dict[str, str] | None = None,
) -> list[SearchHit]:
    """RRF-fuse ``rankings`` (memories as ``memory:<id>``) into one flat list; equal scores keep the order of
    ``rankings``.

    Allowlists apply before the ``max_results`` cap, so the cap counts surviving hits only.
    """
    fused = rrf_fuse(rankings=rankings, k=_RRF_K) if rankings else {}
    fused_sorted = sorted(fused.items(), key=lambda kv: kv[1], reverse=True)

    results: list[SearchHit] = []
    for key, score in fused_sorted:
        hit = _build_hit_from_fused_key(
            key=key,
            score=score,
            memory_by_id=memory_by_id,
            text_by_id=text_by_id,
            canonical_input_entities=canonical_input_entities,
            corpus=corpus,
            named_entities=named_entities,
            valid_canonicals=valid_canonicals,
            candidate_ids=candidate_ids,
            kinds=kinds,
            catalog=catalog,
            compact=compact,
            section_by_id=section_by_id,
        )
        if hit is not None:
            results.append(hit)
            if len(results) >= max_results:
                break
    return results


def _merge_text_by_id_in_declaration_order(
    results: list[RetrievalResult],
) -> dict[str, str]:
    """Merge ``text_by_id``; the first non-empty text in declaration order wins."""
    merged: dict[str, str] = {}
    for result in results:
        for mem_id, text in result.text_by_id.items():
            if mem_id not in merged and text:
                merged[mem_id] = text
    return merged


def _merge_sections_in_declaration_order(results: list[RetrievalResult]) -> dict[str, str]:
    """Merge ``section_by_id``; the first retriever, in declaration order, to give a section wins."""
    merged: dict[str, str] = {}
    for result in results:
        for key, section in result.section_by_id.items():
            merged.setdefault(key, section)
    return merged


# --- Named-entity surfacing helpers ---


def _memory_id_off_datasource_warnings(
    *,
    canonical_input_entities: list[str],
    live_memory_ids: set[str],
    datasource: str | None,
) -> list[str]:
    """Warn per named ``memory:<id>`` ref dropped by the datasource pre-filter."""
    if datasource is None:
        return []
    out: list[str] = []
    for canonical in canonical_input_entities:
        if not canonical.startswith(_MEMORY_PREFIX):
            continue
        memory_id = canonical[len(_MEMORY_PREFIX):]
        if memory_id and memory_id not in live_memory_ids:
            out.append(
                f"{canonical} is not rooted at datasource "
                f"{datasource!r}; dropped."
            )
    return out


def _memory_id_cypher_filter_warnings(
    *,
    canonical_input_entities: list[str],
    candidate_ids: frozenset[str],
) -> list[str]:
    """Warn per named ``memory:<id>`` ref excluded by the cypher_filter allowlist."""
    return [
        f"{c!r} excluded by cypher_filter."
        for c in canonical_input_entities
        if c.startswith(_MEMORY_PREFIX) and c not in candidate_ids
    ]


def _found_of(pair: RenderedEntity) -> LookupFound:
    return LookupFound(
        kind=pair.kind, text=pair.text, description=pair.description, instructions=pair.instructions,
    )


async def _lookup_bare_datasource_canonical(
    *, ds: str, storage: StorageBackend, failures: DocumentLoadFailures,
) -> LookupResult:
    """Render a bare ``<ds>`` canonical, re-checking it still exists."""
    known = await storage.list_datasources()
    if ds not in known:
        return LookupMissing()
    datasets = failures.skip(await storage.load_datasets(data_source=ds))
    cfg = await storage.get_datasource(ds)
    ds_description = cfg.description if cfg is not None else None
    pair = render_datasource_pair(
        name=ds, datasets=datasets, description=ds_description,
    )
    return _found_of(pair)


async def _lookup_dataset_or_leaf_canonical(
    *,
    canonical: str,
    ds: str,
    dataset_name: str,
    leaf: str | None,
    storage: StorageBackend,
    concepts: Annotations | None = None,
) -> LookupResult:
    """Render a ``<ds>.<dataset>[.<leaf>]`` canonical, or report it hidden / missing."""
    dataset = await storage.get_dataset_or_builtin(dataset_name, data_source=ds)
    if dataset is None:
        return LookupMissing()
    if dataset.hidden:
        return LookupHidden(reason="hidden dataset")
    for re in collect_dataset_entity_pairs(dataset=dataset, concepts=concepts):
        if re.canonical_id == canonical:
            return _found_of(re)
    if leaf is not None:
        for field in dataset.fields:
            if field.name == leaf and field.hidden:
                return LookupHidden(reason="hidden field")
    return LookupMissing()


async def _lookup_named_entity(
    *,
    canonical: str,
    storage: StorageBackend,
    corpus: Corpus | None,
    failures: DocumentLoadFailures | None = None,
    concepts: dict[str, Annotations] | None = None,
) -> LookupResult:
    """Resolve a canonical for named-entity surfacing."""
    found = _corpus_lookup(canonical=canonical, corpus=corpus)
    if found is not None:
        return found
    ds, *rest = entity_segments(canonical) or (canonical,)
    if not rest:
        return await _lookup_bare_datasource_canonical(
            ds=ds, storage=storage, failures=failures or DocumentLoadFailures(),
        )
    return await _lookup_dataset_or_leaf_canonical(
        canonical=canonical,
        ds=ds,
        dataset_name=rest[0],
        leaf=rest[1] if len(rest) >= 2 else None,
        storage=storage,
        concepts=(concepts or {}).get(ds),
    )


def _named_help_dropped(canonical: str, *, datasource: str | None, cypher_filtered: bool) -> str | None:
    """Why the named help topic ``canonical`` is not returned; ``None`` when the cypher_filter warning covers it."""
    if datasource is not None:
        return f"entity {canonical!r} is a help topic, which belongs to no datasource; dropped."
    if cypher_filtered:
        return None
    return f"entity {canonical!r} is a help topic, not among the kinds searched; add 'help' to kinds to return it."


def _named_entity_dropped(canonical: str, *, result: LookupResult, kinds: frozenset[str]) -> str:
    """Why the named entity ``canonical``, looked up as ``result``, is not returned."""
    if isinstance(result, LookupHidden):
        return (f"entity {canonical!r} is on a hidden {result.reason.removeprefix('hidden ')}; "
                f"dropped from entities bucket.")
    if isinstance(result, LookupMissing):
        return f"entity {canonical!r} resolved but is no longer present in storage; dropped from entities bucket."
    return (f"entity {canonical!r} is a {result.kind}, not among the kinds searched ({', '.join(sorted(kinds))}); "
            f"dropped.")


# --- Field-hit refresh helpers ---


def _group_field_hits(
    results: list[SearchHit],
) -> dict[tuple[str, str], list[tuple[int, SearchHit, str]]]:
    """Group field hits by ``(data_source, dataset)`` as ``(result_index, hit, column_name)`` tuples."""
    groups: dict[tuple[str, str], list[tuple[int, SearchHit, str]]] = {}
    for idx, hit in enumerate(results):
        if hit.kind != "field":
            continue
        segments = entity_segments(hit.id) or ()
        if len(segments) != 3:
            continue
        data_source, dataset_name, field_name = segments
        groups.setdefault((data_source, dataset_name), []).append(
            (idx, hit, field_name)
        )
    return groups


# --- Service ---


class SearchService:
    """Orchestrates the registered retrievers + RRF fusion."""

    def __init__(
        self,
        *,
        storage: StorageBackend,
        engine: SlayerQueryEngine | None = None,
        retrievers: list[Retriever] | None = None,
        help_catalog: HelpCatalog | None = None,
        fusion: str | None = None,
        statement_queries: StatementQueries | None = None,
    ) -> None:
        """``engine`` is optional; without one the post-fusion field-hit refresh is a no-op. ``help_catalog`` defaults
        to the process default; ``fusion`` to ``SLAYER_SEARCH_FUSION``; ``statement_queries`` reads a SLayer SQL
        statement given as ``query``."""
        self._storage = storage
        self._engine = engine
        self._statement_queries = statement_queries
        self._help_catalog = help_catalog
        self._fusion = fusion_method(fusion)
        self._retrievers: list[Retriever] = (
            list(retrievers) if retrievers is not None
            else self._default_retrievers(storage)
        )

    @staticmethod
    def _default_retrievers(storage: StorageBackend) -> list[Retriever]:
        return [
            BM25Retriever(),
            TantivyRetriever(),
            EmbeddingRetriever(storage=storage),
        ]

    @property
    def retrievers(self) -> list[Retriever]:
        return self._retrievers

    @property
    def help_catalog(self) -> HelpCatalog:
        return self._help_catalog or default_catalog()

    async def _refresh_stale_field_hits(
        self,
        *,
        results: list[SearchHit],
        compact: bool = True,
    ) -> list[SearchHit]:
        """Refresh field hits per ``(data_source, dataset)`` group, datasets in parallel.

        Under ``compact=True`` only ``description`` is refreshed; ``text`` stays ``""``.
        """
        assert self._engine is not None  # caller-guarded
        groups = _group_field_hits(results)
        if not groups:
            return results
        refreshed_by_idx: dict[int, SearchHit] = {}
        await asyncio.gather(*[
            self._refresh_group_worker(
                ds_name=ds, dataset_name=dataset_name,
                members=members, refreshed_by_idx=refreshed_by_idx,
                compact=compact,
            )
            for (ds, dataset_name), members in groups.items()
        ])
        if not refreshed_by_idx:
            return results
        return [
            refreshed_by_idx.get(i, h) for i, h in enumerate(results)
        ]

    async def _refresh_group_worker(
        self,
        *,
        ds_name: str,
        dataset_name: str,
        members: list[tuple[int, SearchHit, str]],
        refreshed_by_idx: dict[int, SearchHit],
        compact: bool = True,
    ) -> None:
        """Profile one dataset's field hits in a single owner call; write changed hits into ``refreshed_by_idx``."""
        assert self._engine is not None  # caller-guarded
        try:
            dataset = await self._storage.get_dataset(
                dataset_name, data_source=ds_name,
            )
        except Exception as exc:  # NOSONAR(S112) — best-effort
            logger.warning(
                "search refresh: failed to load dataset %s.%s: %s",
                ds_name, dataset_name, exc,
            )
            return
        if dataset is None:
            return
        hits = [
            (idx, hit, col) for idx, hit, field_name in members
            if (col := dataset.get_field(field_name)) is not None
        ]
        if not hits:
            return
        outcome = await ensure_samples_fresh(
            dataset=dataset, fields=[col for _, _, col in hits],
            engine=self._engine, storage=self._storage,
        )
        concepts = None if compact else await concept_annotations(self._storage, ds_name)
        scoped = self._engine.policy is not None
        for (idx, hit, col), fresh in zip(hits, outcome.fields, strict=True):
            if fresh is col and not scoped:
                continue
            update: dict[str, Any] = {"description": fresh.description}
            if not compact:
                update["text"] = render_field_text(dataset=dataset, field=fresh, concepts=concepts)
            refreshed_by_idx[idx] = hit.model_copy(update=update)

    # --- Read side ---

    async def search(
        self,
        *,
        entities: list[str] | None = None,
        query: SlayerQuery | dict | str | None = None,
        question: str | None = None,
        datasource: str | None = None,
        cypher_filter: str | None = None,
        kinds: Sequence[str] | None = None,
        max_results: int = 10,
        compact: bool = True,
    ) -> SearchResponse:
        """``kinds`` restricts the hits (unset: every kind but ``help``); ``query`` may be a SLayer SQL statement;
        ``cypher_filter`` is deprecated."""
        if isinstance(query, str):
            query = await self._statement_query(query)
        failures = DocumentLoadFailures()
        response = await self._search(
            entities=entities, query=query, question=question, datasource=datasource,
            cypher_filter=cypher_filter, kinds=kinds, max_results=max_results, compact=compact, failures=failures,
        )
        skipped = [w.human_message() for w in failures.warnings]
        return response.model_copy(update={"warnings": _dedup([*response.warnings, *skipped])}) if skipped else response

    async def _statement_query(self, statement: str) -> dict[str, Any]:
        """The one JSON query ``statement`` converts to; a statement of several stages is refused."""
        if self._statement_queries is None:
            raise ValueError("this surface takes no SLayer SQL statement as query; pass a query object.")
        entries = (await self._statement_queries(statement)).queries
        if len(entries) != 1 or "operation" in entries[0]:
            raise ValueError(f"a search takes one query, and this statement converts to {len(entries)} stages; "
                             "search by one SELECT without CTEs or set operations.")
        return entries[0]

    async def _search(  # NOSONAR(S3776) — single orchestrator entry point; stages are linear and named
        self,
        *,
        entities: list[str] | None,
        query: SlayerQuery | dict | None,
        question: str | None,
        datasource: str | None,
        cypher_filter: str | None,
        kinds: Sequence[str] | None,
        max_results: int,
        compact: bool,
        failures: DocumentLoadFailures,
    ) -> SearchResponse:
        if max_results < 1:
            raise ValueError(
                f"max_results must be >= 1; got {max_results}."
            )
        kind_warnings: list[str] = []
        in_force = kinds_in_force(kinds, warnings=kind_warnings)
        await self._validate_datasource_known(datasource)
        concepts = await self._concepts(datasource)
        catalog = self.help_catalog

        canonical_input_entities, warnings = await self._resolve_inputs(
            entities=entities, query=query, concepts=concepts, failures=failures,
        )
        warnings = _dedup(kind_warnings + warnings)
        in_force = self._narrowed_for_help(in_force, cypher_filter=cypher_filter, datasource=datasource,
                                           named=canonical_input_entities, warnings=warnings)
        channel_1_active = (
            (entities is not None and len(entities) > 0) or query is not None
        )
        question_active = bool(question and question.strip())

        candidate_ids, kind_filter, early = await self._apply_cypher_filter(
            cypher_filter=cypher_filter,
            canonical_input_entities=canonical_input_entities,
            warnings=warnings,
            failures=failures,
        )
        if early is not None:
            return early
        if kind_filter is not None:
            in_force &= kind_filter
        if _MEMORY_KIND not in in_force:
            for canonical in canonical_input_entities:
                if canonical.startswith(_MEMORY_PREFIX):
                    warnings.append(
                        f"{canonical} excluded by cypher_filter kind filter "
                        f"(allowed kinds: {sorted(kind_filter)!r})." if kind_filter is not None
                        and _MEMORY_KIND not in kind_filter else
                        f"{canonical} excluded: 'memory' is not among the kinds searched ({sorted(in_force)!r})."
                    )

        if not channel_1_active and not question_active:
            return await self._recency_fallback(
                datasource=datasource,
                candidate_ids=candidate_ids,
                kind_filter=kind_filter,
                kinds=in_force,
                max_results=max_results,
                warnings=warnings,
                compact=compact,
                failures=failures,
            )

        # Datasource filter precedes cypher narrowing so each dropped ref gets the right warning.
        live = await self._live_canonical_set(datasource=datasource, failures=failures)
        all_memories: list[Memory] = [
            _read_on(memory=m, catalog=catalog) for m in _filter_memories_by_datasource(
                memories=await self._storage.list_memories(entities=None, failures=failures),
                datasource=datasource, live=live,
            )
        ]
        warnings = _dedup(
            warnings + _memory_id_off_datasource_warnings(
                canonical_input_entities=canonical_input_entities,
                live_memory_ids={m.id for m in all_memories},
                datasource=datasource,
            )
        )
        if candidate_ids is not None:
            all_memories = [m for m in all_memories if f"{_MEMORY_PREFIX}{m.id}" in candidate_ids]

        valid_canonicals = live | _collect_memory_canonicals(all_memories)
        valid_canonicals.update(t.reference for t in catalog.topics)

        corpus: Corpus | None = None
        if question_active:
            all_datasets, datasources, datasource_descriptions = (
                await self._collect_index_corpus(datasource=datasource, failures=failures)
            )
            corpus = build_in_memory_corpus(
                memories=all_memories,
                datasets=all_datasets,
                datasources=datasources,
                datasource_descriptions=datasource_descriptions,
                extra_pairs=[*await self._document_pairs(datasource),
                             *(_help_pairs(catalog) if HELP_KIND in in_force else [])],
                concepts=concepts,
            )

        if candidate_ids is not None:
            warnings = _dedup(
                warnings + _memory_id_cypher_filter_warnings(
                    canonical_input_entities=canonical_input_entities,
                    candidate_ids=candidate_ids,
                )
            )
        (
            channel_1_entity_ranking,
            named_entities,
            entity_surfacing_warnings,
        ) = await self._build_channel_1_entity_ranking(
            canonical_input_entities=canonical_input_entities,
            datasource=datasource,
            corpus=corpus,
            failures=failures,
            candidate_ids=candidate_ids,
            concepts=concepts,
            kinds=in_force,
            cypher_filtered=cypher_filter is not None,
        )
        warnings = _dedup(warnings + entity_surfacing_warnings)

        # A failing retriever becomes a warning (declaration order), never a crash.
        raw_results = await asyncio.gather(
            *(
                r.retrieve(
                    query_entities=canonical_input_entities,
                    question=question,
                    all_memories=all_memories,
                    valid_canonicals=valid_canonicals,
                    corpus=corpus,
                    datasource=datasource,
                )
                for r in self._retrievers
            ),
            return_exceptions=True,
        )
        results: list[RetrievalResult] = []
        for r, raw in zip(self._retrievers, raw_results):
            if isinstance(raw, BaseException):
                warnings.append(
                    f"retriever {r.name!r} retrieve raised: {raw}"
                )
                results.append(RetrievalResult())
            else:
                results.append(raw)
                warnings.extend(raw.warnings)
        warnings = _dedup(warnings)

        text_by_id = _merge_text_by_id_in_declaration_order(results)

        all_memories_by_id = {m.id: m for m in all_memories}
        memory_by_id: dict[str, Memory] = {}
        for result in results:
            _backfill_memory_by_id(
                memory_by_id=memory_by_id,
                all_memories_by_id=all_memories_by_id,
                mem_ids=result.memory_ranking,
            )

        all_hits = _fuse_all_hits(
            rankings=_fused_rankings(named=channel_1_entity_ranking, results=results, method=self._fusion),
            memory_by_id=memory_by_id,
            text_by_id=text_by_id,
            canonical_input_entities=canonical_input_entities,
            corpus=corpus,
            named_entities=named_entities,
            max_results=max_results,
            kinds=in_force,
            catalog=catalog,
            valid_canonicals=valid_canonicals,
            candidate_ids=candidate_ids,
            compact=compact,
            section_by_id=_merge_sections_in_declaration_order(results),
        )

        # Named memory refs get stale-query warnings even when the cap dropped their hit.
        query_bearing_hits = [
            h for h in all_hits
            if h.kind == "memory" and h.query is not None
        ]
        warnings = _dedup(
            warnings + await self._stale_query_warnings(
                query_bearing_hits=query_bearing_hits,
                memory_by_id=memory_by_id,
            ) + await self._stale_query_warnings_for_named_memory_refs(
                canonical_input_entities=canonical_input_entities,
                all_memories=all_memories,
                already_warned_ids={h.id for h in query_bearing_hits},
            )
        )

        if self._engine is not None:
            all_hits = await self._refresh_stale_field_hits(
                results=all_hits, compact=compact,
            )
        return SearchResponse(
            results=all_hits,
            resolved_input_entities=canonical_input_entities,
            warnings=warnings,
        )

    @staticmethod
    def _narrowed_for_help(in_force: frozenset[str], *, cypher_filter: str | None, datasource: str | None,
                           named: list[str], warnings: list[str]) -> frozenset[str]:
        """``in_force`` without ``help`` under a ``cypher_filter`` or a ``datasource``, each saying so when help was
        asked for; the ``cypher_filter`` deprecation is reported here."""
        if cypher_filter is not None:
            warnings.append(cypher_filter_deprecation().human_message())
            if HELP_KIND in in_force or any(c.startswith(HELP_PREFIX) for c in named):
                warnings.append("cypher_filter cannot select help topics; no help topic is returned. Use kinds "
                                "instead.")
            return in_force - {HELP_KIND}
        if datasource is not None and HELP_KIND in in_force:
            warnings.append(f"help topics belong to no datasource; none is returned under datasource "
                            f"{datasource!r}.")
            return in_force - {HELP_KIND}
        return in_force

    async def _apply_cypher_filter(
        self,
        *,
        cypher_filter: str | None,
        canonical_input_entities: list[str],
        warnings: list[str],
        failures: DocumentLoadFailures,
    ) -> tuple[
        frozenset[str] | None,
        set[str] | None,
        SearchResponse | None,
    ]:
        """Resolve ``cypher_filter`` into ``(candidate_ids, kind_filter, early)``.

        ``candidate_ids`` is the graph-path allowlist; ``kind_filter`` the naive fallback's kinds (graph
        extra absent); ``early`` an empty response when the graph path matched nothing.
        """
        if cypher_filter is None:
            return None, None, None
        cypher_filter, renamed = renamed_labels(cypher_filter)
        warnings.extend(w.human_message() for w in renamed)
        if await _search_graph.is_available_async():
            candidate_ids = await _search_graph.get_filtered_ids(
                cypher=graph_labels(cypher_filter), storage=self._storage, failures=failures,
            )
            if not candidate_ids:
                early_warnings = _dedup(
                    warnings + [
                        "cypher_filter returned no matching nodes; "
                        "search returned no results."
                    ]
                )
                return candidate_ids, None, SearchResponse(
                    results=[],
                    resolved_input_entities=canonical_input_entities,
                    warnings=early_warnings,
                )
            return candidate_ids, None, None
        return None, _parse_naive_cypher(cypher_filter), None

    async def _build_channel_1_entity_ranking(
        self,
        *,
        canonical_input_entities: list[str],
        datasource: str | None,
        corpus: Corpus | None,
        failures: DocumentLoadFailures,
        candidate_ids: frozenset[str] | None = None,
        concepts: dict[str, Annotations] | None = None,
        kinds: frozenset[str] = DEFAULT_KINDS,
        cypher_filtered: bool = False,
    ) -> tuple[list[str], dict[str, LookupFound], list[str]]:
        """Surface each user-named canonical of the ``kinds`` in force as itself: ``(entity_ranking, named_entities,
        warnings)``.

        ``named_entities`` backs canonicals the corpus lacks; every dropped ref is warned.
        """
        entity_ranking: list[str] = []
        named_entities: dict[str, LookupFound] = {}
        warnings: list[str] = []
        for canonical in canonical_input_entities:
            if canonical.startswith(_MEMORY_PREFIX):
                # memory:<id> refs participate in the memory ranking only.
                continue
            if canonical.startswith(HELP_PREFIX):
                if HELP_KIND in kinds:
                    entity_ranking.append(canonical)
                elif (dropped := _named_help_dropped(canonical, datasource=datasource,
                                                     cypher_filtered=cypher_filtered)) is not None:
                    warnings.append(dropped)
                continue
            found, dropped = await self._named_entity(canonical, datasource=datasource, corpus=corpus,
                                                      failures=failures, candidate_ids=candidate_ids,
                                                      concepts=concepts, kinds=kinds)
            if found is None:
                warnings.append(dropped)
                continue
            entity_ranking.append(canonical)
            named_entities[canonical] = found
        return entity_ranking, named_entities, warnings

    async def _named_entity(
        self, canonical: str, *, datasource: str | None, corpus: Corpus | None, failures: DocumentLoadFailures,
        candidate_ids: frozenset[str] | None, concepts: dict[str, Annotations] | None, kinds: frozenset[str],
    ) -> tuple[LookupFound | None, str]:
        """The named entity ``canonical`` as surfaced, else ``None`` and why it is dropped."""
        if candidate_ids is not None and canonical not in candidate_ids:
            return None, f"entity {canonical!r} excluded by cypher_filter."
        if datasource is not None and not canonical_id_rooted_at(canonical_id=canonical, datasource=datasource):
            return None, (f"entity {canonical!r} is not rooted at datasource {datasource!r}; dropped from entities "
                          f"bucket.")
        result = await _lookup_named_entity(
            canonical=canonical, storage=self._storage, corpus=corpus, failures=failures, concepts=concepts,
        )
        if not isinstance(result, LookupFound) or result.kind not in kinds:
            return None, _named_entity_dropped(canonical, result=result, kinds=kinds)
        return result, ""

    # --- Write side ---

    async def upsert_memory(self, memory: Memory) -> list[str]:
        return await self._fan_out_with_isolation(
            hook_name="upsert_memory",
            invoke=lambda r: r.upsert_memory(memory),
        )

    async def refresh_dataset_subtree(
        self, dataset: SlayerDataset,
    ) -> list[str]:
        return await self._fan_out_with_isolation(
            hook_name="refresh_dataset_subtree",
            invoke=lambda r: r.refresh_dataset_subtree(dataset),
        )

    async def refresh_datasource(
        self,
        *,
        name: str,
        datasets: list[SlayerDataset],
        description: str | None = None,
    ) -> list[str]:
        documents = [(p.canonical_id, p.kind, p.text) for p in await self._document_pairs(name)]
        warnings = await self._fan_out_with_isolation(
            hook_name="refresh_datasource",
            invoke=lambda r: r.refresh_datasource(
                name=name, datasets=datasets, description=description,
            ),
        )
        return warnings + await self._fan_out_with_isolation(
            hook_name="refresh_documents", invoke=lambda r: r.refresh_documents(documents),
        )

    async def refresh_after_concept_change(self, data_source: str | None = None) -> list[str]:
        """Best-effort refresh after a mapping (of ``data_source``) or ontology (every mapped datasource) change; a
        failure becomes a warning."""
        try:
            sources = [data_source] if data_source else sorted(
                {ds for ds, _ in await self._storage.list_ontology_mappings()})
            return await self.refresh_concepts(data_sources=sources)
        except Exception as exc:  # NOSONAR(S112) — best-effort post-save refresh
            logger.warning("concept search refresh failed: %s", exc)
            return [f"search refresh failed: {exc}"]

    async def refresh_concepts(self, *, data_sources: list[str]) -> list[str]:
        """Refresh every visible dataset of ``data_sources`` after a mapping or ontology change; unchanged text is
        skipped."""
        warnings: list[str] = []
        for data_source in data_sources:
            concepts = await concept_annotations(self._storage, data_source)
            failures = DocumentLoadFailures()
            datasets = failures.skip(await self._storage.load_datasets(data_source=data_source))
            warnings += await self._fan_out_with_isolation(
                hook_name="refresh_concepts",
                invoke=lambda r, datasets=datasets, concepts=concepts: r.refresh_concepts(datasets, concepts=concepts))
        return _dedup(warnings)

    async def _concepts(self, datasource: str | None) -> dict[str, Annotations]:
        """The concept annotations of every datasource (``datasource`` when given) holding a mapping."""
        out: dict[str, Annotations] = {}
        for data_source in sorted({ds for ds, _ in await self._storage.list_ontology_mappings(datasource)}):
            found = await concept_annotations(self._storage, data_source)
            if found is not None:
                out[data_source] = found
        return out

    async def _concept_entities(
        self, reference: str, *, concepts: dict[str, Annotations], failures: DocumentLoadFailures,
    ) -> list[str]:
        """The visible fields and datasets annotated with concept ``reference`` or a subtype."""
        out: list[str] = []
        for data_source, held in concepts.items():
            datasets = failures.skip(await self._storage.load_datasets(data_source=data_source))
            out += concept_matches(held, reference=reference, datasets=datasets)
        return out

    async def refresh_documents(self, data_source: str) -> list[str]:
        """Refresh ``data_source``'s semantic models and model-scoped metrics in every retriever."""
        documents = [(p.canonical_id, p.kind, p.text) for p in await self._document_pairs(data_source)]
        return await self._fan_out_with_isolation(
            hook_name="refresh_documents", invoke=lambda r: r.refresh_documents(documents),
        )

    async def _fan_out_with_isolation(
        self, *, hook_name: str, invoke: Callable[[Retriever], Awaitable[list[str]]],
    ) -> list[str]:
        """Call ``invoke`` on each retriever in order; failures become prefixed warnings."""
        warnings: list[str] = []
        for r in self._retrievers:
            try:
                warnings.extend(await invoke(r))
            except Exception as exc:  # NOSONAR(S112) — best-effort fan-out
                warnings.append(
                    f"retriever {r.name!r} {hook_name} raised: {exc}"
                )
        return _dedup(warnings)

    # --- Input resolution / corpus collection ---

    async def _validate_datasource_known(
        self, datasource: str | None,
    ) -> None:
        """Reject an unknown ``datasource`` before any corpus walk."""
        if datasource is None:
            return
        known = sorted(await self._storage.list_datasources())
        if datasource not in known:
            raise ValueError(
                f"datasource {datasource!r} not found; known: {known}."
            )

    async def _resolve_inputs(
        self,
        *,
        entities: list[str] | None,
        query: SlayerQuery | dict | None,
        concepts: dict[str, Annotations] | None = None,
        failures: DocumentLoadFailures | None = None,
    ) -> tuple[list[str], list[str]]:
        """Resolve ``entities`` + ``query`` into deduped canonicals and warnings; per-token failures warn."""
        canonical: list[str] = []
        warnings: list[str] = []
        for raw in entities or []:
            found, dropped = await self._resolve_entity_token(raw, concepts=concepts or {},
                                                              failures=failures or DocumentLoadFailures())
            canonical.extend(found)
            warnings.extend(dropped)
        if query is not None:
            try:
                extraction = await extract_entities_from_query(
                    query=_coerce_query(query), storage=self._storage,
                )
            except (EntityResolutionError, AmbiguousDatasetError) as exc:
                warnings.append(f"query input dropped: {exc}")
            else:
                canonical.extend(extraction.canonical_forms)
                warnings.extend(extraction.warnings)
        return _dedup(canonical), _dedup(warnings)

    async def _resolve_entity_token(self, raw: Any, *, concepts: dict[str, Annotations],
                                    failures: DocumentLoadFailures) -> tuple[list[str], list[str]]:
        """One ``entities`` item's canonicals and warnings; a ``concept:`` item resolves to the visible ids mapped to
        that concept."""
        if not isinstance(raw, str):
            raise ValueError(
                f"entities list items must be strings; got "
                f"{type(raw).__name__}."
            )
        if raw.startswith(CONCEPT_PREFIX):
            found = await self._concept_entities(raw[len(CONCEPT_PREFIX):], concepts=concepts, failures=failures)
            return found, [] if found else [f"entity {raw!r} dropped: no field or dataset you can see is mapped to "
                                            f"that concept or a subtype."]
        try:
            result = await resolve_entity(raw=raw, storage=self._storage, help_catalog=self.help_catalog)
        except (EntityResolutionError, AmbiguousDatasetError) as exc:
            return [], [f"entity {raw!r} dropped: {exc}"]
        return list(result.canonical_forms), list(result.warnings)

    async def _recency_fallback(
        self,
        *,
        max_results: int,
        warnings: list[str],
        datasource: str | None = None,
        candidate_ids: frozenset[str] | None = None,
        failures: DocumentLoadFailures,
        kind_filter: set[str] | None = None,
        kinds: frozenset[str] = DEFAULT_KINDS,
        compact: bool = True,
    ) -> SearchResponse:
        """Empty-input branch: newest memories under the same datasource / cypher_filter narrowing; no retrievers.
        Without ``memory`` among the ``kinds``, no hit."""
        if _MEMORY_KIND not in kinds and kind_filter is None:
            listing = (" List the help topics with inspect(entity_type='help')."
                       if HELP_KIND in kinds else "")
            warnings.append(f"no entities, query, or question supplied, and 'memory' is not among the kinds "
                            f"searched; no results.{listing}")
            return SearchResponse(results=[], resolved_input_entities=[], warnings=_dedup(warnings))
        warnings.append(
            "no entities, query, or question supplied; returning "
            "newest memories by recency."
        )
        live = await self._live_canonical_set(datasource=datasource, failures=failures)
        recency_memories = _filter_memories_by_datasource(
            memories=await self._storage.list_memories(entities=None, failures=failures),
            datasource=datasource, live=live,
        )
        had_candidates_pre_filter = bool(recency_memories)
        if candidate_ids is not None:
            recency_memories = [
                m for m in recency_memories
                if f"{_MEMORY_PREFIX}{m.id}" in candidate_ids
            ]
        if _MEMORY_KIND not in kinds:
            recency_memories = []
        # Distinguish "the filter emptied the pool" from an empty corpus.
        filters_excluded_all = (
            had_candidates_pre_filter
            and not recency_memories
            and (candidate_ids is not None or kind_filter is not None)
        )
        if filters_excluded_all:
            warnings.append(
                "cypher_filter excluded all memory candidates for the "
                "empty-input recency fallback; no results."
            )
        recency_memories.sort(key=lambda m: m.created_at, reverse=True)
        valid_canonicals = live | _collect_memory_canonicals(recency_memories)
        hits: list[SearchHit] = []
        for m in recency_memories:
            if len(hits) >= max_results:
                break
            hits.append(_build_memory_hit(
                mem=m,
                memory_id=m.id,
                score=0.0,
                text_by_id={},
                canonical_input_entities=[],
                valid_canonicals=valid_canonicals,
                compact=compact,
            ))
        memory_by_id = {m.id: m for m in recency_memories}
        query_bearing = [h for h in hits if h.query is not None]
        warnings = _dedup(
            warnings + await self._stale_query_warnings(
                query_bearing_hits=query_bearing,
                memory_by_id=memory_by_id,
            )
        )
        return SearchResponse(
            results=hits,
            resolved_input_entities=[],
            warnings=warnings,
        )

    async def _live_canonical_set(self, *, datasource: str | None, failures: DocumentLoadFailures) -> set[str]:
        """The canonical ids of the live datasources, datasets and their members, and documents (scoped to
        ``datasource`` when given)."""
        canonicals: set[str] = set()
        canonicals.update(
            await self._collect_datasource_canonicals(datasource=datasource)
        )
        canonicals.update(
            await self._collect_dataset_subtree_canonicals(
                datasource=datasource, failures=failures,
            )
        )
        canonicals.update(pair.canonical_id for pair in await self._document_pairs(datasource))
        return canonicals

    async def _collect_datasource_canonicals(
        self, *, datasource: str | None,
    ) -> set:
        names = await self._storage.list_datasources()
        if datasource is not None:
            names = [d for d in names if d == datasource]
        return set(names)

    async def _collect_dataset_subtree_canonicals(
        self, *, datasource: str | None, failures: DocumentLoadFailures,
    ) -> set:
        out: set = {
            entity_reference(ds, name) for ds, name in await self._storage._list_all_dataset_identities()
            if datasource is None or ds == datasource
        }
        datasets = failures.skip(await self._storage.load_datasets(data_source=datasource))
        for ds_name in await self._collect_datasource_canonicals(datasource=datasource):
            datasets.extend(await self._storage.builtin_datasets(ds_name))
        for dataset in datasets:
            ds, name = dataset.data_source, dataset.name
            out.add(entity_reference(ds, name))
            for field in dataset.fields:
                out.add(entity_reference(ds, name, field.name))
            for metric in dataset.metrics:
                if metric.name is None:
                    continue
                out.add(entity_reference(ds, name, metric.name))
            for agg in dataset.aggregations:
                out.add(entity_reference(ds, name, agg.name))
        return out

    async def _stale_query_warnings(
        self,
        *,
        query_bearing_hits: list[SearchHit],
        memory_by_id: dict[str, Memory],
    ) -> list[str]:
        """Warn per surfaced query-bearing hit whose attached query no longer resolves."""
        out: list[str] = []
        for hit in query_bearing_hits:
            mem = memory_by_id.get(hit.id)
            if mem is None or mem.query is None:
                continue
            try:
                await extract_entities_from_query(
                    query=mem.query, storage=self._storage,
                )
            except (EntityResolutionError, AmbiguousDatasetError) as exc:
                out.append(
                    f"example_query {_MEMORY_PREFIX}{hit.id}: attached "
                    f"query has stale references ({exc}); re-save to clean."
                )
        return out

    async def _stale_query_warnings_for_named_memory_refs(
        self,
        *,
        canonical_input_entities: list[str],
        all_memories: list[Memory],
        already_warned_ids: set[str],
    ) -> list[str]:
        """Stale-query warnings for named ``memory:<id>`` refs, even when the cap dropped the hit."""
        memories_by_id = {m.id: m for m in all_memories}
        out: list[str] = []
        for canonical in canonical_input_entities:
            if not canonical.startswith(_MEMORY_PREFIX):
                continue
            memory_id = canonical[len(_MEMORY_PREFIX):]
            if not memory_id or memory_id in already_warned_ids:
                continue
            mem = memories_by_id.get(memory_id)
            if mem is None or mem.query is None:
                continue
            try:
                await extract_entities_from_query(
                    query=mem.query, storage=self._storage,
                )
            except (EntityResolutionError, AmbiguousDatasetError) as exc:
                out.append(
                    f"example_query {_MEMORY_PREFIX}{memory_id}: attached "
                    f"query has stale references ({exc}); re-save to clean."
                )
        return out

    async def _document_pairs(self, datasource: str | None) -> list[RenderedEntity]:
        """Each stored document and model-scoped metric (of ``datasource`` when given), rendered."""
        out: list[RenderedEntity] = []
        documents = await self._storage.list_semantic_models(data_source=datasource)
        for ds in sorted({ds for ds, _ in documents}):
            for _, name in [d for d in documents if d[0] == ds]:
                try:
                    text = await self._storage.get_semantic_model_text(name, data_source=ds)
                    document = parse_document_text(text) if text else {}
                except (UnreadableDocumentError, OssieDocumentInvalidError):  # unloadable: indexed by name alone
                    document = {}
                document = document if isinstance(document, dict) else {}
                ai_context = document_ai_context(document)
                out.append(RenderedEntity(
                    canonical_id=entity_reference(ds, name), kind="semantic_model",
                    text=render_semantic_model_text(data_source=ds, name=name, document=document),
                    description=document_description(document), synonyms=ai_synonyms(ai_context),
                    instructions=ai_instructions(ai_context)))
            for metric in filter(listed, await self._storage.list_model_scoped_metrics(ds)):
                out.append(RenderedEntity(
                    canonical_id=entity_reference(ds, metric.name), kind="metric",
                    text=render_model_scoped_metric_text(metric=metric), description=metric.description,
                    synonyms=ai_synonyms(metric.ai_context), instructions=ai_instructions(metric.ai_context)))
        return out

    async def _collect_index_corpus(
        self,
        *,
        failures: DocumentLoadFailures,
        datasource: str | None = None,
    ) -> tuple[list[SlayerDataset], list[str], dict[str, str | None]]:
        """Return ``(datasets, datasources, {ds_name: description})`` for the corpus build."""
        datasources = await self._storage.list_datasources()
        if datasource is not None:
            datasources = [d for d in datasources if d == datasource]
        datasets = failures.skip(await self._storage.load_datasets(data_source=datasource))
        for ds_name in datasources:
            datasets.extend(await self._storage.builtin_datasets(ds_name))
        descriptions: dict[str, str | None] = {}
        for ds_name in datasources:
            cfg = await self._storage.get_datasource(ds_name)
            descriptions[ds_name] = cfg.description if cfg is not None else None
        return datasets, datasources, descriptions


async def handle_edit_refresh(
    *,
    engine: SlayerQueryEngine,
    storage: StorageBackend,
    data_source: str,
    dataset_name: str,
    changed_fields: set[str],
    dataset_level_change: bool,
) -> list[str]:
    """``edit_dataset`` refresh: re-sample changed fields (all on a dataset-level change), then re-embed; failures warn."""
    dataset = await storage.get_dataset(name=dataset_name, data_source=data_source)
    if dataset is None:
        return [f"dataset {dataset_name!r} not found in datasource {data_source!r}"]
    only = None if dataset_level_change else changed_fields
    warnings = await refresh_table_backed_dataset_sampled(
        dataset=dataset, engine=engine, storage=storage, only_fields=only,
    )
    # Reload so the embedding text matches the refreshed dataset's content_hash.
    reloaded = await storage.get_dataset(name=dataset_name, data_source=data_source)
    if reloaded is not None:
        warnings.extend(await SearchService(storage=storage).refresh_dataset_subtree(reloaded))
    return warnings


__all__ = [
    "LookupFound",
    "LookupHidden",
    "LookupMissing",
    "SearchHit",
    "SearchResponse",
    "SearchService",
    "handle_edit_refresh",
]
