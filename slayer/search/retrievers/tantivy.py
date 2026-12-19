"""Tantivy retriever: the in-memory full-text channel.

The memory and the entity queries run one after the other inside one ``retrieve`` call, never concurrently against the
same in-memory index. Their kind filters do not score, so the two lists merge by score into the channel's one ranking.
The index is rebuilt per search by ``SearchService``.
"""

from __future__ import annotations


from slayer.memories.models import MEMORY_CANONICAL_PREFIX as _MEMORY_PREFIX
from slayer.memories.models import Memory
from slayer.search.index import LEXICAL_FIELDS, SYNONYM_BOOST, Corpus, IndexHit, search_index
from slayer.search.retriever import RetrievalResult, Retriever


def _count_corpus_kinds(corpus: Corpus) -> tuple[int, int]:
    """``(memory_count, entity_count)``: each kind-filtered query's limit, so no ranking is truncated."""
    memory_count = sum(1 for kind in corpus.canonical_to_kind.values() if kind == "memory")
    return memory_count, len(corpus.canonical_to_kind) - memory_count


class TantivyRetriever(Retriever):
    """Full-text ranking over memories and entities; fills ``text_by_id`` from the memory hits."""

    name = "tantivy"

    async def retrieve(
        self,
        *,
        query_entities: list[str],
        question: str | None,
        all_memories: list[Memory],
        valid_canonicals: set,
        corpus: Corpus | None,
        datasource: str | None,
    ) -> RetrievalResult:
        if corpus is None or not question or not question.strip():
            return RetrievalResult()

        memory_count, entity_count = _count_corpus_kinds(corpus)
        lexical = {"index": corpus.index, "question": question, "fields": LEXICAL_FIELDS,
                   "field_boosts": {"synonyms": SYNONYM_BOOST}}
        memory_hits = [h for h in (search_index(**lexical, limit=memory_count, kind_filter="memory")
                                   if memory_count > 0 else []) if h.memory_id is not None]
        entity_hits = search_index(**lexical, limit=entity_count, exclude_kind="memory") if entity_count > 0 else []

        def key(hit: IndexHit) -> str:
            return f"{_MEMORY_PREFIX}{hit.memory_id}" if hit.memory_id is not None else hit.id

        # Stable: an entity precedes a memory of equal score.
        merged = sorted([*entity_hits, *memory_hits], key=lambda h: -h.score)
        return RetrievalResult(
            memory_ranking=[h.memory_id for h in memory_hits if h.memory_id is not None],
            text_by_id={h.memory_id: h.text for h in memory_hits if h.memory_id is not None},
            entity_ranking=[h.id for h in entity_hits],
            ranking=[key(h) for h in merged],
        )
