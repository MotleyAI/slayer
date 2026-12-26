"""BM25 retriever: entity overlap between a search's entities and each memory's tags and links.

Stateless: no persistence, no write hooks. Every memory's live entities are joined by its ``memory:<self_id>`` ref, so
a named ``memory:<id>`` surfaces that memory at the top of the ranking.
"""

from __future__ import annotations


from slayer.memories.models import MEMORY_CANONICAL_PREFIX as _MEMORY_PREFIX
from slayer.memories.models import Memory
from slayer.memories.ranker import bm25_rank
from slayer.search.index import Corpus
from slayer.search.retriever import RetrievalResult, Retriever


def _live_entities(memories: list[Memory], *, valid_canonicals: set) -> list[list[str]]:
    """Each memory's entities filtered to ``valid_canonicals``, with its ``memory:<self_id>`` ref so a named
    ``memory:<id>`` surfaces that memory first."""
    out: list[list[str]] = []
    for m in memories:
        self_ref = f"{_MEMORY_PREFIX}{m.id}"
        out.append([self_ref, *(e for e in m.effective_entities if e in valid_canonicals and e != self_ref)])
    return out


class BM25Retriever(Retriever):
    """BM25 over memory entity tags. Contributes only to memory
    ranking — has nothing to say about entity documents."""

    name = "bm25"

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
        if not query_entities:
            return RetrievalResult()
        # ``valid_canonicals`` is always supplied; an empty set drops every stale entity. The self-ref always stays.
        ranked = bm25_rank(
            memories=all_memories, query_entities=query_entities,
            entities=_live_entities(all_memories, valid_canonicals=valid_canonicals),
        )
        memory_ranking = [mem.id for mem, _ in ranked]
        return RetrievalResult(
            memory_ranking=memory_ranking, ranking=[f"{_MEMORY_PREFIX}{i}" for i in memory_ranking],
        )
