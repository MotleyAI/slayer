"""Retriever ABC + shared result type for SLayer's pluggable search
facade.

A ``Retriever`` is one ranking channel. The orchestrator (see
:class:`slayer.search.service.SearchService`) holds a list of them,
calls each one's :meth:`Retriever.retrieve` in parallel, and fuses the
returned rankings via RRF. Concrete retrievers also own their own
persistence — write-side hooks (``upsert_memory``,
``refresh_dataset_subtree``, ``refresh_datasource``, plus the three
``delete_*`` futures) default to no-op on the ABC; the embedding
retriever overrides the create/refresh ones to maintain its sidecar
table. The ``delete_*`` hooks default to no-op for every shipping
retriever this PR — :class:`StorageBackend` owns embedding-row cascade
transactionally with the dataset/datasource/memory row delete; the
hooks live on the ABC so future persistent retrievers (e.g.
persistent tantivy) can override them without an ABC change.

Returning ``memory_ranking`` + ``entity_ranking`` from a SINGLE
``retrieve`` call (rather than splitting them across two methods) lets
retrievers that share expensive setup across the two partitions —
litellm embed, dim-check, tantivy index handle — do that setup once
per search call. The orchestrator gathers across retrievers but never
within one.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from collections.abc import Sequence

from pydantic import BaseModel, Field

from slayer.core.models import SlayerDataset
from slayer.memories.models import Memory
from slayer.ontology.use import Annotations
from slayer.search.index import Corpus


class RetrievalResult(BaseModel):
    """Combined memory + entity ranking produced by ONE retrieve call.

    * ``memory_ranking`` — memory ids best-first.
    * ``text_by_id`` — recovered hit text keyed by memory id, only
      populated by retrievers that rendered text for the hit
      (tantivy today). Lets :func:`_build_memory_hit` surface the
      tantivy hit text in ``MemoryHit.text`` instead of always
      falling back to ``Memory.learning``.
    * ``entity_ranking`` — canonical entity ids best-first
      (``"<ds>"`` / ``"<ds>.<dataset>"`` / ``"<ds>.<dataset>.<leaf>"``).
    * ``ranking`` — every document the channel scored, best-first, memories as
      ``memory:<id>``; empty when the channel ranks kinds apart only.
    * ``warnings`` — per-call warnings the orchestrator should
      surface to the caller (e.g. "embedding channel skipped:
      query embedding failed").
    """

    memory_ranking: list[str] = Field(default_factory=list)
    text_by_id: dict[str, str] = Field(default_factory=dict)
    entity_ranking: list[str] = Field(default_factory=list)
    ranking: list[str] = Field(default_factory=list)
    #: The best-scoring section of each ranked memory (``memory:<id>``) or help topic, by its reference.
    section_by_id: dict[str, str] = Field(default_factory=dict)
    warnings: list[str] = Field(default_factory=list)


class Retriever(ABC):
    """One ranking channel. Subclasses set ``name`` and implement
    :meth:`retrieve`; they may override any of the write-side hooks
    to maintain their own persistence."""

    name: str = ""

    @abstractmethod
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
        """Return the channel's memory + entity rankings (plus any
        per-call warnings). Empty rankings indicate "channel inactive
        for this input"; the orchestrator skips empty channels in the
        RRF fusion."""

    # ------------------------------------------------------------------
    # Create / refresh hooks — default no-op
    # ------------------------------------------------------------------

    async def upsert_memory(self, memory: Memory) -> list[str]:  # NOSONAR(S7503) — async signature required by Retriever ABC; subclasses override with truly-async hooks
        return []

    async def refresh_dataset_subtree(self, dataset: SlayerDataset) -> list[str]:  # NOSONAR(S7503) — async signature required by Retriever ABC; subclasses override with truly-async hooks
        return []

    async def refresh_concepts(self, datasets: list[SlayerDataset], *, concepts: Annotations | None) -> list[str]:
        """Refresh ``datasets``' subtrees after their ontology ``concepts`` changed; by default each subtree."""
        out: list[str] = []
        for dataset in datasets:
            out += await self.refresh_dataset_subtree(dataset)
        return out

    async def refresh_datasource(  # NOSONAR(S7503) — async signature required by Retriever ABC; subclasses override with truly-async hooks
        self,
        *,
        name: str,
        datasets: list[SlayerDataset],
        description: str | None = None,
    ) -> list[str]:
        return []

    async def refresh_documents(  # NOSONAR(S7503) — async signature required by Retriever ABC; subclasses override with truly-async hooks
        self, documents: Sequence[tuple[str, str, str]],
    ) -> list[str]:
        """Refresh semantic models and model-scoped metrics, as ``(canonical, kind, text)``."""
        return []

    # ------------------------------------------------------------------
    # Delete hooks — default no-op
    #
    # All three shipping retrievers no-op these hooks this PR.
    # :class:`StorageBackend` owns embedding-row cascade transactionally
    # with the dataset / datasource / memory row delete. The hooks live
    # on the ABC so future persistent retrievers (persistent tantivy,
    # third-party vector DBs) can override them without an ABC change.
    # ------------------------------------------------------------------

    async def delete_memory(self, memory_id: str) -> None:  # NOSONAR(S7503) — async signature required by Retriever ABC; future persistent retrievers will override with truly-async hooks
        return None

    async def delete_dataset(  # NOSONAR(S7503) — async signature required by Retriever ABC; future persistent retrievers will override with truly-async hooks
        self, *, data_source: str, name: str,
    ) -> None:
        return None

    async def delete_datasource(self, name: str) -> None:  # NOSONAR(S7503) — async signature required by Retriever ABC; future persistent retrievers will override with truly-async hooks
        return None


__all__ = ["Retriever", "RetrievalResult"]
