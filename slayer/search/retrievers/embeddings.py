"""Embedding retriever — dense cosine over a sidecar embedding store.

Owns the litellm refresh pipeline (write side) and the cosine ranking
(read side). The read side runs ``fetch_corpus`` ONCE, ``embed_question``
ONCE, and the dim-check ONCE per :meth:`retrieve` call — both the memory
and entity rankings are produced from the same setup (Codex Finding 1).
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Sequence

from pydantic import BaseModel

from slayer.core.models import SlayerDataset
from slayer.embeddings import client as embedding_client
from slayer.embeddings.client import current_model, embed_batch
from slayer.embeddings.models import Embedding, EntityKind
from slayer.memories.models import MEMORY_CANONICAL_PREFIX as _MEMORY_PREFIX
from slayer.memories.models import Memory
from slayer.memories.resolver import canonical_id_rooted_at
from slayer.ontology.use import Annotations
from slayer.search.concepts import concept_annotations
from slayer.help import HELP_KIND
from slayer.search.help_embeddings import help_vectors
from slayer.search.index import Corpus
from slayer.search.render import (
    collect_dataset_entity_pairs,
    memory_section_documents,
    render_datasource_pair,
)
from slayer.search.retriever import RetrievalResult, Retriever
from slayer.storage.base import StorageBackend

try:  # the optional ``advanced_search`` extra
    import numpy as np

    from slayer.embeddings.ranker import normalise, normalise_matrix, top_k_cosine
except ImportError:
    np = None


_log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Canonical id helpers
# ---------------------------------------------------------------------------


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _memory_canonical_id(memory_id: str) -> str:
    return f"{_MEMORY_PREFIX}{memory_id}"


def _memory_id_from_canonical(canonical_id: str) -> str | None:
    """Parse a memory row's canonical id back into the str memory id.

    Returns ``None`` when the input is not exactly of the shape
    ``memory:<non-empty-id>`` — a corrupted / stale embedding row
    carrying ``foo:bar`` must not be mis-mapped to a memory hit."""
    if not canonical_id.startswith(_MEMORY_PREFIX):
        return None
    memory_id = canonical_id[len(_MEMORY_PREFIX):]
    return memory_id or None


# ---------------------------------------------------------------------------
# Read-side helpers
# ---------------------------------------------------------------------------


def _filter_embedding_corpus_by_datasource(
    rows: list[Embedding],
    *,
    datasource: str,
    eligible_memory_canonicals: set[str],
) -> list[Embedding]:
    """Narrow the embedding corpus to rows that survive a
    datasource filter. Memory rows must appear in
    ``eligible_memory_canonicals`` (already datasource-filtered
    upstream); entity rows must be rooted at ``datasource`` per the
    dotted-namespace rule."""
    return [
        r for r in rows
        if (
            (r.entity_kind == "memory"
                and r.canonical_id.partition("#")[0] in eligible_memory_canonicals)
            or (r.entity_kind != "memory"
                and canonical_id_rooted_at(
                    canonical_id=r.canonical_id, datasource=datasource,
                ))
        )
    ]


class _Vector(BaseModel):
    """One ranked document's vector: a stored embedding row, or a help topic's cached vector."""

    canonical_id: str
    kind: str
    embedding: list[float]


def _rank_embedding_kind(
    *, rows: list[_Vector], normalised_query, np, normalise_matrix, top_k_cosine,
) -> list[tuple[str, float]]:
    """Rank embedding rows by cosine similarity to the pre-normalised query vector: ``(canonical_id, score)`` in
    descending similarity order."""
    if not rows:
        return []
    matrix = np.array([r.embedding for r in rows], dtype=np.float32)
    pairs = top_k_cosine(
        query=normalised_query,
        matrix=normalise_matrix(matrix),
        k=len(rows),
    )
    return [(rows[idx].canonical_id, float(score)) for idx, score in pairs]


# ---------------------------------------------------------------------------
# Pending refresh unit (write side)
# ---------------------------------------------------------------------------


class _PendingRefresh:
    """One unit of work — rendered text needing an embedding."""

    __slots__ = ("canonical_id", "entity_kind", "text", "content_hash")

    canonical_id: str
    entity_kind: EntityKind
    text: str
    content_hash: str

    def __init__(
        self, *,
        canonical_id: str,
        entity_kind: EntityKind,
        text: str,
    ) -> None:
        self.canonical_id = canonical_id
        self.entity_kind = entity_kind
        self.text = text
        self.content_hash = _sha256(text)


# ---------------------------------------------------------------------------
# Retriever
# ---------------------------------------------------------------------------


class EmbeddingRetriever(Retriever):
    """Cosine-similarity retriever over a SQLite-sidecar embedding
    store, plus the refresh pipeline that keeps the sidecar in step
    with dataset / memory edits.

    The delete hooks intentionally default to ABC no-op:
    :class:`StorageBackend` cascade-deletes embedding rows
    transactionally with the dataset / datasource / memory row delete,
    so the retriever has nothing to do on delete this PR."""

    name = "embeddings"

    def __init__(
        self,
        *,
        storage: StorageBackend,
        model_name: str | None = None,
    ) -> None:
        self._storage = storage
        self._model_name = model_name or current_model()

    @property
    def model_name(self) -> str:
        return self._model_name

    # ------------------------------------------------------------------
    # Read side
    # ------------------------------------------------------------------

    async def fetch_corpus(self) -> list[Embedding]:
        """Return every embedding row under the active model name."""
        return await self._storage.list_embeddings(
            embedding_model_name=self._model_name,
        )

    async def embed_question(self, question: str) -> list[float] | None:
        """Embed a search query string. ``None`` when the channel is
        unavailable or the call fails."""
        return await embedding_client.embed_query(
            question, model=self._model_name,
        )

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
        """Run cosine over the embedding corpus, returning BOTH memory
        and entity rankings from a single ``fetch_corpus`` +
        ``embed_question`` + dim-check (Codex Finding 1).

        Skipped when ``question`` is blank or the ``advanced_search`` extra is
        unavailable, and skipped with a warning when:

        * the active model has no embedding rows in storage,
        * the query embedding call fails,
        * dim mismatch between query vec and corpus.
        """
        if corpus is None or not question or not question.strip():
            return RetrievalResult()
        if not await embedding_client.is_available_async():
            # Deployment configuration, not something the caller can act on:
            # log it for the operator rather than returning it as a warning.
            _log.warning(
                "embedding channel skipped: `advanced_search` extra not "
                "installed or no API key configured for the active "
                "embedding model."
            )
            return RetrievalResult()

        rows = await self.fetch_corpus()
        if datasource is not None:
            eligible_memory_canonicals = {
                f"{_MEMORY_PREFIX}{m.id}" for m in all_memories
            }
            rows = _filter_embedding_corpus_by_datasource(
                rows,
                datasource=datasource,
                eligible_memory_canonicals=eligible_memory_canonicals,
            )
        # Drop sidecar rows that don't correspond to anything in the live tantivy corpus; a memory's whole-memory row
        # stands for it until it is saved with sections.
        live_canonicals = corpus.canonical_to_kind.keys() | set(corpus.section_owner.values())
        vectors = [_Vector(canonical_id=r.canonical_id, kind=r.entity_kind, embedding=r.embedding)
                   for r in rows if r.canonical_id in live_canonicals]

        if np is None:
            # Same packaging gap as the is_available() check above, reached by
            # a different route: an operator concern, not a caller's.
            _log.warning(
                "embedding channel skipped: numpy not installed "
                "(reinstall with the `advanced_search` extra)."
            )
            return RetrievalResult()

        warnings: list[str] = []
        no_rows = (f"embedding channel skipped: no embedding rows for model {self._model_name!r}. Run `slayer ingest` "
                   f"to populate.")
        help_items = [(c, corpus.canonical_to_text[c]) for c, k in corpus.canonical_to_kind.items() if k == HELP_KIND]
        if not vectors and not help_items:
            return RetrievalResult(warnings=[no_rows])

        query_vec = await self.embed_question(question or "")
        if query_vec is None:
            return RetrievalResult(warnings=["embedding channel skipped: query embedding failed."])
        if help_items:
            # Help vectors are sized to the query, so a stale cached one is embedded again.
            found, warnings = await help_vectors(
                help_items, embedding_model=self._model_name, writable=self._storage.opened_read_only() is None,
                dimension=len(query_vec))
            vectors += [_Vector(canonical_id=c, kind=HELP_KIND, embedding=found[c]) for c, _ in help_items if c in found]
        if not vectors:
            return RetrievalResult(warnings=[*warnings, no_rows])
        if len(vectors[0].embedding) != len(query_vec):
            return RetrievalResult(warnings=[
                *warnings,
                f"embedding channel skipped: dim mismatch "
                f"(query={len(query_vec)}, corpus={len(vectors[0].embedding)}). "
                f"Re-run `slayer ingest` to refresh embeddings against "
                f"the current model.",
            ])

        normalised_query = normalise(query_vec)
        best = corpus.best_sections(_rank_embedding_kind(
            rows=vectors,
            normalised_query=normalised_query,
            np=np,
            normalise_matrix=normalise_matrix,
            top_k_cosine=top_k_cosine,
        ))
        ranked = [owner for owner, _, _ in best if not owner.startswith(_MEMORY_PREFIX)
                  or _memory_id_from_canonical(owner)]
        memory_ids = [_memory_id_from_canonical(c) for c in ranked]
        return RetrievalResult(
            memory_ranking=[m for m in memory_ids if m is not None],
            entity_ranking=[c for c in ranked if not c.startswith(_MEMORY_PREFIX)],
            ranking=ranked,
            section_by_id={owner: section for owner, section, _ in best if section in corpus.section_owner},
            warnings=warnings,
        )

    # ------------------------------------------------------------------
    # Write side — create / refresh hooks
    # ------------------------------------------------------------------

    async def upsert_memory(self, memory: Memory) -> list[str]:
        """Refresh the embedding for a single memory. Returns warning
        strings (empty on success or hash-skip). Stays silent on the
        write path when the channel is unavailable — that's "feature
        not configured", not a runtime failure (the search-side surface
        emits one user-visible warning into ``SearchResponse.warnings``
        on the next query)."""
        if not await embedding_client.is_available_async():
            return []
        pending = [_PendingRefresh(canonical_id=d.reference, entity_kind="memory", text=d.embedding)
                   for d in memory_section_documents(memory)]
        held = await self._storage.get_embeddings_under(canonical_id=_memory_canonical_id(memory.id),
                                                        embedding_model_name=self._model_name)
        stale = sorted(set(held) - {p.canonical_id for p in pending})
        return await self._apply_pending(pending, held=held, delete=stale)

    async def refresh_datasource(
        self,
        *,
        name: str,
        datasets: list[SlayerDataset],
        description: str | None = None,
    ) -> list[str]:
        """Refresh the embedding for one datasource doc.

        Routes through the unified :func:`render_datasource_pair` so the
        visibility filter is applied in exactly one place.

        ``description`` (DatasourceConfig.description) is
        woven into the rendered text so the embedding channel can match
        terms that live only in the description, in parity with the
        lexical channel.
        """
        if not await embedding_client.is_available_async():
            return []
        pair = render_datasource_pair(
            name=name, datasets=datasets, description=description,
        )
        pending = _PendingRefresh(
            canonical_id=pair.canonical_id,
            entity_kind="datasource",
            text=pair.text,
        )
        return await self._apply_pending([pending])

    async def refresh_documents(self, documents: Sequence[tuple[str, str, str]]) -> list[str]:
        """Refresh semantic models and model-scoped metrics, as ``(canonical, kind, text)``."""
        if not documents or not await embedding_client.is_available_async():
            return []
        return await self._apply_pending([
            _PendingRefresh(canonical_id=canonical, entity_kind=kind, text=text)  # type: ignore[arg-type]
            for canonical, kind, text in documents])

    async def refresh_dataset_subtree(self, dataset: SlayerDataset) -> list[str]:
        """Refresh the dataset doc + every visible field + named metrics
        + custom aggregations in a single batch call.

        Routes through the unified :func:`collect_model_entity_pairs` so
        the "what counts as an indexable entity" filter rules (hidden
        dataset -> empty; hidden field skipped; unnamed metric skipped)
        live in exactly one place.
        """
        if not await embedding_client.is_available_async():
            return []
        return await self.refresh_concepts(
            [dataset], concepts=await concept_annotations(self._storage, dataset.data_source))

    async def refresh_concepts(self, datasets: list[SlayerDataset], *, concepts: Annotations | None) -> list[str]:
        """Refresh ``datasets``' subtrees with their ontology ``concepts`` in one batch; unchanged text is skipped."""
        if not await embedding_client.is_available_async():
            return []
        pending: list[_PendingRefresh] = [
            _PendingRefresh(
                canonical_id=re.canonical_id,
                entity_kind=re.kind,  # type: ignore[arg-type]
                text=re.text,
            )
            for dataset in datasets
            for re in collect_dataset_entity_pairs(dataset=dataset, concepts=concepts)
        ]
        return await self._apply_pending(pending)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    async def _apply_pending(
        self, pending: list[_PendingRefresh], *, held: dict[str, Embedding] | None = None,
        delete: list[str] | None = None,
    ) -> list[str]:
        """Hash-skip, batch-embed, and persist; ``held`` are the rows already read for ``pending``, and ``delete`` the
        rows to drop in the same write. Returns warning strings.

        Two batched storage round-trips per call — one read for the hash-skip filter, one write.
        """
        if not pending and not delete:
            return []
        stale, fresh_count = await self._filter_stale(pending, held=held)
        if not stale and not delete:
            return []
        texts = [p.text for p in stale]
        vectors = await embed_batch(texts, model=self._model_name) if texts else []
        warnings: list[str] = []
        rows: list[Embedding] = []
        for p, vec in zip(stale, vectors):
            if vec is None:
                warnings.append(
                    f"embedding refresh failed for {p.canonical_id}; "
                    f"skipped (search will still find this entity via "
                    f"tantivy + BM25)."
                )
                continue
            rows.append(Embedding(
                canonical_id=p.canonical_id,
                embedding_model_name=self._model_name,
                entity_kind=p.entity_kind,
                content_hash=p.content_hash,
                embedding=vec,
            ))
        warnings.extend(await self._persist(rows, delete=delete or [], held=held or {},
                                            refreshed={p.canonical_id for p in stale}))
        _log.debug(
            "EmbeddingRetriever: refreshed=%d stale=%d total=%d warnings=%d",
            fresh_count, len(stale), len(pending), len(warnings),
        )
        return warnings

    async def _persist(self, rows: list[Embedding], *, delete: list[str], held: dict[str, Embedding],
                       refreshed: set[str]) -> list[str]:
        """Write ``rows``, dropping the ``delete`` rows in the same write with every other ``held`` row kept."""
        if delete:
            rows = [*(r for c, r in held.items() if c not in delete and c not in refreshed), *rows]
        if not rows and not delete:
            return []
        try:
            if delete:
                await self._storage.replace_embeddings(rows=rows, delete=delete)
            else:
                await self._storage.save_embeddings(rows)
        except Exception as exc:  # NOSONAR(S112) — best-effort persistence
            canonical_ids = ", ".join(r.canonical_id for r in rows)
            return [f"embedding batch persist failed for {len(rows)} row(s) [{canonical_ids}]: {exc}"]
        return []

    async def _filter_stale(
        self, pending: list[_PendingRefresh], *, held: dict[str, Embedding] | None = None,
    ) -> tuple[list[_PendingRefresh], int]:
        """Drop pending entries whose stored content_hash already
        matches. Returns ``(stale_entries, fresh_skipped_count)``.
        One batched ``get_embeddings_for_canonical_ids`` call unless ``held`` already holds the rows."""
        existing = held if held is not None else await self._storage.get_embeddings_for_canonical_ids(
            canonical_ids=[p.canonical_id for p in pending],
            embedding_model_name=self._model_name,
        )
        stale: list[_PendingRefresh] = []
        fresh = 0
        for p in pending:
            match = existing.get(p.canonical_id)
            if match is not None and match.content_hash == p.content_hash:
                fresh += 1
                continue
            stale.append(p)
        return stale, fresh
