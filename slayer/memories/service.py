"""Service layer for the Memory write-side tools.

Sits between the storage backend and the surface layers (MCP, REST,
CLI, Python client). Responsibilities:

* Validate tool-level input (empty learning, empty entity list,
  non-numeric ids).
* Dispatch on the polymorphic ``linked_entities`` arg — ``list[str]``
  triggers strict per-token resolution; ``SlayerQuery`` / ``dict``
  triggers query-walk extraction (warnings are non-fatal, the query is
  persisted on the memory); a SLayer SQL statement is stored as its query
  and its text.
* Compose the typed response objects — surface layers serialise these.

Memory retrieval lives in :mod:`slayer.search.service`.

Errors raise typed exceptions (``ValueError``, ``EntityResolutionError``,
``MemoryNotFoundError``, ``AmbiguousDatasetError``) — the MCP / REST / CLI
wrappers catch and format them per their convention.
"""

from __future__ import annotations

from slayer.core.errors import UnstorableStatementError
from slayer.core.markdown import link_targets
from slayer.core.query import SlayerQuery, broadcast_deprecations
from slayer.help import HelpCatalog
from slayer.memories.links import canonical_text
from slayer.memories.models import (
    ForgetMemoryResponse,
    SaveMemoryResponse,
    _validate_memory_id_charset,
)
from slayer.memories.resolver import (
    extract_entities_from_query,
    resolve_entity,
)
from slayer.engine.slayer_sql import StatementQueries, StoredStatement, memory_query
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend


QueryInput = SlayerQuery | dict
LinkedEntities = list[str] | SlayerQuery | dict | str


def _coerce_query(query: QueryInput) -> SlayerQuery:
    """Normalise an inline-query arg into a ``SlayerQuery`` instance.

    Strings (run-by-name) are intentionally rejected: the new surface
    only takes either an entity list (each item resolved strictly) or a
    full query body. A bare dataset name carries no entities to extract,
    so the previous string-coercion pathway has no useful behaviour
    here.
    """
    if isinstance(query, SlayerQuery):
        return query
    if isinstance(query, dict):
        return SlayerQuery.model_validate(query)
    raise ValueError(
        f"Expected a SlayerQuery or dict; got {type(query).__name__}."
    )


def _coerce_memory_id(identifier: int | str) -> str:
    """Accept native ``str`` (canonical form) or legacy
    ``int`` (back-compat: stringify decimally). Validates the result
    through :func:`_validate_memory_id_charset` so the surface layer
    sees the same error on bad input regardless of input shape."""
    if isinstance(identifier, bool):
        raise ValueError(
            f"memory id must be str or int; got bool {identifier!r}."
        )
    if isinstance(identifier, int):
        value = str(identifier)
    elif isinstance(identifier, str):
        value = identifier
    else:
        raise ValueError(
            f"memory id must be str or int; "
            f"got {type(identifier).__name__}."
        )
    _validate_memory_id_charset(value)
    return value


def _dedup(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for x in items:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


class MemoryService:
    """Orchestrates entity resolution + storage CRUD for the
    Memory write-side tools (``save_memory`` / ``forget_memory``).
    Retrieval is handled by :class:`slayer.search.service.SearchService`."""

    def __init__(self, storage: StorageBackend, *, help_catalog: HelpCatalog | None = None,
                 statement_queries: StatementQueries | None = None) -> None:
        """``statement_queries`` reads a SLayer SQL statement given as ``linked_entities``."""
        self._storage = storage
        self._help_catalog = help_catalog
        self._statement_queries = statement_queries

    async def _resolve_listed(self, references: list, *, canonical: list[str], warnings: list[str]) -> None:
        """Each of ``references`` resolved strictly, its canonical forms and warnings appended."""
        for raw in references:
            if not isinstance(raw, str):
                raise ValueError(f"linked_entities list items must be strings; got {type(raw).__name__}.")
            result = await resolve_entity(raw, storage=self._storage, help_catalog=self._help_catalog)
            canonical.extend(result.canonical_forms)
            warnings.extend(result.warnings)

    async def _one_query(self, statement: str) -> StoredStatement:
        """``statement`` as stored, when it converts to one JSON query; anything else is refused, nothing stored."""
        if self._statement_queries is None:
            raise ValueError("this surface takes no SLayer SQL statement as linked_entities; pass a query object.")
        stored = await self._statement_queries(statement)
        entries = stored.queries
        if len(entries) == 1 and "operation" not in entries[0]:
            return stored
        shape = "a set query (UNION, INTERSECT or EXCEPT)" if any("operation" in e for e in entries) \
            else f"{len(entries)} stages"
        raise UnstorableStatementError(reason=(
            f"a memory holds one query, and this statement converts to {shape}; save one SELECT without CTEs. "
            "The statement can still be run as it is"))

    # ---- save_memory ---------------------------------------------------

    async def save_memory(
        self,
        *,
        learning: str,
        linked_entities: LinkedEntities | None = None,
        id: str | None = None,  # noqa: A002 — public kwarg
        description: str | None = None,
    ) -> SaveMemoryResponse:
        """``linked_entities`` may be omitted when ``learning`` links an entity; each link is stored canonical."""
        if not learning or not learning.strip():
            raise ValueError("learning text must be a non-empty string.")
        if id is not None:
            _validate_memory_id_charset(id)

        canonical: list[str] = []
        warnings: list[str] = []
        attached_query: SlayerQuery | None = None
        statement: str | None = None

        if isinstance(linked_entities, str):
            stored = await self._one_query(linked_entities)
            linked_entities, statement = stored.queries[0], stored.text
        linked = await canonical_text(learning, memory_id=id, storage=self._storage, help_catalog=self._help_catalog)
        if linked_entities is None or isinstance(linked_entities, list):
            if not linked_entities and not link_targets(linked.text):
                raise ValueError(
                    "linked_entities must be a non-empty list of entity "
                    "references (or a SlayerQuery / dict), unless the learning links an entity."
                )
            await self._resolve_listed(linked_entities or [], canonical=canonical, warnings=warnings)
        else:
            conversions: list = []
            query = await memory_query(self._storage, _coerce_query(linked_entities), deprecations_out=conversions)
            warnings.extend(p.human_message() for p in conversions)
            extraction = await extract_entities_from_query(query, storage=self._storage)
            canonical.extend(extraction.canonical_forms)
            warnings.extend(p.human_message() for p in [*query.deprecated_inputs, *broadcast_deprecations([query])])
            attached_query = query
            warnings.extend(extraction.warnings)

        canonical = _dedup(canonical)
        warnings = _dedup(warnings + linked.warnings)
        memory = await self._storage.save_memory(
            learning=linked.text,
            entities=canonical,
            query=attached_query,
            id=id,
            description=description,
            query_statement=statement if attached_query is not None else None,
        )
        # Every registered retriever reacts; SearchService returns their failures as prefixed warnings.
        embed_warnings = await SearchService(
            storage=self._storage,
            help_catalog=self._help_catalog,
        ).upsert_memory(memory)
        warnings = _dedup(warnings + embed_warnings)
        return SaveMemoryResponse(
            memory_id=memory.id,
            resolved_entities=memory.effective_entities,
            rewritten_links=linked.rewritten,
            warnings=warnings,
        )

    # ---- forget_memory -------------------------------------------------

    async def forget_memory(
        self, *, identifier: int | str
    ) -> ForgetMemoryResponse:
        memory_id = _coerce_memory_id(identifier)
        await self._storage.delete_memory(memory_id)
        return ForgetMemoryResponse(deleted_id=memory_id)


def _format_friendly_error(exc: Exception) -> str:
    """Render a typed error for surface layers as a single-line string.

    Matches the existing convention in ``slayer/mcp/server.py`` of never
    raising back to the agent — the response text carries the message.
    """
    return f"Error: {type(exc).__name__}: {exc}"


__all__ = [
    "LinkedEntities",
    "MemoryService",
    "QueryInput",
    "_format_friendly_error",
]
