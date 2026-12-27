"""Persisted Pydantic models for the unified Memory entity.

A ``Memory`` carries a free-form ``learning`` text, the canonical
entities it is indexed under, and an optional ``query`` (a fully-
materialised ``SlayerQuery``). An ``inspect`` lists, under Learnings, the
memories whose explicit entities name the inspected entity.

Ids are non-empty strings. The default ``id=""`` is the
"unassigned" sentinel the storage layer recognises (it allocates a
monotonic int-shaped id then). Auto-allocation only counts pure-digit,
no-leading-zero ids when picking the next value, so ``"001"`` and
``"42abc"`` do not pollute the max-int walk. User-supplied ids share
the namespace and may collide intentionally → upsert.

Forbidden charset on ``id``: ``:``, ``/``, ``?``, ``#``, whitespace,
ASCII control. Bare-name resolution never resolves to a memory — refs
must use the ``memory:<id>`` prefix.
"""

from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field, ModelWrapValidatorHandler, PrivateAttr, field_validator, model_validator

from slayer.core.markdown import link_targets
from slayer.core.query import SlayerQuery
from slayer.storage.migrations import CURRENT_VERSIONS, migrate as _migrate_schema, migrating_document


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ``\`` is forbidden too so a memory id is a safe single path
# segment on every platform (YAMLStorage writes ``memories/<id>.md``).
_FORBIDDEN_ID_CHARS = (":", "/", "?", "#", "\\")

#: Canonical-id prefix for cross-memory references (`memory:<id>`).
#: Re-exported from this module so the resolver, search service, and
#: ingestion cleanup all share one definition (Sonar S1192).
MEMORY_CANONICAL_PREFIX = "memory:"


def _validate_memory_id_charset(value: str) -> None:
    """Reject the forbidden charset on a memory id.

    Called from both ``Memory.id`` validation (model layer) and
    ``resolve_entity("memory:<id>")`` (resolver layer) so the rule
    has exactly one definition.
    """
    if not isinstance(value, str):
        raise ValueError(
            f"memory id must be a string; got {type(value).__name__}."
        )
    if not value:
        raise ValueError("memory id must be non-empty.")
    for ch in _FORBIDDEN_ID_CHARS:
        if ch in value:
            raise ValueError(
                f"memory id {value!r}: forbidden character {ch!r}."
            )
    for ch in value:
        if ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F:
            raise ValueError(
                f"memory id {value!r}: whitespace and ASCII control "
                "characters are not allowed."
            )


def is_valid_memory_id(value: str) -> bool:
    """Return ``True`` iff ``value`` would pass ``_validate_memory_id_charset``."""
    try:
        _validate_memory_id_charset(value)
    except ValueError:
        return False
    return True


#: Hard cap on Memory.description length. The compact-mode
#: first-paragraph fallback of learning shares the same cap so the two
#: code paths never disagree on payload size.
MEMORY_DESCRIPTION_MAX_CHARS = 500


class Memory(BaseModel):
    """A single agent memory: a note plus its canonical entity tags,
    optionally bundled with a ``SlayerQuery`` example."""

    version: int = CURRENT_VERSIONS["Memory"]
    id: str = ""
    learning: str
    description: str | None = None
    entities: list[str] = Field(default_factory=list)
    query: SlayerQuery | None = None
    #: The SLayer SQL statement ``query`` was saved from, as written.
    query_statement: str | None = None
    created_at: datetime = Field(default_factory=_utcnow)
    # Runtime-only: link destinations the access view withholds from its reader; they read as dangling.
    _withheld_links: frozenset[str] = PrivateAttr(default_factory=frozenset)
    _query_withheld: bool = PrivateAttr(default=False)

    @model_validator(mode="wrap")
    @classmethod
    def _name_nested_migrations(cls, data: Any, handler: ModelWrapValidatorHandler["Memory"]) -> "Memory":
        is_dict = isinstance(data, dict)
        memory_id = data.get("id") if is_dict else None
        with migrating_document(None if memory_id is None else str(memory_id), stored=is_dict and "version" in data):
            return handler(data)

    @model_validator(mode="before")
    @classmethod
    def _apply_schema_migrations(cls, data: Any) -> Any:
        return _migrate_schema(entity="Memory", data=data)

    @field_validator("id", mode="before")
    @classmethod
    def _coerce_id(cls, value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, bool):
            raise ValueError(
                f"memory id must be a string; got bool {value!r}."
            )
        if isinstance(value, int):
            return str(value)
        return value

    @field_validator("id")
    @classmethod
    def _check_id_charset(cls, value: str) -> str:
        if value == "":
            return value
        _validate_memory_id_charset(value)
        return value

    @field_validator("learning")
    @classmethod
    def _check_learning_non_whitespace(cls, value: str) -> str:
        """Reject whitespace-only learning so direct construction never persists an unusable memory."""
        if not value.strip():
            raise ValueError("learning must be a non-empty string.")
        return value

    @model_validator(mode="after")
    def _statement_has_its_query(self) -> "Memory":
        if self.query_statement is not None and self.query is None:
            raise ValueError("query_statement is the statement query was saved from; a memory without a query holds none.")
        return self

    @field_validator("description", mode="before")
    @classmethod
    def _normalise_description(cls, value: Any) -> Any:
        """Coerce an empty / whitespace-only ``description`` to ``None``, so compact mode previews ``learning``."""
        if value is None:
            return None
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("description")
    @classmethod
    def _check_description_length(cls, value: str | None) -> str | None:
        """Hard cap so a single memory hit never balloons the search payload."""
        if value is not None and len(value) > MEMORY_DESCRIPTION_MAX_CHARS:
            raise ValueError(
                f"description must be <= {MEMORY_DESCRIPTION_MAX_CHARS} "
                f"chars; got {len(value)}."
            )
        return value

    @property
    def link_entities(self) -> list[str]:
        """The entity-link destinations of ``learning``, without anchors, in text order; none withheld from the
        reader."""
        return self.visible_links(self.learning)

    def visible_links(self, text: str) -> list[str]:
        """The entity-link destinations of ``text`` (a part of ``learning``), without anchors; none withheld."""
        return [t for t in link_targets(text) if t not in self._withheld_links]

    @property
    def explicit_tags(self) -> list[str]:
        """The tags the memory names explicitly: all of them, unless they were extracted from its query."""
        return [] if self.query is not None or self._query_withheld else self.entities

    @property
    def explicit_entities(self) -> list[str]:
        """The explicit tags, then the link destinations not already among them."""
        tags = self.explicit_tags
        return [*tags, *(e for e in self.link_entities if e not in tags)]

    def withholding(self, links: frozenset[str], *, query: bool = False) -> "Memory":
        """A copy whose ``links`` read as dangling: not among its entities; with ``query``, without its query, its tags
        still read as extracted from it."""
        out = self.model_copy(deep=True, update={"query": None, "query_statement": None} if query else None)
        out._withheld_links = links
        out._query_withheld = query or self._query_withheld
        return out

    @property
    def effective_entities(self) -> list[str]:
        """The memory's entities: its tags, then its link destinations not already tagged."""
        return [*self.entities, *(e for e in self.link_entities if e not in self.entities)]


# ---------------------------------------------------------------------------
# Tool / endpoint response models
# ---------------------------------------------------------------------------


class RewrittenLink(BaseModel):
    """A link destination ``save_memory`` stored as its canonical id."""

    given: str
    canonical: str


class SaveMemoryResponse(BaseModel):
    memory_id: str
    resolved_entities: list[str]
    rewritten_links: list[RewrittenLink] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class ForgetMemoryResponse(BaseModel):
    deleted_id: str
