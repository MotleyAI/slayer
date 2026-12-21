"""Deprecated forms of the help seeding entry points; help is served from ``slayer.help``'s catalog."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence

from pydantic import BaseModel

from slayer.core.deprecation import warn_deprecated
from slayer.help import DEFAULT_CONTEXT as _DEFAULT_CONTEXT
from slayer.help import HelpCatalog, builtin_catalog, set_default_catalog
from slayer.help import HelpTopic as _CatalogTopic
from slayer.storage.base import StorageBackend

_SEEDED_PREFIX = "help."
DEFAULT_HELP_CONTEXT: dict[str, str] = dict(_DEFAULT_CONTEXT)


class HelpTopic(BaseModel):
    """A help topic in the seeded shape: ``help.<topic>`` id, body as ``learning``."""

    id: str
    learning: str
    description: str


def load_help_topics(*, context: Mapping[str, str] | None = None) -> tuple[HelpTopic, ...]:
    """The built-in topics in the seeded shape; ``context`` overrides ``DEFAULT_HELP_CONTEXT``."""
    return tuple(HelpTopic(id=f"{_SEEDED_PREFIX}{t.id}", learning=t.body, description=t.description)
                 for t in builtin_catalog(context=context).topics)


def merge_help_topics(base: Sequence[HelpTopic], *, override: Mapping[str, HelpTopic] | None = None,
                      extra: Sequence[HelpTopic] = ()) -> tuple[HelpTopic, ...]:
    """``base`` with ``override`` replacing topics by id (order kept) and ``extra`` appended."""
    override = dict(override or {})
    unknown = sorted(set(override) - {t.id for t in base})
    if unknown:
        raise ValueError(f"override targets no built-in help topic: {', '.join(unknown)}. "
                         f"Known ids: {', '.join(t.id for t in base)}.")
    mismatched = sorted(f"{key} -> {t.id}" for key, t in override.items() if t.id != key)
    if mismatched:
        raise ValueError(f"override topic id must equal its key: {', '.join(mismatched)}.")
    merged = [*(override.get(t.id, t) for t in base), *extra]
    duplicates = sorted(i for i, n in Counter(t.id for t in merged).items() if n > 1)
    if duplicates:
        raise ValueError(f"duplicate help topic ids after merge: {', '.join(duplicates)}. "
                         f"Namespace host-specific topics (e.g. 'help.motley.x').")
    return tuple(merged)


HELP_TOPICS: tuple[HelpTopic, ...] = load_help_topics()


def with_bundled_help(storage: StorageBackend) -> StorageBackend:
    """``storage`` unchanged: every surface serves help from its catalog."""
    warn_deprecated("with_bundled_help is deprecated and will be removed in SLayer 3.0; every surface serves help "
                    "from its help catalog", removal="3.0")
    return storage


async def seed_help_memories(storage: StorageBackend, *, topics: Sequence[HelpTopic] | None = None) -> int:  # NOSONAR(S7503) — async signature kept for callers that await it
    """Write nothing; make ``topics`` the process default help catalog. Returns 0."""
    del storage
    warn_deprecated("seed_help_memories is deprecated and will be removed in SLayer 3.0; pass a help catalog "
                    "(help_catalog=) to create_mcp_server or create_app instead", removal="3.0")
    set_default_catalog(None if topics is None else HelpCatalog(topics=tuple(
        _CatalogTopic(id=t.id.removeprefix(_SEEDED_PREFIX), description=t.description, body=t.learning)
        for t in topics)))
    return 0
