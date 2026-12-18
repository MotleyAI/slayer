"""Conceptual help, seeded as predefined memories (``help.intro`` …) from
``help_content/NN_name.md`` (``NN_`` fixes teaching order, stripped for the
topic key) and read via ``inspect(entity_type="memory")`` / ``search``.
Seeding is idempotent (upsert, skip-if-unchanged) and seeds no entities, so
help never surfaces in a dataset's Learnings section."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Hashable, Mapping, Sequence
from datetime import datetime, timezone
from importlib.resources import files

from pydantic import BaseModel

from slayer.core.errors import MemoryNotFoundError, StoredDocumentLoadError
from slayer.memories.models import Memory
from slayer.search.service import SearchService
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import Loaded

_CONTENT_SUBDIR = "help_content"
HELP_ID_PREFIX = "help."

#: Authored one-line previews (<=500 chars) surfaced by search(compact=True)
#: and inspect(compact=True). Keyed by the topic key (``NN_`` prefix stripped).
_DESCRIPTIONS: dict[str, str] = {
    "intro": "Start here: what {{product}} is, the judgment calls queries require, and the deep-dive topics.",
    "datasets": "Read before creating or editing a dataset: fields, saved metrics, custom aggregations, semantic models and model-scoped metrics, relationships, filters, query-backed datasets, result keys.",
    "workflow": "Read before building a non-trivial query: method, filter literals, verifying a result, error decoder, connecting databases.",
    "aggregations": "Read when a metric needs an aggregation beyond sum/count, partition_by, a trailing window, nesting, or empty-input semantics.",
    "transforms": "Read when a metric needs a running total, period-over-period change, time shift, lag/lead, ranking, or a streak.",
    "time": "Read when a query filters or buckets by time: time-point forms, date_range and look-back, running totals from the start.",
    "relationships": "Read when a query uses another dataset's fields: dotted paths, choosing the root, joined aggregates, broadcast vs associate, anti-joins.",
    "queries": "Read when one query object is not enough: query shapes, stages and their column names, raw rows, variables, debugging.",
    "sql": "Read before passing a SLayer SQL statement as `sql`: when to prefer it, {name} variables and $N / ? parameters, typed parameter values, conformance, DESCRIBE, the row cap.",
}

#: Former built-in topic ids. Seeding deletes them from warm stores so retired
#: bodies stop being served; host-namespaced ids are never touched.
RETIRED_HELP_IDS: tuple[str, ...] = (
    "help.formulas",
    "help.filters",
    "help.extending",
    "help.models",
    "help.joins",
)
#: Retired help topics and the topics that replaced them.
RENAMED_HELP_IDS: dict[str, str] = {"help.models": "help.datasets", "help.joins": "help.relationships"}


class HelpTopic(BaseModel):
    """One seeded help memory: a fixed id, the migrated topic body, and an
    authored one-line preview."""

    id: str
    learning: str
    description: str


def _strip_numeric_prefix(stem: str) -> str:
    """``"01_queries"`` -> ``"queries"``; leave other stems unchanged."""
    if len(stem) >= 3 and stem[0].isdigit() and stem[1].isdigit() and stem[2] == "_":
        return stem[3:]
    return stem


#: Host-substitutable tokens. ``{{name}}`` syntax — NOT str.format/Template,
#: because the content is full of single-brace JSON examples.
DEFAULT_HELP_CONTEXT: dict[str, str] = {
    "product": "SLayer",
}

_PLACEHOLDER_RE = re.compile(r"\{\{(\w+)\}\}")


def _render(text: str, context: Mapping[str, str]) -> str:
    """Substitute ``{{name}}`` tokens; an unknown token raises at load rather
    than shipping a typo to an agent."""
    def _sub(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in context:
            raise KeyError(
                f"help content references unknown placeholder '{{{{{key}}}}}'; "
                f"known tokens: {', '.join(sorted(context))}"
            )
        return context[key]

    return _PLACEHOLDER_RE.sub(_sub, text)


def load_help_topics(
    *, context: Mapping[str, str] | None = None,
) -> tuple[HelpTopic, ...]:
    """Built-in help topics in teaching order; ``context`` overrides
    :data:`DEFAULT_HELP_CONTEXT` (pair with :func:`merge_help_topics`)."""
    ctx = {**DEFAULT_HELP_CONTEXT, **(context or {})}
    # Not ``__package__``: it is Optional, and ``files`` accepts None only from 3.12.
    content_dir = files("slayer.memories") / _CONTENT_SUBDIR
    topics: list[HelpTopic] = []
    for entry in sorted(content_dir.iterdir(), key=lambda e: e.name):
        if not entry.name.endswith(".md"):
            continue
        key = _strip_numeric_prefix(entry.name[: -len(".md")])
        description = _DESCRIPTIONS.get(key)
        if description is None:
            raise ValueError(
                f"help topic {key!r} has no authored description in "
                f"_DESCRIPTIONS; add one."
            )
        topics.append(HelpTopic(
            id=f"{HELP_ID_PREFIX}{key}",
            learning=_render(entry.read_text(encoding="utf-8"), ctx),
            description=_render(description, ctx),
        ))
    return tuple(topics)


def merge_help_topics(
    base: Sequence[HelpTopic],
    *,
    override: Mapping[str, HelpTopic] | None = None,
    extra: Sequence[HelpTopic] = (),
) -> tuple[HelpTopic, ...]:
    """Compose a host's topic set: ``override`` replaces by id (teaching order
    kept; unknown id raises — the built-in was renamed/removed upstream);
    ``extra`` appends host topics (namespace them, e.g. ``help.motley.x``)."""
    override = dict(override or {})
    unknown = sorted(set(override) - {topic.id for topic in base})
    if unknown:
        raise ValueError(
            f"override targets no built-in help topic: {', '.join(unknown)}. "
            f"Known ids: {', '.join(topic.id for topic in base)}."
        )
    # A key/id mismatch would silently drop the topic the override targets.
    mismatched = sorted(
        f"{key} -> {topic.id}" for key, topic in override.items() if topic.id != key
    )
    if mismatched:
        raise ValueError(
            f"override topic id must equal its key: {', '.join(mismatched)}."
        )
    merged = [override.get(topic.id, topic) for topic in base]
    merged.extend(extra)
    # Duplicate ids seed last-write-wins, losing a body silently.
    duplicates = sorted(
        topic_id
        for topic_id, count in Counter(topic.id for topic in merged).items()
        if count > 1
    )
    if duplicates:
        raise ValueError(
            f"duplicate help topic ids after merge: {', '.join(duplicates)}. "
            f"Namespace host-specific topics (e.g. 'help.motley.x')."
        )
    return tuple(merged)


def _load_topics() -> tuple[HelpTopic, ...]:
    """Back-compat alias for :func:`load_help_topics` with default context."""
    return load_help_topics()


HELP_TOPICS: tuple[HelpTopic, ...] = load_help_topics()


class BundledHelpStorage(AccessFilteredStorage):
    """``backend`` read with the bundled help topics in place of its stored ones and no retired topic; nothing is
    seeded."""

    _serves_bundled_help = True

    def __init__(self, backend: StorageBackend, *, topics: Sequence[HelpTopic] | None = None) -> None:
        super().__init__(backend, tags=(), bypass=True)
        self._topics = {t.id: t for t in (HELP_TOPICS if topics is None else topics)}
        self._shadowed = set(self._topics) | set(RETIRED_HELP_IDS)
        self._bundled_at = datetime.now(timezone.utc)

    def _bundled(self, topic: HelpTopic, *, stored: Memory | None) -> Memory:
        created_at = stored.created_at if stored is not None else self._bundled_at
        return Memory(id=topic.id, learning=topic.learning, description=topic.description, entities=[],
                      created_at=created_at)

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        topic = self._topics.get(memory_id)
        if topic is not None:
            try:
                stored = await self._inner._get_memory_row(memory_id)
            except StoredDocumentLoadError:  # shadowed: only its timestamp would be used
                stored = None
            return self._bundled(topic, stored=stored)
        if memory_id in self._shadowed:
            return None
        return await self._inner._get_memory_row(memory_id)

    async def _list_memories_rows(self, *, entities: list[str] | None) -> Loaded[Memory]:
        rows, errors = await self._inner._list_memories_rows(entities=entities)
        kept = [m for m in rows if m.id not in self._shadowed]
        failed = [e for e in errors if e.name not in self._shadowed]
        if entities is not None:  # help topics link no entity
            return kept, failed
        stored = {m.id: m for m in rows if m.id in self._topics}
        bundled = [self._bundled(t, stored=stored.get(t.id)) for t in self._topics.values()]
        return sorted([*kept, *bundled], key=lambda m: (m.created_at, m.id)), failed

    async def _memory_ids(self) -> list[str]:
        return [i for i in await self._inner._memory_ids() if i not in self._shadowed] + list(self._topics)

    async def cache_identity(self) -> Hashable:
        return (await self._inner.cache_identity(), "bundled-help")


def with_bundled_help(storage: StorageBackend) -> StorageBackend:
    """``storage`` reading the bundled help topics, unless it already does."""
    return storage if getattr(storage, "_serves_bundled_help", False) else BundledHelpStorage(storage)


async def seed_help_memories(
    storage: StorageBackend, *, topics: Sequence[HelpTopic] | None = None,
) -> int:
    """Idempotently seed the help topics; returns rows actually written (0 on
    a warm, unchanged store). :data:`RETIRED_HELP_IDS` rows are deleted first;
    unchanged rows are skipped (no write, no embedding refresh); written rows
    fan out to ``SearchService.upsert_memory`` (storage never embeds)."""
    for stale_id in RETIRED_HELP_IDS:
        try:
            await storage.delete_memory(stale_id)
        except MemoryNotFoundError:
            pass
    written = 0
    for topic in (HELP_TOPICS if topics is None else topics):
        existing = await storage.get_memory_row(topic.id)
        if (
            existing is not None
            and existing.learning == topic.learning
            and existing.description == topic.description
            # Invariant metadata must hold too, else a tagged row keeps polluting Learnings.
            and existing.entities == []
            and existing.query is None
        ):
            continue
        memory = await storage.save_memory(
            id=topic.id,
            learning=topic.learning,
            description=topic.description,
            entities=[],
        )
        await SearchService(storage=storage).upsert_memory(memory)
        written += 1
    return written
