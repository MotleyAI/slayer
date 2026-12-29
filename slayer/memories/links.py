"""A memory text's entity links resolved at save and stored as canonical ids."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.errors import AmbiguousDatasetError, MemoryLinkError
from slayer.core.markdown import MarkdownLink, markdown_links, section_anchors, split_anchor
from slayer.core.syntax import entity_segments
from slayer.core.vocabulary import deprecated_spelling
from slayer.help import HELP_PREFIX, HelpCatalog, current_anchor, default_catalog
from slayer.memories.models import MEMORY_CANONICAL_PREFIX, RewrittenLink
from slayer.memories.resolver import help_form, resolve_entity
from slayer.storage.base import StorageBackend


class CanonicalText(BaseModel):
    """A memory text with its entity links canonical, the rewrites made and the resolution warnings."""

    text: str
    rewritten: list[RewrittenLink] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


def _anchors_note(anchors: list[str]) -> str:
    return f"its anchors: {', '.join(anchors)}" if anchors else "it has no headings"


async def _resolved(target: str, *, link: str, storage: StorageBackend, catalog: HelpCatalog) -> tuple[str, list[str]]:
    """``target``'s one canonical id and the resolver's warnings; refused with a ``MemoryLinkError``."""
    try:
        result = await resolve_entity(target, storage=storage, help_catalog=catalog)
    except AmbiguousDatasetError as exc:
        candidates = ", ".join(f"{ds}.{exc.name}" for ds in sorted(exc.candidates))
        raise MemoryLinkError(link, f"ambiguous; candidates: {candidates}") from exc
    except ValueError as exc:
        raise MemoryLinkError(link, str(exc)) from exc
    if len(result.canonical_forms) != 1:
        raise MemoryLinkError(link, f"ambiguous; candidates: {', '.join(result.canonical_forms)}")
    return result.canonical_forms[0], list(result.warnings)


async def _target_anchors(canonical: str, *, memory_id: str | None, own: list[str], link: str,
                          storage: StorageBackend, catalog: HelpCatalog) -> list[str]:
    """The section anchors of the memory or help topic ``canonical``; refused for any other entity."""
    if canonical.startswith(HELP_PREFIX):
        return section_anchors(catalog.require(canonical).body)
    if canonical.startswith(MEMORY_CANONICAL_PREFIX):
        target_id = canonical[len(MEMORY_CANONICAL_PREFIX):]
        if target_id == memory_id:
            return own
        row = await storage.get_memory_row(target_id)
        return section_anchors(row.learning) if row is not None else []
    raise MemoryLinkError(link, "an anchor may follow only a memory or help-topic link")


class _LinkContext(BaseModel):
    """What resolving one memory text's links reads: the memory saved, its own anchors, the destinations its store
    withholds from the reader, the store and the help catalog."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    memory_id: str | None
    own: list[str]
    kept: frozenset[str]
    storage: StorageBackend
    catalog: HelpCatalog


def _help_anchor(target: str, *, canonical: str, anchor: str | None, catalog: HelpCatalog,
                 warnings: list[str]) -> str | None:
    """The anchor a help link to ``canonical`` keeps: none when redirected, a retired one as its replacement."""
    if anchor is None or catalog.redirected(help_form(target)):
        return None
    current = current_anchor(canonical, anchor)
    if current != anchor:
        note = deprecated_spelling(f"{canonical}#{anchor}", f"{canonical}#{current}").human_message()
        warnings.extend([note] if note not in warnings else [])
    return current


async def _stored_destination(link: MarkdownLink, *, ctx: _LinkContext, warnings: list[str]) -> str | None:
    """The canonical destination ``link`` is stored as; ``None`` when it stays as written."""
    if link.kind == "anchor":
        if link.value[1:] not in ctx.own:
            raise MemoryLinkError(link.destination, f"this memory has no section of that anchor; "
                                                    f"{_anchors_note(ctx.own)}")
        return None
    given = link.value
    target, anchor = split_anchor(given)
    if link.kind != "entity" or target in ctx.kept:
        return None
    canonical, found = await _resolved(target, link=link.destination, storage=ctx.storage, catalog=ctx.catalog)
    warnings.extend(w for w in found if w not in warnings)
    if canonical.startswith(HELP_PREFIX):
        anchor = _help_anchor(target, canonical=canonical, anchor=anchor, catalog=ctx.catalog, warnings=warnings)
    if anchor is not None:
        anchors = await _target_anchors(canonical, memory_id=ctx.memory_id, own=ctx.own, link=link.destination,
                                        storage=ctx.storage, catalog=ctx.catalog)
        if anchor not in anchors:
            raise MemoryLinkError(link.destination, f"'{canonical}' has no section '{anchor}'; "
                                                    f"{_anchors_note(anchors)}")
    stored = canonical if anchor is None else f"{canonical}#{anchor}"
    return stored if stored != given else None


async def canonical_text(text: str, *, memory_id: str | None, storage: StorageBackend,
                         help_catalog: HelpCatalog | None = None) -> CanonicalText:
    """``text`` with each entity link's destination replaced by its canonical id; a link that does not resolve, is
    ambiguous or names an unknown anchor is refused. A destination the store withholds from its reader is kept."""
    ctx = _LinkContext(memory_id=memory_id, own=section_anchors(text), storage=storage,
                       catalog=help_catalog or default_catalog(),
                       kept=await storage.withheld_link_destinations(memory_id) if memory_id is not None
                       else frozenset())
    out = CanonicalText(text=text)
    edits: list[tuple[MarkdownLink, str]] = []
    for link in markdown_links(text):
        stored = await _stored_destination(link, ctx=ctx, warnings=out.warnings)
        if stored is None:
            continue
        edits.append((link, stored))
        rewrite = RewrittenLink(given=link.destination, canonical=stored)
        if rewrite not in out.rewritten:
            out.rewritten.append(rewrite)
    for link, stored in sorted(edits, key=lambda e: e[0].start, reverse=True):
        out.text = out.text[:link.start] + stored + out.text[link.end:]
    return out


class LinkedEntity(BaseModel):
    """One entity a memory or help topic names: its kind and description when it is live, whether it is dangling
    (names no live entity) and whether it is written as a canonical id."""

    id: str
    kind: str | None = None
    description: str | None = None
    dangling: bool = False
    canonical: bool = True


def _anchored(text: str) -> dict[str, set[str]]:
    """Each entity-link target of ``text`` and the anchors its links name."""
    out: dict[str, set[str]] = {}
    for link in markdown_links(text):
        if link.kind == "entity":
            target, anchor = split_anchor(link.value)
            out.setdefault(target, set()).update([anchor] if anchor is not None else [])
    return out


async def _leaf_entity(canonical: str, *, storage: StorageBackend) -> LinkedEntity:
    """A ``<ds>[.<dataset>[.<leaf>]]`` id as found in ``storage``; never resolved, only looked up."""
    segments = entity_segments(canonical)
    if not segments or segments[0] not in await storage.list_datasources():
        return LinkedEntity(id=canonical, dangling=True, canonical=False)
    live = await storage.live_entity(canonical)
    if live is None:
        return LinkedEntity(id=canonical, dangling=True, canonical=len(segments) <= 3)
    return LinkedEntity(id=canonical, kind=live[0], description=live[1])


async def linked_entity(canonical: str, *, anchors: set[str], storage: StorageBackend,
                        catalog: HelpCatalog) -> LinkedEntity:
    """``canonical`` as it reads now: dangling when it names no live entity, or a section its target lacks."""
    if canonical.startswith(HELP_PREFIX):
        topic = catalog.get(canonical)
        if topic is not None and catalog.redirected(canonical):
            return LinkedEntity(id=topic.reference, kind="help", description=topic.description)
        if topic is None or not anchors <= set(section_anchors(topic.body)):
            return LinkedEntity(id=canonical, dangling=True)
        return LinkedEntity(id=canonical, kind="help", description=topic.description)
    if canonical.startswith(MEMORY_CANONICAL_PREFIX):
        row = await storage.get_memory_row(canonical[len(MEMORY_CANONICAL_PREFIX):])
        if row is None or not anchors <= set(section_anchors(row.learning)):
            return LinkedEntity(id=canonical, dangling=True)
        return LinkedEntity(id=canonical, kind="memory", description=row.description)
    return await _leaf_entity(canonical, storage=storage)


async def linked_entities(text: str, *, tags: list[str], storage: StorageBackend,
                          help_catalog: HelpCatalog | None = None) -> list[LinkedEntity]:
    """The entities ``text`` links, after ``tags``, each as it reads now."""
    catalog = help_catalog or default_catalog()
    targets = _anchored(text)
    out: list[LinkedEntity] = []
    for e in [*tags, *(t for t in targets if t not in tags)]:
        entity = await linked_entity(e, anchors=targets.get(e, set()), storage=storage, catalog=catalog) if e else None
        if entity is not None and entity.id not in {o.id for o in out}:
            out.append(entity)
    return out


__all__ = ["CanonicalText", "LinkedEntity", "canonical_text", "linked_entities", "linked_entity"]
