"""The memories an ``inspect`` lists for the inspected entity, and their compact and full renders."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Sequence

from pydantic import BaseModel

from slayer.core.enums import McpFlavor
from slayer.core.markdown import markdown_sections, section_anchors
from slayer.core.models import SlayerDataset
from slayer.core.names import entity_reference
from slayer.core.query import SlayerQuery
from slayer.engine.slayer_sql import printed_on, printed_statement, statement_mismatch, statement_warning
from slayer.inspect.truncation import truncate_description
from slayer.memories.models import Memory
from slayer.search.render import first_paragraph
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures

if TYPE_CHECKING:
    from slayer.engine.query_engine import SlayerQueryEngine


def dataset_ids(dataset: SlayerDataset) -> list[str]:
    """``dataset``'s id and the ids of its fields, named metrics and aggregations."""
    ds = dataset.data_source
    return [entity_reference(ds, dataset.name),
            *(entity_reference(ds, dataset.name, f.name) for f in dataset.fields),
            *(entity_reference(ds, dataset.name, m.name) for m in dataset.metrics if m.name is not None),
            *(entity_reference(ds, dataset.name, a.name) for a in dataset.aggregations)]


class ShownStatement(BaseModel):
    """A stored statement as a ``sql``-flavour reply shows it; ``warning`` when it does not stand for its query."""

    text: str
    warning: str | None = None


async def shown_statement(engine: SlayerQueryEngine | None, text: str | None, stored: Sequence[Any] | None, *,
                          entity: str, flavor: McpFlavor, dataset: str | None = None,
                          data_source: str | None = None) -> ShownStatement | None:
    """Stored ``text`` as a ``flavor`` reply shows it, checked against its ``stored`` queries (``statement_mismatch``)
    when ``engine`` is given; with no ``text``, the stored queries printed over ``engine``'s catalog; ``None`` when
    the reply shows no text."""
    if flavor is not McpFlavor.SQL or not stored:
        return None
    if text is None:
        printed = await printed_on(engine, list(stored)) if engine is not None else None
        return ShownStatement(text=printed) if printed is not None else None
    reason = None if engine is None else await statement_mismatch(engine, text, stored, dataset=dataset,
                                                                  data_source=data_source)
    return ShownStatement(text=text, warning=None if reason is None else statement_warning(entity=entity, reason=reason))


def _json(query: SlayerQuery | dict[str, Any] | list[Any]) -> Any:
    if isinstance(query, list):
        return [json.loads(q.model_dump_json()) if isinstance(q, BaseModel) else q for q in query]
    return json.loads(query.model_dump_json()) if isinstance(query, SlayerQuery) else query


def query_payload(query: SlayerQuery | dict[str, Any] | list[Any], *, flavor: McpFlavor = McpFlavor.JSON,
                  shown: ShownStatement | None = None) -> Any:
    """A stored query (or stage list) as a reply carries it: its ``shown`` statement; in the ``sql`` flavour the
    statement it prints as; else, or when it does not print, its JSON."""
    if shown is not None:
        return shown.text
    if flavor is McpFlavor.SQL:
        statement = printed_statement(query)
        if statement is not None:
            return statement
    return _json(query)


def stored_json(query: SlayerQuery | list[Any], *, shown: ShownStatement | None) -> dict[str, Any]:
    """``{"stored_query": <JSON>}`` beside a shown statement that does not stand for ``query``, else nothing."""
    return {"stored_query": _json(query)} if shown is not None and shown.warning is not None else {}


def query_markdown(query: SlayerQuery | list[Any], *, flavor: McpFlavor = McpFlavor.JSON,
                   shown: ShownStatement | None = None) -> str:
    """A stored query as a fenced block in its printed language."""
    payload = query_payload(query, flavor=flavor, shown=shown)
    if isinstance(payload, str):
        return f"```sql\n{payload}\n```"
    return f"```json\n{json.dumps(payload, indent=2)}\n```"


async def printed_hits(payload: dict[str, Any], *, flavor: McpFlavor,
                       engine: SlayerQueryEngine | None = None) -> dict[str, Any]:
    """A dumped search response as a ``flavor`` server replies: each memory hit's query as its checked stored
    statement (``shown_statement``), else as ``query_payload`` prints it; no hit holds ``query_statement``."""
    results: list[dict[str, Any]] = []
    warnings: list[str] = []
    for hit in payload.get("results", []):
        text = hit.get("query_statement")
        hit = {k: v for k, v in hit.items() if k != "query_statement"}
        query = hit.get("query")
        if flavor is McpFlavor.SQL and query:
            shown = await shown_statement(engine, text, [query], entity=f"memory:{hit['id']}", flavor=flavor)
            hit = {**hit, "query": query_payload(query, flavor=flavor, shown=shown), **stored_json(query, shown=shown)}
            if shown is not None and shown.warning is not None:
                warnings.append(shown.warning)
        results.append(hit)
    out = {**payload, "results": results}
    if warnings:
        out["warnings"] = [*payload.get("warnings", []), *warnings]
    return out


class Learnings(BaseModel):
    """The listed memories of one inspect, rendered compact (a preview each) or full."""

    memories: list[Memory]
    wanted: list[str]
    compact: bool = False
    max_chars: int | None = None
    flavor: McpFlavor = McpFlavor.JSON
    #: Each listed memory's stored statement as shown, by memory id.
    shown: dict[str, ShownStatement] = {}

    @classmethod
    def none(cls) -> Learnings:
        return cls(memories=[], wanted=[])

    def _matched(self, memory: Memory) -> list[str]:
        return sorted(set(self.wanted) & set(memory.explicit_entities))

    def _preview(self, memory: Memory) -> str | None:
        return truncate_description(memory.description or first_paragraph(memory.learning), self.max_chars)

    def _sections(self, memory: Memory) -> list[tuple[str, str]]:
        """``(memory:<id>#<anchor>, text)`` of each section linking a wanted id, when the memory matches only through
        its links and has headings; else none, so it shows whole."""
        wanted = set(self.wanted)
        if wanted & set(memory.explicit_tags) or not section_anchors(memory.learning):
            return []
        return [(f"memory:{memory.id}" if s.anchor is None else f"memory:{memory.id}#{s.anchor}",
                 truncate_description(s.text.strip(), self.max_chars) or "")
                for s in markdown_sections(memory.learning)
                if set(memory.visible_links(memory.learning[s.start:s.end])) & wanted]

    def markdown(self) -> str:
        """The ``## Learnings`` block; empty when nothing is listed."""
        if not self.memories:
            return ""
        lines = [f"## Learnings ({len(self.memories)})", ""]
        for memory in self.memories:
            matched = ", ".join(f"`{e}`" for e in self._matched(memory))
            if self.compact:
                preview = " ".join((self._preview(memory) or "").splitlines())
                lines.append(f"- **memory:{memory.id}** ({matched}): {preview}")
                continue
            shown = self._sections(memory) or [
                (f"memory:{memory.id}", truncate_description(memory.learning, self.max_chars) or "")]
            lines += [f"- **{label}** ({matched}): {text}" for label, text in shown]
            if memory.query is not None:
                shown = self.shown.get(memory.id)
                lines += ["", query_markdown(memory.query, flavor=self.flavor, shown=shown), ""]
                if shown is not None and shown.warning is not None:
                    lines += [f"> Warning: {shown.warning}", ""]
        return "\n".join(lines).rstrip()

    def payload(self) -> list[dict[str, Any]]:
        """The JSON ``learnings`` entries."""
        return [self._entry(m) for m in self.memories]

    def _entry(self, memory: Memory) -> dict[str, Any]:
        entry: dict[str, Any] = {"id": memory.id}
        if self.compact:
            return {**entry, "description": self._preview(memory), "matched_entities": self._matched(memory)}
        shown = self._sections(memory)
        if not shown:
            entry["learning"] = truncate_description(memory.learning, self.max_chars)
        entry["matched_entities"] = self._matched(memory)
        if shown:
            entry["sections"] = [{"section": ref, "text": text} for ref, text in shown]
        if memory.query is not None:
            shown = self.shown.get(memory.id)
            entry["query"] = query_payload(memory.query, flavor=self.flavor, shown=shown)
            entry.update(stored_json(memory.query, shown=shown))
            if shown is not None and shown.warning is not None:
                entry["warnings"] = [shown.warning]
        return entry

    def with_markdown(self, body: str) -> str:
        """``body`` followed by the block."""
        return "\n\n".join(p for p in (body, self.markdown()) if p)

    def into(self, payload: dict[str, Any]) -> dict[str, Any]:
        """``payload`` with its ``learnings``, when any are listed."""
        if self.memories:
            payload["learnings"] = self.payload()
        return payload


async def find_learnings(storage: StorageBackend, *, wanted: list[str], compact: bool, max_chars: int | None,
                         exclude: str | None = None, failures: DocumentLoadFailures | None = None,
                         flavor: McpFlavor = McpFlavor.JSON, engine: SlayerQueryEngine | None = None) -> Learnings:
    """The memories the caller sees whose explicit entities meet ``wanted``, in store order; memory ``exclude`` left
    out. A full listing shows each stored statement (``shown_statement``)."""
    candidates = await storage.list_memories(entities=wanted, failures=failures)
    found = [m for m in candidates if m.id != exclude and set(wanted) & set(m.explicit_entities)]
    shown: dict[str, ShownStatement] = {}
    for memory in [] if compact else found:
        checked = await shown_statement(engine, memory.query_statement, [memory.query] if memory.query else None,
                                        entity=f"memory:{memory.id}", flavor=flavor)
        if checked is not None:
            shown[memory.id] = checked
    return Learnings(memories=found, wanted=wanted, compact=compact, max_chars=max_chars, flavor=flavor, shown=shown)
