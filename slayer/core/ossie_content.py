"""Ossie content SLayer reads and writes: datatype names and the description an ``ai_context`` renders."""

from typing import Any

from pydantic import ConfigDict

from slayer.core.assignment import AtomicAssignment
from slayer.core.enums import DataType

#: Ossie's datatype names, each SLayer's value of the same name.
OSSIE_DATATYPES: dict[str, DataType] = {t.value: t for t in DataType if t is not DataType.ARRAY}
TEMPORAL_DATATYPES = frozenset({"Date", "Time", "DateTime", "DateTimeTz"})


class OSIAIContextObject(AtomicAssignment):
    """Structured AI context with instructions, synonyms, and examples."""

    model_config = ConfigDict(extra="allow", validate_assignment=True)

    instructions: str | None = None
    synonyms: list[str] | None = None
    examples: list[str] | None = None

    def __eq__(self, other: object) -> bool:
        """Equal to another context of the same content, or to the mapping of its set keys."""
        if isinstance(other, dict):
            return self.model_dump(exclude_none=True) == other
        return super().__eq__(other)

    __hash__ = None  # type: ignore[assignment]


# ai_context is either a plain string or the structured object above.
OSIAIContext = str | OSIAIContextObject


def ai_context_to_dict(ctx: OSIAIContext | None) -> dict[str, Any] | None:
    """Normalize an ai_context (string or object) into a plain dict, or None."""
    if ctx is None:
        return None
    if isinstance(ctx, str):
        return {"instructions": ctx}
    return ctx.model_dump(exclude_none=True)


def render_description(explicit: str | None, ctx: OSIAIContext | None) -> str | None:
    """Explicit description (lead) + ai_context instructions + synonyms, as the importer stores it."""
    parts: list[str] = []
    if explicit:
        parts.append(explicit)
    ctx_dict = ai_context_to_dict(ctx)
    if ctx_dict:
        instructions = ctx_dict.get("instructions")
        if instructions and instructions != explicit:
            parts.append(instructions)
        synonyms = ctx_dict.get("synonyms")
        if synonyms:
            parts.append("Synonyms: " + ", ".join(synonyms))
    return "\n".join(parts) or None


def explicit_description(stored: str | None, ctx: str | dict[str, Any] | None) -> str | None:
    """The explicit description ``render_description`` turned into ``stored`` (``stored`` when none did)."""
    if not stored or not ctx:
        return stored
    context = ctx if isinstance(ctx, str) else OSIAIContextObject.model_validate(ctx)
    lines = stored.split("\n")
    for cut in range(len(lines), -1, -1):
        explicit = "\n".join(lines[:cut]) or None
        if render_description(explicit, context) == stored:
            return explicit
    return stored
