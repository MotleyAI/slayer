"""Ossie content SLayer reads and writes: datatype names and the description an ``ai_context`` renders."""

from typing import Any

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType

#: Ossie's datatype names, each SLayer's value of the same name.
OSSIE_DATATYPES: dict[str, DataType] = {t.value: t for t in DataType if t is not DataType.ARRAY}
TEMPORAL_DATATYPES = frozenset({"Date", "Time", "DateTime", "DateTimeTz"})


class AIContextObject(BaseModel):
    """Ossie's structured ``ai_context``; any other key is kept as given."""

    model_config = ConfigDict(extra="allow", strict=True, frozen=True)

    instructions: str | None = None
    synonyms: list[str] | None = None
    examples: list[str] | None = None

    def __eq__(self, other: object) -> bool:
        """Equal to another context of the same content, or to the mapping Ossie writes for it."""
        if isinstance(other, dict):
            return ai_context_data(self) == other
        return super().__eq__(other)

    __hash__ = None  # type: ignore[assignment]


AIContext = str | AIContextObject


class Dimension(BaseModel):
    """Ossie's field ``dimension``: ``is_time``, the time role flag."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    is_time: bool | None = None


def ai_context_data(value: AIContext | None) -> str | dict[str, Any] | None:
    """``value`` as Ossie writes it: unset declared keys dropped, every other key kept as given."""
    if not isinstance(value, AIContextObject):
        return value
    return {k: v for k, v in value.model_dump(mode="json").items() if v is not None or k not in AIContextObject.model_fields}


def ai_instructions(value: AIContext | None) -> str | None:
    """The instructions of ``value``: the whole string form, else its ``instructions``."""
    if value is None or isinstance(value, str):
        return value
    return value.instructions


class OSIAIContextObject(BaseModel):
    """Structured AI context with instructions, synonyms, and examples."""

    model_config = ConfigDict(extra="allow")

    instructions: str | None = None
    synonyms: list[str] | None = None
    examples: list[str] | None = None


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
