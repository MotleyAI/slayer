"""Schema spellings by SLayer's identifier rule: dot-separated parts, double quotes on every database."""

from __future__ import annotations

from pydantic import BaseModel

from slayer.core.deprecation import warn_deprecated


class SpelledPart(BaseModel, frozen=True):
    """One dot-separated part of a typed schema spelling."""

    text: str
    quoted: bool


def _quoted_spelled_part(text: str, start: int) -> tuple[SpelledPart, int] | None:
    """The quoted part opening at ``text[start]`` and the index after it (``""`` is one quote)."""
    out: list[str] = []
    i = start + 1
    while i < len(text):
        if text[i] != '"':
            out.append(text[i])
            i += 1
        elif text[i + 1:i + 2] == '"':
            out.append('"')
            i += 2
        else:
            return (SpelledPart(text="".join(out), quoted=True), i + 1) if out else None
    return None


def read_schema_spelling(text: str) -> list[SpelledPart] | None:
    """The parts of a schema spelling by SLayer's identifier rule; ``None`` when it does not read as one."""
    text, parts, i = text.strip(), [], 0
    while True:
        if text[i:i + 1] == '"':
            found = _quoted_spelled_part(text, i)
            if found is None:
                return None
            part, i = found
        else:
            end = i
            while end < len(text) and text[end] not in '."':
                end += 1
            part = SpelledPart(text=text[i:end].strip(), quoted=False)
            if not part.text or text[end:end + 1] == '"':
                return None
            i = end
        parts.append(part)
        if i == len(text):
            return parts
        if text[i] != ".":
            return None
        i += 1


def persisted_schema_name(text: str) -> str:
    """The schema name a persisted ``schema_name`` spelling denotes, for a connection URL or session setting; a
    spelling of several unquoted parts is read whole, deprecated."""
    parts = read_schema_spelling(text)
    if parts is not None and (len(parts) == 1 or (len(parts) == 2 and any(p.quoted for p in parts))):
        return parts[-1].text
    warn_deprecated(
        f"schema_name {text!r} is read as one schema name: quote a schema name holding a dot "
        f"(\"{text.strip()}\"); the unquoted form is deprecated and removed in 3.0.",
        removal="3.0",
    )
    return text.strip()
