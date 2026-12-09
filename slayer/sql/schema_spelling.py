"""Schema spellings by SLayer's identifier rule: dot-separated parts, double quotes on every database."""

from __future__ import annotations

from pydantic import BaseModel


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


def _unquoted_spelled_part(text: str, start: int) -> tuple[SpelledPart, int] | None:
    """The unquoted part starting at ``text[start]`` and the index after it; ``None`` when empty or a quote abuts it."""
    end = start
    while end < len(text) and text[end] not in '."':
        end += 1
    part = SpelledPart(text=text[start:end].strip(), quoted=False)
    if not part.text or text[end:end + 1] == '"':
        return None
    return part, end


def read_schema_spelling(text: str) -> list[SpelledPart] | None:
    """The parts of a schema spelling by SLayer's identifier rule; ``None`` when it does not read as one."""
    text, parts, i = text.strip(), [], 0
    while True:
        read = _quoted_spelled_part if text[i:i + 1] == '"' else _unquoted_spelled_part
        found = read(text, i)
        if found is None:
            return None
        part, i = found
        parts.append(part)
        if i == len(text):
            return parts
        if text[i] != ".":
            return None
        i += 1

