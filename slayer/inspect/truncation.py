"""The ``descriptions_max_chars`` cut every inspect view applies to its texts."""

from __future__ import annotations

TRUNCATION_MARKER = " ... [truncated]"


def truncate_description(text: str | None, max_chars: int | None) -> str | None:
    """Trim to ``max_chars`` plus the truncation marker; ``max_chars=None`` disables."""
    if text is None or max_chars is None:
        return text
    if len(text) <= max_chars:
        return text
    return text[:max_chars] + TRUNCATION_MARKER
