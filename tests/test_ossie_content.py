"""The description an ``ai_context`` renders, and its inverse."""

from __future__ import annotations

from slayer.core.ossie_content import explicit_description, render_description


def test_a_string_ai_context_beside_a_description_inverts() -> None:
    stored = render_description("Net sales.", "Use net sales")
    assert stored == "Net sales.\nUse net sales"
    assert explicit_description(stored, "Use net sales") == "Net sales."
