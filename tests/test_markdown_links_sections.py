"""The markdown link and section parser: entity links with exact destination spans, and sections from headings.

Spec: memories/links › The kinds of destination; › Every destination form is rewritten in place (spans).
search/sections › Anchors from headings; › A heading in a code block.
"""

from __future__ import annotations

import pytest

from slayer.core.markdown import MarkdownLink, markdown_links, markdown_sections


def _entity_destinations(text: str) -> list[str]:
    return [link.destination for link in markdown_links(text) if link.kind == "entity"]


def _swapped(text: str, links: list[MarkdownLink], new: str) -> str:
    """``text`` with every link destination replaced by ``new`` through its span."""
    for link in sorted(links, key=lambda x: x.start, reverse=True):
        text = text[: link.start] + new + text[link.end:]
    return text


# --------------------------------------------------------------------------- #
# Kinds of destination
# --------------------------------------------------------------------------- #
class TestKinds:
    def test_the_kinds_of_destination(self) -> None:
        text = ("[docs](https://example.com/x) [mail](mailto:a@b.c) [below](#margin) [amount](orders.amount) "
                "`[not](a.b)` ![chart](orders.png)")
        links = markdown_links(text)
        assert [(link.destination, link.kind) for link in links] == [
            ("https://example.com/x", "external"),
            ("mailto:a@b.c", "external"),
            ("#margin", "anchor"),
            ("orders.amount", "entity"),
        ]

    @pytest.mark.parametrize("destination", ["ftp://host/x", "http://x", "tel:+41000", "mailto:x@y.z"])
    def test_external_destinations(self, destination: str) -> None:
        [link] = markdown_links(f"[x]({destination})")
        assert link.kind == "external"

    @pytest.mark.parametrize("destination", ["help:time", "memory:notes", "memory:notes#setup", "shop.orders",
                                             "help:time#date_range", "orders"])
    def test_entity_destinations(self, destination: str) -> None:
        [link] = markdown_links(f"[x]({destination})")
        assert (link.kind, link.destination) == ("entity", destination)

    def test_an_inline_image_is_no_link(self) -> None:
        assert markdown_links("![chart](orders.png)") == []

    def test_a_reference_image_is_no_link(self) -> None:
        text = "![chart](orders.png) and ![ref][r]\n\n[r]: orders.png"
        links = markdown_links(text)
        definition_at = text.index("[r]: ")
        assert not [link for link in links if link.start < definition_at]
        assert [(link.destination, link.definition) for link in links] == [("orders.png", True)]


# --------------------------------------------------------------------------- #
# Exact destination spans
# --------------------------------------------------------------------------- #
FORMS = [
    pytest.param("[a](orders.amount)", "orders.amount", id="inline"),
    pytest.param('[a](<orders.amount> "the total")', "orders.amount", id="angle-title"),
    pytest.param("[a](orders.amount 'the total')", "orders.amount", id="single-quoted-title"),
    pytest.param("[a](orders.amount (the total))", "orders.amount", id="paren-title"),
    pytest.param("[a [nested] label](orders.amount)", "orders.amount", id="nested-brackets"),
    pytest.param(r"[a\]b](orders.amount)", "orders.amount", id="escaped-label"),
    pytest.param(r"[a](orders\_amount)", r"orders\_amount", id="escaped-destination"),
    pytest.param("[a](fn(x))", "fn(x)", id="balanced-parens"),
    pytest.param("[a](orders.amount#notes)", "orders.amount#notes", id="anchor"),
    pytest.param("[t]: orders.amount", "orders.amount", id="definition"),
    pytest.param('[t]: <orders.amount> "the total"', "orders.amount", id="definition-angle-title"),
    pytest.param("   [t]: orders.amount", "orders.amount", id="definition-indented"),
]


@pytest.mark.parametrize(("text", "destination"), FORMS)
def test_the_span_is_the_destination(text: str, destination: str) -> None:
    [link] = markdown_links(text)
    assert link.destination == destination
    assert text[link.start:link.end] == destination


def test_a_definition_is_flagged() -> None:
    [inline] = markdown_links("[a](orders.amount)")
    [definition] = markdown_links("[t]: orders.amount")
    assert (inline.definition, definition.definition) == (False, True)


def test_a_reference_link_holds_no_destination_of_its_own() -> None:
    links = markdown_links("See [the total][t].\n\n[t]: orders.amount\n")
    assert [(link.destination, link.definition) for link in links] == [("orders.amount", True)]


def test_every_form_rewrites_only_its_destination() -> None:
    text = ('Use [a](<orders.amount> "the total"), [b [x]](orders.amount#notes) and [c](memory:help.time).\n'
            "Also [d](https://example.com/a) and `[e](code.span)`.\n\n"
            "[t]: orders.amount 'title'\n")
    links = [link for link in markdown_links(text) if link.kind == "entity"]
    assert [link.destination for link in links] == [
        "orders.amount", "orders.amount#notes", "memory:help.time", "orders.amount"]
    assert _swapped(text, links, "X") == (
        'Use [a](<X> "the total"), [b [x]](X) and [c](X).\n'
        "Also [d](https://example.com/a) and `[e](code.span)`.\n\n"
        "[t]: X 'title'\n")


def test_links_come_in_text_order() -> None:
    text = "[b](shop.b) then [a](shop.a)\n\n[c]: shop.c\n"
    assert _entity_destinations(text) == ["shop.b", "shop.a", "shop.c"]


# --------------------------------------------------------------------------- #
# Code and non-links
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("text", [
    pytest.param("`[a](orders.amount)`", id="code-span"),
    pytest.param("`` [a](orders.amount) ``", id="double-backtick-span"),
    pytest.param("```\n[a](orders.amount)\n[t]: orders.amount\n```\n", id="backtick-fence"),
    pytest.param("~~~sql\n[a](orders.amount)\n~~~\n", id="tilde-fence"),
    pytest.param("Intro.\n\n    [a](orders.amount)\n", id="indented-code"),
    pytest.param("![a](orders.amount)", id="image"),
    pytest.param("[a] (orders.amount)", id="space-before-paren"),
])
def test_no_entity_link(text: str) -> None:
    assert _entity_destinations(text) == []


def test_a_link_after_a_fence_is_read() -> None:
    assert _entity_destinations("```\n[a](inside.code)\n```\n\nSee [b](orders.amount).\n") == ["orders.amount"]


# --------------------------------------------------------------------------- #
# Sections
# --------------------------------------------------------------------------- #
GLOSSARY = "Intro text.\n\n## Gross Margin (%)\nmargin body\n\n### Notes\nnotes one\n\n## Notes\nnotes two\n"


class TestSections:
    def test_anchors_from_headings(self) -> None:
        sections = markdown_sections(GLOSSARY)
        assert [s.anchor for s in sections] == [None, "gross-margin-", "notes", "notes-1"]
        assert [s.heading for s in sections] == [None, "Gross Margin (%)", "Notes", "Notes"]
        assert [s.level for s in sections] == [0, 2, 3, 2]

    def test_the_heading_trail(self) -> None:
        assert [s.heading_trail for s in markdown_sections(GLOSSARY)] == [
            [], ["Gross Margin (%)"], ["Gross Margin (%)", "Notes"], ["Notes"]]

    def test_a_section_text_stops_at_the_next_heading(self) -> None:
        preamble, margin, sub, notes = markdown_sections(GLOSSARY)
        assert "Intro text." in preamble.text
        assert "margin body" not in preamble.text
        assert "margin body" in margin.text
        assert "notes one" not in margin.text
        assert "notes one" in sub.text
        assert "notes two" not in sub.text
        assert "notes two" in notes.text

    def test_a_section_text_holds_no_heading_line(self) -> None:
        preamble, margin, sub, notes = markdown_sections(GLOSSARY)
        assert preamble.text.strip() == "Intro text."
        assert margin.text.strip() == "margin body"
        assert sub.text.strip() == "notes one"
        assert notes.text.strip() == "notes two"
        assert not [s for s in (margin, sub, notes) if "#" in s.text]

    def test_a_setext_section_text_holds_no_underline(self) -> None:
        title, sub = markdown_sections("Title\n=====\nbody\n\nSub Part\n--------\nmore\n")
        assert (title.text.strip(), sub.text.strip()) == ("body", "more")

    def test_no_preamble_when_the_text_opens_with_a_heading(self) -> None:
        assert [s.anchor for s in markdown_sections("# Glossary\nbody\n")] == ["glossary"]

    def test_a_headingless_text_is_one_section(self) -> None:
        [section] = markdown_sections("Just a note about orders.\n\nSecond paragraph.\n")
        assert (section.anchor, section.heading, section.level, section.heading_trail) == (None, None, 0, [])
        assert "Second paragraph." in section.text

    @pytest.mark.parametrize("text", [
        pytest.param("Intro.\n\n```\n# not a heading\n```\n", id="fence"),
        pytest.param("Intro.\n\n~~~\n## not a heading\n~~~\n", id="tilde-fence"),
        pytest.param("Intro.\n\n    # not a heading\n", id="indented-code"),
        pytest.param("#hashtag is not a heading\n", id="no-space"),
    ])
    def test_a_heading_in_a_code_block(self, text: str) -> None:
        [section] = markdown_sections(text)
        assert section.anchor is None

    def test_setext_headings(self) -> None:
        sections = markdown_sections("Title\n=====\nbody\n\nSub Part\n--------\nmore\n")
        assert [(s.anchor, s.level) for s in sections] == [("title", 1), ("sub-part", 2)]
        assert sections[1].heading_trail == ["Title", "Sub Part"]

    def test_closing_hashes_are_not_the_heading(self) -> None:
        [section] = markdown_sections("## Notes ##\nbody\n")
        assert (section.heading, section.anchor) == ("Notes", "notes")

    def test_duplicate_slugs_count_up(self) -> None:
        assert [s.anchor for s in markdown_sections("## A\nx\n## A\ny\n## A\nz\n")] == ["a", "a-1", "a-2"]

    @pytest.mark.parametrize(("heading", "slug"), [
        ("date_range", "date_range"),
        ("Time-points", "time-points"),
        ("Größe & Gewicht", "größe--gewicht"),
        ("Q3 2026: Revenue!", "q3-2026-revenue"),
    ])
    def test_the_slug(self, heading: str, slug: str) -> None:
        [section] = markdown_sections(f"## {heading}\nbody\n")
        assert section.anchor == slug


def test_crlf_section_texts_hold_no_line_ending_of_their_heading() -> None:
    _, first, second = markdown_sections("Intro\r\n\r\n## A\r\nbody a\r\n## B\r\nbody b\r\n")
    assert (first.text, second.text) == ("body a\r\n", "body b\r\n")


def test_a_heading_reads_a_link_as_its_label() -> None:
    [section] = markdown_sections("## Net [Amount](shop.orders.amount) rules\nbody\n")
    assert (section.heading, section.anchor) == ("Net Amount rules", "net-amount-rules")


def test_a_code_span_in_a_heading_holds_no_link() -> None:
    [section] = markdown_sections("## `[Amount](shop.orders.amount)`\nbody\n")
    assert section.anchor == "amountshopordersamount"


@pytest.mark.parametrize("heading", ["[Amount][a]", "[Amount][A]", "[a][]", "[a]"])
def test_a_heading_reads_a_reference_link_as_its_label(heading: str) -> None:
    sections = markdown_sections(f"## {heading}\nbody\n\n[a]: shop.orders.amount\n")
    label = "a" if heading.startswith("[a]") else "Amount"
    assert (sections[0].heading, sections[0].anchor) == (label, label.lower())


@pytest.mark.parametrize(("heading", "slug"), [("[Amount][zz]", "amountzz"), (r"\[Amount](x)", "amountx")])
def test_an_undefined_reference_or_escaped_bracket_stays_literal(heading: str, slug: str) -> None:
    [section] = markdown_sections(f"## {heading}\nbody\n")
    assert section.anchor == slug


def test_a_destination_is_read_with_its_escapes_decoded() -> None:
    entity, anchor = markdown_links(r"[x](memory:notes#date\_range) [y](\#top)")
    assert (entity.destination, entity.value, entity.kind) == (r"memory:notes#date\_range", "memory:notes#date_range",
                                                               "entity")
    assert (anchor.value, anchor.kind) == ("#top", "anchor")
