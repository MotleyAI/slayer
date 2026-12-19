"""Authored markdown read once: links with exact destination spans, and sections from headings."""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Literal

from pydantic import BaseModel, ConfigDict

LinkKind = Literal["external", "anchor", "entity"]

_SETEXT = re.compile(r"^ {0,3}(=+|-+)[ \t]*$")
_LIST_ITEM = re.compile(r"^ {0,3}(?:[-*+]|\d{1,9}[.)])(?:[ \t]|$)")
_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")
_PUNCTUATION_ESCAPE = re.compile(r"\\([!-/:-@\[-`{-~])")
_MAX_INDENT = 3


class MarkdownLink(BaseModel):
    """One link destination: its raw text and ``[start, end)`` span in the source, its kind, and whether it is a
    reference definition."""

    model_config = ConfigDict(frozen=True)

    destination: str
    start: int
    end: int
    kind: LinkKind
    definition: bool = False


class MarkdownSection(BaseModel):
    """One section: its heading (``None`` for the preamble or a headingless text), anchor, level, the headings above
    and including it, and its own text. ``start`` is where its heading begins, ``end`` where its own text ends and
    ``subtree_end`` where its last nested section ends."""

    model_config = ConfigDict(frozen=True)

    anchor: str | None
    heading: str | None
    level: int
    heading_trail: list[str]
    text: str
    start: int
    end: int
    subtree_end: int


class _Heading(BaseModel):
    start: int
    body_start: int
    level: int
    text: str


class _Blocks(BaseModel):
    """A text's headings, its inline regions ``(start, end)`` and its reference-definition links."""

    headings: list[_Heading] = []
    inline: list[tuple[int, int]] = []
    definitions: list[MarkdownLink] = []


def link_kind(destination: str) -> LinkKind:
    lowered = destination.lower()
    if _SCHEME.match(destination) or lowered.startswith(("mailto:", "tel:")):
        return "external"
    if destination.startswith("#"):
        return "anchor"
    return "entity"


def unescaped(destination: str) -> str:
    """``destination`` with its backslash escapes of ASCII punctuation removed."""
    return _PUNCTUATION_ESCAPE.sub(r"\1", destination)


def _lines(text: str) -> list[tuple[int, str, int]]:
    """Each line's offset, its text without the line ending, and the offset of the next line."""
    out: list[tuple[int, str, int]] = []
    offset = 0
    for line in text.splitlines(keepends=True):
        out.append((offset, line.rstrip("\r\n"), offset + len(line)))
        offset += len(line)
    return out


def _indented(line: str) -> bool:
    return line.startswith(("    ", "\t"))


def _outdented(line: str) -> str | None:
    """``line`` without its indent of at most three spaces; ``None`` when indented further."""
    body = line.lstrip(" ")
    return body if len(line) - len(body) <= _MAX_INDENT else None


def _fence(line: str) -> tuple[str, int, str] | None:
    """A fence line's ``(character, length, info)``, else ``None``."""
    body = _outdented(line)
    if not body or body[0] not in "`~":
        return None
    run = len(body) - len(body.lstrip(body[0]))
    return (body[0], run, body[run:]) if run >= 3 else None


def _atx(line: str) -> tuple[int, str] | None:
    """An ATX heading line's ``(level, text)`` without its closing ``#`` sequence, else ``None``."""
    body = _outdented(line)
    if not body or body[0] != "#":
        return None
    level = len(body) - len(body.lstrip("#"))
    rest = body[level:]
    if level > 6 or (rest and rest[0] not in " \t"):
        return None
    text = rest.strip()
    closing = text.rstrip("#")
    if not closing or closing[-1] in " \t":
        text = closing.strip()
    return level, text


def _thematic(line: str) -> bool:
    body = _outdented(line)
    marks = (body or "").replace(" ", "").replace("\t", "")
    return len(marks) >= 3 and marks[0] in "*-_" and marks == marks[0] * len(marks)


def _skip_spaces(text: str, i: int, *, newlines: bool) -> int:
    while i < len(text) and (text[i] in " \t" or (newlines and text[i] == "\n")):
        i += 1
    return i


def _angle_destination(text: str, i: int) -> tuple[int, int, int] | None:
    j = i + 1
    while j < len(text) and text[j] not in "<>\n":
        j += 2 if text[j] == "\\" else 1
    return (i + 1, j, j + 1) if j < len(text) and text[j] == ">" else None


def _bare_destination(text: str, i: int) -> tuple[int, int, int] | None:
    j, depth = i, 0
    while j < len(text) and not text[j].isspace() and ord(text[j]) >= 0x20:
        ch = text[j]
        if ch == "\\" and j + 1 < len(text):
            j += 2
            continue
        if ch == ")" and depth == 0:
            break
        depth += {"(": 1, ")": -1}.get(ch, 0)
        j += 1
    return (i, j, j) if j > i and depth == 0 else None


def _destination(text: str, i: int) -> tuple[int, int, int] | None:
    """The destination at ``i``: ``(start, end, after)``, ``after`` past any closing ``>``."""
    if i < len(text) and text[i] == "<":
        return _angle_destination(text, i)
    return _bare_destination(text, i)


def _title_end(text: str, i: int) -> int | None:
    """The index past a link title starting at ``i``, else ``None``."""
    if i >= len(text) or text[i] not in "\"'(":
        return None
    close = ")" if text[i] == "(" else text[i]
    j = i + 1
    while j < len(text) and text[j] != close:
        if text[j] == "\\":
            j += 1
        elif text[i] == "(" and text[j] == "(":
            return None
        j += 1
    return j + 1 if j < len(text) else None


def _inline_tail(text: str, i: int) -> tuple[int, int, int] | None:
    """An inline link's ``(destination)`` part opening at ``text[i] == "("``: ``(start, end, after)``."""
    j = _skip_spaces(text, i + 1, newlines=True)
    if j < len(text) and text[j] == ")":
        return None
    found = _destination(text, j)
    if found is None:
        return None
    start, end, j = found
    k = _skip_spaces(text, j, newlines=True)
    if k > j and (title := _title_end(text, k)) is not None:
        k = _skip_spaces(text, title, newlines=True)
    return (start, end, k + 1) if k < len(text) and text[k] == ")" else None


def _bracket_end(text: str, i: int) -> int | None:
    """The index of the ``]`` closing the ``[`` at ``i``, nested brackets and code spans skipped."""
    depth, j = 0, i
    while j < len(text):
        ch = text[j]
        if ch == "\\":
            j += 2
            continue
        if ch == "`":
            after = _code_span_end(text, j)
            if after is not None:
                j = after
                continue
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return j
        j += 1
    return None


def _code_span_end(text: str, i: int) -> int | None:
    """The index past the code span opening at ``i``, else ``None``."""
    run = len(text[i:]) - len(text[i:].lstrip("`"))
    j = i + run
    while (k := text.find("`" * run, j)) >= 0:
        end = k + run
        if (end >= len(text) or text[end] != "`") and text[k - 1] != "`":
            return end
        j = end + len(text[end:]) - len(text[end:].lstrip("`"))
    return None


def _link_at(region: str, i: int, *, end: int) -> tuple[MarkdownLink | None, int]:
    """The link or image opening at ``region[i]`` and the index to scan on from; no link when it holds none."""
    image = region[i] == "!"
    opening = i + 1 if image else i
    close = _bracket_end(region, opening)
    if close is None:
        return None, opening + 1
    tail = _inline_tail(region, close + 1) if close + 1 < end and region[close + 1] == "(" else None
    if tail is None:
        return None, close + 1 if image else opening + 1
    dest_start, dest_end, after = tail
    if image:
        return None, after
    destination = region[dest_start:dest_end]
    return MarkdownLink(destination=destination, start=dest_start, end=dest_end, kind=link_kind(destination)), after


def _inline_links(text: str, start: int, end: int) -> list[MarkdownLink]:
    out: list[MarkdownLink] = []
    region = text[:end]
    i = start
    while i < end:
        ch = region[i]
        if ch == "\\":
            i += 2
        elif ch == "`":
            after = _code_span_end(region, i)
            i = after if after is not None else i + len(region[i:]) - len(region[i:].lstrip("`"))
        elif ch == "[" or (ch == "!" and i + 1 < end and region[i + 1] == "["):
            link, i = _link_at(region, i, end=end)
            if link is not None:
                out.append(link)
        else:
            i += 1
    return out


def _definition_label_end(line: str) -> int | None:
    """The index past ``[label]:`` opening a reference definition, else ``None``."""
    body = _outdented(line)
    if not body or body[0] != "[":
        return None
    opening = len(line) - len(body)
    close = _bracket_end(line, opening)
    if close is None or close == opening + 1 or "[" in line[opening + 1:close].replace("\\[", ""):
        return None
    if close + 1 >= len(line) or line[close + 1] != ":":
        return None
    return _skip_spaces(line, close + 2, newlines=False)


def _definition(offset: int, line: str) -> MarkdownLink | None:
    head = _definition_label_end(line)
    found = _destination(line, head) if head is not None else None
    if found is None:
        return None
    start, end, after = found
    rest = line[after:]
    if rest.strip() and (not rest[:1].isspace() or _title_end(rest.strip(), 0) != len(rest.strip())):
        return None
    destination = line[start:end]
    return MarkdownLink(destination=destination, start=offset + start, end=offset + end, kind=link_kind(destination),
                        definition=True)


class _BlockScanner:
    """One pass over a text's lines by CommonMark's block rules, collecting headings, inline regions and reference
    definitions."""

    def __init__(self) -> None:
        self.out = _Blocks()
        self.paragraph: list[tuple[int, str]] = []
        self.fence: tuple[str, int] | None = None
        self.in_list = False
        self.next_line = 0

    def flush(self) -> None:
        if self.paragraph:
            first, last = self.paragraph[0], self.paragraph[-1]
            self.out.inline.append((first[0], last[0] + len(last[1])))
            self.paragraph.clear()

    def in_fence(self, line: str) -> bool:
        """Whether ``line`` belongs to an open fence, closing it when it is the closing fence."""
        if self.fence is None:
            return False
        close = _fence(line)
        if close and close[0] == self.fence[0] and close[1] >= self.fence[1] and not close[2].strip():
            self.fence = None
        return True

    def opens_fence(self, line: str) -> bool:
        opened = _fence(line)
        if opened is None or (opened[0] == "`" and "`" in opened[2]):
            return False
        self.flush()
        self.fence = (opened[0], opened[1])
        return True

    def setext(self, offset: int, line: str) -> bool:
        underline = _SETEXT.match(line)
        if not underline or not self.paragraph or _LIST_ITEM.match(self.paragraph[0][1]):
            return False
        heading = _heading_text(" ".join(p[1].strip() for p in self.paragraph))
        start = self.paragraph[0][0]
        self.flush()
        self.out.headings.append(_Heading(start=start, body_start=self.next_line,
                                          level=1 if underline.group(1)[0] == "=" else 2, text=heading))
        self.in_list = False
        return True

    def atx(self, offset: int, line: str) -> bool:
        found = _atx(line)
        if found is None:
            return False
        self.flush()
        self.out.headings.append(_Heading(start=offset, body_start=self.next_line, level=found[0],
                                          text=_heading_text(found[1])))
        self.out.inline.append((offset, offset + len(line)))
        self.in_list = False
        return True

    def block(self, offset: int, line: str) -> bool:
        """Whether ``line`` is a block of its own that holds no paragraph text."""
        if not line.strip() or _thematic(line):
            self.flush()
            return True
        if _indented(line) and not self.paragraph and not self.in_list:
            return True
        if not self.paragraph and (definition := _definition(offset, line)) is not None:
            self.out.definitions.append(definition)
            return True
        return False

    def line(self, offset: int, line: str) -> None:
        if self.in_fence(line) or self.opens_fence(line) or self.setext(offset, line) or self.atx(offset, line):
            return
        if self.block(offset, line):
            return
        if _LIST_ITEM.match(line):
            self.flush()
            self.in_list = True
        elif not _indented(line) and not self.paragraph:
            self.in_list = False
        self.paragraph.append((offset, line))


def _heading_text(raw: str) -> str:
    """A heading's text as read: each inline link as its label."""
    out, i = [], 0
    while i < len(raw):
        close = _bracket_end(raw, i) if raw[i] == "[" and (i == 0 or raw[i - 1] != "!") else None
        tail = _inline_tail(raw, close + 1) if close is not None and raw[close + 1:close + 2] == "(" else None
        if close is None or tail is None:
            out.append(raw[i])
            i += 1
            continue
        out.append(raw[i + 1:close])
        i = tail[2]
    return "".join(out)


def _blocks(text: str) -> _Blocks:
    scanner = _BlockScanner()
    for offset, line, next_line in _lines(text):
        scanner.next_line = next_line
        scanner.line(offset, line)
    scanner.flush()
    return scanner.out


@lru_cache(maxsize=1024)
def _parsed_links(text: str) -> tuple[MarkdownLink, ...]:
    blocks = _blocks(text)
    links = [link for start, end in blocks.inline for link in _inline_links(text, start, end)]
    return tuple(sorted([*links, *blocks.definitions], key=lambda link: link.start))


def markdown_links(text: str) -> list[MarkdownLink]:
    """Every inline link and reference definition of ``text`` in text order; images and code hold none."""
    return list(_parsed_links(text))


def heading_slug(heading: str) -> str:
    """``heading`` lower-cased, every character but a letter, digit, ``-``, ``_`` or space removed, spaces as ``-``."""
    return "".join(ch for ch in heading.lower() if ch.isalnum() or ch in "-_ ").replace(" ", "-")


@lru_cache(maxsize=1024)
def _parsed_sections(text: str) -> tuple[MarkdownSection, ...]:
    headings = _blocks(text).headings
    if not headings:
        return (MarkdownSection(anchor=None, heading=None, level=0, heading_trail=[], text=text, start=0,
                                end=len(text), subtree_end=len(text)),)
    out: list[MarkdownSection] = []
    preamble = text[:headings[0].start]
    if preamble.strip():
        out.append(MarkdownSection(anchor=None, heading=None, level=0, heading_trail=[], text=preamble, start=0,
                                   end=headings[0].start, subtree_end=headings[0].start))
    taken: set[str] = set()
    stack: list[_Heading] = []
    for index, heading in enumerate(headings):
        end = headings[index + 1].start if index + 1 < len(headings) else len(text)
        subtree_end = next((h.start for h in headings[index + 1:] if h.level <= heading.level), len(text))
        slug = anchor = heading_slug(heading.text)
        suffix = 0
        while anchor in taken:
            suffix += 1
            anchor = f"{slug}-{suffix}"
        taken.add(anchor)
        while stack and stack[-1].level >= heading.level:
            stack.pop()
        stack.append(heading)
        body_start = min(heading.body_start, end)
        out.append(MarkdownSection(anchor=anchor, heading=heading.text, level=heading.level,
                                   heading_trail=[h.text for h in stack], text=text[body_start:end],
                                   start=heading.start, end=end, subtree_end=subtree_end))
    return tuple(out)


def markdown_sections(text: str) -> list[MarkdownSection]:
    """``text`` split at its headings: the preamble (when it holds text), then one section per heading."""
    return list(_parsed_sections(text))


def section_anchors(text: str) -> list[str]:
    return [s.anchor for s in markdown_sections(text) if s.anchor is not None]


def section_subtree(text: str, anchor: str) -> str | None:
    """The section ``anchor`` of ``text`` with the sections nested under it, from its heading; ``None`` when absent."""
    found = next((s for s in markdown_sections(text) if s.anchor == anchor), None)
    return None if found is None else text[found.start:found.subtree_end]


def split_anchor(destination: str) -> tuple[str, str | None]:
    """``(target, anchor)`` of ``<target>#<anchor>``; ``anchor`` is ``None`` without a ``#``."""
    target, sep, anchor = destination.partition("#")
    return target, (anchor if sep else None)


@lru_cache(maxsize=1024)
def _link_targets(text: str) -> tuple[str, ...]:
    seen: dict[str, None] = {}
    for link in _parsed_links(text):
        if link.kind == "entity":
            seen.setdefault(split_anchor(unescaped(link.destination))[0], None)
    return tuple(t for t in seen if t)


def link_targets(text: str) -> list[str]:
    """The entity-link destinations of ``text`` without their anchors, deduplicated, in text order."""
    return list(_link_targets(text))


__all__ = [
    "MarkdownLink", "MarkdownSection", "heading_slug", "link_kind", "link_targets", "markdown_links",
    "markdown_sections", "section_anchors", "section_subtree", "split_anchor", "unescaped",
]
