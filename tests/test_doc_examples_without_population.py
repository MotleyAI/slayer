"""Every JSON query in the docs that names no ``population`` runs on the demo, or says it needs setup.

``tests/test_doc_examples.py`` runs the queries that carry a ``population`` key. Most examples leave it out, so this
module runs those: a fenced ``json`` block holding one query object, or one wrapped as ``{"query": {...}}``. A block
whose query reads something the page creates first is exempt when the line above it is
``<!-- doc-check: needs-setup -->``.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.storage.yaml_storage import YAMLStorage
from tests._doc_examples import REPO_ROOT, query_failure

GLOBS = (
    "README.md",
    "docs/*.md",
    "docs/*/*.md",
    "docs/examples/*/*.md",
)
#: Pages that show removed spellings on purpose, or hold no user examples.
SKIPPED_PAGES = frozenset({"docs/CLAUDE.md", "docs/api_gaps.md"})
SKIPPED_FOLDERS = ("docs/upgrading/",)
QUERY_KEYS = frozenset({
    "metrics", "dimensions", "time_dimensions", "filters", "order", "limit", "offset", "variables", "name",
    "whole_periods_only", "to_many_handling", "root_hint", "time_zone", "description", "extensions",
})
SHAPE_KEYS = ("metrics", "dimensions", "time_dimensions")
EXEMPT_RE = re.compile(r'doc-check:\s*(needs-setup|not-a-query)|docs-guard:\s*skip|!!!\s+note\s+"Illustrative schema"')
OPEN_RE = re.compile(r"^(?P<indent>[ \t]*)`{3,}json[ \t]*$")
CLOSE_RE = re.compile(r"^[ \t]*`{3,}[ \t]*$")
#: How many lines above a block an exemption marker may sit: the marker, or a note title and its body.
MARKER_REACH = 4


class UnrootedExample(BaseModel):
    page: str
    line: int
    query: Any
    exempt: bool
    needs_setup: bool = False

    @property
    def label(self) -> str:
        return f"{self.page}:{self.line}"


def _pages() -> list[str]:
    paths = {str(p.relative_to(REPO_ROOT)) for glob in GLOBS for p in REPO_ROOT.glob(glob)}
    return sorted(p for p in paths if p not in SKIPPED_PAGES and not p.startswith(SKIPPED_FOLDERS))


def _unrooted_query(value: Any) -> Any | None:
    """``value`` as a query that names no population, or ``None`` when it is something else."""
    if isinstance(value, dict) and set(value) == {"query"}:
        value = value["query"]
    if not isinstance(value, dict) or "population" in value or not set(value) <= QUERY_KEYS:
        return None
    return value if any(isinstance(value.get(key), list) for key in SHAPE_KEYS) else None


def _markers_above(*, lines: list[str], fence: int) -> list[str]:
    above = [line for line in lines[:fence] if line.strip()][-MARKER_REACH:]
    return [match.group(0) for line in above if (match := EXEMPT_RE.search(line))]


def examples_in(*, page: str, text: str) -> list[UnrootedExample]:
    lines = text.split("\n")
    found: list[UnrootedExample] = []
    index = 0
    while index < len(lines):
        opening = OPEN_RE.match(lines[index])
        if opening is None:
            index += 1
            continue
        end = next((i for i in range(index + 1, len(lines)) if CLOSE_RE.match(lines[i])), len(lines))
        indent = len(opening.group("indent"))
        body = "\n".join(line[indent:] for line in lines[index + 1:end])
        try:
            query = _unrooted_query(json.loads(body))
        except ValueError:
            query = None
        if query is not None:
            markers = _markers_above(lines=lines, fence=index)
            found.append(UnrootedExample(page=page, line=index + 1, query=query, exempt=bool(markers),
                                         needs_setup=any("needs-setup" in marker for marker in markers)))
        index = end + 1
    return found


def _all_examples() -> list[UnrootedExample]:
    return [example for page in _pages()
            for example in examples_in(page=page, text=(REPO_ROOT / page).read_text(encoding="utf-8"))]


EXAMPLES = _all_examples()


def test_the_docs_hold_examples_without_a_population() -> None:
    assert len([e for e in EXAMPLES if not e.exempt]) > 30


@pytest.mark.parametrize("example", [e for e in EXAMPLES if not e.exempt], ids=lambda e: e.label)
def test_example_without_population_returns_rows(example: UnrootedExample, doc_demo_storage: YAMLStorage) -> None:
    reason = query_failure(storage=doc_demo_storage, query=example.query)
    assert reason is None, f"{example.label}: {reason}"


@pytest.mark.parametrize("example", [e for e in EXAMPLES if e.needs_setup], ids=lambda e: e.label)
def test_exempt_example_really_needs_setup(example: UnrootedExample, doc_demo_storage: YAMLStorage) -> None:
    """A marker on a query that runs on the plain demo would hide a later break: remove the marker."""
    reason = query_failure(storage=doc_demo_storage, query=example.query)
    assert reason is not None, f"{example.label}: runs on the demo, so it needs no exemption marker"


def test_a_marked_block_is_exempt() -> None:
    text = '<!-- doc-check: needs-setup -->\n```json\n{"metrics": ["sales.revenue"]}\n```\n'
    assert [(e.exempt, e.needs_setup) for e in examples_in(page="p.md", text=text)] == [(True, True)]


def test_an_unmarked_block_is_checked() -> None:
    text = 'Prose.\n\n```json\n{"query": {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}}\n```\n'
    found = examples_in(page="p.md", text=text)
    assert [(e.line, e.exempt) for e in found] == [(3, False)]
    assert found[0].query == {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}


def test_a_response_or_a_rooted_query_is_not_an_example() -> None:
    response = '```json\n{"data": [], "attributes": {"dimensions": {}, "metrics": {}}}\n```\n'
    rooted = '```json\n{"population": "orders", "metrics": ["count(orders.*)"]}\n```\n'
    assert examples_in(page="p.md", text=response + rooted) == []


def test_pages_cover_the_concept_pages() -> None:
    assert "docs/concepts/queries.md" in _pages()
    assert not any(Path(page).name == "CLAUDE.md" for page in _pages())
