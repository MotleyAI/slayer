"""Spec: compatibility/ossie-compliance › The compliance page states what the gate proves.

Its lists, per-engine Layer 1 and Layer 2 counts and claims equal the gate's declarations, and it names the vendored
release tag and commit. It pins the vendored revision, so it does not run against another corpus root.
"""

from __future__ import annotations

import os
import re
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

import tests._ossie_gate_suite as suite
import tests._ossie_l2_appendix as appendix
from tests._dev2220_compliance_gaps import GAPS, REVISION
from tests._dev2446_required_manifest import ROWS
from tests._ossie_gate import CORPUS_ENV, DISPLAY, TIER1, Declared, corpus_root, expand, gap, passes
from tests._ossie_gate_suite import case_state, cases, query_cases

pytestmark = pytest.mark.skipif(bool(os.environ.get(CORPUS_ENV)),
                                reason="the page pins the vendored revision; another corpus root is not it")

PAGE = Path(__file__).resolve().parent.parent / "docs" / "interfaces" / "ossie-compliance.md"
CAVEAT = "Expressions inside a query are subject to the listed Layer 1 gaps."
#: The Layer 2 section says measures are discoverable, in either word order.
_MEASURES_DISCOVERABLE = re.compile(r"(?is)\bmeasures?\b[^.|]*\bdiscover|\bdiscover\w*\b[^.|]*\bmeasures?\b")
#: A listed row: a backticked construct or case first, its status last.
_LISTED = re.compile(r"^\|\s*`([^`]+)`\s*\|.*\|\s*(planned|refused)\s*\|\s*$")
_COUNTS = re.compile(r"^\|\s*([^|]+?)\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*$")


def page_text() -> str:
    return PAGE.read_text(encoding="utf-8")


def listed(text: str, status: str) -> set[str]:
    return {m.group(1) for line in text.splitlines() if (m := _LISTED.match(line)) and m.group(2) == status}


def page_counts(text: str) -> dict[str, tuple[int, int, int]]:
    """Database → (pass, refused, gap) from the Layer 1 counts table."""
    names = set(DISPLAY.values())
    return {m.group(1): (int(m.group(2)), int(m.group(3)), int(m.group(4)))
            for line in text.splitlines() if (m := _COUNTS.match(line)) and m.group(1) in names}


def section(text: str, layer: str) -> str:
    """The page's ``## Layer <layer>`` section, up to the next ``## `` heading."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith(f"## Layer {layer}"))
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    return "\n".join(lines[start:end])


def summary_row(text: str, layer: str) -> list[str]:
    """The summary table's cells for ``layer`` (``1.`` / ``2.`` / ``3.``)."""
    row = next(line for line in text.splitlines() if line.startswith(f"| {layer} "))
    return [c.strip() for c in row.strip().strip("|").split("|")]


def declared_counts(engine: str) -> tuple[int, int, int]:
    states = Counter(r.state(engine).state for r in ROWS)
    return states["pass"], states["refused"], states["gap"]


def full_layer1() -> bool:
    return all(r.state(e).state == "pass" for r in ROWS if r.required for e in TIER1)


def layer2_declarations() -> dict[str, dict[str, Declared]]:
    """Page id → engine → state, for every query case, Appendix A example, generated family and the
    exact-aggregates case."""
    out = {name: expand(name, states) for name, states in suite.QUERY_CASE_STATES.items()}
    out |= {name: expand(name, states) for name, states in appendix.EXAMPLE_STATES.items()}
    out |= {f"generated-{family}": expand(family, states) for family, states in suite.GENERATED_FAMILY_STATES.items()}
    out |= {name: expand(name, states) for name, states in suite.EXACT_AGGREGATE_STATES.items()}
    return out


def layer2_listed(state: str) -> set[str]:
    return {name for name, cells in layer2_declarations().items() if any(d.state == state for d in cells.values())}


def layer2_counts(engine: str) -> tuple[int, int, int]:
    states = Counter(suite.query_case_state(c.name, engine).state for c in query_cases())
    return states["pass"], states["refused"], states["gap"]


def layer2_claimed(declarations: dict[str, dict[str, Declared]]) -> set[str]:
    """The databases Layer 2 is claimed on: every Layer 2 cell there passes."""
    return {DISPLAY[e] for e in TIER1 if all(cells[e].state == "pass" for cells in declarations.values())}


def test_the_page_lists_exactly_the_gaps() -> None:
    gaps = ({r.form for r in ROWS for s in r.states if s.state == "gap"} | {g.case for g in GAPS}
            | layer2_listed("gap") | layer3_listed("gap"))
    page = listed(page_text(), "planned")
    assert sorted(page - gaps) == [], "page rows without a declared gap"
    assert sorted(gaps - page) == [], "declared gaps without a page row"


def test_the_page_lists_exactly_the_refusals() -> None:
    layer3_refusals = {name for name, cells in layer3_declarations().items()
                       if any(d.default_refusal is not None for d in cells.values())}
    refusals = ({r.form for r in ROWS for s in r.states if s.state == "refused"} | layer2_listed("refused")
                | layer3_refusals)
    assert listed(page_text(), "refused") == refusals


def test_the_page_counts_each_engines_layer1_cells() -> None:
    assert page_counts(section(page_text(), "1")) == {DISPLAY[e]: declared_counts(e) for e in TIER1}


def test_the_page_counts_each_engines_layer2_query_cases() -> None:
    assert page_counts(section(page_text(), "2")) == {DISPLAY[e]: layer2_counts(e) for e in TIER1}


def test_the_layer2_section_lists_exactly_its_planned_and_refused_rows() -> None:
    """Every planned or refused query case, Appendix A example, generated join family and exact-aggregates case."""
    layer2 = section(page_text(), "2")
    assert listed(layer2, "planned") == layer2_listed("gap")
    assert listed(layer2, "refused") == layer2_listed("refused")
    assert not re.search(r"\b[A-Z]{2,5}-\d+\b", layer2), "the page names cases, not issues"


def test_the_layer2_claim_rule() -> None:
    every = {"x": expand("x", (Declared(),))}
    one_gap = {"x": expand("x", (Declared(state="gap", engines=frozenset({"mysql"})), Declared(
        engines=frozenset(e for e in TIER1 if e != "mysql"))))}
    assert layer2_claimed(every) == set(DISPLAY.values())
    assert layer2_claimed(one_gap) == set(DISPLAY.values()) - {"MySQL"}


def test_an_exact_aggregates_gap_withdraws_the_layer2_claim(monkeypatch: pytest.MonkeyPatch) -> None:
    """The database leaves the claim and the case is listed planned; the query-case counts do not move."""
    counts = {e: layer2_counts(e) for e in TIER1}
    monkeypatch.setitem(suite.EXACT_AGGREGATE_STATES, suite.EXACT_AGGREGATES, (
        gap("DEV-0000", AssertionError, "mysql"), passes(*(e for e in TIER1 if e != "mysql"))))
    assert layer2_claimed(layer2_declarations()) == set(DISPLAY.values()) - {"MySQL"}
    assert layer2_listed("gap") == {"exact-aggregates"}
    assert {e: layer2_counts(e) for e in TIER1} == counts


def test_the_layer2_claim_follows_the_declarations() -> None:
    """The Layer 2 claim names every database on which every Layer 2 cell passes."""
    _, claim, certified = summary_row(page_text(), "2.")
    layer2 = section(page_text(), "2")
    claimed = layer2_claimed(layer2_declarations())
    if claimed:
        assert 'conformance="ossie"' in claim
        assert {name.strip() for name in certified.split(",")} == claimed
        assert CAVEAT in layer2
    else:
        assert (claim, certified) == ("not claimed", "—")
    assert ("Layer 2 is not claimed" in layer2) == (claimed != set(DISPLAY.values()))


def test_measure_discovery_is_delivered_and_no_longer_open() -> None:
    layer2 = section(page_text(), "2")
    assert "l2-measure-discovery" not in listed(layer2, "planned")
    assert _MEASURES_DISCOVERABLE.search(layer2)
    assert "SQL API" in layer2
    assert "Flight SQL" in layer2


def layer3_declarations() -> dict[str, dict[str, Declared]]:
    """Wide-table case → engine → state."""
    return {c.name: {e: case_state(c.name, e) for e in TIER1} for c in cases()}


def layer3_listed(state: str) -> set[str]:
    return {name for name, cells in layer3_declarations().items() if any(d.state == state for d in cells.values())}


def layer3_claimed(declarations: dict[str, dict[str, Declared]]) -> set[str]:
    """The databases Layer 3 is claimed on: every wide-table cell there passes."""
    return {DISPLAY[e] for e in TIER1 if all(cells[e].state == "pass" for cells in declarations.values())}


def test_the_page_has_a_motherduck_column() -> None:
    """Spec scenario: The page has a MotherDuck column."""
    assert page_counts(section(page_text(), "1"))["MotherDuck"] == declared_counts("motherduck")
    assert page_counts(section(page_text(), "2"))["MotherDuck"] == layer2_counts("motherduck")


def test_the_page_has_a_spark_column() -> None:
    """Spec scenario: The page has a Spark column."""
    assert page_counts(section(page_text(), "1"))["Spark"] == declared_counts("spark")
    assert page_counts(section(page_text(), "2"))["Spark"] == layer2_counts("spark")


@pytest.mark.parametrize(("layer", "claimed"), [("2.", lambda: layer2_claimed(layer2_declarations())),
                                                ("3.", lambda: layer3_claimed(layer3_declarations()))])
def test_the_claims_name_all_fifteen_databases(layer: str, claimed: Callable[[], set[str]]) -> None:
    """Spec scenarios: The Layer 2 / Layer 3 claim names every database."""
    _, _, certified = summary_row(page_text(), layer)
    assert claimed() == set(DISPLAY.values())
    assert len(claimed()) == 15
    assert {"MotherDuck", "Oracle", "Spark", "Redshift"} <= claimed()
    assert {name.strip() for name in certified.split(",")} == claimed()


def test_the_layer3_claim_rule() -> None:
    every = {"a01": expand("a01", (Declared(),))}
    one_gap = {**every, "a27": expand("a27", (Declared(state="gap", engines=frozenset({"mysql"})), Declared(
        engines=frozenset(e for e in TIER1 if e != "mysql"))))}
    everywhere = {**every, "a28": expand("a28", (Declared(state="gap"),))}
    assert layer3_claimed(every) == set(DISPLAY.values())
    assert layer3_claimed(one_gap) == set(DISPLAY.values()) - {"MySQL"}
    assert layer3_claimed(everywhere) == set()


def test_the_layer3_claim_follows_the_declarations() -> None:
    """The Layer 3 claim names every database; Layer 3 is not claimed while a case is planned."""
    _, claim, certified = summary_row(page_text(), "3.")
    layer3 = section(page_text(), "3")
    claimed = layer3_claimed(layer3_declarations())
    if claimed:
        assert 'conformance="ossie"' in claim
        assert {name.strip() for name in certified.split(",")} == claimed
        assert CAVEAT in layer3
    else:
        assert (claim, certified) == ("not claimed", "—")
    assert ("Layer 3 is not claimed" in layer3) == (claimed != set(DISPLAY.values()))


def test_the_layer3_section_lists_exactly_its_planned_cases() -> None:
    layer3 = section(page_text(), "3")
    assert listed(layer3, "planned") == layer3_listed("gap")
    assert not re.search(r"\b[A-Z]{2,5}-\d+\b", layer3), "the page names cases, not issues"


def test_the_layer3_section_lists_exactly_its_default_refusals() -> None:
    """A case whose default-conformance run is a declared refusal is listed refused."""
    refused = {name for name, cells in layer3_declarations().items()
               if any(d.default_refusal is not None for d in cells.values())}
    assert refused
    assert listed(section(page_text(), "3"), "refused") == refused


def test_the_page_names_fifteen_tier1_databases() -> None:
    assert len(TIER1) == len(DISPLAY) == 15
    assert len({name.strip() for name in summary_row(page_text(), "3.")[2].split(",")}) == 15
    assert set(page_counts(section(page_text(), "1"))) == set(page_counts(section(page_text(), "2"))) == set(
        DISPLAY.values())


def test_the_page_names_oracles_releases_and_its_empty_text_rule() -> None:
    """Spec scenario: The page names Oracle's releases."""
    lines = [line for line in page_text().splitlines() if "Oracle" in line]
    assert any(all(r in line for r in ("18c", "21c", "23ai")) for line in lines), "the page names no Oracle release"
    assert any("empty" in line and "NULL" in line for line in lines), "the page states no Oracle empty-text rule"


def test_the_full_layer1_claim_follows_the_gaps() -> None:
    """Full Layer 1 is claimed if and only if no REQUIRED cell is a gap or a refusal."""
    claim = summary_row(page_text(), "1.")[1].lower()
    assert ("full" in claim) == full_layer1()


def test_page_rows_are_read() -> None:
    text = ("| `NVL` | `NVL(a, b)` | planned |\n| `RADIANS` | `RADIANS(180)` | refused |\n| `x` | supported |\n"
            "| case | prose | planned |\n| SQLite | 3 | 1 | 2 |\n| Other | 1 | 1 | 1 |")
    assert listed(text, "planned") == {"NVL"}
    assert listed(text, "refused") == {"RADIANS"}
    assert page_counts(text) == {"SQLite": (3, 1, 2)}
    page = "# P\n## Layer 1: a\n| SQLite | 1 | 0 | 0 |\n## Layer 2: b\n| SQLite | 2 | 0 | 1 |\n## Layer 3: c\n"
    assert page_counts(section(page, "1")) == {"SQLite": (1, 0, 0)}
    assert page_counts(section(page, "2")) == {"SQLite": (2, 0, 1)}


def provenance() -> dict[str, Any]:
    return yaml.safe_load((corpus_root() / "provenance.yaml").read_text(encoding="utf-8"))


def test_the_page_and_the_cases_cite_the_vendored_revision() -> None:
    commit = provenance()["commit"]
    assert commit.startswith(REVISION), "re-vendored: review the compliance claims and gap cases, then bump REVISION"
    assert REVISION in page_text()


def release_problems(page: str, pinned: dict[str, Any]) -> list[str]:
    """Why ``page`` does not name the release tag (when ``pinned`` has one) and the commit ``pinned`` names."""
    problems = [] if f"`{pinned['commit']}`" in page else [f"the page does not name commit {pinned['commit']}"]
    if pinned.get("tag"):
        problems += [] if f"`{pinned['tag']}`" in page else [f"the page does not name release tag {pinned['tag']}"]
    return problems


RC1 = {"commit": "1" * 40, "tag": "apache-ossie-0.3.0-incubating-rc1"}
FINAL = {"commit": "2" * 40, "tag": "apache-ossie-0.3.0-incubating"}


def test_the_page_check_follows_the_pinned_release() -> None:
    """The page names the pinned release, through the RC1 → release move."""
    rc1_page = f"Measured against `{RC1['tag']}`, commit `{RC1['commit']}`."
    final_page = f"Measured against `{FINAL['tag']}`, commit `{FINAL['commit']}`."
    assert release_problems(rc1_page, RC1) == []
    assert len(release_problems(rc1_page, FINAL)) == 2
    assert release_problems(final_page, FINAL) == []
    assert release_problems(f"commit `{RC1['commit']}`", RC1) == [f"the page does not name release tag {RC1['tag']}"]
    assert release_problems(f"commit `{RC1['commit']}`", {"commit": RC1["commit"]}) == []


def test_the_page_names_the_pinned_release() -> None:
    assert release_problems(page_text(), provenance()) == []
