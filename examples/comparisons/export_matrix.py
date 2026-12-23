"""Export the feature matrix (matrix.yaml) with each row's probes (probes.yaml) to matrix.json.

matrix.json feeds the comparison post on motley.ai. Cell text is rendered from inline markdown to HTML here, so the site
only lays it out. Run after editing matrix.yaml or probes.yaml; --check only reports whether matrix.json is stale.
"""

import argparse
import html
import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Any, Dict, List, Set

import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
MATRIX = HERE / "matrix.yaml"
PROBES = HERE / "probes.yaml"
OUT = HERE / "matrix.json"
REPO = "https://github.com/MotleyAI/slayer"


def probe_ref(version: str) -> str:
    """The branch matrix.json links into: `1.x` for 1.* releases, else `main`."""
    return "1.x" if int(version.split(".")[0]) < 2 else "main"


REF = probe_ref(tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"])
PROBES_URL = f"{REPO}/blob/{REF}/examples/comparisons/probes.yaml"

TOOLS = [("slayer", "SLayer"), ("malloy", "Malloy"), ("cube", "Cube Core"), ("metricflow", "MetricFlow v1"),
         ("metricflow_v2", "MetricFlow v2")]
ENGINES = {"slayer": "SLayer", "malloy": "Malloy", "cube": "Cube", "metricflow": "MetricFlow v1",
           "metricflow_v2": "MetricFlow v2"}
RANK = {"yes": 3, "partial": 2, "no": 1, "unknown": 0}
ORIGINS = set(ENGINES.values()) | {"all"}
TOOL_FIELDS = {"key", "label", "version", "prerelease"}
VERIFIED = re.compile(r"\bverified\b", re.IGNORECASE)
SAFE_URL = re.compile(r"(https?://|/|#)")


def _link(m: re.Match) -> str:
    url = html.unescape(m.group(2))
    if not SAFE_URL.match(url):
        return m.group(0)
    return f'<a href="{html.escape(url)}">{m.group(1)}</a>'


def inline(text: str) -> str:
    """Inline markdown (`code`, **bold**, *italic*, [text](url)) to HTML; only http(s) and site-relative links."""
    out = []
    for part in re.split(r"(`[^`]*`)", text):
        if part.startswith("`") and part.endswith("`") and len(part) > 1:
            out.append(f"<code>{html.escape(part[1:-1], quote=False)}</code>")
            continue
        p = html.escape(part, quote=False)
        p = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", p)
        p = re.sub(r"(?<![\w*])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])", r"<i>\1</i>", p)
        out.append(p)
    joined = "".join(out)
    return re.sub(r"\[([^\]]+)\]\(([^)\s]+)\)", _link, joined)


def load_probes(row_ids: Set[str]) -> Dict[str, List[Dict[str, str]]]:
    """Each matrix row's probes as {engine, id, url}, linking the probe's line in probes.yaml."""
    text = PROBES.read_text()
    lines = {m.group(1): text[:m.start()].count("\n") + 1 for m in re.finditer(r"^ {2}- id: (\S+)$", text, re.M)}
    by_row: Dict[str, List[Dict[str, str]]] = {}
    for p in yaml.safe_load(text)["probes"]:
        if p["row"] not in row_ids:
            sys.exit(f"probe {p['id']}: row {p['row']} is not in matrix.yaml")
        for key, engine in ENGINES.items():
            if key in p:
                by_row.setdefault(p["row"], []).append(
                    {"engine": engine, "id": p["id"], "url": f"{PROBES_URL}#L{lines[p['id']]}"})
    return by_row


def cell(c: Dict[str, Any]) -> Dict[str, str]:
    out = {"verdict": c["verdict"]}
    for key in ("how", "text", "caveat"):
        if c.get(key):
            out[key] = inline(c[key])
    return out


def validate(matrix: Dict[str, Any], by_row: Dict[str, List[Dict[str, str]]]) -> None:  # NOSONAR(S3776) — flat list of example-script checks
    tools = matrix.get("tools", [])
    if [t.get("key") for t in tools] != [key for key, _ in TOOLS] or any(set(t) != TOOL_FIELDS for t in tools):
        sys.exit(f"matrix.yaml tools: one entry per tool in order {[key for key, _ in TOOLS]}, fields {sorted(TOOL_FIELDS)}")
    groups = {g["name"] for g in matrix["groups"]}
    ids = [r["id"] for r in matrix["rows"]]
    if len(ids) != len(set(ids)):
        sys.exit("duplicate row ids in matrix.yaml")
    for r in matrix["rows"]:
        if r["group"] not in groups or r["origin"] not in ORIGINS:
            sys.exit(f"{r['id']}: unknown group or origin")
        probed = {p["engine"] for p in by_row.get(r["id"], [])}
        for key, _ in TOOLS:
            if key not in r:
                sys.exit(f"{r['id']}.{key}: missing cell")
            if r[key]["verdict"] not in RANK:
                sys.exit(f"{r['id']}.{key}: verdict must be one of {list(RANK)}")
            said = " ".join(str(r[key].get(f) or "") for f in ("how", "text", "caveat"))
            if VERIFIED.search(said) and ENGINES[key] not in probed:
                sys.exit(f"{r['id']}.{key}: says verified, but no probe on the row has a {key} block")


def export() -> str:
    matrix = yaml.safe_load(MATRIX.read_text())
    by_row = load_probes({r["id"] for r in matrix["rows"]})
    validate(matrix, by_row)
    rows = []
    for r in matrix["rows"]:
        best = max(RANK[r[key]["verdict"]] for key, _ in TOOLS)
        rows.append({
            "id": r["id"],
            "group": r["group"],
            "name": inline(r["name"]),
            "intent": inline(r["intent"]),
            "origin": r["origin"],
            "cells": {key: cell(r[key]) for key, _ in TOOLS},
            "leaders": [key for key, _ in TOOLS if RANK[r[key]["verdict"]] == best],
            "comment": inline(r["comment"]),
            "probes": by_row.get(r["id"], []),
        })
    data = {
        "source": f"{REPO}/tree/{REF}/examples/comparisons",
        "tools": matrix["tools"],
        "groups": matrix["groups"],
        "rows": rows,
    }
    return json.dumps(data, indent=1, ensure_ascii=False) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--check", action="store_true", help="exit 1 if matrix.json is out of date, without writing")
    args = ap.parse_args()
    updated = export()
    if OUT.exists() and OUT.read_text() == updated:
        return 0
    if args.check:
        print(f"{OUT.relative_to(ROOT)} is out of date; run python {Path(__file__).relative_to(ROOT)}")
        return 1
    OUT.write_text(updated)
    print(f"updated {OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
