"""Real open-source LookML projects import without raising, and each one's report equals its pinned report
(tests/fixtures/lookml_real/README.md lists the projects and their licences).

A pin changes only when the importer's coverage does: rerun with ``SLAYER_BLESS_LOOKML=1`` and review the diff."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from tests._lookml_fixtures import SHOP_DS, run_import

REAL = Path(__file__).parent / "fixtures" / "lookml_real"
#: Each project with the Looker connections its models declare.
PROJECTS = {
    "thelook_event": ("looker-private-demo",),
    "looker_skills": ("thelook_events",),
    "cloud_sql_observability": ("mysql", "looker-block-test"),
}


@pytest.mark.parametrize("name", list(PROJECTS))
def test_a_real_project(tmp_path: Path, name: str) -> None:
    args = [part for connection in PROJECTS[name] for part in ("--connection", f"{connection}={SHOP_DS}")]
    imported = run_import(REAL / name, tmp_path, args=args)
    assert imported.names(), imported.stdout
    pin = REAL / f"{name}.report.json"
    got = json.dumps(list(imported.report), indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    if os.environ.get("SLAYER_BLESS_LOOKML"):
        pin.write_text(got, encoding="utf-8")
    assert pin.exists(), f"no pinned report for {name}: rerun with SLAYER_BLESS_LOOKML=1"
    assert got == pin.read_text(encoding="utf-8")
