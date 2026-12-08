"""The files vendored beside the managed corpus are the ones their provenance lists, byte for byte."""

from __future__ import annotations

import hashlib
import json

import yaml

from tests._dev2476_fixtures import FORMULA_FIXTURES

PROVENANCE = yaml.safe_load((FORMULA_FIXTURES / "provenance.yaml").read_text(encoding="utf-8"))
OWN = {"provenance.yaml", "formulas.json"}


def blob_sha(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


def test_every_file_is_listed_with_its_upstream_blob() -> None:
    listed = {f"{source['directory']}{path}": sha for source in PROVENANCE["sources"]
              for path, sha in source["files"].items()}
    found = {p.relative_to(FORMULA_FIXTURES).as_posix(): blob_sha(p.read_bytes())
             for p in FORMULA_FIXTURES.rglob("*") if p.is_file() and "__pycache__" not in p.parts}
    assert {k: v for k, v in found.items() if k not in OWN} == listed


def test_each_source_names_its_commit() -> None:
    assert [(s["repository"], len(s["commit"])) for s in PROVENANCE["sources"]] == [
        ("apache/ossie", 40), ("apache/ossie-converters", 40)]


def test_the_recorded_verdicts_are_read_or_rejected() -> None:
    rows = json.loads((FORMULA_FIXTURES / "formulas.json").read_text(encoding="utf-8"))
    assert {row["verdict"] for row in rows} == {"read", "rejected"}
    assert all(("message" in row) == (row["verdict"] == "rejected") for row in rows)
    assert len({(row["formula"], row["mapping"]) for row in rows}) == len(rows) > 100
