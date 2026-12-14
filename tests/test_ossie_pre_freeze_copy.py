"""The SLayer-owned copy of the pre-freeze Ossie fixtures the ontology feature tests load."""

from __future__ import annotations

import hashlib
from pathlib import Path

import yaml

COPY = Path(__file__).parent / "fixtures" / "ossie_pre_freeze"
PRE_FREEZE = "044de3fc02edaed82c86d17ae5ac2d08504c4b43"


def _blob_sha(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


def _provenance() -> dict[str, object]:
    return yaml.safe_load((COPY / "provenance.yaml").read_text(encoding="utf-8"))


def test_the_copy_names_the_pre_freeze_commit() -> None:
    provenance = _provenance()
    assert provenance["repository"] == "apache/ossie"
    assert provenance["commit"] == PRE_FREEZE
    assert provenance["files"]


def test_every_copied_file_is_its_pre_freeze_blob() -> None:
    files = _provenance()["files"]
    assert isinstance(files, dict)
    assert {p: _blob_sha((COPY / p).read_bytes()) for p in files} == files


def test_the_copy_holds_only_listed_files() -> None:
    files = _provenance()["files"]
    assert isinstance(files, dict)
    on_disk = {p.relative_to(COPY).as_posix() for p in COPY.rglob("*") if p.is_file()} - {"provenance.yaml"}
    assert on_disk == set(files)
