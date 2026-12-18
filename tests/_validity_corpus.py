"""Documents whose Ossie validity errors are pinned: the format-freeze and Ossie corpora, each with seeded mutations.

``python -m tests._validity_corpus`` rewrites ``tests/fixtures/validity_composition.json`` from the current
``ossie_validity_errors``; it was recorded before the validity check was split into pieces.
"""

from __future__ import annotations

import copy
import json
import random
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from slayer.core.document_text import parse_document_text
from slayer.core.errors import ModelResolutionError, UnreadableDocumentError
from slayer.core.semantic_model import ossie_validity_errors
from slayer.storage.stored_layout import classify, resolve
from tests._ossie_gate import corpus_root
from tests._per_file_fixtures import stored_yaml

FIXTURES = Path(__file__).parent / "fixtures"
GOLDEN = FIXTURES / "validity_composition.json"


def _documents() -> Iterator[tuple[str, Any]]:
    freeze = stored_yaml(FIXTURES / "format_freeze" / "yaml" / "semantic_models" / "shop")
    for name, file in sorted(classify(freeze).models.items()):
        try:
            yield f"format_freeze/{name}", resolve(freeze, file).document
        except ModelResolutionError:
            continue
    for path in sorted(corpus_root().rglob("*.yaml")):
        try:
            yield f"ossie_corpus/{path.relative_to(corpus_root())}", parse_document_text(path.read_text(encoding="utf-8"))
        except (UnreadableDocumentError, UnicodeDecodeError):
            continue


def _listed(doc: Any, key: str) -> list[Any]:
    value = doc.get(key) if isinstance(doc, dict) else None
    return value if isinstance(value, list) else []


def _reordered(doc: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    out = copy.deepcopy(doc)
    for key in ("datasets", "relationships", "metrics"):
        rng.shuffle(_listed(out, key))
    for dataset in _listed(out, "datasets"):
        for key in ("fields", "metrics"):
            rng.shuffle(_listed(dataset, key))
    return out


def _schema_and_extension(doc: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(doc)
    datasets = _listed(out, "datasets")
    if datasets and isinstance(datasets[0], dict):
        datasets[0]["unexpected"] = 1
        datasets[0]["fields"] = "not a list"
    out["nonportable_extensions"] = [{"vendor_name": "SLAYER", "data": "{not json"}]
    return out


def _semantic(doc: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    out = copy.deepcopy(doc)
    datasets = [d for d in _listed(out, "datasets") if isinstance(d, dict)]
    if datasets:
        twin = copy.deepcopy(rng.choice(datasets))
        twin["name"] = str(twin.get("name")).upper()
        out["datasets"].append(twin)
        name = datasets[0].get("name")
        out.setdefault("relationships", []).append(
            {"name": "probe", "from": name, "to": "nowhere", "from_columns": ["a"], "to_columns": ["a", "b"]})
    return out


def cases() -> Iterator[tuple[str, Any]]:
    """Each pinned document by id."""
    for name, doc in _documents():
        yield name, doc
        if not isinstance(doc, dict):
            continue
        rng = random.Random(name)
        yield f"{name}#shape", {**doc, "datasets": "not a list"}
        yield f"{name}#schema", _schema_and_extension(doc)
        yield f"{name}#reordered", _reordered(doc, rng)
        yield f"{name}#semantic", _semantic(doc, rng)


def errors() -> dict[str, list[str]]:
    return {name: ossie_validity_errors(doc) for name, doc in cases()}


if __name__ == "__main__":
    GOLDEN.write_text(json.dumps(errors(), indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
