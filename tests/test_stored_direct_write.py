"""A save into text SLayer wrote itself writes the new canonical dump directly, without the comment-preserving merge."""

from __future__ import annotations

import copy
import random
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from ruamel.yaml import YAML

from slayer.core.document_text import edit_text, parse_document_text
from slayer.storage import stored_layout
from slayer.storage.stored_layout import dump
from tests._stored_format_fixtures import DS, STORAGES, store_with_datasource, table_dataset

CORPUS = Path(__file__).parent / "fixtures" / "format_freeze"
AMBIGUOUS = ["1e3", "1E3", "0o17", "no", "yes", "~", "null", "1.0", "2024-01-01", "", "#x", "- a", " lead", "a: b",
             "line1\nline2\n", "é 中文", "x" * 300, None, [], {}, [{"k": []}], {"n": {"m": None}}, 7, 2.5, True]
AUTHORED = """\
# a model someone wrote by hand
version: "1.0"
name: authored  # its name
datasets:
  - name: orders   # the fact table
    source: shop.orders
"""


@pytest.fixture
def merges(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """One entry per comment-preserving merge (``edit_text``) a stored write plans, and per ruamel load."""
    calls: list[int] = []
    real_edit, real_load = stored_layout.edit_text, YAML.load
    monkeypatch.setattr(stored_layout, "edit_text", lambda text, edit: calls.append(1) or real_edit(text, edit))
    monkeypatch.setattr(YAML, "load", lambda self, stream: calls.append(1) or real_load(self, stream))
    return calls


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_save_into_slayer_written_text_does_no_merge(kind: str, tmp_path: Path, merges: list[int]) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("orders"), _validate=False)
    await storage.save_dataset(table_dataset("customers"), _validate=False)
    merges.clear()
    await storage.save_dataset(table_dataset("orders").model_copy(update={"description": "changed"}), _validate=False)
    assert merges == []
    found = await storage.get_dataset("orders", data_source=DS)
    assert found is not None
    assert found.description == "changed"


def _edits(rng: random.Random) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """A seeded change: a value set, a list item appended or a key dropped somewhere in the document."""
    op, pick, value = rng.choice(["set", "append", "drop"]), rng.random(), rng.choice(AMBIGUOUS)

    def edit(doc: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(doc)
        targets = [out]
        stack: list[Any] = [out]
        while stack:
            node = stack.pop()
            for child in node.values() if isinstance(node, dict) else node if isinstance(node, list) else []:
                if isinstance(child, dict):
                    targets.append(child)
                stack.append(child)
        target = targets[int(pick * len(targets))]
        lists = [k for k, v in target.items() if isinstance(v, list)]
        if op == "append" and lists:
            target[lists[int(pick * len(lists))]].append(value)
        elif op == "drop" and len(target) > 1:
            del target[list(target)[int(pick * len(target))]]
        else:
            target[f"k{int(pick * 1000)}"] = value
        return out

    return edit


def _canonical_texts() -> list[str]:
    return [dump(parse_document_text(p.read_text(encoding="utf-8"))) for p in sorted(CORPUS.rglob("*.yaml"))]


@pytest.mark.parametrize("seed", range(3))
def test_a_direct_write_differs_from_the_merge_only_on_edited_lines(seed: int) -> None:
    for i, text in enumerate(_canonical_texts()):
        held = parse_document_text(text)
        before = set(text.splitlines())
        for step in range(30):
            wanted = _edits(random.Random(f"{seed}-{i}-{step}"))(held)
            direct = stored_layout.rewritten(text, held=held, wanted=wanted)
            merged = edit_text(text, lambda _doc, w=wanted: w)
            assert parse_document_text(direct) == wanted
            assert {ln for ln in set(direct.splitlines()) ^ set(merged.splitlines()) if ln in before} == set()


@pytest.mark.parametrize("value", AMBIGUOUS, ids=repr)
def test_an_ambiguous_scalar_written_directly_reads_back(value: Any) -> None:
    text = _canonical_texts()[0]
    held = parse_document_text(text)
    wanted = {**held, "probe": value}
    assert parse_document_text(stored_layout.rewritten(text, held=held, wanted=wanted)) == wanted


def test_text_another_tool_wrote_keeps_its_comments() -> None:
    held = parse_document_text(AUTHORED)
    wanted = {**held, "description": "edited"}
    out = stored_layout.rewritten(AUTHORED, held=held, wanted=wanted)
    assert "# a model someone wrote by hand" in out
    assert "# the fact table" in out
    assert parse_document_text(out) == wanted
