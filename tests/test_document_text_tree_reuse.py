"""``edit_text`` reuses the round-trip tree of the text it last wrote instead of loading that text again."""

from __future__ import annotations

import copy
import random
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from ruamel.yaml import YAML

import slayer.core.document_text as document_text
from slayer.core.document_text import edit_list_items, edit_text, parse_document_text

Edit = Callable[[dict[str, Any]], dict[str, Any]]
CORPUS = Path(__file__).parent / "fixtures" / "format_freeze" / "yaml" / "semantic_models" / "shop"
COMMENTED = """\
# a hand-written model
name: commented  # its name
items:
  - name: a   # first
    v: 1
  # between the items
  - name: b
    v: 2
meta:
  owner: x  # who owns it
"""


@pytest.fixture
def loads(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """One entry per ruamel ``YAML.load``."""
    calls: list[int] = []
    real = YAML.load

    def counted(self: YAML, stream: Any) -> Any:
        calls.append(1)
        return real(self, stream)

    monkeypatch.setattr(YAML, "load", counted)
    return calls


def without_reuse(monkeypatch: pytest.MonkeyPatch, text: str, edit: Edit) -> str:
    """``edit_text`` with the tree cache off (``_TREE_CACHE_SIZE`` 0 keeps nothing)."""
    with monkeypatch.context() as m:
        m.setattr(document_text, "_TREE_CACHE_SIZE", 0, raising=False)
        return edit_text(text, edit)


def appended(item: Any, *, key: str = "items") -> Edit:
    return lambda doc: {**doc, key: [*doc[key], item]}


def with_key(key: str, value: Any) -> Edit:
    return lambda doc: {**doc, key: value}


def test_re_editing_a_written_text_loads_no_tree(monkeypatch: pytest.MonkeyPatch, loads: list[int]) -> None:
    seed = "name: reuse-hit\nitems:\n- a\n- b\n"
    first_text = "name: reuse-hit\nitems:\n- a\n- b\n- c\n"
    expected = without_reuse(monkeypatch, first_text, appended("d"))
    assert edit_text(seed, appended("c")) == first_text
    loads.clear()
    assert edit_text(first_text, appended("d")) == expected
    assert loads == []


def test_an_indent_mismatch_loads_afresh(monkeypatch: pytest.MonkeyPatch, loads: list[int]) -> None:
    seed = "a:\n    b: 1\nreuse: indent\n"
    first_text = "a:\n  b: 2\nreuse: indent\n"
    second = with_key("c", ["x", "y"])
    expected = without_reuse(monkeypatch, first_text, second)
    assert edit_text(seed, with_key("a", {"b": 2})) == first_text
    loads.clear()
    assert edit_text(first_text, second) == expected
    assert loads


def test_json_text_edits_as_without_reuse(monkeypatch: pytest.MonkeyPatch) -> None:
    seed = '{\n  "name": "reuse-json",\n  "items": [\n    "a"\n  ]\n}\n'
    first = edit_text(seed, appended("b"))
    expected = without_reuse(monkeypatch, first, appended("c"))
    assert edit_text(first, appended("c")) == expected


def test_a_tree_is_reused_once(monkeypatch: pytest.MonkeyPatch, loads: list[int]) -> None:
    seed = "name: reuse-once\nitems:\n- a\n"
    first_text = "name: reuse-once\nitems:\n- a\n- b\n"
    expected = without_reuse(monkeypatch, first_text, appended("z"))
    assert edit_text(seed, appended("b")) == first_text
    edit_text(first_text, appended("c"))
    loads.clear()
    assert edit_text(first_text, appended("z")) == expected
    assert loads


def test_an_evicted_tree_loads_afresh(monkeypatch: pytest.MonkeyPatch, loads: list[int]) -> None:
    seed = "name: reuse-evicted\nitems:\n- a\n"
    first_text = "name: reuse-evicted\nitems:\n- a\n- b\n"
    expected = without_reuse(monkeypatch, first_text, appended("c"))
    monkeypatch.setattr(document_text, "_TREE_CACHE_SIZE", 2, raising=False)
    assert edit_text(seed, appended("b")) == first_text
    for other in ("reuse-evicter-1", "reuse-evicter-2"):
        edit_text(f"name: {other}\nitems:\n- a\n", appended("b"))
    loads.clear()
    assert edit_text(first_text, appended("c")) == expected
    assert loads


def test_a_spliced_result_is_not_reused(monkeypatch: pytest.MonkeyPatch, loads: list[int]) -> None:
    seed = "a:   1\nb: 2\nreuse: spliced\n"
    first_text = "a:   1\nb: 3\nreuse: spliced\n"
    second = with_key("b", 4)
    expected = without_reuse(monkeypatch, first_text, second)
    assert edit_text(seed, with_key("b", 3)) == first_text
    loads.clear()
    assert edit_text(first_text, second) == expected
    assert loads


def test_a_list_item_edit_of_a_cached_text_is_as_without_reuse(monkeypatch: pytest.MonkeyPatch) -> None:
    seed = "name: reuse-items\nitems:\n- name: a\n  v: 1\n"
    first_text = "name: reuse-items\nitems:\n- name: a\n  v: 1\n- name: b\n  v: 2\n"
    desired = [{"name": "a", "v": 1}, {"name": "b", "v": 3}, {"name": "c", "v": 4}]
    expected = without_reuse(monkeypatch, first_text, with_key("items", desired))
    assert edit_text(seed, appended({"name": "b", "v": 2})) == first_text
    assert edit_list_items(first_text, key="items", item_key="name", desired=desired) == expected


def _dropped(*path: str) -> Edit:
    def edit(doc: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(doc)
        node = out
        for key in path[:-1]:
            node = node[key]
        del node[path[-1]]
        return out

    return edit


def _set(*path: str, value: Any) -> Edit:
    def edit(doc: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(doc)
        node = out
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value
        return out

    return edit


@pytest.mark.parametrize(("seed", "path"), [
    ("a: 1  # old\nb: 2\nreuse: readded\n", ("a",)),
    ("m:\n  a: 1  # old\n  b: 2\nreuse: readded-nested\n", ("m", "a")),
    ("a: 1\n# about b\nb: 2\nreuse: readded-before\n", ("a",)),
])
def test_a_key_dropped_then_added_again_writes_as_without_reuse(monkeypatch: pytest.MonkeyPatch, seed: str,
                                                                 path: tuple[str, ...]) -> None:
    first_text = edit_text(seed, _dropped(*path))
    expected = without_reuse(monkeypatch, first_text, _set(*path, value=3))
    assert edit_text(first_text, _set(*path, value=3)) == expected


def test_a_merged_value_is_read_as_without_reuse(monkeypatch: pytest.MonkeyPatch) -> None:
    seed = "defaults: &d\n  value: 1\nitem:\n  <<: *d\nreuse: merged\n"
    first_text = edit_text(seed, with_key("defaults", {"value": 2}))

    def observed(doc: dict[str, Any]) -> dict[str, Any]:
        return {**doc, "observed": doc["item"]["value"]}

    expected = without_reuse(monkeypatch, first_text, observed)
    assert edit_text(first_text, observed) == expected


# ---- differential: reuse against a fresh load each time -----------------------


def _mappings(node: Any) -> Iterator[dict[str, Any]]:
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _mappings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _mappings(value)


def _random_edit(rng: random.Random) -> Edit:
    """A seeded change somewhere in the document: a set, an append, a nested insert or a removal."""
    op, pick, value = rng.choice(["set", "append", "nest", "drop"]), rng.random(), rng.choice(
        ["v", "yes", "1.0", "~", 7, 2.5, True, "two words", "a: b"])

    def edit(doc: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(doc)
        targets = list(_mappings(out))
        target = targets[int(pick * len(targets))]
        lists = [k for k, v in target.items() if isinstance(v, list)]
        if op == "append" and lists:
            target[lists[int(pick * len(lists))]].append(value)
        elif op == "nest":
            target[f"k{int(pick * 1000)}"] = {"inner": value, "list": [value]}
        elif op == "drop" and len(target) > 1:
            del target[list(target)[int(pick * len(target))]]
        else:
            target[f"k{int(pick * 1000)}"] = value
        return out

    return edit


def _documents() -> list[str]:
    return [*(p.read_text(encoding="utf-8") for p in sorted(CORPUS.glob("*.yaml"))), COMMENTED]


def _run(text: str, edits: list[Edit]) -> list[str]:
    out = []
    for edit in edits:
        text = edit_text(text, edit)
        out.append(text)
    return out


@pytest.mark.parametrize("seed", range(4))
def test_reuse_writes_what_a_fresh_load_writes(monkeypatch: pytest.MonkeyPatch, loads: list[int], seed: int) -> None:
    sequences = [(doc, [_random_edit(random.Random(f"{seed}-{i}-{step}")) for step in range(8)])
                 for i, doc in enumerate(_documents())]
    with monkeypatch.context() as m:
        m.setattr(document_text, "_TREE_CACHE_SIZE", 0, raising=False)
        fresh = [_run(doc, edits) for doc, edits in sequences]
    fresh_loads = len(loads)
    loads.clear()
    assert [_run(doc, edits) for doc, edits in sequences] == fresh
    assert len(loads) < fresh_loads
    for texts in fresh:
        for text in texts:
            parse_document_text(text)


# ---- threads ------------------------------------------------------------------


def test_threads_editing_one_cached_text_each_get_their_own_edit(monkeypatch: pytest.MonkeyPatch) -> None:
    rounds = 30
    seeds = [f"name: reuse-thread-{i}\nitems:\n- a\n" for i in range(rounds)]
    firsts = [s + "- b\n" for s in seeds]
    expected = [(without_reuse(monkeypatch, f, appended("left")), without_reuse(monkeypatch, f, appended("right")))
                for f in firsts]
    for seed, first, wanted in zip(seeds, firsts, expected):
        assert edit_text(seed, appended("b")) == first
        barrier = threading.Barrier(2)

        def edited(item: str, text: str = first, gate: threading.Barrier = barrier) -> str:
            gate.wait()
            return edit_text(text, appended(item))

        with ThreadPoolExecutor(max_workers=2) as pool:
            left, right = pool.submit(edited, "left"), pool.submit(edited, "right")
            got = (left.result(), right.result())
            assert got == wanted
