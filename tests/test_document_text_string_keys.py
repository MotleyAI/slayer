"""Spec: models/semantic-model-documents › A mapping key always reads as a string; SLayer quotes a key a YAML 1.1
reader would retype; An edit sees what a load reads."""

from __future__ import annotations

import copy
import json
import sys
from collections.abc import Callable
from typing import Any

import pytest
import yaml
from ruamel.yaml import YAML

import slayer.core.document_text as document_text
from slayer.core.document_text import edit_list_items, edit_text, parse_document_text, renamed_keys
from slayer.core.errors import UnreadableDocumentError

Edit = Callable[[dict[str, Any]], dict[str, Any]]

#: Plain keys a YAML 1.1 reader takes for something other than their text.
RETYPED_KEYS = ["on", "off", "no", "yes", "true", "~", "null", "2024", "1.0", "2024-01-02", "2024-02-30"]


def typed(node: Any) -> Any:
    """``node`` with every key and scalar paired with its type, mapping order ignored."""
    if isinstance(node, dict):
        return sorted(((typed(k), typed(v)) for k, v in node.items()), key=repr)
    if isinstance(node, list):
        return [typed(v) for v in node]
    return type(node).__name__, node


def recorded(text: str, change: Edit = lambda doc: doc) -> tuple[str, Any]:
    """``edit_text(text, change)`` and the data ``change`` was handed."""
    seen: list[Any] = []

    def edit(doc: dict[str, Any]) -> dict[str, Any]:
        seen.append(copy.deepcopy(doc))
        return change(doc)

    out = edit_text(text, edit)
    return out, seen[0]


# --------------------------------------------------------------------------- #
# The key rule
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("key", [*RETYPED_KEYS, "="])
def test_a_plain_key_reads_as_its_text(key: str) -> None:
    assert parse_document_text(f"{key}: v\n") == {key: "v"}


@pytest.mark.parametrize("key", RETYPED_KEYS)
def test_a_plain_key_reads_as_its_text_at_any_depth(key: str) -> None:
    text = f"a:\n  b:\n  - {key}: v\n  - {{{key}: w}}\n"
    assert parse_document_text(text) == {"a": {"b": [{key: "v"}, {key: "w"}]}}


def test_an_untagged_number_key_reads_as_its_text() -> None:
    assert typed(parse_document_text("1: a\n")) == typed({"1": "a"})


@pytest.mark.parametrize("text", ['"1": a\n', "'1': a\n", "!!str 1: a\n"])
def test_a_quoted_or_string_tagged_key_reads_as_its_text(text: str) -> None:
    assert typed(parse_document_text(text)) == typed({"1": "a"})


@pytest.mark.parametrize("key", ["!!int 1", '!!int "1"', "!!bool on", "!!null ~", "!!float 1.0"])
def test_a_key_with_an_explicit_non_string_tag_is_refused(key: str) -> None:
    """Spec scenario: A key with an explicit non-string tag."""
    with pytest.raises(UnreadableDocumentError) as refused:
        parse_document_text(f"name: x\nby:\n  {key}: a\n")
    reasons = refused.value.reasons
    assert any("line 3" in r and "a mapping key must be a string" in r for r in reasons), reasons


@pytest.mark.parametrize(("value", "expected"), [
    ("!!int '7'", 7), ("!!str 7", "7"), ("!!str on", "on"), ("!!bool yes", True), ("!!float 1", 1.0)])
def test_a_tagged_value_keeps_its_tag(value: str, expected: Any) -> None:
    assert typed(parse_document_text(f"v: {value}\n")) == typed({"v": expected})


@pytest.mark.parametrize(("value", "expected"), [
    ("on", True), ("no", False), ("~", None), ("null", None), ("2024", 2024), ("1.0", 1.0), ("017", 15),
    ("1_000", 1000), ("1:30", 90)])
def test_a_value_keeps_yaml_1_1_typing(value: str, expected: Any) -> None:
    """Spec scenario: A value keeps YAML 1.1 typing."""
    assert typed(parse_document_text(f"flag: {value}\n")) == typed({"flag": expected})


def test_a_merge_key_still_merges() -> None:
    """Spec scenario: A merge key still merges."""
    text = "base: &b\n  on: 1\n  x: 2\nm:\n  <<: *b\n  y: 3\n"
    assert parse_document_text(text)["m"] == {"on": 1, "x": 2, "y": 3}


def test_a_list_merge_reads_its_keys_as_text() -> None:
    text = "a: &a {on: 1}\nb: &b {2024: 2}\nm:\n  <<: [*a, *b]\n  null: 3\n"
    assert typed(parse_document_text(text)["m"]) == typed({"on": 1, "2024": 2, "null": 3})


def test_a_key_overriding_a_merged_key_is_not_a_repeat() -> None:
    text = "base: &b\n  on: 1\nm:\n  <<: *b\n  on: 2\n"
    assert parse_document_text(text)["m"] == {"on": 2}


@pytest.mark.parametrize(("first", "second"), [
    ("on", "'on'"), ("on", '"on"'), ("2024", "'2024'"), ("null", "'null'"), ("1", "!!str 1")])
def test_a_plain_and_a_quoted_spelling_of_one_key_repeat_it(first: str, second: str) -> None:
    """Spec scenario: A bare and a quoted ``on`` in one mapping."""
    with pytest.raises(UnreadableDocumentError) as refused:
        parse_document_text(f"name: x\n{first}: a\n{second}: b\n")
    reasons = refused.value.reasons
    assert any("duplicate key" in r and repr(first) in r and "line 3" in r and "line 2" in r for r in reasons), reasons


@pytest.mark.parametrize(("a", "b"), [("on", "true"), ("no", "false"), ("null", "~"), ("1", "1.0"), ("yes", "y")])
def test_keys_a_yaml_1_1_reader_conflates_stay_distinct(a: str, b: str) -> None:
    """Spec scenario: ``on`` and ``true`` in one mapping."""
    assert typed(parse_document_text(f"{a}: 1\n{b}: 2\n")) == typed({a: 1, b: 2})


def test_yaml_and_json_spellings_of_one_document_read_equal() -> None:
    data = {"on": 1, "no": 2, "2024": 3, "null": {"yes": [{"~": True}]}}
    text = "on: 1\nno: 2\n2024: 3\nnull:\n  yes:\n  - ~: true\n"
    assert typed(parse_document_text(text)) == typed(parse_document_text(json.dumps(data))) == typed(data)


# --------------------------------------------------------------------------- #
# An edit sees what a load reads
# --------------------------------------------------------------------------- #
PARITY = {
    "values": "name: x\nflag: on\nother: no\nempty: ~\n",
    "keys": "name: x\non: 1\n2024: a\nnull: b\n~: c\n1.0: d\nyes: e\n",
    "numbers": "name: x\nn: 017\nm: 1_000\nt: 1:30\nf: 1.0\n",
    "nested": "name: x\nm:\n  on: {no: order_no}\n  list:\n  - 2024: y\n    flag: off\n",
    "merge": "name: x\nbase: &b\n  on: 1\n  flag: yes\nm:\n  <<: *b\n  2024: x\n",
}


@pytest.mark.parametrize("text", PARITY.values(), ids=list(PARITY))
def test_an_edit_is_handed_what_a_load_reads(text: str) -> None:
    out, seen = recorded(text)
    assert typed(seen) == typed(parse_document_text(text))
    assert out == text


def test_an_edit_reads_a_yaml_1_1_value() -> None:
    """Spec scenario: A value an edit reads."""
    _, seen = recorded("name: x\nflag: on\n")
    assert seen["flag"] is True


def test_an_edit_leaves_untouched_keys_as_written() -> None:
    """Spec scenario: An edit leaves untouched keys as written."""
    text = "name: x\ndescription: old\nby_year:\n  2024: a\n  null: b\n  on: c\n"
    out = edit_text(text, lambda doc: {**doc, "description": "new"})
    assert out == text.replace("old", "new")
    assert parse_document_text(out) == {**parse_document_text(text), "description": "new"}


CONSECUTIVE = {
    "plain": "name: x\non: 1\nflag: on\n2024: a\nnull: b\ndescription: d0\n",
    "merge": "name: x\nbase: &b\n  on: 1\n  flag: on\nm:\n  <<: *b\n  2024: a\n  null: b\ndescription: d0\n",
}


def second_change(doc: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(doc)
    out["description"] = "d2"
    (out if "2024" in out else out["m"])["2024"] = "z"
    return out


@pytest.mark.parametrize("reuse", [True, False], ids=["cached", "uncached"])
@pytest.mark.parametrize("text", CONSECUTIVE.values(), ids=list(CONSECUTIVE))
def test_consecutive_edits_see_what_a_load_reads(text: str, reuse: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: Consecutive edits of one text."""
    if not reuse:
        monkeypatch.setattr(document_text, "_TREE_CACHE_SIZE", 0)
    first = edit_text(text, lambda doc: {**doc, "description": "d1"})
    second, seen = recorded(first, second_change)
    assert typed(seen) == typed(parse_document_text(first))
    assert typed(parse_document_text(second)) == typed(second_change(parse_document_text(first)))


def test_the_second_edit_of_a_text_reuses_its_tree(monkeypatch: pytest.MonkeyPatch) -> None:
    text = CONSECUTIVE["plain"]
    first = edit_text(text, lambda doc: {**doc, "description": "d1"})
    with monkeypatch.context() as m:
        m.setattr(document_text, "_TREE_CACHE_SIZE", 0)
        expected = edit_text(first, second_change)
    edit_text(text, lambda doc: {**doc, "description": "d1"})
    loads: list[int] = []
    real = YAML.load

    def counted(self: YAML, stream: Any) -> Any:
        loads.append(1)
        return real(self, stream)

    monkeypatch.setattr(YAML, "load", counted)
    assert edit_text(first, second_change) == expected
    assert loads == []


RENAMED = {
    "plain": ("name: x\nby_year:\n  2024: a\n  null: b\n  on: c\n",
              {((), "name"), ((), "by_year"), (("by_year",), "2024"), (("by_year",), "null"), (("by_year",), "on")}),
    "merge": ("base: &b\n  on: 1\nm:\n  <<: *b\n  2024: a\n",
              {((), "base"), ((), "m"), (("base",), "on"), (("m",), "on"), (("m",), "2024")}),
}


@pytest.mark.parametrize(("text", "keys"), RENAMED.values(), ids=list(RENAMED))
def test_renamed_keys_is_handed_the_keys_a_load_reads(text: str, keys: set[tuple[tuple[Any, ...], str]]) -> None:
    seen: set[tuple[tuple[Any, ...], Any]] = set()

    def rename(path: tuple[Any, ...], key: str) -> str | None:
        seen.add((path, key))
        return None

    renamed_keys(text, rename)
    assert seen == keys


def test_renamed_keys_respells_a_retyped_key_in_place() -> None:
    text = "name: x\nby_year:\n  2024: a\n  null: b\n"
    out = renamed_keys(text, lambda _path, key: "y2024" if key == "2024" else None)
    assert out == text.replace("2024:", "y2024:")


LIST_TEXT = ("name: x\ndatasets:\n- name: a\n  by_year:\n    2024: p\n    null: q\n  flag: on\n  description: d\n"
             "- name: b\n  on: {id: id}\n  'no': 1\n")


def test_edit_list_items_keeps_untouched_keys_as_written() -> None:
    held = parse_document_text(LIST_TEXT)["datasets"]
    assert held[0]["flag"] is True
    assert held[1]["on"] == {"id": "id"}
    out = edit_list_items(LIST_TEXT, key="datasets", item_key="name",
                          desired=[{**held[0], "description": "e"}, {**held[1], "no": 2}])
    assert out == LIST_TEXT.replace("description: d", "description: e").replace("'no': 1", "'no': 2")


@pytest.mark.parametrize("text", ["a: &x {v: 1}\nb: *x\n", "a: &x [1]\nb: *x\n"], ids=["mapping", "list"])
def test_an_edit_splitting_an_anchor_from_its_alias_reads_as_desired(text: str) -> None:
    held = parse_document_text(text)
    desired = {"a": {"v": 2}, "b": {"v": 3}} if isinstance(held["a"], dict) else {"a": [2], "b": [3]}
    assert typed(parse_document_text(edit_text(text, lambda _doc: desired))) == typed(desired)


@pytest.mark.parametrize(("text", "desired", "expected"), [
    ("a: &l [{name: first}]\nb: *l\n", [{"name": "first"}, {"name": "second"}],
     "a: &l [name: first, name: second]\nb: *l\n"),
    ("a: &l [1, 2, 3]\nb: *l\n", [1, 3], "a: &l [1, 3]\nb: *l\n"),
], ids=["named-grown", "shortened"])
def test_an_edit_of_a_list_and_its_alias_keeps_the_alias(text: str, desired: list[Any], expected: str) -> None:
    assert edit_text(text, lambda _doc: {"a": desired, "b": desired}) == expected


def test_a_description_edit_of_an_item_named_like_a_yaml_1_2_number_keeps_its_text() -> None:
    text = "items:\n- name: 0o10\n  description: old\n"
    out = edit_text(text, lambda _doc: {"items": [{"name": "0o10", "description": "new"}]})
    assert out == text.replace("old", "new")


def test_reordering_items_named_like_a_yaml_1_2_number_keeps_their_comments() -> None:
    text = "items:\n- name: 0o10  # c1\n  description: old\n- name: b  # c2\n"
    out = edit_text(text, lambda _doc: {"items": [{"name": "b"}, {"name": "0o10", "description": "old"}]})
    assert out == "items:\n- name: b  # c2\n- name: 0o10  # c1\n  description: old\n"


def _nested(depth: int, *, leaf: Any) -> dict[str, Any]:
    root: dict[str, Any] = {}
    node = root
    for _ in range(depth):
        node["a"] = [{}]
        node = node["a"][0]
    node["v"] = leaf
    return root


@pytest.mark.parametrize(("leaf", "same"), [(1, True), (True, False)], ids=["equal", "kind-differs"])
def test_comparing_data_deeper_than_the_recursion_limit_reaches_its_leaves(leaf: Any, same: bool) -> None:
    depth = sys.getrecursionlimit() * 2
    assert document_text._same(_nested(depth, leaf=1), _nested(depth, leaf=leaf)) is same


def test_comparing_aliases_that_loop_ends() -> None:
    a: list[Any] = []
    a.append(a)
    b: list[Any] = []
    b.append(b)
    assert document_text._same(a, b)


def test_an_edit_beside_a_nan_keeps_its_comment() -> None:
    text = "a: .nan  # kept\nb: 1\n"
    assert edit_text(text, lambda doc: {**doc, "b": 2}) == text.replace("b: 1", "b: 2")


@pytest.mark.parametrize(("old", "new"), [("1", True), ("0", False), ("1", 1.0), ("true", 1)])
def test_an_edit_changing_only_a_values_kind_writes_it(old: str, new: Any) -> None:
    text = f"name: x\nitems:\n- name: a\n  flag: {old}\n"
    by_text = edit_text(text, lambda doc: {**doc, "items": [{"name": "a", "flag": new}]})
    by_items = edit_list_items(text, key="items", item_key="name", desired=[{"name": "a", "flag": new}])
    for out in (by_text, by_items):
        assert typed(parse_document_text(out)) == typed({"name": "x", "items": [{"name": "a", "flag": new}]})


# --------------------------------------------------------------------------- #
# Writing keys
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("key", RETYPED_KEYS)
def test_an_edit_adding_a_retyped_key_writes_it_quoted(key: str) -> None:
    """Spec scenario: An edit adding the key ``on``."""
    out = edit_text("name: x\n", lambda doc: {**doc, key: "v"})
    assert yaml.safe_load(out) == {"name": "x", key: "v"}
    assert parse_document_text(out) == {"name": "x", key: "v"}


@pytest.mark.parametrize("key", RETYPED_KEYS)
def test_a_retyped_key_inside_a_new_value_is_written_quoted(key: str) -> None:
    out = edit_text("name: x\n", lambda doc: {**doc, "binding": {key: "order_no"}, "items": [{key: 1}]})
    assert yaml.safe_load(out) == {"name": "x", "binding": {key: "order_no"}, "items": [{key: 1}]}


def test_a_replaced_value_writes_its_retyped_keys_quoted() -> None:
    out = edit_text("name: x\nbinding: {id: id}\n", lambda doc: {**doc, "binding": {"no": "order_no"}})
    assert yaml.safe_load(out) == {"name": "x", "binding": {"no": "order_no"}}


@pytest.mark.parametrize("spelling", ["'on'", '"on"', "'2024'", '"null"'])
def test_an_existing_quoted_key_stays_quoted(spelling: str) -> None:
    text = f"name: x\n{spelling}: 1\nother: 2\n"
    assert edit_text(text, lambda doc: {**doc, "other": 3}) == text.replace("other: 2", "other: 3")
    changed = edit_text(text, lambda doc: {k: (5 if v == 1 else v) for k, v in doc.items()})
    assert changed == text.replace(": 1\n", ": 5\n")


@pytest.mark.parametrize("spelling", ["'on'", '"on"', "'2024'", '"null"'])
def test_renaming_another_key_keeps_a_quoted_key_quoted(spelling: str) -> None:
    text = f"name: x\n{spelling}: 1\nother: 2\n"
    assert renamed_keys(text, lambda _path, key: "else" if key == "other" else None) == text.replace("other:", "else:")


def test_a_key_renamed_to_a_retyped_spelling_is_written_quoted() -> None:
    out = renamed_keys("name: x\nflag: 1\n", lambda _path, key: "on" if key == "flag" else None)
    assert yaml.safe_load(out) == {"name": "x", "on": 1}


def test_a_new_list_item_writes_its_retyped_keys_quoted() -> None:
    held = parse_document_text(LIST_TEXT)["datasets"]
    new = {"name": "c", "on": {"no": "order_no"}, "2024": 1}
    out = edit_list_items(LIST_TEXT, key="datasets", item_key="name", desired=[*held, new])
    assert yaml.safe_load(out)["datasets"][2] == new


@pytest.mark.parametrize("key", [1, 1.5, True, None])
@pytest.mark.parametrize("text", ["name: x\n", '{"name": "x"}\n'], ids=["yaml", "json"])
def test_a_non_string_desired_key_is_refused(text: str, key: Any) -> None:
    with pytest.raises((TypeError, ValueError), match="string"):
        edit_text(text, lambda doc: {**doc, "m": {key: "v"}})


def test_a_new_list_item_with_a_non_string_key_is_refused() -> None:
    held = parse_document_text(LIST_TEXT)["datasets"]
    new: dict[Any, Any] = {"name": "c", 2024: 1}
    with pytest.raises((TypeError, ValueError), match="string"):
        edit_list_items(LIST_TEXT, key="datasets", item_key="name", desired=[*held, new])
