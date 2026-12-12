"""``edit_text`` reads a document once; a text SLayer wrote is not spliced back into itself."""

from __future__ import annotations

import pytest
import yaml
from ruamel.yaml import YAML
from ruamel.yaml.util import load_yaml_guess_indent

import slayer.core.document_text as document_text
from slayer.core.errors import UnreadableDocumentError
from slayer.core.document_text import edit_text, parse_document_text

TEXTS = [
    "a: 1\nb:\n  - x\n  - y\n",
    "a:\n    b:\n        c: 1\n",
    "items:\n- name: a\n  v: 1\n- name: b\n",
    "items:\n    -   name: a\n        v: 1\n",
    "a:\n  - # note\n    b: 1\n  - c\n",
    "a: 1\n",
    "",
]


@pytest.mark.parametrize("text", TEXTS)
def test_the_indent_guess_is_ruamels(text: str) -> None:
    _, indent, offset = load_yaml_guess_indent(text)
    assert document_text._guess_indent(text) == (indent, offset)


def test_an_edit_loads_the_round_trip_tree_once(monkeypatch: pytest.MonkeyPatch) -> None:
    loads: list[int] = []
    real = YAML.load

    def counted(self, stream):
        loads.append(1)
        return real(self, stream)

    monkeypatch.setattr(YAML, "load", counted)
    edit_text("name: m\nitems:\n  - a\n  - b\n", lambda doc: {**doc, "items": ["a", "b", "c"]})
    assert len(loads) == 1


def test_an_edit_of_a_text_slayer_wrote_is_not_spliced(monkeypatch: pytest.MonkeyPatch) -> None:
    text = yaml.safe_dump({"name": "m", "items": [{"name": "a", "v": 1}, {"name": "b", "v": 2}]}, sort_keys=False)
    spliced: list[int] = []
    real = document_text._splice
    monkeypatch.setattr(document_text, "_splice", lambda **kw: spliced.append(1) or real(**kw))
    out = edit_text(text, lambda doc: {**doc, "items": [*doc["items"], {"name": "c", "v": 3}]})
    assert spliced == []
    assert parse_document_text(out)["items"][-1] == {"name": "c", "v": 3}


def test_an_edit_of_a_hand_written_text_keeps_its_comments() -> None:
    text = "name: m  # kept\nitems:\n  - a\n"
    out = edit_text(text, lambda doc: {**doc, "items": ["a", "b"]})
    assert "# kept" in out
    assert parse_document_text(out)["items"] == ["a", "b"]


def test_a_text_read_twice_is_scanned_once(monkeypatch: pytest.MonkeyPatch) -> None:
    text = "name: once-only-text\nitems:\n  - a\n"
    parse_document_text(text)
    scans: list[int] = []
    real = document_text._Loader.__init__
    monkeypatch.setattr(document_text._Loader, "__init__", lambda self, stream: scans.append(1) or real(self, stream))
    assert parse_document_text(text) == {"name": "once-only-text", "items": ["a"]}
    assert scans == []


def test_changing_parsed_data_leaves_the_next_read_alone() -> None:
    text = "name: mutated-copy\nitems:\n  - a\n"
    first = parse_document_text(text)
    first["items"].append("b")
    first["name"] = "x"
    assert parse_document_text(text) == {"name": "mutated-copy", "items": ["a"]}


def test_an_unreadable_text_raises_every_time() -> None:
    text = "a: 1\na: 2\n"
    for _ in range(2):
        with pytest.raises(UnreadableDocumentError):
            parse_document_text(text)
