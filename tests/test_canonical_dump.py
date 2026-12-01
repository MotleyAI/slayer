"""SLayer's own canonical text is dumped by libyaml's emitter, byte-identical to PyYAML's, falling back to PyYAML where
libyaml cannot encode the text."""

from __future__ import annotations

from typing import Any

import pytest
import yaml

from slayer.storage.stored_layout import dump
from tests._validity_corpus import cases

pytestmark = pytest.mark.skipif(not yaml.__with_libyaml__, reason="PyYAML is built without libyaml")


def _pure(data: Any) -> str:
    return yaml.dump(data, Dumper=yaml.SafeDumper, sort_keys=False, allow_unicode=True, width=1 << 16)


def test_the_dump_equals_pyyamls_across_the_corpora() -> None:
    for name, doc in cases():
        assert dump(doc) == _pure(doc), name


def test_the_dump_uses_libyamls_emitter(monkeypatch: pytest.MonkeyPatch) -> None:
    emitted: list[int] = []
    real = yaml.emitter.Emitter.emit
    monkeypatch.setattr(yaml.emitter.Emitter, "emit", lambda self, event: emitted.append(1) or real(self, event))
    doc = {"version": "0.3.0.dev0", "name": "probe", "datasets": [{"name": "orders", "source": "orders"}]}
    assert dump(doc) == _pure(doc)
    emitted.clear()
    dump({**doc, "description": "fresh"})
    assert emitted == []


@pytest.mark.parametrize("text", ["\ud800", "a\udfffb", "\ud83d"], ids=["high", "low", "half-pair"])
def test_a_lone_surrogate_is_dumped_by_pyyaml(text: str) -> None:
    doc = {"name": "probe", "description": text}
    assert dump(doc) == _pure(doc)


@pytest.mark.parametrize("text", ["😀", "a😀b", "\U00010000", "\x85", "a\x85b", "a\\U0001F600"],
                         ids=["emoji", "emoji-inside", "first-astral", "nel", "nel-inside", "literal-escape"])
def test_text_libyaml_escapes_is_dumped_as_pyyaml_writes_it(text: str) -> None:
    doc = {"name": "probe", "description": text}
    assert dump(doc) == _pure(doc)
