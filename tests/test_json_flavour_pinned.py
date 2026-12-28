"""The JSON flavour keeps its listed surface and its nine topics byte for byte.

Spec: mcp/flavours › Each flavour has its own query tool (The JSON flavour's schema); › The SQL flavour lists a
reduced set of arguments (The JSON flavour lists every argument). help/topics › Help topics are a read-only kind
served from a catalog (the nine `json` topics in order).
"""

from __future__ import annotations

from typing import Any

import pytest

from tests._json_flavour_golden import COMBOS, combo_key, load, snapshot

PINNED = load()
NOW = snapshot()


@pytest.mark.parametrize(("toolset", "read_only"), COMBOS, ids=[combo_key(*c) for c in COMBOS])
@pytest.mark.parametrize("part", ["instructions", "description"])
def test_the_server_texts(toolset: str, read_only: bool, part: str) -> None:
    key = combo_key(toolset, read_only)
    assert NOW["combos"][key][part] == PINNED["combos"][key][part]


def _tools(key: str) -> list[tuple[str, str]]:
    return [(key, name) for name in sorted(PINNED["combos"][key]["tools"])]


@pytest.mark.parametrize(("key", "name"), [kn for c in COMBOS for kn in _tools(combo_key(*c))])
def test_each_tool(key: str, name: str) -> None:
    now: dict[str, Any] = NOW["combos"][key]["tools"]
    assert name in now
    assert now[name] == PINNED["combos"][key]["tools"][name]


@pytest.mark.parametrize("key", [combo_key(*c) for c in COMBOS])
def test_the_same_tools(key: str) -> None:
    assert sorted(NOW["combos"][key]["tools"]) == sorted(PINNED["combos"][key]["tools"])


def test_the_nine_topics_in_order() -> None:
    assert [t["id"] for t in NOW["topics"]] == [t["id"] for t in PINNED["topics"]]


@pytest.mark.parametrize("index", range(len(PINNED["topics"])), ids=[t["id"] for t in PINNED["topics"]])
def test_each_topic(index: int) -> None:
    assert NOW["topics"][index] == PINNED["topics"][index]
