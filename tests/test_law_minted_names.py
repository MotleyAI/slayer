"""System principle 16 — internal names are minted, never reserved: only the minting door spells ``__slayer_``."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "slayer"
DOOR = PACKAGE / "core" / "minting.py"
PREFIX = "__slayer_"


def _sites(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return [f"{path.relative_to(ROOT)}:{node.lineno}" for node in ast.walk(tree)
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and PREFIX in node.value]


def test_the_door_exists() -> None:
    assert DOOR.is_file()
    assert _sites(DOOR)


def test_no_string_literal_outside_the_door_holds_the_prefix() -> None:
    found = [site for path in sorted(PACKAGE.rglob("*.py")) if path != DOOR for site in _sites(path)]
    assert found == []
