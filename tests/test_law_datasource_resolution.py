"""Law: datasource references are resolved only where a connection is made (spec: storage/datasource-references)."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]

_RESOLUTION_POINTS = {
    "slayer/engine/query_engine.py",
    "slayer/database/client.py",
    "slayer/database/engine_factory.py",
    "slayer/cli.py",
}


def _resolve_calls(source: str) -> list[int]:
    """Lines calling an attribute named ``resolve_env_vars``."""
    return [
        node.lineno for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "resolve_env_vars"
    ]


def _resolving_files() -> dict[str, list[int]]:
    found = {}
    for path in sorted((_REPO / "slayer").rglob("*.py")):
        lines = _resolve_calls(path.read_text())
        if lines:
            found[path.relative_to(_REPO).as_posix()] = lines
    return found


@pytest.mark.parametrize(
    ("source", "found"),
    [
        ("ds.resolve_env_vars()", 1),
        ("self.datasource.resolve_env_vars().get_connection_string()", 1),
        ("def resolve_env_vars(self): ...", 0),
        ("f = ds.resolve_env_vars", 0),
    ],
)
def test_the_resolution_scan_sees_every_call(source: str, found: int) -> None:
    assert len(_resolve_calls(source)) == found


def test_resolution_happens_only_where_a_connection_is_made() -> None:
    found = _resolving_files()
    assert set(found) <= _RESOLUTION_POINTS, {f: found[f] for f in set(found) - _RESOLUTION_POINTS}


def test_the_engines_client_construction_resolves() -> None:
    assert "slayer/engine/query_engine.py" in _resolving_files()
