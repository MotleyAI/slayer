"""Spec: models/field-expressions › A field reads its own column the same way in every position — no production code
falls back from a field's definition text to its name spliced as SQL."""

from __future__ import annotations

import ast
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent / "slayer"
_DEFINITIONS = {"definition_sql", "expression"}


def _attr(node: ast.AST, names: set[str]) -> bool:
    return isinstance(node, ast.Attribute) and node.attr in names


def _falls_back(node: ast.expr) -> bool:
    """``x.definition_sql or y.name`` / ``x.expression if … else y.name`` (either attribute)."""
    if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
        return any(_attr(left, _DEFINITIONS) and _attr(right, {"name"})
                   for left, right in zip(node.values, node.values[1:]))
    return isinstance(node, ast.IfExp) and _attr(node.body, _DEFINITIONS) and _attr(node.orelse, {"name"})


def _fallbacks(path: Path) -> list[str]:
    return [f"{path.relative_to(PACKAGE.parent)}:{node.lineno}: {ast.unparse(node)}"
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
            if isinstance(node, ast.expr) and _falls_back(node)]


def test_no_definition_falls_back_to_its_name_as_sql() -> None:
    found = [hit for path in sorted(PACKAGE.rglob("*.py")) for hit in _fallbacks(path)]
    assert found == [], "\n".join(found)
