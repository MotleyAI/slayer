"""Every retired name derivation is gone; the frozen old derivation serves old-name resolution alone."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SLAYER = Path(__file__).resolve().parent.parent / "slayer"
#: The one module that may keep the frozen pre-one-namer derivation.
LEGACY = SLAYER / "engine" / "legacy_references.py"

RETIRED = (
    "partition_by_suffix", "expression_text_alias", "partition_key_fragment", "_agg_key_canonical_str",
    "_transform_key_canonical_str", "auto_name_from_expression", "legacy_result_name_seed",
    "computed_dimension_name", "_over_leaf",
)
#: The namer's own entry points; none may live in ``core``.
NAMER = ("name_of_key", "name_of_parsed", "fold_name")


def _identifiers(tree: ast.AST) -> set[str]:
    out: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            out.add(node.name)
        elif isinstance(node, ast.Name):
            out.add(node.id)
        elif isinstance(node, ast.Attribute):
            out.add(node.attr)
        elif isinstance(node, ast.alias):
            out.add(node.asname or node.name.rsplit(".", 1)[-1])
            out.add(node.name.rsplit(".", 1)[-1])
    return out


def _modules() -> list[Path]:
    return sorted(SLAYER.rglob("*.py"))


@pytest.mark.parametrize("name", RETIRED)
def test_retired_derivation_has_no_caller(name: str) -> None:
    users = [p.relative_to(SLAYER.parent).as_posix() for p in _modules()
             if p != LEGACY and name in _identifiers(ast.parse(p.read_text(encoding="utf-8")))]
    assert users == []


def test_core_derives_no_names() -> None:
    held = {(p.relative_to(SLAYER.parent).as_posix(), n) for p in sorted((SLAYER / "core").rglob("*.py"))
            for n in _identifiers(ast.parse(p.read_text(encoding="utf-8"))) & {*RETIRED, *NAMER}}
    assert held == set()


def test_naming_never_reads_the_frozen_derivation() -> None:
    tree = ast.parse((SLAYER / "sql" / "naming.py").read_text(encoding="utf-8"))
    imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module}
    assert "slayer.engine.legacy_references" not in imported
