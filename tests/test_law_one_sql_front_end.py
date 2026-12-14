"""Law (system principle 13): every SQL door converts through ``lang``. A wire protocol holds no converter: none of
its modules reads a statement tree of ``core.syntax`` or constructs a ``SlayerQuery``."""

from __future__ import annotations

import ast
import inspect
import textwrap
from pathlib import Path

import pytest
from pydantic import BaseModel

from slayer.core import syntax

SLAYER = Path(__file__).resolve().parents[1] / "slayer"
WIRE_PACKAGES = ("facade", "pg_facade", "flight")
SYNTAX = "slayer.core.syntax"
QUERY_CLASS = "SlayerQuery"
#: Ways a pydantic class is built besides calling it.
CONSTRUCTORS = frozenset({"model_validate", "model_validate_json", "model_validate_strings", "model_construct"})


def statement_tree_names() -> frozenset[str]:
    """The parsers of ``core.syntax`` and the node classes of the trees they return."""
    public = {name: value for name, value in vars(syntax).items() if not name.startswith("_")}
    nodes = {name for name, value in public.items()
             if inspect.isclass(value) and issubclass(value, BaseModel) and value.__module__ == syntax.__name__}
    parsers = {name for name, value in public.items() if inspect.isfunction(value) and name.startswith("parse")}
    return frozenset(nodes | parsers)


class Violation(BaseModel):
    line: int
    what: str


def _dotted(node: ast.expr) -> str | None:
    """``a.b.c`` as text, None for anything else."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        head = _dotted(node.value)
        return None if head is None else f"{head}.{node.attr}"
    return None


def violations(source: str) -> list[Violation]:
    """Where ``source`` reads a statement tree or builds a query."""
    tree = ast.parse(textwrap.dedent(source))
    names = statement_tree_names()
    found: list[Violation] = []
    syntax_aliases: set[str] = set()
    query_aliases: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                local = alias.asname or alias.name
                if node.module == SYNTAX and (alias.name in names or alias.name == "*"):
                    found.append(Violation(line=node.lineno, what=f"imports {alias.name} of core.syntax"))
                if node.module == "slayer.core" and alias.name == "syntax":
                    syntax_aliases.add(local)
                if alias.name == QUERY_CLASS:
                    query_aliases.add(local)
        elif isinstance(node, ast.Import):
            syntax_aliases.update(alias.asname or alias.name for alias in node.names if alias.name == SYNTAX)
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in names and _dotted(node.value) in syntax_aliases:
            found.append(Violation(line=node.lineno, what=f"reads {node.attr} of core.syntax"))
        if isinstance(node, ast.Call) and _builds_a_query(node.func, query_aliases):
            found.append(Violation(line=node.lineno, what=f"constructs a {QUERY_CLASS}"))
    return sorted(found, key=lambda v: (v.line, v.what))


def _builds_a_query(callee: ast.expr, aliases: set[str]) -> bool:
    if isinstance(callee, ast.Attribute) and callee.attr in CONSTRUCTORS:
        callee = callee.value
    if isinstance(callee, ast.Name):
        return callee.id in aliases
    return isinstance(callee, ast.Attribute) and callee.attr == QUERY_CLASS


def wire_modules() -> list[Path]:
    return sorted(path for package in WIRE_PACKAGES for path in (SLAYER / package).rglob("*.py"))


def test_the_wire_packages_are_scanned() -> None:
    assert {path.relative_to(SLAYER).parts[0] for path in wire_modules()} == set(WIRE_PACKAGES)
    assert {"parse_statement", "SqlQuery"} <= statement_tree_names()


def test_no_wire_module_reads_a_statement_tree_or_builds_a_query() -> None:
    offenders = {path.relative_to(SLAYER).as_posix(): [f"{v.line}: {v.what}" for v in found]
                 for path in wire_modules() if (found := violations(path.read_text(encoding="utf-8")))}
    assert offenders == {}


PLANTED = {
    "a call": "from slayer.core.query import SlayerQuery\nq = SlayerQuery(population='emp')",
    "an aliased call": "from slayer.core.query import SlayerQuery as Q\nq = Q(population='emp')",
    "a validated dict": "from slayer.core.query import SlayerQuery\nq = SlayerQuery.model_validate({})",
    "a module-qualified call": "from slayer.core import query\nq = query.SlayerQuery(population='emp')",
    "a qualified validation": "import slayer.core.query\nq = slayer.core.query.SlayerQuery.model_validate({})",
    "an imported parser": "from slayer.core.syntax import parse_statement\ntree = parse_statement('SELECT 1')",
    "an imported node class": "from slayer.core.syntax import SqlQuery\ndef f(t):\n    return isinstance(t, SqlQuery)",
    "a parser through the module": "from slayer.core import syntax\ntree = syntax.parse_statement('SELECT 1')",
    "a parser through a module alias": "import slayer.core.syntax as s\ntree = s.parse_statement('SELECT 1')",
    "a parser through the dotted module": "import slayer.core.syntax\ntree = slayer.core.syntax.parse_expr('a')",
    "a star import": "from slayer.core.syntax import *",
}


@pytest.mark.parametrize("planted", PLANTED)
def test_the_detector_catches_a_planted_violation(planted: str) -> None:
    assert violations(PLANTED[planted]), PLANTED[planted]


ALLOWED = {
    "running a statement": "async def run(engine, text):\n    return await engine.execute_slayer_sql(text)",
    "describing a statement": "async def columns(engine, text):\n    return await engine.describe_slayer_sql(text)",
    "a type-only name": ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n"
                         "    from slayer.core.query import SlayerQuery\ndef f(q: 'SlayerQuery') -> None: ..."),
    "an instance check": "from slayer.core.query import SlayerQuery\ndef f(q):\n    return isinstance(q, SlayerQuery)",
    "the catalog of lang": "from slayer.lang import CatalogDataset, CatalogResolver",
    "the engine": "from slayer.engine.query_engine import SlayerQueryEngine\ne = SlayerQueryEngine(storage=None)",
}


@pytest.mark.parametrize("allowed", ALLOWED)
def test_the_detector_passes_what_a_wire_protocol_may_do(allowed: str) -> None:
    assert violations(ALLOWED[allowed]) == []
