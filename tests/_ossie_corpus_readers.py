"""Which test modules read the Ossie corpus: those whose imports inside ``tests`` reach the corpus-root module; and
which bypass that root by naming the vendored snapshot's path."""

from __future__ import annotations

import ast
import functools
from pathlib import Path

ROOT_MODULE = "tests._ossie_gate"
ROOT_NAMES = frozenset({"corpus_root"})
#: Modules that read the vendored snapshot by design: the corpus root itself and the drift check's own tests.
VENDORED_READERS = frozenset({ROOT_MODULE, "tests.test_ossie_schema_drift"})
#: Modules naming the snapshot's path without reading it: this check and its tests, and pytest's ignored directories
#: in a synthetic repo.
PATH_NAMERS = frozenset({"tests._ossie_corpus_readers", "tests.test_ossie_corpus_selection",
                         "tests.test_expensive_ci_gate"})
_VENDORED_PATH = "fixtures/ossie_corpus"


def _modules(tests: Path) -> dict[str, Path]:
    """Module name → file, for every Python file under ``tests`` (the fixtures tree excluded)."""
    out: dict[str, Path] = {}
    for path in sorted(tests.rglob("*.py")):
        relative = path.relative_to(tests.parent).with_suffix("")
        if "fixtures" in relative.parts:
            continue
        parts = relative.parts[:-1] if relative.name == "__init__" else relative.parts
        out[".".join(parts)] = path
    return out


def _imports(tree: ast.AST, *, known: set[str]) -> set[str]:
    """The modules of ``known`` an AST imports: ``import a.b``, ``from a import b`` (``a.b`` when a module). From the
    root module only ``corpus_root`` counts: its other names (engines, cell states) read no corpus."""
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                parts = alias.name.split(".")
                found |= {".".join(parts[:n]) for n in range(1, len(parts) + 1)}
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            names = {alias.name for alias in node.names}
            if node.module != ROOT_MODULE or ROOT_NAMES & names:
                found.add(node.module)
            found |= {f"{node.module}.{name}" for name in names}
    return found & known


@functools.cache
def _graph(tests: Path) -> dict[str, frozenset[str]]:
    modules = _modules(tests)
    known = set(modules)
    return {name: frozenset(_imports(ast.parse(path.read_text(encoding="utf-8")), known=known))
            for name, path in modules.items()}


def corpus_reading_modules(tests: Path) -> set[str]:
    """Every module under ``tests`` that is, or imports directly or through other test modules, the corpus root."""
    graph = _graph(tests)
    reading = {ROOT_MODULE} & set(graph)
    while True:
        grown = reading | {name for name, imported in graph.items() if imported & reading}
        if grown == reading:
            return reading
        reading = grown


def _bypasses(tree: ast.AST) -> list[int]:
    """Lines naming the vendored snapshot: its path joined or written out, or the root module's ``VENDORED``."""
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    lines: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            parent = parents.get(node)
            joined = node.value == "ossie_corpus" and isinstance(parent, ast.BinOp) and isinstance(parent.op, ast.Div)
            if joined or _VENDORED_PATH in node.value:
                lines.append(node.lineno)
        elif isinstance(node, ast.ImportFrom) and node.module == ROOT_MODULE:
            lines += [node.lineno for alias in node.names if alias.name == "VENDORED"]
        elif isinstance(node, ast.Attribute) and node.attr == "VENDORED":
            lines.append(node.lineno)
    return sorted(set(lines))


def bypass_problems(tests: Path) -> list[str]:
    """``<module>:<line>: …`` for each place a test module reads the vendored snapshot other than through the root."""
    exempt = VENDORED_READERS | PATH_NAMERS
    return [f"{name}:{line}: reads the vendored Ossie corpus by path; read it through corpus_root()"
            for name, path in _modules(tests).items() if name not in exempt
            for line in _bypasses(ast.parse(path.read_text(encoding="utf-8")))]
