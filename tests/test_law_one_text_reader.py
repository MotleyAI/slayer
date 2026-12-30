"""One reader of SLayer text: YAML is loaded only by ``slayer/core/document_text.py``.

Import-binding-aware AST check over ``slayer/**``. Cube and dbt read foreign formats with their own parsers.
"""

from __future__ import annotations

import ast
import textwrap
from pathlib import Path

from tests.test_law_resource_ownership import _canonical, _import_bindings

REPO = Path(__file__).resolve().parent.parent
SLAYER = REPO / "slayer"

#: The one reader.
READER = "slayer/core/document_text.py"
#: Readers of foreign formats.
EXEMPT = ("slayer/cube/", "slayer/dbt/")

_LOADS = {f"yaml.{verb}{suffix}" for verb in ("load", "safe_load", "full_load", "unsafe_load")
          for suffix in ("", "_all")}


def _sites(tree: ast.AST) -> list[tuple[int, str]]:
    bindings = _import_bindings(tree)
    out = [(node.lineno, f"`{canonical}`") for node in ast.walk(tree)
           if isinstance(node, ast.Call) and (canonical := _canonical(node.func, bindings)) in _LOADS]
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            modules = [node.module or ""]
        else:
            continue
        out += [(node.lineno, f"import of `{m}`") for m in modules if m.split(".")[0] == "ruamel"]
    return sorted(out)


def _allowed(relpath: str) -> bool:
    return relpath == READER or relpath.startswith(EXEMPT)


def _violations() -> list[str]:
    out: list[str] = []
    for path in sorted(SLAYER.rglob("*.py")):
        rel = path.relative_to(REPO).as_posix()
        if not _allowed(rel):
            out.extend(f"{rel}:{line}: {site}" for line, site in _sites(ast.parse(path.read_text(encoding="utf-8"))))
    return out


def test_only_the_one_reader_loads_yaml() -> None:
    violations = _violations()
    assert not violations, f"{len(violations)} YAML load(s) outside {READER}:\n" + "\n".join(violations)


def test_the_reader_and_every_exempt_path_exist() -> None:
    for rel in (READER, *EXEMPT):
        assert (REPO / rel).exists(), rel


def test_the_scanner_sees_every_kind_of_load() -> None:
    source = textwrap.dedent("""
        import yaml
        import yaml as y
        import ruamel.yaml
        from yaml import safe_load, load_all as everything
        from ruamel.yaml import YAML

        def f(text):
            yaml.load(text, Loader=yaml.SafeLoader)
            yaml.safe_load(text)
            yaml.full_load(text)
            yaml.unsafe_load(text)
            yaml.load_all(text)
            yaml.safe_load_all(text)
            yaml.full_load_all(text)
            yaml.unsafe_load_all(text)
            y.safe_load(text)
            safe_load(text)
            everything(text)
    """)
    assert len(_sites(ast.parse(source))) == 13


def test_writing_yaml_and_other_loads_are_not_reads() -> None:
    source = textwrap.dedent("""
        import json
        import yaml

        def f(data, store):
            yaml.safe_dump(data)
            yaml.dump(data)
            json.loads("{}")
            store.load(data)
    """)
    assert _sites(ast.parse(source)) == []
