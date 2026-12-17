"""Law: no production module reads or writes a dataset's ``sql_table`` or ``sql``, or a field's ``primary_key`` or
``unique``, outside the one module holding their deprecated twins and the conversions.

The twins are deprecated properties, so the type gate (``reportDeprecated = "error"``, no new error over the baseline)
fails on every typed use; the AST checks below cover what it cannot see: keyword writes, string attribute names, and
receivers it cannot type.

Spec: compatibility/ossie-vocabulary › Pre-Ossie dataset keys convert with a deprecation; Python names follow the
vocabulary (a deprecated name fails SLayer's own type check).
"""

from __future__ import annotations

import ast
import importlib
import inspect
import json
import shutil
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.core.models import DatasetField, SlayerDataset

REPO = Path(__file__).resolve().parent.parent
SLAYER = REPO / "slayer"
BASELINE = REPO / ".basedpyright" / "baseline.json"
BASEDPYRIGHT = shutil.which("basedpyright", path=str(Path(sys.executable).parent))
#: The package holding the one module of the twins and conversions.
TWIN_PACKAGE = "slayer.core"


class Twin(BaseModel):
    """A deprecated attribute, a token its deprecation message names as the replacement, and a value to assign."""

    owner: str
    name: str
    replacement: str
    value: str

    @property
    def cls(self) -> type[BaseModel]:
        return {"SlayerDataset": SlayerDataset, "DatasetField": DatasetField}[self.owner]


TWINS = [
    Twin(owner="SlayerDataset", name="sql_table", replacement="source", value="'orders'"),
    Twin(owner="SlayerDataset", name="sql", replacement="source", value="'SELECT 1'"),
    Twin(owner="DatasetField", name="primary_key", replacement="primary_key", value="True"),
    Twin(owner="DatasetField", name="unique", replacement="unique_keys", value="True"),
]
TWIN_NAMES = frozenset(t.name for t in TWINS)
#: Twin names no other SLayer object carries, so a keyword or string naming one is a twin use wherever it appears.
UNAMBIGUOUS = frozenset({"sql_table", "unique"})
#: The constructor keywords each twin's owner no longer declares.
CONSTRUCTOR_KEYWORDS = {t.owner: frozenset(u.name for u in TWINS if u.owner == t.owner) for t in TWINS}


def _accessors(twin: Twin) -> property:
    found = inspect.getattr_static(twin.cls, twin.name, None)
    assert isinstance(found, property), f"{twin.owner}.{twin.name} is not a property: {found!r}"
    assert found.fget is not None
    assert found.fset is not None, f"{twin.owner}.{twin.name} is not assignable"
    return found


def _deprecation(function: Any) -> str:
    return str(getattr(function, "__deprecated__", "") or "")


def twin_module() -> str:
    """The one module the twins are defined in."""
    modules = {_accessors(t).fget.__module__ for t in TWINS}  # type: ignore[union-attr]
    assert len(modules) == 1, f"the twins are defined in several modules: {sorted(modules)}"
    return modules.pop()


def _twin_path() -> str | None:
    """The twin module's repository path; ``None`` while the twins are missing."""
    try:
        module = importlib.import_module(twin_module())
    except AssertionError:
        return None
    assert module.__file__ is not None
    return Path(module.__file__).resolve().relative_to(REPO).as_posix()


def _production_trees() -> Iterator[tuple[str, ast.AST]]:
    allowed = _twin_path()
    for path in sorted(SLAYER.rglob("*.py")):
        rel = path.relative_to(REPO).as_posix()
        if rel != allowed:
            yield rel, ast.parse(path.read_text(encoding="utf-8"))


def _callee(node: ast.Call) -> str | None:
    func = node.func
    return func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None


def _keyword_writes(tree: ast.AST) -> Iterator[tuple[int, str]]:
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        callee = _callee(node)
        named = {k.arg for k in node.keywords if k.arg}
        if callee in CONSTRUCTOR_KEYWORDS:
            yield from ((node.lineno, f"{callee}({k}=...)") for k in sorted(named & CONSTRUCTOR_KEYWORDS[callee]))
        elif callee == "assign":
            yield from ((node.lineno, f".assign({k}=...)") for k in sorted(named & UNAMBIGUOUS))
        elif callee == "model_copy":
            for k in node.keywords:
                if k.arg == "update" and isinstance(k.value, ast.Dict):
                    keys = {c.value for c in k.value.keys if isinstance(c, ast.Constant) and isinstance(c.value, str)}
                    yield from ((node.lineno, f".model_copy(update={{{n!r}: ...}})") for n in sorted(keys & UNAMBIGUOUS))
        elif callee in ("getattr", "setattr", "hasattr", "delattr") and len(node.args) >= 2:
            name = node.args[1]
            if isinstance(name, ast.Constant) and name.value in UNAMBIGUOUS:
                yield node.lineno, f"{callee}(..., {name.value!r})"


def _untyped(annotation: ast.expr | None) -> bool:
    if annotation is None:
        return True
    name = annotation.id if isinstance(annotation, ast.Name) else \
        annotation.attr if isinstance(annotation, ast.Attribute) else None
    return name in ("Any", "object")


def _untyped_receiver_uses(tree: ast.AST) -> Iterator[tuple[int, str]]:
    """A twin-named attribute of a parameter the type gate cannot type (unannotated, ``Any`` or ``object``)."""
    called = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        args = function.args
        params = [*args.posonlyargs, *args.args, *args.kwonlyargs]
        untyped = {a.arg for a in params if a.arg not in ("self", "cls") and _untyped(a.annotation)}
        for node in ast.walk(function):
            if isinstance(node, ast.Attribute) and node.attr in TWIN_NAMES and isinstance(node.value, ast.Name) \
                    and node.value.id in untyped and id(node) not in called:
                yield node.lineno, f"{node.value.id}.{node.attr} (untyped {node.value.id!r})"


# --------------------------------------------------------------------------- #
# The twins
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("twin", TWINS, ids=lambda t: f"{t.owner}.{t.name}")
def test_each_twin_is_a_deprecated_property_never_a_field(twin: Twin) -> None:
    assert twin.name not in twin.cls.model_fields
    accessors = _accessors(twin)
    for function in (accessors.fget, accessors.fset):
        message = _deprecation(function)
        assert message, f"{twin.owner}.{twin.name} is not declared deprecated to type checkers"
        assert twin.replacement in message


def test_the_twins_live_in_one_core_module() -> None:
    module = twin_module()
    assert module.startswith(f"{TWIN_PACKAGE}."), module


# --------------------------------------------------------------------------- #
# What the type gate cannot see
# --------------------------------------------------------------------------- #
def test_no_production_module_writes_a_twin_by_keyword_or_name() -> None:
    offenders = [f"{rel}:{line}: {what}" for rel, tree in _production_trees() for line, what in _keyword_writes(tree)]
    assert not offenders, "write the Ossie keys (source, primary_key, unique_keys):\n" + "\n".join(offenders)


def test_no_production_module_reads_a_twin_name_off_an_untyped_receiver() -> None:
    offenders = [f"{rel}:{line}: {what}" for rel, tree in _production_trees()
                 for line, what in _untyped_receiver_uses(tree)]
    assert not offenders, "type the receiver, so the type gate sees a twin use:\n" + "\n".join(offenders)


def test_the_scans_find_every_form() -> None:
    source = (
        "from typing import Any\n"
        "def f(d, a: Any, typed: int, x):\n"
        "    SlayerDataset(sql_table='t', sql='q', name='n')\n"
        "    DatasetField(primary_key=True, unique=True)\n"
        "    d.assign(sql_table='t', primary_key=['a'])\n"
        "    d.model_copy(update={'unique': True, 'primary_key': []})\n"
        "    getattr(d, 'sql_table')\n"
        "    _ = d.sql_table, a.unique, typed.primary_key, x.sql()\n"
        "    g = lambda c: c.primary_key\n"
    )
    tree = ast.parse(source)
    assert sorted(_keyword_writes(tree)) == [
        (3, "SlayerDataset(sql=...)"), (3, "SlayerDataset(sql_table=...)"), (4, "DatasetField(primary_key=...)"),
        (4, "DatasetField(unique=...)"), (5, ".assign(sql_table=...)"), (6, ".model_copy(update={'unique': ...})"),
        (7, "getattr(..., 'sql_table')"),
    ]
    assert sorted(_untyped_receiver_uses(tree)) == [
        (8, "a.unique (untyped 'a')"), (8, "d.sql_table (untyped 'd')"), (9, "c.primary_key (untyped 'c')")]


# --------------------------------------------------------------------------- #
# The type gate
# --------------------------------------------------------------------------- #
def _probe() -> tuple[str, dict[int, Twin]]:
    """A module reading and assigning every twin on typed receivers, and the twin each use line names."""
    lines = ["from __future__ import annotations", "from slayer.core.models import DatasetField, SlayerDataset",
             "def uses(d: SlayerDataset, f: DatasetField) -> None:"]
    expected: dict[int, Twin] = {}
    for twin in TWINS:
        receiver = "d" if twin.owner == "SlayerDataset" else "f"
        expected[len(lines)] = twin
        lines.append(f"    _ = {receiver}.{twin.name}")
        expected[len(lines)] = twin
        lines.append(f"    {receiver}.{twin.name} = {twin.value}")
    return "\n".join(lines) + "\n", expected


@pytest.fixture(scope="module")
def probe_findings(tmp_path_factory: pytest.TempPathFactory) -> tuple[dict[int, Twin], list[dict[str, Any]]]:
    assert BASEDPYRIGHT is not None, "basedpyright (a dev dependency) is not installed"
    source, expected = _probe()
    path = tmp_path_factory.mktemp("twin_probe") / "twin_probe.py"
    path.write_text(source, encoding="utf-8")
    out = subprocess.run([BASEDPYRIGHT, "--outputjson", "--project", str(REPO / "pyproject.toml"),
                          "--pythonpath", sys.executable, str(path)],
                         cwd=REPO, capture_output=True, text=True, check=False)
    return expected, json.loads(out.stdout)["generalDiagnostics"]


def test_every_typed_twin_use_fails_the_type_check(
        probe_findings: tuple[dict[int, Twin], list[dict[str, Any]]]) -> None:
    expected, findings = probe_findings
    wrong = {}
    for line, twin in sorted(expected.items()):
        hits = [f for f in findings if f.get("rule") == "reportDeprecated" and f["range"]["start"]["line"] == line]
        if len(hits) != 1 or hits[0]["severity"] != "error" or twin.replacement not in hits[0]["message"]:
            wrong[line] = (f"{twin.owner}.{twin.name}", [h["message"] for h in hits])
    assert not wrong, wrong


def test_the_type_baseline_grandfathers_no_deprecated_use_in_production() -> None:
    for twin in TWINS:
        assert _deprecation(_accessors(twin).fget), f"{twin.owner}.{twin.name} is not declared deprecated"
    files = json.loads(BASELINE.read_text(encoding="utf-8"))["files"]
    held = sorted(f for f, entries in files.items()
                  if f.startswith("./slayer/") and any(e.get("code") == "reportDeprecated" for e in entries))
    assert held == []
