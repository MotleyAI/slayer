"""Law (system principle 17): errors and warnings speak the query's language — a refusal or a warning names its place
and its fix in the language its query was written in, never by a term of SLayer's internals.

Seven checks: no ``QueryTypeError`` construction site in ``slayer/`` passes free-text advice or a location in a
query object's terms, nor spells a list element ``.value`` there; every remedy and location kind has a SQL rendering;
no SQL rendering names a query object's key; every warning kind carrying a place restates as a statement part or the
statement; no refused statement's error and no text of the statement path says "Mode A" or "Mode B".
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import slayer
import slayer.lang
from slayer.core import errors
from slayer.core.warnings import SlayerWarning
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from tests._slayer_sql_fixtures import MODULE_LOOP, run, scott_fixtures
from tests._statement_warning_fixtures import INTERNAL_TERM, error_text, kind_of, located_kinds, place_problems, restated

backend, scott = scott_fixtures()
ROOT = Path(slayer.__file__).parent
#: The keys of a query object a statement does not spell; ``order`` only as a word of its own, not ``ORDER BY``.
JSON_KEYS = re.compile(r"\b(dimensions|time_dimensions|metrics|filters|population|distinct_dimension_values|"
                       r"source_queries)\b|(?<!in )\border\b(?! by)")
#: A native location: a part kind of the query object, then its name.
NATIVE_PLACE = re.compile(r"^(metric|dimension|time dimension|transform|filter|order item|stage)\b")
#: The native spelling of a list's element.
ELEMENT = re.compile(r"\.value\b")
SAMPLE_REFERENCES = ["emp.job", "emp.hiredate"]
#: A statement with a select item, a time bucket, a measure, WHERE and HAVING conditions and an ORDER BY item.
RICH = ("SELECT deptno, date_trunc('year', hiredate) AS y, AGG(sum_sal) AS s FROM scott_model.emp "
        "WHERE job <> 'PRESIDENT' GROUP BY 1, 2 HAVING AGG(sum_sal) > 0 ORDER BY s")
#: A CTE stage ``t`` and the final query over it.
STAGED = "WITH t AS (SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno) SELECT AVG(s) AS a FROM t"


def _families() -> set[str]:
    found: set[str] = set()
    pending = [errors.QueryTypeError]
    while pending:
        cls = pending.pop()
        for sub in cls.__subclasses__():
            found.add(sub.__name__)
            pending.append(sub)
    return found


# --------------------------------------------------------------------------- #
# Construction sites
# --------------------------------------------------------------------------- #
class _Module:
    """One source module: its text constants by name, at module level and per function."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.tree = ast.parse(path.read_text(encoding="utf-8"))
        self.parents: dict[ast.AST, ast.AST] = {}
        for node in ast.walk(self.tree):
            for child in ast.iter_child_nodes(node):
                self.parents[child] = node
        self.functions = {node.name: node for node in self.tree.body
                          if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
        self.bound: dict[ast.AST, dict[str, list[ast.expr]]] = {}
        for node in ast.walk(self.tree):
            if isinstance(node, ast.Assign):
                targets, value = node.targets, node.value
            elif isinstance(node, ast.AnnAssign) and node.value is not None:
                targets, value = [node.target], node.value
            else:
                continue
            for target in targets:
                if isinstance(target, ast.Name):
                    self.bound.setdefault(self._scope(node), {}).setdefault(target.id, []).append(value)

    def _assigned(self, name: str, scope: ast.AST) -> list[ast.expr]:
        return self.bound.get(scope, {}).get(name, [])

    def _scope(self, node: ast.AST) -> ast.AST:
        while node in self.parents:
            node = self.parents[node]
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                return node
        return self.tree

    def texts(self, value: ast.expr, *, seen: frozenset[str] = frozenset(), calls: bool = False) -> Iterator[str]:
        """Every literal text ``value`` may contribute, through names bound to text in its function or module, and
        with ``calls`` through what the module's own functions it calls return."""
        for node in ast.walk(value):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                yield node.value
            elif isinstance(node, ast.Name) and node.id not in seen:
                scope = self._scope(value)
                bound = self._assigned(node.id, scope) or (
                    self._assigned(node.id, self.tree) if scope is not self.tree else [])
                for expr in bound:
                    yield from self.texts(expr, seen=seen | {node.id}, calls=calls)
            elif calls and isinstance(node, ast.Call) and isinstance(node.func, ast.Name) \
                    and node.func.id in self.functions and node.func.id not in seen:
                for returned in ast.walk(self.functions[node.func.id]):
                    if isinstance(returned, ast.Return) and returned.value is not None:
                        yield from self.texts(returned.value, seen=seen | {node.func.id}, calls=True)

    def sites(self, families: set[str]) -> Iterator[tuple[int, str, str, ast.expr]]:
        """``(line, class, keyword, value)`` of each ``suggestion=`` / ``location=`` a family is built with."""
        for node in ast.walk(self.tree):
            if not isinstance(node, ast.Call):
                continue
            name = self._family(node, families)
            if name is None:
                continue
            for keyword in node.keywords:
                if keyword.arg in ("suggestion", "location"):
                    yield node.lineno, name, keyword.arg, keyword.value

    def _family(self, call: ast.Call, families: set[str]) -> str | None:
        func = call.func
        if isinstance(func, ast.Name) and func.id in families:
            return func.id
        if isinstance(func, ast.Attribute) and func.attr in families:
            return func.attr
        if isinstance(func, ast.Attribute) and func.attr == "__init__" and isinstance(func.value, ast.Call) \
                and isinstance(func.value.func, ast.Name) and func.value.func.id == "super":
            owner = self._class(call)
            return owner if owner in families else None
        return None

    def _class(self, node: ast.AST) -> str | None:
        while node in self.parents:
            node = self.parents[node]
            if isinstance(node, ast.ClassDef):
                return node.name
        return None


def _violations() -> list[str]:
    families = _families()
    found = []
    for path in sorted(ROOT.rglob("*.py")):
        source = path.read_text(encoding="utf-8")
        if not any(name in source for name in families):
            continue
        module = _Module(path)
        for line, family, keyword, value in module.sites(families):
            for text in module.texts(value):
                place = keyword == "location" and NATIVE_PLACE.match(text.strip())
                if JSON_KEYS.search(text) or place:
                    found.append(f"{path.relative_to(ROOT.parent)}:{line} {family} {keyword}: {text!r}")
    return found


def test_no_construction_site_passes_advice_or_a_place_in_query_object_terms() -> None:
    found = _violations()
    assert not found, "\n".join(found)


def _element_spellings() -> list[str]:
    families = _families()
    found = []
    for path in sorted(ROOT.rglob("*.py")):
        if not any(name in path.read_text(encoding="utf-8") for name in families):
            continue
        module = _Module(path)
        for line, family, keyword, value in module.sites(families):
            found += [f"{path.relative_to(ROOT.parent)}:{line} {family} {keyword}: {text!r}"
                      for text in module.texts(value, calls=True) if ELEMENT.search(text)]
    return found


def test_no_construction_site_spells_a_list_element_in_free_text() -> None:
    found = _element_spellings()
    assert not found, "\n".join(found)


def test_the_scan_sees_the_families() -> None:
    assert {"TimeAxisError", "PartitionKeyError", "PositionTypingError", "TimeDimensionFieldError"} <= _families()


# --------------------------------------------------------------------------- #
# Renderings
# --------------------------------------------------------------------------- #
def _kinds(name: str) -> list[Any]:
    kinds = list(getattr(errors, name))
    assert kinds, name
    return kinds


@pytest.mark.parametrize("kind", _kinds("RemedyKind") if hasattr(errors, "RemedyKind") else ["missing"])
def test_every_remedy_kind_renders_in_sql_without_a_query_object_key(kind: Any) -> None:
    remedy = getattr(errors, "Remedy")(kind=kind, references=[errors.RemedyReference(native=r)
                                                               for r in SAMPLE_REFERENCES])
    text = getattr(slayer.lang, "remedy_sql")(remedy)
    assert isinstance(text, str)
    assert text.strip()
    assert JSON_KEYS.search(text) is None, text


#: (entry list, stage, index) → the statement part as written, for ``RICH`` and ``STAGED``.
WRITTEN = {
    RICH: {("dimensions", None, 0): "deptno", ("time_dimensions", None, 0): "y", ("metrics", None, 0): "s",
           ("filters", None, 0): "job <> 'PRESIDENT'", ("filters", None, 1): "AGG(sum_sal) > 0",
           ("order", None, 0): "s"},
    STAGED: {("dimensions", "t", 0): "deptno", ("metrics", "t", 0): "s", ("metrics", None, 0): "a"},
}


@MODULE_LOOP
@pytest.mark.parametrize("text", WRITTEN, ids=["one query", "a CTE"])
async def test_a_location_maps_to_the_statement_part_as_written(scott: SlayerQueryEngine, text: str) -> None:
    conversion = await convert(scott, text, conformance="slayer", data_source=None)
    part, kind = getattr(errors, "QueryPart"), getattr(errors, "PartKind")
    for (entries, stage, index), want in WRITTEN[text].items():
        assert conversion.written(part(kind=kind(entries), stage=stage, index=index)) == want, (entries, stage, index)


@MODULE_LOOP
async def test_every_location_kind_renders_as_a_statement_part_or_nothing(scott: SlayerQueryEngine) -> None:
    conversion = await convert(scott, RICH, conformance="slayer", data_source=None)
    part = getattr(errors, "QueryPart")
    for kind in _kinds("PartKind"):
        written = conversion.written(part(kind=kind, index=0))
        assert written is None or written in RICH, (kind, written)
        assert written is None or "sum_sal_" not in written, (kind, written)


# --------------------------------------------------------------------------- #
# Warnings
# --------------------------------------------------------------------------- #
#: A statement with one measure item ``payroll`` and one condition.
PLACED = "SELECT deptno, AGG(sum_sal) AS payroll FROM scott_model.emp WHERE job <> 'PRESIDENT' GROUP BY 1"
NATIVE_STAGE = "stages[0]"
BY_TYPE = {"str": "x", "bool": False, "int": 0}


def _native_warning(cls: type[SlayerWarning], *, conversion: Any) -> SlayerWarning:
    """A ``cls`` warning of ``PLACED``'s native query, placed as a native query places it."""
    condition = next(p.native for p in conversion.parts if p.kind == "filters")
    part, kind = getattr(errors, "QueryPart"), getattr(errors, "PartKind")
    known = {"location": NATIVE_STAGE, "metric": "payroll", "metrics": ["payroll"], "filter_text": condition,
             "part": part(kind=kind.FILTERS, name=condition, index=0),
             "entry": part(kind=kind.METRICS, name="payroll", index=0)}
    values = {}
    for name, field in cls.model_fields.items():
        if name in known:
            values[name] = known[name]
        elif field.is_required():
            values[name] = BY_TYPE.get(str(field.annotation).removeprefix("<class '").removesuffix("'>"), [])
    return cls(**values)


@MODULE_LOOP
@pytest.mark.parametrize("cls", located_kinds(), ids=kind_of)
async def test_every_located_warning_kind_restates_as_a_statement_part(scott: SlayerQueryEngine,
                                                                       cls: type[SlayerWarning]) -> None:
    conversion = await convert(scott, PLACED, conformance="slayer", data_source=None)
    warning = restated(_native_warning(cls, conversion=conversion), conversion)
    assert place_problems(warning, names=[p.text for p in conversion.parts]) == []


def test_the_scan_sees_the_located_kinds() -> None:
    assert {"associated", "semi_join_pushed", "absent_value", "repeated_rows"} <= {kind_of(c) for c in located_kinds()}


#: Statements the expression reader refuses, one per message it builds on a statement's path.
UNREAD = [
    "SELECT () AS x FROM scott_model.emp",
    "SELECT empno FROM scott_model.emp WHERE sal > 1 AND ()",
    "SELECT empno FROM scott_model.emp WHERE sal IN ()",
    "SELECT empno FROM scott_model.emp WHERE (sal > 1",
    "SELECT empno FROM scott_model.emp WHERE sal > 1)",
    "SELECT metric(sal) + 1 AS x FROM scott_model.emp",
    "SELECT empno FROM scott_model.emp WHERE foo(sal) > 1",
    "SELECT empno, sal.foo() AS x FROM scott_model.emp",
    "SELECT date_trunc('month') AS b, COUNT(*) AS n FROM scott_model.emp GROUP BY 1",
    "SELECT date_trunc('15 minutes', hiredate) AS b, COUNT(*) AS n FROM scott_model.emp GROUP BY 1",
    "SELECT empno FROM scott_model.emp WHERE date_trunc('15 minutes', hiredate) > '1981-01-01'",
    "SELECT empno FROM scott_model.emp WHERE hiredate > now() - INTERVAL 'x'",
    "SELECT empno FROM scott_model.emp WHERE hiredate > now() - INTERVAL '3 fortnights'",
    "SELECT empno FROM scott_model.emp WHERE hiredate > now() - interval(3, 'fortnight')",
    "SELECT extract(fortnight FROM hiredate) AS x FROM scott_model.emp",
    "SELECT empno FROM scott_model.emp WHERE sal -> 'a' = 1",
    "SELECT empno, SUM(sal) OVER (PARTITION BY ()) AS x FROM scott_model.emp",
    "SELECT empno FROM scott_model.emp WHERE sal > {? 1 ?}",
]


async def _refusal_text(engine: SlayerQueryEngine, text: str) -> str | None:
    """The error ``text`` fails with, as its reader sees it; ``None`` when it runs."""
    try:
        await run(engine, text, dry_run=True)
    except (errors.SlayerError, ValueError) as error:
        return error_text(error)
    return None


@MODULE_LOOP
async def test_no_refused_statement_names_an_internal_term(scott: SlayerQueryEngine) -> None:
    refusals = {text: await _refusal_text(scott, text) for text in UNREAD}
    ran = [text for text, refusal in refusals.items() if refusal is None]
    assert not ran, ran
    found = [f"{text}\n    {refusal}" for text, refusal in refusals.items() if INTERNAL_TERM.search(refusal or "")]
    assert not found, "\n".join(found)


#: The modules only a statement's path reads.
STATEMENT_PATH = [*sorted((ROOT / "lang").glob("*.py")), ROOT / "engine" / "slayer_sql.py"]


def _docstrings(tree: ast.AST) -> set[ast.AST]:
    owners = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
    return {node.body[0].value for node in ast.walk(tree) if isinstance(node, owners) and node.body
            and isinstance(node.body[0], ast.Expr) and isinstance(node.body[0].value, ast.Constant)}


def _internal_terms() -> list[str]:
    found = []
    for path in STATEMENT_PATH:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        skipped = _docstrings(tree)
        found += [f"{path.relative_to(ROOT.parent)}:{node.lineno}: {node.value!r}" for node in ast.walk(tree)
                  if isinstance(node, ast.Constant) and isinstance(node.value, str) and node not in skipped
                  and INTERNAL_TERM.search(node.value)]
    return found


def test_no_text_of_the_statement_path_names_an_internal_term() -> None:
    assert len(STATEMENT_PATH) > 5
    found = _internal_terms()
    assert not found, "\n".join(found)
