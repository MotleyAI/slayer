"""Mode B text is parsed only by ``core.syntax``; its consumers read the parse tree (system principle 8)."""

from __future__ import annotations

import ast
import inspect
from collections import Counter
from pathlib import Path

import pytest

from slayer.core import syntax
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.memories.resolver import extract_entities_from_query
from slayer.storage.yaml_storage import YAMLStorage
from slayer.usage_reporting.features import query_features

SLAYER = Path(__file__).resolve().parents[1] / "slayer"
#: Rewrite superseded stored spellings the current grammar rejects (storage principle 3), so they cannot use it.
TOKENIZE_ALLOWED = {
    "storage/sql_string_migration.py",
    "storage/rank_direction_migration.py",
}
WIRE_PACKAGES = ("facade", "pg_facade", "flight")


def _imports_tokenize(path: Path) -> bool:
    tree = ast.parse(path.read_text(), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(a.name.split(".")[0] == "tokenize" for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "tokenize":
            return True
    return False


def test_no_tokenize_outside_the_stored_version_migrations() -> None:
    offenders = sorted(
        rel for path in SLAYER.rglob("*.py")
        if (rel := path.relative_to(SLAYER).as_posix()) not in TOKENIZE_ALLOWED and _imports_tokenize(path)
    )
    assert offenders == []


def test_the_allowlist_names_real_tokenize_readers() -> None:
    assert all(_imports_tokenize(SLAYER / rel) for rel in TOKENIZE_ALLOWED)


#: Modules that tokenise dialect SQL, never Mode B, each with what it reads.
SQL_TOKENIZE_ALLOWED = {
    "core/models.py": "a dataset's raw SQL",
    "core/ossie_validity.py": "Ossie SQL expressions checked for vendor syntax",
    "database/client.py": "statements sent to the database",
    "importers/aggregates.py": "source-dialect measure SQL, counting ARRAY_AGG operands",
    "sql/dialects/duckdb.py": "DuckDB SQL, finding the LAMBDA keyword before a lambda's parameter",
    "sql/dialects/postgres.py": "PostgreSQL SQL, finding its @ prefix operator",
    "sql/render/parse.py": "dialect SQL being rendered",
    "sql/reserved_keywords.py": "dialect SQL being rendered",
    "sql/sql_predicate.py": "SQL-mode predicates generic SQL does not parse (a dialect operator such as @>)",
    "sql/sql_template.py": "SQL templates with {name} placeholders",
}


def _calls_tokenize(path: Path) -> bool:
    """Whether ``path`` calls a ``tokenize`` (sqlglot's, a dialect tokenizer's, or any other)."""
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        func = node.func if isinstance(node, ast.Call) else None
        if (isinstance(func, ast.Attribute) and func.attr == "tokenize") or (
                isinstance(func, ast.Name) and func.id == "tokenize"):
            return True
    return False


def test_sql_tokenizers_read_only_dialect_sql() -> None:
    known = {*TOKENIZE_ALLOWED, *SQL_TOKENIZE_ALLOWED}
    offenders = sorted(
        rel for path in SLAYER.rglob("*.py")
        if (rel := path.relative_to(SLAYER).as_posix()) not in known and _calls_tokenize(path)
    )
    assert offenders == []


def test_the_sql_tokenizer_allowlists_name_real_tokenizers() -> None:
    assert all(_calls_tokenize(SLAYER / rel) for rel in SQL_TOKENIZE_ALLOWED)


# --------------------------------------------------------------------------- #
# Only ``core.names`` and ``core.syntax`` decide whether text is an identifier
# --------------------------------------------------------------------------- #
#: The shared identifier patterns; no module but the two owners may use them.
_SHARED_PATTERNS = frozenset({"IDENTIFIER_RE", "IDENT_OR_PATH_RE", "NAME_PATTERN"})
_IDENTIFIER_CLASSES = ("[a-zA-Z_]", "[A-Za-z_]")
_IDENTIFIER_OWNERS = frozenset({"core/names.py", "core/syntax.py"})
#: Modules reading a language other than Ossie names, each with that language.
IDENTIFIER_REGEX_MODULES = {
    "cube/": "Cube's model files",
    "dbt/": "dbt's model files",
    "storage/legacy_grammar.py": "the superseded stored grammar",
}
#: ``(module, site)`` reading a language other than Ossie names; a site is a module-level assignment's target, a
#: function's qualified name, or ``import <name>``.
IDENTIFIER_REGEX_SITES = {
    ("core/json_path.py", "_KEY_RE"): "JSON path keys",
    ("core/models.py", "Aggregation._validate_name"): "custom aggregation names",
    ("core/models.py", "import NAME_PATTERN"): "custom aggregation names",
    ("core/query.py", "_VAR_PATTERN"): "{variable} placeholders",
    ("core/query.py", "_WHOLE_CALL_RE"): "function-call heads",
    ("engine/legacy_references.py", "_OLD_PLAIN_SOURCE_RE"): "spellings superseded before quoted names",
    ("engine/legacy_references.py", "_OLD_PLAIN_NAME_RE"): "spellings superseded before quoted names",
    ("facade/translator.py", "_COMMAND_SET_NAME_RE"): "PostgreSQL SET parameter names",
    ("lookml/expressions.py", "IDENTIFIER"): "column names in LookML's SQL",
    ("ir/variables.py", "_BOUND_VARIABLE_RE"): "{variable} placeholders",
    ("otel/logs.py", "_IDENTIFIER"): "log attribute names",
    ("sql/dialects/snowflake.py", "_SAFE_SNOWFLAKE_IDENT"): "Snowflake identifiers",
    ("core/source_names.py", "_BARE_CALL_RE"): "a dataset source's dialect SQL",
    ("core/source_names.py", "PLAIN_PART"): "a dataset source's dialect SQL",
    ("sql/sql_predicate.py", "_COLON_AGG_RE"): "the retired colon aggregation spelling",
    ("sql/sql_template.py", "_NAME_RE"): "SQL template placeholders",
    ("sql/sql_template.py", "_LITERAL_PART_RE"): "SQL template placeholders",
    ("storage/granularity_rename.py", "_TOKEN"): "superseded stored spellings",
}


def _identifier_regex_sites(path: Path) -> set[str]:
    """Where ``path`` uses a shared identifier pattern or writes an identifier character class."""
    found: set[str] = set()

    def visit(node: ast.AST, scope: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = scope
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                inner = f"{scope}.{child.name}" if scope else child.name
            elif not scope and isinstance(child, (ast.Assign, ast.AnnAssign)):
                targets = child.targets if isinstance(child, ast.Assign) else [child.target]
                inner = ",".join(t.id for t in targets if isinstance(t, ast.Name)) or "<module>"
            if isinstance(child, ast.alias) and child.name in _SHARED_PATTERNS:
                found.add(f"import {child.name}")
            elif (isinstance(child, ast.Name) and child.id in _SHARED_PATTERNS) or (
                    isinstance(child, ast.Attribute) and child.attr in _SHARED_PATTERNS) or (
                    isinstance(child, ast.Constant) and isinstance(child.value, str)
                    and any(c in child.value for c in _IDENTIFIER_CLASSES)):
                found.add(inner or "<module>")
            visit(child, inner)

    visit(ast.parse(path.read_text(), filename=str(path)), "")
    return found


def _identifier_regex_modules() -> dict[str, set[str]]:
    out = {}
    for path in SLAYER.rglob("*.py"):
        rel = path.relative_to(SLAYER).as_posix()
        if rel not in _IDENTIFIER_OWNERS and not rel.startswith(tuple(IDENTIFIER_REGEX_MODULES)):
            if sites := _identifier_regex_sites(path):
                out[rel] = sites
    return out


def test_only_core_names_and_syntax_decide_by_regex_whether_text_is_an_identifier() -> None:
    offenders = {rel: sorted(s for s in sites if (rel, s) not in IDENTIFIER_REGEX_SITES)
                 for rel, sites in _identifier_regex_modules().items()}
    assert {rel: sites for rel, sites in offenders.items() if sites} == {}


def test_the_identifier_regex_allowlists_name_real_sites() -> None:
    found = _identifier_regex_modules()
    assert [key for key in IDENTIFIER_REGEX_SITES if key[1] not in found.get(key[0], set())] == []
    assert all(any(p.relative_to(SLAYER).as_posix().startswith(prefix) and _identifier_regex_sites(p)
                   for p in SLAYER.rglob("*.py")) for prefix in IDENTIFIER_REGEX_MODULES)


# --------------------------------------------------------------------------- #
# SLayer SQL statements are parsed only by ``core.syntax``
# --------------------------------------------------------------------------- #
def _imported_roots(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(), filename=str(path))
    roots = {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    return roots | {(n.module or "").split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}


def test_only_core_syntax_holds_a_grammar() -> None:
    assert sorted(path.relative_to(SLAYER).as_posix() for path in SLAYER.rglob("*.py")
                  if "pyparsing" in _imported_roots(path)) == ["core/syntax.py"]


def test_the_sql_front_end_reads_no_text() -> None:
    """``slayer.lang`` reads the statement tree only: no tokeniser, grammar, regex or SQL parser."""
    modules = sorted((SLAYER / "lang").rglob("*.py"))
    assert modules
    offenders = {m.relative_to(SLAYER).as_posix(): found for m in modules
                 if (found := _imported_roots(m) & {"tokenize", "pyparsing", "re", "regex", "sqlglot", "shlex"})}
    assert offenders == {}


def _syntax_readers() -> set[str]:
    """The public functions of ``core.syntax``: each reads Mode B text."""
    return {name for name, value in vars(syntax).items() if inspect.isfunction(value) and not name.startswith("_")}


def _read_from_core_syntax(path: Path) -> set[str]:
    """The readers of ``core.syntax`` ``path`` imports (every one, when it imports the module itself)."""
    tree = ast.parse(path.read_text(), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "slayer.core.syntax":
            found |= {a.name for a in node.names} & _syntax_readers()
        elif isinstance(node, ast.ImportFrom) and node.module == "slayer.core" and any(
                a.name == "syntax" for a in node.names):
            found |= _syntax_readers()
        elif isinstance(node, ast.Import) and any(a.name == "slayer.core.syntax" for a in node.names):
            found |= _syntax_readers()
    return found


def test_the_wire_protocols_read_no_statement() -> None:
    """A wire package routes a statement and hands its text on: no tokeniser or grammar, no reader of ``core.syntax``."""
    modules = sorted(m for package in WIRE_PACKAGES for m in (SLAYER / package).rglob("*.py"))
    assert {m.relative_to(SLAYER).parts[0] for m in modules} == set(WIRE_PACKAGES)
    offenders = {m.relative_to(SLAYER).as_posix(): sorted(found) for m in modules
                 if (found := (_imported_roots(m) & {"tokenize", "pyparsing", "shlex"}) | _read_from_core_syntax(m))}
    assert offenders == {}


def test_the_statement_entry_point_is_in_core_syntax() -> None:
    syntax = (SLAYER / "core" / "syntax.py").read_text()
    assert "def parse_statement(" in syntax


# --------------------------------------------------------------------------- #
# Usage reporting reads the parse tree
# --------------------------------------------------------------------------- #
def _features(*metrics: str) -> tuple[Counter[str], Counter[str]]:
    found = query_features({"population": "m", "metrics": list(metrics)})
    return Counter(found.aggregations), Counter(found.flags)


@pytest.mark.parametrize(("formula", "aggregation", "flag"), [
    ("sum(x)::int", "sum", "cast"),
    ("CAST(avg(y) AS DOUBLE)", "avg", "cast"),
    ("TRY_CAST(sum(y) AS INT)", "sum", "try_cast"),
    ("count(*) FILTER (WHERE z > 0)", "count", "aggregate_filter"),
])
def test_grammar_forms_count_no_custom(formula: str, aggregation: str, flag: str) -> None:
    aggregations, flags = _features(formula)
    assert aggregations == Counter({aggregation: 1})
    assert flags[flag] == 1


def test_count_distinct_counts_as_count_distinct() -> None:
    assert _features("count(DISTINCT x)")[0] == Counter({"count_distinct": 1})


def test_an_unknown_call_stays_custom() -> None:
    found = query_features({"population": "m", "metrics": ["array_size(m.tags)"]})
    assert Counter(found.aggregations) == Counter({"custom": 1})
    assert found.functions == []


# --------------------------------------------------------------------------- #
# Memory tagging reads the parse tree
# --------------------------------------------------------------------------- #
@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    store = YAMLStorage(base_dir=str(tmp_path))
    await store.save_datasource(DatasourceConfig(name="mydb", type="postgres", host="x"))
    await store.save_dataset(SlayerDataset(
        name="orders", data_source="mydb", source="orders",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                 DatasetField(name="region", datatype=DataType.STRING), DatasetField(name="amount", datatype=DataType.FLOAT)], primary_key=['id'],
    ))
    return store


async def test_quoted_identifier_in_a_filter_is_tagged(storage: YAMLStorage) -> None:
    query = SlayerQuery(population="orders", filters=['orders."region" = \'x\''], metrics=[QueryMetric(metric="count(orders.*)")])
    result = await extract_entities_from_query(query, storage=storage)
    assert "mydb.orders.region" in result.canonical_forms
