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
    "sql/render/parse.py": "dialect SQL being rendered",
    "sql/reserved_keywords.py": "dialect SQL being rendered",
    "sql/sql_template.py": "SQL templates with {name} placeholders",
}
#: Mode B re-tokenisers still to move onto the parse tree.
MODE_B_TOKENIZE_VIOLATIONS = {
    "core/portable_sql.py": "DEV-2627",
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
    known = {*TOKENIZE_ALLOWED, *SQL_TOKENIZE_ALLOWED, *MODE_B_TOKENIZE_VIOLATIONS}
    offenders = sorted(
        rel for path in SLAYER.rglob("*.py")
        if (rel := path.relative_to(SLAYER).as_posix()) not in known and _calls_tokenize(path)
    )
    assert offenders == []


def test_the_sql_tokenizer_allowlists_name_real_tokenizers() -> None:
    assert all(_calls_tokenize(SLAYER / rel) for rel in {*SQL_TOKENIZE_ALLOWED, *MODE_B_TOKENIZE_VIOLATIONS})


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
        name="orders", data_source="mydb", sql_table="orders",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                 DatasetField(name="region", datatype=DataType.STRING), DatasetField(name="amount", datatype=DataType.FLOAT)],
    ))
    return store


async def test_quoted_identifier_in_a_filter_is_tagged(storage: YAMLStorage) -> None:
    query = SlayerQuery(population="orders", filters=['orders."region" = \'x\''], metrics=[QueryMetric(metric="count(orders.*)")])
    result = await extract_entities_from_query(query, storage=storage)
    assert "mydb.orders.region" in result.canonical_forms
