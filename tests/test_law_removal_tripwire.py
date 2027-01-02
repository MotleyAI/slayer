"""Removal tripwire: compatibility code tagged for removal fails the suite once its major version ships.

The tag is a call to ``slayer.core.deprecation.warn_deprecated``, ``raise_moved``, ``deprecated_input``,
``deprecated_spelling`` or ``scheduled_notice`` (any import spelling) with a string-literal ``removal``. Spec: compatibility/removal-tripwire.
"""

from __future__ import annotations

import ast
import textwrap
from pathlib import Path

from pydantic import BaseModel

import slayer
from tests.test_law_resource_ownership import _canonical, _import_bindings
import pytest

REPO = Path(__file__).resolve().parent.parent
SLAYER = REPO / "slayer"
HELPERS = frozenset({
    "slayer.core.deprecation.warn_deprecated", "slayer.core.deprecation.raise_moved",
    "slayer.core.deprecation.deprecated_input", "slayer.core.deprecation.scheduled_notice",
    "slayer.core.deprecation.deprecated_spelling", "slayer.core.deprecation.deprecated_stored_upgrade",
})
HELPER_MODULE = "slayer/core/deprecation.py"

#: Moved paths that keep the names a known 1.8.4 integrator imports (compatibility/integrator-1x-calls).
INTEGRATOR_KEPT_NAMES: dict[str, tuple[str, ...]] = {
    "core.formula": ("parse_formula", "AggregatedMeasureRef", "ArithmeticField", "MixedArithmeticField", "TransformField"),
    "engine.syntax": (
        "AggCall", "Arith", "ArrayLit", "BoolOp", "Cmp", "DottedRef", "Literal", "Placeholder", "Ref", "ScalarCall",
        "StarSource", "TransformCall", "TupleLit", "UnaryOp", "parse_filter_expr",
    ),
    "engine.schema_drift": (
        "EditModelDelete", "LiveTable", "WholeModelDelete", "compute_datasource_drops", "data_type_bucket",
        "diff_sql_table_model", "retype_findings",
    ),
    "sql.column_expansion": ("resolve_ref_target",),
}

#: The pre-2.0 stored upgrade paths: a pre-2.0 document's load, each pre-2.0 store-opening move, version-1 embeddings.
STORED_UPGRADE_PATHS: dict[tuple[str, str], str] = {
    ("slayer/storage/base.py", ""): "3.0",
    ("slayer/storage/yaml_storage.py", "pre-v4 flat layout"): "3.0",
    ("slayer/storage/yaml_storage.py", "memories.yaml"): "3.0",
    ("slayer/storage/yaml_storage.py", ".legacy"): "3.0",
    ("slayer/storage/sqlite_storage.py", "pre-v4 schema"): "3.0",
    ("slayer/storage/sqlite_storage.py", "integer ids"): "3.0",
    ("slayer/storage/sidecar_embedding_store.py", ""): "3.0",
}

#: Every covered workaround: (file, a token its message spells literally) -> removal version.
PINNED: dict[tuple[str, str], str] = {
    **{
        (f"slayer/{old.replace('.', '/')}.py", f"slayer.{old}"): "3.0"
        for old in (
            "sql.client", "sql.engine_factory", "sql.errors", "sql.sqlite_introspect", "sql.conformance",
            "engine.ingestion", "engine.schema_drift", "engine.schema_scope", "engine.introspect_utils",
            "engine.broken_dependents", "engine.internal_tables", "engine.fk_edges", "storage.type_refinement",
            "engine.home", "engine.dimension_routing", "engine.filter_reachability",
            "engine.join_safety", "engine.unrelated", "engine.syntax", "core.formula", "osi.expression",
            "core.join_edges", "core.join_search", "core.join_walker", "engine.cardinality.join_safety",
            "engine.column_dependency", "engine.model_reads", "importers.measures", "inspect.model_render",
            "sql.column_expansion", "storage.extension_columns", "storage.model_overlay", "osi.slayer_extension",
            "osi.dialects", "osi.source",
        )
    },
    # The names a known 1.8.4 integrator imports from four moved paths, one site each.
    **{
        (f"slayer/{old.replace('.', '/')}.py", f"slayer.{old}.{name}"): "3.0"
        for old, names in INTEGRATOR_KEPT_NAMES.items()
        for name in names
    },
    ("slayer/engine/population/__init__.py", "slayer.engine.population."): "3.0",
    ("slayer/engine/cardinality/__init__.py", "slayer.engine.cardinality."): "3.0",
    ("slayer/core/query.py", "strict"): "3.0",
    ("slayer/core/query.py", "An extension object in `population`"): "3.0",
    ("slayer/core/query.py", "broadcast"): "3.0",
    ("slayer/storage/base.py", "slayer.storage.base.StorageBackend.qualified_stored_queries"): "3.0",
    # Every deprecated Mode-B spelling: one door.
    ("slayer/core/legacy_spellings.py", ""): "3.0",
    ("slayer/engine/elaborate_env.py", "midnight"): "3.0",
    ("slayer/core/vocabulary.py", ""): "3.0",
    # Root-relative reference spellings: one door for a bare name, `count(*)` and a non-dataset first segment.
    ("slayer/engine/legacy_references.py", ""): "3.0",
    ("slayer/engine/binding.py", "before 2.0"): "3.0",
    # A home's former reading of a query reference, announced beside its source anchor's.
    ("slayer/engine/population/home_reading.py", "it used to read it along"): "3.0",
    # SLayer SQL's `expr TO MEASURE AS name`, read as `METRIC(expr) AS name`.
    ("slayer/lang/lower.py", "TO MEASURE AS"): "3.0",
    # SLayer SQL's setting `native_names`, accepted without effect.
    ("slayer/lang/lower.py", "the setting native_names"): "3.0",
    # The conformance spellings `ossie-l3` and `ossie-l2`, read as `ossie`.
    ("slayer/core/ossie_conformance.py", "conformance"): "3.0",
    # The string schema methods, and an unquoted dotted schema spelling read the old way.
    ("slayer/database/client.py", "list_schema_locations()"): "3.0",
    ("slayer/sql/dialects/schema_names.py", "quote a schema name holding a dot"): "3.0",
    # The retired shadowing error, under both names.
    ("slayer/core/errors.py", "never raised"): "3.0",
    # `slayer serve`'s MCP SSE transport.
    ("slayer/api/server.py", "SSE"): "3.0",
    # `cypher_filter`, replaced by `kinds`.
    ("slayer/search/service.py", "cypher_filter"): "3.0",
    ("slayer/cli.py", "--cypher-filter"): "3.0",
    # The help seeding entry points, replaced by the help catalog.
    ("slayer/memories/help_seed.py", "seed_help_memories"): "3.0",
    ("slayer/memories/help_seed.py", "with_bundled_help"): "3.0",
    # The seeded help-row ids, hidden and unwritable until help.* is an ordinary memory id.
    ("slayer/memories/help_rows.py", "is reserved until 3.0"): "3.0",
    # `ServerProfile.correlated_subqueries`, accepted and ignored.
    ("slayer/sql/dialects/base.py", "ServerProfile.correlated_subqueries"): "3.0",
    **STORED_UPGRADE_PATHS,
}


class Site(BaseModel):
    file: str
    line: int
    removal: str | None
    message: str

    @property
    def where(self) -> str:
        return f"{self.file}:{self.line}"


def _package_version() -> str:
    return slayer.__version__


def _major(version: str) -> int:
    return int(version.split(".")[0])


def _module_of(rel: str) -> str:
    return rel.removesuffix(".py").removesuffix("/__init__").replace("/", ".")


def _bindings(tree: ast.AST, *, rel: str) -> dict[str, str]:
    """``_import_bindings`` plus relative ``from . import`` forms."""
    bindings = _import_bindings(tree)
    package = _module_of(rel).split(".")
    if not rel.endswith("__init__.py"):
        package = package[:-1]
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level:
            base = package[: len(package) - (node.level - 1)]
            module = ".".join([*base, *([node.module] if node.module else [])])
            for alias in node.names:
                bindings[alias.asname or alias.name] = f"{module}.{alias.name}"
    return bindings


def _literal_text(node: ast.AST | None) -> str:
    """A message's literal text; interpolations read as ``{}``."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(str(v.value) if isinstance(v, ast.Constant) else "{}" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _literal_text(node.left) + _literal_text(node.right)
    return ""


def _sites_in(source: str, *, rel: str) -> list[Site]:
    tree = ast.parse(source)
    bindings = _bindings(tree, rel=rel)
    out: list[Site] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and _canonical(node.func, bindings) in HELPERS):
            continue
        keywords = {k.arg: k.value for k in node.keywords}
        removal = keywords.get("removal")
        out.append(Site(
            file=rel,
            line=node.lineno,
            removal=removal.value if isinstance(removal, ast.Constant) and isinstance(removal.value, str) else None,
            message=_literal_text(node.args[0] if node.args else keywords.get("message", keywords.get("old"))),
        ))
    return out


def _scan() -> list[Site]:
    return [
        site
        for path in sorted(SLAYER.rglob("*.py"))
        for site in _sites_in(path.read_text(), rel=path.relative_to(REPO).as_posix())
    ]


def _problems(sites: list[Site], *, version: str) -> list[str]:
    out: list[str] = []
    for site in sites:
        if site.removal is None:
            out.append(f"{site.where}: removal version is not a string literal: {site.message}")
        elif _major(site.removal) <= _major(version):
            out.append(f"{site.where}: due for removal in {site.removal} (package {version}): {site.message}")
    return out


def _feature(site: Site) -> tuple[str, str] | None:
    """The one pinned workaround a site's message names: its most specific matching token."""
    matches = [(f, token) for f, token in PINNED if f == site.file and token in site.message]
    specific = [m for m in matches if all(other[1] in m[1] for other in matches)]
    return specific[0] if len(specific) == 1 else None


def test_no_tagged_code_outlives_its_removal_version() -> None:
    problems = _problems(_scan(), version=_package_version())
    assert not problems, "remove the compatibility code (or fix its tag):\n" + "\n".join(problems)


def test_tagged_sites_are_exactly_the_covered_workarounds() -> None:
    sites = _scan()
    unmatched = [f"{s.where}: {s.message}" for s in sites if _feature(s) is None]
    assert not unmatched, "tagged sites matching no (or several) pinned workarounds:\n" + "\n".join(unmatched)
    features = [_feature(s) for s in sites]
    assert sorted(f for f in features if f is not None) == sorted(PINNED)
    wrong = [f"{s.where}: {s.removal}" for s in sites if (f := _feature(s)) is not None and s.removal != PINNED[f]]
    assert not wrong, "tagged sites with a removal version other than the pinned one:\n" + "\n".join(wrong)


def _named_at(version: str, monkeypatch: pytest.MonkeyPatch) -> set[tuple[str, str] | None]:
    monkeypatch.setattr(slayer, "__version__", version)
    sites = _scan()
    problems = _problems(sites, version=_package_version())
    return {_feature(s) for s in sites if any(p.startswith(f"{s.where}: ") for p in problems)}


def test_at_the_next_major_the_tripwire_names_every_pinned_site(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _named_at(f"{_major(_package_version()) + 1}.0.0", monkeypatch) == set(PINNED)


def test_at_3_0_the_tripwire_names_the_sse_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    assert ("slayer/api/server.py", "SSE") in _named_at("3.0.0", monkeypatch)


def test_at_3_0_the_tripwire_names_the_pre_2_0_stored_upgrade_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: The pre-2.0 stored upgrade paths are marked sites (and no storage site of a 2.x form)."""
    named = _named_at("3.0.0", monkeypatch)
    assert set(STORED_UPGRADE_PATHS) <= named
    assert {f for f in named if f is not None and f[0].startswith("slayer/storage/")
            and not f[1].startswith("slayer.")} == set(STORED_UPGRADE_PATHS)


def test_storage_code_emits_deprecations_only_through_the_helpers() -> None:
    offenders = [
        f"{path.relative_to(REPO).as_posix()}:{node.lineno}"
        for path in sorted((SLAYER / "storage").rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text()))
        if (isinstance(node, ast.Name) and node.id.endswith("FutureWarning"))
        or (isinstance(node, ast.Attribute) and node.attr.endswith("FutureWarning"))
    ]
    assert not offenders, "emit through slayer.core.deprecation's helpers:\n" + "\n".join(offenders)


def test_only_the_helper_emits_future_warnings() -> None:
    offenders = [
        f"{path.relative_to(REPO).as_posix()}:{node.lineno}"
        for path in sorted(SLAYER.rglob("*.py"))
        if path.relative_to(REPO).as_posix() != HELPER_MODULE
        for node in ast.walk(ast.parse(path.read_text()))
        if (isinstance(node, ast.Name) and node.id == "FutureWarning")
        or (isinstance(node, ast.Attribute) and node.attr == "FutureWarning")
    ]
    assert not offenders, "emit deprecations through warn_deprecated:\n" + "\n".join(offenders)


def test_aliased_and_relative_uses_are_found() -> None:
    source = textwrap.dedent("""
        import slayer.core.deprecation as dep
        from slayer.core import deprecation
        from slayer.core.deprecation import warn_deprecated as _wd
        from .deprecation import warn_deprecated
        from slayer.core.deprecation import raise_moved as _moved
        from .deprecation import raise_moved
        from slayer.core.deprecation import deprecated_input as _di
        from .deprecation import deprecated_input
        from .deprecation import scheduled_notice
        from .deprecation import deprecated_stored_upgrade

        def f():
            dep.warn_deprecated("a", removal="2.0")
            deprecation.warn_deprecated("b", removal="2.0")
            _wd("c", removal="2.0")
            warn_deprecated(message="d", removal="2.0")
            dep.raise_moved("e", "e2", removal="3.0")
            _moved("f", "f2", removal="3.0")
            raise_moved(old="g", new="g2", removal="3.0")
            dep.deprecated_input("h", "h2", removal="3.0")
            deprecation.deprecated_input("i", "i2", removal="3.0")
            _di("j", "j2", removal="3.0")
            deprecated_input(old="k", new="k2", removal="3.0")
            dep.scheduled_notice("l", removal="3.0")
            scheduled_notice(message="m", removal="3.0")
            deprecated_stored_upgrade(payload, removal="3.0")
    """)
    sites = _sites_in(source, rel="slayer/core/x.py")
    assert sorted((s.message, s.removal) for s in sites) == [
        ("", "3.0"), ("a", "2.0"), ("b", "2.0"), ("c", "2.0"), ("d", "2.0"), ("e", "3.0"), ("f", "3.0"), ("g", "3.0"),
        ("h", "3.0"), ("i", "3.0"), ("j", "3.0"), ("k", "3.0"), ("l", "3.0"), ("m", "3.0"),
    ]


def test_a_non_literal_removal_version_is_rejected() -> None:
    source = textwrap.dedent("""
        from slayer.core.deprecation import warn_deprecated
        REMOVAL = "2.0"

        def f(name):
            warn_deprecated(f"{name}() is deprecated", removal=REMOVAL)
    """)
    sites = _sites_in(source, rel="slayer/x.py")
    assert _problems(sites, version="1.6.0") == [
        "slayer/x.py:6: removal version is not a string literal: {}() is deprecated",
    ]


def test_a_non_literal_removal_version_on_a_moved_path_is_rejected() -> None:
    source = textwrap.dedent("""
        from slayer.core.deprecation import raise_moved
        REMOVAL = "3.0"

        raise_moved("slayer.old.mod", "slayer.new.mod", removal=REMOVAL)
    """)
    sites = _sites_in(source, rel="slayer/old/mod.py")
    assert _problems(sites, version="1.6.0") == [
        "slayer/old/mod.py:5: removal version is not a string literal: slayer.old.mod",
    ]


def test_unrelated_warn_calls_are_not_tags() -> None:
    source = textwrap.dedent("""
        import warnings
        from mylib.deprecation import warn_deprecated

        def f():
            warnings.warn("x", UserWarning)
            warn_deprecated("y", removal="2.0")
    """)
    assert _sites_in(source, rel="slayer/x.py") == []
