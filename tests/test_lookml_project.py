"""A LookML project is read from files and resolved as Looker resolves it (spec: importers/lookml-import ›
A LookML project imports from files, › The project is resolved as Looker resolves it)."""

from __future__ import annotations

import ast
import importlib
import socket
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

import slayer
from tests._lookml_fixtures import (
    JOIN_CUSTOMERS, MODEL_HEAD, SHOP_DS, SHOP_PROJECT, dim, explore, import_shop, run_import, shop_project, view,
    write_project,
)

SHOP_VIEWS = {"orders_view", "customers_view", "regions_view", "order_items_view"}
PACKAGE = Path(slayer.__file__).parent / "lookml"


# --------------------------------------------------------------------------- #
# › A LookML project imports from files
# --------------------------------------------------------------------------- #
def test_the_shop_project(tmp_path: Path) -> None:
    imported = run_import(SHOP_PROJECT, tmp_path)
    assert SHOP_VIEWS | {"orders"} <= imported.names()
    assert "composite" in imported.dump("orders")
    assert (imported.store / "lookml_import_report.json").exists()


def test_it_reads_no_network(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the importer opened a network connection")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    imported = run_import(SHOP_PROJECT, tmp_path)
    assert "orders" in imported.names()


@pytest.mark.timeout(60)
@pytest.mark.parametrize("text", [
    "this is { not lookml ]] at all",
    "view: stray { dimension: x { type: string } }\n;\n",  # lkml hangs on a lone ';' outside a string
    "view: stray { dimension: x { sql: ${TABLE}.x } }",  # an expression block never closed
], ids=["not_lookml", "lone_semicolon", "unclosed_sql"])
def test_a_file_that_does_not_parse(tmp_path: Path, text: str) -> None:
    imported = import_shop(tmp_path, files={"views/broken.view.lkml": text})
    assert SHOP_VIEWS | {"orders"} <= imported.names()
    assert imported.entries("broken.view.lkml")
    assert imported.value("orders_view.count", population="orders_view") == 4


def _two_models(root: Path) -> Path:
    ops = 'connection: "warehouse"\n\ninclude: "/views/*.view"\n\n' + explore("ops_orders", "view_name: orders")
    return shop_project(root, files={"ops.model.lkml": ops})


def test_two_connections_one_mapped(tmp_path: Path) -> None:
    imported = run_import(_two_models(tmp_path / "project"), tmp_path, args=["--connection", "shop=shop"])
    assert "orders" in imported.names()
    assert "ops_orders" not in imported.names()
    assert imported.entries("ops", "warehouse")


def test_two_connections_both_mapped(tmp_path: Path) -> None:
    imported = run_import(_two_models(tmp_path / "project"), tmp_path, datasources=(SHOP_DS, "wh"),
                          args=["--connection", "shop=shop", "--connection", "warehouse=wh"])
    assert imported.dataset("orders", data_source=SHOP_DS) is not None
    assert imported.dataset("ops_orders", data_source="wh") is not None
    assert imported.dataset("orders_view", data_source="wh") is not None
    assert not imported.entries("warehouse")


NATIVE_TOTALS = ("view: customer_totals {\n  derived_table: {\n    explore_source: orders {\n"
                 "      column: customer_id { field: orders.customer_id }\n"
                 "      column: total { field: orders.total_amount }\n    }\n  }\n}\n")


def test_an_explore_imports_with_its_datasource_not_configured(tmp_path: Path) -> None:
    """With no datasource to run a query on, an explore is stored as storage checks it; a derived table of an explore,
    whose fields come from running its query, is reported."""
    project = shop_project(tmp_path / "project", files={"views/customer_totals.view.lkml": NATIVE_TOTALS})
    imported = run_import(project, tmp_path, datasources=())
    assert "composite" in imported.dump("orders")
    assert "customer_totals_view" not in imported.names()
    assert imported.entries("customer_totals", "not configured", severity="dropped")


# --------------------------------------------------------------------------- #
# › The project is resolved as Looker resolves it
# --------------------------------------------------------------------------- #
def test_a_constant_in_a_table_name(tmp_path: Path) -> None:
    orders = (SHOP_PROJECT / "views" / "orders.view.lkml").read_text(encoding="utf-8")
    imported = import_shop(tmp_path, files={
        "manifest.lkml": 'project_name: "shop"\n\nconstant: schema {\n  value: "main"\n}\n',
        "views/orders.view.lkml": orders.replace("sql_table_name: orders ;;", "sql_table_name: @{schema}.orders ;;")})
    assert imported.stored("orders_view").source == "main.orders"
    assert imported.value("orders_view.count", population="orders_view") == 4


def test_a_view_the_model_does_not_include(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, files={"elsewhere/stray.view.lkml": view("stray", dim("id"), table="orders")})
    assert "stray_view" not in imported.names()
    assert SHOP_VIEWS <= imported.names()


@pytest.mark.parametrize("include", [
    'include: "/views/*.view"',
    'include: "/views/*.view.lkml"',
    'include: "views/*.view"',
    'include: "/**/*.view"',
    "\n".join(f'include: "/views/{name}.view"' for name in ("orders", "customers", "regions", "order_items")),
], ids=["root_glob", "with_extension", "relative_to_the_file", "recursive_glob", "one_file_each"])
def test_include_forms(tmp_path: Path, include: str) -> None:
    project = shop_project(tmp_path / "project", files={
        "shop.model.lkml": f'connection: "shop"\n\n{include}\n\n' + explore()})
    imported = run_import(project, tmp_path)
    assert SHOP_VIEWS | {"orders"} <= imported.names()


def test_an_include_relative_to_a_file_in_a_folder(tmp_path: Path) -> None:
    project = shop_project(tmp_path / "project", files={
        "models/shop.model.lkml": 'connection: "shop"\n\ninclude: "../views/*.view"\n\n' + explore()})
    (project / "shop.model.lkml").unlink()
    imported = run_import(project, tmp_path)
    assert SHOP_VIEWS | {"orders"} <= imported.names()


def test_a_refinement(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, files={
        "views/orders_rfn.view.lkml": "view: +orders {\n  measure: max_amount { type: max sql: ${amount} ;; }\n}\n"})
    assert imported.value("orders_view.max_amount", population="orders_view") == 100
    assert imported.value("orders_view.total_amount", population="orders_view") == 225
    assert "+orders_view" not in imported.names()


def test_two_refinements_of_one_field(tmp_path: Path) -> None:
    """The file included later wins, whatever its name sorts as."""
    def refine(label: str) -> str:
        return f'view: +orders {{\n  dimension: status {{ label: "{label}" }}\n}}\n'

    model = ('connection: "shop"\n\ninclude: "/views/*.view"\ninclude: "/refine/z_first.lkml"\n'
             'include: "/refine/a_second.lkml"\n\n' + explore())
    project = shop_project(tmp_path / "project", files={
        "shop.model.lkml": model, "refine/z_first.lkml": refine("First"), "refine/a_second.lkml": refine("Second")})
    imported = run_import(project, tmp_path)
    assert imported.field("orders_view", "status")["label"] == "Second"
    assert imported.by("orders_view.status", "orders_view.count", population="orders_view") == {"open": 1, "paid": 3}


def test_a_refined_measures_filters_add_up(tmp_path: Path) -> None:
    """Looker appends a refinement's ``filters`` to the measure's own."""
    imported = import_shop(
        tmp_path, views={"orders": 'measure: paid_amount { type: sum sql: ${amount} ;; filters: [status: "paid"] }'},
        files={"views/orders_rfn.view.lkml": 'view: +orders {\n  measure: paid_amount { filters: [amount: ">=100"] }\n}\n'})
    assert imported.value("orders_view.paid_amount", population="orders_view") == 100


def test_a_refined_list_replaces_the_original(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, files={
        "views/orders_rfn.view.lkml": "view: +orders {\n  dimension_group: created { timeframes: [date, month_num] }\n}\n"})
    names = imported.own("orders_view", "fields")
    assert "created_month_num" in names
    assert "created_day_of_week" not in names
    assert imported.per_order("created_month_num") == {10: 1, 11: 2, 12: 2, 13: 3}


def test_a_refinement_of_an_explore_adds_a_join(tmp_path: Path) -> None:
    model = explore("orders", JOIN_CUSTOMERS) + (
        "explore: +orders {\n  join: regions { relationship: many_to_one "
        "sql_on: ${customers.region_id} = ${regions.id} ;; }\n}\n")
    imported = import_shop(tmp_path, model=model)
    assert set(imported.members("orders")) == {"orders", "customers", "regions"}


def test_an_extended_base_that_cannot_be_used_itself(tmp_path: Path) -> None:
    base = view("base_orders", "extension: required", dim("id", "number", None, "primary_key: yes"),
                dim("status", "string"), 'dimension: amount { type: number sql: ${TABLE}.amount ;; label: "Base" }',
                "measure: count { type: count }", table="orders")
    orders = view("orders", "extends: [base_orders]", 'dimension: amount { label: "Amount" }',
                  "measure: total_amount { type: sum sql: ${amount} ;; }", table="orders")
    project = write_project(tmp_path / "project", {
        "shop.model.lkml": MODEL_HEAD + "\nexplore: orders {}\n",
        "views/base_orders.view.lkml": base, "views/orders.view.lkml": orders})
    imported = run_import(project, tmp_path)
    assert "base_orders_view" not in imported.names()
    assert {"id", "status", "amount"} <= imported.own("orders_view", "fields")
    assert {"count", "total_amount"} <= imported.own("orders_view", "metrics")
    assert imported.field("orders_view", "amount")["label"] == "Amount"  # the extending view wins
    assert imported.value("orders_view.total_amount", population="orders_view") == 225  # and keeps the base's sql


def test_an_explore_extends_another(tmp_path: Path) -> None:
    model = (explore("joined", "extension: required", "view_name: orders", JOIN_CUSTOMERS)
             + explore("sales", "extends: [joined]", 'label: "Sales"'))
    imported = import_shop(tmp_path, model=model)
    assert "joined" not in imported.names()
    assert set(imported.members("sales")) == {"orders", "customers"}
    assert imported.by("sales.customers.tier", "sales.orders.total_amount", population="sales") == {
        "gold": 150, "silver": 70, None: 5}


def test_an_include_reaching_outside_the_project_reads_nothing_there(tmp_path: Path) -> None:
    outside = write_project(tmp_path / "outside", {"views/stray.view.lkml": view("stray", dim("id"), table="orders")})
    model = (f'connection: "shop"\n\ninclude: "/views/*.view"\ninclude: "/../{outside.name}/views/*.view"\n\n'
             + explore())
    imported = run_import(shop_project(tmp_path / "project", files={"shop.model.lkml": model}), tmp_path)
    assert "stray_view" not in imported.names()
    assert imported.entries("outside its project", severity="unconverted")
    assert SHOP_VIEWS | {"orders"} <= imported.names()


def test_an_extends_naming_no_view_is_reported(tmp_path: Path) -> None:
    orders = view("odd", "extends: { name: base }", dim("id"), table="orders")
    imported = import_shop(tmp_path, files={"views/odd.view.lkml": orders})
    assert "odd_view" in imported.names()
    assert imported.entries("odd", "extends", severity="unconverted")


LOCAL = 'local_dependency: {\n  project: "common"\n}\n'
REMOTE = ('remote_dependency: common {\n  url: "https://example.invalid/common.git"\n  ref: "main"\n}\n')
DEPENDENCIES = pytest.mark.parametrize("dependency", [LOCAL, REMOTE], ids=["local", "remote"])


def _with_common(root: Path, dependency: str) -> tuple[Path, Path]:
    """The shop project reading its ``regions`` view from another project, and that project's directory."""
    project = shop_project(root / "project", files={
        "manifest.lkml": 'project_name: "shop"\n\n' + dependency,
        "shop.model.lkml": ('connection: "shop"\n\ninclude: "/views/*.view"\n'
                            'include: "//common/views/regions.view"\n\n' + explore())})
    regions = project / "views" / "regions.view.lkml"
    common = write_project(root / "elsewhere", {"views/regions.view.lkml": regions.read_text(encoding="utf-8")})
    regions.unlink()
    return project, common


@DEPENDENCIES
def test_a_view_from_another_project(tmp_path: Path, dependency: str) -> None:
    project, common = _with_common(tmp_path, dependency)
    imported = run_import(project, tmp_path, args=["--datasource", SHOP_DS, "--project-path", f"common={common}"])
    assert imported.by("orders.regions.name", "orders.orders.total_amount", population="orders") == {
        "North": 150, "South": 70, None: 5}


@DEPENDENCIES
def test_another_project_beside_this_one(tmp_path: Path, dependency: str) -> None:
    project, common = _with_common(tmp_path, dependency)
    common.rename(project.parent / "common")
    imported = run_import(project, tmp_path)
    assert "regions_view" in imported.names()


def _with_common_constant(root: Path, *, own: str, common: str, dependency: str = LOCAL):
    """The shop project with manifest constants ``own``, reading ``regions`` from a project whose manifest is
    ``common`` and whose view reads ``@{prefix}regions``."""
    project, other = _with_common(root, dependency)
    (project / "manifest.lkml").write_text('project_name: "shop"\n\n' + own + dependency, encoding="utf-8")
    regions = other / "views" / "regions.view.lkml"
    regions.write_text(regions.read_text(encoding="utf-8").replace("sql_table_name: regions ;;",
                                                                   "sql_table_name: @{prefix}regions ;;"))
    (other / "manifest.lkml").write_text('project_name: "common"\n\n' + common, encoding="utf-8")
    return run_import(project, root, args=["--datasource", SHOP_DS, "--project-path", f"common={other}"])


def test_a_constant_belongs_to_its_own_project(tmp_path: Path) -> None:
    imported = _with_common_constant(tmp_path, own='constant: prefix { value: "nowhere." }\n',
                                     common='constant: prefix { value: "main." }\n')
    assert imported.stored("regions_view").source == "main.regions"


@pytest.mark.parametrize(("export", "want"), [("override_optional", "main.regions"), ("none", "regions")])
def test_an_override_constant(tmp_path: Path, export: str, want: str) -> None:
    dependency = 'local_dependency: {\n  project: "common"\n  override_constant: prefix { value: "main." }\n}\n'
    imported = _with_common_constant(tmp_path, own="", dependency=dependency,
                                     common=f'constant: prefix {{ value: "" export: {export} }}\n')
    assert imported.stored("regions_view").source == want
    assert bool(imported.entries("prefix", "override_constant", severity="unconverted")) == (export == "none")


def test_an_override_from_a_project_declared_after_the_included_file(tmp_path: Path) -> None:
    """``middle`` overrides ``common``'s constant; the model includes a ``common`` file and never one of ``middle``."""
    project, common = _with_common(tmp_path, 'local_dependency: {\n  project: "middle"\n}\n')
    regions = common / "views" / "regions.view.lkml"
    regions.write_text(regions.read_text(encoding="utf-8").replace("sql_table_name: regions ;;",
                                                                   "sql_table_name: @{prefix}regions ;;"))
    (common / "manifest.lkml").write_text('project_name: "common"\n\nconstant: prefix { value: "" '
                                          'export: override_optional }\n', encoding="utf-8")
    middle = write_project(tmp_path / "middle", {"manifest.lkml": (
        'project_name: "middle"\n\nlocal_dependency: {\n  project: "common"\n'
        '  override_constant: prefix { value: "main." }\n}\n')})
    imported = run_import(project, tmp_path, args=["--datasource", SHOP_DS, "--project-path", f"common={common}",
                                                   "--project-path", f"middle={middle}"])
    assert imported.stored("regions_view").source == "main.regions"


@DEPENDENCIES
def test_a_project_that_is_not_found(tmp_path: Path, dependency: str) -> None:
    project, _ = _with_common(tmp_path, dependency)
    imported = run_import(project, tmp_path)
    assert imported.names() == set()
    assert imported.entries("shop", "common")


# --------------------------------------------------------------------------- #
# The package keeps its steps apart
# --------------------------------------------------------------------------- #
def _imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_one_module_imports_lkml() -> None:
    assert PACKAGE.is_dir(), "slayer.lookml does not exist"
    users = [p.name for p in sorted(PACKAGE.rglob("*.py")) if any(m.split(".")[0] == "lkml" for m in _imports(p))]
    assert users == ["parser.py"]


def test_the_resolved_project_knows_nothing_of_datasets() -> None:
    """The resolved project is the hand-over to any writer, so it reads no dataset, storage or engine code."""
    resolver = importlib.import_module("slayer.lookml.resolver")
    project: Any = resolver.resolve_project(SHOP_PROJECT)
    assert isinstance(project, BaseModel)
    resolved: Any = project
    (model,) = resolved.models
    assert (model.name, model.connection) == ("shop", "shop")
    assert {v.name for v in model.views} == {"orders", "customers", "regions", "order_items"}
    assert [e.name for e in model.explores] == ["orders"]
    for module in ("parser", "models", "resolver"):
        reads = _imports(PACKAGE / f"{module}.py")
        assert not [m for m in reads if m.startswith(("slayer.core.models", "slayer.storage", "slayer.engine"))], module
