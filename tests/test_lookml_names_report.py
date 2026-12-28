"""Written names never collide, re-import is stable, the report names what did not import as written, and the
command prints its counts (spec: importers/lookml-import › Names never collide and re-import is stable, › The report
names every construct that did not import as written, › A LookML project imports from files)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig
from slayer.storage.sqlite_storage import SQLiteStorage
from tests._cli_inprocess import run_cli_in_process
from tests._lookml_fixtures import (
    MODEL_HEAD, REPORT_NAME, SHOP_DS, SHOP_PROJECT, SHOP_TABLES, dim, explore, import_shop, read_report,
    rerun_import, run_import, shop_project, view, write_project,
)
from tests._ossie_gate_fixtures import file_provider

ONE_OF_EACH = ("dimension: spot { type: location sql_latitude: ${TABLE}.amount ;; sql_longitude: ${TABLE}.amount ;; }\n"
               "  measure: amount_share { type: percent_of_total sql: ${total_amount} ;; }")
PAID_ORDERS = view("paid_orders", "derived_table: { persist_for: \"24 hours\" "
                                  "sql: SELECT id, amount FROM orders WHERE status = 'paid' ;; }", dim("id"), table="")


# --------------------------------------------------------------------------- #
# › Names never collide and re-import is stable
# --------------------------------------------------------------------------- #
def test_an_explore_named_like_a_views_dataset(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore() + explore("orders_view", "view_name: orders"))
    assert {"orders_view", "orders_view_2"} <= imported.names()
    assert "composite" not in imported.dump("orders_view")
    assert imported.members("orders_view_2")["orders"]["dataset"] == "orders_view"
    assert imported.entries("orders_view", "orders_view_2")


def test_two_members_whose_flat_names_meet(tmp_path: Path) -> None:
    project = write_project(tmp_path / "project", {
        "shop.model.lkml": MODEL_HEAD + "\n" + explore(
            "a", "join: a_b { relationship: many_to_one sql_on: ${a.customer_id} = ${a_b.id} ;; }"),
        "views/a.view.lkml": view("a", dim("id", "number", None, "primary_key: yes"), dim("customer_id"),
                                  dim("b_c", "number", "${TABLE}.amount"), table="orders"),
        "views/a_b.view.lkml": view("a_b", dim("id", "number", None, "primary_key: yes"),
                                    dim("c", "string", "${TABLE}.tier"), table="customers")})
    imported = run_import(project, tmp_path)
    flat = imported.execute({"population": "a", "dimensions": [{"field": "a.a.id", "alias": "id"},
                                                               {"field": "a.a_b_c", "alias": "first"},
                                                               {"field": "a.a_b_2_c", "alias": "second"}]})
    assert {r["id"]: (r["first"], r["second"]) for r in flat.data}[10] == (100, "gold")
    paths = imported.execute({"population": "a", "dimensions": [{"field": "a.a.id", "alias": "id"},
                                                                {"field": "a.a.b_c", "alias": "first"},
                                                                {"field": "a.a_b.c", "alias": "second"}]})
    assert {r["id"]: (r["first"], r["second"]) for r in paths.data}[12] == (70, "silver")
    assert imported.entries("a_b_c", "a_b_2_")


def test_two_models_one_explore_name(tmp_path: Path) -> None:
    project = shop_project(tmp_path / "project", files={"ops.model.lkml": MODEL_HEAD + "\n" + explore()})
    imported = run_import(project, tmp_path)
    assert {"shop_orders", "ops_orders"} <= imported.names()
    assert "orders" not in imported.names()
    assert imported.entries("shop_orders")
    assert imported.entries("ops_orders")
    assert imported.value("ops_orders.orders.count", population="ops_orders") == 4


def _dumps(imported) -> dict[str, dict[str, Any]]:
    return {name: imported.dump(name) for name in sorted(imported.names())}


def test_re_import(tmp_path: Path) -> None:
    project = shop_project(tmp_path / "project", views={"orders": ONE_OF_EACH},
                           model=explore() + explore("orders_view", "view_name: orders"),
                           files={"views/paid_orders.view.lkml": PAID_ORDERS})
    first = run_import(project, tmp_path / "one")
    before = _dumps(first)
    again = rerun_import(first, project)
    assert _dumps(again) == before
    assert again.report == first.report
    assert _dumps(run_import(project, tmp_path / "two")) == before


# --------------------------------------------------------------------------- #
# › The report names every construct that did not import as written
# --------------------------------------------------------------------------- #
def test_a_clean_project(tmp_path: Path) -> None:
    imported = run_import(SHOP_PROJECT, tmp_path)
    assert imported.entries("orders.created_month")
    assert {e["severity"] for e in imported.report} == {"info"}


def _one_of_each(tmp_path: Path):
    return import_shop(tmp_path, views={"orders": ONE_OF_EACH}, files={"views/paid_orders.view.lkml": PAID_ORDERS})


def test_one_of_each(tmp_path: Path) -> None:
    imported = _one_of_each(tmp_path)
    [dropped] = imported.marked("dropped")
    [adapted] = imported.marked("adapted")
    assert "spot" in str(dropped)
    assert "amount_share" in str(adapted)
    assert imported.entries("paid_orders", "persist_for", severity="info")
    assert not imported.marked("unconverted")


def test_an_entry_names_its_place_and_its_lookml(tmp_path: Path) -> None:
    imported = _one_of_each(tmp_path)
    [dropped] = imported.entries("shop", "orders", "spot", "location", severity="dropped")
    assert dropped["message"]
    [adapted] = imported.entries("shop", "orders", "amount_share", "percent_of_total", severity="adapted")
    assert adapted["message"]


def test_the_command_prints_the_counts(tmp_path: Path) -> None:
    imported = _one_of_each(tmp_path)
    infos = len(imported.marked("info"))
    for count, marking in ((1, "dropped"), (1, "adapted"), (0, "unconverted"), (infos, "info")):
        assert re.search(rf"\b{count} {marking}\b", imported.stdout), (marking, imported.stdout)


# --------------------------------------------------------------------------- #
# The command
# --------------------------------------------------------------------------- #
def test_the_report_path_can_be_set(tmp_path: Path) -> None:
    target = tmp_path / "elsewhere" / "report.json"
    imported = run_import(SHOP_PROJECT, tmp_path, report=target)
    assert target.exists()
    assert not (imported.store / "lookml_import_report.json").exists()
    assert imported.report == read_report(target)


def test_the_command_lists_its_options() -> None:
    result = run_cli_in_process(["import-lookml", "--help"])
    assert result.returncode == 0
    for option in ("--datasource", "--connection", "--project-path", "--storage", "--report"):
        assert option in result.stdout


@pytest.mark.parametrize("form", ["{}.db", "{}.sqlite", "{}.sqlite3", "sqlite://{}.db"])
def test_the_report_sits_beside_a_sqlite_store(tmp_path: Path, form: str) -> None:
    database = file_provider("duckdb", tmp_path / "db", list(SHOP_TABLES)).path
    store = tmp_path / form.format("slayer").removeprefix("sqlite://")
    run_sync(SQLiteStorage(db_path=str(store)).save_datasource(
        DatasourceConfig(name=SHOP_DS, type="duckdb", database=str(database))))
    result = run_cli_in_process(["import-lookml", str(SHOP_PROJECT), "--datasource", SHOP_DS,
                                 "--storage", form.format(tmp_path / "slayer")], uncaught_exit=True)
    assert result.returncode == 0, result.stderr
    assert read_report(tmp_path / REPORT_NAME)


def test_the_report_sits_in_a_yaml_uri_store(tmp_path: Path) -> None:
    imported = run_import(SHOP_PROJECT, tmp_path)
    (imported.store / REPORT_NAME).unlink()
    result = run_cli_in_process(["import-lookml", str(SHOP_PROJECT), "--datasource", SHOP_DS,
                                 "--storage", f"yaml://{imported.store}"], uncaught_exit=True)
    assert result.returncode == 0, result.stderr
    assert read_report(imported.store / REPORT_NAME)


def test_a_project_with_no_lookml_fails(tmp_path: Path) -> None:
    (tmp_path / "empty").mkdir()
    imported = run_import(tmp_path / "empty", tmp_path, check=False)
    assert imported.returncode != 0
    assert "invalid choice" not in imported.stderr
    assert "empty" in imported.stderr
    assert imported.names() == set()


@pytest.mark.parametrize("args", [[], ["--connection", "shop"], ["--project-path", "common"]],
                         ids=["no_datasource", "a_connection_without_a_datasource", "a_project_without_a_path"])
def test_arguments_that_name_no_target_fail(tmp_path: Path, args: list[str]) -> None:
    imported = run_import(SHOP_PROJECT, tmp_path, args=args, check=False)
    assert imported.returncode != 0
    assert "invalid choice" not in imported.stderr
    assert imported.names() == set()


def test_a_table_the_database_lacks_takes_its_types_from_the_lookml(tmp_path: Path) -> None:
    ghost = view("ghost", dim("n"), dim("s", "string"), dim("flag", "yesno", "${n} > 1"),
                 "dimension_group: seen { type: time timeframes: [date] sql: ${TABLE}.seen_at ;; }", table="not_there")
    imported = import_shop(tmp_path, files={"views/ghost.view.lkml": ghost})
    types = {name: imported.field("ghost_view", name)["datatype"] for name in ("n", "s", "flag", "seen")}
    assert types == {"n": "Float", "s": "String", "flag": "Boolean", "seen": "DateTime"}
