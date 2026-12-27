"""The LookML importer reads physical names with the datasource's identifier folding, and refuses to guess it
(spec: importers/meaning-preservation › Imported SQL reads with the source's identifier folding; importers/lookml-import
binds the importer to every rule of it)."""

from __future__ import annotations

from pathlib import Path

from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._lookml_fixtures import dim, read_report, view, write_project

DS = "warehouse"


def _project(root: Path, table: str, column: str = "qty") -> Path:
    return write_project(root, {
        "shop.model.lkml": f'connection: "{DS}"\n\ninclude: "/views/*.view"\n',
        "views/items.view.lkml": view("items", dim("qty", "number", f"${{TABLE}}.{column}"), table=table)})


def _import(project: Path, store: Path) -> CliResult:
    return run_cli_in_process(["import-lookml", str(project), "--datasource", DS, "--storage", str(store)],
                              uncaught_exit=True)


def _stored(store: Path, name: str = "items_view") -> SlayerDataset:
    found = run_sync(YAMLStorage(base_dir=str(store)).get_dataset(name, data_source=DS))
    assert found is not None, f"{name} was not stored"
    return found


def test_offline_mixed_case_names_are_refused(tmp_path: Path) -> None:
    result = _import(_project(tmp_path / "project", "Sales.OrderItems"), tmp_path / "store")
    assert result.returncode != 0
    assert "invalid choice" not in result.stderr
    assert "OrderItems" in result.stderr
    assert "Traceback" not in result.stderr
    assert run_sync(YAMLStorage(base_dir=str(tmp_path / "store")).list_datasets()) == []


def test_offline_lowercase_names_import(tmp_path: Path) -> None:
    result = _import(_project(tmp_path / "project", "sales.orderitems"), tmp_path / "store")
    assert result.returncode == 0, result.stderr
    assert _stored(tmp_path / "store").source_table() == "sales.orderitems"


def test_an_unreachable_postgres_folds(tmp_path: Path) -> None:
    store = tmp_path / "store"
    datasource = DatasourceConfig(name=DS, type="postgres", host="127.0.0.1", port=1, database="shop",
                                  username="nobody", password="")
    run_sync(YAMLStorage(base_dir=str(store)).save_datasource(datasource))
    try:
        result = _import(_project(tmp_path / "project", "Sales.OrderItems", column="OrderQty"), store)
    finally:
        engine_factory.invalidate_engine(datasource)
    assert result.returncode == 0, result.stderr
    stored = _stored(store)
    assert stored.source_table() == "sales.orderitems"
    assert "orderqty" in str(stored.model_dump(mode="json"))
    assert "OrderQty" not in str(stored.model_dump(mode="json"))
    notes = [e for e in read_report(store / "lookml_import_report.json") if e["severity"] == "info"]
    assert [e for e in notes if "database" in e["message"].lower() and "type" in e["message"].lower()]


def test_a_quoted_name_is_kept(tmp_path: Path) -> None:
    store = tmp_path / "store"
    datasource = DatasourceConfig(name=DS, type="postgres", host="127.0.0.1", port=1, database="shop",
                                  username="nobody", password="")
    run_sync(YAMLStorage(base_dir=str(store)).save_datasource(datasource))
    try:
        result = _import(_project(tmp_path / "project", '"Sales"."OrderItems"'), store)
    finally:
        engine_factory.invalidate_engine(datasource)
    assert result.returncode == 0, result.stderr
    assert _stored(store).source_table() == '"Sales"."OrderItems"'
