"""Tests for the `slayer import-cube` CLI (slayer/cli.py).

Offline: writes SLayer datasets to storage + a JSON report. No
datasource connection required.
"""

import asyncio
import json
import os
import sys
import warnings
from contextlib import contextmanager

from slayer.async_utils import run_sync
from slayer.cli import main as cli_main
from slayer.core.deprecation import DeprecatedInputFutureWarning
from slayer.core.warnings import SlayerStoredUpgradeNeededWarning
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
import pytest

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "cube_project")


@contextmanager
def _argv(*argv: str):
    original = sys.argv
    sys.argv = ["slayer", *argv]
    try:
        yield
    finally:
        sys.argv = original


def _run(*argv: str) -> int:
    with _argv(*argv):
        try:
            cli_main()
        except SystemExit as exc:  # NOSONAR — capture CLI exit code
            return int(exc.code or 0)
    return 0


def test_import_cube_writes_models_and_report(tmp_path):
    storage_dir = tmp_path / "store"
    code = _run(
        "import-cube", FIXTURE,
        "--datasource", "cube_ds",
        "--storage", str(storage_dir),
    )
    assert code == 0

    # Datasets persisted, offline (no datasource ever created/connected).
    storage = YAMLStorage(base_dir=str(storage_dir))
    names = asyncio.new_event_loop().run_until_complete(storage.list_datasets())
    assert "orders" in names
    assert "customers" in names
    assert "orders_overview" in names

    # JSON report written next to storage.
    report_path = storage_dir / "cube_import_report.json"
    assert report_path.exists()
    report = json.loads(report_path.read_text())
    assert "issues" in report
    assert report["dataset_count"] >= 3


def test_a_fresh_import_with_a_cross_dataset_view_field_reloads_quietly(tmp_path):
    storage_dir = tmp_path / "store"
    assert _run("import-cube", FIXTURE, "--datasource", "cube_ds", "--storage", str(storage_dir)) == 0
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        view = run_sync(YAMLStorage(base_dir=str(storage_dir)).get_dataset("orders_overview", data_source="cube_ds"))
    assert view is not None
    region = view.get_field("customers_region")
    assert region is not None
    assert region.expression == "customers.region"
    noisy = [str(w.message) for w in caught
             if issubclass(w.category, (DeprecatedInputFutureWarning, SlayerStoredUpgradeNeededWarning))]
    assert noisy == []


def test_import_cube_survives_save_failure(tmp_path, monkeypatch: pytest.MonkeyPatch, capsys):
    # A save_dataset failure on one dataset must not abort the run — the report is
    # still written ("report, don't crash"), the failure is categorized
    # SAVE_FAILED (not the misleading PARSE_ERROR), and the summary reports the
    # actual saved count.
    async def _boom(self, model, **_kwargs):
        raise RuntimeError("save exploded")

    monkeypatch.setattr(YAMLStorage, "save_dataset", _boom)
    monkeypatch.setattr(YAMLStorage, "save_datasets", StorageBackend.save_datasets)  # the loop reaching _boom
    storage_dir = tmp_path / "store"
    code = _run("import-cube", FIXTURE, "--datasource", "cube_ds", "--storage", str(storage_dir))
    assert code == 0
    report_path = storage_dir / "cube_import_report.json"
    assert report_path.exists()
    report = json.loads(report_path.read_text())
    save_failures = [i for i in report["issues"] if i["category"] == "save_failed"]
    assert save_failures  # every dataset failed to save → a SAVE_FAILED issue each
    assert all("save exploded" in i["message"] for i in save_failures), save_failures
    # Summary reflects that nothing was actually saved.
    assert "0 of" in capsys.readouterr().out


def test_import_cube_report_path_override(tmp_path):
    storage_dir = tmp_path / "store"
    report_path = tmp_path / "custom_report.json"
    code = _run(
        "import-cube", FIXTURE,
        "--datasource", "cube_ds",
        "--storage", str(storage_dir),
        "--report", str(report_path),
    )
    assert code == 0
    assert report_path.exists()
