"""``slayer compile`` names what the user passed: their models and files, never its scratch datasource or copies.

Spec: cli/compile › slayer compile takes models, a target and one query; compile takes a datasource document as its
target (An unresolved variable names the file); compile's conformance, inputs and output.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import subprocess
import sys
from collections.abc import Generator
from pathlib import Path
from typing import Any

import pytest
import yaml

import slayer.cli
from slayer.core.models import DatasourceConfig
from slayer.osi.importer import import_osi
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import PYTHON_WARNING_FORM, CliResult, python_warning_display
from tests._compile_fixtures import compile_cli, error_lines, one_error_line, sql_of, tree, write_model

#: The reviewed page's model, ``shop``.
SHOP = """\
version: 0.3.0.dev0
name: shop
datasets:
  - name: orders
    source: shop.orders
    primary_key: [order_id]
    fields:
      - {name: order_id, datatype: Integer, expression: {sql: order_id}}
      - {name: customer_id, datatype: Integer, expression: {sql: customer_id}}
      - {name: ordered_at, datatype: DateTime, expression: {sql: ordered_at}}
      - {name: amount, datatype: Float, expression: {sql: amount}}
    metrics:
      - {name: revenue, expression: {sql: SUM(amount)}}
  - name: customers
    source: shop.customers
    primary_key: [customer_id]
    fields:
      - {name: customer_id, datatype: Integer, expression: {sql: customer_id}}
      - {name: region, datatype: String, expression: {sql: region}}
relationships:
  - {name: orders_to_customers, from: orders, to: customers, from_columns: [customer_id], to_columns: [customer_id]}
"""
EXTRA = """\
version: 0.3.0.dev0
name: extra
datasets:
  - name: refunds
    source: shop.refunds
    primary_key: [refund_id]
    fields:
      - {name: refund_id, datatype: Integer, expression: {sql: refund_id}}
    metrics:
      - {name: refund_count, expression: {sql: COUNT(*)}}
"""
VERSION = "0.3.0.dev0"
ZONED = json.dumps({"metrics": ["orders.revenue"], "time_zone": "America/New_York",
                    "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]})
REVENUE_BY_REGION = json.dumps({"dimensions": ["customers.region"], "metrics": ["orders.revenue"]})
NO_ZONE = "has no source time zone"
STDIN = "standard input"


def _strict(*args: str, query: dict[str, Any], stdin: str = "") -> CliResult:
    return compile_cli(*args, "--dialect", "duckdb", "--conformance", "ossie", "--json", json.dumps(query), stdin=stdin)


def _named_in_order(text: str, *models: str) -> bool:
    places = [text.find(f"'{m}'") for m in models]
    return all(p >= 0 for p in places) and places == sorted(places)


def _split(directory: Path, *, name: str = "shop") -> Path:
    """``SHOP`` as a split model in ``directory``: its model document and one dataset document per dataset."""
    data = yaml.safe_load(SHOP)
    directory.mkdir(parents=True, exist_ok=True)
    for entry in data["datasets"]:
        (directory / f"{entry['name']}.dataset.yaml").write_text(
            yaml.safe_dump({"version": VERSION, "dataset": entry}, sort_keys=False), encoding="utf-8")
    data["name"] = name
    data["datasets"] = [{"name": e["name"], "iri": f"{e['name']}.dataset.yaml"} for e in data["datasets"]]
    path = directory / f"{name}.ossie.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return path


@contextlib.contextmanager
def scratch_names() -> Generator[list[str]]:
    """The datasource names compile stores or reads in its scratch store, as it runs."""
    names: list[str] = []
    imported, saved, read = slayer.cli.import_osi, YAMLStorage.save_datasource, YAMLStorage.get_datasource

    async def recording_import(**kwargs: Any) -> Any:
        names.append(kwargs["data_source"])
        return await imported(**kwargs)

    async def recording_save(self: YAMLStorage, datasource: DatasourceConfig, *args: Any, **kwargs: Any) -> Any:
        names.append(datasource.name)
        return await saved(self, datasource, *args, **kwargs)

    async def recording_read(self: YAMLStorage, name: str, *args: Any, **kwargs: Any) -> Any:
        names.append(name)
        return await read(self, name, *args, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(slayer.cli, "import_osi", recording_import)
        patch.setattr(YAMLStorage, "save_datasource", recording_save)
        patch.setattr(YAMLStorage, "get_datasource", recording_read)
        yield names


def _leaked(result: CliResult, names: list[str]) -> list[str]:
    output = result.stdout + result.stderr
    return [n for n in dict.fromkeys(names) if f"'{n}'" in output or f'"{n}"' in output]


# --------------------------------------------------------------------------- #
# Strict mode names the user's model
# --------------------------------------------------------------------------- #
def test_a_strict_refusal_names_the_users_model(tmp_path: Path) -> None:
    line = one_error_line(_strict("--model", str(write_model(tmp_path, SHOP)),
                                  query={"dimensions": ["customers.country"]}))
    assert line.startswith("OssieQueryError: E_NAME_NOT_FOUND")
    assert "'customers.country' names no field or metric of the model 'shop'" in line


def test_several_models_one_per_strict_query(tmp_path: Path) -> None:
    models = ("--model", str(write_model(tmp_path, SHOP)), "--model", str(write_model(tmp_path, EXTRA, name="extra")))
    one = one_error_line(_strict(*models, query={"metrics": ["refunds.no_such_metric"]}))
    assert one.startswith("OssieQueryError: E_NAME_NOT_FOUND")
    assert "of the model 'extra'" in one
    assert "'shop'" not in one
    spanning = {"metrics": ["orders.revenue", "refunds.refund_count"]}
    both = one_error_line(_strict(*models, query=spanning))
    assert both.startswith("OssieQueryError: E_NAME_NOT_FOUND")
    assert _named_in_order(both, "extra", "shop"), both
    sql_of(compile_cli(*models, "--dialect", "duckdb", "--json", json.dumps(spanning)))


# --------------------------------------------------------------------------- #
# Warnings print once
# --------------------------------------------------------------------------- #
def test_a_time_zone_warning_prints_once(tmp_path: Path) -> None:
    with python_warning_display():
        result = compile_cli("--model", str(write_model(tmp_path, SHOP)), "--dialect", "snowflake", "--json", ZONED)
    sql_of(result)
    found = [line for line in result.stderr.splitlines() if NO_ZONE in line]
    assert len(found) == 1, result.stderr
    assert found[0].startswith("warning: "), result.stderr


def test_a_time_zone_warning_prints_once_in_a_real_process(tmp_path: Path) -> None:
    model = write_model(tmp_path, SHOP)
    env = {**os.environ, "SLAYER_USAGE_REPORTING": "off", "DO_NOT_TRACK": "1"}
    done = subprocess.run([sys.executable, "-m", "slayer.cli", "compile", "--model", str(model), "--dialect",
                           "snowflake", "--json", ZONED], cwd=tmp_path, env=env, capture_output=True, text=True,
                          timeout=300, check=False)
    assert done.returncode == 0, done.stderr
    lines = [line for line in done.stderr.splitlines() if line.strip()]
    assert [line for line in lines if NO_ZONE in line] == lines, done.stderr
    assert len(lines) == 1, done.stderr
    assert lines[0].startswith("warning: "), done.stderr
    assert not PYTHON_WARNING_FORM.search(done.stderr), done.stderr


# --------------------------------------------------------------------------- #
# Model inputs
# --------------------------------------------------------------------------- #
def test_a_split_model_compiles_from_its_main_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    flat = sql_of(compile_cli("--model", str(write_model(tmp_path, SHOP)), "--dialect", "duckdb",
                              "--json", REVENUE_BY_REGION))
    main = _split(tmp_path / "models" / "shop")
    before = tree(main.parent)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    assert sql_of(compile_cli("--model", str(main), "--dialect", "duckdb", "--json", REVENUE_BY_REGION)) == flat
    assert tree(main.parent) == before
    assert list(elsewhere.iterdir()) == []


def test_a_split_model_on_standard_input(tmp_path: Path) -> None:
    main = _split(tmp_path / "split")
    result = compile_cli("--model", "-", "--dialect", "duckdb", "--json", REVENUE_BY_REGION,
                         stdin=main.read_text(encoding="utf-8"))
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    assert STDIN in result.stderr
    for reference in ("orders.dataset.yaml", "customers.dataset.yaml"):
        assert reference in result.stderr


def test_a_refused_document_is_named_as_the_user_gave_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bad = "version: 0.3.0.dev0\nname: broken\ndatasets:\n  - name: t\n"
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "bad.ossie.yaml").write_text(bad, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    as_file = compile_cli("--model", "models/bad.ossie.yaml", "--dialect", "duckdb", "--json", REVENUE_BY_REGION)
    assert as_file.returncode == 1, as_file.stderr
    assert "models/bad.ossie.yaml" in as_file.stderr
    piped = compile_cli("--model", "-", "--dialect", "duckdb", "--json", REVENUE_BY_REGION, stdin=f"{SHOP}---\n{bad}")
    assert piped.returncode == 1, piped.stderr
    assert STDIN in piped.stderr
    position = piped.stderr.split(STDIN, 1)[1].splitlines()[0]
    assert re.search(r"\bsecond\b|\b2\b", position), piped.stderr
    for result in (as_file, piped):
        assert "model_" not in result.stderr, result.stderr
        assert "slayer-compile-" not in result.stderr, result.stderr


def test_a_malformed_datasets_entry_is_named_as_the_user_gave_it(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "bad.ossie.yaml").write_text("version: 0.3.0.dev0\nname: retail\ndatasets: 1\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    result = compile_cli("--model", "bad.ossie.yaml", "--dialect", "duckdb", "--json", REVENUE_BY_REGION)
    assert result.returncode == 1, result.stderr
    assert "--model bad.ossie.yaml" in result.stderr, result.stderr


def _import_osi_reasons(base: Path, documents: list[Path]) -> list[str]:
    """The reasons ``slayer import-osi`` gives, importing ``documents`` in turn into one store."""

    async def run() -> list[str]:
        storage = YAMLStorage(base_dir=str(base))
        await storage.save_datasource(DatasourceConfig(name="reference", type="duckdb"))
        reasons: list[str] = []
        for document in documents:
            result = await import_osi(storage=storage, path=document, data_source="reference")
            reasons += [reason for refusal in result.refused for reason in refusal.reasons]
        return reasons

    return asyncio.run(run())


@pytest.mark.parametrize(("text", "reason"), [
    ("version: 0.3.0.dev0\nname: retail\ndatasets: 1\n", "semantic model 'retail': `datasets` is a int, not a list"),
    ("version: 0.3.0.dev0\nname: retail\ndatasets:\n  - {name: t, source: t, fields: x}\n",
     "dataset 't': `fields` is a str, not a list"),
    ("version: 0.2.0.dev0\nsemantic_model: {name: legacy, datasets: 1}\n",
     "semantic model 'legacy': `datasets` is a int, not a list"),
])
def test_import_osi_refuses_a_member_list_that_is_no_list(tmp_path: Path, text: str, reason: str) -> None:
    document = tmp_path / "bad.ossie.yaml"
    document.write_text(text, encoding="utf-8")
    assert _import_osi_reasons(tmp_path / "store", [document]) == [reason]


def test_two_models_referencing_one_dataset_document(tmp_path: Path) -> None:
    folder = tmp_path / "models"
    main = _split(folder, name="shop")
    data = yaml.safe_load(main.read_text(encoding="utf-8"))
    other = folder / "shop_too.ossie.yaml"
    other.write_text(yaml.safe_dump({**data, "name": "shop_too", "relationships": []}, sort_keys=False),
                     encoding="utf-8")
    reasons = _import_osi_reasons(tmp_path / "reference", [main, other])
    with scratch_names() as names:
        result = compile_cli("--model", str(main), "--model", str(other), "--dialect", "duckdb",
                             "--json", REVENUE_BY_REGION)
    if not reasons:
        sql_of(result)
    else:
        assert result.returncode == 1, result.stderr
        for reason in reasons:
            assert reason.split(" in datasource ")[0] in result.stderr, (reason, result.stderr)
    assert _leaked(result, names) == []


def test_the_stand_in_datasource_stays_out_of_sight(tmp_path: Path) -> None:
    named = SHOP.replace("name: shop\n", "name: compile\n", 1).replace("name: customers", "name: compile") \
        .replace("to: customers", "to: compile")
    model = write_model(tmp_path, named, name="compile")
    with scratch_names() as names:
        compiled = compile_cli("--model", str(model), "--dialect", "duckdb", "--json",
                               json.dumps({"dimensions": ["compile.region"], "metrics": ["orders.revenue"]}))
    sql_of(compiled)
    assert names, names
    assert "compile" not in names, names
    assert _leaked(compiled, names) == []
    held = SHOP.replace("name: customers", "name: compile").replace("to: customers", "to: compile")
    with scratch_names() as names:
        refused = _strict("--model", str(write_model(tmp_path, held, name="held")),
                          query={"dimensions": ["compile.nope"]})
    line = one_error_line(refused)
    assert "of the model 'shop'" in line
    assert names, names
    assert "compile" not in names, names
    assert _leaked(refused, names) == []


# --------------------------------------------------------------------------- #
# --connect names the --datasource file
# --------------------------------------------------------------------------- #
def test_an_unresolved_variable_names_the_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COMPILE_TEST_UNSET_DATABASE", raising=False)
    (tmp_path / "warehouse.yaml").write_text("type: duckdb\ndatabase: ${COMPILE_TEST_UNSET_DATABASE}\n",
                                             encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    with scratch_names() as names:
        result = compile_cli("--model", str(write_model(tmp_path, SHOP)), "--datasource", "warehouse.yaml",
                             "--connect", "--json", REVENUE_BY_REGION)
    line = one_error_line(result)
    assert "--datasource warehouse.yaml" in line
    assert "COMPILE_TEST_UNSET_DATABASE" in line
    assert "'compile'" not in line
    assert _leaked(result, names) == []
    assert error_lines(result) == [line]
