"""Spec: cli/compile › slayer compile takes models, a target and one query; compile's dialects are the Tier-1
datasource types; compile takes a datasource document as its target; An offline compile assumes an unknown server;
An untyped field compiles as an unknown type, with a warning; compile's conformance, inputs and output."""

from __future__ import annotations

import asyncio
import json
import re
import tempfile
from pathlib import Path
from typing import Literal

import duckdb
import pytest

from slayer.core.models import DatasourceConfig
from slayer.osi.importer import import_osi
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import CliResult
from tests._compile_fixtures import (
    RETAIL, SCOTT, SHOP_LABELS, SHOP_MODEL, SHOP_TYPED_ONLY, TIER1_TYPES, TYPED_SHOP_MODEL, compile_cli,
    connected_store, no_connection, one_error_line, reference_store, sql_of, store_dry_run, warning_lines,
    write_datasource, write_model,
)
from tests._ossie_gate_suite import cases

L3 = json.dumps({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]})
BY_DEPT = "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno"
COUNT = "SELECT AGG(emp_count) AS n FROM scott_model.emp"
NATIVE = json.dumps({"population": "orders", "dimensions": ["customers.region"],
                     "metrics": ["rank(orders.total_revenue, direction='desc')"]})
TIME_OF_DAY = "SELECT ename FROM scott_model.emp WHERE TIME '10:00:00' < TIME '11:00:00'"
ZONED = json.dumps({"population": "orders", "dimensions": ["date_trunc('month', orders.placed_at)"],
                    "metrics": ["orders.order_count"], "time_zone": "America/New_York"})
FISCAL = json.dumps({"population": "orders", "dimensions": ["date_trunc('fiscal_year', orders.placed_at)"],
                     "metrics": ["orders.order_count"]})
GRANULARITIES = [{"name": "fiscal_year", "base": "year", "multiple": 1, "origin": "2020-04-01"}]
NON_TIER1 = ("redshift", "athena", "databricks")


def _retail(*args: str, stdin: str = "") -> CliResult:
    return compile_cli("--model", str(RETAIL), *args, stdin=stdin)


def _scott(*args: str, stdin: str = "") -> CliResult:
    return compile_cli("--model", str(SCOTT), *args, stdin=stdin)


def _aliases() -> list[tuple[str, str]]:
    """(the Tier-1 type a gate engine names, one of its datasource-type aliases), for every alias."""
    return [(own, alias) for own in TIER1_TYPES for alias in sorted(dialect_for_ds_type(own).ds_type_aliases)]


def _doc(name: str, dataset: str, source: str) -> str:
    return (f"version: 0.3.0.dev0\nname: {name}\ndatasets:\n  - name: {dataset}\n    source: {source}\n"
            f"    fields: [{{name: k, datatype: Integer, expression: {{sql: k}}}}]\n")


# --------------------------------------------------------------------------- #
# Models, a target and one query
# --------------------------------------------------------------------------- #
def test_a_layer_3_query_compiles() -> None:
    sql = sql_of(_retail("--dialect", "snowflake", "--json", L3))
    assert "SELECT" in sql.upper()


def test_a_json_query_compiles_from_each_source(tmp_path: Path) -> None:
    query = tmp_path / "q.json"
    query.write_text(L3, encoding="utf-8")
    inline = sql_of(_retail("--dialect", "duckdb", "--json", L3))
    assert sql_of(_retail("--dialect", "duckdb", "--json", f"@{query}")) == inline
    assert sql_of(_retail("--dialect", "duckdb", "--json", "-", stdin=L3)) == inline


def test_a_layer_2_statement_compiles_from_each_source(tmp_path: Path) -> None:
    statement = tmp_path / "stmt.sql"
    statement.write_text(BY_DEPT, encoding="utf-8")
    inline = sql_of(_scott("--dialect", "bigquery", "--sql", BY_DEPT))
    assert sql_of(_scott("--dialect", "bigquery", "--sql", f"@{statement}")) == inline
    assert sql_of(_scott("--dialect", "bigquery", "--sql", "-", stdin=BY_DEPT)) == inline


def test_several_documents_one_from_standard_input(tmp_path: Path) -> None:
    third = write_model(tmp_path, _doc("third", "c", "three.c"), name="third")
    stream = _doc("first", "a", "one.a") + "---\n" + _doc("second", "b", "two.b")
    statement = "SELECT x.k FROM first.a x JOIN second.b y ON x.k = y.k JOIN third.c z ON x.k = z.k"
    sql = sql_of(compile_cli("--model", "-", "--model", str(third), "--dialect", "duckdb", "--sql", statement,
                             stdin=stream))
    for table in ("one.a", "two.b", "three.c"):
        assert table in sql


def test_two_arguments_reading_standard_input() -> None:
    line = one_error_line(compile_cli("--model", "-", "--dialect", "duckdb", "--sql", "-", stdin=COUNT))
    assert line.startswith("Error: ")
    assert "--model" in line
    assert "--sql" in line


@pytest.mark.parametrize(("args", "named"), [
    pytest.param(["--dialect", "duckdb", "--datasource", "ds.yaml", "--sql", COUNT], ("--dialect", "--datasource"),
                 id="both targets"),
    pytest.param(["--sql", COUNT], ("--dialect", "--datasource"), id="no target"),
    pytest.param(["--dialect", "duckdb", "--json", L3, "--sql", COUNT], ("--json", "--sql"), id="both queries"),
    pytest.param(["--dialect", "duckdb"], ("--json", "--sql"), id="no query"),
])
def test_both_or_neither_target_both_or_neither_query(tmp_path: Path, args: list[str], named: tuple[str, ...]) -> None:
    """The parser refuses before any document is read: the model path does not exist."""
    result = compile_cli("--model", str(tmp_path / "missing.yaml"), *args)
    assert result.returncode == 2, result.stderr
    assert result.stdout == ""
    for flag in named:
        assert flag in result.stderr
    assert "missing.yaml" not in result.stderr


def test_a_model_is_required() -> None:
    result = compile_cli("--dialect", "duckdb", "--sql", COUNT)
    assert result.returncode == 2
    assert "--model" in result.stderr


@pytest.mark.parametrize(("args", "named"), [
    pytest.param(["--sql", COUNT, "--conformance", "ossie", "--result-binding", "sql"], ("--result-binding",),
                 id="result binding with --sql"),
    pytest.param(["--json", L3, "--parameters", "[1]"], ("--parameters",), id="parameters with --json"),
    pytest.param(["--sql", COUNT, "--connect"], ("--connect", "--datasource"), id="connect without a datasource"),
])
def test_a_flag_of_the_other_form_is_refused_before_any_document_is_read(tmp_path: Path, args: list[str],
                                                                         named: tuple[str, ...]) -> None:
    line = one_error_line(compile_cli("--model", str(tmp_path / "missing.yaml"), "--dialect", "duckdb", *args))
    assert line.startswith("Error: ")
    for flag in named:
        assert flag in line
    assert "missing.yaml" not in line


@pytest.mark.parametrize("flag", [["--storage", "x"], ["--data-source", "x"], ["--format", "json"], ["--explain"],
                                  ["--refine", "{}"], ["--dry-run"]], ids=lambda f: f[0])
def test_store_bound_flags_are_absent(flag: list[str]) -> None:
    result = _scott("--dialect", "duckdb", "--sql", COUNT, *flag)
    assert result.returncode == 2
    assert "unrecognized arguments" in result.stderr
    assert flag[0] in result.stderr


def test_a_document_the_import_refuses(tmp_path: Path) -> None:
    bad = write_model(tmp_path, "version: 0.3.0.dev0\nname: broken\ndatasets:\n  - name: t\n", name="broken")
    reasons = _import_reasons(tmp_path, bad)
    assert reasons
    result = compile_cli("--model", str(bad), "--dialect", "duckdb", "--sql", COUNT)
    assert result.returncode == 1
    assert result.stdout == ""
    for reason in reasons:
        assert reason in result.stderr


def _import_reasons(tmp_path: Path, document: Path) -> list[str]:
    async def run() -> list[str]:
        storage = YAMLStorage(base_dir=str(tmp_path / "import_probe"))
        await storage.save_datasource(DatasourceConfig(name="probe", type="duckdb"))
        result = await import_osi(storage=storage, path=document, data_source="probe")
        return [reason for refusal in result.refused for reason in refusal.reasons]

    return asyncio.run(run())


def test_a_document_name_clash(tmp_path: Path) -> None:
    first = write_model(tmp_path, _doc("clashing_model", "a", "one.a"), name="first")
    second = write_model(tmp_path, _doc("clashing_model", "b", "two.b"), name="second")
    result = compile_cli("--model", str(first), "--model", str(second), "--dialect", "duckdb",
                         "--sql", "SELECT k FROM clashing_model.a")
    line = one_error_line(result)
    assert line.startswith("Error: ")
    assert "clashing_model" in line
    assert result.stdout == ""


# --------------------------------------------------------------------------- #
# Targets
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("own", "alias"), _aliases(), ids=lambda v: v)
def test_every_tier1_type_and_its_aliases(own: str, alias: str) -> None:
    assert sql_of(_scott("--dialect", alias, "--sql", BY_DEPT)) == sql_of(_scott("--dialect", own, "--sql", BY_DEPT))


@pytest.mark.parametrize("ds_type", NON_TIER1)
def test_a_tier2_type_is_refused(ds_type: str) -> None:
    assert ds_type in dialect_for_ds_type(ds_type).ds_type_aliases
    result = _scott("--dialect", ds_type, "--sql", COUNT)
    assert result.returncode == 2
    assert result.stdout == ""
    for _, alias in _aliases():
        assert alias in result.stderr


@pytest.mark.parametrize("ds_type", NON_TIER1)
def test_a_tier2_datasource_document_is_refused(tmp_path: Path, ds_type: str) -> None:
    doc = write_datasource(tmp_path, {"type": ds_type})
    line = one_error_line(_scott("--datasource", str(doc), "--sql", COUNT))
    assert line.startswith("Error: ")
    for own in TIER1_TYPES:
        assert own in line


def _shop_store(tmp_path: Path, name: str, *, settings: dict | None = None, model: str = SHOP_MODEL) -> Path:
    return reference_store(tmp_path / name, ds_type="postgres", models=[write_model(tmp_path, model)],
                           settings=settings)


def test_a_datasource_time_zone_applies(tmp_path: Path) -> None:
    model = write_model(tmp_path, SHOP_MODEL)
    doc = write_datasource(tmp_path, {"type": "postgres", "time_zone": "Europe/Berlin"})
    zoned = sql_of(compile_cli("--model", str(model), "--datasource", str(doc), "--json", ZONED))
    plain = sql_of(compile_cli("--model", str(model), "--dialect", "postgres", "--json", ZONED))
    assert zoned != plain
    assert zoned == store_dry_run(_shop_store(tmp_path, "zoned", settings={"time_zone": "Europe/Berlin"}),
                                  ZONED).stdout
    assert plain == store_dry_run(_shop_store(tmp_path, "plain"), ZONED).stdout


def test_datasource_granularities_apply(tmp_path: Path) -> None:
    model = write_model(tmp_path, SHOP_MODEL)
    doc = write_datasource(tmp_path, {"type": "postgres", "granularities": GRANULARITIES})
    fiscal = sql_of(compile_cli("--model", str(model), "--datasource", str(doc), "--json", FISCAL))
    assert fiscal == store_dry_run(_shop_store(tmp_path, "fiscal", settings={"granularities": GRANULARITIES}),
                                   FISCAL).stdout
    refused = one_error_line(compile_cli("--model", str(model), "--dialect", "postgres", "--json", FISCAL))
    assert refused.startswith("Error: UnknownGranularityError")


@pytest.mark.parametrize("form", ["json", "yaml"])
@pytest.mark.parametrize("ds_type", ["presto", "motherduck"])
def test_a_type_only_datasource_document(tmp_path: Path, ds_type: str, form: Literal["json", "yaml"]) -> None:
    doc = write_datasource(tmp_path, {"type": ds_type}, form=form)
    assert sql_of(_scott("--datasource", str(doc), "--sql", BY_DEPT)) == sql_of(_scott("--dialect", ds_type,
                                                                                       "--sql", BY_DEPT))


def test_connection_fields_are_not_read_offline(tmp_path: Path) -> None:
    doc = write_datasource(tmp_path, {"type": "snowflake", "connection_string": "snowflake://nobody:s3cr3t@nowhere/db",
                                      "password": "s3cr3t"}, form="yaml")
    with no_connection() as reaches:
        result = _scott("--datasource", str(doc), "--sql", BY_DEPT)
    assert sql_of(result) == sql_of(_scott("--dialect", "snowflake", "--sql", BY_DEPT))
    assert reaches.calls == []
    assert "s3cr3t" not in result.stdout + result.stderr


def test_an_oracle_document_naming_a_sid_and_schema(tmp_path: Path) -> None:
    doc = write_datasource(tmp_path, {"type": "oracle", "host": "nowhere", "username": "nobody", "password": "s3cr3t",
                                      "sid": "MYSID", "schema_name": "MYSCHEMA"}, form="yaml")
    with no_connection() as reaches:
        result = _scott("--datasource", str(doc), "--sql", BY_DEPT)
    assert sql_of(result) == sql_of(_scott("--dialect", "oracle", "--sql", BY_DEPT))
    assert reaches.calls == []
    assert [v for v in ("s3cr3t", "MYSID", "MYSCHEMA") if v in result.stdout + result.stderr] == []


@pytest.mark.parametrize(("args", "code"), [(["--sql", BY_DEPT], 0), (["--sql", "SELECT nope FROM scott_model.emp"], 1)],
                         ids=["compiled", "refused"])
def test_the_scratch_store_is_removed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, args: list[str],
                                      code: int) -> None:
    scratch_root = tmp_path / "tmp"
    scratch_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch_root))
    result = _scott("--dialect", "duckdb", *args)
    assert result.returncode == code, result.stderr
    assert list(scratch_root.iterdir()) == []


def _placeholders(dialect: SqlDialect, ds_type: str) -> set[str]:
    offline = dialect.offline_datasource(name="offline_probe", ds_type=ds_type)
    assert offline.type == ds_type
    offline.check_connection()
    dumped = offline.model_dump(exclude={"name", "type"}, exclude_none=True)
    return {str(v) for v in dumped.values() if isinstance(v, (str, int)) and not isinstance(v, bool)}


def _tokens(sql: str) -> set[str]:
    return set(re.findall(r"[\w.\-]+", sql))


@pytest.mark.parametrize("ds_type", TIER1_TYPES)
def test_no_offline_placeholder_reaches_the_sql(tmp_path: Path, ds_type: str) -> None:
    """A placeholder token counts only where the store dry run, over other placeholders, prints no such token."""
    placeholders = _placeholders(dialect_for_ds_type(ds_type), ds_type)
    compiled = sql_of(_scott("--dialect", ds_type, "--sql", BY_DEPT)) + sql_of(_retail("--dialect", ds_type,
                                                                                        "--json", L3))
    reference = (store_dry_run(reference_store(tmp_path / "scott", ds_type=ds_type, models=[SCOTT]), "--sql",
                               BY_DEPT).stdout
                 + store_dry_run(reference_store(tmp_path / "retail", ds_type=ds_type, models=[RETAIL]), L3).stdout)
    leaked = placeholders & (_tokens(compiled) - _tokens(reference))
    assert not leaked, leaked


def test_the_offline_datasource_carries_its_sql_settings() -> None:
    offline = dialect_for_ds_type("postgres").offline_datasource(
        name="offline_probe", ds_type="postgres", settings={"time_zone": "Europe/Berlin", "granularities": GRANULARITIES})
    assert offline.time_zone == "Europe/Berlin"
    assert [g.name for g in offline.granularities or []] == ["fiscal_year"]


def _duckdb_shop(tmp_path: Path) -> DatasourceConfig:
    database = tmp_path / "orders_db.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE SCHEMA shop")
        connection.execute("CREATE TABLE shop.orders (id INTEGER, placed_at TIMESTAMP, label VARCHAR, note VARCHAR)")
    return DatasourceConfig(name="shop_db", type="duckdb", database=str(database))


def test_connect_types_an_untyped_field_live(tmp_path: Path) -> None:
    datasource = _duckdb_shop(tmp_path)
    model = write_model(tmp_path, SHOP_MODEL)
    doc = write_datasource(tmp_path, {"type": "duckdb", "database": datasource.database})
    result = compile_cli("--model", str(model), "--datasource", str(doc), "--connect", "--json", json.dumps(SHOP_LABELS))
    store = connected_store(tmp_path / "store", datasource=datasource, models=[model])
    assert sql_of(result) == store_dry_run(store, json.dumps(SHOP_LABELS), reachable=True).stdout
    assert warning_lines(result) == []


# --------------------------------------------------------------------------- #
# An unknown server; untyped fields
# --------------------------------------------------------------------------- #
def test_a_time_of_day_on_clickhouse() -> None:
    line = one_error_line(_scott("--dialect", "clickhouse", "--sql", TIME_OF_DAY))
    assert line.startswith("Error: ServerVersionError: ")
    assert "ClickHouse 25.6" in line
    l3 = json.dumps({"dimensions": ["emp.ename"], "filters": ["TIME '10:00:00' < TIME '11:00:00'"]})
    strict = one_error_line(_scott("--dialect", "clickhouse", "--conformance", "ossie", "--json", l3))
    assert strict.startswith("OssieQueryError: E_UNSUPPORTED_QUERY")


def test_a_model_omitting_a_datatype(tmp_path: Path) -> None:
    model = write_model(tmp_path, SHOP_MODEL)
    result = compile_cli("--model", str(model), "--dialect", "postgres", "--json", json.dumps(SHOP_LABELS))
    assert sql_of(result) == store_dry_run(_shop_store(tmp_path, "untyped"), json.dumps(SHOP_LABELS)).stdout
    [warning] = warning_lines(result)
    assert "orders.label" in warning
    assert "orders.note" not in warning


def test_no_untyped_warning_when_no_untyped_field_is_read(tmp_path: Path) -> None:
    model = write_model(tmp_path, SHOP_MODEL)
    result = compile_cli("--model", str(model), "--dialect", "postgres", "--json", json.dumps(SHOP_TYPED_ONLY))
    sql_of(result)
    assert not any("orders.label" in line or "orders.note" in line for line in warning_lines(result))


def test_every_field_typed(tmp_path: Path) -> None:
    model = write_model(tmp_path, TYPED_SHOP_MODEL)
    result = compile_cli("--model", str(model), "--dialect", "postgres", "--json", json.dumps(SHOP_LABELS))
    sql_of(result)
    assert warning_lines(result) == []


# --------------------------------------------------------------------------- #
# Conformance, inputs and output
# --------------------------------------------------------------------------- #
def test_a_strict_refusal() -> None:
    result = _retail("--dialect", "duckdb", "--conformance", "ossie", "--json", json.dumps({"dimensions": ["nope.x"]}))
    assert one_error_line(result).startswith("OssieQueryError: E_NAME_NOT_FOUND")
    assert result.stdout == ""


def test_the_default_conformance_compiles_a_native_query() -> None:
    sql_of(_retail("--dialect", "duckdb", "--json", NATIVE))
    strict = one_error_line(_retail("--dialect", "duckdb", "--conformance", "ossie", "--json", NATIVE))
    assert strict.startswith("OssieQueryError: E_INVALID_QUERY")


def test_result_binding_admits_duplicate_output_names() -> None:
    case = next(c for c in cases() if c.name == "e29_json_name_collision")
    query = json.dumps(case.query)
    sql_of(_retail("--dialect", "duckdb", "--conformance", "ossie", "--result-binding", "sql", "--json", query))
    refused = one_error_line(_retail("--dialect", "duckdb", "--conformance", "ossie", "--json", query))
    assert refused.startswith("OssieQueryError: E_NAME_COLLISION")


def test_parameters_and_variables() -> None:
    statement = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1"
    assert "= 10" in sql_of(_scott("--dialect", "postgres", "--sql", statement, "--parameters", "[10]"))
    unbound = _scott("--dialect", "postgres", "--sql", statement)
    assert one_error_line(unbound).startswith("Error: SlayerSqlParameterError")
    assert unbound.stdout == ""
    native = json.dumps({"population": "emp", "dimensions": ["emp.ename"], "filters": ["emp.sal > {s}"]})
    assert "> 1500" in sql_of(_scott("--dialect", "postgres", "--json", native, "--variables", "s=1500"))
    assert "> 1500" in sql_of(_scott("--dialect", "postgres", "--json", native, "--variables-json", '{"s": 1500}'))


def test_compile_is_reported_as_a_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    marked: list[bool] = []
    monkeypatch.setattr("slayer.cli.usage_reporting.mark_dry_run", lambda: marked.append(True))
    sql_of(_scott("--dialect", "duckdb", "--sql", COUNT))
    assert marked == [True]


# --------------------------------------------------------------------------- #
# Documents read as their stores read them
# --------------------------------------------------------------------------- #
def test_a_piped_document_is_read_as_a_document_file_is(tmp_path: Path) -> None:
    """A duplicate key is refused whether the document is a file or piped to ``--model -``."""
    doubled = SHOP_MODEL.replace("name: shop\n", "name: shop\nname: shop_again\n", 1)
    as_file = compile_cli("--model", str(write_model(tmp_path, doubled)), "--dialect", "duckdb",
                          "--json", json.dumps(SHOP_TYPED_ONLY))
    piped = compile_cli("--model", "-", "--dialect", "duckdb", "--json", json.dumps(SHOP_TYPED_ONLY), stdin=doubled)
    assert as_file.returncode == 1, as_file.stderr
    assert piped.returncode == 1, piped.stderr
    assert piped.stdout == ""


def test_an_empty_model_stream_is_refused() -> None:
    line = one_error_line(compile_cli("--model", "-", "--dialect", "duckdb", "--sql", COUNT, stdin="# nothing\n---\n"))
    assert line.startswith("Error: ")
    assert "--model -" in line


def test_a_datasource_document_is_upgraded_as_a_store_upgrades_it(tmp_path: Path) -> None:
    """A version-2 document's granularity named like a library one is renamed on read, as a stored one is."""
    doc = write_datasource(tmp_path, {"type": "postgres", "version": 2, "granularities": [
        {"name": "quarter", "base": "month", "multiple": 3, "origin": "2020-04-01"}]}, form="yaml")
    query = json.dumps({"population": "orders", "dimensions": ["date_trunc('quarter_granularity', orders.placed_at)"],
                        "metrics": ["orders.order_count"]})
    sql_of(compile_cli("--model", str(write_model(tmp_path, SHOP_MODEL)), "--datasource", str(doc), "--json", query))


def test_an_old_spelling_of_a_connection_field_is_not_read_offline(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    """``user`` is ``username``'s old spelling: offline it is dropped, never resolved from the environment."""
    monkeypatch.delenv("COMPILE_TEST_UNSET_USER", raising=False)
    doc = write_datasource(tmp_path, {"type": "postgres", "user": "${COMPILE_TEST_UNSET_USER}"}, form="yaml")
    assert sql_of(_scott("--datasource", str(doc), "--sql", BY_DEPT)) == sql_of(_scott("--dialect", "postgres",
                                                                                       "--sql", BY_DEPT))


def test_a_piped_stream_with_crlf_line_ends(tmp_path: Path) -> None:
    stream = (_doc("first", "a", "one.a") + "---\n" + _doc("second", "b", "two.b")).replace("\n", "\r\n")
    sql = sql_of(compile_cli("--model", "-", "--dialect", "duckdb", "--sql",
                             "SELECT x.k FROM first.a x JOIN second.b y ON x.k = y.k", stdin=stream))
    assert "one.a" in sql
    assert "two.b" in sql
