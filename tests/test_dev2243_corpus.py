"""Spec: models/semantic-model-documents › The Ossie corpus loads, compiles and round-trips.

The corpus root is ``$SLAYER_OSSIE_CORPUS``, defaulting to the vendored snapshot.
"""

from __future__ import annotations

import contextlib
import functools
import json
import re
import shutil
import subprocess
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import sqlglot
import yaml
from filelock import FileLock
from sqlglot import exp
from sqlglot.errors import ParseError

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.sql.ossie_dialects import reader_for
from slayer.storage.base import StorageBackend
from tests._dev2243_fixtures import STORAGES, error, importer_module, make_storage, semantic_model_module
from tests._engine_helpers import owned_query_engine
from tests._failure_accumulator import FailureAccumulator
from tests._ossie_gate import TIER1_DIALECTS, corpus_root
from tests._run_wide import run_wide_dir
from tests._stored_format_fixtures import messages, recorded
from tests._tier2_connect import minimal_fields

ROOT = corpus_root()
DS = "corpus"
SOURCES = ("examples/*.yaml", "examples/*.json", "compliance/portability/m[0-8]/*.ossie.yaml",
           "compliance/wide_table/*/*.ossie.yaml", "compliance/query/scott/*.ossie.yaml", "harvested/*.yaml")


def _parsed(path: Path, text: str) -> Any:
    return json.loads(text) if path.suffix == ".json" else yaml.safe_load(text)


def _is_semantic_model(path: Path) -> bool:
    data = _parsed(path, path.read_text(encoding="utf-8"))
    return isinstance(data, dict) and "datasets" in data


DOCUMENTS = sorted({p for pattern in SOURCES for p in ROOT.glob(pattern) if _is_semantic_model(p)})
IDS = [p.relative_to(ROOT).as_posix() for p in DOCUMENTS]


def _load(path: Path) -> tuple[str, dict[str, Any]]:
    text = path.read_text(encoding="utf-8")
    return text, _parsed(path, text)


# --------------------------------------------------------------------------- #
# Upstream validate.py, once over the whole corpus, from a copy (it writes __pycache__ beside its loader)
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="session")
def upstream_reports(tmp_path_factory: pytest.TempPathFactory, worker_id: str) -> dict[str, str]:
    """Each corpus document's report block from one upstream ``validate.py`` run per test run; skips without uv."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not on PATH; the upstream Ossie validator runs through `uv run --script`")
    root = run_wide_dir(tmp_path_factory, worker_id, "ossie_upstream_reports")
    done = root / "reports.json"
    with FileLock(f"{root}.lock"):
        if not done.exists():
            done.write_text(json.dumps(_validate_upstream(uv, copy=root / "validator")), encoding="utf-8")
    return json.loads(done.read_text(encoding="utf-8"))


def _validate_upstream(uv: str, *, copy: Path) -> dict[str, str]:
    for part in ("validation", "core-spec", "python"):
        shutil.copytree(ROOT / part, copy / part)
    run = subprocess.run([uv, "run", "--script", str(copy / "validation" / "validate.py"), *map(str, DOCUMENTS)],
                         capture_output=True, text=True, check=False, timeout=600)
    blocks: dict[str, str] = {}
    current: str | None = None
    for line in run.stdout.splitlines():
        if line.startswith("== "):
            current = line[3:]
            blocks[current] = ""
        elif current is not None:
            blocks[current] += line + "\n"
    return blocks


# --------------------------------------------------------------------------- #
# Which metrics SLayer cannot evaluate yet (model-scoped metrics Ossie rejects at query time)
# --------------------------------------------------------------------------- #
def _readable(dialect: str) -> bool:
    return dialect.upper() == "OSSIE_SQL_2026" or reader_for(dialect) is not None


def _expression_text(expression: dict[str, Any]) -> str | None:
    """The first readable candidate: top-level ``sql``, then ANSI_SQL, then any readable entry; else None."""
    if expression.get("sql"):
        return expression["sql"]
    entries = expression.get("nonportable_dialects") or []
    ansi = next((e["expression"] for e in entries if (e.get("dialect") or "").upper() == "ANSI_SQL"), None)
    return ansi or next((e["expression"] for e in entries if _readable(e.get("dialect") or "")), None)


def _parse(sql: str | None) -> exp.Expr | None:
    if not sql:
        return None
    try:
        return sqlglot.parse_one(sql)
    except ParseError:
        return None


#: Date-part units sqlglot reads as bare columns (``DATEDIFF(day, …)``).
DATE_PARTS = frozenset({"year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond",
                        "microsecond", "dayofweek", "dayofyear", "isoweek", "isoyear"})


def _is_agg_call(node: exp.Expr) -> bool:
    return type(node).__name__ == "Agg" or (isinstance(node, exp.Anonymous) and node.name.upper() == "AGG")


def _agg_argument(node: exp.Expr) -> exp.Expr | None:
    """An ``AGG`` call's single argument, in either sqlglot shape."""
    if type(node).__name__ == "Agg":
        return node.this
    args = node.expressions if isinstance(node, exp.Anonymous) else []
    return args[0] if len(args) == 1 else None


def _agg_columns(tree: exp.Expr) -> list[exp.Column]:
    return [a for n in tree.walk() if _is_agg_call(n) and isinstance(a := _agg_argument(n), exp.Column)]


def _evaluates_source_measure(tree: exp.Expr) -> bool:
    """Calls ``AGG(source.measure)``, which no SLayer source can evaluate (Ossie rule 9)."""
    return any(c.table.casefold() == "source" for c in _agg_columns(tree))


def _foreign_qualifier(tree: exp.Expr, *, dataset: dict[str, Any]) -> bool:
    """Qualifies a name by another dataset or an undeclared name: neither ``source``, its own name nor a field."""
    accepted = {"source", dataset["name"].casefold(), *(f["name"].casefold() for f in dataset.get("fields") or [])}
    return any((c.parts[0].name if c.parts else c.table).casefold() not in accepted
               for c in tree.find_all(exp.Column) if c.table)


#: Ranking and offset functions: legal only under ``OVER``, never an aggregate (sqlglot types them ``AggFunc``).
WINDOW_ONLY = (exp.RowNumber, exp.Rank, exp.DenseRank, exp.PercentRank, exp.CumeDist, exp.Ntile, exp.Lag, exp.Lead,
               exp.FirstValue, exp.LastValue, exp.NthValue)


def _windowed_call(node: exp.Expr) -> bool:
    """The function an ``OVER`` applies, its ``FILTER`` included."""
    parent = node.parent
    if isinstance(parent, exp.Filter) and parent.this is node:
        parent = parent.parent
    return isinstance(parent, exp.Window)


def _is_aggregate(node: exp.Expr) -> bool:
    return _is_agg_call(node) or (isinstance(node, exp.AggFunc) and not isinstance(node, WINDOW_ONLY)
                                  and not _windowed_call(node))


def _aggregated(node: exp.Expr) -> bool:
    """Inside an aggregate call, its FILTER clause or an ``AGG(d.m)`` call."""
    parent = node.parent
    while parent is not None:
        if _is_aggregate(parent) or (isinstance(parent, exp.Filter) and _is_aggregate(parent.this)):
            return True
        parent = parent.parent
    return False


def _measure_level(window: exp.Window) -> bool:
    """An aggregate in the window's arguments or keys."""
    return any(_is_aggregate(n) for n in window.walk() if n is not window)


def _window_grain(tree: exp.Expr) -> list[exp.Column]:
    """The row-level columns measure-level windows read outside an aggregate: query dimensions, not field reads."""
    return [c for w in tree.find_all(exp.Window) if _measure_level(w) for c in w.find_all(exp.Column)
            if not _aggregated(c)]


def _model_scoped_rejection(tree: exp.Expr, *, metric_names: set[str]) -> str | None:
    """Why a model-scoped metric loads unevaluable (decision 35: an unqualified or unaggregated field read, a row-level
    window, an aggregate naming no dataset), else None; an aggregate reading several datasets evaluates as in a
    query."""
    if any(not _measure_level(w) and not _aggregated(w) for w in tree.find_all(exp.Window)):
        return "unaggregated field"
    grain = {id(c) for c in _window_grain(tree)}
    for column in tree.find_all(exp.Column):
        if (not column.table and column.name.casefold() in DATE_PARTS) or id(column) in grain:
            continue
        if _aggregated(column):
            if not column.table:
                return "unqualified field"
        elif column.table:
            return "unaggregated field"
        elif column.name.casefold() not in metric_names:
            return "unqualified field"
    for aggregate in tree.find_all(exp.AggFunc):
        if _is_aggregate(aggregate) and not _is_agg_call(aggregate) and not _aggregated(aggregate) and not any(
                c.table for c in aggregate.find_all(exp.Column)):
            return "aggregate over no dataset"
    return None


#: An Ossie clause: a vendored spec file and a sentence of it.
Clause = tuple[str, str]
OPAQUE_ENTRY: Clause = ("core-spec/spec.md", "An entry in `nonportable_dialects` never stands in for it")
UNAGGREGATED_FIELD: Clause = ("core-spec/wide_table_semantics.md",
                              "an unaggregated field, such as `SUM(orders.amount) * customers.rate` "
                              "([`E_UNAGGREGATED_FINER_GRAIN_REFERENCE`]")
SEVERAL_DATASETS: Clause = ("core-spec/wide_table_semantics.md",
                            "aggregate arguments that read several datasets, such as "
                            "`SUM(order_lines.quantity * products.price)` (deferred; [`E_AMBIGUOUS_MEASURE_GRAIN`]")
NO_DATASET: Clause = ("core-spec/wide_table_semantics.md",
                      "an aggregate whose arguments read no dataset, such as `COUNT(*)`")
MODEL_METRICS_AGGREGATE: Clause = ("core-spec/spec.md",
                                   "**Model-scoped** (the model-root `metrics`): aggregations that span datasets")
QUALIFIED_NAMES: Clause = ("core-spec/spec.md",
                           "A model-scoped metric's expression references fields by multi-part name, `dataset.field`")
AGG_NOT_A_MEASURE: Clause = ("core-spec/spec.md",
                             "a metric that calls `AGG` on a column that is not a measure of the `source`")

#: (document, metric) → the typed error its query raises and its clause: Ossie-schema-valid metrics no query can
#: evaluate.
REFUSED: dict[tuple[str, str], tuple[str, Clause]] = {
    ("harvested/ae0dd2657cd5.yaml", "revenue"): ("UnknownMetricError", OPAQUE_ENTRY),
    ("harvested/d487bd2e3140.yaml", "revenue"): ("UnknownMetricError", OPAQUE_ENTRY),
    ("harvested/afa57e915030.yaml", "revenue"): ("UnknownMetricError", OPAQUE_ENTRY),
    ("harvested/9ce985c625be.yaml", "now_metric"): ("NoRowSourceError", MODEL_METRICS_AGGREGATE),
    ("harvested/f1524852a37b.yaml", "revenue"): ("NoRowSourceError", OPAQUE_ENTRY),
    ("harvested/3c80d6be079f.yaml", "revenue"): ("NoRowSourceError", OPAQUE_ENTRY),
    ("compliance/wide_table/retail/retail_model.ossie.yaml", "order_less_return"): (
        "UnsafeRelationshipInputError", SEVERAL_DATASETS),
    ("harvested/a672210fdf80.yaml", "revenue"): ("UnknownMetricError", OPAQUE_ENTRY),
}

#: (document, metric) → the undeclared field it reads: Ossie-valid, but unloadable.
UNRESOLVED: dict[tuple[str, str], str] = {
    ("harvested/ae0dd2657cd5.yaml", "revenue"): "orders.amount",
    ("harvested/d487bd2e3140.yaml", "revenue"): "orders.amount",
    ("harvested/afa57e915030.yaml", "revenue"): "orders.opened_at",
    ("harvested/a672210fdf80.yaml", "revenue"): "orders.status",
}

#: (document, metric) with a dialect entry SLayer's expression reader rejects: loaded not evaluable.
UNPARSEABLE: set[tuple[str, str]] = {(f"harvested/{doc}.yaml", "revenue") for doc in (
    "b5acc1610458", "acc7a45ea12d", "9899247a0a77", "e247f65fd38d")}


def expected_outcomes(data: dict[str, Any]) -> dict[str, str]:
    """Metric reference → ``compiled`` or ``unevaluable``."""
    outcomes: dict[str, str] = {}
    for dataset in data["datasets"]:
        for metric in dataset.get("metrics") or []:
            text = _expression_text(metric["expression"])
            tree = _parse(text)
            nonportable = not metric["expression"].get("sql")
            unevaluable = text is None or tree is not None and (_evaluates_source_measure(tree) or nonportable and (
                _foreign_qualifier(tree, dataset=dataset)))
            outcomes[f"{dataset['name']}.{metric['name']}"] = "unevaluable" if unevaluable else "compiled"
    metric_names = {m["name"].casefold() for m in data.get("metrics") or []}
    trees: dict[str, exp.Expr | None] = {}
    for metric in data.get("metrics") or []:
        text = _expression_text(metric["expression"])
        tree = trees[metric["name"]] = _parse(text)
        unevaluable = text is None or tree is not None and _model_scoped_rejection(
            tree, metric_names=metric_names) is not None
        outcomes[metric["name"]] = "unevaluable" if unevaluable else "compiled"
    return _propagated(outcomes, trees)


def _propagated(outcomes: dict[str, str], trees: dict[str, exp.Expr | None]) -> dict[str, str]:
    """Model-scoped metrics reaching an unevaluable metric (``AGG(d.m)`` or a bare model-scoped name) are too."""
    blocked = {k.casefold() for k, v in outcomes.items() if v == "unevaluable"}
    changed = True
    while changed:
        changed = False
        for name, tree in trees.items():
            if name.casefold() in blocked or tree is None:
                continue
            reached = {f"{c.table}.{c.name}".casefold() for c in _agg_columns(tree)}
            reached |= {c.name.casefold() for c in tree.find_all(exp.Column) if not c.table}
            if reached & blocked:
                blocked.add(name.casefold())
                outcomes[name] = "unevaluable"
                changed = True
    return outcomes


def _query(reference: str, *, data: dict[str, Any]) -> dict[str, Any]:
    """A dataset metric is read from its own dataset; a model-scoped metric root-less, by its bare name; either grouped
    by the row-level columns its measure-level windows read."""
    home, _, name = reference.rpartition(".")
    metrics = next(d for d in data["datasets"] if d["name"] == home).get("metrics") if home else data.get("metrics")
    tree = _parse(next((_expression_text(m["expression"]) for m in metrics or [] if m["name"] == name), None))
    dimensions = list(dict.fromkeys(f"{c.table or home}.{c.name}" for c in _window_grain(tree))) if tree else []
    query: dict[str, Any] = {"population": home, "metrics": [reference]} if home else {"metrics": [reference]}
    return query | ({"dimensions": dimensions} if dimensions else {})


# --------------------------------------------------------------------------- #
# Storage and engine over an empty datasource
# --------------------------------------------------------------------------- #
def _datasource(tmp: Path, dialect: str = "duckdb") -> DatasourceConfig:
    """A DuckDB file, or any other dialect's type alone (compiled with a dry run; Snowflake names a profile)."""
    if dialect == "snowflake":
        return DatasourceConfig(name=DS, type=dialect, connection_name="dry_run")
    if dialect in ("presto", "spark"):
        return DatasourceConfig(name=DS, type=dialect, host="h", username="u")
    if dialect == "oracle":
        return DatasourceConfig(name=DS, type=dialect, host="h", username="u", password="p", service_name="s")
    if dialect != "duckdb":
        return DatasourceConfig(name=DS, type=dialect, **minimal_fields(dialect))
    return DatasourceConfig(name=DS, type="duckdb", database=str(tmp / "corpus.duckdb"))


async def _store(storage: StorageBackend, *, text: str, data: dict[str, Any]) -> None:
    await storage.save_semantic_model_text(data_source=DS, name=data["name"], text=text)


@contextlib.asynccontextmanager
async def _env(kind: str, tmp: Path, dialect: str = "duckdb") -> AsyncGenerator[tuple[StorageBackend, SlayerQueryEngine]]:
    """Empty ``kind`` storage holding only the datasource, and an engine over it."""
    storage = make_storage(kind, tmp)
    async with owned_query_engine(storage=storage, datasources=[_datasource(tmp, dialect)]) as engine:
        yield storage, engine


# --------------------------------------------------------------------------- #
# Tests
# --------------------------------------------------------------------------- #
def test_the_corpus_holds_every_source() -> None:
    """Spec: the corpus is the examples, m0–m8, the wide_table models, scott and the harvested documents."""
    assert {p.split("/")[0] for p in IDS} == {"examples", "compliance", "harvested"}
    assert {p.split("/")[2] for p in IDS if p.startswith("compliance/portability/")} == {f"m{i}" for i in range(9)}
    assert any(p.startswith("compliance/wide_table/retail/") for p in IDS)
    assert any(p.startswith("compliance/wide_table/stores/") for p in IDS)
    assert any(p.startswith("compliance/query/scott/") for p in IDS)
    assert sum(p.startswith("examples/") for p in IDS) >= 4
    assert "examples/minimal.json" in IDS


@pytest.mark.parametrize("path", DOCUMENTS, ids=IDS)
def test_upstream_validate_passes(path: Path, upstream_reports: dict[str, str]) -> None:
    assert "Validation PASSED" in upstream_reports.get(str(path), ""), upstream_reports.get(str(path))


@pytest.mark.parametrize("path", DOCUMENTS, ids=IDS)
def test_the_native_validity_check_agrees(path: Path) -> None:
    _, data = _load(path)
    assert semantic_model_module().ossie_validity_errors(data) == []


async def _loads_natively(storage: StorageBackend, *, path: Path, data: dict[str, Any]) -> None:
    datasets, failures = await storage.load_datasets(data_source=DS)
    doc_id = path.relative_to(ROOT).as_posix()
    unresolved = {m: field for (d, m), field in UNRESOLVED.items() if d == doc_id}
    assert sorted((f.kind, f.name) for f in failures) == sorted(("metric", m) for m in unresolved)
    assert all(unresolved[f.name] in f.cause_text for f in failures)
    assert sorted(d.name for d in datasets) == sorted(d["name"] for d in data["datasets"])
    metrics = await storage.list_model_scoped_metrics(DS)
    assert sorted(m.name for m in metrics) == sorted(
        m["name"] for m in data.get("metrics") or [] if m["name"] not in unresolved)


async def _compiles_in(dialect: str, *, text: str, data: dict[str, Any], expected: dict[str, str], tmp: Path) -> None:
    async with _env("yaml", tmp, dialect) as (storage, engine):
        await _store(storage, text=text, data=data)
        actual: dict[str, str] = {}
        for reference in expected:
            try:
                response = await engine.execute(_query(reference, data=data), dry_run=True)
            except (error("UnevaluableEntityError"), error("ModelMetricReferenceError")) as exc:
                name = reference.rsplit(".", 1)[-1]
                actual[reference] = "unevaluable" if re.search(re.escape(name), str(exc)) else f"unnamed: {exc}"
            except Exception as exc:  # noqa: BLE001 — reported per metric
                refused = f"refused: {type(exc).__name__}"
                actual[reference] = refused if expected.get(reference) == refused else f"{refused}: {exc}"
            else:
                actual[reference] = "compiled" if response.sql else "no SQL"
        assert actual == expected


@pytest.mark.parametrize("path", DOCUMENTS, ids=IDS)
async def test_every_metric_binds_and_compiles(path: Path, tmp_path: Path) -> None:
    """Every metric compiles to SQL in every Tier-1 dialect; an unevaluable one raises a typed error naming it, a
    ``REFUSED`` one its error, identically in every dialect."""
    text, data = _load(path)
    doc_id = path.relative_to(ROOT).as_posix()
    expected = (expected_outcomes(data) | {m: f"refused: {e}" for (d, m), (e, _) in REFUSED.items() if d == doc_id}
                | {m: "unevaluable" for d, m in UNPARSEABLE if d == doc_id})
    acc = FailureAccumulator()
    for dialect in TIER1_DIALECTS:
        tmp = tmp_path / dialect
        tmp.mkdir()
        await acc.run(case_id=dialect, check=functools.partial(_compiles_in, dialect, text=text, data=data,
                                                                 expected=expected, tmp=tmp))
    acc.assert_none()


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("path", DOCUMENTS, ids=IDS)
async def test_store_load_save_unchanged_and_export_reproduce_the_text(path: Path, kind: str, tmp_path: Path) -> None:
    """YAML storage also loads the stored document natively."""
    text, data = _load(path)
    acc = FailureAccumulator()
    async with _env(kind, tmp_path) as (storage, engine):
        await _store(storage, text=text, data=data)
        if kind == "yaml":
            await acc.run(case_id="loads natively", check=functools.partial(_loads_natively, storage, path=path, data=data))
        await acc.run(case_id="reproduces the text", check=functools.partial(_reproduces_the_text, storage, engine=engine,
                                                                             text=text, data=data))
    acc.assert_none()


async def _reproduces_the_text(storage: StorageBackend, *, engine: SlayerQueryEngine, text: str,
                               data: dict[str, Any]) -> None:
    """Load, save unchanged and export each reproduce the stored text."""
    assert await storage.get_semantic_model_text(data["name"], DS) == text
    for name in await storage.list_datasets(data_source=DS):
        dataset = await storage.get_dataset(name, data_source=DS)
        assert dataset is not None
        await storage.save_dataset(dataset)
    assert await storage.get_semantic_model_text(data["name"], DS) == text
    exported = await export_osi(engine=engine, datasource=DS)
    assert exported.text == text


#: Reason category per ``not_evaluable`` message fragment, first match wins.
REASON_CATEGORIES: list[tuple[str, str]] = [
    ("AGG(source.<measure>)", "source measure"),
    ("reads the unqualified field", "unqualified field"),
    ("outside an aggregate", "unaggregated field"),
    ("over no dataset", "aggregate over no dataset"),
    ("has no readable SQL expression", "no readable SQL"),
    ("is not an expression SLayer can parse", "unparseable"),
    ("qualifies a name by", "foreign qualifier"),
]

_UNQUALIFIED = "unqualified field"
#: Every (document, entity, reason category) the corpus import reports as not evaluable.
NOT_EVALUABLE: set[tuple[str, str, str]] = {
    ("compliance/wide_table/retail/retail_model.ossie.yaml", "amount_less_order", "unaggregated field"),
    ("compliance/wide_table/retail/retail_model.ossie.yaml", "row_count", "aggregate over no dataset"),
    ("harvested/c1d8d6238f23.yaml", "revenue_total", "source measure"),
    ("harvested/c1d8d6238f23.yaml", "revenue_per_order", "source measure"),
    ("harvested/c1d8d6238f23.yaml", "revenue_per_customer", "source measure"),
    ("harvested/13d4887cf5b6.yaml", "total_revenue", _UNQUALIFIED),
    ("harvested/d487d9238326.yaml", "total_amount", _UNQUALIFIED),
    ("harvested/0d953c32cf7a.yaml", "order_count", "no readable SQL"),
    ("harvested/84cb40a0fc81.yaml", "total", "foreign qualifier"),
    ("harvested/c5158d8027e8.yaml", "total", "foreign qualifier"),
    ("harvested/c1e71971c4ef.yaml", "order_count", "no readable SQL"),
    *((f"harvested/{doc}.yaml", "revenue", "no readable SQL") for doc in (
        "b5acc1610458", "d73907c70f5d", "19c13d899302", "acc7a45ea12d", "fbd2c1ccc056", "1bcbbc65593d",
        "607603b390ae", "e247f65fd38d", "32bbf7739824", "5f145e78dd1b", "602fcc763476", "a386ff594ee6",
        "fbe9b0606816")),
    ("harvested/c5cd9d21b9c8.yaml", "revenue", "aggregate over no dataset"),
    *((f"harvested/{doc}.yaml", "revenue", _UNQUALIFIED) for doc in (
        "f1eda0024d1a", "daec32e3d2ec", "d259b9d60554", "30ddcef290d0", "50d8833ec195", "ed3f53ed8879",
        "6bf82eab971e", "28ad41d158ec", "5706ee5aedaa", "ae8c03d47ec9", "035a9d1df08a", "e4d18fcce227",
        "a3bb58a9b1cf", "c997166e403a", "c805dae76f94", "c080d638d044", "d0f257ad66f4", "75945db9e0bc",
        "c7ee3ca8aee7", "4e425141b8d9", "0b67a5e3ae74", "d6ebff0940a0", "0e110607073f", "e4d2f032849d",
        "83f3e7992b72", "dd6b8d250d41", "29395a1b21b6", "b85758e95e82", "1c6e2e00025b", "e4278950a21a",
        "57a09196ed46", "79e7beb0014a", "107eccdd69ec", "1df99c9581d4", "31bfc0f71c24", "33b0cb4d3fee",
        "45f6332b94bf", "7de0c0e27cf9", "9ab30c23b055", "be0935ac40ec", "fe7da6ef0d64", "06849716867d",
        "0e2af618b283", "18fb2412c724", "292170c3b129", "34e10d2b9762", "356f8f33695b", "9899247a0a77",
        "357824d0a0b3", "4013493a18ed", "413dc03bc11a", "4b9f6d5c6278", "4f5bcc3e4847", "4f83685e21d1",
        "5173cd3c22dd", "51a76e761eeb", "532d61214f24", "53ec7e873eba", "5d8c5996b36f", "5da81e7c65c9",
        "5dbeaf905007", "5ddaf8d13c1b", "697e28e2e488", "7257579f74f4",
        "7bd2eb5bd462", "7c84560c6c7a", "8011327b3775", "85a9a67bf6cf", "8f1b5e456ed9", "9647077bfcb3",
        "9e31c3178969", "a0ad84cb05d9", "a283c3e9b787", "a30d6a728717", "aa2cb19c5b40",
        "c394d4ee5052", "c6a3be256a76", "cb9828975b2d", "d00459855f17", "d19f58a5773d", "d2d7a380f9bf",
        "d660e555350d", "dddc135592bc", "e3301ecdcf9f", "e5ff6b0b40a2", "ed394307fc70", "f33f04cc73d1")),
}


#: The clause each reason category rests on.
CATEGORY_CLAUSES: dict[str, Clause] = {
    "source measure": AGG_NOT_A_MEASURE,
    "unqualified field": QUALIFIED_NAMES,
    "unaggregated field": UNAGGREGATED_FIELD,
    "aggregate over no dataset": NO_DATASET,
    "no readable SQL": OPAQUE_ENTRY,
    "unparseable": OPAQUE_ENTRY,
    "foreign qualifier": OPAQUE_ENTRY,
}


def _category(message: str) -> str:
    return next((category for fragment, category in REASON_CATEGORIES if fragment in message), message)


def test_the_not_evaluable_manifest_names_corpus_documents() -> None:
    assert {d for d, _, _ in NOT_EVALUABLE} <= set(IDS)


def _pins() -> list[tuple[str, str, Clause | None]]:
    """Every pinned (document, entity, clause); ``UNRESOLVED`` and ``UNPARSEABLE`` pins take their entity's clause."""
    pins = [(d, m, clause) for (d, m), (_, clause) in REFUSED.items()]
    pins += [(d, e, CATEGORY_CLAUSES.get(category)) for d, e, category in NOT_EVALUABLE]
    clauses = {(d, e): clause for d, e, clause in pins}
    pins += [(d, m, clauses.get((d, m))) for d, m in [*UNRESOLVED, *UNPARSEABLE]]
    return pins


def _entity_expression(data: dict[str, Any], name: str) -> dict[str, Any]:
    entities = [*(data.get("metrics") or []), *(e for d in data["datasets"] for k in ("fields", "metrics")
                                                for e in d.get(k) or [])]
    [expression] = [e["expression"] for e in entities if e["name"] == name]
    return expression


def test_every_manifest_entry_names_its_ossie_clause() -> None:
    """Spec scenario: Every manifest entry names its Ossie clause."""
    pins = _pins()
    assert [p for p in pins if p[2] is None] == []
    for file, sentence in {clause for _, _, clause in pins if clause is not None}:
        assert sentence in (ROOT / file).read_text(encoding="utf-8"), file
    opaque = [(d, e) for d, e, clause in pins if clause == OPAQUE_ENTRY]
    assert [(d, e) for d, e in opaque if _entity_expression(_load(ROOT / d)[1], e).get("sql")] == []


def _warned(datasets: list[Any], model_metrics: list[Any]) -> set[str]:
    entities = [*model_metrics, *(e for d in datasets for e in [*d.fields, *d.metrics])]
    return {e.name for e in entities if e.load_warning}


@pytest.mark.parametrize("path", DOCUMENTS, ids=IDS)
async def test_every_corpus_document_loads_quietly(path: Path, tmp_path: Path) -> None:
    """Spec scenario: Every corpus document loads quietly."""
    text, data = _load(path)
    doc_id = path.relative_to(ROOT).as_posix()
    async with _env("yaml", tmp_path) as (storage, _):
        with recorded() as record:
            await _store(storage, text=text, data=data)
            datasets, _ = await storage.load_datasets(data_source=DS)
            model_metrics = await storage.list_model_scoped_metrics(DS)
    assert messages(record) == []
    assert _warned(datasets, model_metrics) == {e for d, e, _ in NOT_EVALUABLE if d == doc_id}


@pytest.mark.parametrize("path", DOCUMENTS, ids=IDS)
async def test_the_import_reports_only_known_unevaluable_entities_and_round_trips(path: Path, tmp_path: Path) -> None:
    """Spec: A new not-evaluable entity fails the corpus test; every corpus document round-trips."""
    text, data = _load(path)
    doc_id = path.relative_to(ROOT).as_posix()
    acc = FailureAccumulator()
    async with _env("yaml", tmp_path) as (storage, engine):
        result = await importer_module().import_osi(storage=storage, path=path, data_source=DS)
        await acc.run(case_id="import report", check=functools.partial(_reports_known_unevaluable, result, doc_id=doc_id))
        await acc.run(case_id="round trip", check=functools.partial(_round_trips, result, engine=engine, text=text,
                                                                    data=data))
    acc.assert_none()


def _reports_known_unevaluable(result: Any, *, doc_id: str) -> None:
    reported = {(doc_id, e.entity, _category(e.message)) for e in result.entries if e.kind == "not_evaluable"}
    assert reported == {entry for entry in NOT_EVALUABLE if entry[0] == doc_id}


async def _round_trips(result: Any, *, engine: SlayerQueryEngine, text: str, data: dict[str, Any]) -> None:
    assert result.refused == []
    assert result.stored == [data["name"]]
    exported = await export_osi(engine=engine, datasource=DS)
    assert exported.text == text
