"""Spec: models/semantic-model-documents › Every construct the 1.x importer converted keeps its meaning natively (the
load translation's candidate order and skips) and › Entities SLayer cannot evaluate yet still load."""

from __future__ import annotations

import contextlib
import os
import tempfile
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.errors import UnevaluableEntityError
from slayer.core.models import Aggregation, DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.ossie_dialects import source_digest
from tests._dataset_access_fixtures import mcp_text
from tests._dev2175_fixtures import by_id, datasource, entry, seed
from tests._dev2243_fixtures import DS, dataset, document_text, field, importer_module, make_storage, store_document
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import store_with_datasource

BACKENDS = ("sqlite", "duckdb")


def only(*entries: tuple[str, str]) -> dict[str, Any]:
    """An expression object whose only forms are dialect ``entries``."""
    return {"nonportable_dialects": [entry(d, t) for d, t in entries]}


def orders_text(*, fields: dict[str, dict[str, Any]] | None = None, metrics: dict[str, dict[str, Any]] | None = None,
                ) -> str:
    """Document ``sales``: dataset ``orders`` over the seeded ``orders(id, amount)``, plus ``fields`` and ``metrics``."""
    extra = [{"name": n, "expression": e, "datatype": "Float"} for n, e in (fields or {}).items()]
    ms: dict[str, Any] = {"metrics": [{"name": n, "expression": e} for n, e in metrics.items()]} if metrics else {}
    return document_text(datasets=[dataset("orders", primary_key=["id"], **ms, fields=[
        field("id", datatype="Integer"), field("amount", datatype="Integer"), *extra])])


@contextlib.asynccontextmanager
async def doc_engine(*, dialect: str, text: str) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the seeded ``orders`` (amounts 10, 20, 5) with ``text`` stored in datasource ``shop``."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, f"shop.{dialect}")
        seed(db_path, dialect=dialect)
        storage = make_storage("yaml", Path(tmp))
        async with owned_query_engine(storage=storage, datasources=[datasource(dialect=dialect, db_path=db_path)]) as eng:
            await store_document(storage, text)
            yield eng


async def warning_on(engine: SlayerQueryEngine, name: str) -> str | None:
    """The load warning of field or metric ``name`` of ``orders``."""
    orders = await engine.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    [hit] = [e for e in [*orders.fields, *orders.metrics] if e.name == name]
    return hit.load_warning


def _no_database(_self: SlayerQueryEngine, _datasource: DatasourceConfig) -> Any:
    raise AssertionError("database accessed")


async def refused_unreached(engine: SlayerQueryEngine, query: dict[str, Any], *,
                            monkeypatch: pytest.MonkeyPatch) -> str:
    """The typed error ``query`` raises before any database is reached."""
    with monkeypatch.context() as patch:
        patch.setattr(SlayerQueryEngine, "client_for", _no_database)
        with pytest.raises(UnevaluableEntityError) as caught:
            await engine.execute(query)
    return str(caught.value)


async def metric_total(engine: SlayerQueryEngine, name: str) -> float:
    resp = await engine.execute({"population": "orders", "metrics": [f"orders.{name}"]})
    return float(resp.data[0][f"orders.{name}"])


def assert_names(text: str | None, *names: str) -> None:
    assert text is not None
    assert [n for n in names if n not in text] == [], text


# --------------------------------------------------------------------------- #
# Fields: an own-dialect entry runs verbatim; another dialect's entry is translated unless it keeps an unknown call
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_fields_entry_for_another_database_is_translated(dialect: str) -> None:
    """Spec scenario: A field's entry for another database is translated."""
    text = orders_text(fields={"d": only(("SNOWFLAKE", "TRY_TO_DOUBLE(amount)"))})
    async with doc_engine(dialect=dialect, text=text) as engine:
        assert await warning_on(engine, "d") is None
        assert await by_id(engine, field="d") == pytest.approx([10.0, 20.0, 5.0])


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_translation_keeping_an_unrecognised_function_is_skipped(
        dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A translation keeping an unrecognised function is skipped."""
    text = orders_text(fields={"u": only(("SNOWFLAKE", "SOME_SF_UDF(amount)"))})
    async with doc_engine(dialect=dialect, text=text) as engine:
        warning = await warning_on(engine, "u")
        assert_names(warning, "SNOWFLAKE", dialect.upper(), "SOME_SF_UDF")
        assert await by_id(engine, field="amount") == [10, 20, 5]
        message = await refused_unreached(engine, {"population": "orders", "dimensions": ["orders.u"]},
                                          monkeypatch=monkeypatch)
        assert_names(message, "u", "SNOWFLAKE", dialect.upper(), "SOME_SF_UDF")


async def test_an_own_dialect_entry_runs_verbatim() -> None:
    """Spec scenario: An own-dialect entry runs verbatim, and is not translated elsewhere (DuckDB)."""
    text = orders_text(fields={"v": only(("DUCKDB", "jaccard('abc', 'abd') + amount"))})
    async with doc_engine(dialect="duckdb", text=text) as engine:
        assert await warning_on(engine, "v") is None
        assert await by_id(engine, field="v") == pytest.approx([10.5, 20.5, 5.5])


async def test_an_own_dialect_entry_is_not_translated_elsewhere(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: An own-dialect entry runs verbatim, and is not translated elsewhere (SQLite)."""
    text = orders_text(fields={"v": only(("DUCKDB", "jaccard('abc', 'abd') + amount"))})
    async with doc_engine(dialect="sqlite", text=text) as engine:
        assert_names(await warning_on(engine, "v"), "DUCKDB", "SQLITE", "jaccard")
        message = await refused_unreached(engine, {"population": "orders", "dimensions": ["orders.v"]},
                                          monkeypatch=monkeypatch)
        assert_names(message, "v", "jaccard")


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_each_skipped_candidate_is_reported(dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: Each skipped candidate is reported."""
    text = orders_text(fields={"w": only(("SNOWFLAKE", "SOME_SF_UDF(amount)"), ("BIGQUERY", "SOME_BQ_UDF(amount)"))})
    async with doc_engine(dialect=dialect, text=text) as engine:
        warning = await warning_on(engine, "w")
        assert_names(warning, "SNOWFLAKE", "SOME_SF_UDF", "BIGQUERY", "SOME_BQ_UDF")
        message = await refused_unreached(engine, {"population": "orders", "dimensions": ["orders.w"]},
                                          monkeypatch=monkeypatch)
        assert_names(message, "w", "SNOWFLAKE", "SOME_SF_UDF", "BIGQUERY", "SOME_BQ_UDF")


# --------------------------------------------------------------------------- #
# Metrics: sql, ANSI_SQL, the own-dialect entry, the rest; a translation must name only functions SLayer knows
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_metrics_translation_must_name_only_functions_slayer_knows(
        dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A metric's translation must name only functions SLayer knows."""
    text = orders_text(metrics={"m": only(("SNOWFLAKE", "SUM(TRY_TO_DOUBLE(amount))"))})
    async with doc_engine(dialect=dialect, text=text) as engine:
        assert_names(await warning_on(engine, "m"), "SNOWFLAKE", "TRY_TO_DOUBLE")
        message = await refused_unreached(engine, {"population": "orders", "metrics": ["orders.m"]},
                                          monkeypatch=monkeypatch)
        assert_names(message, "m", "SNOWFLAKE", "TRY_TO_DOUBLE")


@pytest.mark.parametrize(("dialect", "total"), [("duckdb", 105), ("sqlite", 70)])
async def test_a_metrics_own_dialect_entry_is_tried_before_other_entries(dialect: str, total: float) -> None:
    """Spec scenario: A metric's own-dialect entry is tried before other entries."""
    text = orders_text(metrics={"p": only(("SNOWFLAKE", "SUM(amount) * 2"), ("DUCKDB", "SUM(amount) * 3"))})
    async with doc_engine(dialect=dialect, text=text) as engine:
        assert await metric_total(engine, "p") == pytest.approx(total)


def declaring(dialect: str, aggregation: Aggregation) -> dict[str, Any]:
    """A ``SLAYER`` entry on ``orders`` declaring ``aggregation``."""
    payload = ext.DatasetPayload(entity="orders", source=ext.SourceStructure(sql_table="orders"),
                                 aggregations=[aggregation])
    return ext.encode(payload, ossie=source_digest("orders", reader=dialect))


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_metrics_translation_may_call_a_declared_aggregation(dialect: str) -> None:
    doubled = Aggregation(name="doubled_total", expression="SUM({value}) * 2")
    text = document_text(datasets=[dataset(
        "orders", primary_key=["id"], nonportable_extensions=[declaring(dialect, doubled)],
        metrics=[{"name": "dt", "expression": only(("ANSI_SQL", "doubled_total(amount)"))}],
        fields=[field("id", datatype="Integer"), field("amount", datatype="Integer")])],
        metrics=[{"name": "mdt", "expression": only(("ANSI_SQL", "DOUBLED_TOTAL(orders.amount)"))}])
    async with doc_engine(dialect=dialect, text=text) as engine:
        assert await warning_on(engine, "dt") is None
        assert await metric_total(engine, "dt") == pytest.approx(70)
        [mdt] = await engine.storage.list_model_scoped_metrics(DS)
        # The translation keeps it; the model-metric check still refuses a declared aggregation (DEV-2702).
        assert "does not know" not in (mdt.load_warning or "")


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_metric_with_sql_evaluates_its_sql(dialect: str) -> None:
    """Spec scenario: A metric with sql evaluates its sql."""
    q = {"sql": "SUM(amount)", "nonportable_dialects": [entry("DUCKDB", "SUM(amount) * 3")]}
    text = orders_text(metrics={"q": q})
    async with doc_engine(dialect=dialect, text=text) as engine:
        assert await metric_total(engine, "q") == pytest.approx(35)
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        await engine.storage.save_dataset(orders)
        stored = yaml.safe_load(await engine.storage.get_semantic_model_text("sales", DS) or "")
        [metric] = stored["datasets"][0]["metrics"]
        assert metric["expression"] == q


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_metric_written_only_in_unreadable_dialects_loads_not_evaluable(
        dialect: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A metric written only in unreadable dialects loads not evaluable."""
    expression = only(("DAX", "COUNTROWS(orders)"), ("MDX", "[Measures].[Order Count]"))
    text = orders_text(metrics={"order_count": expression})
    async with doc_engine(dialect=dialect, text=text) as engine:
        warning = await warning_on(engine, "order_count")
        assert_names(warning, "DAX", "MDX", dialect.upper())
        inspected = await mcp_text(engine.storage, "inspect", reference=f"{DS}.orders.order_count", entity_type="metric")
        assert_names(inspected, "DAX", "MDX", dialect.upper())
        message = await refused_unreached(engine, {"population": "orders", "metrics": ["orders.order_count"]},
                                          monkeypatch=monkeypatch)
        assert_names(message, "order_count", "DAX", "MDX", dialect.upper())
    storage = await store_with_datasource("yaml", tmp_path, ds_type=dialect)
    path = tmp_path / "in" / "sales.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(text, encoding="utf-8")
    result = await importer_module().import_osi(storage=storage, path=path, data_source=DS)
    [reported] = [e for e in result.entries if e.kind == "not_evaluable" and "order_count" in f"{e.entity} {e.message}"]
    assert_names(reported.message, "DAX", "MDX", dialect.upper())
