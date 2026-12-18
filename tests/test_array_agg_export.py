"""Ossie export of ``ARRAY_AGG``: one ``ANSI_SQL`` entry, never portable ``sql`` or a datasource-dialect entry
(spec: importers/osi-export › ARRAY_AGG exports as an ANSI_SQL entry)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional

import pytest
import sqlglot
from pydantic import BaseModel
from sqlglot import exp

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import OsiExportResult, export_osi
from slayer.sql.ossie_dialects import ANSI_SQL
from slayer.storage.yaml_storage import YAMLStorage
from tests._array_agg_fixtures import ORDERS, as_list, body, multiset, orders_dataset
from tests._dev1737_fixtures import TableSpec, seed_statements
from tests._osi_export_fixtures import DATASOURCE
from tests._osi_export_helpers import (
    all_metrics, carries, dataset, export, export_datasets, make_env, mentions, metric, reimport, rows, save,
)

DIALECTS = ("snowflake", "duckdb")

_REGIONS = TableSpec(name="regions", columns=[("code", "TEXT")], rows=[("N",), ("S",)])
_DDL = [*seed_statements(ORDERS, types={"INT": "INTEGER", "TEXT": "VARCHAR"}),
        *seed_statements(_REGIONS, types={"TEXT": "VARCHAR"})]

STATUSES = "ARRAY_AGG(DISTINCT status ORDER BY status)"
PER_REGION = "ARRAY_AGG(status) FILTER (WHERE amount > 10)"
#: Reads ``orders`` and ``regions``: a model-scoped metric.
SPREAD = "CASE WHEN COUNT(DISTINCT regions.code) > 1 THEN ARRAY_AGG(DISTINCT status ORDER BY status) END"
#: An approximate count exports only as a datasource-dialect entry.
MIXED = "CASE WHEN count_distinct_approx(status) > 1 THEN ARRAY_AGG(status) END"

#: SQL's value over N's statuses paid, paid, NULL, open (S: zzz).
SQL_VALUE = {"N": ["open", "paid", None], "S": ["zzz"]}


class AggShape(BaseModel):
    """An ``ARRAY_AGG`` call as written: argument, DISTINCT, ``ORDER BY`` keys and FILTER predicate."""

    arg: str
    distinct: bool = False
    order: list[str] = []
    filter: Optional[str] = None


def agg_shape(text: str) -> AggShape:
    """The one ``ARRAY_AGG`` in standard-SQL ``text``."""
    [node] = list(sqlglot.parse_one(text).find_all(exp.ArrayAgg))
    inner, order = node.this, []
    if isinstance(inner, exp.Order):
        order = [o.this.sql() + (" DESC" if o.args.get("desc") else "") for o in inner.expressions]
        inner = inner.this
    distinct = isinstance(inner, exp.Distinct)
    if distinct:
        [inner] = inner.expressions
    where = node.parent.expression.this.sql() if isinstance(node.parent, exp.Filter) else None
    return AggShape(arg=inner.sql(), distinct=distinct, order=order, filter=where)


def ansi_text(entity: Optional[dict[str, Any]]) -> str:
    """The text of ``entity``'s only expression: one ``ANSI_SQL`` entry, with no ``sql``."""
    assert entity is not None
    expression = entity["expression"]
    assert "sql" not in expression, expression
    entries = expression.get("nonportable_dialects") or []
    assert [e["dialect"] for e in entries] == [ANSI_SQL], entries
    return entries[0]["expression"]


def regions_dataset() -> SlayerDataset:
    return SlayerDataset(name="regions", source="regions", data_source=DATASOURCE,
                         fields=[DatasetField(name="code", datatype=DataType.STRING)], primary_key=['code'])


def orders_with(**metrics: str) -> SlayerDataset:
    """``orders`` related to ``regions``, with ``metrics`` by name."""
    to_regions = DatasetRelationship(to="regions", from_columns=["region"], to_columns=["code"],
                                     cardinality=RelationshipCardinality.MANY_TO_ONE)
    return orders_dataset(data_source=DATASOURCE, relationships=[to_regions],
                          metrics=[DatasetMetric(name=n, expression=e) for n, e in metrics.items()])


async def export_on(tmp_path: Path, *, dialect: str, metrics: dict[str, str],
                    extensions: bool = True) -> OsiExportResult:
    """Export ``orders`` (with ``metrics``) and ``regions``: on seeded DuckDB, or on a Snowflake datasource with no
    connection."""
    datasets = [regions_dataset(), orders_with(**metrics)]
    if dialect == "duckdb":
        env = await make_env(tmp_path, statements=_DDL)
        return await export_datasets(env, *datasets, extensions=extensions)
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig.model_validate(
        {"name": DATASOURCE, "type": "snowflake", "account": "acct", "username": "u", "database": "d",
         "warehouse": "w"}))
    for ds in datasets:
        await storage.save_dataset(ds)
    engine = SlayerQueryEngine(storage=storage)
    try:
        return await export_osi(engine=engine, datasource=DATASOURCE, extensions=extensions)
    finally:
        engine.close()


# --------------------------------------------------------------------------- #
# Dataset and model-scoped metrics
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("name", "formula", "shape"), [
    ("statuses", STATUSES, AggShape(arg="status", distinct=True, order=["status"])),
    ("per_region", PER_REGION, AggShape(arg="status", filter="amount > 10")),
], ids=["distinct-order-by", "filter"])
@pytest.mark.parametrize("dialect", DIALECTS)
async def test_dataset_metric_exports_as_one_ansi_entry(tmp_path: Path, dialect: str, name: str, formula: str,
                                                       shape: AggShape) -> None:
    """Spec: Dataset and model-scoped metrics."""
    result = await export_on(tmp_path, dialect=dialect, metrics={name: formula})
    assert agg_shape(ansi_text(metric(dataset(result.document, "orders"), name))) == shape
    assert not mentions(result, name)


@pytest.mark.parametrize("dialect", DIALECTS)
async def test_model_scoped_metric_exports_as_one_ansi_entry(tmp_path: Path, dialect: str) -> None:
    """Spec: Dataset and model-scoped metrics."""
    result = await export_on(tmp_path, dialect=dialect, metrics={"spread": SPREAD})
    assert metric(dataset(result.document, "orders"), "spread") is None
    text = ansi_text(metric(result.document, "spread"))
    assert agg_shape(text) == AggShape(arg="orders.status", distinct=True, order=["orders.status"])
    assert "regions.code" in {c.sql() for c in sqlglot.parse_one(text).find_all(exp.Column)}


async def test_a_model_scoped_metric_naming_a_dataset_metric_stays_standard_sql(tmp_path: Path) -> None:
    """Writing ``AGG(orders.n)`` re-renders the metric in standard SQL, never Snowflake's own."""
    result = await export_on(tmp_path, dialect="snowflake", metrics={
        "n": "COUNT(*)", "spread": "CASE WHEN n > 1 AND COUNT(DISTINCT regions.code) > 1 THEN ARRAY_AGG(status) END"})
    text = ansi_text(metric(result.document, "spread"))
    assert "AGG(" in text.upper().replace("ARRAY_AGG(", "")
    assert agg_shape(text) == AggShape(arg="orders.status")


@pytest.mark.parametrize("extensions", [True, False])
@pytest.mark.parametrize("dialect", DIALECTS)
async def test_array_agg_needing_a_dialect_entry_is_slayer_only(tmp_path: Path, dialect: str,
                                                                 extensions: bool) -> None:
    """Spec: Dataset and model-scoped metrics (with a construct only a datasource-dialect entry holds)."""
    result = await export_on(tmp_path, dialect=dialect, metrics={"alone": "ARRAY_AGG(status)", "mixed": MIXED},
                             extensions=extensions)
    assert agg_shape(ansi_text(metric(dataset(result.document, "orders"), "alone"))) == AggShape(arg="status")
    assert "mixed" not in {m["name"] for m in all_metrics(result.document)}
    if extensions:
        assert mentions(result, "mixed", severity="info", category="extension_only")
        assert carries(dataset(result.document, "orders"), MIXED)
    else:
        assert mentions(result, "mixed", severity="dropped", category="slayer_only")


# --------------------------------------------------------------------------- #
# Round trip keeps SQL's meaning
# --------------------------------------------------------------------------- #
async def _statuses(env: Any) -> dict[str, Any]:
    return {r["r"]: multiset(r["v0"]) for r in await rows(env, body("orders.statuses"))}


@pytest.mark.parametrize("extensions", [True, False])
async def test_round_trip_keeps_sql_meaning(tmp_path: Path, extensions: bool) -> None:
    """Spec: Round trip keeps SQL's meaning."""
    env = await make_env(tmp_path, statements=_DDL)
    await save(env, orders_with(statuses="ARRAY_AGG(DISTINCT status)"))
    assert await _statuses(env) == SQL_VALUE
    result = await export(env, extensions=extensions)
    assert agg_shape(ansi_text(metric(dataset(result.document, "orders"), "statuses"))) == AggShape(
        arg="status", distinct=True)
    imported, _ = await reimport(env, result.document)
    assert await _statuses(imported) == SQL_VALUE


async def _ordered(env: Any) -> dict[str, Any]:
    return {r["r"]: as_list(r["v0"]) for r in await rows(env, body("orders.ordered"))}


@pytest.mark.parametrize("order", ["ASC NULLS FIRST", "DESC NULLS LAST"])
async def test_round_trip_keeps_null_placement(tmp_path: Path, order: str) -> None:
    """Each order key's NULL placement is written out: an ``ANSI_SQL`` reader's default may place it the other way."""
    env = await make_env(tmp_path, statements=_DDL)
    await save(env, orders_with(ordered=f"ARRAY_AGG(status ORDER BY status {order})"))
    before = await _ordered(env)
    result = await export(env, extensions=False)
    assert order in ansi_text(metric(dataset(result.document, "orders"), "ordered")).upper()
    imported, _ = await reimport(env, result.document)
    assert await _ordered(imported) == before


# --------------------------------------------------------------------------- #
# collect stays extension-only
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", DIALECTS)
async def test_collect_stays_extension_only(tmp_path: Path, dialect: str) -> None:
    """Spec: collect stays extension-only."""
    result = await export_on(tmp_path, dialect=dialect, extensions=False, metrics={
        "collected_statuses": "collect(status)", "aggregated_statuses": "ARRAY_AGG(DISTINCT status)"})
    assert "collected_statuses" not in {m["name"] for m in all_metrics(result.document)}
    assert mentions(result, "collected_statuses", severity="dropped", category="slayer_only")
    exported = metric(dataset(result.document, "orders"), "aggregated_statuses")
    assert agg_shape(ansi_text(exported)) == AggShape(arg="status", distinct=True)
    assert not mentions(result, "aggregated_statuses")
