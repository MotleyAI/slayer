"""Readers of an expression's dialect entries read them under ``nonportable_dialects``.

Spec: models/field-expressions › A field is defined by one expression. One test per reader that no other test reaches
with a dialect entry.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core import slayer_extension as ext
from slayer.core.enums import DataType
from slayer.core.errors import FieldExpressionError
from slayer.core.field_expression import ExpressionObject, stored_definition_text
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.ossie_expression import OSIExpression
from slayer.core.semantic_model import OssieExpression
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.search.render import expression_text
from slayer.sql.generator import _user_authored_exemptions
from slayer.sql.ossie_dialects import expression_digest
from slayer.storage.model_metric_rules import metric_references
from tests._dev2175_fixtures import assert_refused, entry
from tests._dev2243_fixtures import DS, document_engine
from tests._osi_export_fixtures import DATASOURCE
from tests._osi_export_helpers import dataset as exported_dataset
from tests._osi_export_helpers import export, make_env, save
from tests._osi_export_helpers import field as exported_field
from tests._stored_format_fixtures import model_documents, stored_dataset

NEW = "nonportable_dialects"
#: Longer than the 63 bytes Postgres keeps of an identifier.
LONG = "a_source_column_whose_name_is_longer_than_postgres_keeps_of_an_identifier"


def native(dialect: str, text: str) -> dict[str, Any]:
    """An expression holding ``text`` as its one ``dialect`` entry."""
    return {NEW: [entry(dialect, text)]}


# ── slayer/core/field_expression.py ───────────────────────────────────────

def test_a_stored_fields_sole_dialect_text_is_its_definition_text() -> None:
    assert stored_definition_text({"name": "n", "expression": native("DUCKDB", "amount * 2")}) == "amount * 2"
    two = {NEW: [entry("DUCKDB", "amount * 2"), entry("SNOWFLAKE", "amount * 3")]}
    assert stored_definition_text({"name": "n", "expression": two}) == ""


# ── slayer/core/models.py ─────────────────────────────────────────────────

def test_a_metric_without_portable_sql_names_the_dialects_it_carries() -> None:
    data = {"name": "p", "expression": native("SNOWFLAKE", "SUM(amount)")}
    with pytest.raises(ValueError) as caught:
        DatasetMetric.model_validate(data)
    assert_refused(caught.value, "p", "SNOWFLAKE", kind=FieldExpressionError)


def test_an_unevaluable_metrics_text_is_its_first_dialect_entry() -> None:
    bad = DatasetMetric.model_validate({"name": "bad", "expression": native("MDX", "[Measures].[Amount]"),
                                        "load_warning": "has no readable SQL expression"})
    assert bad.text == "[Measures].[Amount]"


# ── slayer/core/semantic_model.py, slayer/core/ossie_expression.py ────────

def test_the_document_expression_reads_the_key() -> None:
    parsed = OssieExpression.model_validate(native("ANSI_SQL", "SUM(orders.amount)"))
    assert [(d.dialect, d.expression) for d in parsed.nonportable_dialects or []] == [("ANSI_SQL", "SUM(orders.amount)")]


def test_the_fingerprint_digest_is_unchanged() -> None:
    expression = OSIExpression.model_validate({"sql": "a+b", NEW: [entry("duckdb", "x  +  1")]})
    assert expression_digest(expression) == ["a + b", [["DUCKDB", "x + 1"]]]


# A fingerprint written under one sqlglot release holds under every other: each digest and hash is fixed.
@pytest.mark.parametrize(("dialect", "text", "digested", "fingerprint"), [
    ("bigquery", "SUM(amt) FILTER (WHERE d = '2024')", "SUM(IF(d = '2024', amt, NULL))",
     "0c1ffa39cf8790e94246910f3cb2d9a5ea7fbaf42cd1959965eb0e030dcc1d0d"),
    ("postgres", "status IN ('x', {s})", "status IN ('x', ROW(s))",
     "d4db279b3fdce65ff10214f3310e36170fc7e67f652b395237ec8ebd3bbf4f60"),
], ids=["bigquery-filter", "postgres-row"])
def test_a_dialect_entry_s_digest_and_fingerprint_are_fixed(dialect: str, text: str, digested: str,
                                                             fingerprint: str) -> None:
    """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
    digest = expression_digest(OSIExpression.model_validate({NEW: [entry(dialect, text)]}))
    assert digest == [None, [[dialect.upper(), digested]]]
    payload = ext.FieldPayload(entity="f", field=ext.FieldContent(datatype=DataType.INTEGER))
    assert ext.fingerprint(payload, ossie=digest) == fingerprint


# ── slayer/core/slayer_extension.py ───────────────────────────────────────

@pytest.mark.parametrize(("content", "payload"), [
    (ext.FieldContent, {"expression": native("DUCKDB", "amount * 2")}),
    (ext.ModelMetricContent, {"name": "m", "expression": native("DUCKDB", "amount * 2")}),
], ids=["field", "model-metric"])
def test_a_payload_carries_dialect_entries(content: type[ext.FieldContent] | type[ext.ModelMetricContent],
                                           payload: dict[str, Any]) -> None:
    decoded = content.model_validate(payload)
    assert isinstance(decoded.expression, ExpressionObject)
    assert decoded.model_dump(exclude_none=True)["expression"] == payload["expression"]


# ── slayer/storage/model_metric_rules.py ──────────────────────────────────

def test_a_dialect_only_metric_names_the_datasets_it_reads() -> None:
    expression = ExpressionObject.model_validate(native("SNOWFLAKE", "SUM(payroll.salary) / head_count"))
    assert metric_references(expression) == ({"payroll"}, {"head_count"})


# ── slayer/storage/document_mapping.py ────────────────────────────────────

async def test_a_dataset_moved_into_a_document_keeps_its_dialect_entry(tmp_path: Path) -> None:
    half = native("DUCKDB", "amount / 2")
    orders = SlayerDataset.model_validate({
        "name": "orders", "source": "orders", "data_source": DS, "fields": [
            {"name": "order_id", "datatype": "String"},
            {"name": "amount", "datatype": "Float"}, {"name": "half", "datatype": "Float", "expression": half}], "primary_key": ['order_id']})
    async with document_engine(documents=(), base=tmp_path) as engine:
        await engine.save_dataset(orders)
        await engine.storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders"])
        assert "sales" in model_documents("yaml", tmp_path)
        [written] = [f for f in stored_dataset("yaml", tmp_path, "orders")["fields"] if f["name"] == "half"]
        assert written["expression"] == half
        [row] = (await engine.execute({"population": "orders", "metrics": [
            {"metric": "sum(orders.half)", "alias": "v"}]})).data
        assert float(row["v"]) == 325.0


# ── slayer/osi/exporter.py ────────────────────────────────────────────────

async def test_another_dialects_entry_exports_verbatim(tmp_path: Path) -> None:
    triple = {"sql": "amount * 3", NEW: [entry("SNOWFLAKE", "amount * 3::NUMBER")]}
    env = await make_env(tmp_path)
    await save(env, SlayerDataset.model_validate({
        "name": "orders", "source": "orders", "data_source": DATASOURCE, "fields": [
            {"name": "id", "expression": "o_orderkey", "datatype": "Integer"},
            {"name": "amount"}, {"name": "triple", "expression": triple}], "primary_key": ['id']}))
    exported = exported_field(exported_dataset((await export(env)).document, "orders"), "triple")
    assert exported is not None
    assert exported["expression"] == triple


# ── slayer/search/render.py ───────────────────────────────────────────────

def test_a_dialect_only_expression_renders_each_entry() -> None:
    expression = ExpressionObject.model_validate(
        {NEW: [entry("SNOWFLAKE", "IFF(a, b, c)"), entry("DUCKDB", "IF(a, b, c)")]})
    assert expression_text(expression) == "SNOWFLAKE: IFF(a, b, c); DUCKDB: IF(a, b, c)"


# ── slayer/sql/generator.py ───────────────────────────────────────────────

@pytest.mark.parametrize("raw", [False, True], ids=["typed", "raw-dict"])
def test_an_over_limit_name_in_a_dialect_entry_passes_through_unfitted(raw: bool) -> None:
    long_field = {"name": "wide", "expression": native("POSTGRES", f"{LONG} + 1")}
    plain = SlayerDataset.model_validate({"name": "orders", "source": "orders", "data_source": "pg",
                                          "fields": [{"name": "id"}], "primary_key": ['id']})
    fields = [*plain.fields, long_field if raw else DatasetField.model_validate(long_field)]
    bundle = ResolvedSourceBundle.model_construct(
        dialect="postgres", population=plain.model_copy(update={"fields": fields}), referenced_datasets=[],
        stage_source_datasets={})
    assert LONG in _user_authored_exemptions(bundle=bundle, dialect="postgres")
