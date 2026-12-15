"""The tightened validity rules: an alias root in every dialect, vendor syntax in portable ``sql``.

Spec: models/semantic-model-documents › The native validity check agrees with upstream's validator;
Portable SQL SLayer writes is valid OSSIE_SQL_2026.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig
from slayer.osi.exporter import export_osi
from tests._dev2243_fixtures import DS, STORAGES, dataset, document_text, error, field, make_storage, place_document
from tests._dev2394_fixtures import dated_engine, mcp_reply, orders_metrics, orders_with_field, stored_text, validity_errors
from tests.test_dev2394_portable_writer import ORDERS_DOC, doc_field, standalone_orders

ALIAS = "expected an expression, found an alias"
PORTABLE_FIELD = "[SQL] Field 'orders.revenue' in model 'm' (OSSIE_SQL_2026): "
#: Each newly refused portable construct and the words its error names it by.
VENDOR_SYNTAX = [
    ("amount::int", "::"),
    ("tags[1]", "[...]"),
    ("ARRAY[1, 2]", "[...]"),
    ("{'a': 1}", "{...}"),
    (":start_date", "parameter"),
    ("@start_date", "parameter"),
    ("?", "parameter"),
    ("name LIKE 'a!%' ESCAPE '!'", "ESCAPE"),
    ("*", "*"),
    ("orders.*", "*"),
]
VENDOR_IDS = ["double-colon", "subscript", "array-brackets", "braces", "named-parameter", "at-parameter",
              "question-mark", "like-escape", "star", "qualified-star"]
CAST_HINT = "CAST(x AS type)"
INT_FIELD_DOC = document_text(datasets=[dataset("orders", primary_key=["order_id"], fields=[
    field("order_id"), field("amount", datatype="Float"), field("amount_int", "amount::int", datatype="Integer")])])
AMOUNT_INTS = {"O1": 100, "O2": 200, "O3": 50}
QUERY_FIELD_DOC = document_text(datasets=[dataset("orders", primary_key=["order_id"], fields=[
    field("order_id"), field("amount", datatype="Float"),
    field("above_average", "amount > (SELECT AVG(amount) FROM orders)", datatype="Boolean")])])
SUBQUERY = "contains a subquery"


def sql_errors(errors: list[str]) -> list[str]:
    return [e for e in errors if e.startswith("[SQL]")]


def entry(dialect: str, expression: str) -> dict[str, Any]:
    """An expression object whose only definition is one dialect entry."""
    return {"nonportable_dialects": [{"dialect": dialect, "expression": expression}]}


# --------------------------------------------------------------------------- #
# An alias root is refused in every dialect
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("dialect", "expression"), [
    ("SNOWFLAKE", "amount AS total"),
    ("POSTGRES", "price quantity"),
], ids=["explicit", "juxtaposition"])
def test_an_alias_root_is_refused_in_a_vendor_dialect(dialect: str, expression: str) -> None:
    """Spec scenario: An alias root is refused in a vendor dialect."""
    errors = validity_errors(orders_with_field(entry(dialect, expression)))
    assert len(errors) == 1, errors
    assert errors[0].startswith(f"[SQL] Field 'orders.revenue' in model 'm' ({dialect}): "), errors
    assert ALIAS in errors[0]


def test_a_cast_in_a_vendor_dialect_is_no_alias() -> None:
    """Spec scenario: An alias root is refused in a vendor dialect (its valid half)."""
    assert validity_errors(orders_with_field(entry("SNOWFLAKE", "CAST(amount AS NUMBER)"))) == []


# --------------------------------------------------------------------------- #
# Vendor syntax in portable sql
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("expression", "construct"), VENDOR_SYNTAX, ids=VENDOR_IDS)
def test_vendor_syntax_in_portable_sql_is_refused(expression: str, construct: str) -> None:
    """Spec scenario: Vendor syntax in portable sql is refused."""
    errors = sql_errors(validity_errors(orders_with_field(expression)))
    assert len(errors) == 1, errors
    assert errors[0].startswith(PORTABLE_FIELD), errors
    assert construct in errors[0][len(PORTABLE_FIELD):], errors


def test_the_double_colon_error_says_to_write_cast() -> None:
    """Spec scenario: Vendor syntax in portable sql is refused (the ``::`` hint)."""
    errors = sql_errors(validity_errors(orders_with_field("amount::int")))
    assert len(errors) == 1, errors
    assert CAST_HINT in errors[0]


@pytest.mark.parametrize("expression", ["CAST(amount AS INT)", "ARRAY(1, 2)"])
def test_the_portable_spelling_stays_valid_in_a_field(expression: str) -> None:
    """Spec scenario: Vendor syntax in portable sql is refused (its valid half)."""
    assert validity_errors(orders_with_field(expression)) == []


def test_a_star_as_a_call_argument_stays_valid() -> None:
    """Spec scenario: Vendor syntax in portable sql is refused (``COUNT(*)``, in a metric: an aggregate is no field)."""
    assert validity_errors(orders_metrics(order_count="COUNT(*)")) == []
    assert sql_errors(validity_errors(orders_with_field("COUNT(*)"))) == []


def test_vendor_syntax_in_an_unsuperseded_portable_entry_is_refused() -> None:
    errors = sql_errors(validity_errors(orders_with_field(entry("OSSIE_SQL_2026", "amount::int"))))
    assert len(errors) == 1, errors
    assert CAST_HINT in errors[0]


def test_vendor_syntax_in_a_superseded_portable_entry_is_not_checked() -> None:
    doc = orders_with_field({"sql": "total_cents", **entry("OSSIE_SQL_2026", "amount::int")})
    assert validity_errors(doc) == []


def test_the_same_vendor_syntax_in_a_dialect_entry_is_accepted() -> None:
    """Spec scenario: The same vendor syntax in a dialect entry is accepted."""
    assert validity_errors(orders_with_field(entry("POSTGRES", "amount::int"))) == []


# --------------------------------------------------------------------------- #
# At save as at load
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_saving_a_document_with_vendor_syntax_is_refused(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    with pytest.raises(error("OssieDocumentInvalidError")) as info:
        await storage.save_semantic_model_text(data_source=DS, name="sales", text=INT_FIELD_DOC)
    assert "amount_int" in str(info.value)
    assert CAST_HINT in str(info.value)
    assert await storage.list_semantic_models(DS) == []


async def test_a_hand_placed_document_with_vendor_syntax_is_unloadable(tmp_path: Path) -> None:
    path = place_document(tmp_path, INT_FIELD_DOC, name="sales")
    storage = make_storage("yaml", tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    loaded, errs = await storage.load_datasets(data_source=DS)
    assert "orders" not in {d.name for d in loaded}
    causes = {e.name: e.cause_text for e in errs if e.kind == "semantic_model"}
    assert "amount_int" in causes["sales"], causes
    assert CAST_HINT in causes["sales"], causes
    assert path.read_text(encoding="utf-8") == INT_FIELD_DOC


@pytest.mark.parametrize("kind", STORAGES)
async def test_saving_a_document_with_a_query_is_refused(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    with pytest.raises(error("OssieDocumentInvalidError")) as info:
        await storage.save_semantic_model_text(data_source=DS, name="sales", text=QUERY_FIELD_DOC)
    assert "above_average" in str(info.value)
    assert SUBQUERY in str(info.value)
    assert await storage.list_semantic_models(DS) == []


async def test_a_hand_placed_document_with_a_query_is_unloadable(tmp_path: Path) -> None:
    path = place_document(tmp_path, QUERY_FIELD_DOC, name="sales")
    storage = make_storage("yaml", tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    loaded, errs = await storage.load_datasets(data_source=DS)
    assert "orders" not in {d.name for d in loaded}
    causes = {e.name: e.cause_text for e in errs if e.kind == "semantic_model"}
    assert "above_average" in causes["sales"], causes
    assert SUBQUERY in causes["sales"], causes
    assert path.read_text(encoding="utf-8") == QUERY_FIELD_DOC


# --------------------------------------------------------------------------- #
# SLayer never writes a newly refused construct as portable sql
# --------------------------------------------------------------------------- #
async def test_a_double_colon_field_saved_into_a_document_is_not_written_as_portable_sql() -> None:
    async with dated_engine(documents=(ORDERS_DOC,)) as engine:
        reply = await mcp_reply(engine.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                                fields=[{"name": "amount_int", "expression": "amount::int", "datatype": "INT"}])
        text = await stored_text(engine)
        resp = await engine.execute({"population": "orders", "dimensions": ["orders.order_id", "orders.amount_int"]})
    assert "Error" not in reply, reply
    assert doc_field(text, "amount_int")["expression"] == {"sql": "CAST(amount AS int)"}
    assert validity_errors(yaml.safe_load(text)) == []
    assert {r["orders.order_id"]: int(r["orders.amount_int"]) for r in resp.data} == AMOUNT_INTS


async def test_a_double_colon_field_exports_as_a_portable_cast(tmp_path: Path) -> None:
    model = standalone_orders(fields=[DatasetField(name="amount_int", expression="amount::int",
                                                   datatype=DataType.INTEGER)])
    async with dated_engine(base=tmp_path) as engine:
        await getattr(engine.storage, "_save_dataset_impl")(model)
        exported = await export_osi(engine=engine, datasource=DS)
    expression = doc_field(exported.text, "amount_int")["expression"]
    assert expression == {"sql": "CAST(amount AS int)"}
    assert validity_errors(exported.document) == []


async def test_a_subscript_field_is_not_exported_as_portable_sql(tmp_path: Path) -> None:
    model = standalone_orders(fields=[DatasetField(name="first_tag", expression="tags[1]", datatype=DataType.STRING)])
    async with dated_engine(base=tmp_path) as engine:
        await getattr(engine.storage, "_save_dataset_impl")(model)
        exported = await export_osi(engine=engine, datasource=DS)
    expression = doc_field(exported.text, "first_tag")["expression"]
    assert "sql" not in expression
    assert [e["dialect"] for e in expression["nonportable_dialects"]] == ["DUCKDB"]
    assert validity_errors(exported.document) == []
