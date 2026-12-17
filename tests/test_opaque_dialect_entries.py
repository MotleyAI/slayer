"""Spec: models/semantic-model-documents (the candidate order, the opaque ``OSSIE_SQL_2026`` entry, non-portable
qualifiers, not-evaluable vendor metrics) and models/field-expressions (which form runs; an ``OSSIE_SQL_2026`` entry
is never portable)."""

from __future__ import annotations

import contextlib
import copy
import os
import tempfile
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.errors import FieldExpressionError, SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject, portable_text
from slayer.core.models import DatasetMetric
from slayer.core.portable_sql import portable_entity_expression, portable_expression
from slayer.core.semantic_model import ModelScopedMetric
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.storage.base import StorageBackend
from slayer.storage.model_metric_rules import metric_references, visible_model_metrics
from tests._dev2175_fixtures import assert_refused, by_id, datasource, dumped_field, engine_with, fld, orders_doc, seed
from tests._dev2175_fixtures import dataset as slayer_dataset
from tests._dev2175_fixtures import entry as dialect_entry
from tests._dev2243_fixtures import (
    DS, SALES, dataset, document_engine, document_text, error, field, importer_module, make_storage,
    semantic_model_module, store_document,
)
from tests._dev2394_fixtures import orders_with_field, renamed_model
from tests._engine_helpers import owned_query_engine
from tests._osi_export_helpers import dataset as exported_dataset
from tests._osi_export_helpers import export_datasets, make_env
from tests._osi_export_helpers import field as exported_field
from tests._ossie_gate import corpus_root
from tests._stored_format_fixtures import store_with_datasource

BACKENDS = ("sqlite", "duckdb")
OSSIE = "OSSIE_SQL_2026"
HARVESTED = corpus_root() / "harvested"
#: Upstream's dataset metric ``orders.total`` read through a DATABRICKS entry: a declared dataset, and a misspelling.
OTHER_DATASET = HARVESTED / "c5158d8027e8.yaml"
UNKNOWN_NAME = HARVESTED / "84cb40a0fc81.yaml"


def only(dialect: str, text: str) -> dict[str, Any]:
    """An expression object whose only form is one dialect entry."""
    return {"nonportable_dialects": [dialect_entry(dialect, text)]}


def amounts_doc(*, n: dict[str, Any] | None = None, metrics: list[dict[str, Any]] | None = None) -> str:
    """Document ``sales``: dataset ``orders`` over the seeded ``orders(id, amount)`` with field ``n`` and ``metrics``."""
    fields = [field("id", datatype="Integer"), field("amount", datatype="Integer")]
    if n is not None:
        fields.append({"name": "n", "expression": n, "datatype": "Float"})
    extra: dict[str, Any] = {"metrics": metrics} if metrics is not None else {}
    return document_text(datasets=[dataset("orders", primary_key=["id"], fields=fields, **extra)])


@contextlib.asynccontextmanager
async def doc_engine(*, dialect: str, text: str, kind: str = "yaml") -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the seeded ``orders`` (amounts 10, 20, 5) with ``text`` stored in datasource ``shop``."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, f"shop.{dialect}")
        seed(db_path, dialect=dialect)
        storage = make_storage(kind, Path(tmp))
        async with owned_query_engine(storage=storage, datasources=[datasource(dialect=dialect, db_path=db_path)]) as eng:
            await store_document(storage, text)
            yield eng


async def resave_unchanged(storage: StorageBackend) -> None:
    stored = await storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    await storage.save_dataset(stored)


def validity_errors(doc: dict[str, Any]) -> list[str]:
    return semantic_model_module().ossie_validity_errors(doc)


async def import_file(tmp: Path, *, text: str) -> Any:
    """Import ``text`` into datasource ``shop`` of a fresh YAML store whose database is never reached."""
    storage = await store_with_datasource("yaml", tmp)
    path = tmp / "in" / "doc.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return await importer_module().import_osi(storage=storage, path=path, data_source=DS)


def warnings_naming(result: Any, *names: str) -> list[Any]:
    """Report entries other than ``not_evaluable`` naming every one of ``names``."""
    return [e for e in result.entries if e.kind != "not_evaluable"
            and all(n in f"{e.entity or ''} {e.message}" for n in names)]


# --------------------------------------------------------------------------- #
# The candidate order: sql, ANSI_SQL, then any readable dialect entry
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", BACKENDS)
async def test_an_ossie_sql_2026_entry_runs_as_a_readable_dialect_entry(dialect: str) -> None:
    """Spec scenario: An OSSIE_SQL_2026 entry runs as a readable dialect entry."""
    text = amounts_doc(n=only(OSSIE, "amount / 4"))
    async with doc_engine(dialect=dialect, text=text) as engine:
        assert await by_id(engine, field="n") == pytest.approx([2.5, 5.0, 1.25])
        await resave_unchanged(engine.storage)
        assert await engine.storage.get_semantic_model_text("sales", data_source=DS) == text


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_an_ansi_sql_entry_is_tried_before_an_ossie_sql_2026_entry(dialect: str) -> None:
    """Spec scenario: An ANSI_SQL entry is tried before an OSSIE_SQL_2026 entry."""
    n = {"nonportable_dialects": [dialect_entry(OSSIE, "amount * 2"), dialect_entry("ANSI_SQL", "amount * 3")]}
    async with doc_engine(dialect=dialect, text=amounts_doc(n=n)) as engine:
        assert await by_id(engine, field="n") == pytest.approx([30, 60, 15])


@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_dataset_metric_tries_ansi_sql_before_an_ossie_sql_2026_entry(dialect: str) -> None:
    pick = {"name": "pick", "expression": {"nonportable_dialects": [
        dialect_entry(OSSIE, "SUM(amount) * 2"), dialect_entry("ANSI_SQL", "SUM(amount) * 3")]}}
    async with doc_engine(dialect=dialect, text=amounts_doc(metrics=[pick])) as engine:
        resp = await engine.execute({"population": "orders", "metrics": ["orders.pick"]})
        assert float(resp.data[0]["orders.pick"]) == pytest.approx(105)


async def test_an_ossie_sql_2026_entry_has_no_priority_over_an_earlier_vendor_entry() -> None:
    """An ``OSSIE_SQL_2026`` entry is a candidate of the last step, in document order."""
    n = {"nonportable_dialects": [dialect_entry("SNOWFLAKE", "amount * 5"), dialect_entry(OSSIE, "amount * 2")]}
    async with doc_engine(dialect="duckdb", text=amounts_doc(n=n)) as engine:
        assert await by_id(engine, field="n") == pytest.approx([50, 100, 25])


async def test_model_metric_rules_read_only_the_runnable_text() -> None:
    """A non-portable entry the metric does not run never fails its reference checks."""
    gross = {"name": "gross", "expression": {"nonportable_dialects": [
        dialect_entry("ANSI_SQL", "SUM(orders.amount)"), dialect_entry("SNOWFLAKE", "SUM(orders.missing)")]}}
    doc = yaml.safe_load(SALES)
    doc["metrics"].append(gross)
    text = yaml.safe_dump(doc, sort_keys=False)
    async with document_engine(documents=(text,)) as engine:
        _, failures = await engine.storage.load_datasets(data_source=DS)
        assert failures == []
        assert {m.name for m in await engine.storage.list_model_scoped_metrics(DS)} >= {"gross"}
        resp = await engine.execute({"metrics": ["gross"]})
        assert float(resp.data[0]["gross"]) == pytest.approx(650.0)


async def test_saving_a_model_metric_with_an_unrunnable_vendor_entry_is_accepted() -> None:
    gross = {"name": "gross", "expression": {"nonportable_dialects": [
        dialect_entry("ANSI_SQL", "SUM(orders.amount)"), dialect_entry("SNOWFLAKE", "SUM(nope.amount)")]}}
    async with document_engine() as engine:
        await engine.storage.edit_semantic_model("sales", data_source=DS, metrics=[gross])
        resp = await engine.execute({"metrics": ["gross"]})
        assert float(resp.data[0]["gross"]) == pytest.approx(650.0)


async def test_a_field_only_an_unrun_vendor_entry_reads_may_be_removed() -> None:
    """The dependents guard reads only the text a model-scoped metric runs."""
    gross = {"name": "gross", "expression": {"nonportable_dialects": [
        dialect_entry("ANSI_SQL", "SUM(orders.amount)"), dialect_entry("SNOWFLAKE", "MAX(customers.region)")]}}
    doc = yaml.safe_load(SALES)
    doc["metrics"].append(gross)
    async with document_engine(documents=(yaml.safe_dump(doc, sort_keys=False),)) as engine:
        customers = await engine.storage.get_dataset("customers", data_source=DS)
        assert customers is not None
        await engine.storage.save_dataset(customers.model_copy(
            update={"fields": [f for f in customers.fields if f.name != "region"]}))
        resp = await engine.execute({"metrics": ["gross"]})
        assert float(resp.data[0]["gross"]) == pytest.approx(650.0)


def test_a_model_metric_references_only_what_its_runnable_text_reads() -> None:
    gross = ModelScopedMetric(name="gross", semantic_model="sales", data_source=DS, expression=ExpressionObject(
        nonportable_dialects=[DialectEntry(dialect="ANSI_SQL", expression="SUM(orders.amount)"),
                              DialectEntry(dialect="SNOWFLAKE", expression="MAX(customers.region)")]))
    assert metric_references(gross.expression) == ({"orders"}, set())
    assert [m.name for m in visible_model_metrics([gross], hidden_datasets={"customers"})] == ["gross"]


# --------------------------------------------------------------------------- #
# The validity check: opaque entries and non-portable qualifiers
# --------------------------------------------------------------------------- #
def _opaque_metric_doc() -> dict[str, Any]:
    doc = renamed_model()
    doc["datasets"][0]["metrics"] = [{"name": "revenue_total", "expression": only(OSSIE, "AGG(total_usd)")}]
    return doc


OPAQUE_DOCS = [pytest.param(orders_with_field(only(OSSIE, "a::int")), id="field"),
               pytest.param(_opaque_metric_doc(), id="dataset-metric")]


@pytest.mark.parametrize("doc", OPAQUE_DOCS)
def test_an_ossie_sql_2026_entry_is_opaque_to_the_portable_rules(doc: dict[str, Any]) -> None:
    """Spec scenario: An OSSIE_SQL_2026 entry is opaque to the portable rules."""
    assert validity_errors(doc) == []


@pytest.mark.parametrize("doc", OPAQUE_DOCS)
async def test_an_opaque_entry_is_reported_unchecked(tmp_path: Path, doc: dict[str, Any]) -> None:
    """Spec scenario: An OSSIE_SQL_2026 entry is opaque to the portable rules (its warning)."""
    result = await import_file(tmp_path, text=yaml.safe_dump(doc, sort_keys=False))
    assert result.refused == []
    assert result.stored == ["m"]
    assert warnings_naming(result, OSSIE), result.render_report()


@pytest.mark.parametrize(("path", "qualifier"), [(OTHER_DATASET, "customers"), (UNKNOWN_NAME, "custmers")],
                         ids=["declared-dataset", "unknown-name"])
def test_a_vendor_metric_qualifier_is_not_an_error(path: Path, qualifier: str) -> None:
    """Spec scenario: A vendor metric qualifier is a warning (the document is valid)."""
    assert validity_errors(yaml.safe_load(path.read_text(encoding="utf-8"))) == []


@pytest.mark.parametrize(("path", "qualifier"), [(OTHER_DATASET, "customers"), (UNKNOWN_NAME, "custmers")],
                         ids=["declared-dataset", "unknown-name"])
async def test_a_vendor_metric_qualifier_is_reported_as_a_warning(tmp_path: Path, path: Path, qualifier: str) -> None:
    """Spec scenario: A vendor metric qualifier is a warning (naming the metric and the qualifier)."""
    result = await import_file(tmp_path, text=path.read_text(encoding="utf-8"))
    assert result.refused == []
    assert warnings_naming(result, "total", qualifier), result.render_report()


@pytest.mark.parametrize(("path", "qualifier"), [(OTHER_DATASET, "customers"), (UNKNOWN_NAME, "custmers")],
                         ids=["declared-dataset", "unknown-name"])
def test_the_same_qualifier_in_portable_sql_is_an_error(path: Path, qualifier: str) -> None:
    """Spec scenario: A vendor metric qualifier is a warning (the top-level ``sql`` half)."""
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    total = doc["datasets"][0]["metrics"][0]
    total["expression"] = {"sql": total["expression"]["nonportable_dialects"][0]["expression"]}
    errors = validity_errors(doc)
    assert any("orders.total" in e and qualifier in e for e in errors), errors


@pytest.mark.parametrize("text", ["SUM(amount.cents)", "SUM(source.address.zip)"], ids=["declared-field", "source-path"])
def test_a_vendor_metric_may_read_a_nested_column_through_a_field_or_source(text: str) -> None:
    doc = copy.deepcopy(yaml.safe_load(OTHER_DATASET.read_text(encoding="utf-8")))
    doc["datasets"][0]["metrics"][0]["expression"] = only("DATABRICKS", text)
    assert validity_errors(doc) == []


# --------------------------------------------------------------------------- #
# A vendor metric naming another dataset loads not evaluable
# --------------------------------------------------------------------------- #
async def test_a_vendor_metric_naming_another_dataset_loads_not_evaluable(tmp_path: Path) -> None:
    """Spec scenario: A vendor metric naming another dataset loads not evaluable."""
    text = OTHER_DATASET.read_text(encoding="utf-8")
    storage = await store_with_datasource("yaml", tmp_path)
    async with owned_query_engine(storage=storage) as engine:
        result = await importer_module().import_osi(storage=storage, path=OTHER_DATASET, data_source=DS)
        assert result.refused == []
        assert result.stored == ["m"]
        assert [e for e in result.entries if e.kind == "not_evaluable" and "total" in f"{e.entity} {e.message}"]
        assert await storage.get_semantic_model_text("m", DS) == text
        _, failures = await storage.load_datasets(data_source=DS)
        assert failures == []
        for name in await storage.list_datasets(data_source=DS):
            loaded = await storage.get_dataset(name, data_source=DS)
            assert loaded is not None
            await storage.save_dataset(loaded)
        assert await storage.get_semantic_model_text("m", DS) == text
        assert (await export_osi(engine=engine, datasource=DS)).text == text
        with pytest.raises(error("UnevaluableEntityError")) as info:
            await engine.execute({"population": "orders", "metrics": ["orders.total"]}, dry_run=True)
        assert "total" in str(info.value)


# --------------------------------------------------------------------------- #
# models/field-expressions: an OSSIE_SQL_2026 entry no longer stands in for sql
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", BACKENDS)
async def test_a_documents_ossie_only_field_runs_by_translation(dialect: str) -> None:
    """Spec scenario: An Ossie dialect entry stands in for sql (the stored document)."""
    async with doc_engine(dialect=dialect, text=amounts_doc(n=only(OSSIE, "amount * 2"))) as engine:
        assert await by_id(engine, field="n") == [20, 40, 10]


async def test_saving_an_ossie_only_field_through_the_dataset_tools_is_refused() -> None:
    """Spec scenario: An Ossie dialect entry stands in for sql (the dataset tools)."""
    async with engine_with(dialect="duckdb") as (engine, storage, _):
        refused = slayer_dataset(orders_doc(fld("amount"), fld("n", only(OSSIE, "amount * 2"))))
        with pytest.raises(SlayerError) as caught:
            await engine.save_dataset(refused)
        assert await storage.get_dataset("orders", data_source=DS) is None
    assert_refused(caught.value, "'n'", OSSIE, "`sql`")


def test_an_ossie_sql_2026_entry_is_never_the_portable_form() -> None:
    assert portable_text(ExpressionObject(nonportable_dialects=[DialectEntry(dialect=OSSIE, expression="amount")])) \
        is None


def test_a_metric_whose_only_form_is_an_ossie_entry_has_no_portable_sql() -> None:
    """Spec: A metric is defined by one expression (an OSSIE_SQL_2026 entry is never evaluated as its sql)."""
    expression = ExpressionObject(nonportable_dialects=[DialectEntry(dialect=OSSIE, expression="SUM(amount)")])
    with pytest.raises(ValueError) as info:
        DatasetMetric(name="p", expression=expression)
    assert_refused(info.value, "'p'", OSSIE, kind=FieldExpressionError)


def test_a_metrics_evaluated_text_is_its_sql_never_its_ossie_entry() -> None:
    metric = DatasetMetric(name="p", expression=ExpressionObject(sql="SUM(amount)", nonportable_dialects=[
        DialectEntry(dialect=OSSIE, expression="SUM(amount) * 2")]))
    assert metric.text == "SUM(amount)"


INTERVAL_ENTRY = "ordered_at + INTERVAL '1 day'"


def test_the_canonical_writer_never_respells_an_ossie_entry() -> None:
    written = portable_expression(ExpressionObject(sql="amount", nonportable_dialects=[
        DialectEntry(dialect=OSSIE, expression=INTERVAL_ENTRY)]))
    assert isinstance(written, ExpressionObject)
    assert [e.expression for e in written.nonportable_dialects or []] == [INTERVAL_ENTRY]
    mapping = portable_entity_expression({"sql": "amount", "nonportable_dialects": [
        {"dialect": OSSIE, "expression": INTERVAL_ENTRY}]})
    assert mapping["nonportable_dialects"] == [{"dialect": OSSIE, "expression": INTERVAL_ENTRY}]


async def test_a_dataset_tools_save_keeps_an_ossie_entry_as_written() -> None:
    n = {"sql": "amount * 2", "nonportable_dialects": [dialect_entry(OSSIE, INTERVAL_ENTRY)]}
    async with engine_with(dialect="duckdb", docs=[orders_doc(fld("amount"), fld("n", n))]) as (_, storage, _):
        stored = await storage.get_dataset("orders", data_source=DS)
        assert stored is not None
        assert dumped_field(stored, "n")["expression"]["nonportable_dialects"] == [dialect_entry(OSSIE, INTERVAL_ENTRY)]


async def test_a_rendered_export_keeps_an_ossie_entry(tmp_path: Path) -> None:
    """A dataset exported by the rules (a row filter) keeps its field's OSSIE_SQL_2026 entry."""
    env = await make_env(tmp_path)
    n = {"sql": "amount * 2", "nonportable_dialects": [dialect_entry(OSSIE, "amount * 3"),
                                                       dialect_entry("SNOWFLAKE", "amount * 4")]}
    orders = slayer_dataset({"name": "orders", "data_source": env.datasource, "source": "orders",
                             "filters": ["amount > 0"], "fields": [
                                 {"name": "o_orderkey", "datatype": "Integer"},
                                 {"name": "amount", "datatype": "Float"}, {"name": "n", "datatype": "Float",
                                                                           "expression": n}], "primary_key": ['o_orderkey']})
    result = await export_datasets(env, orders)
    exported = exported_field(exported_dataset(result.document, "orders"), "n")
    assert exported is not None
    assert dialect_entry(OSSIE, "amount * 3") in exported["expression"]["nonportable_dialects"]
