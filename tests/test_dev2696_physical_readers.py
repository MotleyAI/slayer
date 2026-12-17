"""A quoted non-regular source column is a physical reader; a field that cannot be resolved fails only its readers.

Spec: models/field-expressions › A physical reader is a bare source column without a filter; A field that cannot be
resolved fails only its readers. Data: ``tests/_dev2696_fixtures.py``.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import (
    DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset, is_base_field_sql, physical_column_sql,
)
from slayer.engine.definitions import running_field
from slayer.live_schema.schema_drift import (
    LiveTable, _CascadeState, _diff_sql_table_columns, _first_dropped_sql_field_ref,
)
from tests._dev1737_fixtures import seed_backend
from tests._dev2243_fixtures import DS, dataset, document_text, field, make_storage, place_document, relationship
from tests._dev2277_fixtures import SEED_TABLES
from tests._dev2696_fixtures import BACKENDS, names_engine, ordered_rows, rows
from tests._engine_helpers import owned_query_engine


def _num(value: Any) -> float:
    return float(value)


def _table(name: str, *fields: DatasetField, relationships: list[DatasetRelationship] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, source="my_orders", data_source=DS, primary_key=["order_id"],
                         fields=[DatasetField(name="order_id"), *fields],
                         relationships=relationships or [])


QUOTED_READERS = [
    DatasetField(name="total", expression='"Order Total"', datatype=DataType.FLOAT),
    DatasetField(name="first", expression='"1st"', datatype=DataType.INTEGER),
    DatasetField(name="xy", expression='"x.y"', datatype=DataType.FLOAT),
]


# --------------------------------------------------------------------------- #
# Quoted non-regular columns are physical readers
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("sql", "column"), [
    ('"Order Total"', "Order Total"), ('"1st"', "1st"), ('"x.y"', "x.y"), ('"say ""hi"""', 'say "hi"'),
    ('"Größe"', "Größe"), ('"select"', "select"), ("год", "год"),
])
def test_a_quoted_column_is_a_physical_reader(sql: str, column: str) -> None:
    assert is_base_field_sql(sql)
    assert physical_column_sql(sql=sql, name="f") == column
    reader = DatasetField(name="f", expression=sql)
    assert reader.is_physical_reader
    assert reader.physical_name == column


@pytest.mark.parametrize("sql", ['"Order Total" + 1', '"x.y" * "1st"', "orders.amount", '"a"."b"'])
def test_an_expression_over_quoted_columns_is_not_a_physical_reader(sql: str) -> None:
    assert not is_base_field_sql(sql)
    assert not DatasetField(name="f", expression=sql).is_base


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_quoted_non_regular_column_is_a_base_field(backend: str) -> None:
    """Spec scenario: A quoted non-regular column is a base field."""
    async with names_engine(backend) as eng:
        await eng.save_dataset(_table("t", *QUOTED_READERS))
        response = await eng.execute({"metrics": [{"metric": "sum(t.total)", "alias": "s"},
                                                  {"metric": "max(t.first)", "alias": "f"},
                                                  {"metric": "min(t.xy)", "alias": "x"}]})
    assert ordered_rows(response) == [(650.0, 3.0, -1.0)]
    assert all(f.is_physical_reader for f in QUOTED_READERS)


def test_drift_checks_each_quoted_column_by_its_exact_name() -> None:
    model = _table("t", *QUOTED_READERS)
    present = {"order_id": DataType.STRING, "Order Total": DataType.FLOAT, "1st": DataType.INTEGER,
               "x.y": DataType.FLOAT}
    assert _diff_sql_table_columns(dataset=model, live_table=LiveTable(columns=present))[0] == []
    without_dot = {k: v for k, v in present.items() if k != "x.y"}
    assert _diff_sql_table_columns(dataset=model, live_table=LiveTable(columns=without_dot))[0] == ["xy"]
    renamed = {**without_dot, "x_y": DataType.FLOAT}
    assert _diff_sql_table_columns(dataset=model, live_table=LiveTable(columns=renamed))[0] == ["xy"]


@pytest.mark.parametrize(("dropped", "column"), [("rate", "tax.rate"), ("total", "Order Total")])
def test_drift_reads_a_quoted_column_in_a_field_expression(dropped: str, column: str) -> None:
    gross = DatasetField(name="gross", expression='"Order Total" * (1 + "tax.rate")', datatype=DataType.FLOAT)
    model = _table("t", DatasetField(name="total", expression='"Order Total"', datatype=DataType.FLOAT),
                   DatasetField(name="rate", expression='"tax.rate"', datatype=DataType.FLOAT), gross)
    state = _CascadeState(datasets_by_name={"t": model}, edit_entries={}, whole_entries={},
                          dropped_cols={"t": {dropped}}, dropped_metrics={}, dropped_relationships={},
                          pk_per_dataset={})
    assert _first_dropped_sql_field_ref(col=model.fields[-1], dataset=model, state=state) == (model, column)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_relationship_keyed_on_a_quoted_column(backend: str) -> None:
    """Spec scenario: A relationship keyed on a quoted column."""
    keyed = _table("keyed", DatasetField(name="Customer Id", expression='"Customer Id"'),
                   DatasetField(name="amount", datatype=DataType.FLOAT),
                   relationships=[DatasetRelationship(to="customers", from_columns=["Customer Id"],
                                                      to_columns=["Customer Id"])])
    async with names_engine(backend) as eng:
        await eng.save_dataset(keyed)
        response = await eng.execute({"population": "keyed", "dimensions": ["customers.region"],
                                      "metrics": [{"metric": "sum(keyed.amount)", "alias": "s"}]})
        sql = (await eng.execute({"population": "keyed", "dimensions": ["customers.region"],
                                  "metrics": [{"metric": "sum(keyed.amount)", "alias": "s"}]}, dry_run=True)).sql
    assert rows(response) == [("EAST", 350.0), ("WEST", 300.0)]
    assert sql is not None
    assert '"Customer Id"' in sql


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_expression_over_quoted_columns(backend: str) -> None:
    """Spec scenario: An expression over quoted columns."""
    gross = DatasetField(name="gross", expression='"Order Total" * (1 + "tax.rate")', filter='"1st" > 0',
                         datatype=DataType.FLOAT)
    async with names_engine(backend) as eng:
        await eng.save_dataset(_table("g", gross))
        response = await eng.execute({"metrics": [{"metric": "sum(g.gross)", "alias": "s"}]})
    # O1 100 * 1.1 + O2 200 * 1.2 + O4 300 * 1.5; O3 has "1st" = 0.
    assert [round(_num(r["s"]), 6) for r in response.data] == [800.0]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dataset_filter_over_a_quoted_column(backend: str) -> None:
    filtered = _table("f", DatasetField(name="amount", datatype=DataType.FLOAT)).model_copy(
        update={"filters": ['"x.y" > 0 AND "say ""hi""" IS NOT NULL']})
    async with names_engine(backend) as eng:
        await eng.save_dataset(filtered)
        response = await eng.execute({"metrics": [{"metric": "sum(f.amount)", "alias": "s"}]})
    assert [_num(r["s"]) for r in response.data] == [400.0]


def _dialect_total() -> DatasetField:
    return DatasetField(name="total", datatype=DataType.FLOAT, expression=ExpressionObject(
        nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression='"Order Total"')]))


def test_a_dialect_entry_reading_a_quoted_column() -> None:
    """Spec scenario: A dialect entry reading a quoted column."""
    running = running_field(_dialect_total(), ds_type="duckdb")
    assert running.is_physical_reader
    assert running.physical_name == "Order Total"


async def test_a_dialect_entry_reader_keys_a_relationship_on_duckdb() -> None:
    keyed = _table("dk", DatasetField(name="cid", datatype=DataType.STRING, expression=ExpressionObject(
        nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression='"Customer Id"')])), _dialect_total(),
        relationships=[DatasetRelationship(to="customers", from_columns=["cid"], to_columns=["Customer Id"])])
    async with names_engine("duckdb") as eng:
        await eng.save_dataset(keyed)
        response = await eng.execute({"population": "dk", "dimensions": ["customers.region"],
                                      "metrics": [{"metric": "sum(dk.total)", "alias": "s"}]})
    assert rows(response) == [("EAST", 350.0), ("WEST", 300.0)]


# --------------------------------------------------------------------------- #
# A field that cannot be resolved fails only its readers
# --------------------------------------------------------------------------- #
_ISOLATED = document_text(
    datasets=[dataset("orders", primary_key=["order_id"],
                      fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float"),
                              field("bad", "nosuch_fn(amount)", datatype="Float")]),
              dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")])],
    relationships=[relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                to_columns=["customer_id"])])


async def _isolated_outcomes(backend: str, queries: list[dict[str, Any]]) -> list[Any]:
    with tempfile.TemporaryDirectory() as tmp:
        db = os.path.join(tmp, f"seed.{'duckdb' if backend == 'duckdb' else 'db'}")
        seed_backend(backend, db, SEED_TABLES)
        storage = make_storage("yaml", Path(tmp))
        async with owned_query_engine(storage=storage, datasources=[
                DatasourceConfig(name=DS, type=backend, database=db)]) as eng:
            place_document(Path(tmp), _ISOLATED, name="sales")
            out: list[Any] = []
            for query in queries:
                try:
                    out.append(rows(await eng.execute(query)))
                except Exception as exc:  # noqa: BLE001 — the outcome is what is compared
                    out.append(exc)
            return out


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_sibling_field_still_queries(backend: str) -> None:
    """Spec scenario: A sibling field still queries."""
    ok, bad = await _isolated_outcomes(backend, [{"metrics": [{"metric": "sum(orders.amount)", "alias": "s"}]},
                                                 {"metrics": [{"metric": "sum(orders.bad)", "alias": "s"}]}])
    assert ok == [(650.0,)]
    assert isinstance(bad, SlayerError)
    assert "bad" in str(bad)
    assert "nosuch_fn" in str(bad)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_related_dataset_still_queries(backend: str) -> None:
    """Spec scenario: A related dataset still queries."""
    alone, grouped, through = await _isolated_outcomes(backend, [
        {"dimensions": ["customers.region"]},
        {"dimensions": ["customers.region"], "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}]},
        {"population": "customers", "dimensions": ["customers.region"],
         "metrics": [{"metric": "count(customers.*)", "alias": "n"}]},
    ])
    assert alone == [("EAST",), ("NORTH",), ("WEST",)]
    assert grouped == [("EAST", 350.0), ("WEST", 300.0)]
    assert through == [("EAST", 2.0), ("NORTH", 1.0), ("WEST", 1.0)]


async def test_saving_an_unresolvable_field_is_still_refused() -> None:
    async with names_engine() as eng:
        unresolvable = _table("u", DatasetField(name="bad", expression="nosuch_fn(amount)", datatype=DataType.FLOAT))
        with pytest.raises(SlayerError) as raised:
            await eng.save_dataset(unresolvable)
        assert "nosuch_fn" in str(raised.value)
        assert await eng.storage.get_dataset("u", data_source=DS) is None
