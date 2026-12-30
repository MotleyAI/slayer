"""A name bound by a lambda or list comprehension in Mode-A SQL is not a field reference."""

from __future__ import annotations

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.field_expansion import expand_derived_refs_sync, root_scope_field_ids
from tests._dev2120_fixtures import contractors_dataset, contractors_engine

DATASET = SlayerDataset(name="orders", source="orders", data_source="ds", fields=[
    DatasetField(name="id", datatype=DataType.INTEGER),
    DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING),
], primary_key=['id'])


@pytest.mark.parametrize("sql", [
    "LEN([e FOR e IN tags IF e IS NOT NULL])",
    "LIST_FILTER(tags, e -> e IS NOT NULL)",
])
def test_bound_names_are_not_root_columns(sql: str) -> None:
    tree = sqlglot.parse_one(sql, read="duckdb")
    assert isinstance(tree, Expression)
    root = {c.name for c in tree.find_all(exp.Column) if id(c) in root_scope_field_ids(parsed=tree)}
    assert root == {"tags"}


@pytest.mark.parametrize("sql", [
    "LEN([e FOR e IN tags IF e IS NOT NULL])",
    "LIST_FILTER(tags, e -> e IS NOT NULL)",
])
def test_expansion_qualifies_only_the_list(sql: str) -> None:
    out = expand_derived_refs_sync(sql=sql, dataset=DATASET, alias_path="orders", datasets_by_name={"orders": DATASET},
                                   dialect="duckdb")
    assert out is not None
    assert "orders.tags" in out
    assert "orders.e" not in out


async def test_a_comprehension_field_counts_each_rows_non_null_elements() -> None:
    """Spec: compatibility/sqlglot-releases › A list comprehension's variable is not a field."""
    dataset = contractors_dataset()
    dataset.fields.append(DatasetField.model_validate({"name": "kept", "datatype": DataType.INTEGER, "expression": {
        "nonportable_dialects": [{"dialect": "DUCKDB", "expression": "LEN([e FOR e IN skills IF e IS NOT NULL])"}]}}))
    async with contractors_engine("duckdb", datasets=[dataset]) as engine:
        resp = await engine.execute(SlayerQuery.model_validate(
            {"population": "contractors", "dimensions": ["contractors.name", "contractors.kept"]}))
    assert {r["contractors.name"]: r["contractors.kept"] for r in resp.data} == {
        "Ann": 3, "Bob": 1, "Cid": 0, "Dee": None, "Eve": 1}


def test_a_duckdb_lambda_keeps_its_arrow() -> None:
    """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
    # DuckDB 1.1, the oldest SLayer supports, parses ``e -> …`` but not ``LAMBDA e : …``.
    out = expand_derived_refs_sync(sql="LIST_FILTER(tags, e -> e IS NOT NULL)", dataset=DATASET, alias_path="orders",
                                   datasets_by_name={"orders": DATASET}, dialect="duckdb")
    assert out == "LIST_FILTER(orders.tags, e -> NOT e IS NULL)"


_DUCKDB = tuple(int(part) for part in duckdb.__version__.split(".")[:2])


@pytest.mark.parametrize(("expression", "keyword"), [
    pytest.param("LEN(LIST_FILTER(skills, e -> e IS NOT NULL))", False,
                 marks=pytest.mark.skipif(_DUCKDB >= (2, 0), reason="DuckDB 2 refuses the -> lambda")),
    pytest.param("LEN(LIST_FILTER(skills, LAMBDA e : e IS NOT NULL))", True,
                 marks=pytest.mark.skipif(_DUCKDB < (1, 3), reason="DuckDB before 1.3 has no LAMBDA keyword")),
], ids=["arrow", "keyword"])
async def test_a_lambda_field_runs_on_duckdb(expression: str, keyword: bool) -> None:
    """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
    dataset = contractors_dataset()
    dataset.fields.append(DatasetField.model_validate({"name": "kept", "datatype": DataType.INTEGER, "expression": {
        "nonportable_dialects": [{"dialect": "DUCKDB", "expression": expression}]}}))
    async with contractors_engine("duckdb", datasets=[dataset]) as engine:
        resp = await engine.execute(SlayerQuery.model_validate(
            {"population": "contractors", "dimensions": ["contractors.name", "contractors.kept"]}))
    assert ("LAMBDA" in (resp.sql or "").upper()) is keyword, resp.sql
    assert {r["contractors.name"]: r["contractors.kept"] for r in resp.data} == {
        "Ann": 3, "Bob": 1, "Cid": 0, "Dee": None, "Eve": 1}
