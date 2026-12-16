"""In Mode-A text only ``{identifier}`` is a placeholder; other brace text is literal SQL (spec: queries/variables)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import VariableError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import extract_dataset_variables
from slayer.ir.variables import dataset_placeholder_names
from slayer.sql.dialects import DuckdbDialect, SqliteDialect
from slayer.sql.mode_a_variables import LITERAL_VALUES, bind_mode_a, check_mode_a_placeholders

from tests._dev1737_fixtures import TableSpec
from tests._dev2212_fixtures import BACKENDS, DS, rows, seed_engine, table
from tests._field_builders import native

LITERALS = ['{"a": 1}', "{a,b}", "{1,2,3}", "{}"]
CODES = TableSpec(name="codes", columns=[("code_id", "TEXT"), ("code", "TEXT")], rows=[
    ("K1", '{"a": 1}'), ("K2", "{a,b}"), ("K3", "{1,2,3}"), ("K4", "{}"), ("K5", "{bad-name}"), ("K6", "x")])
NO_VARIABLES = [None, {"other": 1}]
BOTH = ("SQLITE", "DUCKDB")
DIALECTS = {"sqlite": SqliteDialect(), "duckdb": DuckdbDialect()}


def codes(**update: Any) -> SlayerDataset:
    base = SlayerDataset(name="codes", source="codes", data_source=DS, fields=[
        DatasetField(name="code_id", datatype=DataType.STRING),
        DatasetField(name="code", datatype=DataType.STRING)], primary_key=['code_id'])
    return base.model_copy(update=update)


def with_hit(condition: str) -> SlayerDataset:
    """``codes`` with ``hit``: 1 where native ``condition`` holds, else 0."""
    hit = DatasetField(name="hit", datatype=DataType.INTEGER,
                       expression=native(f"CASE WHEN {condition} THEN 1 ELSE 0 END", BOTH))
    return codes(fields=[*codes().fields, hit])


def surface(kind: str, condition: str) -> tuple[SlayerDataset, str]:
    """A ``codes`` whose ``kind`` surface holds ``condition``, and the metric counting the rows it keeps."""
    if kind == "filter":
        return codes(filters=[condition]), "count(codes.*)"
    if kind == "sql":
        return codes(sql_table=None, sql=f"SELECT * FROM codes WHERE {condition}"), "count(codes.*)"
    return with_hit(condition), "sum(codes.hit)"


def _vars(variables: dict | None) -> dict[str, Any]:
    return {} if variables is None else {"variables": variables}


async def _count(backend: str, dataset: SlayerDataset, metric: str, variables: dict | None) -> list[tuple]:
    async with seed_engine(backend, datasets=[dataset], extra_tables=(CODES,)) as eng:
        resp = await eng.execute({"population": "codes", "metrics": [{"metric": metric, "alias": "n"}],
                                  **_vars(variables)})
    return table(resp, "n")


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
@pytest.mark.parametrize("kind", ["filter", "sql", "column"])
@pytest.mark.parametrize("literal", LITERALS)
async def test_brace_text_that_is_no_placeholder_is_literal_sql(backend: str, variables: dict | None, kind: str,
                                                               literal: str) -> None:
    dataset, metric = surface(kind, f"code = '{literal}'")
    assert await _count(backend, dataset, metric, variables) == rows((1,))
    assert extract_dataset_variables(dataset).model_dump() == {"required": [], "optional": []}
    assert dataset_placeholder_names(dataset) == set()


@pytest.mark.parametrize("variables", NO_VARIABLES)
@pytest.mark.parametrize("kind", ["filter", "sql", "column"])
async def test_a_duckdb_struct_literal_is_literal_sql(variables: dict | None, kind: str) -> None:
    dataset, metric = surface(kind, "struct_extract({'a': 1}, 'a') = 1")
    assert await _count("duckdb", dataset, metric, variables) == rows((6,))
    assert dataset_placeholder_names(dataset) == set()


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_malformed_name_is_literal_sql(backend: str) -> None:
    dataset = codes(filters=["code = '{bad-name}'"])
    assert await _count(backend, dataset, "count(codes.*)", {"bad-name": "x"}) == rows((1,))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_doubled_braces_are_literal_braces(backend: str) -> None:
    dataset = codes(sql_table=None, sql="SELECT code_id, '{{tag}}' AS t FROM codes", fields=[
        DatasetField(name="code_id", datatype=DataType.STRING, primary_key=True),
        DatasetField(name="t", datatype=DataType.STRING)])
    async with seed_engine(backend, datasets=[dataset], extra_tables=(CODES,)) as eng:
        resp = await eng.execute({"population": "codes", "dimensions": ["codes.t"]})
    assert table(resp, "codes.t") == rows(("{tag}",))


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("kind", ["filter", "sql", "column"])
async def test_an_identifier_in_braces_is_a_placeholder(backend: str, kind: str) -> None:
    dataset, metric = surface(kind, "code = '{abc}'")
    assert extract_dataset_variables(dataset).required == ["abc"]
    with pytest.raises(VariableError, match="Undefined variable 'abc'") as raised:
        await _count(backend, dataset, metric, None)
    assert "{{" in str(raised.value)
    assert "}}" in str(raised.value)


# --- one classification for every Mode-A reader ---


_MIXED = "code = '{a,b}' AND code_id <> '{\"a\": 1}' AND n = {n}"


@pytest.mark.parametrize("dialect", DIALECTS.values(), ids=DIALECTS.keys())
def test_binding_keeps_literal_braces_beside_a_placeholder(dialect: Any) -> None:
    bound = bind_mode_a(_MIXED, {"n": 1}, dialect=dialect, field="f")
    assert bound == "code = '{a,b}' AND code_id <> '{\"a\": 1}' AND n = 1"


@pytest.mark.parametrize("dialect", DIALECTS.values(), ids=DIALECTS.keys())
def test_a_malformed_name_binds_verbatim(dialect: Any) -> None:
    assert bind_mode_a("status = '{bad-name}'", {"bad-name": "x"}, dialect=dialect, field="f") == "status = '{bad-name}'"


def test_inspection_reads_only_identifier_placeholders() -> None:
    dataset = codes(filters=[_MIXED], sql_table=None, sql="SELECT * FROM codes WHERE code <> '{}' AND code_id = '{abc}'")
    assert extract_dataset_variables(dataset).required == ["abc", "n"]
    assert dataset_placeholder_names(dataset) == {"abc", "n"}


@pytest.mark.parametrize("dialect", DIALECTS.values(), ids=DIALECTS.keys())
def test_the_save_check_reads_literal_braces_as_literals(dialect: Any) -> None:
    check_mode_a_placeholders(_MIXED, dialect=dialect, field="f")
    with pytest.raises(ValueError, match=LITERAL_VALUES):
        check_mode_a_placeholders("code = '{a,b}' /* {c} */", dialect=dialect, field="f")


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("variables", NO_VARIABLES)
async def test_a_derived_field_over_literal_braces_reads_its_reference(backend: str, variables: dict | None) -> None:
    derived = DatasetField(name="flag", datatype=DataType.INTEGER,
                           expression=native("CASE WHEN codes.code = '{a,b}' THEN 1 ELSE 0 END", BOTH))
    dataset = codes(fields=[*codes().fields, derived])
    assert await _count(backend, dataset, "sum(codes.flag)", variables) == rows((1,))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_placeholder_in_a_comment_beside_literal_braces_is_refused_at_save(backend: str) -> None:
    async with seed_engine(backend, datasets=[codes()], extra_tables=(CODES,)) as eng:
        commented = codes(filters=["code = '{a,b}' /* {c} */"])
        with pytest.raises(ValueError, match=LITERAL_VALUES):
            await eng.save_dataset(commented)
