"""One datasource-type ↔ Ossie-token ↔ reader map, shared by export and import."""

import pytest

from slayer.sql.ossie_dialects import Candidate, metric_translation, ossie_token, read, reader_for, render
from slayer.core.ossie_expression import OSIExpression
from slayer.sql.dialects import _BY_DS_TYPE, dialect_for_ds_type

_DS_TYPES = sorted(_BY_DS_TYPE)


@pytest.mark.parametrize("ds_type", _DS_TYPES)
def test_token_reads_as_the_datasource_dialect(ds_type: str) -> None:
    assert reader_for(ossie_token(ds_type)) == dialect_for_ds_type(ds_type).sqlglot_name


@pytest.mark.parametrize("ds_type", _DS_TYPES)
def test_token_is_selected_as_target_native(ds_type: str) -> None:
    token = ossie_token(ds_type)
    expression = OSIExpression.model_validate({"nonportable_dialects": [{"dialect": "MDX", "expression": "[x]"},
                                                            {"dialect": token, "expression": "amount*4"}]})
    translation = metric_translation(expression.nonportable_dialects, target=token)
    assert translation.candidate is not None, translation.reason
    assert translation.candidate.dialect == token
    assert translation.text == "amount*4"


@pytest.mark.parametrize("ds_type", _DS_TYPES)
def test_token_entry_is_kept_verbatim(ds_type: str) -> None:
    candidate = Candidate(dialect=ossie_token(ds_type), text="amount*4")
    target = dialect_for_ds_type(ds_type).sqlglot_name
    assert render(candidate, read(candidate), target=target) == "amount*4"


@pytest.mark.parametrize(("ds_type", "token"), [
    ("postgres", "POSTGRES"), ("postgresql", "POSTGRES"), ("duckdb", "DUCKDB"), ("sqlite", "SQLITE"),
    ("sqlserver", "TSQL"), ("mssql", "TSQL"), ("mariadb", "MYSQL"), ("athena", "PRESTO"),
    ("motherduck", "DUCKDB"),
])
def test_alias_tokens(ds_type: str, token: str) -> None:
    assert ossie_token(ds_type) == token


def test_a_filtered_aggregate_renders_for_bigquery_as_a_conditional() -> None:
    """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
    # BigQuery has no aggregate FILTER clause.
    candidate = Candidate(dialect="POSTGRES", text="SUM(amt) FILTER (WHERE d = '2024')")
    assert render(candidate, read(candidate), target="bigquery") == "SUM(IF(d = '2024', amt, NULL))"
