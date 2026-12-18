"""The parameter names of an aggregation, as the engine reads its expression on the dialect of a datasource type."""

from __future__ import annotations

import pytest

from slayer.core.models import Aggregation, AggregationParam
from slayer.engine.param_binding import aggregation_parameter_names
from slayer.sql.sql_template import SqlTemplateError
from tests._graphql_fixtures import PARAMETER_AGGREGATIONS, parameter_orders

_TYPES = ["duckdb", "sqlite", "postgres", "mysql"]


def _names(*aggregations: Aggregation, agg: str, data_source_type: str | None = "duckdb") -> list[str]:
    dataset = parameter_orders(aggregations=[*PARAMETER_AGGREGATIONS, *aggregations])
    return aggregation_parameter_names(dataset, agg=agg, data_source_type=data_source_type)


@pytest.mark.parametrize("data_source_type", _TYPES)
def test_declared_parameters_then_placeholders_as_they_first_appear(data_source_type: str) -> None:
    assert _names(agg="capped_sum", data_source_type=data_source_type) == ["factor", "cap"]
    assert _names(agg="trimmed_mean", data_source_type=data_source_type) == ["low", "high"]
    assert _names(agg="share_above", data_source_type=data_source_type) == ["threshold"]
    late = Aggregation(name="late", expression="sum({value}) + {b} * {a} + {b} + {c}",
                       params=[AggregationParam(name="c", sql="1")])
    assert _names(late, agg="late", data_source_type=data_source_type) == ["c", "b", "a"]


@pytest.mark.parametrize("data_source_type", _TYPES)
@pytest.mark.parametrize("expression", ["sum({value}) /* {note} */", "sum({value}) -- {note}"])
def test_a_placeholder_in_a_comment_is_no_parameter(expression: str, data_source_type: str) -> None:
    noted = Aggregation(name="noted", expression=expression)
    assert _names(noted, agg="noted", data_source_type=data_source_type) == []


@pytest.mark.parametrize("data_source_type", _TYPES)
def test_a_placeholder_with_spaces_is_a_parameter(data_source_type: str) -> None:
    raised = Aggregation(name="raised", expression="sum({value}) + { step }")
    assert _names(raised, agg="raised", data_source_type=data_source_type) == ["step"]


def test_the_dialect_decides_what_a_comment_is() -> None:
    hashed = Aggregation(name="hashed", expression="sum({value}) # {note}")
    assert _names(hashed, agg="hashed", data_source_type="mysql") == []
    assert _names(hashed, agg="hashed", data_source_type="postgres") == ["note"]


@pytest.mark.parametrize("data_source_type", [None, "", "no_such_type"])
def test_an_unknown_type_reads_as_the_engine_does(data_source_type: str | None) -> None:
    hashed = Aggregation(name="hashed", expression="sum({value}) # {note}")
    assert _names(hashed, agg="hashed", data_source_type=data_source_type) == _names(
        hashed, agg="hashed", data_source_type="postgres")


def test_value_and_window_are_never_listed() -> None:
    reads = Aggregation(name="reads", expression="sum({value}) * {window} + {k}")
    assert _names(reads, agg="reads") == ["k"]
    assert _names(Aggregation(name="geomean", expression="EXP(AVG(LN({value})))"), agg="geomean") == []


def test_a_builtin_gives_its_own_parameters() -> None:
    assert _names(agg="sum") == []
    assert _names(agg="percentile_disc") == ["p"]
    assert _names(agg="weighted_avg") == ["weight"]
    assert _names(agg="corr") == ["other"]
    assert _names(agg="percentile") == ["p"]  # the dataset sets its default


@pytest.mark.parametrize("data_source_type", ["duckdb", "sqlite"])
def test_an_expression_the_tokenizer_refuses_raises_the_template_error(data_source_type: str) -> None:
    escaped = Aggregation(name="escaped", expression="sum({value}) + 'a\\'b'")
    with pytest.raises(SqlTemplateError):
        _names(escaped, agg="escaped", data_source_type=data_source_type)
    assert _names(escaped, agg="escaped", data_source_type="mysql") == []
