"""Result keys, derived names, aliases and stage columns spell names as references do.

Spec: queries/references › A result key spells each name as a reference does; A query alias is any name; Stage
columns keep names as written; Keys emitted before quoted names resolve as deprecated spellings.
queries/measure-naming › Declared names enter a derived name as written. Data: ``tests/_dev2696_fixtures.py``.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any

import pydantic
import pytest
import pytest_asyncio
from sqlglot import exp

from slayer.core.errors import NameCollisionError, OssieQueryError
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.warnings import SlayerWarning
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.sql.dialects import get_dialect
from slayer.sql.naming import fold_name
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2217_fixtures import STRICT
from tests._dev2243_fixtures import DS, dataset, document_text, field, relationship, store_document
from tests._dev2696_fixtures import BACKENDS, DOTTED, FULL_NAME_OF, names_engine, ordered_rows, quoted, reader, rows
from tests._module_engines import MODULE_LOOP, checked

#: The stored SlayerQuery version every query written before this change carries.
PRE_QUERY_VERSION = 23


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(names_engine(request.param)) as e:
        yield e


async def _columns(engine: SlayerQueryEngine, query: Any) -> list[str]:
    return list((await engine.execute(query)).columns)


@contextmanager
def recorded() -> Generator[list[warnings.WarningMessage]]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield caught


def future_naming(caught: Sequence[warnings.WarningMessage], name: str) -> list[str]:
    return [str(w.message) for w in caught
            if issubclass(w.category, FutureWarning) and name in str(w.message) and "3.0" in str(w.message)]


def structured_naming(entries: Sequence[SlayerWarning], name: str) -> list[str]:
    return [w.human_message() for w in entries if name in w.human_message() and "3.0" in w.human_message()]


async def _run(engine: SlayerQueryEngine, query: Any) -> tuple[SlayerResponse, list[warnings.WarningMessage]]:
    with recorded() as caught:
        response = await engine.execute(query)
    return response, caught


def _column_values(response: SlayerResponse, key: str) -> list[Any]:
    return sorted((r[key] for r in response.data), key=repr)


# --------------------------------------------------------------------------- #
# A result key spells each name as a reference does
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("dimension", ['customers."Full Name"', 'CUSTOMERS."Full Name"', '"customers"."Full Name"'])
async def test_a_non_regular_field_keys_quoted(engine: SlayerQueryEngine, dimension: str) -> None:
    """Spec scenario: A non-regular field keys quoted."""
    response = await engine.execute({"dimensions": [dimension]})
    assert response.columns == ['customers."Full Name"']
    assert _column_values(response, 'customers."Full Name"') == sorted(FULL_NAME_OF.values())


@MODULE_LOOP
async def test_names_differing_in_a_space_and_an_underscore_are_two_columns(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Names differing in a space and an underscore are two columns."""
    response = await engine.execute({"dimensions": ['"My Orders"."Order Total"', '"My Orders"."Order_Total"']})
    assert response.columns == ['"My Orders"."Order Total"', '"My Orders".Order_Total']
    assert sorted(ordered_rows(response)) == [(50.0, 5.0), (100.0, 10.0), (200.0, 20.0), (300.0, 30.0)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_dotted_name_keys_unambiguously(backend: str) -> None:
    """Spec scenario: A dotted name keys unambiguously."""
    async with names_engine(backend, documents=(DOTTED,)) as eng:
        columns = await _columns(eng, {"population": "orders",
                                       "dimensions": ['orders."amount.usd"', "orders.amount.usd"]})
    assert columns == ['orders."amount.usd"', "orders.amount.usd"]


@MODULE_LOOP
async def test_a_leading_digit_and_a_quote_in_a_name(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A leading digit and a quote in a name."""
    columns = await _columns(engine, {"dimensions": ['orders."1st"', 'orders."say ""hi"""']})
    assert columns == ['orders."1st"', 'orders."say ""hi"""']


@MODULE_LOOP
async def test_regular_keys_are_unchanged(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Regular keys are unchanged."""
    columns = await _columns(engine, {"dimensions": ["customers.region"],
                                      "metrics": ["sum(orders.amount)", "orders.total_revenue"]})
    assert columns == ["customers.region", "orders.amount_sum", "orders.total_revenue"]


@MODULE_LOOP
@pytest.mark.parametrize(("first", "second"), [("total", '"TOTAL"'), ("total", "TOTAL"), ('"Grand Total"', "Grand Total")])
async def test_keys_equal_after_normalization_collide(engine: SlayerQueryEngine, first: str, second: str) -> None:
    """Spec scenario: Keys equal after normalization collide."""
    with pytest.raises(NameCollisionError) as raised:
        await engine.execute({"metrics": [{"metric": "sum(orders.amount)", "alias": first},
                                          {"metric": "count(orders.*)", "alias": second}]})
    message = str(raised.value)
    assert f"'{first.strip(chr(34))}'" in message
    assert f"'{second.strip(chr(34))}'" in message


@MODULE_LOOP
async def test_slayer_sql_and_strict_names_are_unchanged(engine: SlayerQueryEngine) -> None:
    """Spec scenario: SLayer SQL and strict names are unchanged."""
    sql = await engine.execute_slayer_sql('SELECT "Full Name" FROM customers')
    assert sql.columns == ["Full Name"]
    strict = await engine.execute({"dimensions": ['customers."Full Name"']}, conformance=STRICT)
    [column] = strict.result_columns
    assert (column.name, column.sql_name) == ('customers."Full Name"', "Full Name")


# --------------------------------------------------------------------------- #
# Derived names carry declared names as written
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_an_aggregate_over_a_non_regular_field(engine: SlayerQueryEngine) -> None:
    """Spec scenario: An aggregate over a non-regular field."""
    columns = await _columns(engine, {"metrics": ['sum("My Orders"."Order Total")', 'sum("My Orders"."Order_Total")']})
    assert columns == ['"My Orders"."Order Total_sum"', '"My Orders".Order_Total_sum']


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "key"), [
    pytest.param('max(orders."1st")', 'orders."1st_max"', id="leading-digit"),
    pytest.param('sum(o."Net Amt") / sum(o."x.y")', 'o."Net Amt_sum_x.y_sum"', id="formula"),
    pytest.param('count(orders."say ""hi""")', 'orders."say ""hi""_count"', id="quote-inside"),
    pytest.param("sum(mart.logo_churn) / sum(mart.logo_bop)", "mart.logo_churn_sum_logo_bop_sum", id="regular"),
])
async def test_a_derived_key_carries_names_as_written(engine: SlayerQueryEngine, metric: str, key: str) -> None:
    """Spec scenarios: A leading digit is not guarded; A formula over non-regular names; A name with a quote inside;
    Regular derived names are unchanged."""
    assert await _columns(engine, {"metrics": [metric]}) == [key]


@MODULE_LOOP
async def test_literals_keep_their_sanitising(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Literals keep their sanitising."""
    columns = await _columns(engine, {"time_dimensions": [{"field": "mart.created_at", "granularity": "year"}],
                                      "metrics": ["time_shift(sum(mart.\"MRR EoP\"), -1, 'year')"]})
    assert 'mart."time_shift_MRR EoP_sum_1_year"' in columns


@MODULE_LOOP
async def test_a_long_name_folds_before_it_is_quoted(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A long name folds before it is quoted."""
    term = '"My Orders"."Größe in cm"'
    columns = await _columns(engine, {"metrics": [f"sum({' + '.join([term] * 4)})"]})
    composed = "_".join(["Größe in cm"] * 4) + "_sum"
    assert len(composed) > 48
    folded = fold_name(composed)
    assert columns == [f'"My Orders".{quoted(folded)}']
    assert folded.startswith(composed[:28].rstrip("_"))
    assert folded.endswith(composed[-8:].lstrip("_"))
    assert len(re.findall(r"_[0-9a-f]{8}_", folded)) == 1


# --------------------------------------------------------------------------- #
# A query alias is any name
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_bare_non_regular_alias_is_the_name(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A bare non-regular alias is the name."""
    response = await engine.execute({
        "dimensions": [{"field": '"My Orders".order_id', "alias": "id"}],
        "metrics": [{"metric": 'sum("My Orders".amount)', "alias": "Grand Total"}],
        "filters": ['"Grand Total" > 60'], "order": [{"field": '"Grand Total"', "direction": "desc"}]})
    assert response.columns == ["id", "Grand Total"]
    assert ordered_rows(response) == [("O4", 300.0), ("O2", 200.0), ("O1", 100.0)]


@MODULE_LOOP
async def test_quoted_alias_text_names_the_same_alias(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Quoted alias text names the same alias."""
    columns = await _columns(engine, {"metrics": [{"metric": "sum(orders.amount)", "alias": '"Grand Total"'}]})
    assert columns == ["Grand Total"]


@MODULE_LOOP
async def test_an_alias_with_a_quote_inside(engine: SlayerQueryEngine) -> None:
    """Spec scenario: An alias with a quote inside."""
    response = await engine.execute({
        "dimensions": [{"field": "orders.customer_id", "alias": "c"}],
        "metrics": [{"metric": "count(orders.*)", "alias": 'say "hi"'}],
        "order": [{"field": '"say ""hi"""', "direction": "desc"}, {"field": "c", "direction": "asc"}]})
    assert response.columns == ["c", 'say "hi"']
    assert ordered_rows(response) == [("C1", 2.0), ("C2", 1.0), ("C3", 1.0)]


@MODULE_LOOP
async def test_dimension_and_time_dimension_aliases(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Dimension and time-dimension aliases."""
    columns = await _columns(engine, {
        "dimensions": [{"field": "customers.region", "alias": "Sales Area"}],
        "time_dimensions": [{"field": "orders.created_at", "granularity": "month", "alias": "1st of month"}],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}]})
    assert set(columns) == {"Sales Area", "1st of month", "s"}


@MODULE_LOOP
async def test_dimension_and_time_dimension_aliases_with_a_quote_inside(engine: SlayerQueryEngine) -> None:
    response = await engine.execute({
        "dimensions": [{"field": "orders.customer_id", "alias": 'cust "id"'}],
        "time_dimensions": [{"field": "orders.created_at", "granularity": "year", "alias": 'the "year"'}],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}],
        "filters": ['"cust ""id""" <> \'C3\''],
        "order": [{"field": '"the ""year"""', "direction": "asc"}, {"field": '"cust ""id"""', "direction": "asc"}]})
    assert response.columns == ['cust "id"', 'the "year"', "s"]
    assert [(r['cust "id"'], float(r["s"])) for r in response.data] == [("C1", 300.0), ("C2", 50.0)]


@MODULE_LOOP
async def test_a_metric_reads_a_non_regular_alias(engine: SlayerQueryEngine) -> None:
    response = await engine.execute({"metrics": [{"metric": "sum(orders.amount)", "alias": "Grand Total"},
                                                 {"metric": '"Grand Total" * 2', "alias": "Twice"}]})
    assert ordered_rows(response) == [(650.0, 1300.0)]


@MODULE_LOOP
async def test_a_quoted_alias_reference_matches_exactly(engine: SlayerQueryEngine) -> None:
    with pytest.raises(Exception):  # noqa: B017,PT011 — an unknown-reference error of any kind
        await engine.execute({"metrics": [{"metric": "sum(orders.amount)", "alias": "Grand Total"},
                                          {"metric": '"GRAND TOTAL" * 2', "alias": "Twice"}]})


@pytest.mark.parametrize("build", [
    lambda: QueryMetric(metric="sum(orders.amount)", alias=""),
    lambda: QueryDimension(field="customers.region", alias=""),
    lambda: TimeDimension(field="orders.created_at", granularity="month", alias=""),
], ids=["metric", "dimension", "time-dimension"])
def test_an_empty_alias_is_refused(build: Any) -> None:
    with pytest.raises(pydantic.ValidationError, match="alias"):
        build()


@pytest.mark.parametrize("alias", ["Grand Total", "1st", "a.b", 'say "hi"', "Größe"])
def test_any_alias_is_accepted(alias: str) -> None:
    assert QueryMetric(metric="sum(orders.amount)", alias=alias).alias == alias
    assert QueryDimension(field="customers.region", alias=alias).alias == alias
    assert TimeDimension(field="orders.created_at", granularity="month", alias=alias).alias == alias


@MODULE_LOOP
async def test_strict_binding_refuses_a_non_identifier_alias(engine: SlayerQueryEngine) -> None:
    """Spec scenario: Strict binding refuses a non-identifier alias."""
    with pytest.raises(OssieQueryError) as raised:
        await engine.execute({"metrics": [{"metric": "orders.total_revenue", "alias": "Grand Total"}]},
                             conformance=STRICT)
    assert raised.value.code == "E_INVALID_QUERY"


# --------------------------------------------------------------------------- #
# Stage columns keep names as written
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_later_stage_reads_a_non_regular_column(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A later stage reads a non-regular column."""
    response = await engine.execute([
        {"name": "s1", "population": "My Orders",
         "dimensions": ['"My Orders"."Order Total"', '"My Orders"."order customer"."Full Name"',
                        '"My Orders"."x.y"']},
        {"population": "s1", "dimensions": [{"field": 's1."Order Total"', "alias": "t"},
                                            {"field": 's1."order customer__Full Name"', "alias": "n"},
                                            {"field": 's1."x.y"', "alias": "x"}]},
    ])
    assert sorted(ordered_rows(response)) == [(50.0, "Bob Ray", -1.0), (100.0, "Ann Lee", 0.5), (200.0, "Ann Lee", 1.5),
                              (300.0, "Cy Dow", 2.0)]


@MODULE_LOOP
async def test_slayer_sql_reads_a_non_regular_stage_column(engine: SlayerQueryEngine) -> None:
    await engine.create_dataset_from_query(
        {"population": "My Orders", "dimensions": ['"My Orders"."Order Total"', '"My Orders"."x.y"']},
        name="Odd Stage")
    try:
        response = await engine.execute_slayer_sql('SELECT SUM("Order Total") AS t FROM "Odd Stage"')
        assert [float(r["t"]) for r in response.data] == [650.0]
    finally:
        await engine.storage.delete_dataset("Odd Stage", data_source=DS)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_query_backed_dataset_keeps_the_names(backend: str) -> None:
    """Spec scenario: A query-backed dataset keeps the names."""
    async with names_engine(backend) as eng:
        await eng.create_dataset_from_query(
            {"dimensions": ['customers."Full Name"'],
             "metrics": [{"metric": "count(customers.*)", "alias": "How Many"}]}, name="qb")
        stored = await eng.storage.get_dataset("qb", data_source=DS)
        assert stored is not None
        assert {"Full Name", "How Many"} <= {f.name for f in stored.fields}
        response = await eng.execute({"population": "qb", "dimensions": ['qb."Full Name"'],
                                      "metrics": [{"metric": 'sum(qb."How Many")', "alias": "n"}]})
    assert rows(response) == [(n, 1.0) for n in sorted(FULL_NAME_OF.values())]


_FLATTEN = document_text(
    name="flatten",
    datasets=[dataset("orders", source="my_orders", primary_key=["order_id"],
                      fields=[field("order_id"), field("customer_id", quoted("Customer Id")),
                              field("customers__region", quoted("from"))]),
              dataset("customers", source="customers_t", primary_key=["Customer Id"],
                      fields=[reader("Customer Id"), field("region")])],
    relationships=[relationship("customers", src="orders", to="customers", from_columns=["customer_id"],
                                to_columns=["Customer Id"])])


async def test_a_flattened_path_meeting_a_name_is_refused() -> None:
    """Spec scenario: A flattened path meeting a name is refused."""
    async with names_engine(documents=(_FLATTEN,)) as eng:
        with pytest.raises(NameCollisionError) as raised:
            await eng.execute([
                {"name": "s1", "population": "orders",
                 "dimensions": ["orders.customers.region", "orders.customers__region"]},
                {"population": "s1", "dimensions": ["s1.customers__region"]},
            ])
    message = str(raised.value)
    assert "orders.customers.region" in message
    assert "orders.customers__region" in message


# --------------------------------------------------------------------------- #
# Keys emitted before quoted names resolve as deprecated spellings
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_later_stage_reads_an_old_column_name(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A later stage reads an old column name."""
    response, caught = await _run(engine, [
        {"name": "s1", "population": "customers", "dimensions": ['customers."Full Name"']},
        {"population": "s1", "dimensions": [{"field": "s1.Full_Name", "alias": "n"}]},
    ])
    assert _column_values(response, "n") == sorted(FULL_NAME_OF.values())
    assert len(future_naming(caught, '"Full Name"')) == 1, [str(w.message) for w in caught]
    assert len(structured_naming(response.warnings, '"Full Name"')) == 1, response.warnings


@MODULE_LOOP
async def test_a_current_name_wins_over_an_old_one(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A current name wins over an old one."""
    response, caught = await _run(engine, [
        {"name": "s1", "population": "customers", "dimensions": ['customers."Full Name"', "customers.Full_Name"]},
        {"population": "s1", "dimensions": [{"field": "s1.Full_Name", "alias": "n"}]},
    ])
    assert _column_values(response, "n") == ["ann", "bob", "cy", "di"]
    assert future_naming(caught, "3.0") == []
    assert [w for w in response.warnings if "3.0" in w.human_message()] == []


_BY_FIRST = {"population": "orders", "dimensions": [{"field": "orders.order_id", "alias": "id"}, 'orders."1st"']}


@MODULE_LOOP
async def test_an_old_key_in_fresh_input_warns(engine: SlayerQueryEngine) -> None:
    response, caught = await _run(engine, {**_BY_FIRST, "order": [{"field": "e_1st", "direction": "asc"}]})
    assert [r["id"] for r in response.data] == ["O3", "O1", "O2", "O4"]
    assert len(future_naming(caught, '"1st"')) == 1, [str(w.message) for w in caught]
    assert len(structured_naming(response.warnings, '"1st"')) == 1, response.warnings


@MODULE_LOOP
async def test_old_keys_are_never_emitted(engine: SlayerQueryEngine) -> None:
    response = await engine.execute({**_BY_FIRST, "order": [{"field": "e_1st", "direction": "asc"}]}, dry_run=True)
    assert response.sql is not None
    assert "e_1st" not in response.sql


@MODULE_LOOP
async def test_a_stored_query_is_migrated_silently(engine: SlayerQueryEngine) -> None:
    """Spec scenario: A stored query is migrated silently."""
    with recorded() as caught:
        query = SlayerQuery.model_validate({"version": PRE_QUERY_VERSION, **_BY_FIRST,
                                            "order": [{"field": "e_1st", "direction": "asc"}]})
        response = await engine.execute(query)
    assert [r["id"] for r in response.data] == ["O3", "O1", "O2", "O4"]
    assert [str(w.message) for w in caught if issubclass(w.category, FutureWarning)] == []
    assert [w for w in response.warnings if "3.0" in w.human_message()] == []


def _odd_source(*, dotted: bool) -> str:
    """``t`` reads table ``t%1``, whose columns hold ``%``, ``"`` and, with ``dotted``, ``.``."""
    fields = [field("id"), field("d", quoted("Discount %"), datatype="Integer"), field("q", quoted('say "hi"')),
              *([field("xy", quoted("x.y"), datatype="Integer")] if dotted else [])]
    return document_text(name="odd", datasets=[dataset("t", source="t%1", primary_key=["id"], fields=fields)])


# A BigQuery column name holds no dot.
@pytest.mark.parametrize(("ds_type", "physical", "encoded"), [
    ("mssql", ["[t%1]", "t.[Discount %]", "t.[x.y]", 't.[say "hi"]'], ["[t___d]", "[t___xy]", "[a___b%25]"]),
    ("bigquery", ["`t%1`", "t.`Discount %`", 't.`say "hi"`'], ["`t___d`", "`a___b%25`"]),
])
async def test_an_encoding_dialect_keeps_physical_names(
    tmp_path: Path, ds_type: str, physical: list[str], encoded: list[str],
) -> None:
    """Only the names SLayer introduces are encoded; a source table or column is read as named."""
    dotted = ds_type == "mssql"
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(DatasourceConfig(name=DS, type=ds_type, host="h", database="p.ds"))
    await store_document(storage, _odd_source(dotted=dotted), data_source=DS)
    engine = SlayerQueryEngine(storage=storage)
    try:
        response = await engine.execute({"population": "t", "dimensions": ["t.d", "t.q", *(["t.xy"] if dotted else [])],
                                         "metrics": [{"metric": "count(t.*)", "alias": "a.b%"}]}, dry_run=True)
    finally:
        await engine.aclose()
    assert response.sql is not None
    assert [s for s in physical if s not in response.sql] == [], response.sql
    assert [s for s in encoded if s not in response.sql] == [], response.sql


@pytest.mark.parametrize(("ds_type", "source", "physical"), [
    ("mssql", "SELECT [Discount %] FROM [t%1]", "[Discount %]"),
    ("bigquery", "SELECT `Discount %` FROM `t%1`", "`Discount %`"),
])
async def test_an_unqualified_column_of_source_sql_keeps_its_name(
    tmp_path: Path, ds_type: str, source: str, physical: str,
) -> None:
    """A column the dataset's own SQL reads unqualified is a physical name, not an alias."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_datasource(DatasourceConfig(name=DS, type=ds_type, host="h", database="p.ds"))
    await storage.save_dataset(SlayerDataset(name="s", source=source, data_source=DS, fields=[
        DatasetField(name="d", expression=quoted("Discount %"), datatype=DataType.INTEGER)]), _validate=False)
    engine = SlayerQueryEngine(storage=storage)
    try:
        response = await engine.execute({"population": "s", "dimensions": ["s.d"]}, dry_run=True)
    finally:
        await engine.aclose()
    assert response.sql is not None
    assert response.sql.count(physical) >= 2, response.sql
    assert "Discount %25" not in response.sql, response.sql


def test_a_read_qualified_by_an_unnest_alias_is_encoded() -> None:
    """BigQuery's parser splits a dotted backticked qualifier, so the statement is built as SLayer builds it."""
    q = partial(exp.to_identifier, quoted=True)
    tree = exp.select(exp.alias_(exp.Column(this=q("value"), table=q("u.e")), q("o.v"))).from_("t")
    tree.append("joins", exp.Join(this=exp.Unnest(expressions=[exp.column("arr", "t")],
                                                  alias=exp.TableAlias(columns=[q("u.e")]))))
    encoded, _ = get_dialect("bigquery").encode_names(tree)
    assert encoded.sql(dialect="bigquery") == "SELECT `u___e`.`value` AS `o___v` FROM t, UNNEST(t.arr) AS `u___e`"
