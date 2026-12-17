"""Spec: compatibility/ossie-compliance › the gate on the in-process Tier-1 engines (SQLite, DuckDB).

The server engines run the same checks in ``tests/integration/test_integration_ossie_gate.py``; the generated Layer 2
queries and Appendix A run here in ``tests/test_ossie_l2_differential.py`` and ``tests/test_ossie_l2_appendix.py``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from decimal import Decimal
from types import SimpleNamespace

import pytest
import pytest_asyncio

import tests._ossie_gate_suite as suite
from slayer.core.errors import DuplicateMetricNameError, OssieQueryError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2446_required_manifest import ROWS, Row
from tests._ossie_gate import (
    IN_PROCESS, PASS, TIER1, Declared, cell_marks, declaration_problems, expand, gap, mark_cell, passes,
    refused_by_default,
)
from tests._ossie_gate_fixtures import (
    APPENDIX_TABLES, EXACT_AMOUNTS, LEDGER, FileProvider, Placement, Table, exact_engine, file_provider, layer1_engine,
    mixed_case_engine, odd_names_engine, query_engine, query_fixture, seed_statements,
)
from tests._ossie_gate_fixtures import wide_table_engines as open_wide_table_engines
from tests._ossie_gate_suite import (
    CASE_STATES, EXACT_AGGREGATE_STATES, EXACT_AGGREGATES, EXACT_QUERY, EXACT_ROW, MIXED_CASE_QUERY, MIXED_CASE_ROWS, ODD_NAMES_COLUMNS, ODD_NAMES_QUERY, ODD_NAMES_ROWS,
    QUERY_CONFORMANCES, ROOTED_QUERY, ROOTED_ROWS, QueryCase, case_state, cases, check_case_under_strict, check_layer1,
    check_exact_aggregates, check_named_rows, check_query_case, check_row_case_under_the_default, check_rows,
    check_seeded, exact_aggregates_state, exact_problem, query_cases, row_cases, seeded_tables, WideCase,
)

#: Engines live as long as the module's seeded database, on one loop.
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")


@pytest.fixture(scope="module", params=IN_PROCESS)
def provider(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> FileProvider:
    return file_provider(request.param, tmp_path_factory.mktemp(f"gate_{request.param}"))


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def layer1(provider: FileProvider, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with layer1_engine(provider, tmp_path_factory.mktemp("layer1")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide_table(provider: FileProvider,
                     tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[dict[str, SlayerQueryEngine]]:
    async with open_wide_table_engines(provider, tmp_path_factory.mktemp("wide_table")) as engines:
        yield engines


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def mixed_case(provider: FileProvider,
                     tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with mixed_case_engine(provider, tmp_path_factory.mktemp("mixed_case")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def odd_names(provider: FileProvider,
                    tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with odd_names_engine(provider, tmp_path_factory.mktemp("odd_names")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def scott(provider: FileProvider, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with query_engine(provider, tmp_path_factory.mktemp("scott"),
                            documents=suite.inline_query_models()) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def exact(provider: FileProvider, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with exact_engine(provider, tmp_path_factory.mktemp("exact")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def exact_as_float(provider: FileProvider,
                         tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with exact_engine(provider, tmp_path_factory.mktemp("exact_float"), datatype="Float") as engine:
        yield engine


def test_the_seed_holds_the_layer2_fixtures() -> None:
    """Upstream's scott data, the Appendix A data and the exact-aggregates data."""
    seeded = set(seeded_tables())
    assert set(query_fixture()) <= seeded
    assert set(APPENDIX_TABLES) <= seeded
    assert LEDGER in seeded


def test_the_exact_amounts_lie_beyond_a_double() -> None:
    assert len(set(EXACT_AMOUNTS)) == 3
    assert len({float(a) for a in EXACT_AMOUNTS}) < 3
    assert Decimal(repr(float(EXACT_ROW[0]))) != EXACT_ROW[0]


def test_sqlite_holds_the_exact_amounts_as_decimal_text() -> None:
    create, insert = seed_statements(Placement(engine="sqlite"), [LEDGER])
    assert create == "CREATE TABLE exact__ledger (id INTEGER, amount TEXT)"
    assert insert == ("INSERT INTO exact__ledger VALUES (1, '12345678901234.5678'), (2, '12345678901234.5679'), "
                      "(3, '12345678901234.5681')")


def test_a_decimal_typed_database_holds_the_exact_amounts_as_decimals() -> None:
    _, create, insert = seed_statements(Placement(engine="postgres"), [LEDGER])
    assert create == "CREATE TABLE exact.ledger (id INTEGER, amount NUMERIC(18,4))"
    assert insert == ("INSERT INTO exact.ledger VALUES (1, 12345678901234.5678), (2, 12345678901234.5679), "
                      "(3, 12345678901234.5681)")


def test_only_the_exact_fixture_is_decimal_text_on_sqlite() -> None:
    """The scott fixture keeps its ``DECIMAL(18,4)`` columns."""
    assert [t for t in seeded_tables() if t.sqlite_decimal_text] == [LEDGER]
    emp = next(t for t in query_fixture() if t.name == "emp")
    assert "sal DECIMAL(18,4)" in seed_statements(Placement(engine="sqlite"), [emp])[0]


def test_sqlite_reads_the_exact_amounts_back(tmp_path_factory: pytest.TempPathFactory) -> None:
    """Spec scenario: SQLite keeps the fixture's digits."""
    seeded = file_provider("sqlite", tmp_path_factory.mktemp("exact_readback"), [LEDGER])
    check_seeded(seeded, LEDGER, engine="sqlite")
    wrong = LEDGER.model_copy(update={"rows": ((1, Decimal("12345678901234.5677")), *LEDGER.rows[1:])})
    with pytest.raises(AssertionError):
        check_seeded(seeded, wrong, engine="sqlite")


@pytest.mark.parametrize("table", seeded_tables(), ids=lambda t: f"{t.schema_name or ''}.{t.name}")
def test_every_fixture_table_reads_back(provider: FileProvider, table: Table) -> None:
    check_seeded(provider, table, engine=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("row", ROWS, ids=lambda r: r.id)
async def test_layer1_construct(request: pytest.FixtureRequest, provider: FileProvider, layer1: SlayerQueryEngine,
                                row: Row) -> None:
    mark_cell(request, row.state(provider.engine))
    await check_layer1(layer1, row, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("case", cases(), ids=lambda c: c.name)
async def test_wide_table_case_under_strict(request: pytest.FixtureRequest, provider: FileProvider,
                                            wide_table: dict[str, SlayerQueryEngine], case: WideCase) -> None:
    mark_cell(request, case_state(case.name, provider.engine))
    await check_case_under_strict(wide_table, case, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("case", row_cases(), ids=lambda c: c.name)
async def test_wide_table_row_case_under_the_default(request: pytest.FixtureRequest, provider: FileProvider,
                                                     wide_table: dict[str, SlayerQueryEngine], case: WideCase) -> None:
    mark_cell(request, case_state(case.name, provider.engine), "default")
    await check_row_case_under_the_default(wide_table, case, engine_name=provider.engine)


@MODULE_LOOP
async def test_a_mixed_case_column_read_through_a_relationship(provider: FileProvider,
                                                               mixed_case: SlayerQueryEngine) -> None:
    """As a dimension, in a filter and as a metric's input."""
    await check_rows(mixed_case, MIXED_CASE_QUERY, MIXED_CASE_ROWS, engine_name=provider.engine)


@MODULE_LOOP
async def test_a_mixed_case_column_on_its_own_root(provider: FileProvider, mixed_case: SlayerQueryEngine) -> None:
    await check_rows(mixed_case, ROOTED_QUERY, ROOTED_ROWS, engine_name=provider.engine)


@MODULE_LOOP
async def test_names_that_are_not_identifiers(provider: FileProvider, odd_names: SlayerQueryEngine) -> None:
    """Dataset, field and metric names with spaces, dots, a leading digit and a keyword, over such columns."""
    await check_named_rows(odd_names, ODD_NAMES_QUERY, ODD_NAMES_COLUMNS, ODD_NAMES_ROWS,
                           engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
@pytest.mark.parametrize("case", query_cases(), ids=lambda c: c.name)
async def test_query_case(request: pytest.FixtureRequest, provider: FileProvider, scott: SlayerQueryEngine,
                          case: QueryCase, conformance: str) -> None:
    mark_cell(request, suite.query_case_state(case.name, provider.engine))
    await check_query_case(scott, case, conformance=conformance)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
async def test_exact_aggregates(request: pytest.FixtureRequest, provider: FileProvider, exact: SlayerQueryEngine,
                                conformance: str) -> None:
    """Spec scenario: Exact aggregates keep every digit."""
    mark_cell(request, exact_aggregates_state(provider.engine))
    await check_exact_aggregates(exact, conformance=conformance)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
async def test_a_float_typed_amount_fails_the_exact_aggregates_check(exact_as_float: SlayerQueryEngine,
                                                                     conformance: str) -> None:
    response = await exact_as_float.execute_slayer_sql(EXACT_QUERY, conformance=conformance)
    assert exact_problem([response.data[0][c] for c in response.columns], EXACT_ROW) is not None


@pytest.mark.parametrize("cell", [0.5, 1, "0.5"], ids=["float", "int", "text"])
def test_a_cell_that_is_not_a_decimal_fails_the_exact_aggregates_check(cell: object) -> None:
    """Spec scenario: A float fails the exact-aggregates case."""
    assert exact_problem([cell], [Decimal(str(cell))]) is not None
    assert exact_problem([Decimal(str(cell))], [Decimal(str(cell))]) is None


def test_the_exact_aggregates_check_compares_by_value() -> None:
    assert exact_problem([Decimal("0.50")], [Decimal("0.5")]) is None
    assert exact_problem([Decimal("0.51")], [Decimal("0.5")]) is not None
    assert exact_problem([], [Decimal("0.5")]) is not None


def test_the_exact_aggregates_case_is_declared_pass_everywhere() -> None:
    assert declaration_problems(EXACT_AGGREGATE_STATES, [EXACT_AGGREGATES]) == []
    assert all(exact_aggregates_state(engine) == PASS for engine in TIER1)


def test_a_stale_or_missing_exact_aggregates_declaration_fails() -> None:
    assert declaration_problems({}, [EXACT_AGGREGATES]) == [f"undeclared: {EXACT_AGGREGATES}"]
    assert declaration_problems(EXACT_AGGREGATE_STATES, []) == [f"stale declaration: {EXACT_AGGREGATES}"]


def test_every_wide_table_case_is_declared() -> None:
    assert declaration_problems(CASE_STATES, [c.name for c in cases()]) == []


def test_the_compile_check_has_one_state_per_case() -> None:
    assert suite.compile_problems() == []


def test_a_gap_names_each_checks_error() -> None:
    declared = gap("DEV-0000", OssieQueryError, default=DuplicateMetricNameError, compile=AssertionError)
    assert [m.kwargs["raises"] for check in ("strict", "default", "compile") for m in cell_marks(declared, check)] == [
        OssieQueryError, DuplicateMetricNameError, AssertionError]
    assert cell_marks(gap("DEV-0000", AssertionError), "default") == ()


def test_a_default_refusal_is_declared_on_a_passing_case_only() -> None:
    """One alias for two entries is refused only natively: the strict cell passes, the default cell raises."""
    declared = refused_by_default(DuplicateMetricNameError)
    assert (declared.state, declared.default_refusal) == ("pass", DuplicateMetricNameError)
    assert cell_marks(declared, "strict") == cell_marks(declared, "default") == ()
    assert declaration_problems({"a26": (declared,)}, ["a26"]) == []
    bad = gap("DEV-0000", AssertionError).model_copy(update={"default_refusal": DuplicateMetricNameError})
    assert declaration_problems({"a26": (bad,)}, ["a26"]) == ["a26: only a passing case is refused by default"]


@pytest.mark.parametrize("name", ["a26_duplicate_names_across_branches"])
def test_one_alias_for_two_entries_is_refused_only_natively(name: str) -> None:
    for engine in TIER1:
        declared = case_state(name, engine)
        assert (declared.state, declared.default_refusal) == ("pass", DuplicateMetricNameError)


def _json_result(case: WideCase, **column: str) -> SimpleNamespace:
    """``case``'s expected JSON result, its second column's fields replaced by ``column``."""
    columns = [SimpleNamespace(name=c.name, expression=c.expression, sql_name=c.sql_name) for c in case.json_columns]
    columns[1] = SimpleNamespace(**{**vars(columns[1]), **column})
    return SimpleNamespace(columns=list(case.header), result_columns=columns,
                           data=[dict(zip(case.header, row)) for row in case.rows])


@pytest.mark.parametrize("column", [{}, {"expression": "orders.total_revenue"}, {"sql_name": "amount"}],
                         ids=["as-expected", "wrong-expression", "wrong-sql-name"])
def test_a_wrong_expression_fails_a_json_case(column: dict[str, str]) -> None:
    """A JSON case's result naming its columns as expected but another expression or SQL name fails."""
    case = next(c for c in cases() if c.name == "a27_json_same_metric_name")
    problem = suite.json_problem(_json_result(case, **column), case, engine="duckdb")  # type: ignore[arg-type]
    assert (problem is None) == (not column), problem


def pin_gap_problems(*declarations: dict[str, tuple[Declared, ...]]) -> list[str]:
    """Each wide-table or query-case cell declared gap, by case and database."""
    return [f"{name}: gap on {engine}" for declared in declarations for name, states in sorted(declared.items())
            for engine, state in expand(name, states).items() if state.state == "gap"]


def test_a_new_gap_at_the_pin_fails() -> None:
    """Spec scenario: A new gap at the pin fails."""
    declared = {"a09_aliases": (gap("DEV-0000", AssertionError, "tsql"), passes(*(e for e in TIER1 if e != "tsql"))),
                "a01_grand_total": (PASS,)}
    assert pin_gap_problems(declared) == ["a09_aliases: gap on tsql"]


def test_the_pinned_release_has_no_wide_table_or_query_case_gap() -> None:
    assert pin_gap_problems(CASE_STATES, suite.QUERY_CASE_STATES) == []


def test_a_field_selected_bare_and_aliased_passes_on_every_database() -> None:
    """Spec scenario: A field selected bare and aliased on SQL Server."""
    assert all(case_state("a09_aliases", e) == PASS for e in TIER1)


def test_every_query_case_is_declared() -> None:
    assert declaration_problems(suite.QUERY_CASE_STATES, [c.name for c in query_cases()]) == []


def test_a_gap_is_a_strict_expected_failure_naming_its_issue() -> None:
    """A gap that starts passing fails the run."""
    (mark,) = cell_marks(gap("DEV-0000", AssertionError, "duckdb"))
    assert mark.name == "xfail"
    assert mark.kwargs == {"strict": True, "raises": AssertionError, "reason": "DEV-0000"}
    assert cell_marks(passes("duckdb")) == ()
