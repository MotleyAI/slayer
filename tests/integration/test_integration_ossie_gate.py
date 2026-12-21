"""Spec: compatibility/ossie-compliance › the gate on the server Tier-1 engines.

Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery, MotherDuck, Oracle (on the
release ``$SLAYER_GATE_ORACLE_RELEASE`` selects, against Oracle's one declared state per cell) and Spark (once per
image); ``$SLAYER_GATE_ENGINES`` selects some and requires them. The in-process engines run the same checks in ``tests/test_ossie_gate.py``,
``tests/test_ossie_l2_differential.py`` and ``tests/test_ossie_l2_appendix.py``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator

import pytest
import pytest_asyncio
from pytest_postgresql import factories

import tests._ossie_gate_suite as suite
import tests._ossie_l2_appendix as appendix
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2446_required_manifest import NO_REGEX, ROWS, Row
from tests._dev2501_fixtures import self_join
from tests._ossie_gate import mark_cell, multiset_problem, selected_servers
from tests._ossie_gate_fixtures import (
    Table, exact_engine, layer1_engine, mixed_case_engine, odd_names_engine, query_engine,
)
from tests._ossie_gate_fixtures import wide_table_engines as open_wide_table_engines
from tests._ossie_gate_suite import (
    MIXED_CASE_QUERY, MIXED_CASE_ROWS, ODD_NAMES_COLUMNS, ODD_NAMES_QUERY, ODD_NAMES_ROWS, QUERY_CONFORMANCES,
    ROOTED_QUERY, ROOTED_ROWS, QueryCase, case_state, cases, check_case_under_strict, check_layer1, check_layer1_value,
    check_exact_aggregates, check_named_rows, check_query_case, check_row_case_under_the_default, check_rows,
    check_seeded, exact_aggregates_state, query_cases, row_cases, seeded_tables, WideCase,
)
from tests._ossie_l2_differential import GeneratedQuery, check_generated_and_closure, generated_queries, generated_state
from tests.integration._ossie_gate_servers import (
    SQLSERVER_2025, ServerProvider, server_provider, server_runs, sqlserver_provider,
)

#: The rows SQL Server refuses before 2025 for want of regular expressions.
REGEX_ROWS = [r for r in ROWS if r.state(NO_REGEX).state == "refused" and r.admitted]

#: Engines live as long as the module's seeded database, on one loop.
pytestmark = pytest.mark.integration
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")

postgresql_proc = factories.postgresql_proc(port=None)


@pytest.fixture(scope="module", params=server_runs(), ids=lambda run: run.id)
def provider(request: pytest.FixtureRequest) -> Generator[ServerProvider]:
    with server_provider(request.param, request) as seeded:
        yield seeded


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def layer1(provider: ServerProvider,
                 tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with layer1_engine(provider, tmp_path_factory.mktemp("layer1")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide_table(provider: ServerProvider,
                     tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[dict[str, SlayerQueryEngine]]:
    async with open_wide_table_engines(provider, tmp_path_factory.mktemp("wide_table")) as engines:
        yield engines


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def mixed_case(provider: ServerProvider,
                     tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with mixed_case_engine(provider, tmp_path_factory.mktemp("mixed_case")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def odd_names(provider: ServerProvider,
                    tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with odd_names_engine(provider, tmp_path_factory.mktemp("odd_names")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def scott(provider: ServerProvider, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with query_engine(provider, tmp_path_factory.mktemp("scott"),
                            documents=suite.inline_query_models()) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def appendix_a(provider: ServerProvider,
                     tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with appendix.appendix_engine(provider, tmp_path_factory.mktemp("appendix")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def exact(provider: ServerProvider, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with exact_engine(provider, tmp_path_factory.mktemp("exact")) as engine:
        yield engine


@pytest.fixture(scope="module")
def sqlserver_2025() -> Generator[ServerProvider]:
    if NO_REGEX not in selected_servers():
        pytest.skip(f"{NO_REGEX} is not selected")
    with sqlserver_provider(SQLSERVER_2025) as seeded:
        yield seeded


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def layer1_on_2025(sqlserver_2025: ServerProvider,
                         tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with layer1_engine(sqlserver_2025, tmp_path_factory.mktemp("layer1_2025")) as engine:
        yield engine


@pytest.mark.parametrize("table", seeded_tables(), ids=lambda t: f"{t.schema_name or ''}.{t.name}")
def test_every_fixture_table_reads_back(provider: ServerProvider, table: Table) -> None:
    check_seeded(provider, table, engine=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("row", ROWS, ids=lambda r: r.id)
async def test_layer1_construct(request: pytest.FixtureRequest, provider: ServerProvider, layer1: SlayerQueryEngine,
                                row: Row) -> None:
    mark_cell(request, row.state(provider.engine))
    await check_layer1(layer1, row, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("case", cases(), ids=lambda c: c.name)
async def test_wide_table_case_under_strict(request: pytest.FixtureRequest, provider: ServerProvider,
                                            wide_table: dict[str, SlayerQueryEngine], case: WideCase) -> None:
    mark_cell(request, case_state(case.name, provider.engine))
    await check_case_under_strict(wide_table, case, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("case", row_cases(), ids=lambda c: c.name)
async def test_wide_table_row_case_under_the_default(request: pytest.FixtureRequest, provider: ServerProvider,
                                                     wide_table: dict[str, SlayerQueryEngine], case: WideCase) -> None:
    mark_cell(request, case_state(case.name, provider.engine), "default")
    await check_row_case_under_the_default(wide_table, case, engine_name=provider.engine)


@MODULE_LOOP
async def test_a_mixed_case_column_read_through_a_relationship(provider: ServerProvider,
                                                               mixed_case: SlayerQueryEngine) -> None:
    """As a dimension, in a filter and as a metric's input."""
    await check_rows(mixed_case, MIXED_CASE_QUERY, MIXED_CASE_ROWS, engine_name=provider.engine)


@MODULE_LOOP
async def test_a_mixed_case_column_on_its_own_root(provider: ServerProvider, mixed_case: SlayerQueryEngine) -> None:
    await check_rows(mixed_case, ROOTED_QUERY, ROOTED_ROWS, engine_name=provider.engine)


@MODULE_LOOP
async def test_names_that_are_not_identifiers(provider: ServerProvider, odd_names: SlayerQueryEngine) -> None:
    """Dataset, field and metric names with spaces, dots, a leading digit and a keyword, over such columns."""
    await check_named_rows(odd_names, ODD_NAMES_QUERY, ODD_NAMES_COLUMNS, ODD_NAMES_ROWS,
                           engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
@pytest.mark.parametrize("case", query_cases(), ids=lambda c: c.name)
async def test_query_case(request: pytest.FixtureRequest, provider: ServerProvider, scott: SlayerQueryEngine,
                          case: QueryCase, conformance: str) -> None:
    mark_cell(request, suite.query_case_state(case.name, provider.engine))
    await check_query_case(scott, case, conformance=conformance)


#: Spec: queries/joined-relations › each join type of a self-join, natively, on every server database.
SELF_JOIN_ROWS = {"inner": (13, 24025, 6, 19275), "left": (14, 29025, 6, 19275), "right": (13, 24025, 14, 29025),
                  "full": (14, 29025, 14, 29025), "cross": (14, 29025, 14, 29025)}


@MODULE_LOOP
@pytest.mark.parametrize("kind", sorted(SELF_JOIN_ROWS))
async def test_each_join_type_of_a_native_self_join(provider: ServerProvider, scott: SlayerQueryEngine,
                                                    kind: str) -> None:
    response = await scott.execute({"population": self_join(kind),
                                    "metrics": ["e.emp_count", "e.sum_sal", "m.emp_count", "m.sum_sal"]})
    got = [tuple(row[c] for c in response.columns) for row in response.data]
    problem = multiset_problem(got, [SELF_JOIN_ROWS[kind]], engine=provider.engine)
    assert problem is None, f"{problem}\n{response.sql}"


#: Spec: lang/query-results › A window over the rows WHERE keeps, on every server database.
WINDOW_UNDER_WHERE = "SELECT deptno, SUM(sal) OVER (PARTITION BY deptno) AS t FROM scott_model.emp WHERE job = 'CLERK'"


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
async def test_a_window_over_the_rows_where_keeps(provider: ServerProvider, scott: SlayerQueryEngine,
                                                  conformance: str) -> None:
    response = await scott.execute_slayer_sql(WINDOW_UNDER_WHERE, conformance=conformance)
    got = [tuple(row[c] for c in response.columns) for row in response.data]
    problem = multiset_problem(got, [(10, 1300), (20, 1900), (20, 1900), (30, 950)], engine=provider.engine)
    assert problem is None, f"{problem}\n{response.sql}"


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
@pytest.mark.parametrize("query", generated_queries(), ids=lambda q: q.id)
async def test_generated_query(request: pytest.FixtureRequest, provider: ServerProvider, scott: SlayerQueryEngine,
                               query: GeneratedQuery, conformance: str) -> None:
    mark_cell(request, generated_state(query, provider.engine))
    await check_generated_and_closure(scott, query, conformance=conformance, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
@pytest.mark.parametrize("example", appendix.EXAMPLES, ids=lambda e: e.name)
async def test_appendix_example(request: pytest.FixtureRequest, provider: ServerProvider,
                                appendix_a: SlayerQueryEngine, example: appendix.Example, conformance: str) -> None:
    mark_cell(request, appendix.example_state(example.name, provider.engine))
    await appendix.check_example(appendix_a, example, conformance=conformance, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
async def test_exact_aggregates(request: pytest.FixtureRequest, provider: ServerProvider, exact: SlayerQueryEngine,
                                conformance: str) -> None:
    """Spec scenario: The exact-aggregates case runs on every server database."""
    mark_cell(request, exact_aggregates_state(provider.engine))
    await check_exact_aggregates(exact, conformance=conformance)


@MODULE_LOOP
@pytest.mark.parametrize("row", REGEX_ROWS, ids=lambda r: r.id)
async def test_regular_expressions_on_sql_server_2025(layer1_on_2025: SlayerQueryEngine, row: Row) -> None:
    """The regular-expression rows SQL Server 2022 refuses have Ossie's value on 2025."""
    await check_layer1_value(layer1_on_2025, row, engine_name=NO_REGEX)
