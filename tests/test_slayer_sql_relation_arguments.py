"""Spec: lang/relations › Arguments after a relation name the variables setting."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import pytest_asyncio

from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests._list_fix_fixtures import LIST_DS, fix_text, list_engine, refusal
from tests._slayer_sql_doors import DOORS, door_refusal
from tests._slayer_sql_fixtures import MODULE_LOOP, SYNTAX_ERROR, error, parse_statement, result_rows, run
from tests._slayer_sql_surfaces import open_store
from tests._wire_fixtures import flight_run, pg_error

CALLED = "SELECT * FROM bench.tier_revenue(tier = 'gold')"
SETTING = "WITH (variables = ("
FIX = f"{SETTING}tier = 'gold'))"
#: ``tier_revenue``: orders' revenue for the customers of ``{tier}``, ``silver`` unless set.
TIER_REVENUE = {
    "name": "tier_revenue", "data_source": LIST_DS, "query_variables": {"tier": "silver"},
    "source_queries": [{"population": "orders", "dimensions": [{"field": "orders.customers.tier", "alias": "tier"}],
                        "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}],
                        "filters": ["orders.customers.tier = '{tier}'"]}]}


def _syntax_refusal(text: str, *, after: str = "tier_revenue") -> Any:
    """The parser's syntax error for ``text``, at the parenthesis after the relation name ``after``."""
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(text)
    assert getattr(raised.value, "position") == text.index(f"{after}(") + len(after), raised.value
    return raised.value


# --------------------------------------------------------------------------- #
# The parser
# --------------------------------------------------------------------------- #
def test_a_saved_query_called_with_its_variable_is_refused_at_the_parenthesis() -> None:
    assert FIX in fix_text(_syntax_refusal(CALLED))


@pytest.mark.parametrize("pairs", ["tier = 'gold'", "tier = 'gold', floor = 3", "rate = 1.5", "active = TRUE"],
                         ids=["text", "two pairs", "decimal", "boolean"])
def test_name_and_literal_pairs_are_carried_as_written(pairs: str) -> None:
    refused = _syntax_refusal(f"SELECT * FROM tier_revenue({pairs})")
    assert f"{SETTING}{pairs}))" in fix_text(refused), fix_text(refused)


def test_a_trailing_comment_stays_out_of_the_fix() -> None:
    refused = _syntax_refusal("SELECT * FROM tier_revenue(tier = 'gold' -- the chosen tier\n)")
    assert FIX in fix_text(refused), fix_text(refused)


#: Arguments that are not all ``<name> = <literal>`` → a value the fix must not carry.
NOT_PAIRS = {"'gold'": "'gold'", "tier": "tier", "tier = other": "other", "tier = 'a' || 'b'": "'a'",
             "tier = 'gold', 3": "'gold'", "": "()"}


@pytest.mark.parametrize("arguments", NOT_PAIRS, ids=["literal", "name", "column", "expression", "mixed", "empty"])
def test_arguments_that_are_not_name_and_literal_pairs(arguments: str) -> None:
    fix = fix_text(_syntax_refusal(f"SELECT * FROM bench.tier_revenue({arguments})"))
    assert SETTING in fix, fix
    assert NOT_PAIRS[arguments] not in fix, fix


#: Statement → the relation name its parenthesis follows, in each place one stands in ``FROM``.
PLACES = {
    "SELECT * FROM tier_revenue(tier = 'gold')": "tier_revenue",
    'SELECT * FROM "tier_revenue"(tier = \'gold\') AS t': '"tier_revenue"',
    "SELECT * FROM lists.tier_revenue(tier = 'gold') t WHERE t.revenue > 0": "tier_revenue",
    "SELECT COUNT(*) AS n FROM customers c JOIN tier_revenue(tier = 'gold') t ON t.tier = c.tier": "tier_revenue",
    "SELECT COUNT(*) AS n FROM customers CROSS JOIN tier_revenue(tier = 'gold')": "tier_revenue",
    "WITH t AS (SELECT * FROM tier_revenue(tier = 'gold')) SELECT * FROM t": "tier_revenue",
    "SELECT n FROM (SELECT COUNT(*) AS n FROM tier_revenue(tier = 'gold')) AS t": "tier_revenue",
}


@pytest.mark.parametrize("text", PLACES, ids=["bare", "quoted", "qualified and aliased", "joined", "cross joined",
                                              "cte", "subquery"])
def test_each_relation_name_in_from(text: str) -> None:
    refused = _syntax_refusal(text, after=PLACES[text])
    assert FIX in fix_text(refused), fix_text(refused)


AS_BEFORE = [
    "SELECT LEFT(name, 1) FROM customers",
    "SELECT e FROM customers CROSS JOIN UNNEST(tags) AS e",
    "SELECT n FROM (SELECT COUNT(*) AS n FROM customers) AS t",
    "SELECT COUNT(*) AS n FROM orders JOIN customers ON (customers.id = orders.customer_id)",
    "SELECT COUNT(*) AS n FROM orders JOIN customers USING (id)",
    "SELECT name FROM customers WHERE id IN (1, 2)",
    "SELECT c.name FROM customers AS c WHERE (c.id = 1)",
    "SELECT * FROM tier_revenue WITH (variables = (tier = 'gold'))",
]
AS_BEFORE_IDS = ["function", "unnest", "derived table", "on", "using", "in", "where", "variables setting"]


@pytest.mark.parametrize("text", AS_BEFORE, ids=AS_BEFORE_IDS)
def test_shapes_parse_as_before(text: str) -> None:
    assert parse_statement(text) is not None


# --------------------------------------------------------------------------- #
# The engine
# --------------------------------------------------------------------------- #
@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bench(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The list engine with the query-backed dataset ``tier_revenue``."""
    async with list_engine(tmp_path_factory.mktemp("relation_arguments")) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(TIER_REVENUE))
        yield engine


@MODULE_LOOP
@pytest.mark.parametrize("text", [CALLED, "SELECT * FROM tier_revenue(tier = 'gold')"], ids=["unknown", "saved"])
async def test_a_saved_query_called_with_its_variable(bench: SlayerQueryEngine, text: str) -> None:
    refused = await refusal(bench, text, error(SYNTAX_ERROR))
    assert refused.position == text.index("(")
    assert FIX in fix_text(refused), fix_text(refused)


@MODULE_LOOP
async def test_arguments_that_are_no_pairs_name_the_setting_alone(bench: SlayerQueryEngine) -> None:
    refused = await refusal(bench, "SELECT * FROM bench.tier_revenue('gold')", error(SYNTAX_ERROR))
    assert SETTING in fix_text(refused), fix_text(refused)
    assert "'gold'" not in fix_text(refused), fix_text(refused)


@MODULE_LOOP
@pytest.mark.parametrize(("setting", "want"), [("", [("silver", 20.0)]), (f" {FIX}", [("gold", 10.0)])],
                         ids=["its default", "the fix as named"])
async def test_the_variables_setting_reads_the_saved_query(bench: SlayerQueryEngine, setting: str,
                                                           want: list[tuple[Any, ...]]) -> None:
    assert result_rows(await run(bench, f"SELECT * FROM tier_revenue{setting}")) == want


@MODULE_LOOP
@pytest.mark.parametrize("text", AS_BEFORE[:7], ids=AS_BEFORE_IDS[:7])
async def test_shapes_read_as_before(bench: SlayerQueryEngine, text: str) -> None:
    assert (await run(bench, text)).data


# --------------------------------------------------------------------------- #
# Every SQL door
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def bench_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A stored copy of ``bench`` for the doors."""
    base = tmp_path_factory.mktemp("relation_argument_doors")

    async def build() -> None:
        async with list_engine(base) as engine:
            await engine.save_dataset(SlayerDataset.model_validate(TIER_REVENUE))

    asyncio.run(build())
    return base


@pytest.fixture(scope="module")
def servers(bench_base: Path) -> Iterator[Servers]:
    storage = open_store(bench_base)
    datasource = asyncio.run(storage.get_datasource(LIST_DS))
    assert datasource is not None
    with serve(FacadeStore(storage=storage, datasource=datasource)) as running:
        yield running


@pytest.mark.parametrize("door", DOORS)
async def test_every_door_reports_the_variables_setting(bench_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                        door: str) -> None:
    refused = await door_refusal(door, bench_base, CALLED, monkeypatch=monkeypatch)
    assert refused.error == SYNTAX_ERROR
    assert FIX in refused.text, refused.text


def test_both_wires_report_the_variables_setting(servers: Servers) -> None:
    simple = pg_error(servers.pg_port, CALLED)
    shown = f"{simple.diag.message_primary or ''} {simple.diag.message_hint or ''} {simple.diag.message_detail or ''}"
    assert FIX in shown, shown
    with pytest.raises(pa.ArrowInvalid) as flown:
        flight_run(servers.flight_port, CALLED)
    assert SYNTAX_ERROR in str(flown.value)
    assert FIX in str(flown.value)
