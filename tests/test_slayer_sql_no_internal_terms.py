"""Spec: lang/entry-point › A statement's errors and warnings use no internal term."""

from __future__ import annotations

import re
import threading

import pytest
from pydantic import ValidationError

from slayer.core import errors, syntax
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import refusal
from tests._slayer_sql_fixtures import MODULE_LOOP
from tests._statement_warning_fixtures import INTERNAL_TERM, QUARTER_HOUR, error_text, statement_fixture

quartered = statement_fixture("quartered", granularity=True)
plain = statement_fixture("plain", granularity=False)

UNIT = "'15 minutes'"
UNKNOWN_UNIT = f"SELECT date_trunc({UNIT}, order_date) AS b, COUNT(*) AS n FROM orders GROUP BY 1"
BUILT_IN = ("second", "minute", "hour", "day", "week", "month", "quarter", "year")
NATIVE_BUCKET = f"date_trunc({UNIT}, orders.order_date)"
#: The native query's refusal, pinned whole: a statement's wording must not change it.
NATIVE_ERROR = (
    "Invalid Mode-B expression \"date_trunc('15 minutes', orders.order_date)\": unknown date_trunc() unit "
    "'15 minutes'; use a granularity such as 'month'. Units: second, minute, hour, day, week, week_sunday, month, "
    "quarter, year or a datasource granularity.")
MODE = re.compile(r"\bmode\b", re.IGNORECASE)

#: id → (statement, a piece of the unreadable expression as written).
UNREADABLE = {
    "empty parenthesis": ("SELECT () AS x FROM orders", "()"),
    "empty parenthesis in a condition": ("SELECT id FROM orders WHERE amount > 1 AND ()", "()"),
    "empty list": ("SELECT id FROM orders WHERE amount IN ()", "amount IN ()"),
    "unbalanced, unclosed": ("SELECT id FROM orders WHERE (amount > 1", "("),
    "unbalanced, unopened": ("SELECT id FROM orders WHERE amount > 1)", ")"),
    "reserved function, metric": ("SELECT metric(amount) + 1 AS x FROM orders", "metric"),
    "reserved function, agg": ("SELECT agg(amount, 1) AS x FROM orders", "agg"),
    "function outside the allowed set": ("SELECT id FROM orders WHERE foo(amount) > 1", "foo"),
    "method call": ("SELECT id, amount.foo() AS x FROM orders", "amount.foo"),
    "date_trunc without a value": ("SELECT date_trunc('month') AS b, COUNT(*) AS n FROM orders GROUP BY 1",
                                   "date_trunc('month')"),
    "date_trunc with three arguments": (
        "SELECT date_trunc('month', order_date, 3) AS b, COUNT(*) AS n FROM orders GROUP BY 1",
        "date_trunc('month', order_date, 3)"),
    "date_trunc unit in a condition": (
        f"SELECT id FROM orders WHERE date_trunc({UNIT}, order_date) > '2024-01-01'", UNIT),
    "interval without a unit": ("SELECT id FROM orders WHERE order_date > now() - INTERVAL 'x'", "INTERVAL 'x'"),
    "interval of an unknown unit": ("SELECT id FROM orders WHERE order_date > now() - INTERVAL '3 fortnights'",
                                    "fortnights"),
    "interval call of an unknown unit": ("SELECT id FROM orders WHERE order_date > now() - interval(3, 'fortnight')",
                                         "fortnight"),
    "unknown date part": ("SELECT extract(fortnight FROM order_date) AS x FROM orders", "fortnight"),
    "JSON value": ("SELECT id FROM orders WHERE amount -> 'a' = 1", "->"),
}


async def _refused(engine: SlayerQueryEngine, text: str) -> str:
    return error_text(await refusal(engine, text, errors.SlayerError))


@MODULE_LOOP
async def test_an_unknown_unit_over_a_datasource_with_its_own_granularity(quartered: SlayerQueryEngine) -> None:
    text = await _refused(quartered, UNKNOWN_UNIT)
    assert UNIT in text, text
    assert QUARTER_HOUR in text, text
    for unit in BUILT_IN:
        assert unit in text, (unit, text)
    assert MODE.search(text) is None, text


@MODULE_LOOP
async def test_an_unknown_unit_with_no_datasource_granularity(plain: SlayerQueryEngine) -> None:
    text = await _refused(plain, UNKNOWN_UNIT)
    assert UNIT in text, text
    for unit in BUILT_IN:
        assert unit in text, (unit, text)
    assert QUARTER_HOUR not in text, text
    assert MODE.search(text) is None, text


@MODULE_LOOP
async def test_the_defined_granularity_is_a_unit(quartered: SlayerQueryEngine) -> None:
    response = await quartered.execute_slayer_sql(UNKNOWN_UNIT.replace(UNIT, f"'{QUARTER_HOUR}'"), dry_run=True)
    assert response.sql


@MODULE_LOOP
@pytest.mark.parametrize("case", UNREADABLE)
async def test_every_unreadable_expression(quartered: SlayerQueryEngine, case: str) -> None:
    statement, written = UNREADABLE[case]
    text = await _refused(quartered, statement)
    assert INTERNAL_TERM.search(text) is None, text
    assert written in text, text


@MODULE_LOOP
async def test_a_native_querys_error_is_unchanged(quartered: SlayerQueryEngine, plain: SlayerQueryEngine) -> None:
    query = SlayerQuery.model_validate({"population": "orders", "dimensions": [{"field": NATIVE_BUCKET, "alias": "b"}],
                                        "metrics": [{"metric": "count(orders.*)", "alias": "n"}]})
    for engine in (quartered, plain):
        assert await _native_refusal(engine, query) == NATIVE_ERROR


async def _native_refusal(engine: SlayerQueryEngine, query: SlayerQuery) -> str:
    with pytest.raises(errors.GranularityCallError) as raised:
        await engine.execute(query)
    assert type(raised.value) is errors.GranularityCallError
    return str(raised.value)


def test_a_native_querys_bare_bucket_is_refused_as_before() -> None:
    with pytest.raises(ValidationError) as raised:
        SlayerQuery.model_validate({"population": "orders", "dimensions": [NATIVE_BUCKET]})
    assert NATIVE_BUCKET in str(raised.value)


def test_a_native_read_keeps_its_wording_while_another_thread_reads_a_statement() -> None:
    entered, release, raised = threading.Event(), threading.Event(), []

    def statement() -> None:
        with syntax._statement_wording():
            entered.set()
            release.wait(5)

    def native() -> None:
        try:
            syntax.parse_expr("")
        except ValueError as error:
            raised.append(str(error))

    threads = [threading.Thread(target=statement), threading.Thread(target=native)]
    threads[0].start()
    assert entered.wait(5)
    threads[1].start()
    threading.Timer(0.2, release.set).start()
    for thread in threads:
        thread.join(5)
    assert raised == ["Empty Mode-B expression."]
