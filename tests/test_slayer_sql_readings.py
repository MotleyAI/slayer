"""Spec: lang/readings › A refusal with one reading states it as its fix; A forgiving run reads the statement;
A reading is reported as a read_as warning. And lang/entry-point › Forgiving is off unless asked for."""

from __future__ import annotations

import asyncio
import re
import warnings as python_warnings
from typing import Any

import pytest
from pydantic import TypeAdapter

from slayer.core.errors import DistinctDimensionValuesError, MisplacedConstructError, SchemaDriftError
from slayer.core.warnings import AnySlayerWarning
from slayer.engine import slayer_sql
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._list_fix_fixtures import fix_text
from tests._readings_fixtures import (
    BACKEND, BY_BUYER, BY_TIER, CALL, HEAD, READ_AS, READ_E, STILL_REFUSED, TAG_COUNTS, TO_MANY, TO_MANY_READ, VALUE,
    VALUE_READ, assert_fails_alike, assert_read, assert_same_as, failure, forgiving, reading_fixture, readings,
)
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, OSSIE, assert_rows, error, refused, run

model = reading_fixture()

VALUE_PAIR = ("e.value", "e")
#: Each refusal that carries a reading: statement → (error, ``written``, the spelling read, the reading made by hand).
CARRIERS: dict[str, tuple[type[Exception], str, str, str]] = {
    TO_MANY: (DistinctDimensionValuesError, "SUM(orders.amount)", "AGG(SUM(orders.amount))", TO_MANY_READ),
    CALL: (MisplacedConstructError, "UNNEST(tags)", "e",
           "SELECT e AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"),
    VALUE: (error(COLUMN_ERROR), "e.value", "e", VALUE_READ),
    HEAD: (error(COLUMN_ERROR), "buyer.name", "o.buyer.name",
           "SELECT o.buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1"),
}
CARRIER_IDS = ["aggregate over a path", "unnest call", "value member", "relationship head"]
VALID_SQL = ("SELECT tier, SUM(x.amount) AS s FROM customers JOIN (SELECT customer_id, amount FROM orders) x "
             "ON x.customer_id = customers.id GROUP BY 1 ORDER BY 1")
#: Statements refused after a reading: in the lowering, in positional binding, in the engine's checks, in a nested
#: query, and after an aggregate's reading.
STILL_REFUSED_AFTER: dict[str, dict[str, Any]] = {
    STILL_REFUSED: {},
    "SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e WHERE id = $1": {"parameters": [1, 2]},
    "SELECT e.value AS t, cumsum(COUNT(*)) AS c FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1": {},
    "SELECT name FROM customers WHERE id IN (SELECT e.value FROM orders CROSS JOIN UNNEST(buyer.tagz) AS e)": {},
    "SELECT tier, SUM(orders.amount) AS s, no_such FROM customers GROUP BY 1": {},
}
STILL_REFUSED_IDS = ["lowering", "positional binding", "engine checks", "nested query", "after an aggregate"]


def _reading(refusal: BaseException) -> Any:
    """The reading ``refusal`` carries."""
    reading = getattr(refusal, "reading", None)
    assert reading is not None, f"{type(refusal).__name__} carries no reading"
    return reading


# --------------------------------------------------------------------------- #
# A refusal with one reading states it as its fix
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("text", CARRIERS, ids=CARRIER_IDS)
async def test_the_refusal_carries_its_reading_and_states_it_first(model: SlayerQueryEngine, text: str) -> None:
    kind, written, spelling, _ = CARRIERS[text]
    refusal = await failure(model, text, lenient=False)
    assert isinstance(refusal, kind), refusal
    reading = _reading(refusal)
    assert reading.written == written
    assert re.match(rf"{re.escape(spelling)}(?![\w.(])", reading.read_as), reading.read_as
    shown = fix_text(refusal) or str(refusal).partition("suggestion:")[2]
    first = shown.partition(";")[0]
    assert spelling in first, shown


@MODULE_LOOP
@pytest.mark.parametrize("text", CARRIERS, ids=CARRIER_IDS)
async def test_the_reading_made_by_hand_is_not_refused_again(model: SlayerQueryEngine, text: str) -> None:
    """Spec scenario: The reading made by hand is not refused again."""
    kind, written, _, by_hand = CARRIERS[text]
    refusal = await failure(model, text, lenient=False)
    assert isinstance(refusal, kind), refusal
    assert _reading(refusal).written == written
    assert written in text
    read = await run(model, by_hand)
    assert readings(read.warnings) == []


@MODULE_LOOP
async def test_a_refusal_with_no_reading_carries_none(model: SlayerQueryEngine) -> None:
    refusal = await failure(model, "SELECT no_such FROM customers", lenient=False)
    assert getattr(refusal, "reading", None) is None


@MODULE_LOOP
async def test_valid_sql_is_not_read(model: SlayerQueryEngine) -> None:
    """Spec scenario: Valid SQL is not read."""
    await assert_read(model, VALID_SQL, BY_TIER, pairs=[])


# --------------------------------------------------------------------------- #
# A forgiving run reads the statement
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_statement_runs_as_read(model: SlayerQueryEngine) -> None:
    """Spec scenario: A statement runs as read."""
    response = await assert_read(model, VALUE, TAG_COUNTS, pairs=[VALUE_PAIR])
    assert response.columns == ["t", "n"]
    await assert_same_as(model, response, VALUE_READ)


@MODULE_LOOP
async def test_two_readings_in_one_statement(model: SlayerQueryEngine) -> None:
    """Spec scenario: Two readings in one statement."""
    text = "SELECT e.value AS t, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(buyer.tags) AS e GROUP BY 1 ORDER BY 1"
    await assert_read(model, text, TAG_COUNTS, pairs=[("buyer.tags", "orders.buyer.tags"), VALUE_PAIR])


@MODULE_LOOP
async def test_a_reading_written_twice_warns_once(model: SlayerQueryEngine) -> None:
    """Spec scenario: A reading written twice warns once."""
    text = ("SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e WHERE e.value <> 'z' "
            "GROUP BY e.value ORDER BY 1")
    await assert_read(model, text, TAG_COUNTS, pairs=[VALUE_PAIR])


@MODULE_LOOP
@pytest.mark.parametrize("mode", ["dry_run", "explain"])
async def test_a_dry_run_and_an_explain(model: SlayerQueryEngine, mode: str) -> None:
    """Spec scenario: A dry run and an explain."""
    flags = {"dry_run": mode == "dry_run", "explain": mode == "explain"}
    read = await forgiving(model, VALUE, **flags)
    strict = await run(model, VALUE_READ, dry_run=flags["dry_run"], explain=flags["explain"])
    assert read.sql == strict.sql
    assert read.columns == strict.columns
    assert readings(read.warnings) == [VALUE_PAIR]
    if mode == "dry_run":
        assert read.data == []


@MODULE_LOOP
@pytest.mark.parametrize("text", STILL_REFUSED_AFTER, ids=STILL_REFUSED_IDS)
async def test_a_statement_still_refused_reports_its_first_refusal(model: SlayerQueryEngine, text: str) -> None:
    """Spec scenario: A statement still refused reports its first refusal."""
    await assert_fails_alike(model, text, **STILL_REFUSED_AFTER[text])


@MODULE_LOOP
async def test_the_first_refusal_is_the_one_of_the_statement_as_written(model: SlayerQueryEngine) -> None:
    refusal = await assert_fails_alike(model, STILL_REFUSED)
    assert isinstance(refusal, error(COLUMN_ERROR))
    assert READ_E in str(refusal), refusal


@MODULE_LOOP
async def test_a_databases_own_error_is_raised_as_it_is(model: SlayerQueryEngine) -> None:
    text = "SELECT CAST(e.value AS INT) AS t FROM customers CROSS JOIN UNNEST(tags) AS e"
    read_by_hand = text.replace("e.value", "e")
    with pytest.raises(Exception) as strict:  # noqa: PT011 — whatever the database raises, compared below
        await run(model, read_by_hand)
    with pytest.raises(Exception) as read:  # noqa: PT011
        await forgiving(model, text)
    assert type(read.value) is type(strict.value)
    assert str(read.value) == str(strict.value)


@MODULE_LOOP
async def test_a_schema_drift_is_raised_as_it_is(model: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    drift = SchemaDriftError(datasets=["customers"], to_delete=[], original=RuntimeError("gone"))

    async def _drifted(*args: Any, **kwargs: Any) -> Any:
        raise drift

    monkeypatch.setattr(SlayerQueryEngine, "execute", _drifted)
    with pytest.raises(SchemaDriftError) as raised:
        await forgiving(model, VALUE)
    assert raised.value is drift


@MODULE_LOOP
async def test_the_strict_conformance_reads_nothing(model: SlayerQueryEngine) -> None:
    """Spec scenario: The strict conformance reads nothing."""
    text = "SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1"
    refusal = await refused(model, text, COLUMN_ERROR, conformance=OSSIE, forgiving=True)
    assert "o.buyer.name" in fix_text(refusal), refusal


@MODULE_LOOP
@pytest.mark.parametrize("describe", ["describe_slayer_sql", "describe_slayer_sql_parameters"])
async def test_a_description_reads_the_statement_when_asked(model: SlayerQueryEngine, describe: str) -> None:
    text = "SELECT tier, SUM(orders.amount) AS s FROM customers WHERE id > $1 GROUP BY 1"
    described = getattr(slayer_sql, describe)
    if describe == "describe_slayer_sql":
        with pytest.raises(DistinctDimensionValuesError):
            await described(model, text, data_source=None, conformance="slayer")
    read = await described(model, text, data_source=None, conformance="slayer", forgiving=True)
    strict = await described(model, text.replace("SUM(orders.amount)", "AGG(SUM(orders.amount))"), data_source=None,
                             conformance="slayer")
    assert read == strict
    assert len(read) == (1 if describe.endswith("parameters") else 2)


@MODULE_LOOP
async def test_a_conversion_carries_its_readings(model: SlayerQueryEngine) -> None:
    conversion = await slayer_sql.convert(model, VALUE, conformance="slayer", data_source=None, forgiving=True)
    assert readings(conversion.warnings) == [VALUE_PAIR]


# --------------------------------------------------------------------------- #
# A reading is reported as a read_as warning
# --------------------------------------------------------------------------- #
def _read_back(response: SlayerResponse) -> SlayerResponse:
    return SlayerResponse.model_validate(response.model_dump(mode="json"))


@MODULE_LOOP
async def test_the_payload(model: SlayerQueryEngine) -> None:
    """Spec scenario: The payload."""
    text = "SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1"
    payload = {"kind": READ_AS, "written": "e.value", "read_as": "e"}
    with python_warnings.catch_warnings(record=True) as caught:
        python_warnings.simplefilter("always")
        response = await forgiving(model, text)
    assert [w.model_dump(mode="json") for w in response.warnings if w.kind == READ_AS] == [payload]
    emitted = [getattr(w.message, "payload", None) for w in caught]
    assert [p.model_dump(mode="json") for p in emitted if p is not None and p.kind == READ_AS] == [payload]
    assert [w.model_dump(mode="json") for w in _read_back(response).warnings if w.kind == READ_AS] == [payload]
    assert TypeAdapter(AnySlayerWarning).validate_python(payload).model_dump(mode="json") == payload


@MODULE_LOOP
async def test_the_sentence_names_both_spellings(model: SlayerQueryEngine) -> None:
    response = await forgiving(model, HEAD)
    (warning,) = [w for w in response.warnings if w.kind == READ_AS]
    sentence = warning.human_message()
    assert "buyer.name" in sentence.replace("o.buyer.name", ""), sentence
    assert "o.buyer.name" in sentence, sentence
    assert "save" in sentence.lower(), sentence


@MODULE_LOOP
async def test_a_reading_that_adds_a_from_item(model: SlayerQueryEngine) -> None:
    """Spec scenario: A reading that adds a FROM item."""
    response = await forgiving(model, "SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1")
    ((written, read_as),) = readings(response.warnings)
    assert written == "UNNEST(tags)"
    assert re.match(r"e(?!\w)", read_as), read_as
    assert read_as.find("CROSS JOIN UNNEST(tags) AS e") > 0, read_as


@MODULE_LOOP
async def test_a_reading_inside_a_reading(model: SlayerQueryEngine) -> None:
    """Spec scenario: A reading inside a reading."""
    await assert_read(model, "SELECT MAX(buyer.id) AS m FROM orders o CROSS JOIN products p", [(2,)],
                      pairs=[("buyer.id", "o.buyer.id"), ("MAX(buyer.id)", "AGG(MAX(o.buyer.id))")])


# --------------------------------------------------------------------------- #
# lang/entry-point › Forgiving is off unless asked for
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_forgiving_is_off_unless_asked_for(model: SlayerQueryEngine) -> None:
    """Spec scenario: Forgiving is off unless asked for."""
    twin = getattr(model, "execute_slayer_sql_sync")
    for refuse in (model.execute_slayer_sql(TO_MANY), asyncio.to_thread(twin, TO_MANY)):
        with pytest.raises(DistinctDimensionValuesError) as raised:
            await refuse
        assert "AGG(SUM(orders.amount))" in fix_text(raised.value), raised.value
    pair = ("SUM(orders.amount)", "AGG(SUM(orders.amount))")
    await assert_read(model, TO_MANY, BY_TIER, pairs=[pair])
    read = await asyncio.to_thread(twin, TO_MANY, forgiving=True)
    assert_rows(read, BY_TIER, backend=BACKEND)
    assert readings(read.warnings) == [pair]


@MODULE_LOOP
async def test_the_read_rows_are_the_hand_made_statements(model: SlayerQueryEngine) -> None:
    response = await assert_read(model, HEAD, BY_BUYER, pairs=[("buyer.name", "o.buyer.name")])
    await assert_same_as(model, response, CARRIERS[HEAD][3])
