"""Spec: lang/relations › Every door reports the guess; › A dotted name headed by a field names the field's fix
(every SQL door)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pytest

from tests._dev2172_fixtures import Servers
from tests._slayer_sql_doors import DOORS, door_refusal
from tests._slayer_sql_suggestion_fixtures import TABLES, Shop, shop_datasets, shop_engine
from tests._wire_fixtures import flight_run, pg_error, scott_servers

TEXT = "SELECT SUM(order_total) FROM ordrs"
GUESS = "Did you mean 'orders'?"
DOTTED = "SELECT ordered_at.month AS m, SUM(order_total) AS s FROM orders GROUP BY 1"
FIELD_FIX = "date_trunc('month', ordered_at)"


@pytest.fixture(scope="module")
def shop_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("suggest_doors")

    async def build() -> None:
        async with shop_engine("duckdb", base):
            pass

    asyncio.run(build())
    return base


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with scott_servers(tmp_path_factory.mktemp("suggest_wire"), tables=TABLES,
                       datasets=shop_datasets("duckdb", Shop())) as running:
        yield running


@pytest.mark.parametrize("door", DOORS)
async def test_every_door_reports_the_guess(shop_base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    refusal = await door_refusal(door, shop_base, TEXT, monkeypatch=monkeypatch)
    assert refusal.error == "SlayerSqlRelationError"
    assert GUESS in refusal.text, refusal.text


def test_both_wires_report_the_guess(servers: Servers) -> None:
    simple = pg_error(servers.pg_port, TEXT)
    assert GUESS in (simple.diag.message_primary or ""), simple.diag.message_primary
    with pytest.raises(pa.ArrowInvalid) as flown:
        flight_run(servers.flight_port, TEXT)
    assert "SlayerSqlRelationError" in str(flown.value)
    assert GUESS in str(flown.value)


@pytest.mark.parametrize("door", DOORS)
async def test_every_door_reports_the_field_fix(shop_base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    refusal = await door_refusal(door, shop_base, DOTTED, monkeypatch=monkeypatch)
    assert refusal.error == "SlayerSqlColumnError"
    assert FIELD_FIX in refusal.text, refusal.text
    assert "Did you mean" not in refusal.text, refusal.text


def test_both_wires_report_the_field_fix(servers: Servers) -> None:
    simple = pg_error(servers.pg_port, DOTTED)
    shown = f"{simple.diag.message_primary or ''} {simple.diag.message_hint or ''} {simple.diag.message_detail or ''}"
    assert FIELD_FIX in shown, shown
    with pytest.raises(pa.ArrowInvalid) as flown:
        flight_run(servers.flight_port, DOTTED)
    assert FIELD_FIX in str(flown.value)
