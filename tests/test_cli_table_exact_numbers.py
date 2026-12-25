"""``slayer query`` table output shows exact numbers by default: agents copy them (51805 is not 52K)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from slayer.storage.sqlite_conn import open_connection
from tests._cli_inprocess import run_cli_in_process


@pytest.fixture
def store(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "shop.db"
    with open_connection(db) as conn:
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount REAL)")
        conn.executemany("INSERT INTO orders VALUES (?, ?)", [(1, 250000.25), (2, 500.5)])
        conn.commit()
    env = {"SLAYER_STORAGE": str(tmp_path / "store")}
    created = run_cli_in_process(["datasources", "create", f"sqlite:///{db}", "--name", "shop", "--ingest"], env=env)
    assert created.returncode == 0, created.stdout + created.stderr
    return env


_QUERY = json.dumps({"population": "orders", "metrics": ["sum(orders.amount)", "max(orders.id) * 51805"]})


def test_table_cells_are_exact(store: dict[str, str]) -> None:
    result = run_cli_in_process(["query", _QUERY], env=store)
    assert result.returncode == 0, result.stderr
    assert "250500.75" in result.stdout
    assert "103610" in result.stdout
    assert "K" not in result.stdout.splitlines()[2]


def test_abbreviation_is_opt_in(store: dict[str, str]) -> None:
    result = run_cli_in_process(["query", _QUERY, "--abbreviate-numbers"], env=store)
    assert result.returncode == 0, result.stderr
    assert "K" in result.stdout.splitlines()[2]
