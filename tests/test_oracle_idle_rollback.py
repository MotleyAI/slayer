"""An Oracle connection returned without a transaction is not rolled back: one request per statement (spec:
database/execution; python.database.arc42.md §3.5)."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from tests import _oracle_fake as fake


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _rollbacks(monkeypatch: pytest.MonkeyPatch, *, open_transaction: bool) -> int:
    server = fake.install(monkeypatch)
    calls: list[int] = []
    monkeypatch.setattr(fake.FakeConnection, "transaction_in_progress", open_transaction, raising=False)
    monkeypatch.setattr(fake.FakeConnection, "rollback", lambda self: calls.append(self.number))
    client = SlayerSQLClient(fake.datasource())
    try:
        for n in range(3):
            assert client.execute_sync(f"SELECT {n} AS x FROM dual").rows == [{"x": 1}]
    finally:
        client.close()
    assert server.connections
    return len(calls)


def test_a_connection_without_a_transaction_is_not_rolled_back(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _rollbacks(monkeypatch, open_transaction=False) == 0


def test_a_connection_with_a_transaction_is_rolled_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """Before 23ai each read starts ``SET TRANSACTION READ ONLY``: that transaction is ended on return."""
    assert _rollbacks(monkeypatch, open_transaction=True) >= 3
