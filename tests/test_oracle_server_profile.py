"""Oracle reads its server's major release once per engine through the server-profile probe (spec:
compatibility/ossie-compliance › Oracle runs on every release; python.database.arc42.md §3.5)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import oracledb
import pytest
import sqlglot
from sqlglot import exp

from slayer.database import engine_factory, server_profiles
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import ServerProfile
from tests import _oracle_fake as fake

ORACLE = dialect_for_ds_type("oracle")
#: A release's version text as the server reports it, and the profile version read from it.
RELEASES: list[tuple[str, tuple[int, int, int]]] = [
    ("18.0.0.0.0", (18, 0, 0)),
    ("18.4.0.0.0", (18, 4, 0)),
    ("19.0.0.0.0", (19, 0, 0)),
    ("21.0.0.0.0", (21, 0, 0)),
    ("21.3.0.0.0", (21, 3, 0)),
    ("23.0.0.0.0", (23, 0, 0)),
    ("23.4.0.24.05", (23, 4, 0)),
    (" 23.26.0.0.0 ", (23, 26, 0)),
]


class _Engine:
    """A stand-in engine: the profile cache keys on it weakly."""


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


class TestProbe:
    def test_oracle_probes_its_server(self) -> None:
        assert ORACLE.server_profile_sql() is not None

    def test_the_probe_is_one_oracle_select(self) -> None:
        sql = ORACLE.server_profile_sql()
        assert sql is not None
        assert isinstance(sqlglot.parse_one(sql, read="oracle"), exp.Select)


class TestParse:
    @pytest.mark.parametrize(("text", "version"), RELEASES, ids=[t.strip() for t, _ in RELEASES])
    def test_a_release(self, text: str, version: tuple[int, int, int]) -> None:
        assert ORACLE.parse_server_profile(base_row=(text,)).version == version

    @pytest.mark.parametrize("row", [None, (), (None,), ("",), ("garbage",), ("Oracle",), (object(),)])
    def test_an_unreadable_row_is_an_unknown_version(self, row: Any) -> None:
        assert ORACLE.parse_server_profile(base_row=row).version is None

    def test_parsing_never_raises_on_extra_rows(self) -> None:
        profile = ORACLE.parse_server_profile(base_row=("21.3.0.0.0",), correlated_row=(1,), time_row=(1,))
        assert profile.version == (21, 3, 0)


class TestOncePerEngine:
    def test_three_reads_cost_one_probe(self) -> None:
        sent: list[str] = []

        def first_row(sql: str) -> tuple[Any, ...]:
            sent.append(sql)
            return ("21.3.0.0.0",)

        engine = _Engine()
        profiles = [server_profiles.cached_profile(engine=engine, dialect=ORACLE, first_row=first_row) for _ in range(3)]
        assert sent == [ORACLE.server_profile_sql()]
        assert profiles == [ServerProfile(version=(21, 3, 0))] * 3

    @pytest.mark.parametrize(("release", "major"), [("18.4.0.0.0", 18), ("21.3.0.0.0", 21), ("23.4.0.24.5", 23)])
    def test_a_client_reads_the_release_once(self, monkeypatch: pytest.MonkeyPatch, release: str, major: int) -> None:
        server = fake.install(monkeypatch, version=release)
        probe = ORACLE.server_profile_sql()
        assert probe is not None
        server.answers(probe, columns=[fake.Column(name="VERSION", type_code=oracledb.DB_TYPE_VARCHAR)],
                       rows=[(release,)])
        client = SlayerSQLClient(fake.datasource())

        async def _read() -> list[ServerProfile]:
            try:
                profiles = [await client.server_profile() for _ in range(3)]
                await client.execute("SELECT 1 AS x FROM dual")
                return profiles
            finally:
                await client.aclose()

        try:
            profiles = asyncio.run(_read())
        finally:
            client.close()
        assert [p.version[0] if p.version else None for p in profiles] == [major] * 3
        assert len(server.of(probe)) == 1
