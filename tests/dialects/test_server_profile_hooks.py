"""Server-profile hooks on ``SqlDialect``: probe statements, tolerant parsing, and the verdicts read from it."""

from __future__ import annotations

from typing import Any

import pytest
from sqlglot import exp

from slayer.sql.dialects import SqlDialect, _ALL_DIALECTS, _DS_TYPE_ONLY_DIALECTS
from slayer.sql.dialects.base import ServerProfile
from slayer.sql.dialects.clickhouse import ClickhouseDialect

CH = ClickhouseDialect()
PROFILE_SQL = "SELECT version(), getSetting('readonly')"


def _profile(version: tuple[int, ...] | None, readonly: int | None) -> ServerProfile:
    return ServerProfile(version=version, readonly=readonly)


class TestInSubqueryHooks:
    def test_default_set_key_unchanged_and_not_global(self) -> None:
        key = exp.column("id", table="j")
        assert SqlDialect().in_subquery_key(key) is key
        assert SqlDialect().global_in_subqueries is False

    def test_clickhouse_set_key_is_nullable(self) -> None:
        assert CH.in_subquery_key(exp.column("id", table="j")).sql(dialect="clickhouse") == "toNullable(j.id)"

    @pytest.mark.parametrize("dialect", [*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS], ids=lambda d: type(d).__name__)
    def test_only_clickhouse_in_subqueries_are_global(self, dialect: SqlDialect) -> None:
        assert dialect.global_in_subqueries is isinstance(dialect, ClickhouseDialect)


class TestProbeStatements:
    def test_default_probes_nothing(self) -> None:
        assert SqlDialect().server_profile_sql() is None

    def test_clickhouse_profile_statement(self) -> None:
        assert CH.server_profile_sql() == PROFILE_SQL


class TestParseServerProfile:
    def test_default_is_empty(self) -> None:
        assert SqlDialect().parse_server_profile(base_row=("25.4.1", 1)) == ServerProfile()

    @pytest.mark.parametrize("dialect", [*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS], ids=lambda d: type(d).__name__)
    def test_every_dialect_takes_every_probe_row(self, dialect: SqlDialect) -> None:
        profile = dialect.parse_server_profile(base_row=None, time_row=None)
        assert isinstance(profile, ServerProfile)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("25.4.1.100", (25, 4, 1)),  # NOSONAR(S1313) — ClickHouse version, not an IP
            ("25.4", (25, 4, 0)),
            ("24.8.14.10459", (24, 8, 14)),
            ("25.4.1-lts", (25, 4, 1)),
            ("v25.4.1", (25, 4, 1)),
        ],
    )
    def test_version_valid(self, raw: str, expected: tuple[int, int, int]) -> None:
        assert CH.parse_server_profile(base_row=(raw, 0)).version == expected

    @pytest.mark.parametrize("raw", ["", "   ", "garbage", None, "abc.def", 25])
    def test_version_unparseable_is_unknown(self, raw: Any) -> None:
        assert CH.parse_server_profile(base_row=(raw, 0)).version is None

    @pytest.mark.parametrize(("raw", "expected"), [(0, 0), (1, 1), (2, 2), ("0", 0), ("1", 1), ("2", 2)])
    def test_readonly_valid(self, raw: Any, expected: int) -> None:
        assert CH.parse_server_profile(base_row=("25.4.1", raw)).readonly == expected

    @pytest.mark.parametrize("raw", [None, "", "abc", object()])
    def test_readonly_unparseable_is_unknown(self, raw: Any) -> None:
        assert CH.parse_server_profile(base_row=("25.4.1", raw)).readonly is None

    @pytest.mark.parametrize("row", [None, (), ("25.4.1",)])
    def test_missing_columns_are_unknown(self, row: Any) -> None:
        profile = CH.parse_server_profile(base_row=row)
        assert profile.readonly is None
        assert profile.correlated_subqueries is None

    def test_full_profile(self) -> None:
        assert CH.parse_server_profile(base_row=("25.8.3.1", "1")) == _profile((25, 8, 3), 1)


class TestTimeoutPermitted:
    def test_default_permits(self) -> None:
        assert SqlDialect().timeout_permitted(ServerProfile()) is True

    @pytest.mark.parametrize(("level", "permitted"), [(0, True), (1, False), (2, True)])
    def test_clickhouse_readonly_levels(self, level: int, permitted: bool) -> None:
        assert CH.timeout_permitted(_profile((24, 8), level)) is permitted
