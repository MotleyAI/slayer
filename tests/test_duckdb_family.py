"""The DuckDB family's checks on in-process DuckDB; ``tests/integration/test_integration_motherduck.py`` runs the
same mixins on MotherDuck."""

from __future__ import annotations

import contextlib
import datetime
from typing import Any

import pytest

import tests._duckdb_family as family_module
from slayer.database import engine_factory
from tests._duckdb_family import RUN_PREFIX, FileFamily, motherduck_family, run_database_name, stale_run_databases
from tests._duckdb_family_scenarios import (
    DriftScenarioChecks, IngestionScenarioChecks, NestedValueChecks, ProviderRoundTripChecks, TimeOfDayChecks,
)
from tests._duckdb_family_shared import (
    ArrayAggChecks, BooleanAggregationChecks, CastChecks, ConsecutivePeriodChecks, DateFunctionChecks,
    DottedSchemaFamilyChecks, ExactDecimalChecks, GrammarChecks, JsonCellChecks, LibraryChecks, ListChecks,
    LogicalTypeChecks, PercentileChecks, RepeatedOrderChecks, ReservedAliasChecks, SqlModeRetypeChecks,
    TimeSpineChecks, TimeZoneChecks, WindowChecks, WindowFrameChecks,
)
from tests._duckdb_family_suite import (
    CrossJoinFirstLastChecks, DerivedChainChecks, DerivedSharedGrainChecks, GreatestLeastNullChecks,
    IngestCommentChecks, IngestionChecks, MedianPercentileChecks, QueryChecks, SchemaDriftChecks,
    SemanticValueChecks, SiblingProtectionChecks, StatAggregationChecks, WindowedFilterChecks,
)

NOW = datetime.datetime(2026, 12, 18, 12, 0, tzinfo=datetime.UTC)


@pytest.fixture(scope="module")
def family(tmp_path_factory: pytest.TempPathFactory) -> FileFamily:
    return FileFamily(base=tmp_path_factory.mktemp("duckdb_family"))


class TestProviderRoundTrip(ProviderRoundTripChecks):
    pass


class TestTimeOfDay(TimeOfDayChecks):
    pass


class TestNestedValues(NestedValueChecks):
    pass


class TestIngestionScenario(IngestionScenarioChecks):
    pass


class TestDriftScenario(DriftScenarioChecks):
    pass


class TestQueries(QueryChecks):
    pass


class TestIngestion(IngestionChecks):
    pass


class TestIngestComments(IngestCommentChecks):
    pass


class TestMedianPercentile(MedianPercentileChecks):
    pass


class TestStatAggregations(StatAggregationChecks):
    pass


class TestWindowedFilter(WindowedFilterChecks):
    pass


class TestDerivedChain(DerivedChainChecks):
    pass


class TestCrossJoinFirstLast(CrossJoinFirstLastChecks):
    pass


class TestSiblingProtection(SiblingProtectionChecks):
    pass


class TestSemanticValues(SemanticValueChecks):
    pass


class TestDerivedSharedGrain(DerivedSharedGrainChecks):
    pass


class TestGreatestLeastNull(GreatestLeastNullChecks):
    pass


class TestSchemaDrift(SchemaDriftChecks):
    pass


class TestCast(CastChecks):
    pass


class TestDateFunction(DateFunctionChecks):
    pass


class TestTimeZone(TimeZoneChecks):
    pass


class TestLogicalType(LogicalTypeChecks):
    pass


class TestBooleanAggregation(BooleanAggregationChecks):
    pass


class TestGrammar(GrammarChecks):
    pass


class TestPercentile(PercentileChecks):
    pass


class TestLibrary(LibraryChecks):
    pass


class TestList(ListChecks):
    pass


class TestArrayAgg(ArrayAggChecks):
    pass


class TestSqlModeRetype(SqlModeRetypeChecks):
    pass


class TestWindow(WindowChecks):
    pass


class TestWindowFrame(WindowFrameChecks):
    pass


class TestTimeSpine(TimeSpineChecks):
    pass


class TestConsecutivePeriod(ConsecutivePeriodChecks):
    pass


class TestRepeatedOrder(RepeatedOrderChecks):
    pass


class TestDottedSchemaFamily(DottedSchemaFamilyChecks):
    pass


class TestExactDecimal(ExactDecimalChecks):
    pass


class TestReservedAlias(ReservedAliasChecks):
    pass


class TestJsonCell(JsonCellChecks):
    pass


# --------------------------------------------------------------------------- #
# The run's MotherDuck database (design: a fresh database per run, a 6-hour sweep)
# --------------------------------------------------------------------------- #
def test_a_run_database_is_named_by_its_utc_stamp() -> None:
    assert run_database_name(NOW, suffix="ab12cd34") == f"{RUN_PREFIX}20261218120000_ab12cd34"
    assert run_database_name(NOW) != run_database_name(NOW)


def test_the_sweep_drops_only_run_databases_older_than_six_hours() -> None:
    old = run_database_name(NOW - datetime.timedelta(hours=6, minutes=1), suffix="0a")
    fresh = run_database_name(NOW - datetime.timedelta(hours=5, minutes=59), suffix="0b")
    names = [old, f"{old}_dotted", fresh, f"{fresh}_dotted", "slayer_probe", "my_db",
             f"{RUN_PREFIX}notastamp_0c", f"x{old}", f"{RUN_PREFIX}2026_0d"]
    assert stale_run_databases(names, now=NOW) == [old, f"{old}_dotted"]


class _Admin:
    """A raw endpoint connection: what it was sent, and the databases it lists."""

    def __init__(self, log: list[tuple[str, str]], database: str, owned: list[str]) -> None:
        self._log, self._database, self._owned = log, database, owned

    def __enter__(self) -> _Admin:
        return self

    def __exit__(self, *_exc: object) -> None:
        self._log.append((self._database, "close"))

    def execute(self, statement: Any) -> _Admin:
        self._log.append((self._database, repr(statement)))
        return self

    def fetchall(self) -> list[tuple[str]]:
        return [(name,) for name in self._owned]


@pytest.mark.parametrize("fails", [False, True])
def test_the_run_database_is_swept_created_and_dropped(monkeypatch: pytest.MonkeyPatch, fails: bool) -> None:
    """Sweep the stale run databases, create the run's own; at teardown reset the engines, then drop exactly the run's
    databases (its own and its namespaces')."""
    for key, value in {"TOKEN": "t", "REGION": "eu-central-1", "DATABASE": "admin_db"}.items():
        monkeypatch.setenv(f"SLAYER_MOTHERDUCK_{key}", value)
    stale = run_database_name(datetime.datetime.now(datetime.UTC) - datetime.timedelta(hours=7), suffix="0a")
    log: list[tuple[str, str]] = []
    owned = [stale, "my_db"]
    monkeypatch.setattr(family_module, "connect", lambda *, token, region, database: _Admin(log, database, owned))
    monkeypatch.setattr(engine_factory, "reset_cache", lambda: log.append(("", "reset_cache")))
    with pytest.raises(RuntimeError) if fails else contextlib.nullcontext():
        with motherduck_family() as provider:
            created = provider.database
            assert provider.admin_database == "admin_db"
            setup = list(log)
            assert provider.alone("dotted").database == f"{created}_dotted"
            assert "CREATE DATABASE" in log[-2][1]
            assert repr(f"{created}_dotted") in log[-2][1]
            owned[:] = [stale, "my_db", created, f"{created}_dotted"]
            before_teardown = len(log)
            if fails:
                raise RuntimeError("a failing check")
    assert created.startswith(RUN_PREFIX)
    assert created != stale
    assert all(database == "admin_db" for database, _ in setup)
    statements = [s for _, s in setup if s != "close"]
    assert "md_databases()" in statements[0]
    assert "DROP DATABASE" in statements[1]
    assert repr(stale) in statements[1]
    assert "CREATE DATABASE" in statements[2]
    assert repr(created) in statements[2]
    assert setup[-1] == ("admin_db", "close")
    teardown = log[before_teardown:]
    assert teardown[0] == ("", "reset_cache")
    drops = [s for _, s in teardown if "DROP DATABASE" in s]
    assert len(drops) == 2
    assert repr(created) in drops[0]
    assert repr(f"{created}_dotted") in drops[1]
    assert all(repr(stale) not in d for d in drops)
    assert all("my_db" not in d for d in drops)
    assert teardown[-1] == ("admin_db", "close")
