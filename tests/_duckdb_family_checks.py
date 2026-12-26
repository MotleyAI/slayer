"""Every DuckDB family check, as the ``Test*`` classes each family's suite module collects."""

from __future__ import annotations

from tests._duckdb_family_scenarios import (
    DriftScenarioChecks, IngestionScenarioChecks, NestedValueChecks, ProviderRoundTripChecks, TimeOfDayChecks,
)
from tests._duckdb_family_shared import (
    ArrayAggChecks, BooleanAggregationChecks, CastChecks, ConsecutivePeriodChecks, DateFunctionChecks,
    DottedSchemaFamilyChecks, ExactDecimalChecks, GrammarChecks, JsonCellChecks, LibraryChecks, ListChecks,
    LogicalTypeChecks, PercentileChecks, RepeatedOrderChecks, ReservedAliasChecks, SqlModeRetypeChecks,
    TimeSpineChecks, TimeZoneChecks, WindowChecks, WindowFrameChecks,
)
from tests._non_null_ingestion import NonNullFamilyChecks
from tests._duckdb_family_suite import (
    CrossJoinFirstLastChecks, DerivedChainChecks, DerivedSharedGrainChecks, GreatestLeastNullChecks,
    IngestCommentChecks, IngestionChecks, MedianPercentileChecks, QueryChecks, SchemaDriftChecks,
    SemanticValueChecks, SiblingProtectionChecks, StatAggregationChecks, WindowedFilterChecks,
)

CHECKS: tuple[type, ...] = (
    ProviderRoundTripChecks, TimeOfDayChecks, NestedValueChecks, IngestionScenarioChecks, DriftScenarioChecks,
    QueryChecks, IngestionChecks, IngestCommentChecks, MedianPercentileChecks, StatAggregationChecks,
    WindowedFilterChecks, DerivedChainChecks, CrossJoinFirstLastChecks, SiblingProtectionChecks, SemanticValueChecks,
    DerivedSharedGrainChecks, GreatestLeastNullChecks, SchemaDriftChecks, CastChecks, DateFunctionChecks,
    TimeZoneChecks, LogicalTypeChecks, BooleanAggregationChecks, GrammarChecks, PercentileChecks, LibraryChecks,
    ListChecks, ArrayAggChecks, SqlModeRetypeChecks, WindowChecks, WindowFrameChecks, TimeSpineChecks,
    ConsecutivePeriodChecks, RepeatedOrderChecks, DottedSchemaFamilyChecks, ExactDecimalChecks, ReservedAliasChecks,
    JsonCellChecks, NonNullFamilyChecks,
)


def family_tests(module: str) -> dict[str, type]:
    """A fresh ``Test<Name>`` subclass of each ``<Name>Checks``, owned by ``module``, whose ``family`` fixture picks
    the provider."""
    out = {}
    for check in CHECKS:
        name = f"Test{check.__name__.removesuffix('Checks')}"
        out[name] = type(name, (check,), {"__module__": module, "__qualname__": name})
    return out
