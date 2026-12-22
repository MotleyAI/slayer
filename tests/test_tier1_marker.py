"""Spec: compatibility/ossie-compliance › The gate's Tier-1 databases are the datasource types marked Tier-1."""

from __future__ import annotations

from collections.abc import Sequence

from slayer.sql.dialects import SqlDialect, dialect_for_ds_type, tier1_dialects
from tests._compile_fixtures import TIER1_TYPES


def tier1_problems(marked: Sequence[SqlDialect], gate: Sequence[str]) -> list[str]:
    """Each type marked Tier-1 the gate does not run on exactly once, and each gate database not marked Tier-1."""
    problems = []
    for dialect in marked:
        runs = [t for t in gate if t in dialect.ds_type_aliases]
        if len(runs) != 1:
            problems.append(f"{min(dialect.ds_type_aliases)}: marked Tier-1, the gate runs on it {len(runs)} times")
    covered = {alias for dialect in marked for alias in dialect.ds_type_aliases}
    problems += [f"{t}: the gate runs on it, not marked Tier-1" for t in gate if t not in covered]
    return problems


def test_the_gate_runs_on_exactly_the_types_marked_tier1() -> None:
    assert tier1_problems(tier1_dialects(), TIER1_TYPES) == []


def test_motherduck_is_its_own_tier1_type() -> None:
    marked = tier1_dialects()
    assert len(marked) == 15
    assert dialect_for_ds_type("motherduck") in marked
    assert dialect_for_ds_type("duckdb") in marked
    assert dialect_for_ds_type("motherduck") is not dialect_for_ds_type("duckdb")


def test_a_type_inheriting_a_tier1_dialect_is_not_marked_by_inheritance() -> None:
    assert dialect_for_ds_type("athena") not in tier1_dialects()


def test_a_type_promoted_to_tier1_without_the_gate() -> None:
    problems = tier1_problems([*tier1_dialects(), dialect_for_ds_type("databricks")], TIER1_TYPES)
    assert len(problems) == 1
    assert problems[0].startswith("databricks:")


def test_a_gate_database_not_marked_tier1() -> None:
    problems = tier1_problems(tier1_dialects(), (*TIER1_TYPES, "databricks"))
    assert problems == ["databricks: the gate runs on it, not marked Tier-1"]


def test_a_marked_type_the_gate_skips() -> None:
    problems = tier1_problems(tier1_dialects(), tuple(t for t in TIER1_TYPES if t != "presto"))
    assert len(problems) == 1
    assert problems[0].startswith("presto:")
