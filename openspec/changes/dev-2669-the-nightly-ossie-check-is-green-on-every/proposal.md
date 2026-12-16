## Why

Apache Ossie froze its 0.3.0 spec on 2026-12-13 and every layer's alignment has landed; the scheduled Ossie gate must now prove it on every engine, DuckDB included, at the frozen spec pinned to the 0.3.0 release candidate, and the compliance page must name that release. Run against upstream since the freeze, the gate breaks at collection on a new wide-table fixture, misses upstream's new grammar lines because some suites read only the vendored copy, and SQL Server still fails one wide-table case.

## What Changes

- The corpus is re-vendored at upstream `main` now and at the 0.3.0 RC1 tag (or the release, if out) before the pull request opens; the provenance names the tag beside the commit. Every failure a re-vendor shows is fixed in this change, not declared a gap.
- Wide-table and query case scripts name their own fixtures: the gate seeds and runs whatever data and model a script connects to, with no hand-kept fixture list.
- Every test that reads the corpus reads it through the one corpus root, and is selected for the scheduled runs automatically by a marker derived from its imports.
- The nightly run also runs the in-process suites (SQLite, DuckDB, every dialect's compile check, the corpus suites) on the vendored corpus; a failure on any of them fails the run.
- The weekly run and the drift check compare against the newest upstream release tag instead of `main`; a run by hand may still name `main`.
- SLayer's Ossie-validity check refuses chained comparisons in `OSSIE_SQL_2026` (`a = b = c`, `x IS NOT NULL = TRUE`), as the frozen grammar and upstream's validator do. **BREAKING**: a stored document whose portable SQL chains comparisons becomes unloadable with that error.
- A query that orders by the same value twice orders by it once, so a field selected bare and aliased answers on SQL Server (closes DEV-2677).
- The compliance page names the Ossie release by tag and commit and claims Layer 3 on all nine Tier-1 databases; Layer 2 stays not claimed while exact numerics is open.

## Capabilities

### New Capabilities

### Modified Capabilities
- `compatibility/ossie-compliance`: fixtures from the case scripts; one corpus root for every corpus-reading test and marker selection; the nightly runs the in-process suites; weekly and drift track the newest release tag; provenance carries the tag; the page names tag and commit; the pinned release has no wide-table or query-case gap.
- `models/semantic-model-documents`: the native validity check refuses chained comparisons in `OSSIE_SQL_2026`.
- `queries/expression-grammar`: comparison-level operators do not chain in Mode B (pins the existing refusal).
- `queries/result-order`: an order key repeating an earlier key's value is not ordered again.

## Impact

- `.github/workflows/ossie-compliance.yml`, `.github/workflows/ossie-schema-drift.yml`, `.github/actions/ossie-upstream/action.yml`, `.github/workflows/README.md`.
- `scripts/ossie_schema_drift.py` (release-tag resolution, `tag` in the provenance).
- `tests/fixtures/ossie_corpus/` (re-vendored), the gate harness (`tests/_ossie_gate*.py`, `tests/_ossie_case_scripts.py`, `tests/_dev2217_fixtures.py`, `tests/_dev2243_fixtures.py`), `tests/conftest.py`, and every corpus-reading test.
- `slayer/core/ossie_validity.py` (chained comparisons), the result-order emission in `slayer/sql/` (repeated order keys).
- `docs/interfaces/ossie-compliance.md`, `docs/concepts/expressions.md`.
