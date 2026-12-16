## Why

Apache Ossie froze its 0.3.0 spec on 2026-12-13 and every layer's alignment has landed; the scheduled Ossie gate must now prove it on every engine, DuckDB included, at the frozen spec, upstream commit `225f0d1`, and the compliance page must name it. Run against upstream since the freeze, the gate breaks at collection on a new wide-table fixture, misses upstream's new grammar lines because some suites read only the vendored copy, and SQL Server still fails one wide-table case.

## What Changes

- The corpus is re-vendored at upstream `main` `225f0d1`, the frozen spec; a re-vendor at a tagged commit records the tag beside it. Every failure a re-vendor shows is fixed in this change, not declared a gap.
- Wide-table and query case scripts name their own fixtures: the gate seeds and runs whatever data and model a script connects to, with no hand-kept fixture list.
- Every test that reads the corpus reads it through the one corpus root.
- The nightly run also runs the gate's in-process suites (SQLite, DuckDB, every dialect's compile check), named in the workflow, on the vendored corpus; a failure on any of them fails the run.
- The scheduled runs read only the vendored corpus: the weekly run against upstream is removed, and SLayer tracks the frozen 0.3.0 spec until it re-vendors at the next release. The drift check compares against the newest upstream release tag instead of `main`; its failure is the signal to re-vendor.
- SLayer's Ossie-validity check refuses chained comparisons in `OSSIE_SQL_2026` (`a = b = c`, `x IS NOT NULL = TRUE`), as the frozen grammar and upstream's validator do. **BREAKING**: a stored document whose portable SQL chains comparisons becomes unloadable with that error.
- The compliance page names the Ossie release by tag and commit and claims Layer 3 on all nine Tier-1 databases; Layer 2 stays not claimed while exact numerics is open.

## Capabilities

### New Capabilities

### Modified Capabilities
- `compatibility/ossie-compliance`: fixtures from the case scripts; one corpus root for every corpus-reading test; the nightly runs the in-process gate suites; no scheduled run fetches upstream; drift tracks the newest release tag; provenance carries the tag; the page names tag and commit; the pinned release has no wide-table or query-case gap.
- `models/semantic-model-documents`: the native validity check refuses chained comparisons in `OSSIE_SQL_2026`.
- `queries/expression-grammar`: comparison-level operators do not chain in Mode B (pins the existing refusal).

## Impact

- `.github/workflows/ossie-compliance.yml`, `.github/workflows/ossie-schema-drift.yml`, `.github/actions/ossie-upstream/action.yml` (deleted), `.github/workflows/README.md`.
- `scripts/ossie_schema_drift.py` (release-tag resolution, `tag` in the provenance; the `--newest-release` mode, used only by the deleted action, removed).
- `tests/fixtures/ossie_corpus/` (re-vendored), the gate harness (`tests/_ossie_gate*.py`, `tests/_ossie_case_scripts.py`, `tests/_dev2217_fixtures.py`, `tests/_dev2243_fixtures.py`), `tests/conftest.py`, and every corpus-reading test.
- `slayer/core/ossie_validity.py` (chained comparisons).
- `docs/interfaces/ossie-compliance.md`, `docs/concepts/expressions.md`.
