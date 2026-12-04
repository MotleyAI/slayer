## Why

The unit suite takes nearly all of CI's runner minutes: one Python 3.11 run costs about 70 runner-minutes, and CI runs
on every PR push. The summed unit-test duration is 14,365 s (median of five `main` runs). Most of it is test-side cost:
every test builds its own seeded database and store, matrices cross axes their specs never asked for, and a few rarely
touched tooling and pre-1.0 suites run on every push.

## What Changes

- **Measurement**: the sharding recorder also writes per-test durations by phase into the CI artifact.
- **A `nightly` test tier**: runs nightly on `main` and on PRs that touch its paths, in four groups:
  - the 0.10.2 upgrade corpus;
  - the hang watchdog;
  - the release gate;
  - the SQLite half of every SQLite/DuckDB test pair.

  The Ossie gate suites the compliance spec requires on PRs stay on PRs on both backends.
- **Approved reductions**:
  - the OSI round-trip matrix, batched;
  - five merges in the old-store tests;
  - eight matrix modules: emission batched per dialect, and duplicate executions merged.
- **Mechanical speed-ups**:
  - copy-on-use templates for the shared seeded-engine and access-store builders;
  - a per-process store cache for dry-run SQL generation;
  - module-scoped engines for read-only modules;
  - run-wide demo and corpus artefacts;
  - cheaper subprocess fakes, server poll intervals and teardown collection.
- `tests/shard_durations.json` refreshed. No test loses what it asserts, except the reductions the user approved.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. Test and CI tooling only: no spec-level behaviour changes, so the change sets `skip_specs: true`.

## Impact

- Affected code:
  - `tests/` (conftest, `_sharding.py`, `_engine_helpers.py`, `_dataset_access_fixtures.py`, about 45 test modules and
    their fixture helpers);
  - `.github/workflows/ci.yml`, plus a new `.github/workflows/nightly.yml`;
  - `pyproject.toml` (marker).
- No production code changes.
- The production per-query and storage costs found on the way are tracked separately:
  - DEV-2580: planner-side per-query cost, on `main`;
  - DEV-2236: storage read path, on the stored-format stack;
  - DEV-2543: per-save cost on the stored-format stack.
- The Trino gap in the date-function goldens is tracked in DEV-2581.
