## Why

The unit suite takes nearly all of CI's runner minutes, and it runs in full on every PR push and again on every push to
`main`. In the two weeks to 2026-12-04 that was 553 PR runs at about 70 runner-minutes each, and 101 pushes to `main` at
about 135 (3.11 plus 3.14). A replay of those runs under the rules below cuts PR unit minutes by about 45%.

Invariant: every tree that lands on `main` has passed the full PR tier exactly once; nothing is tested twice.

## What Changes

- **Tested-tree key.** A key per tier from the checked-out commit's tree (everything but `openspec/`), the Python
  version and the tier. A complete pass records the key as an artifact; a run whose key is recorded skips the tier.
- **Full tier behind the gate.** `scripts/expensive_ci_gate.py`'s rule (PR just opened, never finished, last run
  failed, own change archived since) moves from the 3.14 jobs to the full PR tier (3.11 unit + integration).
- **Fast tier.** Other PR pushes run only the test modules that differ from the base, whole, in one job; a fast set
  larger than one full-tier shard escalates to the full tier.
- **Push to `main`.** An up-to-date merge skips (its tree passed on the PR); anything else runs the full tier.
- **Python 3.14 nightly.** Removed from PR and push runs; runs nightly on `main` (skipped when its tree already passed)
  and on dependency-changing PRs at their full-tier points.
- **One full-tier definition.** A reusable `full-tier.yml` replaces the YAML-alias 3.11/3.14 twins.
- **DB workflows.** `integration-{mysql,clickhouse,sqlserver,trino}.yml` and `pg-facade-e2e.yml` skip a tree whose
  key they recorded.
- **Merge gate.** A required `tree-tested` check passes only on a recorded tree or a full pass in that run; the
  `full-ci` label makes a PR's runs full, for the final pre-merge run.
- **CI description.** A new `.github/workflows/README.md` for the maintainer and agents changing CI, pointed to from
  `CLAUDE.md`, with a test that names every workflow in it.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. CI tooling only: no spec-level behaviour changes, so the change sets `skip_specs: true`.

## Impact

- Affected code:
  - `.github/workflows/` (`ci.yml`, `nightly.yml`, the four `integration-<db>.yml`, `pg-facade-e2e.yml`, new
    `full-tier.yml`, new `tested-tree-gate.yml`, new `README.md`), `.github/workflows/latest-deps.yml` (dependency rule
    moves into the gate script), a new composite action for recording a key;
  - `scripts/expensive_ci_gate.py`;
  - `tests/test_ci_workflows.py`, `tests/test_expensive_ci_gate.py`;
  - `CLAUDE.md` (one pointer line).
- No production code changes.
- Out of scope: `integration-snowflake.yml` (its push and nightly runs are deliberate), `examples.yml`, making the tests
  cheaper (DEV-2576, merged) and the storage-path cost (DEV-2543, DEV-2236).
