## Why

`ci.yml` runs on every push to `main`. Branch protection requires a PR to be up to date, so the tree that lands is
the tree that already passed on the PR. The test tiers know this (`tiers` finds the tree's record and skips them),
but `lint`, `type-check`, `sqlglot-latest` and the billed `bigquery-example` have no such check and rerun on every
merge: about 12 runner-minutes and one billed BigQuery run per merge (run 50271488788).

The structural cause: in `ci.yml` only the tiers ask whether the tree is recorded, so "no work twice on one tree"
holds for the tiers and for nothing else.

## What Changes

- One rule for a push to `main`: a recorded tree runs only `tiers` and `tree-tested`; an unrecorded tree (a direct
  push, a PR merged out of date, a fork PR) runs everything it runs today except `sqlglot-latest`.
- `ci.yml`: `lint`, `type-check` and `bigquery-gate` need `tiers` and run on a PR always, on a push only when the
  tree has no record. The `sqlglot-latest` job leaves the workflow.
- `nightly.yml`: `sqlglot-latest` becomes a path-gated job there. It runs nightly, by hand, and on a PR that changes
  the code reading the `AGG(...)` parse shape, its tests, or the dependency files.
- `.github/workflows/README.md` describes the push rule and every changed trigger.
- The structure tests pin the above. One existing test that reads the job from `ci.yml` reads it from `nightly.yml`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. No specified behaviour changes: the change is CI workflows, their description and their structure tests
(`skip_specs: true`).

## Impact

- `.github/workflows/ci.yml`, `.github/workflows/nightly.yml`, `.github/workflows/README.md`.
- `tests/test_ci_workflows.py`, `tests/test_ossie_schema_drift.py`.
- No change to `scripts/expensive_ci_gate.py`, to the `slayer` package, to `architecture/` or to branch protection
  (the required checks keep the names `lint` and `tree-tested`).
- On a PR, `lint`, `type-check` and the BigQuery gate start after `tiers` (about 12 seconds later).
- DEV-2715 changes the same three CI files for its docs tier; see design.md, decision 11.
