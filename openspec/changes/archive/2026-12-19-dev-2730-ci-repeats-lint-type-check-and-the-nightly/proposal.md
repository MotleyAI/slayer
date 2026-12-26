## Why

A PR push whose tree already passed CI still runs `lint`, `type-check`, every `nightly.yml` group its paths touch and the
other unkeyed PR workflows, so a no-op merge of `main` repeats minutes of work. Separately, SLayer upgrades stored
documents written by 1.x (back to 0.10.2) on every load with no end date; 3.0 should be able to drop those paths.

## What Changes

- `lint` and `type-check` each get their own tested-tree record: `type-check` keyed on the tree without `openspec/`,
  `lint` on the whole tree plus, on a PR, the PR base's and HEAD's merge bases with `1.x` (the forward-merge spec
  guard's inputs). Each skips a recorded tree on a PR and on `main`; a tree recorded before this change runs them once
  more.
- Each `nightly.yml` group, `examples.yml`, `graphql-core.yml`, `latest-deps.yml`, BigQuery and the Snowflake PR run get
  a tested-tree key and record. A PR push of a recorded tree skips them. Scheduled and by-hand runs of the four
  deterministic nightly groups skip a recorded tree too; a job whose result depends on input outside the tree never
  skips a scheduled, by-hand or push-to-`main` run.
- A structural test requires every job of a `pull_request`-triggered workflow to be a deciding job or behind a
  tree-key gate; `.github/workflows/README.md` states the extended invariant.
- Loading a stored document in a pre-2.0 form (a version below the one SLayer 2.0.0 wrote) still upgrades it in
  memory, and its upgrade warning now also reports the path as deprecated, removed in SLayer 3.0, as a `FutureWarning`.
  The pre-2.0 store-opening moves and the embeddings v1 conversion are deprecated the same way. 2.x forms load as today.
- The pre-2.0 stored upgrade paths join the removal tripwire's covered workarounds and the 3.0 removal list in
  `docs/upgrading/2.0.md`.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `compatibility/removal-tripwire`: the pre-2.0 stored-data upgrade paths are marked for removal in 3.0; only 2.x-format
  stored-data upgrade paths stay unmarked.
- `models/stored-upgrade`: a pre-2.0 stored form loads with a deprecation naming SLayer 3.0 and `slayer storage upgrade`.

## Impact

- CI: `.github/workflows/ci.yml`, `nightly.yml`, `examples.yml`, `graphql-core.yml`, `latest-deps.yml`,
  `integration-snowflake.yml`, `.github/workflows/README.md`, `scripts/expensive_ci_gate.py`;
  `tests/test_ci_workflows.py`, `tests/test_expensive_ci_gate.py`.
- Storage: `slayer/storage/migrations.py`, `base.py`, `upgrade.py`, `yaml_storage.py`, `sqlite_storage.py`,
  `sidecar_embedding_store.py`; `slayer/core/warnings.py`, `slayer/core/deprecation.py`; the CLI's `storage upgrade`.
- Tests: the removal tripwire, the deprecation catalogue, the upgrade corpora and released-store tests.
- Docs: `docs/upgrading/2.0.md`, `docs/upgrading/stored-format.md`.
