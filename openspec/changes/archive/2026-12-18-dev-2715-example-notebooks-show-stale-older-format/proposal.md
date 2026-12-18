## Why

Two example notebooks on `main` show `SlayerStoredUpgradeNeededWarning` ("in an older format") in their saved
outputs, so the published docs would show 2.4.0 users a warning the release no longer gives. Fixing docs is also
needlessly expensive: a PR that changes only `docs/` pays for the whole unit suite and stays blocked on
`tree-tested` until a full-tier point (DEV-2715).

## What Changes

- Every notebook under `docs/examples/` is re-executed on the tree that merges, and its real outputs committed.
- The lightning-talk notebook's dataset store (`docs/examples/09_lightning_talk/slayer_datasets/`) stops being
  tracked. Its ten committed YAMLs are demo-ingest output in an older stored format, and the cause of that
  notebook's ten warnings.
- The BigQuery example's hand-written store (`examples/bigquery/slayer_data/`) is upgraded to the current stored
  format with `slayer storage upgrade`.
- CI gains a **light tier**. A pull request whose merge commit changes only `docs/`, `zensical.toml`, `openspec/`
  and the version in `pyproject.toml` runs the tests that read what it changed, and a pass satisfies `tree-tested`.
- The docs readers and the version readers are two lists in `scripts/expensive_ci_gate.py`. A test that reads
  `docs/` without being listed fails; a test module that names the package version without being listed fails.
- `.github/workflows/README.md` describes the light tier.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. No spec covers CI tiers or example outputs, and no product behaviour changes: `skip_specs: true`.

## Impact

- `docs/examples/**/*.ipynb` (24 notebooks), `docs/examples/09_lightning_talk/` (store untracked, `setup_talk.py`
  docstring), `.gitignore`, `examples/bigquery/slayer_data/`.
- `scripts/expensive_ci_gate.py`, `.github/workflows/ci.yml`, `.github/workflows/README.md`.
- `tests/_docs_readers.py` (new pytest plugin), `tests/conftest.py`, `tests/integration/test_notebooks.py`,
  `tests/test_expensive_ci_gate.py`, `tests/test_ci_workflows.py`, a new test module for the plugin.
- `slayer/core/models.py` changes only the replacement named by two deprecation messages, and the Cube view
  writer changes so a fresh Cube import reloads quietly. DEV-2714 changes `ci.yml`, the workflows README and
  `tests/test_ci_workflows.py` too; whichever PR merges second resolves the three files.
