## Why

`1.x` holds PR 705 (DEV-2520), the backport of `main`'s typed-field connections for Databricks, Oracle, Athena, Presto
and Spark; `main` holds `1.x` only up to `d3bb972e9`. Until `1.x` is merged, git does not see the two lines as
joined, and `main` checks a datasource "stored by 1.x" against a hand-written document instead of the one 1.x stores.

## What Changes

This is a logical merge: `main` gains what `1.x` has that it lacks and git sees `1.x` as merged. Nothing of 1.x's
implementation or test detail is ported for its own sake.

- `origin/1.x` is merged into `main`. PR 705 is `main`'s own DEV-2515 code, ported, so every conflict but the ones
  below keeps `main`'s side.
- `tests/fixtures/stored_datasource_1x_tier2.yaml` becomes 1.x's file, the document 1.x stores, and `main`'s storage
  test checks every Tier-2 connection field of the loaded datasource against it.
- A regression test pins that a pooled connection the server dropped is replaced on a datasource whose connecting is
  bounded (DEV-2544). `main` already behaves this way; 1.x's pre-ping guard is not taken (design decision 1).
- `slayer/sql/errors.py`, new on 1.x, is a moved-module stub on `main` naming `slayer.database.errors`, registered
  with the other moved paths in the tests and in `docs/upgrading/2.0.md`.
- 1.x's `sql/execution` requirements are ledgered in `openspec/forward-merge-ledger.yaml`; `main` keeps its own
  wording in `database/execution`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. `main`'s observable behaviour does not change: `database/execution` already specifies "A dead idle connection is
replaced", and `compatibility/removal-tripwire` covers every moved module path generically. The change sets
`skip_specs: true`.

## Impact

- Code: `slayer/sql/errors.py` (new stub). No other production file differs from `origin/main`.
- Tests: `tests/test_tier2_datasource_storage.py`, `tests/fixtures/stored_datasource_1x_tier2.yaml`,
  `tests/test_tier2_typed_connections.py`, `tests/test_moved_module_paths.py`, `tests/test_law_removal_tripwire.py`.
- Docs: one row in the "Moved modules" table of `docs/upgrading/2.0.md`.
- Specs: `openspec/forward-merge-ledger.yaml`; the archived DEV-2520 change arrives as history.
- Architecture: no harness changes; `architecture/python.sql.arc42.md` stays `main`'s.
