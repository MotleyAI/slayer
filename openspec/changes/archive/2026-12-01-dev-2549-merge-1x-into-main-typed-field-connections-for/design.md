## Context

See proposal.md. The source plan is the "Forward merge to `main`" section of
`openspec/changes/archive/2026-12-01-dev-2520-backport-to-1x-databricks-oracle-athena-presto/design.md` (on `1.x`;
on `main` once merged), amended by the decisions below. Earlier merges of this kind: DEV-2469 and DEV-2471.

Facts measured at planning (`origin/main` `487c2de4f`, `origin/1.x` `c31edf674`):

- `git merge-tree --write-tree --name-only origin/main origin/1.x` conflicts in 51 paths: 26 content, 24 add/add and
  1 modify/delete (`openspec/specs/sql/execution/spec.md`).
- Outside those and the archived change, the merged tree differs from `origin/main` in two paths only:
  `slayer/sql/dialects/reflection.py` (auto-merged, then defines `is_untyped_sa_type` twice) and
  `slayer/sql/errors.py` (new on 1.x).
- `main` loads 1.x's `tests/fixtures/stored_datasource_1x_tier2.yaml` through YAML and SQLite storage with every
  field of `NEW_FIELDS` unchanged and the stored document untouched (probe).
- `main` does not have the DEV-2544 bug (probe, decision 1).

Principles that bind this change:

- database 5 (one request per statement): no engine pings on every checkout, so 1.x's pre-ping guard has nothing to
  guard on `main`.
- database 3 (one engine owner): the new test builds its engine through `tests._engine_helpers.disposable_engine`.
- storage 3 (versioned persistence): `DatasourceConfig` stays at version 4; a version-2 document loads unchanged.
- system 1 and 2: `slayer/sql/errors.py` belongs to the `sql` node and imports only `slayer.core.deprecation`, as
  `slayer/sql/client.py` does; no model change.
- sql 2: `main`'s wording, with its Ossie clause, is kept; no arc42 or model file is edited.

## Goals / Non-Goals

**Goals:**

- git sees `1.x` as merged into `main`.
- `main` checks the document 1.x stores, field by field.
- The DEV-2544 behaviour is pinned on `main` by a test of `main`'s own mechanism.

**Non-Goals:**

- Porting 1.x's implementation or tests: 1.x's pre-ping guard, its pre-ping test, and its
  `test_the_stored_document_is_the_one_main_loads` (it saves on the running line; `main` stores version 4).
- DEV-2545 (seven review follow-ups) and DEV-2546 (SQL Server skips TLS certificate checks): fixed on `main` in their
  own PRs.
- Any change to `main`'s specs, arc42 files or architecture model.

## Resolution

1. **Merge.** `git merge origin/1.x` with the message `Merge branch 'origin/1.x' into <branch>`; never rebase. Commit
   the stage-2 test edits first, so "this branch's side" of a conflicted test file already carries them.
2. **Keep this branch's side** for every conflicted path not named in steps 3 to 6, and restore
   `slayer/sql/dialects/reflection.py` from `origin/main`. `.basedpyright/baseline.json` is `main`'s, realigned by the
   type-check ratchet only if it reports a change.
3. **Storage check.** `tests/fixtures/stored_datasource_1x_tier2.yaml` is 1.x's file.
   `tests/test_tier2_datasource_storage.py` is this branch's file: `main`'s (version 4, its `_store_raw`), with
   `test_a_datasource_stored_by_1x_loads_unchanged` comparing `("type", "host", "schema_name", *NEW_FIELDS)` and
   `test_the_1x_document_sets_every_new_field` added.
4. **Dropped connections.** `slayer/database/engine_factory.py` is `main`'s, unchanged.
   `tests/test_tier2_typed_connections.py` is this branch's file: `main`'s plus the regression test of decision 1.
5. **`slayer/sql/errors.py`** becomes `raise_moved("slayer.sql.errors", "slayer.database.errors", removal="3.0")`,
   shaped like `slayer/sql/client.py`.
6. **Specs.** The archived DEV-2520 change comes in as history. `openspec/specs/sql/execution/spec.md` is resolved
   as deleted. `python -m scripts.forward_merge_specs --base origin/main --head HEAD` then reports 1.x's
   requirements; each gets the entry the guard prints in `openspec/forward-merge-ledger.yaml`, with a reason (`main`
   keeps its own wording in `database/execution`, read-only Oracle included). 1.x wording is never copied into
   `main`'s specs.
7. **Verify.** `git diff origin/main HEAD --stat` is empty outside `openspec/` and these paths:
   `tests/fixtures/stored_datasource_1x_tier2.yaml`, `tests/test_tier2_datasource_storage.py`,
   `tests/test_tier2_typed_connections.py`, `tests/test_moved_module_paths.py`,
   `tests/test_law_removal_tripwire.py`, `slayer/sql/errors.py`, `docs/upgrading/2.0.md`.

## Decisions

1. **`main` does not take 1.x's pre-ping guard or its test; it pins its own behaviour instead.** Options: (A) no
   guard, a `main`-native regression test; (B) the guard and 1.x's test, as the issue first said; (C) both. Taken: A.
   1.x's guard matters only on an engine built with `pool_pre_ping=True`. `main` builds none
   (`test_no_engine_pings_on_every_checkout`); its liveness check is the after-idle ping, a pool `checkout` listener
   that raises `DisconnectionError` and never reaches the connect-failure `handle_error` listener. Probe on `main`: a
   SQLite engine carrying the connection policy and the Oracle connect-failure listener, idle past the limit, whose
   first ping raises, replaces the connection and returns `SELECT 1`; the same engine built with
   `pool_pre_ping=True` fails as `DatabaseUnavailable`. On `main` the guard would be unreachable and 1.x's test would
   test an engine `main` never builds. `(user)`
2. **This is a logical merge.** `main` gains what 1.x has that it lacks and git sees 1.x as merged; 1.x's
   implementation and test detail is not ported for its own sake. `(user)`
3. **`slayer.sql.errors` is a moved-module stub, registered like the others.** Options: (A) the stub plus a row in
   `MOVED_MODULES` (`tests/test_moved_module_paths.py`) and in the "Moved modules" table of `docs/upgrading/2.0.md`;
   (B) no such file on `main`. Taken: A, so an import of the 1.x path fails naming its new location, as every other
   moved 1.x path does. `(user)`
4. **The stub is pinned in the removal tripwire.** `tests/test_law_removal_tripwire.py` requires every
   `removal="3.0"` site to match an entry of `PINNED`; `"sql.errors"` joins its moved-module list. `(codex)`
5. **No spec delta; `skip_specs: true`.** `database/execution` already has "A dead idle connection is replaced" and
   `compatibility/removal-tripwire` covers moved paths generically. `(default)`
6. **`test_the_1x_document_sets_every_new_field` is taken from 1.x.** It keeps the cross-line check complete when a
   field joins `NEW_FIELDS`; it is part of the check `main` lacks, not 1.x detail. `(default)`
7. **The regression test's engine is built by hand.** `disposable_engine` plus `connection_policy._install` and
   `engine_factory._attach_connect_failure_listener`, with an Oracle datasource and dialect over a SQLite file: the
   factory attaches the listener only where the dialect bounds connecting, and no such type runs in-process. `(default)`
8. **Every other point is the issue's plan unchanged** (keep `main`'s side, the ledger, the verification list).
   `(default)`

### Existing tests aligned with this plan

- `tests/test_tier2_datasource_storage.py`: `test_a_datasource_stored_by_1x_loads_unchanged` compares every field of
  `NEW_FIELDS` (issue, step 3). `(user)`
- `tests/test_moved_module_paths.py`: one row in `MOVED_MODULES` (decision 3). `(user)`
- `tests/test_law_removal_tripwire.py`: one name in `PINNED`'s moved-module list (decision 4). `(codex)`

## Risks / Trade-offs

- [The connect-failure listener differs by one line between the lines] → a later 1.x-to-`main` merge that touches it
  conflicts there again and keeps `main`'s side.
- [The regression test passes before and after the merge] → it is a pin, not a fix; pr-implement checks it is
  meaningful by a throwaway mutation (tasks 3.5).
- [`1.x` moves before the merge] → re-run the dry run; anything beyond PR 705 is a stop-and-ask.
