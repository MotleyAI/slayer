## 1. Tests (pr-tests, before the merge)

- [x] 1.1 `tests/test_tier2_datasource_storage.py`: make `test_a_datasource_stored_by_1x_loads_unchanged` loop over
      `("type", "host", "schema_name", *NEW_FIELDS)` and add `test_the_1x_document_sets_every_new_field`
      (`set(NEW_FIELDS) <= set(<fixture document>)`). Do not touch the fixture: it arrives with the merge. Verify both
      tests fail on `main`'s hand-written fixture.
- [x] 1.2 `tests/test_tier2_typed_connections.py`: add `test_a_pooled_connection_the_server_dropped_is_replaced`, built
      as design decision 7 says: a SQLite file engine from `disposable_engine`, `connection_policy._install` and
      `engine_factory._attach_connect_failure_listener` with an Oracle datasource and dialect; run one statement; move
      `slayer.sql.connection_policy.monotonic` past `IDLE_PING_SECONDS`; make `engine.dialect.do_ping` raise once;
      assert the next `engine.connect()` returns `SELECT 1`. No `pool_pre_ping`. It passes already (design decision 1);
      verify it does.
- [x] 1.3 `tests/test_moved_module_paths.py`: add `"slayer.sql.errors": "slayer.database.errors"` to `MOVED_MODULES`.
      Verify `test_every_moved_module_path_is_covered` fails for it.
- [x] 1.4 `tests/test_law_removal_tripwire.py`: add `"sql.errors"` to the moved-module names of `PINNED`. Verify the
      pinned-set test fails until the stub exists.

## 2. Merge (pr-implement)

- [x] 2.1 Re-run `git merge-tree --write-tree --name-only origin/main origin/1.x` after `git fetch`; verify `1.x` is
      still `c31edf674` or brings nothing beyond PR 705. Anything else: stop and ask.
- [x] 2.2 `git merge origin/1.x -m "Merge branch 'origin/1.x' into <branch>"` (design, Resolution 1). Verify the
      conflict list is the 51 paths of the dry run.
- [x] 2.3 Resolve as design Resolution 2 to 6: this branch's side for every conflicted path;
      `slayer/sql/dialects/reflection.py` from `origin/main`; 1.x's side for
      `tests/fixtures/stored_datasource_1x_tier2.yaml`; `openspec/specs/sql/execution/spec.md` deleted. Verify no
      conflict marker remains (`git diff --check`).
- [x] 2.4 Write `slayer/sql/errors.py` as the moved-module stub (design Resolution 5). Verify tasks 1.3 and 1.4's tests
      pass.
- [x] 2.5 Add the row `slayer.sql.errors` → `slayer.database.errors` to the "Moved modules" table of
      `docs/upgrading/2.0.md`, after `slayer.sql.engine_factory`. Verify the table renders.

## 3. Specs and verification (pr-implement)

- [x] 3.1 Commit the merge, then run `poetry run python -m scripts.forward_merge_specs --base origin/main --head HEAD`;
      add each entry it prints to `openspec/forward-merge-ledger.yaml` with a reason (design Resolution 6). Verify the
      guard then exits 0.
- [x] 3.2 Verify `git diff origin/main HEAD --stat -- . ":(exclude)openspec"` lists exactly the seven paths of design
      Resolution 7.
- [x] 3.3 Run `poetry run la-arch-check`, `poetry run basedpyright` (ratchet: no new errors; realign the baseline only
      if the ratchet says so) and `poetry run ruff check slayer/ tests/`. Verify all pass.
- [x] 3.4 Run the tests of tasks 1.1 to 1.4 plus the local test scope. Verify all pass.
- [x] 3.5 Show the task 1.2 test is meaningful: in a throwaway edit of `slayer/sql/connection_policy.py`, let the ping
      failure escape the checkout listener unwrapped (a bare `raise` in place of the `DisconnectionError`), verify the
      test fails, and revert the edit.
- [x] 3.6 In the PR description, say that `main` never had the DEV-2544 bug and what pins it (design decision 1), so
      DEV-2544 can be closed when the PR merges. Verify the description names the test.
