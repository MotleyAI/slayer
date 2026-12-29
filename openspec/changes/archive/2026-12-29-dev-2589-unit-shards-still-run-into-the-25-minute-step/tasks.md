## 1. Baseline

- [x] 1.1 Record the empty-test setup cost before the change: 2,000 parametrized empty tests under `tests/`, single process, median setup in ms from `--store-test-durations` (was 3.8 ms on 2026-12-27). Done when the figure is written into the PR description draft. Delete the probe file afterwards.

## 2. Tests (pr-tests)

- [x] 2.1 Laws, enforcement unchanged. Done when these tests exist and fail before the change:
  - inside a test, each law raises and attributes its violation to that test;
  - outside a test and outside `checked_setup()` the laws are unarmed;
  - session- and module-scoped builds outside `checked_setup()` run unguarded.
- [x] 2.2 By-name copies, count-based. Done when these tests exist and fail before the change:
  - a module imported mid-session that holds a by-name copy of a guarded target is guarded by the next test;
  - a module popped from `sys.modules` and re-imported is re-guarded;
  - an `importlib.reload` of a module holding a copy is re-guarded;
  - guarding an already-guarded target does not wrap it twice;
  - between two tests, no full `sys.modules` scan runs per target (count scans or `_replace` calls).
- [x] 2.3 Extend `tests/test_law_no_statement_reparse.py::test_install_survives_an_import_during_its_module_scan` to the identity cache: a GC-triggered import during the incremental scan is tolerated, and the next test sees the module guarded.
- [x] 2.4 `checked_setup()`: outside a test it arms, collects and fails on a violation in its block; inside an armed test it leaves the violations to the test. Session, module and function paths are each covered.
- [x] 2.5 Align `tests/test_checked_setup.py` as approved (design D4):
  - `lawless` disarms the laws;
  - `_guards()` reports the armed state;
  - `test_the_laws_are_installed_inside_only` keeps its assertions.

  Nothing else in the file changes.
- [x] 2.6 Watchdog labels in `tests/test_hang_watchdog.py`, for `python -m tests._hang_watchdog print DIR`:
  - header only → `in flight when the step stopped`;
  - a full faulthandler dump → `hard timeout`;
  - a `Timeout (` line without a complete thread block → `hard timeout (dump truncated)`;
  - controller and worker deadline dumps → printed as today.
- [x] 2.7 `tests/test_ci_workflows.py`: both `full-tier.yml` and `latest-deps.yml` print hang reports through the helper.

## 3. Implementation (pr-implement)

- [x] 3.1 Implement design D1–D3 in `tests/_statement_render_law.py`, `tests/_emitted_reparse_law.py` and `tests/_one_relation_law.py`: a session install, arming, a copy-site registry, an identity scan of new modules, and idempotent guards. `install(mp)` keeps returning its missing targets. Done when 2.1–2.3 pass.
- [x] 3.2 Rewire the `tests/conftest.py` fixtures: a session-scoped install, and per-test fixtures that clear, arm, disarm in `finally`, then collect and fail. Done when 2.1 passes and the laws' own test modules (`tests/test_law_no_statement_reparse.py`, `tests/test_law_no_emitted_reparse.py`, `tests/test_law_one_relation_per_statement.py`, `tests/test_dev2541_relation_sharing.py`, `tests/test_dev1756_identifier_length.py`) pass.
- [x] 3.3 `tests/_checked_setup.py`: `_laws_installed()` → the armed state (D4). Done when 2.4 and 2.5 pass.
- [x] 3.4 Add the print helper to `tests/_hang_watchdog.py` (D5) and call it from both workflows' "Print hang reports" steps. Update `nightly.yml`'s path gates if they name the files involved. Done when 2.6 and 2.7 pass and `tests/test_nightly_tier.py` passes.
- [x] 3.5 Re-measure the empty-test setup cost as in 1.1 and record before/after in the PR description.
- [x] 3.6 Run the local test scope (`la-affected-tests` plus every module the laws touch: in practice everything under the root conftest is CI's job, so run the law, `checked_setup`, watchdog and workflow test modules plus a sample of storage- and engine-heavy modules), then `ruff`, `basedpyright` and `la-arch-check`. Done when all pass.

## 4. CI and rebalance (pr-review)

- [x] 4.1 After the PR's first full-tier run passes, compare the summed unit durations from its `shard-durations-3.11-*` artifacts and its slowest-shard wall time against `main`'s full-tier runs in the same window. Record both in the PR description and on DEV-2589. The projection is about −35 worker-min, ≈ −2.3 min per shard.
- [ ] 4.2 Get a second full-tier sample by adding the `full-ci` label, and remove it once that run finishes (a job re-run cannot re-upload the `shard-durations-*` artifacts, since `upload-artifact@v4` refuses an existing name in the same run). Refresh `tests/shard_durations.json` from both runs: `gh run download <run-id> -p 'shard-durations-*' -D <dir>/<run-id>`, then `poetry run python -m tests._sharding tests/shard_durations.json <dir>/*/*/shard-durations.json`. Commit it. Done when the next full-tier run's shards are recorded on DEV-2589.
- [x] ~~4.3 After merge, the remaining "done when" item of DEV-2589 ("no unit shard hits the step limit across two weeks of CI") is observed on `main`.~~ Post-merge: tracked on DEV-2589.
