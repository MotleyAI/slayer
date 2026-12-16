## 1. Tests (pr-tests stage; each fails until its section lands)

- [x] 1.1 Gate key tests (`tests/test_expensive_ci_gate.py`, temp git repos): the key changes with any top-level path
  but `openspec/` (incl. `architecture/`, `README.md`, a new root file), not with `openspec/` alone; differs by tier and
  by Python version; is computed from the checked-out commit (a merge commit's tree, not its second parent's)
- [x] 1.2 Record lookup tests, with fixtures copied from a real `GET /actions/artifacts?name=` response: a live
  same-repo artifact hits; expired, fork (`head_repository_id` ≠ repo id), other-repository, and `workflow_run`
  null/missing/wrong-typed artifacts are ignored; an API error means run
- [x] 1.3 Tier-decision tests (D4), each rule and its order: key hit → none (including an archive-only push after a
  full pass); push, schedule, `workflow_dispatch` → full unless the key hits; PR opened/reopened → full; no earlier
  finished full tier → full; newest finished run's tier job not exactly `success` (`failure`, `timed_out`,
  `startup_failure`, `neutral`, `stale`, `action_required`; full or fast tier) → full; own change archived since the last
  finished full tier → full; escalation → full; otherwise fast; undeterminable history/git → full. Histories: runs whose
  tier has no failed job and an unfinished or absent one looked past; a failed tier job counts beside `cancelled` or
  `null` siblings (fail-fast-cancelled shards; a run cancelled by a newer push; fixtures copied from runs 47354849680
  and 47347859689); a failed dependency-PR 3.14 job counts; a re-run attempt whose failed shards now pass makes the
  run clean; jobs of different runs never combined; job fixtures use real API names incl.
  `<caller> / unit-tests (N)`
- [x] 1.4 Fast-set tests: added/modified `tests/**/test_*.py` between the merge commit's first parent and itself;
  deleted files dropped; files under pytest's addopts `--ignore` paths (`tests/perf/`, `tests/fixtures/ossie_corpus/`) and DB-specific integration files excluded; helpers (`tests/conftest.py`, `tests/_*.py`,
  `tests/fixtures/**`) select nothing; `tests/test_contributing_guide.py` always in; the integration subset (modules under
  `tests/integration/` after exclusions) reported separately, empty when only DB-specific files changed; escalation above
  a quarter of the recorded unit total, unrecorded modules weighing the median
- [x] 1.5 Dependency-change rule tests (moved from `latest-deps.yml`): `poetry.lock` or `.github/actions/poetry-env/**`
  changed → true; `pyproject.toml` version-only edit → false; any other `pyproject.toml` edit → true; nothing → false;
  non-PR event → true
- [x] 1.6 Workflow-structure tests (`tests/test_ci_workflows.py`), aligning the existing 3.11/3.14 layout tests: `tiers`
  gate with `actions: read`; full tier called via `full-tier.yml` with 3.11 iff `tiers` says full; `fast-tier` job iff
  fast, with conditional integration setup whose integration pass accepts pytest exit code 5; `record-tested-tree` needs every full-tier job, guarded on success and on
  head repo = repository; the gate's watched names equal the API names derived from `full-tier.yml`; no 3.14 job on PR or
  push except the dependency-PR call; `nightly.yml` calls `full-tier.yml` with 3.14 on schedule/dispatch behind a key-only
  gate; the five DB workflows have a key-only gate and a guarded record job; Snowflake/BigQuery/Athena/Databricks still
  use `expensive-job-gate.yml`; `hang-watchdog` path gate watches `full-tier.yml`; `latest-deps.yml` uses the gate
  script's dependency rule; every `.github/workflows/*.yml` is named in `.github/workflows/README.md`'s table
- [x] 1.7 Codex review of the tests against this plan; fold or record each finding

## 2. Gate script (`scripts/expensive_ci_gate.py`, stdlib only)

- [x] 2.1 Tested-tree key and record lookup (D1, D2); verify 1.1 and 1.2 pass
- [x] 2.2 Per-run tier history and the D4 rules; keep the existing `--workflow/--job` CLI behaviour for
  `expensive-job-gate.yml` callers; verify 1.3 and the existing gate tests pass
- [x] 2.3 Fast set, integration subset and escalation (D5); verify 1.4 passes
- [x] 2.4 Dependency-change rule (D7); verify 1.5 passes
- [x] 2.5 CLI modes for the `tiers` decision and the key-only gate, writing their outputs to `$GITHUB_OUTPUT`; verify
  by the 1.3/1.6 tests driving the CLI

## 3. Workflows

- [x] 3.1 `.github/workflows/full-tier.yml` (D6) from ci.yml's unit and integration steps; YAML aliases gone
- [x] 3.2 Composite action recording a key, and reusable `tested-tree-gate.yml` (key-only gate)
- [x] 3.3 `ci.yml`: `tiers` gate, full-tier call (3.11), dependency-PR 3.14 call, `fast-tier` job, record job;
  `py314-gate` and the 3.14 twins removed
- [x] 3.4 `nightly.yml`: 3.14 full tier on schedule/dispatch behind the key-only gate, plus its record job;
  `hang-watchdog` gate watches `full-tier.yml`
- [x] 3.5 `integration-{mysql,clickhouse,sqlserver,trino}.yml`, `pg-facade-e2e.yml`: key-only gate + record job (D8)
- [x] 3.6 `latest-deps.yml` uses the gate script's dependency rule
- [x] 3.7 Verify 1.6 passes; `actionlint` (if available) and `poetry run ruff check slayer/ tests/` clean

## 4. Docs

- [x] 4.1 `.github/workflows/README.md` per D10; verify the README-table test in 1.6 passes
- [x] 4.2 One pointer line in `CLAUDE.md`

## 5. Verification on the PR

- [x] 5.1 First push: the full tier runs and `record-tested-tree` uploads the artifact; the gate log names the rule
- [ ] 5.2 A test-only follow-up push: the fast tier runs only the changed modules; the full tier is skipped
- [ ] 5.3 Archive push: runs the full tier when the tree last passed only the fast tier; skips both tiers when the
  tree (outside `openspec/`) already has a full pass

## 6. Review-round additions (D13–D15)

- [x] 6.1 Tests: rules 1a/1b; the older-failed-full-baseline rule; `tree-tested` passes only on recorded or full-pass
  runs and never skips; another label's run never cancels; the 3.14 record job; `SLAYER_REQUIRE_LIVE_ENV` turns each
  key-gated suite's environment skips into failures, and the five workflows set it
- [x] 6.2 Gate script: rules 1a/1b, `recorded` and `key-py314` outputs
- [x] 6.3 `ci.yml`: `labeled` trigger, concurrency for other labels, `tree-tested`, `record-tested-tree-py314`
- [x] 6.4 The five key-gated suites and workflows per D15
- [x] 6.5 README: invariants and exceptions, rules 1a/1b, the merge gate and label, `SLAYER_REQUIRE_LIVE_ENV`
- [ ] 6.6 Admin, by hand after merge: add `tree-tested` as a required check on `main`
