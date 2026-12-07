## Context

See proposal.md for motivation. Current state:

- `ci.yml` runs lint, type-check, `sqlglot-latest`, the 3.11 unit job (4 duration-balanced shards) and the in-process
  integration job on every PR push and every push to `main`. Their 3.14 twins (shared steps via YAML alias) run when
  `py314-gate` (`expensive-job-gate.yml` → `scripts/expensive_ci_gate.py`) allows: PR opened, never finished, last
  finished with a failure, or own OpenSpec change archived since; always on non-PR events.
- `nightly.yml` (the `nightly` marker tier) runs nightly, by hand, and on PRs per group path gates.
- `integration-{mysql,clickhouse,sqlserver,trino}.yml` and `pg-facade-e2e.yml` are path-gated on PR and on push to
  `main`.
- A PR run checks out `refs/pull/N/merge` (GitHub's merge of head into base). Only `lint` is a required check on
  `main`. The repo has no merge queue.
- Reusable-workflow jobs run inside the caller's run; the jobs API names them `<caller job id> / <job name>` (verified:
  `py314-gate / gate`). The artifacts list (`GET /repos/{repo}/actions/artifacts?name=`) returns `expired` and
  `workflow_run.{id, repository_id, head_repository_id, head_sha, head_branch}` (verified).

No architecture-element principles apply: the LikeC4 model covers `slayer/` only, and this change is in `.github/`,
`scripts/`, `tests/` and docs. The gate script stays stdlib-only.

## Goals / Non-Goals

**Goals:**

- Every tree that lands on `main` from a same-repo PR has passed the full tier, enforced by a required check (D13);
  no tier runs twice on one tree, except where runs of one tree overlap, a record expired, or `main` moved between
  the PR's full pass and its merge (Risks).
- One definition of the full tier for every Python version and trigger.
- A CI description an agent can change CI from safely.

**Non-Goals:**

- `integration-snowflake.yml`, BigQuery, Athena, Databricks: they keep `expensive-job-gate.yml` unchanged.
- `examples.yml`: its nightly run also catches upstream-image drift, which a tree key cannot see.
- `sqlglot-latest`, lint, type-check, the `nightly.yml` groups: unchanged.
- Test selection by import closure: rejected (see D11).
- The post-landing measurement (runner minutes and median PR wall time, two weeks after landing): done on the issue
  after merge, not in this PR.

## Decisions

### D1. The tested-tree key *(user)*

`key = sha256(tier, python, top-level tree entries of the checked-out commit except openspec)`, each entry as
`mode type oid name`. On a PR the checked-out commit is the merge commit, so the key is the tree that would land.

Exclusion form, not an include-list: tests read `architecture/index.yaml` (the law guards), `README.md`,
`CONTRIBUTING.md` and `zensical.toml`, which the issue's include-list missed; a new path falls into the key by default,
so a gap costs an extra run, never a missed one. `openspec/` stays out so an archive-only push hits the key. The only
test reading `openspec/` is `tests/test_contributing_guide.py` (it checks that named `openspec/` paths exist), so it
runs in the fast tier on every PR push.

Alternatives: the issue's include-list (rejected: already incomplete); `openspec/` in the key (rejected: every archive
push would rerun a tree that already passed).

### D2. Recording and lookup *(default, from the issue; codex)*

A `record-tested-tree` job needs every job of the tier, runs only when they all succeeded and the run's head
repository is this repository, and uploads the artifact `tested-tree-<key>` (a tiny file, 90-day retention) through a
shared composite action. Artifacts are readable across branches, unlike caches.

Lookup lists `tested-tree-<key>` artifacts and counts one only if it is not expired and its `workflow_run` is a
well-formed object whose `head_repository_id` and `repository_id` both equal this repository's id. A missing, null or
wrong-typed field disqualifies the artifact *(codex)*. Any API or git error means run.

### D3. Forks never record *(default; codex)*

A `pull_request` run from a fork executes the fork's own workflow files, so a fork could upload a record for any tree.
Fork runs therefore never record, and records from fork runs are ignored. Consequence: a merged fork PR's tree runs
the full tier again on `main`. That is the documented exception to "exactly once" *(codex)*. A trusted relay
(`workflow_run`) was rejected: more attack surface for very few PRs.

### D4. The tier decision *(user; codex)*

One `tiers` gate job in `ci.yml` runs `scripts/expensive_ci_gate.py`, which outputs `full`, `fast` (and the fast
set), and `py314`. First match wins:

1. The `ci-full`/3.11 key is recorded → neither tier runs.
1a. A `labeled` event for any label but `full-ci` → neither tier runs (D13).
1b. The PR carries the `full-ci` label → full (D13).
2. Not a `pull_request` event (push, schedule, `workflow_dispatch`) → full *(codex: covered by tests for each)*.
3. On a PR, from this workflow's earlier runs for the PR (newest first, the current run excluded):
   - the PR was just opened or reopened → full;
   - no earlier run finished the full tier → full;
   - the newest run whose tier (full or fast) finished had a tier job whose conclusion is not exactly `success` →
     full (user: either tier's failure counts; codex: per run, and `neutral`, `stale`, `action_required` count as
     failures); so does a failed full tier in the newest run that finished it *(coderabbit)*;
   - the PR's own OpenSpec change was archived since the newest run that finished the full tier → full.

   A tier's jobs in a run are its expected jobs plus, for the full tier, the dependency-PR 3.14 call's jobs when that
   call ran. A tier job *failed* when its conclusion is anything but `success` or unfinished (`null`, `cancelled`,
   `skipped`); an expected job absent from the run counts as unfinished. A tier "finished" in a run when one of its
   jobs failed, or else when none is unfinished. A failed job counts beside unfinished siblings: fail-fast cancels a
   failing matrix's other shards, and a newer push cancels the run. Runs where the tier only partly passed are looked
   past, jobs are read at their latest attempt, and jobs from different runs are never combined *(codex)*.
4. The fast set (D5) is estimated above one full-tier shard's share → full *(user)*.
5. Otherwise → fast.

Anything the gate cannot determine → full. An archive-only push whose tree already passed hits rule 1 and skips; that
is intended (the issue keeps `openspec/` out of the key for exactly this) *(rejected (codex): "the archive push must
always run full")*.

### D5. The fast tier *(user)*

The fast set is the `tests/**/test_*.py` files added or modified between the merge commit's first parent and the merge
commit that still exist, minus files under the paths `pyproject.toml`'s pytest `addopts` `--ignore`s (`tests/perf/`,
`tests/fixtures/ossie_corpus/`; pytest collects a file named on its command line even under an ignored path) and the
DB-specific files the integration job `--ignore`s, plus `tests/test_contributing_guide.py`. Changes to shared helpers
(`tests/conftest.py`, `tests/_*.py`, non-test files under `tests/fixtures/`) select nothing extra: like source changes, their callers run at the next full-tier point.

One `fast-tier` job runs two passes: unit (`-m "not integration and not nightly"`, `--dist worksteal`) over the whole
set, and integration (`-m "integration and not metabase_e2e and not nightly"`, `--dist loadscope`) over its modules
under `tests/integration/`. The integration setup steps (pinned DuckDB CLI, notebook demo DB) and the integration pass
run only when that subset is non-empty *(codex: decided on the set after exclusions)*. The integration pass treats
pytest exit code 5 (every test deselected by marker, e.g. only `test_metabase_e2e.py` changed) as a pass.

Escalation: the set's estimate sums `tests/shard_durations.json` (median for unrecorded modules, as `tests/_sharding.py`
does); above a quarter of the recorded unit total, the push runs the full tier instead, which is no slower in wall
time and records the key.

### D6. One reusable full tier *(default)*

`.github/workflows/full-tier.yml` (`workflow_call`, input `python-version`) holds the 4 unit shards and the in-process
integration job, replacing the YAML-alias twins. Its jobs appear in the caller's run as `<caller> / unit-tests (N)`
and `<caller> / integration-tests`; the gate's watched names derive from it, and tests use fixtures copied from real
API responses *(codex)*. `nightly.yml`'s `hang-watchdog` path gate watches the new file.

### D7. Python 3.14 *(default)*

Removed from PR and push runs. `nightly.yml` calls `full-tier.yml` with 3.14 on schedule and dispatch, behind a
key-only gate (`ci-full`/3.14), so it skips when `main`'s tree already passed on 3.14. On PRs, `ci.yml` calls it with
3.14 when `tiers` says full and the PR changes dependencies, by `latest-deps.yml`'s rule (`poetry.lock`,
`.github/actions/poetry-env`, or `pyproject.toml` beyond a version-only edit). That rule moves into the gate script so
both workflows use one implementation. It is narrower than the issue's "changes `pyproject.toml`" by the version-only
edit.

### D8. DB workflows *(user)*

`integration-{mysql,clickhouse,sqlserver,trino}.yml` and `pg-facade-e2e.yml` each get a key-only gate (reusable
`tested-tree-gate.yml`; tier = the workflow's file name) and a record job. A hit skips; anything else runs. They keep
their path filters and run on every relevant PR push (no full/fast split).

### D9. `sqlglot-latest` stays on every push *(default)*

The issue does not move it; it costs about three minutes and is a canary for an unpinned dependency.

### D10. The CI description *(user)*

`.github/workflows/README.md`, for the maintainer and for agents changing CI: invariants and their exceptions; what
runs when, with a per-workflow table (file, triggers, jobs, gating); the tier rules in order, their inputs, and where
they live; the key (contents, why `openspec/` is out, why the merge commit); the accepted trade-offs and the rejected
import-closure selection with the numbers that would justify revisiting it; traps (job API names, a called workflow
cannot raise its token's permissions, artifact expiry, fork PRs run their own workflow files, YAML merge keys banned,
`nightly.yml` path gates tracking moved files, a merge queue needs `merge_group` handling first); how to change CI
safely (the pinning tests, replaying rules against past runs, updating the README in the same PR). No issue ids. One
pointer line in `CLAUDE.md`. A test asserts every `.github/workflows/*.yml` is named in its table *(user)*.

### D11. Import-closure selection stays rejected *(user, 2026-12-04)*

Saves 7–15% (the root conftest imports 78% of `slayer`); revisit only if the root conftest stops importing `slayer` at
load time and the core packages are decoupled.

### D12. `skip_specs: true` *(default)*

CI tooling; no behaviour spec changes.

### D13. Merge gate and the `full-ci` label *(user, 2026-12-07)*

`ci.yml` also runs on `labeled`. The `full-ci` label makes every run of the PR full (rule 1b) until removed; adding it
once review converges gives the final pre-merge full run. A run for any other label runs no tier and never cancels the
PR's run in progress (its concurrency group is the run id). A `tree-tested` job in every `ci.yml` run passes only when
`tiers` found the tree recorded or this run's full tier passed (the 3.14 call passing or skipped), so it fails, never
skips, on fast and other-label runs: GitHub counts a skipped required check as passed. `tree-tested` is a required
check on `main`, set in branch protection by an admin (not in the repo). "Require branches up to date" stays off: a
merge whose base moved after its full pass lands an unrecorded tree, and the push to `main` runs the full tier.
Alternatives: `ready_for_review` (needs draft PRs), approval (no self-approval), `workflow_dispatch` (tests the head,
not the merge tree).

### D14. A dependency PR records its 3.14 pass *(user, 2026-12-07)*

`tiers` also outputs the tree's `ci-full`/3.14 key; a `record-tested-tree-py314` job in `ci.yml` records it when
`full-tier-py314` succeeded, so the nightly 3.14 gate skips that tree on `main`.

### D15. Environment skips fail in key-gated workflows *(user, 2026-12-07)*

`integration-{mysql,clickhouse,sqlserver,trino}.yml` and `pg-facade-e2e.yml` set `SLAYER_REQUIRE_LIVE_ENV=1`. With it
set, their suites' skips for an unreachable Docker daemon or a service that never becomes ready fail instead, so a
green job (and its record) means the suite ran. Other skips are unchanged; locally, nothing changes.

## Risks / Trade-offs

- [Deferred coverage: a source or helper change after a green full run gets only the fast tier] → the next full-tier
  point runs it (the archive push at the latest; a failed fast tier makes the next push full). Replay: 14 of 164 such
  pushes later failed.
- [Overlapping runs of one tree both run the full tier (a PR merged while its own run is still going)] → one extra
  run, never a missed one; documented as "at least once" *(codex)*.
- [A record expires after 90 days] → that tree runs again; safe *(codex)*.
- [Fork PRs are tested again on `main`] → D3.
- [A merge queue would land trees outside this scheme] → there is none; the README says to add `merge_group` handling
  before enabling one *(codex)*.
- [`main` moves between a PR's full pass and its merge] → the merge lands an unrecorded tree and the push to `main`
  runs the full tier after landing; "require branches up to date" would close it at the cost of a labelled full run
  per base update (D13).
- [Stale `shard_durations.json` misjudges escalation] → unrecorded modules weigh the median; the file is refreshed
  from CI artifacts as before.

## Migration Plan

Lands as one PR. Rollback is reverting it; records already uploaded are inert artifacts.
