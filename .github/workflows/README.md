# CI

How the workflows here decide what runs, for anyone changing them, agents included. `tests/test_ci_workflows.py`
and `tests/test_expensive_ci_gate.py` pin the structure and the rules below. Change this file in the same PR as the
workflows it describes.

## Invariants

- **A PR merges only after its tree passed the full tier, or the light tier for a light change.** `tree-tested`, a
  required check on `main`, passes only when the run's tree has a record, passed the full tier in that run, or is a
  light change that passed the light tier in that run. The tree is the commit's content outside `openspec/`, so merge
  topology does not matter, only content.
- **No work twice on one tree.** A complete pass records the tree's key, and a later run of the same tree skips
  the tier, whether on the PR or on `main`. Every job a `pull_request` workflow runs is a deciding job (`changes`,
  `tiers`, `deps-changed`, a gate, a record job, `tree-tested`) or skips a tree whose own record proves its pass
  ([Per-job records](#per-job-records)), so a PR push of a tree every job already passed runs only deciding jobs.
  `tests/test_ci_workflows.py` enforces this for every `pull_request`-triggered workflow.

Exceptions, all accepted:

- **Fork PRs never record.** A fork's `pull_request` run executes the fork's own workflow files, so it could record
  any tree. A merged fork PR's tree runs the full tier, `lint`, `type-check` and BigQuery again on `main`.
- **Input outside the tree.** A job reading the newest releases or upstream images skips on its record only on a PR
  ([Per-job records](#per-job-records)); its nightly run catches the drift.
- **Overlapping runs of one tree** (a PR merged while its own run is still going) both run the full tier.
- **Records expire after 90 days.** A tree that old runs again.
- **Deferred coverage during review.** After a green full run, a push that changes source runs only the fast tier,
  and `tree-tested` fails until a full-tier point: the `full-ci` label (see [Merge gate](#merge-gate)), the archive
  push, or a failed fast tier making the next push full.
- **A light change runs only its readers.** A PR changing only docs, `openspec/` or the version merges on the light
  tier, even onto a `main` whose tip has no full-tier record; the push to `main` then runs the full tier. A test that
  depends on the version only through product output, without naming it, is not a version reader, and a docs read
  made only inside a child process is not seen: both surface at the next full tier.

## What runs when

| Workflow | Triggers | Jobs | Gating |
| --- | --- | --- | --- |
| `ci.yml` | every PR push; a label added to a PR; push to `main` | `lint`, `type-check`, `tiers`, `full-tier` (3.11), `full-tier-py314`, `fast-tier`, `record-tested-tree`, `record-tested-tree-py314`, `record-lint`, `record-type-check`, `tree-tested`, `bigquery-gate`, `bigquery-tested-tree`, `bigquery-example`, `record-bigquery` | `tiers` picks none, light, fast or full ([Tier rules](#tier-rules)); `fast-tier` runs the fast or the light tier; 3.14 only on dependency-changing PRs at a full-tier point; `tree-tested` is the [merge gate](#merge-gate); `lint` and `type-check` skip a tree with their own record; `bigquery-gate` behind the [push guard](#what-a-push-to-main-runs); BigQuery behind `expensive-job-gate.yml` and, on a PR, its key (tier `bigquery-example`) |
| `full-tier.yml` | `workflow_call` (input `python-version`) | `unit-tests` (4 duration-balanced shards), `integration-tests` (in-process engines) | the caller decides |
| `tested-tree-gate.yml` | `workflow_call` (inputs `tier`, `python-version`) | `gate` | outputs `run` ('false' only on a live record of the key) and `key` |
| `expensive-job-gate.yml` | `workflow_call` (inputs `workflow`, `jobs`) | `gate` | billed jobs on a PR: run when the PR opened, a job never finished, last failed, or the PR's own change was archived since |
| `nightly.yml` | nightly; by hand; every PR push | `changes`, the `nightly`-marker groups (`upgrade-corpus`, `hang-watchdog`, `release-gate`, `sqlite-twins`, `evals-agents`), each with `<group>-gate` and `record-<group>`, `py314-gate`, `full-tier-py314`, `record-tested-tree-py314` | a group runs on PRs only when they touch its paths and its key (tier `nightly-<group>`) is unrecorded; on schedule and by hand the five groups skip a recorded tree; the 3.14 full tier nightly and by hand, skipped when `main`'s tree already passed it |
| `integration-mysql.yml` | PR and push to `main` (path-gated); by hand | `tested-tree`, `pytest`, `record-tested-tree` | key gate, tier = the file name |
| `integration-clickhouse.yml` | PR and push to `main` (path-gated); by hand | `tested-tree`, `pytest`, `record-tested-tree` | key gate, tier = the file name |
| `integration-sqlserver.yml` | PR and push to `main` (path-gated); by hand | `tested-tree`, `pytest`, `record-tested-tree` | key gate, tier = the file name |
| `integration-trino.yml` | PR and push to `main` (path-gated); by hand | `tested-tree`, `pytest`, `record-tested-tree` | key gate, tier = the file name |
| `pg-facade-e2e.yml` | PR and push to `main` (path-gated) | `tested-tree`, `metabase-e2e`, `record-tested-tree` | key gate, tier = the file name |
| `superset-e2e.yml` | PR and push to `main` (path-gated: the wire, `lang`, the SLayer SQL grammar, the BI corpora) | `tested-tree`, `superset-e2e`, `record-tested-tree` | key gate, tier = the file name |
| `integration-snowflake.yml` | PR and push to `main` (Snowflake paths); nightly; by hand | `snowflake-gate`, `tested-tree`, `snowflake-integration`, `record-tested-tree` | `expensive-job-gate.yml`, and on a PR its key (tier = the file name); its push and nightly runs are deliberate and never read the key |
| `integration-redshift.yml` | PR and push to `main` (Redshift paths); nightly; by hand | `redshift-gate`, `tested-tree`, `redshift-integration`, `record-tested-tree` | `expensive-job-gate.yml`, and on a PR its key (tier = the file name); its push and nightly runs are deliberate and never read the key |
| `integration-athena.yml` | by hand | `athena-gate`, `athena-integration` | `expensive-job-gate.yml` |
| `integration-databricks.yml` | by hand | `databricks-gate`, `databricks-integration` | `expensive-job-gate.yml` |
| `integration-motherduck.yml` | nightly; by hand | `motherduck-integration` | none; fails without the `SLAYER_MOTHERDUCK_TOKEN` secret |
| `integration-mariadb.yml` | nightly; by hand | `pytest` | none |
| `integration-oracle.yml` | nightly; by hand | `pytest` (one job per release: 18c, 21c, 23ai) | none |
| `integration-presto.yml` | nightly; by hand | `pytest` | none |
| `integration-spark.yml` | nightly; by hand | `pytest` (one job per server version: Spark 3.5 and the newest Spark 4) | none; an unreachable server, Docker or driver fails the run |
| `examples.yml` | PR (path-gated); nightly; by hand | `tested-tree`, `verify-example`, `record-tested-tree` | key gate on a PR only, tier = the file name: its nightly run also catches upstream-image drift, which a tree key cannot see |
| `latest-deps.yml` | PR (dependency paths); nightly; by hand | `deps-changed`, `tested-tree`, `unit-test-latest-deps` (its 3.11 / shard-1 leg then reruns the grammar tests with pyparsing at its `pyproject.toml` floor), `sqlglot-releases`, `unit-test-sqlglot` (the same unit suite with `sqlglot[c]` at each leg's release, on 3.11 and 3.14), `sqlglot-summary`, `record-tested-tree` | the gate script's dependency rule (`deps`), and key gate on a PR only, tier = the file name; the sqlglot legs run the `pyproject.toml` floor, or by hand (input `sqlglot`) one release or `all`: every final, unyanked release from the floor with wheels for the Python |
| `graphql-core.yml` | PR and push to `main` (path-gated to the GraphQL code, its tests and the dependencies); by hand | `tested-tree`, `graphql-core`, `record-tested-tree` | key gate on a PR only, tier = the file name: one job runs `tests/gql` and the GraphQL usage tests on the newest graphql-core 3.2, then on the newest 3.3, because the lock installs only one of the two release lines `pyproject.toml` allows |
| `slayer-sql-harvest.yml` | weekly (Monday); by hand | `harvest` (4 shards) | none: report-only, every unit test's queries round-tripped through SLayer SQL, failures in each shard's JUnit artifact |
| `ossie-compliance.yml` | nightly; by hand (both on the vendored corpus) | `in-process` (the gate's suites, by name), `server` (every server engine, MotherDuck and Redshift included; Spark once per version), `all-engines` | none |
| `ossie-schema-drift.yml` | weekly; by hand | `drift` | none: compares the corpus with upstream's newest release tag; red means re-vendor at it |
| `usage-reporting-retention.yml` | weekly; by hand | `retention` | none |
| `notify-docs.yml` | release published; by hand | `notify` | none |
| `publish.yml` | release published | `build`, `gate`, `publish` | none |
| `publish-test.yml` | by hand | `build`, `gate`, `publish` | none |

## What a push to `main` runs

Branch protection requires a PR to be up to date, so a merge normally lands the tree that already passed on the PR.
`ci.yml`'s push run asks `tiers` whether the tree is recorded:

- **Recorded** → only `tiers` and `tree-tested` run, and `lint` / `type-check` unless their own records exist.
- **Unrecorded** → the full tier, `lint`, `type-check` and BigQuery run, as on a PR.

A tree lands unrecorded by a direct push, by a PR merged while out of date (both admin-only, since `enforce_admins` is
off), or from a fork PR, which never records.

The push guard on `bigquery-gate` (`bigquery-example` needs the gate, so it skips with it):
`!cancelled() && (github.event_name == 'pull_request' || needs.tiers.outputs.recorded != 'true')`. It fails open:
when `tiers` fails, `recorded` is empty and the jobs run.

## Per-job records

A skip is sound only when a record of that job's own pass, keyed on exactly the inputs it reads, backs it. Each job
below records its key after it passed on a branch of this repository, and skips a tree with a live record:

- **`type-check`**: tier `ci-type-check`, the usual key. **`lint`**: tier `ci-lint`, the whole tree including
  `openspec/` (`la-arch-check` maps the spec groups), and on a PR also the PR base's and head's merge bases with
  `origin/1.x`, the forward-merge spec guard's inputs; when those cannot be computed the key is empty and `lint` runs.
  `tiers` computes both and outputs `key-lint`, `lint-recorded`, `key-type-check` and `type-check-recorded`; a failed
  lookup is `'false'`. Both skip on a PR as on a push. A tree recorded only as `ci-full` runs them once more.
- **The nightly groups**: tier `nightly-<group>`, through `tested-tree-gate.yml`, gated only when the group would run.
- **`examples.yml`, `graphql-core.yml`, `latest-deps.yml`, the Snowflake and Redshift PR runs**: tier = the file name;
  **BigQuery**: tier `bigquery-example`. The billed jobs check their key beside `expensive-job-gate.yml`.
- **The outside-input rule.** A job whose result depends on input outside the tree (the newest releases, upstream
  images: `examples.yml`, `graphql-core.yml`, `latest-deps.yml`) skips on its record only on a PR;
  its scheduled, by-hand and push runs always run. The billed push and nightly runs never read their keys either. Jobs
  that read only the tree, such as the five `nightly`-marker groups, skip on any trigger.
- **Conditions.** A gated job checks `needs.<gate>.result == 'success' && needs.<gate>.outputs.run == 'true'` (a
  skipped gate has empty outputs). A record job requires `!cancelled()`, every needed job's `success` (a matrix's
  aggregate result, so one failed leg records nothing), a non-empty key and the same-repository guard.

## Tier rules

`ci.yml`'s `tiers` job runs `python3 -m scripts.expensive_ci_gate tiers` on the checked-out commit (on a PR, GitHub's
merge of the head into the base). The first matching rule wins:

1. The tree's `ci-full`/3.11 key is recorded → **no tier runs**.
1a. A label other than `full-ci` was added → **no tier runs** (and the run cancels nothing).
1b. The PR carries the `full-ci` label → **full**.
1c. A PR whose merge commit changes, against its first parent, only light paths → **light**. A path is light when
    it is under `docs/`, is `zensical.toml`, is under `openspec/`, or is `pyproject.toml` with nothing but
    `[project].version` changed. A diff the gate cannot read falls through to the rules below.
2. Not a `pull_request` event (in `ci.yml`, a push to `main` of an unrecorded tree) → **full**.
3. From this workflow's earlier runs for the PR, newest first:
   - the PR was just opened or reopened → **full**;
   - no earlier run finished the full tier → **full**;
   - the newest run in which either tier finished had a tier job whose conclusion was not `success`, or the newest
     run that finished the full tier failed it → **full**;
   - the PR's own OpenSpec change was archived since the newest run that finished the full tier → **full**.
4. The fast set's estimate is above a quarter of the recorded unit total (one shard's share) → **full**.
5. Otherwise → **fast**.

Anything the gate cannot determine (API error, missing commit, unreadable config) → **full**. On a PR, a full tier
also runs Python 3.14 when the PR changes dependencies (`poetry.lock`, `.github/actions/poetry-env/`, or
`pyproject.toml` beyond its version).

How a run's history is read:

- A tier's jobs are its expected jobs, plus the 3.14 call's jobs in runs where that call ran. Jobs are read at their
  latest attempt, and jobs from different runs are never combined.
- A job *failed* when its conclusion is anything but `success`, `cancelled`, `skipped` or unfinished. An expected job
  absent from the run counts as unfinished.
- A tier *finished* in a run when one of its jobs failed, or when none is unfinished. A failure counts beside
  cancelled siblings, since fail-fast cancels a failing matrix's other shards and a newer push cancels the run. Runs
  where the tier only partly passed are looked past.

**The fast set** is the `tests/**/test_*.py` files the merge commit adds or modifies against its first parent, minus
the paths `pyproject.toml`'s pytest `addopts` passes to `--ignore` and the DB-specific integration suites, plus
`tests/test_contributing_guide.py` (it reads `openspec/`, which is outside the key). Helper changes (`conftest.py`,
`tests/_*.py`, fixtures) select nothing extra: like source changes, their callers run at the next full-tier point.
The `fast-tier` job runs the set's unit tests, then its modules under `tests/integration/` with the integration
marker. Exit code 5 (every test deselected) passes.

**The light set** is `DOCS_READERS` when a path under `docs/` or `zensical.toml` changed, `VERSION_READERS` when the
version changed, and `tests/test_contributing_guide.py` always, filtered as the fast set is. It never escalates and
never runs Python 3.14. The `fast-tier` job runs it as it runs the fast set. Both lists live in
`scripts/expensive_ci_gate.py` and cannot drift:

- `tests/_docs_readers.py`, a pytest plugin, watches `open`, `os.scandir` and `os.listdir` on tracked paths under
  `docs/` and on `zensical.toml`. It fails a test of an unlisted module that reads them during its collection, the
  test, or the setup of a fixture the test uses. It does not see `stat` calls, native opens (DuckDB), or reads inside
  a child process; today's subprocess readers also read `docs/` in-process.
- `tests/test_expensive_ci_gate.py` fails when an unlisted test module names the package version (`__version__`,
  `pyproject.toml`, an `importlib.metadata` lookup), directly or through a helper under `tests/` or `scripts/`.

## Merge gate

- **`tree-tested`** runs in every `ci.yml` run and passes only when `tiers` found the tree recorded, the run's full
  tier passed (its 3.14 call passing or skipped), or the run's light tier passed. It fails, never skips, otherwise:
  GitHub counts a skipped required
  check as passed. It is a required check on `main`, set in branch protection (not in the repo), together with
  "Require branches to be up to date": a PR merges only the exact tree that passed, and after `main` moves it must
  merge `main` again, whose run is full while the PR carries `full-ci`.
- **`lint`**, the other required check, skips only a tree whose `ci-lint` record proves it passed; a skipped
  required check passes, and the record backs it.
- **The `full-ci` label** makes every later run of the PR full until it is removed. Add it once review has converged:
  the run it starts gives the final full pass, and `tree-tested` goes green.
- **Key-gated DB workflows**, and the Oracle workflow, set `SLAYER_REQUIRE_LIVE_ENV=1`, which turns their suites'
  environment skips (Docker unreachable, a service never ready) into failures, so a green job, and the record it makes,
  means the suite ran.

## The tested-tree key

`sha256(tier, python, the commit's top-level tree entries except openspec/)`, each entry as `mode type oid name`.

- **Everything but `openspec/` is in the key.** Tests read `architecture/`, `README.md`, `CONTRIBUTING.md` and
  `zensical.toml`, and a new top-level path falls into the key by default, so a gap costs an extra run, never a
  missed one. `openspec/` stays out so a push that only archives the PR's change reuses the PR's pass.
- **The key comes from the checked-out commit.** On a PR that is the merge commit, i.e. the tree that would land. An
  up-to-date merge to `main` has that same tree and runs only `tiers` and `tree-tested`.
- **The record** is the artifact `tested-tree-<key>`, uploaded by `.github/actions/record-tested-tree` from a job
  that needs every job of the tier and runs only when they all succeeded on a branch of this repository; a
  dependency PR's passing 3.14 call also records the `ci-full`/3.14 key, which the nightly 3.14 gate reads. A light
  pass records the merged tree's `ci-full`/3.11 key only when its first parent's tree has a live record
  (`record-light`): the merged tree then differs from a fully tested tree only in what the light set reads. Artifacts
  are readable across branches, unlike caches. A record counts only if it is not expired and its `workflow_run` has
  this repository's id as both `repository_id` and `head_repository_id`.

## Rejected: test selection by import closure

Running only the tests whose import closure reaches a changed module would save 7–15% of unit minutes, because the
root `tests/conftest.py` imports 78% of `slayer` and the core packages all reach each other. It is also unsound
against subprocess tests, source-scanning law guards, string-named imports and data read through computed paths.
Revisit it only if the root conftest stops importing `slayer` at load time and the core packages are decoupled.

## Traps

- **Job names in the API.** A matrix job is `id (v1, v2)`. A job of a called workflow is `<caller job id> / <job>`,
  e.g. `full-tier / unit-tests (1)`. The gates match these names, so renaming a job, a caller or a matrix axis
  changes them. `tests/test_ci_workflows.py` derives them from the YAML and checks the gate arguments.
- **A called workflow cannot raise its token's permissions.** The caller job must grant `actions: read` for a gate
  that reads runs or artifacts.
- **Artifacts expire** (90 days for records): an expired record just means another run.
- **Fork PRs run their own workflow files**, so nothing a fork run produces can be trusted as a record.
- **YAML merge keys (`<<:`) are banned.** GitHub's parser is not PyYAML's, and the structure tests must read the
  workflows exactly as GitHub does.
- **`nightly.yml`'s path gates name files.** Moving or renaming a file one of them watches (e.g. `full-tier.yml`
  for `hang-watchdog`) needs the gate updated.
- **A skipped required check passes.** A required check may skip only on a tree whose own record proves its pass;
  never guard one with any other `if` that can skip it on a PR.
- **Venv caches are saved from `main` only**, and a recorded merge runs no job that saves one. After a lock change,
  PR jobs miss the cache (about 25 s each) until the next scheduled run on `main` saves it; the `-E bigquery` venv
  only when an unrecorded tree runs BigQuery.
- **There is no merge queue.** Enabling one needs `merge_group` handling first, or trees will land outside this
  scheme.

## Changing CI safely

1. Change the workflows and `scripts/expensive_ci_gate.py` together. Run `tests/test_ci_workflows.py` and
   `tests/test_expensive_ci_gate.py`.
2. For a rule change, replay it against past runs (the runs and jobs APIs) before landing. Check what it would have
   skipped, and whether any skipped tree later failed.
3. Update this file in the same PR.
