## Context

See proposal.md for the motivation. Facts the design rests on, all checked on 2026-12-18:

- **Required checks on `main`:** `lint` and `tree-tested`, set in branch protection, with "require branches to be up
  to date". `enforce_admins` is off, so an admin can merge a PR that is not up to date or push directly. There are no
  rulesets and no CI badge.
- **Records:** nothing reads a record written by a `main` push run of `ci.yml`. The nightly 3.14 gate reads the
  `ci-full`/3.14 key; the DB workflows read their own keys.
- **Replay of the last 60 `ci.yml` push runs on `main`:** 56 found the tree recorded. 4 ran the full tier on an
  unrecorded tree and all passed (#768 from a fork; #741; #787 and #780, merged two minutes apart, so #780's merged
  tree had never run).
- **The gate already gives the signal.** `scripts.expensive_ci_gate tiers` outputs `recorded` as `true` or `false`;
  a recorded tree gets no tier on any event, and a non-PR event without a record gets the full tier.
- **sqlglot:** `pyproject.toml` allows `>=30.17,<30.18`. The `sqlglot-latest` job installs the newest release with no
  bound, so it is the only place the `exp.Agg` shape (30.19 and later) is tested; `latest-deps.yml` resolves inside
  the bound and does not cover it. The shape is read through `is_agg_call` in `slayer/core/ossie_validity.py`,
  called from `slayer/storage/declared_aggregations.py`, `slayer/storage/semantic_models.py` and
  `slayer/storage/model_metric_rules.py`.
- **Venv caches** are saved from `main` only (`.github/actions/poetry-env`). A miss costs about 25 seconds per job
  (35–44 s against 13–19 s on a hit).
- **Architecture:** no package, import, model or arc42 change, and no element principle applies.

## Goals / Non-Goals

**Goals:**

- A merge of a recorded tree to `main` runs only `tiers` and `tree-tested` in `ci.yml`.
- An unrecorded tree on `main` still runs the full tier, `lint`, `type-check` and BigQuery.
- `sqlglot-latest` runs nightly on `main`, by hand, and on PRs touching its paths.
- The README describes the triggers and the push rule as they are.

**Non-Goals:**

- The key-gated DB workflows' push runs (they find the record and skip within seconds).
- `integration-snowflake.yml`'s push run, which the README calls deliberate.
- `graphql-core.yml`'s push run (path-gated, ungated otherwise); the issue does not list it.
- Any change to `scripts/expensive_ci_gate.py` or to branch protection.
- Warming the venv cache on merge (decision 7).

## Decisions

1. **Unrecorded trees on `main` keep a test run.** Options: drop the push trigger with nothing in its place (the
   issue as written), or keep a net for trees that land without a record. Taken: keep the net; a direct push has no
   PR run at all. (user)
2. **An unrecorded tree runs the full tier, `lint`, `type-check` and BigQuery.** Options: the full tier only; plus
   `lint` and `type-check`; everything the push run does today except `sqlglot-latest`. Taken: the last, so such a
   tree loses nothing against today. (user)
3. **The guard lives in `ci.yml`, which keeps `push: main`.** Options: guard the jobs in `ci.yml`; or a PR-only
   `ci.yml` plus a post-merge workflow with `lint`, `type-check` and BigQuery as reusable workflows. Taken: the
   guard. The second would rename the required check `lint` to `<caller> / lint` and need a branch-protection edit
   in step with the merge. The issue's acceptance line "a merge to `main` starts no `ci.yml` run" becomes "a merge
   of a recorded tree runs only `tiers` and `tree-tested`". (user)
4. **`sqlglot-latest` becomes a path-gated job in `nightly.yml`.** Options: `nightly.yml` with a path gate;
   `latest-deps.yml` (dependency PRs only); every PR in `ci.yml` plus a nightly run. Taken: the first. (user)
5. **The README documents the overall new CI logic.** (user)
6. **The gate script is unchanged.** Its "non-PR event → full" rule stays, since the push run still uses it for an
   unrecorded tree. (default)
7. **Venv cache lag is accepted.** A recorded merge no longer runs a job that saves a venv. After a lock change the
   default 3.11 venv is saved by the next scheduled run on `main`, and the `-E bigquery` venv only when an
   unrecorded tree runs BigQuery. A warming job on every merge would cost more than the misses it saves. (default)
8. **The guard sits on `bigquery-gate`, not on `bigquery-example`.** The example needs the gate and its condition
   has no status function, so a skipped gate skips it, and the gate job itself is saved too. (default)
9. **`skip_specs: true`.** No specified behaviour changes. (default)
10. **The guard expression**, the same on `lint`, `type-check` and `bigquery-gate`, each with `needs: tiers`:
    `${{ !cancelled() && (github.event_name == 'pull_request' || needs.tiers.outputs.recorded != 'true') }}`.
    `!cancelled()` keeps the job running when `tiers` failed, so the required `lint` is skipped on a PR only by
    cancellation, as today. `!= 'true'` fails open: a failed `tiers` leaves the output empty and the job runs.
    (default)
11. **Coordinated with DEV-2715** (docs tier, in planning on 2026-12-18). The push guard reads only `tiers`'
    `recorded` output, which DEV-2715 keeps with its meaning; it proposes that a docs-tier pass writes the ordinary
    `ci-full`/3.11 record, so a docs-only merge needs no extra condition here. Its new or changed `ci.yml` jobs are
    tier-gated. It changes the gate script and does not touch `nightly.yml`. The PR that merges second merges `main`
    and resolves `ci.yml`, the README and `tests/test_ci_workflows.py`. (default)
12. **The PR path gate names every reader of the AGG shape.** The paths are `slayer/core/ossie_validity.py`,
    `slayer/storage/declared_aggregations.py`, `slayer/storage/semantic_models.py`,
    `slayer/storage/model_metric_rules.py`, `tests/test_dev2394_agg_shapes.py`, `tests/test_dev2394_validity.py`,
    `tests/_dev2394_fixtures.py`, `pyproject.toml` and `poetry.lock`. The three `slayer/storage/` files were missing
    from the first list. (codex)
13. **The existing test `test_ci_runs_the_agg_shape_tests_on_the_newest_sqlglot`** in
    `tests/test_ossie_schema_drift.py` loads `nightly.yml` instead of `ci.yml`; its name and two assertions stay.
    (codex; user approved the alignment)
14. **Structural pins for the failed and skipped `needs` cases.** The tests pin that the guard contains
    `!cancelled()` and `needs.tiers.outputs.recorded != 'true'`, and that `bigquery-example` needs `bigquery-gate`
    with no status function in its condition. (codex)
15. **No evaluated matrix of `needs`/`if` outcomes.** rejected (codex): no test here can run GitHub's evaluation,
    and an evaluator written for the test would check a model of GitHub. This PR's own run exercises the PR side
    live, since it changes `ci.yml`.

## Risks / Trade-offs

- [A path gate can miss: code that matches `AGG` as a generic call without `is_agg_call` fails only at night] → the
  nightly run on `main` catches it within a day; the gate names every current reader.
- [`lint` now needs `tiers`; a guard that could skip it on a PR would make the required check pass unrun] → the
  guard is pinned by test, and on a PR its only false case is cancellation.
- [After a lock change, PR jobs miss the venv cache until the next scheduled run on `main`] → about 25 seconds per
  job for under a day; documented in the README's Traps.
- [A fork PR's tree, a direct push and an out-of-date merge still cost a full run and a billed BigQuery run on
  `main`] → intended: these trees have no other run. 4 of the last 60 merges.
- [Conflicts with DEV-2715 in three files] → decision 11.
