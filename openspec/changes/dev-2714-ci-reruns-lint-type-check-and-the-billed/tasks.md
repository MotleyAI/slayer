## 1. Tests (write first, failing)

All in `tests/test_ci_workflows.py` unless named. They read the workflow YAML; none needs a network or a database.

- [x] 1.1 `ci.yml`'s triggers are exactly `push` (branches `[main]`) and `pull_request`; verify the test passes
      today (it pins what must not change).
- [x] 1.2 `lint`, `type-check` and `bigquery-gate` each need `tiers` and carry exactly the guard of design.md
      decision 10; verify the test fails before the workflow change.
- [x] 1.3 The guard contains `!cancelled()` and `needs.tiers.outputs.recorded != 'true'`, and `bigquery-example`
      needs `bigquery-gate` with no status function (`STATUS_FUNCTIONS`) in its condition; verify the guard part
      fails before the workflow change.
- [x] 1.4 Every `ci.yml` job is classified: always-run (`tiers`, `tree-tested`), push-guarded (the guard), or
      tier-gated (needs `tiers` and its condition reads a `needs.tiers.outputs.*` value or a tier job's result, or
      it needs only push-guarded or tier-gated jobs and has no status function). An unclassified job fails; verify
      the test fails today on `lint`, `type-check`, `sqlglot-latest` and `bigquery-gate`.
- [x] 1.5 `sqlglot-latest` is not a job of `ci.yml`. In `nightly.yml` it needs `changes`; its condition names
      `schedule`, `workflow_dispatch` and `needs.changes.outputs.sqlglot-latest`; one step upgrades `sqlglot[c]`
      with no version bound; its pytest command runs `tests/test_dev2394_agg_shapes.py` and
      `tests/test_dev2394_validity.py`; the `changes` job declares the `sqlglot-latest` output. Verify it fails
      before the workflow change. The job carries no `nightly` marker, so it stays out of `NIGHTLY_GROUPS`.
- [x] 1.6 The `gate sqlglot-latest` line of the `changes` script watches each path of design.md decision 12, and
      each of those paths exists in the repository; verify it fails before the workflow change.
- [x] 1.7 In `tests/test_ossie_schema_drift.py`, `test_ci_runs_the_agg_shape_tests_on_the_newest_sqlglot` loads
      `nightly.yml` instead of `ci.yml`, name and assertions unchanged (design.md decision 13); verify it fails
      before the workflow change.

## 2. Workflows

- [x] 2.1 `ci.yml`: add `needs: tiers` and the guard to `lint`, `type-check` and `bigquery-gate`; leave the
      triggers, `bigquery-example`, `tiers` and `tree-tested` as they are. Verify 1.1–1.3 pass.
- [x] 2.2 `ci.yml`: remove the `sqlglot-latest` job and its comment; bring the comments that describe the push run
      in line (the `tiers` comment, `record-tested-tree`, `tree-tested`, the BigQuery gate). Verify 1.4 passes.
- [x] 2.3 `nightly.yml`: add the `sqlglot-latest` job with the steps it has in `ci.yml` today, `needs: changes` and
      the schedule / dispatch / paths condition; add the `gate sqlglot-latest …` line and the output to `changes`;
      update the header comment. Verify 1.5–1.7 pass.
- [x] 2.4 Check `tests/test_dev2394_agg_shapes.py` and `tests/_dev2394_fixtures.py`: their mentions of "the
      sqlglot-latest CI job" stay true (the job keeps its name); change nothing unless one names `ci.yml`.

## 3. README (`.github/workflows/README.md`)

- [x] 3.1 Add a section "What a push to `main` runs": the rule (recorded → only `tiers` and `tree-tested`;
      unrecorded → full tier, `lint`, `type-check`, BigQuery), the three ways a tree arrives unrecorded, and that
      the guard fails open when `tiers` fails. Verify by reading it against `ci.yml`.
- [x] 3.2 "What runs when": the `ci.yml` row (jobs without `sqlglot-latest`; gating names the push guard) and the
      `nightly.yml` row (adds `sqlglot-latest`, path-gated on PRs). Verify
      `test_the_ci_description_names_every_workflow` passes.
- [x] 3.3 Invariants and exceptions: "No work twice on one tree" covers the non-tier jobs on `main`; the fork-PR
      exception says its tree runs the full tier, `lint`, `type-check` and BigQuery again on `main`.
- [x] 3.4 Merge gate: `lint` needs `tiers` and is skipped on a PR only by cancellation. Tested-tree key: an
      up-to-date merge has the same tree and runs only `tiers` and `tree-tested`. Tier rules: rule 2's wording
      matches the push run.
- [x] 3.5 Traps: venv caches are saved from `main` only, and a recorded merge saves none; after a lock change PR
      jobs miss the cache until the next scheduled run on `main` (design.md decision 7).

## 4. Gates

- [x] 4.1 Run `tests/test_ci_workflows.py`, `tests/test_expensive_ci_gate.py`, `tests/test_ossie_schema_drift.py`
      and whatever else `la-affected-tests --base main` prints; verify all pass.
- [x] 4.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` and `poetry run la-arch-check`;
      verify no new finding.
- [ ] 4.3 After the push, check this PR's own runs: `lint`, `type-check` and `bigquery-gate` start after `tiers`
      and run; `sqlglot-latest` runs in the `Nightly tier` workflow (the PR changes `nightly.yml`) and is absent
      from `CI`.
- [ ] 4.4 Before the PR is opened and again before archive, merge `origin/main`; if DEV-2715 has landed, resolve
      `ci.yml`, the README and `tests/test_ci_workflows.py` so its jobs fit the classes of 1.4 (design.md
      decision 11).
