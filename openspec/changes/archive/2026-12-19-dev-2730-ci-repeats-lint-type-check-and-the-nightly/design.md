## Context

See proposal.md › Why. CI behaviour has no spec: `.github/workflows/README.md` is its contract, pinned by
`tests/test_ci_workflows.py` and `tests/test_expensive_ci_gate.py`, so the CI half of this change is specified here and
in the README. The stored-upgrade half is specified by the two spec deltas.

Today a tree's record is the artifact `tested-tree-<key>`, `key = sha256(tier, python, top-level tree entries except
openspec/)`; `ci.yml`'s `record-tested-tree` needs only the test tiers. `lint`, `type-check` and `bigquery-gate` skip a
recorded tree only on a push to `main`. `lint` reads `openspec/` (`la-arch-check` maps spec groups; the forward-merge
spec guard reads `openspec/specs/` and the ledger) and, on a PR, history: the guard's result is a function of the PR
base's and HEAD's merge bases with `origin/1.x` (`scripts/forward_merge_specs.py` › `check`).

Structural cause of the symptom: a skip is sound only when a record of that exact job's pass, keyed on exactly the
inputs it reads, backs it, and only the test tiers and the DB suites have such records. The fix gives every PR-run job
one (or makes it a deciding job), and a structural test keeps it so.

## Goals / Non-Goals

**Goals:**
- A PR push of a tree every job already passed runs only deciding jobs: `changes`, `tiers`, the gates, the record jobs
  and `tree-tested`.
- Every key covers its job's inputs; a key that cannot be computed means the job runs.

**Non-Goals:**
- Removing any pre-2.0 converter, the 0.10.2 upgrade corpus or the `upgrade-corpus` group (3.0's work).
- Gating the Python 3.14 nightly tier differently, or the nightly-only workflows (`ossie-compliance`,
  `slayer-sql-harvest`, Oracle / Presto / Spark, Athena, Databricks, MotherDuck).
- Changing `expensive-job-gate.yml`'s rules.

## Decisions

### CI

1. **Per-job records for `lint` and `type-check`.** `type-check`: tier `ci-type-check`, Python 3.11, the usual key
   tree. `lint`: tier `ci-lint`, Python 3.11, the whole tree with `openspec/`, and on a PR also the merge bases of the
   PR base and of HEAD with `origin/1.x`; when those cannot be computed the key is empty and `lint` runs. A push key
   carries no history (the guard runs only on PRs). `tiers` computes and looks up both, outputs `key-lint`,
   `lint-recorded`, `key-type-check`, `type-check-recorded`; a failed lookup is never `'true'`. Guards:
   `!cancelled() && needs.tiers.outputs.<job>-recorded != 'true'`, on a PR and on `main` alike. `record-lint` /
   `record-type-check` need `tiers` and their job and record when it succeeded, the key is non-empty and the run is on
   this repository's branches. Rejected: one `ci-full` record covering both with a renamed tier — it skips `lint` on a
   spec-only change (archive push, merge of another PR's archive) and reruns the full tier on every tree recorded
   before the change. (user)
2. **`lint`'s key includes the 1.x history.** A forward merge of `1.x` resolved by keeping `main`'s specs leaves the tree
   byte-identical to an earlier recorded one; without the merge bases in the key, `lint` would skip exactly the check
   the guard exists for. (codex)
3. **Nightly groups.** Each of `upgrade-corpus`, `hang-watchdog`, `release-gate`, `sqlite-twins`, `sqlglot-latest` gets
   a gate job calling `tested-tree-gate.yml` (tier `nightly-<group>`, Python 3.11), run only when the group would run
   today, and a record job after the group passes on this repository's branches, on any trigger. On a PR a group runs
   iff its paths hit and its key is unrecorded; on schedule or by hand the four deterministic groups run iff
   unrecorded, and `sqlglot-latest` always runs. (user)
4. **Outside-input rule.** A job whose result depends on input outside the tree (newest releases, upstream images)
   never skips a scheduled, by-hand or push-to-`main` run on a record; on a PR it skips a recorded tree,
   and its nightly run catches drift. Stated once in the README, so a future `-latest` job follows it by default.
   (user)
5. **The other unkeyed PR workflows.** `examples.yml` (`verify-example`), `graphql-core.yml` and `latest-deps.yml`
   (`unit-test-latest-deps`, still also behind its `deps` rule) get the gate/record pair with tier = the file name and
   follow the outside-input rule. (user)
6. **Billed jobs get a key too.** `expensive-job-gate.yml` reruns BigQuery after the PR's own archive, so an archive push
   of a recorded tree ran it; BigQuery (tier `bigquery-example`) and the Snowflake PR run (tier
   `integration-snowflake.yml`) get a key checked in addition to the billed gate; they then rerun at an archive push
   only when their last pass was on another tree. Their push and nightly runs keep today's gating: BigQuery's push run
   skips a tree with a `ci-full` record, Snowflake's push and nightly runs are deliberate and unkeyed. (codex)
7. **Gate and record conditions.** A gated job checks `needs.<gate>.result == 'success' && needs.<gate>.outputs.run ==
   'true'` (a skipped gate has empty outputs); a record job requires `!cancelled()`, the gate's and the job's success,
   a non-empty key and the same-repository guard; a matrix job's record depends on the aggregate
   `needs.<job>.result == 'success'`, so one failed leg records nothing. (codex)
8. **Structural law.** `tests/test_ci_workflows.py` enumerates every job of every `pull_request`-triggered workflow and
   requires it to be a deciding job (a gate, `changes`, `tiers`, `deps-changed`, `tree-tested`, a record job) or to be
   guarded by a tree-key record lookup; billed jobs also by `expensive-job-gate.yml`. (default: structural fix over the
   instance)
9. **Tier names.** `ci-lint`, `ci-type-check`, `nightly-<group>`, `bigquery-example`, and the workflow file name
   elsewhere. (default)
10. **BigQuery's push guard is unchanged**: outside the issue, and DEV-2714 chose it for a billed suite. (default)

### Stored upgrades

11. **The boundary** is the version SLayer 2.0.0 wrote: dataset 30, datasource config 3, memory 14, embedding 2, in one
    table beside `CURRENT_VERSIONS`. The 1.x maxima were 15 / 2 / 4 / 1; the versions between were written only by
    unreleased builds, and a boundary at the 1.x maxima would make 3.0 keep converters for formats no release wrote.
    Semantic-model documents (first in 2.0), ontologies (first in 2.1) and the standalone-to-folder upgrade are 2.x
    forms and stay unmarked. Embedded queries follow their document. The boundary is pinned by the released-store
    fixtures (`tests/_release_stores.py`), not git tags, which CI checkouts lack. (default; boundary pinning: codex)
12. **One warning per document.** `StoredUpgradeNeededWarning` gains `removal: Optional[str] = None`. For a pre-2.0
    form `_warn_upgrade_needed` picks a new carrier subclassing both `SlayerStoredUpgradeNeededWarning` and
    `DeprecationFutureWarning`, emitted through a new helper of the shared mechanism (`slayer/core/deprecation.py`)
    with a literal `removal="3.0"`; the de-duplication key is unchanged, 2.x forms keep the `UserWarning` carrier and
    wording. Existing filters on the stored-upgrade warning keep catching it, the CLI's one-line printing applies, and
    the tripwire's rule that a working marked form emits a `FutureWarning` holds. Message for a pre-2.0 form: `stored
    dataset 'shop.orders' is in a pre-2.0 format, upgraded in memory on every load; this upgrade path is deprecated and
    removed in SLayer 3.0: run `slayer storage upgrade` to store it in the current format`. Rejected: two warnings per
    document (two wordings, contradicts "the warning says"); a notice with no `FutureWarning` (the spec reserves
    notices for informational messages; deprecation tooling would not see it). (user delegated → default)
13. **Store-opening moves and the embedding conversion are deprecated too.** Every pre-2.0 path is marked: the YAML
    pre-v4 flat-layout move, the `memories.yaml` split, the `embeddings.yaml` / `counters.yaml` renames, each SQLite
    rebuild of a schema no 2.x release wrote (dated against the v2.0.0 tag while implementing), and the embeddings
    v1→v2 conversion. A store needing any of them holds documents 3.0 cannot read, so keeping them past 3.0 serves no
    store. Each emits one `FutureWarning` per store open when it fires, through the shared mechanism. The embedding
    conversion runs per row while a sidecar row validates, so detection and emission live in the sidecar store layer,
    once per store open, across `get`, `get_many` and `list_for_model`. (user; embedding placement: codex)
14. **The upgrade commands are quiet.** `slayer storage upgrade` and `upgrade_datasets` suppress the stored-upgrade
    warnings already; the store-opening moves run in the storage constructors, before `upgrade_store`'s
    `catch_warnings`, so the CLI command suppresses them around store opening too, tested through the real command.
    (default; constructor placement: codex)
15. **Docs.** One entry in `docs/upgrading/2.0.md` › Part 2 (no new upgrading page); the sentences in
    `docs/upgrading/2.0.md` and `docs/upgrading/stored-format.md` that call stored upgrades indefinite or silent are
    corrected for pre-2.0 forms. (default)
16. **Tripwire wiring.** The new helper joins `HELPERS` in `tests/test_law_removal_tripwire.py`, its sites join
    `PINNED`, the deprecation catalogue gains the stored cases, and a test checks that storage code never references
    `FutureWarning` directly. (codex)
17. Rejected (codex): "the outside-input rule contradicts the four groups skipping on schedule" — the rule covers only
    jobs with outside input; the README states its scope.

## Risks / Trade-offs

- [Records only from this repository's branches] → fork PRs still run everything; unchanged, accepted.
- [Each tree gains up to ~12 small record artifacts and gate jobs] → gate and record jobs are seconds each; artifacts
  expire after 90 days.
- [The `lint` key needs `origin/1.x` in `tiers`] → `tiers` already checks out full history; it fetches `1.x` as `lint`
  does. A missing ref gives an empty key, so `lint` runs.
- [A recorded PR tree misses upstream drift between pushes] → the nightly run catches it (outside-input rule).
- [Existing tests assert no `FutureWarning` when loading pre-2.0 stores] → aligned in pr-tests with per-file approval.
- [A user filtering `FutureWarning` now also catches the pre-2.0 case] → it still is a
  `SlayerStoredUpgradeNeededWarning` and a `UserWarning`, so existing filters keep catching it; documented in the
  upgrading entry.

## Migration Plan

Trees recorded before this change keep their `ci-full` record and run `lint`, `type-check`, each nightly group and
each newly keyed workflow once more, which records them. Nothing to roll back beyond reverting the workflows.
