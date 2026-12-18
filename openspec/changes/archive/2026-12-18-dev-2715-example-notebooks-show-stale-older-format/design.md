## Context

Probes on `main` at 549bb1af6 (2026-12-18):

- `17_cube_import`: a fresh execution emits no warning. Its saved output is stale.
- `09_lightning_talk`: `setup_talk.py` roots a `YAMLStorage` at `docs/examples/09_lightning_talk/slayer_datasets/`,
  whose ten `models/jaffle_shop/*.yaml` are committed at stored `version: 32`. `ingest_demo_datasets` merges into
  existing datasets and saves only what it changed, so the old files are never rewritten and every run warns. The
  files hold nothing hand-written: the labels and descriptions come from `apply_demo_enrichment`.
- `examples/bigquery/slayer_data/` (hand-written, `version: 7`) warns on load too ("stored datasource 'thelook' is
  in an older format").
- About 20 test modules read `docs/`. Several reach it only through helpers (`scripts/doc_examples.py`,
  `tests/_doc_examples.py`, `tests/integration/_demo_build.py`, shared fixtures), so a source scan for `docs` paths
  misses them.
- A version bump changes one line of `pyproject.toml`. Tests reach the version through `pyproject.toml`,
  `importlib.metadata` and `slayer.__version__`. The last is a plain attribute set at import, which no run-time hook
  sees.
- `sys.addaudithook` sees `open`, `os.scandir` and `os.listdir` for `Path.read_text`, `rglob`, and the import of a
  helper module from `docs/`. It does not see `stat` calls, native opens (DuckDB), or reads inside a child process.

Architecture: nothing under `slayer/` changes, so no node principle and no import arrow is touched. Principle 6
(Pydantic, never dataclasses) binds the new test code; `scripts/expensive_ci_gate.py` keeps its `NamedTuple`s.

## Goals / Non-Goals

**Goals:**

- No notebook under `docs/examples/` shows the warning, and every notebook's outputs come from a run on the tree
  that merges.
- No committed example store warns on load.
- A docs-only or version-only pull request runs the light tier and can merge on it.
- The docs readers' list cannot drift: an unlisted reader fails wherever it runs.

**Non-Goals:**

- No new test for the warning in notebook outputs or runs (user).
- No write mode in the notebook test harness.
- No proof that every selected light-tier test ran unskipped; the full tier records with the same skips.
- The nightly groups' path gates stay as they are.

## The light tier

**Rule.** In `decide_tiers`, on a `pull_request` event, after "tree recorded", "another label", a failed record
lookup and the `full-ci` label, and before the history rules: when every path the merge commit changes against its
first parent is light, the tier is `light`. A path is light when it is under `docs/`, is `zensical.toml`, is under
`openspec/`, or is `pyproject.toml` with nothing but `[project].version` changed (the comparison `deps_changed`
already makes). A diff that cannot be read falls through to the existing rules. A pull request opened as a light
change runs the light tier.

**Set.** `DOCS_READERS` when a path under `docs/` or `zensical.toml` changed, `VERSION_READERS` when the version
changed, and `tests/test_contributing_guide.py` always. The set is filtered as the fast set is (`DB_SPECIFIC`, the
pytest `--ignore` paths). Its modules under `tests/integration/` also run with the integration marker. No Python
3.14 run, and no escalation by size. A listed module marked `nightly` stays deselected, as in the full tier.

**Job.** The `fast-tier` job runs when `fast == 'true'` or `light == 'true'`. `tiers` gains the outputs `light` and
`record-light` and puts the light set in `fast-unit` and `fast-integration`. `full`, `fast`, `py314`, `recorded`,
`key` and `key-py314` keep their meaning.

**Merge gate.** `tree-tested` also passes when `light == 'true'` and the `fast-tier` job succeeded.
`record-tested-tree` also records the merged tree's `ci-full`/3.11 key after a light pass when `record-light` is
`true`: the first parent's tree (`tree_key(commit=HEAD^1, ...)`) has a live record. A failed lookup of that record
gives `record-light=false`.

**The docs readers' guard.** `tests/_docs_readers.py`, a pytest plugin listed in `tests/conftest.py`'s
`pytest_plugins`:

- watches `open`, `os.scandir` and `os.listdir` on tracked paths under `docs/` (`git ls-files`, plus their parent
  directories) and on `zensical.toml`. Git-ignored paths under `docs/` never count;
- attributes a read to a test module when it happens during the module's collection, its parametrization, one of
  its tests, or the setup of a fixture one of its tests uses. Reads seen during a fixture's setup are remembered on
  the fixture and inherited by every test that requests it, so xdist distribution does not change the outcome;
- fails a test of a module absent from `DOCS_READERS` that has such a read, naming the path and the list.

**The version readers' guard.** One test: a test module absent from `VERSION_READERS` fails when its source names
the package version (`__version__`, `pyproject.toml`, an `importlib.metadata` version or distribution lookup), or
names a helper under `tests/` or `scripts/` that does, transitively.

Both lists: a test checks that every entry is an existing file.

## Re-executing the notebooks

1. Delete the git-ignored `docs/examples/jaffle_data/demo/`, `docs/examples/jaffle_data/slayer_datasets/`,
   `docs/examples/09_lightning_talk/slayer_datasets/` and every `docs/examples/*/.cache/`.
2. Execute all 24 notebooks once with `jupyter nbconvert --to notebook --execute --inplace` (this builds the demo
   DuckDB).
3. Delete the stores and caches of step 1 again, keeping the demo DuckDB.
4. Execute all 24 again; this run is the one committed.
5. Search the outputs for `SlayerStoredUpgradeNeededWarning` and "in an older format": no hit.
6. Read every output diff. A warning or a changed result a fresh run should not give is a suspected bug: stop and
   ask the user.
7. Repeat steps 3 to 6 after the last merge of `main` before the pull request merges.

## Decisions

1. **A light change always runs the light tier; a full-tier record is written only when the base tree is
   recorded.** Weighed: the light tier only on a recorded base, else the full tier (keeps "every merged tree passed
   the full tier", but a docs PR pushed while `main`'s run is in flight or red pays for the full suite). Taken: the
   first, since a light change cannot break anything outside its readers and an unrecorded base is `main`'s own run
   to test. (user)
2. **The lightning-talk store stops being tracked.** Weighed: keep it, upgrade it, and guard committed stores with
   a test. Taken: untrack, since the files are generated output. (user)
3. **No new test for the warning.** Weighed: a saved-output test in `tests/test_docs_guards.py` and a fresh-run
   check in `tests/integration/test_notebooks.py`. Taken: neither. (user)
4. **`openspec/` counts as a light path.** It is outside the tested-tree key, and its one reader,
   `tests/test_contributing_guide.py`, is in every light set. (user)
5. **A version-only change of `pyproject.toml` is light.** (user)
6. **`VERSION_READERS` is enforced by a source scan.** Weighed: version bumps in a separate issue. Accepted gap: a
   test that depends on the version only through product output, without naming it, is not seen; none exists today.
   (user)
7. **The BigQuery example store is upgraded in this change.** Weighed: a new issue under DEV-2451, or leaving it.
   (user)
8. **`DOCS_READERS` is enforced at run time.** A source scan misses readers that go through helpers. (default)
9. **Both lists live in `scripts/expensive_ci_gate.py`**, which must print them and runs without the Poetry
   environment. (default)
10. **Only tracked paths count as docs reads.** Otherwise every test that copies the demo DuckDB would need
    listing. (default)
11. **The `fast-tier` job runs the light tier.** A second job would copy its steps; YAML merge keys are banned.
    (default)
12. **The tier is named "light"**, since it covers version bumps as well as docs. (default)
13. **Notebooks are re-executed with `nbconvert --inplace`.** (default)
14. **`skip_specs: true`.** (default)
15. **The notebook test removes the whole lightning-talk store directory**, ignored datasource, memory and
    embedding files included. (codex)
16. **The workflows README states the guard's limit**: a read made only inside a child process is not seen.
    Today's subprocess readers (`git ls-files docs/` in the docs guards, the notebook kernels) also read `docs/`
    in-process. (codex)
17. **The re-execution procedure names what is deleted between the two runs** and ends with a search for the
    warning text. (codex)
18. rejected (codex): run `nightly` readers such as `tests/test_release_gate.py` in the light tier. The full tier
    deselects them too, and the nightly `release-gate` group is not gated on `docs/` today, so nothing regresses.
19. rejected (codex): record after a light pass only once every selected reader is proven to have run unskipped.
    The full tier records with the same skips.
20. rejected (codex): classify a version-only change from the textual diff. A comment or formatting edit changes
    no behaviour, `deps_changed` compares the same way, and tests reading the file as text are on
    `VERSION_READERS`.

## Risks / Trade-offs

- A docs-only pull request can merge onto a `main` whose tip has no full-tier record. The push to `main` then runs
  the full tier.
- A version bump passes while a test depending on the version only through product output would fail; the failure
  surfaces at the next full tier.
- The docs guard does not see `stat`-only checks, native opens, or reads inside a child process.
- The BigQuery example cannot be run locally without the GCP project; CI's `bigquery-example` job is its check.
- DEV-2714 edits `ci.yml`, the workflows README and `tests/test_ci_workflows.py`. Its job-classification test
  expects every `ci.yml` job to be always-run, push-guarded or tier-gated; `fast-tier` and `record-tested-tree`
  stay tier-gated here.
