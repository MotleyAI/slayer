## 1. Base

- [x] 1.1 Once dev-2663 (PR #772) has merged to `main`, merge `origin/main` (no rebase, no stash); verify `git log` shows the merge and `openspec validate dev-2669-the-nightly-ossie-check-is-green-on-every --strict` still passes
- [x] 1.2 Re-check each MODIFIED block in `specs/compatibility/ossie-compliance/spec.md` and `specs/models/semantic-model-documents/spec.md` against the merged corpus (`openspec/specs/…`): every sentence and scenario the corpus holds is kept, only this change's edits differ; verify by diffing each block with its corpus requirement
- [x] 1.3 Re-vendor at the current upstream `main` with `scripts/ossie_schema_drift.py --vendor <checkout>`; verify the drift check against that commit reports no drift (gotcha: upstream moves almost daily before RC1 — repeat 1.3 and section 6 each time it does)

## 2. Tests first (pr-tests stage)

- [x] 2.1 Fixtures from scripts: tests that a scripted `connect("history")` + `modelFile(...)` fixture is seeded and run with no gate declaration, and that a script naming a missing fixture fails the gate naming the script (spec: "A new upstream fixture runs with no change to the gate", "A script naming a missing fixture fails the gate")
- [x] 2.2 One corpus root: tests that an alternate root's extra `invalid.txt` line is collected by the expression-fixture check, that a relative `$SLAYER_OSSIE_CORPUS` resolves to an absolute root, and that a module reading `tests/fixtures/ossie_corpus` by path fails the bypass check; the `ossie_corpus` marker tests and `tests/test_ossie_gate_collects.py` are deleted
- [x] 2.3 Release-tag resolution: unit tests over tag lists covering `osi-0.1.1-rc1`, an RC1 then its release, `-incubating`, annotated (peeled) tags, an unparseable tag, and no qualifying tag (fetch failure, exit 2); drift scenarios "A newer release tag" and "The pinned release tag"
- [x] 2.4 Provenance and page: tests that a re-vendor at a tagged commit records `tag`, at an untagged one records none, and that the page check requires the tag and commit and follows an RC1 → release move
- [x] 2.5 Chained comparisons in the validity check: every scenario of the `models/semantic-model-documents` delta, verdicts compared with upstream's validator; the Mode-B scenarios of `queries/expression-grammar` (pinning the existing refusal)
- [x] 2.6 The `a09_aliases` declaration is pass on every engine (spec: "The pinned release has no wide-table or query-case gap") and a gap declaration fails the check
- [x] 2.7 Workflow shape: a test reading `.github/workflows/ossie-compliance.yml` asserts the workflow has the nightly schedule only and no corpus input, no job fetches upstream, `all-engines` requires the in-process job, the job has `timeout-minutes` and runs exactly the known gate suites by file name with `-n logical --dist loadscope`; `.github/actions/ossie-upstream/` does not exist

## 3. Gate harness

- [x] 3.1 Build the fixture inventory from the case scripts under the corpus root; delete `DATA` / `FIXTURES` in `tests/_dev2217_fixtures.py`; seeding, `fixture_engine`, the wide-table oracle, the compile check and the server providers read only the inventory; verify 2.1 passes and the upstream `history` cases collect
- [x] 3.2 Move every corpus reader to `corpus_root()` (always absolute), remove `tests._dev2243_fixtures.CORPUS` (re-vendor script and drift self-tests excepted), add the bypass check; remove the `ossie_corpus` marker (the `tests/conftest.py` hook, the import-closure derivation, its pytest registration); verify 2.2 passes

## 4. Product fixes

- [x] 4.1 Port upstream #1038's chained-comparison rule into `slayer/core/ossie_validity.py` with upstream's message; verify 2.5 passes and every line of upstream's current `valid.txt` / `invalid.txt` gets the expected verdict
- [x] 4.2 Set `a09_aliases` to pass in `CASE_STATES` if the merge from `main` has not; verify 2.6 passes
- [x] 4.3 Fix every other failure the re-vendor of 1.3 shows (including `a30` / `a31` once DEV-2666 is merged in); no new gap is declared; stop and ask if a fix is large

## 5. Workflows and drift tool

- [x] 5.1 `scripts/ossie_schema_drift.py`: resolve the newest release tag (design decision 13), default the comparison to it, report a newer tag than the provenance's as drift, write `tag` on `--vendor` at a tagged commit; remove the `--newest-release` mode and its test; verify 2.3 and 2.4 pass
- [x] 5.2 Delete `.github/actions/ossie-upstream/`
- [x] 5.3 `.github/workflows/ossie-compliance.yml`: nightly schedule only, no `corpus` input and no upstream fetch; the in-process job runs the known gate suites by file name with `-n logical --dist loadscope --timeout=600` and a job `timeout-minutes`; `all-engines` requires it; header comment updated; verify 2.7 passes
- [x] 5.4 `.github/workflows/ossie-schema-drift.yml` compares against the newest release tag; `.github/workflows/README.md` rows updated (no weekly compliance run); verify `python scripts/ossie_schema_drift.py` runs and reports against a tag

## 6. Pin and page

- [x] 6.1 Dispatch `ossie-compliance.yml` on the branch after each re-vendor; verify every engine and the in-process job pass
- [x] 6.2 Update `docs/interfaces/ossie-compliance.md`: the release tag and commit, Layer 1 counts, Layer 2 not claimed with exact numerics open, Layer 3 claimed on all nine databases, nightly on all nine databases, no weekly run against upstream; verify the page check passes
- [x] 6.3 Update `docs/concepts/expressions.md` (comparisons do not chain); verify the doc examples test passes

## 7. Close-out

- [x] 7.1 Open the pull request, body `Fixes DEV-2669`
- [x] 7.2 Post on DEV-2669 the BigQuery diagnosis (design Context) and the post-merge acceptance checklist: three consecutive green scheduled nightlies with DuckDB, one green weekly run once upstream tags 0.3.0, the drift workflow green
- [x] 7.3 On DEV-2669, drop the weekly run from the post-merge checklist and from the issue's scope and acceptance
