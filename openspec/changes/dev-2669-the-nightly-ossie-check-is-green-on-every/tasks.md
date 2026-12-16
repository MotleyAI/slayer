## 1. Base

- [ ] 1.1 Once dev-2663 (PR #772) has merged to `main`, merge `origin/main` (no rebase, no stash); verify `git log` shows the merge and `openspec validate dev-2669-the-nightly-ossie-check-is-green-on-every --strict` still passes
- [ ] 1.2 Re-check each MODIFIED block in `specs/compatibility/ossie-compliance/spec.md` and `specs/models/semantic-model-documents/spec.md` against the merged corpus (`openspec/specs/…`): every sentence and scenario the corpus holds is kept, only this change's edits differ; verify by diffing each block with its corpus requirement
- [ ] 1.3 Re-vendor at the current upstream `main` with `scripts/ossie_schema_drift.py --vendor <checkout>`; verify the drift check against that commit reports no drift (gotcha: upstream moves almost daily before RC1 — repeat 1.3 and section 6 each time it does)

## 2. Tests first (pr-tests stage)

- [ ] 2.1 Fixtures from scripts: tests that a scripted `connect("history")` + `modelFile(...)` fixture is seeded and run with no gate declaration, and that a script naming a missing fixture fails the gate naming the script (spec: "A new upstream fixture runs with no change to the gate", "A script naming a missing fixture fails the gate")
- [ ] 2.2 One corpus root: tests that an alternate root's extra `invalid.txt` line is collected by the expression-fixture check, that a new corpus-reading module is marked `ossie_corpus` with no hand edit, that a module reading `tests/fixtures/ossie_corpus` by path fails the bypass check, and that the selection contains the known gate suites
- [ ] 2.3 Release-tag resolution: unit tests over tag lists covering `osi-0.1.1-rc1`, an RC1 then its release, `-incubating`, annotated (peeled) tags, an unparseable tag, and no qualifying tag (fetch failure, exit 2); drift scenarios "A newer release tag" and "The pinned release tag"
- [ ] 2.4 Provenance and page: tests that a re-vendor at a tagged commit records `tag`, at an untagged one records none, and that the page check requires the tag and commit and follows an RC1 → release move
- [ ] 2.5 Chained comparisons in the validity check: every scenario of the `models/semantic-model-documents` delta, verdicts compared with upstream's validator; the Mode-B scenarios of `queries/expression-grammar` (pinning the existing refusal)
- [ ] 2.6 Repeated order keys: `queries/result-order` scenarios, emission checked for SQL Server and DuckDB; the `a09_aliases` declaration becomes pass on every engine (spec: "The pinned release has no wide-table or query-case gap") and a gap declaration fails the check
- [ ] 2.7 Workflow shape: a test reading `.github/workflows/ossie-compliance.yml` asserts the in-process job runs on the nightly schedule too, `all-engines` requires it in every mode, the job has `timeout-minutes`, selects by the `ossie_corpus` marker with `-n logical --dist loadscope`, and the dispatch input offers `vendored`, `release` and `main`

## 3. Gate harness

- [ ] 3.1 Build the fixture inventory from the case scripts under the corpus root; delete `DATA` / `FIXTURES` in `tests/_dev2217_fixtures.py`; seeding, `fixture_engine`, the wide-table oracle, the compile check and the server providers read only the inventory; verify 2.1 passes and the upstream `history` cases collect
- [ ] 3.2 Move every corpus reader to `corpus_root()`, remove `tests._dev2243_fixtures.CORPUS` (re-vendor script and drift self-tests excepted), derive the `ossie_corpus` marker in `tests/conftest.py` from each module's import closure, add the bypass check and the suite guard; register the marker in pytest config; verify 2.2 passes

## 4. Product fixes

- [ ] 4.1 Port upstream #1038's chained-comparison rule into `slayer/core/ossie_validity.py` with upstream's message; verify 2.5 passes and every line of upstream's current `valid.txt` / `invalid.txt` gets the expected verdict
- [ ] 4.2 Drop a repeated order key by value identity in the order emission (declared and default orders), generic across dialects; set `a09_aliases` to pass in `CASE_STATES`; verify 2.6 passes and SQL Server emission orders each key once
- [ ] 4.3 Fix every other failure the re-vendor of 1.3 shows (including `a30` / `a31` once DEV-2666 is merged in); no new gap is declared; stop and ask if a fix is large

## 5. Workflows and drift tool

- [ ] 5.1 `scripts/ossie_schema_drift.py`: resolve the newest release tag (design decision 14), default the comparison to it, report a newer tag than the provenance's as drift, write `tag` on `--vendor` at a tagged commit; verify 2.3 and 2.4 pass
- [ ] 5.2 `.github/actions/ossie-upstream/action.yml`: take a ref input (`release` → the resolved tag's commit, or `main`) and check that commit out; verify a dry run of the resolve step names the tag and commit
- [ ] 5.3 `.github/workflows/ossie-compliance.yml`: the in-process job runs nightly (vendored) and weekly (release tag), marker selection, `-n logical --dist loadscope --timeout=600`, a job `timeout-minutes`; `all-engines` requires it always; dispatch input `vendored | release | main`; header comment updated; verify 2.7 passes
- [ ] 5.4 `.github/workflows/ossie-schema-drift.yml` compares against the newest release tag; `.github/workflows/README.md` rows updated; verify `python scripts/ossie_schema_drift.py` runs and reports against a tag

## 6. Pin and page

- [ ] 6.1 Dispatch `ossie-compliance.yml` on the branch with `corpus=vendored` after each re-vendor; verify every engine and the in-process job pass
- [ ] 6.2 When upstream tags 0.3.0 RC1 (or the release), re-vendor at the tag; verify the provenance names the tag and commit and the drift check against it reports no drift
- [ ] 6.3 Update `docs/interfaces/ossie-compliance.md`: the release tag and commit, Layer 1 counts, Layer 2 not claimed with exact numerics open, Layer 3 claimed on all nine databases, nightly on all nine databases; verify the page check passes
- [ ] 6.4 Update `docs/concepts/expressions.md` (comparisons do not chain); verify the doc examples test passes

## 7. Close-out

- [ ] 7.1 Open the pull request only after 6.2, body `Fixes DEV-2677` and `Part of DEV-2669` (`Fixes DEV-2669` only if the published release is pinned)
- [ ] 7.2 Post on DEV-2669 the BigQuery diagnosis (design Context) and the post-merge acceptance checklist: three consecutive green scheduled nightlies with DuckDB, one green weekly run at the release tag, the drift workflow green, and the re-pin at the published release when its tag appears
