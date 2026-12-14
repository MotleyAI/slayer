## 1. Tests first (pr-tests)

- [x] 1.1 Drift-check tests in `tests/test_ossie_schema_drift.py` (fake tree and raw responses). Cover: a file upstream removed (exit 1, `Upstream removed <path>`, never exit 2); a file upstream added under a managed path (exit 1); a changed file's diff; a reformatted schema (exit 0); `--ref <sha>` reads the tree and raw URLs at that sha; a truncated tree or HTTP error (exit 2); a provenance-listed file missing locally (exit 1, named); the bearer header when `GITHUB_TOKEN` is set and its absence otherwise. Align the 404-based tests (`test_missing_upstream_example_is_a_fetch_failure` and the `_upstream` fake) to the tree-based check. Verify: they fail on the current script.
- [x] 1.2 Tests that `--only` is rejected by the CLI, that the corpus provenance has no `scoped` key and names one 40-hex commit, and that the managed set includes `core-spec/extended_metadata.md`, `extensions/function_mappings.md` and `core-spec/grammar/`. Retire the scoped-vendor tests (`test_a_scoped_vendor_*`, `test_a_default_scoped_vendor_*`, `test_the_query_cases_and_layer2_spec_are_vendored_at_a_recorded_upstream_commit`'s scoped branch). Verify: they fail now.
- [x] 1.3 Reader tests in `tests/test_ossie_gate_case_scripts.py`. Cover an `executeJson` row case (header from the column `name`s in order, rows in column order, JSON `null` → NULL, numbers by logical type, `expression` and `sql_name` kept); an `executeJson` error case (code read); aliases and a repeated entry, as in `a28` and `e30`; and that an unknown command still fails naming the script and line. Verify: they fail now.
- [x] 1.4 A collection test: the gate's in-process suites (the `ossie-compliance.yml` in-process list) collect with no error over the corpus root. Verify: it fails over the probe corpus (`SLAYER_OSSIE_CORPUS`).
- [x] 1.5 A test that `tests/fixtures/ossie_pre_freeze/` is byte-identical to the blobs its `provenance.yaml` records, at the one pre-freeze commit `044de3fc02edaed82c86d17ae5ac2d08504c4b43`. Verify: it fails until the copy exists.
- [x] 1.6 Align the compliance-page check: replace `test_layer3_is_claimed_on_every_tier1_database` with the rule that Layer 3 is claimed exactly on the databases where every wide-table cell passes, and otherwise "Layer 3 is not claimed" is stated with the planned cases listed (spec: `compatibility/ossie-compliance`). Verify: it passes on the current corpus (all cells pass, all nine claimed) and on a fake declaration with one gap.

## 2. Script (`scripts/ossie_schema_drift.py`)

- [ ] 2.1 Add `core-spec/extended_metadata.md` and `extensions/function_mappings.md` to `MANAGED_FILES` and `core-spec/grammar/` to `MANAGED_DIRS`; update the module docstring (concise). Verify: 1.2's managed-set test passes.
- [ ] 2.2 Remove `--only`, `vendor_scoped`, `_in_scope`, the `scoped` provenance key and any reader of it. Verify: 1.2 passes.
- [ ] 2.3 Rewrite the drift check per design decision 5, with `--ref` and `GITHUB_TOKEN`. Pass `GITHUB_TOKEN: ${{ github.token }}` in `.github/workflows/ossie-schema-drift.yml` and update its header comment. Verify: 1.1 passes, and `test_workflow_installs_pyyaml_from_a_wheel` still passes.

## 3. Re-vendor and the pre-freeze copy

- [ ] 3.1 Fetch apache/ossie and run `poetry run python scripts/ossie_schema_drift.py --vendor <checkout at upstream main HEAD>`. Record the commit; it was `c1ea0dd` at planning. Then restore `slayer/ontology/schemas/ontology.json` to its committed (pre-freeze) bytes. Verify: the provenance names one commit with no `scoped` key, `m0_ansi_qualified.ossie.yaml` and `e10_name_collision.ost` are gone, the new paths and examples are present, and `poetry run python scripts/ossie_schema_drift.py --ref <commit>` exits 0.
- [ ] 3.2 Create `tests/fixtures/ossie_pre_freeze/`. It holds the `044de3f` bytes (from git history, `git show 17c6b6c43:tests/fixtures/ossie_corpus/<path>`) of exactly the files `tests/_dev2474_fixtures.py`, `_dev2475_fixtures.py`, `_dev2476_fixtures.py` and `_dev2594_fixtures.py`, and any other ontology feature test, load as fixtures, plus a `provenance.yaml` (commit and blob shas). Add it to `living-architecture.yaml` `exempt`, and to the pyproject basedpyright and pytest exclusions if it holds Python. Verify: 1.5 passes.
- [ ] 3.3 Point the ontology feature tests' fixture helpers at the copy, by design decision 1's rule; corpus checks stay on the corpus. Verify: the ontology feature tests (`test_dev2474_*`, `test_dev2475_*`, `test_dev2476_*`, `test_dev2594_*`, `test_law_concept_queries_are_ordinary.py`, `test_ontology_*`) pass, except the corpus checks attributed to DEV-2667 in 4.4.

## 4. Gate reader, declarations and gaps

- [ ] 4.1 Teach `tests/_ossie_case_scripts.py` to read `executeJson` per design decision 8, and wire JSON cases into the wide-table suites (`tests/_ossie_gate_suite.py`, `tests/test_ossie_gate.py`, `tests/test_ossie_gate_compile.py`). Verify: 1.3 and 1.4 pass.
- [ ] 4.2 Fix or move into test bodies every module-level corpus read that fails on the new corpus (design decision 10). Verify: 1.4 passes and the unit suite collects with no error.
- [ ] 4.3 Declarations: add every new wide-table case (`a23`–`a28`, `e27`–`e31` as upstream names them) and query case (`dayofweek_iso*`, `greatest_least_null*`, `numeric_semantics*`) to `CASE_STATES` / `QUERY_CASE_STATES`, pass or `gap(issue, error, *engines)`, and remove `e10_name_collision`. Verify: `test_every_wide_table_case_is_declared` and `test_every_query_case_is_declared` pass on SQLite and DuckDB.
- [ ] 4.4 Run the local test scope (`la-affected-tests --base main` plus every test reading the corpus or the ontology fixtures; the plan-time probe list was the 175 files matching `ossie_corpus|_osi_helpers|_dev2243_fixtures|_validity_corpus|_dev2217_fixtures|_ossie_gate|_ossie_case_scripts|_dev2220_compliance|_dev2446_required|ontology|ossie_schema_drift`). Classify each new failure:
  - (a) A corpus-pinning test whose data must follow the new corpus: align in place. That covers the `examples/` count, the script counts, `NOT_EVALUABLE` / `REFUSED` / `UNRESOLVED` / `UNPARSEABLE` for new harvested documents, and the Layer 1 spec-table manifest lines.
  - (b) A gap: a strict xfail with `raises=` and the issue, by design decision 14's attribution.
  - (c) A test whose logic must change, e.g. the corpus oracle's dialect-text choice for `harvested/9899247a0a77.yaml`: STOP and ask for approval.
  - (d) A failure no issue owns: STOP and ask.

  Include `test_the_packaged_schemas_are_the_vendored_ones[ontology.json]` and the `test_dev2474_upstream_oracle.py` checks named in design decision 4 as DEV-2667 gaps. Verify: the scope passes with every new failure a strict xfail naming its issue.
- [ ] 4.5 Dispatch `ossie-compliance.yml` on the branch (`gh workflow run ossie-compliance.yml --ref <branch> -f corpus=vendored`). Declare each server cell that newly fails as a gap on its engine; leave failures that also occur on `main` (BigQuery, DEV-2669) undeclared. Re-dispatch until every engine except those pre-existing failures is green. Verify: the dispatched run's server jobs pass, apart from the pre-existing failures.

## 5. Docs

- [ ] 5.1 `docs/interfaces/ossie-compliance.md`: the new revision, with `REVISION` in `tests/_dev2220_compliance_gaps.py`; the per-engine counts and planned lists; the Layer 3 claim per the declarations. `docs/interfaces/ossie-layer-3.md`: replace "SLayer knows of no deviation" with a pointer to the compliance page's planned list. Verify: `tests/test_dev2220_compliance_page.py` passes.

## 6. Finish

- [ ] 6.1 `openspec validate dev-2662-ossie-corpus-re-vendored-at-the-030-spec --strict`, `poetry run ruff check slayer/ tests/ scripts/`, `poetry run basedpyright` (no new errors vs the baseline), and `poetry run la-arch-check`. Verify: all green.
