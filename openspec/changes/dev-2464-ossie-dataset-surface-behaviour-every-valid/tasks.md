## 1. Tests (pr-tests stage; every test fails before the implementation)

- [ ] 1.1 Fixed-point test: the in-memory upgrade returns every Ossie corpus document and every `tests/fixtures/format_freeze/` document unchanged. Verify it fails today on the 122 harvested `relationships: []` documents.
- [ ] 1.2 Quiet-load scenario: a `0.3.0.dev0` document with `relationships: []` loads with no upgrade warning, and an unchanged dataset save reproduces the text byte for byte (YAML and SQLite stores).
- [ ] 1.3 `tests/test_dev2243_corpus.py`: select `.json` semantic-model documents (`examples/minimal.json`) and assert that each load emits no warning beyond the pinned entities' load warnings. Give every pin its Ossie clause (opaque entry, Layer 3 code, model-metric qualification, `AGG` on a non-measure), with a check that no pin lacks one.
- [ ] 1.4 Dialect-translation scenarios on SQLite and DuckDB, one test per spec scenario of "Every construct the 1.x importer converted keeps its meaning natively" and "Entities SLayer cannot evaluate yet still load":
  - the Snowflake `TRY_TO_DOUBLE` field;
  - the `SOME_SF_UDF` field: inert, and no query carries it;
  - the `jaccard` own-dialect entry: verbatim on DuckDB, inert on SQLite;
  - the `SUM(TRY_TO_DOUBLE(amount))` metric;
  - own-dialect before other entries for a metric with no `sql`;
  - a metric with `sql` evaluating `sql`;
  - two skipped candidates, both reported;
  - a DAX/MDX-only metric.
- [ ] 1.5 Run the local test scope and confirm the new tests fail for the stated reason, not on collection.

## 2. Implementation (pr-implement stage)

- [ ] 2.1 `slayer/storage/document_upgrade.py`: each step leaves current content untouched (`_relationships` keeps a list it did not change). Verify with 1.1 and 1.2.
- [ ] 2.2 `slayer/sql/ossie_dialects.py`: one candidate-order and skip function for fields and metrics, as the spec states. A field's candidate read in a non-own dialect is skipped when sqlglot reads an unrecognised (`Anonymous`) function. A metric's candidate is skipped unless its text parses in `core.syntax` and names only library functions. Each skip carries its reason. Remove the unused `select_expression`. Verify with 1.4.
- [ ] 2.3 `slayer/storage/document_mapping.py::runnable_field` and `slayer/storage/semantic_models.py::_runnable_metric` use 2.2. An expression with no candidate left gets one load warning naming each dialect, the datasource's dialect and every skip reason, and `UnevaluableEntityError` carries the same reason at query time. Verify with 1.4.
- [ ] 2.4 Update the corpus manifest for any entity that 2.2 newly makes inert, each with its clause. Verify with 1.3.
- [ ] 2.5 Docs: the dialect-translation section of `docs/concepts/datasets.md` and the Ossie pages that describe translation (`grep -rn "translat" docs/`). Verify the docs build and `zensical.toml` nav is unchanged (no new page).
- [ ] 2.6 Run the local test scope (`la-affected-tests`), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline) and the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`), and fix until all are green.
