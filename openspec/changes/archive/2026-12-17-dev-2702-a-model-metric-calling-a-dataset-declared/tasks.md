## 1. Tests (pr-tests)

- [x] 1.1 Write failing tests for every scenario in `specs/models/semantic-model-documents/spec.md` that this change adds, on SQLite and DuckDB. Build the shop seed documents with `tests/_dev2243_fixtures` (`document_engine`, `document_text`, `dataset`, `field`); declare aggregations through a dataset `SLAYER` entry (`slayer_extension.DatasetPayload(..., aggregations=[...])` encoded with `source_digest(<source>, reader=<backend>)`). Verify each fails on the current code for the stated reason.
- [x] 1.2 Write failing tests for the two scenarios added to `specs/queries/model-scoped-metrics/spec.md` (authoring through `storage.edit_semantic_model`; check the stored document text for the SLAYER-only placement), and verify they fail.
- [x] 1.3 Add a unit test that `expression_digest` of `foo(x) FILTER (WHERE y = 1)` returns without raising, and equals the digest of the same text reformatted (`foo( x ) FILTER(WHERE y=1)`); verify it fails today with `AttributeError`.
- [x] 1.4 Gotcha: the windowed scenario's text already loads warned today ("reads orders.amount outside an aggregate"); assert the window reason, so the test fails now. The nested `SUM(doubled_total(orders.amount))` already loads clean; its test pins that it stays clean.

## 2. One aggregate-call predicate (design decision 1)

- [x] 2.1 In `slayer/storage/model_metric_rules.py`, make the aggregate-call predicate take the document's declared non-built-in aggregation names (case-folded) and recognise a call by its written name; route `_aggregated` (both modules), `_plain_aggregate`, `aggregate_call` / `_components` / `_enclosed` and `_beyond_ossie`'s loop through it; leave `_inside_agg` `AGG`-only. Verify with the 1.1 evaluation scenario and the existing model-scoped-metric tests.
- [x] 2.2 Pass the declared names into `analyse_model_scoped` from `_decomposed_data` (datasets as loaded, after SLAYER restore) and into `DocumentScope` from `edit_semantic_model`; verify the 1.1 and 1.2 positive scenarios pass.

## 3. One ownership check (design decisions 2–4)

- [x] 3.1 Implement the ownership check through `aggregation_definition`, reporting a missing declaration and `AmbiguousAggregationError`; use it for model-scoped metric components at load (non-evaluable problem) and in `check_model_metric` (raise `UnevaluableEntityError`); verify the not-declared, ambiguous and model-metric refusal scenarios.
- [x] 3.2 Add the dataset-metric pass, reading the text through `core.syntax`: at load in `_decomposed_data` once all datasets are built, and at save in `validate_for_save`; verify the dataset-metric load scenario and both save doors of the refusal scenario.
- [x] 3.3 Report a declared call under `OVER` as non-evaluable with the binder's window reason; verify the windowed scenario.
- [x] 3.4 Make `check_model_metric` return `True` (SLAYER-only) for a metric calling a declared aggregation; verify the authoring scenario's stored text.
- [x] 3.5 Recognise a library-named call as a declared aggregation only where its value's owner declares it, at load and at save; verify the library-name scenario.

## 4. Digest (design decision 7)

- [x] 4.1 In `slayer/sql/ossie_dialects.py` `_normalized`, parse and generate separately and fall back to sqlglot's default generator when the reader's generator fails; verify 1.3 and the FILTER scenarios pass and the existing SLAYER-entry fingerprint tests still pass.

## 5. Docs, reconciliation, gates

- [x] 5.1 Update `docs/concepts/semantic-models.md` (a model-scoped metric may call a declared aggregation; held in the `SLAYER` extension) and `docs/concepts/datasets.md` (a metric's declared aggregation must be declared by the dataset owning the value), one sentence each; grep `docs/` for "outside an aggregate" and the model-metric reference rules and update any other spot.
- [x] 5.2 Reconcile with PR #789 (DEV-2464), whichever merges second: its `test_a_metrics_translation_may_call_a_declared_aggregation` (`tests/test_dialect_translation.py`) asserts `mdt.load_warning is None` and `mdt` evaluates (70), and drops its forward pointer to this issue; merge its `aggregations` plumbing in `runnable_metric` / `_dataset` with this change's; make its `_unknown_aggregations` read the same declared-name vocabulary. Verify that test passes on the merged tree.
- [x] 5.3 Run the local test scope (`la-affected-tests --base main` plus the model-scoped-metric, semantic-model-document, save-validation and SLAYER-entry suites), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors) and `poetry run la-arch-check`; all green.
