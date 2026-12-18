## 1. Tests (pr-tests)

- [ ] 1.1 Load scenarios of `models/semantic-model-documents` ("A metric calling a function SLayer does not know loads not evaluable", "The reason is the load translation's", "The text the load runs is the one judged", "A metric over another model's dataset gets no unknown-function warning") on SQLite and DuckDB via `tests/_dev2243_fixtures.document_engine`. Each asserts the exact reason string on the load warning and on the query's `UnevaluableEntityError`, and the corresponding test fails on the current code
- [ ] 1.2 Save scenarios: dataset tool and storage dataset save refused, with the stored document unchanged; an unrelated edit keeps `unk`; a whole-document text save keeps `unk` and `munk`; `edit_semantic_model` refuses `munk` and `munk2` with the unknown reason, not "outside an aggregate" or "unqualified". Each fails on the current code where the behaviour changes
- [ ] 1.3 Regressions stay green: DEV-2702 ownership reason for a name another dataset declares, declared aggregations still evaluate, a library-named call over another dataset's declaration stays the library function
- [ ] 1.4 Find existing tests pinning the old reasons for unknown calls ("outside an aggregate" / "only inside an aggregate" / "is not an expression SLayer can parse" for an unknown function, `tests/test_dev2243_corpus.py` `REASON_CATEGORIES` / `NOT_EVALUABLE`). Ask the user's approval to align each, naming files and changes, before editing

## 2. Core predicate

- [ ] 2.1 Move `_unknown_aggregations` and its reason text from `slayer/sql/ossie_dialects.py` into `core` beside the reader, folding in parse-time `UnknownFunctionError`. `metric_translation` uses it; verify `tests/test_dialect_translation.py` and `tests/test_osi_dialect_tokens.py` pass unchanged

## 3. Dataset metrics

- [ ] 3.1 Generalise `undeclared_dataset_metric_call` (`slayer/storage/declared_aggregations.py`) into the per-call classifier (ownership | unknown | no verdict for a value reading outside the scope); drop the early "nothing declared" return. Verify with the 1.1 dataset-metric load scenarios
- [ ] 3.2 Save: `refuse_undeclared_aggregations` raises `UnevaluableEntityError` with the unknown reason for added or changed metrics. Verify with the 1.2 dataset save scenarios

## 4. Model-scoped metrics

- [ ] 4.1 Load: run the predicate on every model-scoped metric's final expression (core, restored, `SLAYER`-held) before `_analyse`; `_unparseable` maps parse-time unknowns to the same reason. Verify with the 1.1 model-scoped scenarios
- [ ] 4.2 Save: `check_model_metric` runs the predicate first, before the aggregate, ownership and column checks. Verify with the 1.2 `edit_semantic_model` scenario

## 5. Docs and gates

- [ ] 5.1 Update every `docs/` page that lists not-evaluable entities or load warnings (grep "not evaluable" / "load warning") with the unknown-function case
- [ ] 5.2 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline) and `la-arch-check`, all green
