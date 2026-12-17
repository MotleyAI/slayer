## Why

Every valid Ossie semantic-model document should load with Ossie's meaning (DEV-2451 target 2). Two gaps remain:
- 122 valid vendored 0.3.0 documents warn "in an older format" on every load, because the in-memory upgrade drops their valid `relationships: []`.
- A dialect entry translated for another database can carry a function the target does not have. It then loads silently and fails at query time, as a raw database error for a field and as `UnknownFunctionError` for a metric.

## What Changes

- **A current-form document is a fixed point of the in-memory upgrade.**
  - Each upgrade step rewrites only an earlier form it finds.
  - A valid 0.3.0 document, `relationships: []` included, loads with no upgrade warning, and an unchanged save reproduces its text.
- **The Ossie corpus loads quietly.**
  - Every vendored semantic-model document, `.json` included, loads with no warning beyond the load warnings of its pinned not-evaluable entities.
  - Each pinned refusal names the Ossie clause that requires or permits it.
- **Translation fails closed.**
  - A translated candidate is skipped when it keeps a function sqlglot does not recognise while being read in another dialect than the datasource's own.
  - A metric's candidate is skipped when its text does not parse in SLayer's expression reader or names a function SLayer does not know.
  - With no candidate left, the entity loads inert with a load warning listing each rejected candidate, and every query reading it raises `UnevaluableEntityError` with that reason.
- **Selection itself is unchanged.**
  - A field runs its own-dialect entry verbatim, else its `sql`.
  - A metric evaluates its `sql`, Ossie's only portable form.
  - The metric candidate order (`sql`, `ANSI_SQL`, the own-dialect entry, then other entries in document order) is now written into the spec as the code already applies it.
- **Unused code removed.** The unused `select_expression` in `slayer/sql/ossie_dialects.py` is deleted.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/semantic-model-documents`:
  - the load translation's candidate order and skip rule;
  - an expression with no trustworthy candidate as an entity SLayer cannot evaluate yet;
  - the corpus loading quietly, `.json` documents included;
  - a current-form document loading with no upgrade warning.

## Impact

- **Code:**
  - `slayer/storage/document_upgrade.py` (fixed point);
  - `slayer/sql/ossie_dialects.py` (translation check; `select_expression` removed);
  - `slayer/storage/document_mapping.py` (`runnable_field`);
  - `slayer/storage/semantic_models.py` (`_runnable_metric`, load warnings).
- **Tests:**
  - `tests/test_dev2243_corpus.py`;
  - a new fixed-point test over the corpus and `tests/fixtures/format_freeze/`;
  - a new dialect-translation scenario test on DuckDB and SQLite.
- **Docs:** the dialect section of `docs/concepts/datasets.md`, and the Ossie pages that describe translation.
- **Linear:** DEV-2464 was narrowed to its items 1 and 5 on 2026-12-16. Items 2–4 and 6–8 moved to DEV-2695, DEV-2696, DEV-2697 and DEV-2698.
- **Merge order:** this branch carries DEV-2452 (PR #783), which merges first.
