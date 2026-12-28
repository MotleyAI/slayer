## 1. Failing tests (pr-tests)

- [x] 1.1 `tests/test_composite_datasets.py`: one test per new scenario. Verify each fails on the current code with
  the probed symptom:
  - *A base grouped by an unaliased expression*: the NULL-customer total reads NULL;
  - *A grain written in another case*: the save is refused;
  - *A composite as the base*: the save is refused (the base has no key);
  - *A composite as the base and as an inner member*: the save is refused (the base has no key);
  - *A flattened field named like an internal column*: duplicate-field error;
  - *A dataset named like a member's private reading*: misread or not found.

  Run them on both in-process engines (the module's `backend` fixture).
- [x] 1.2 `tests/test_composite_save_rules.py`: *A join from a composite's name that is no column of its rows*. Verify
  it fails today: the save succeeds.
- [x] 1.3 Unit tests in `tests/test_composite_model.py`:
  - `grain_key` returns the derived key of a saved grouped dataset: the unique key for one grouping column, the
    primary key for several, under the dataset's own names (`payer_id_0`, `customer_id` for `CUSTOMER_ID`);
  - a dataset whose last stage does not group has no grain;
  - a member copy read through `CompositeReadView` carries the copy marker, and a stored dataset spelled like a copy
    does not.

  Verify each fails today.
- [x] 1.4 Do not change existing tests. None pins a composite internal name: grep `tests/` for `_slayer_member__`,
  `_slayer_reached`, `_slayer_boundary`, `_slayer_on_` and `_slayer_key_`. Verify the grep finds none.

## 2. The grain (design 1, 2)

- [x] 2.1 `slayer/core/composite.py`: rewrite `grain_key` per design 1, and keep `row_key`'s order. Verify the 1.3
  `grain_key` tests and the existing `test_a_grouped_base_*` tests pass.
- [x] 2.2 `slayer/engine/composite_reading.py` `_Reduction.base`: treat a key equal to `grain_key` as a grain whatever
  its label. Verify *A base grouped by an unaliased expression* and *A grain written in another case* pass.

## 3. Minted names, roles as data (design 3, 4, 5)

- [x] 3.1 Mint every name `composite.py`, `composite_reading.py`, `composite_checks.py` and `query_engine`
  (`_COMPOSITE_ROWS`) generate, through `slayer/core/minting.py` `mint`, with the `taken` sets of design 3. Remove
  every `_slayer_` literal from those modules. Verify `grep '_slayer_' ` finds none in them, and that
  `tests/test_law_minted_names.py` passes.
- [x] 3.2 Hold the added-key-field role from the copy's `fields` map (`key`, `key_fields`), never from its spelling.
  Verify the key-composite suites pass.
- [x] 3.3 Add a runtime-only copy marker to `SlayerDataset` (a private attribute, never stored or dumped). Set it on
  every private reading. Make `is_copy` take the dataset, and update its callers: `relationship_search`,
  `population/inference`, `query_engine`, `composite_queries`. Verify the 1.3 marker test passes, and that a dumped
  copy holds no marker key.
- [x] 3.4 `CompositeReadView.get_dataset`: look in inner storage first, then among the readings (design 5). Verify
  *A dataset named like a member's private reading* passes.
- [x] 3.5 Verify *A flattened field named like an internal column* passes.

## 4. Composites on the row stage's route (design 6, 7)

- [x] 4.1 One helper reduces a composite member under a private name with its dependencies. Use it for member copies,
  the composite base (as the row stage's population), each hop from or to a composite (edges declared on the private
  reading), and each plain copy (`self.plain`), appending every dependency it returns. Verify *A composite as the
  base* and *A composite as the base and as an inner member* pass.
- [x] 4.2 A composite base's row key is its resolved key (`check_base` and `_Reduction.base` agree). Verify with the
  4.1 tests and the existing base suites.
- [x] 4.3 Save-time refusal (design 7) in the base checks of `slayer/core/composite.py`, with a comment pointing to
  DEV-2807 as the issue that lifts it. Verify the 1.2 test passes and names the member and the field.
- [x] 4.4 One core function gives a dataset's nullable row-key columns (design 1); `_Reduction.base` matches
  null-safely when it is non-empty. Verify *A composite base keyed on a grouped grain* passes.
- [x] 4.5 A `base` join's `on` names are read by their declared spelling, at save and in the reading. Verify *A join
  written in another case* passes.

## 5. Docs and gates

- [x] 5.1 `docs/concepts/composite-datasets.md`, "By base": one sentence saying the base can be any dataset: a table, a
  dataset that groups (each group one row, the NULL group included), or another composite. Verify that
  `tests/test_docs_guards.py` passes.
- [x] 5.2 Run the local test scope (`la-affected-tests --base main`, plus every composite test file), `ruff`,
  `basedpyright` (no new errors vs the baseline) and `la-arch-check`. Verify all are green.
