## 1. Harnesses and tests (pr-tests)

- [x] 1.1 Apply the approved arc42 edits E1–E4 verbatim (design.md decision 18) to `architecture/semantics.arc42.md`; verify with `la-arch-check`
- [x] 1.2 Write `tests/test_dev2426_determined_partition_keys.py` covering every scenario of the delta specs:
  - partitioned-aggregates › Determined partition keys execute as their by-name spelling, plus the modified scenarios;
  - the transforms determined-key scenarios;
  - the two window scenarios.

  Use the DEV-2119 `orders` fixture (`tests/_dev2119_fixtures.py`) on SQLite and DuckDB, the by-name spelling as the oracle, plus the literal values. Verify the tests fail on the current HEAD for the right reason (refusal or join-back error), not on a fixture error.
- [x] 1.3 Align the three approved tests (design.md decision 17); verify they fail on HEAD only where the plan changes behaviour

## 2. One determination predicate

- [x] 2.1 Extend `undetermined_witness`: a transform is determined through its result grain; a calendar-coarser bucket of a member bucket over the same source is determined (`nests_into`). Add one non-raising entry point over the query's population that every check calls with the grain it judges against (the query grain or an operand grain); it returns the first undetermined sub-key (decision 16). Verify with unit tests on the predicate.

## 3. Binding

- [x] 3.1 Delete the aggregate-bearing refusal in `binding._bind_partition_keys` (and `_carries_attached_value` if it becomes unused). Verify the S15 bind scenarios.
- [x] 3.2 In `bind_inputs._validate_partition_keys`: a transform key and a time bucket are judged by the predicate against the query grain, and a calendar-coarser bucket stays a bucket key. The existing ambiguity error is unchanged. Verify the calendar-coarser and week scenarios.

## 4. Checker

- [x] 4.1 `check_combined_partition_keys` calls the predicate against the query grain, after nested grains have settled (decision 8). The undetermined error keeps its wording (decision 15).
- [x] 4.2 `check_transform_partition_keys_in_operand_grain` and `check_window_keys_in_operand_grain` call the predicate against the operand grain, with "is not determined by" wording. Verify the undetermined-key scenarios and the aligned ledger row.

## 5. Carrier

- [x] 5.1 The reader interns each determined non-member key as a hidden field at its cells and the combined join-back pairs the producer's grain slot with that value slot; the query grain stays as written (decision 7). Verify the lower/attached/transform/ungrained-inner/filter/order/sibling scenarios.
- [x] 5.2 Make attached constituents in a carried key attach at the reader before the producer's join-back, staged per engine P6. Verify the attached-aggregate and transform key scenarios.
- [x] 5.3 Re-bucket calendar-coarser keys from the member bucket (decision 11). Verify the time-spine scenario.
- [x] 5.4 Carry the cross-dataset key in reader and home coordinates and keep the mode gate (decision 10). Make the untrusted pin follow the to-one input policy (decision 9). Verify the cross-dataset and untrusted-hop scenarios.
- [x] 5.5 Rank and window operand domains carry determined keys per domain cell, including keys only the union of the inner grains determines. Verify the transform and window scenarios.
- [x] 5.6 Check raw-rows mode (`distinct_dimension_values=False`) with a determined key: no added column or row. If partitioned aggregates are legal there and behave otherwise, stop and ask.

## 6. Docs and gates

- [x] 6.1 Update `docs/concepts/expressions.md` (partition_by around lines 187, 247, 254, 453 and 469, plus the window-functions section) and `slayer/memories/help_content/04_transforms.md:53` to state the determination rule. Verify by grepping the docs for "must be a member" / "query dimension" wording about partition keys.
- [x] 6.2 Run the local test scope (`la-affected-tests --base main`), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` and the enforcement bundle (`la-arch-check`, likec4 validate); verify all green.
