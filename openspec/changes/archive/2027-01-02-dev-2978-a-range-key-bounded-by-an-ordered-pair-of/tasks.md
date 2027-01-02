## 1. Tests first

- [x] 1.1 Write failing tests for every scenario the four spec deltas add, in the existing files of each area
  (`tests/test_conditioned_relationships.py` and its neighbours for range keys, hops and `as_of(n)`; the
  conditioned-join emission tests; the `validate_datasets` range-key tests; the stored-format tests); verify each new
  test fails for the reason its scenario names
- [x] 1.2 Add the issue's repro as an end-to-end test on DuckDB and SQLite: `levels`, `price`, the stage `k`, the
  query-scoped `cur`, reading `levels.tier` and `price.fee`; verify it fails with `DistinctDimensionValuesError`
  before the change
- [x] 1.3 Add the native/generic parity test on DuckDB over the eight data cases of the scenario "Parity on date and
  sequence"; verify it fails before the change
- [x] 1.4 Add live Tier 1 parity cases for the step query and the chain onto `price` beside the existing
  tier-at-sale live cases; verify they are collected under the `integration` marker

## 2. Axiom

- [x] 2.1 Replace the text of semantics axiom 3.5 after its first sentence with sub-clauses 3.5.1 to 3.5.4 exactly as
  design decision 7 quotes them, each tagged `[enforced: test:tests/test_conditioned_relationships.py]`; verify
  `poetry run la-arch-check` passes

## 3. Declaration

- [x] 3.1 `RangeKey.start` and `.end` accept a name or a non-empty list, kept as written, with one accessor giving
  each bound's fields as a tuple; every reader uses the accessor; verify the declaration scenarios pass and that no
  code outside `core/range_keys.py` reads `.start` or `.end` directly
- [x] 3.2 Save checks: lengths, a field named twice, types per position, orderability; `range_key_text` renders a
  list bound; verify the refusal scenarios pass with typed `RangeKeyError`s
- [x] 3.3 As-of recognition per end field, the window ordered by all start fields in order; verify the as-of
  scenarios pass

## 4. Interval hop

- [x] 4.1 Recognise the expanded lower and upper tests of any length, operand and branch order free, the guard as a
  branch of the same `or`; `IntervalHop.instant` is a tuple; a one-value test stays a single comparison; verify the
  recognition scenarios and near-misses pass
- [x] 4.2 Shorter instants: test against the leading bound fields, exclusive upper test required; verify the two
  shorter-instant scenarios pass
- [x] 4.3 Save-time comparability per value of the instant; verify "An incomparable value of a point" passes
- [x] 4.4 Duplicate starts on an as-of key: at most one row matches a point instant and a shorter instant, by the
  mechanism the single-field form uses; verify "A point hop on an as-of key is trusted" passes

## 5. as_of(n)

- [x] 5.1 `AsOf` carries its index; parse `as_of()` and `as_of(n)`, unparse `as_of(1)` as written; `AsOfKey` carries
  the index and types as the value it is compared with; verify a condition round-trips through respelling unchanged
- [x] 5.2 Refuse `as_of(0)`, a negative, fractional or non-literal index at save, the message saying the index counts
  from 1; verify the two save-refusal scenarios pass
- [x] 5.3 Carry the instant as a tuple along the path (`instant_sources`, `native_instant`, the SQL substitution);
  refuse an index beyond its length with the typed error of the scenario; verify the carried-instant scenarios pass
- [x] 5.4 The refusals of `as_of()` outside a condition cover `as_of(n)`; verify with a field expression reading
  `as_of(2)`

## 6. SQL

- [x] 6.1 Emit a several-field test as written, with an `IS NOT NULL` conjunct per instant value after the first; keep
  the `COALESCE` bound for a one-value test, a shorter instant
  included; verify the three new open-end scenarios pass
- [x] 6.2 Native as-of join on DuckDB and MotherDuck for a point instant: a dialect hook emitting the row-value
  inequality and the NULL-keyed equality, `native_match` and the native branch of `sql/generator.py` reading points;
  verify the native scenarios and the parity test pass
- [x] 6.3 Compare the DuckDB plan and timing of the native form against the generic join on a generated log (design
  Risks); if the native form is slower, stop and raise it as a plan question
- [x] 6.4 Decline the native as-of join when the hop's pairs name a field beyond the range key's key, one start
  field or several; verify "A pair beyond the key takes the generic form" on DuckDB
- [x] 6.5 Take the native point join only when each start field after the first has non-NULL evidence; declare
  `levels.seq` `not_null` in the native fixtures; verify "A nullable later start field takes the generic form"

## 7. Data check

- [x] 7.1 `rows_query` reads every bound field; bounds of several fields are ranked to scalars and checked by the
  existing flags; a bound of one field emits today's statement; verify the new `validate_datasets` scenarios pass and
  the existing statement snapshots are unchanged
- [x] 7.2 Add the `partial_end` kind, its rows excluded from the other kinds; verify "A partly NULL end" passes on
  every surface that reports findings

## 8. Storage and surfaces

- [x] 8.1 Payload version 7 for a list bound: `_Payload.version`, `KNOWN_VERSIONS`, `least_version`, decode; verify
  the two stored-format scenarios pass and a version-5 document is unchanged byte for byte
- [x] 8.2 `inspect`, search rendering, the Ossie SLayer-only report, MCP and REST schemas accept and show list
  bounds; verify with `inspect` on `levels` and a schema test for the `start` alternative
- [x] 8.3 Both help topics (`slayer/help/content/json/01_datasets.md`, `slayer/help/content/sql/01_datasets.md`) and
  `docs/concepts/datasets.md`: list bounds, the expanded test, shorter instants, `as_of(n)` with the statement that
  the index counts from 1 and the example of `as_of(2)` reading `seq` after a hop on `(day, seq)`; verify the help
  budget test passes

## 9. Gates

- [x] 9.1 Run the tests in the local scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`,
  `poetry run la-arch-check`; verify all pass
- [x] 9.2 Run the live Tier 1 parity cases on the locally runnable backends; verify the pair hop and the chain return
  the same rows on each
