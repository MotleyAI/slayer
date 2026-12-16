## 1. Tests (pr-tests)

- [x] 1.1 `Call.of` unit tests: a null argument is absent; `1` and `1.0` give equal calls; argument order does not
  matter; no arguments give empty `arguments`; a call with a number argument and one with a field argument are
  hashable and usable as dict keys — verify they fail before `Call` exists
- [x] 1.2 Translation test: one function under distinct arguments in the selection (two aliases), in `where` and in
  `orderBy`, plus a parameterless function — the shaped rows key each function object by its `Call`, the query is
  the one the text key gives today, and error and warning wording names the call by its function
- [x] 1.3 Choices test: `exposed_functions` carries each field parameter's choices on `OfferedFunction`, and the
  schema's field enum lists exactly them
- [x] 1.4 Test that `call_segment` and `split_segment` are gone from `slayer.graphql`

## 2. Typed call key (pr-implement)

- [x] 2.1 Add `Call` and `SchemaPath` to `slayer/graphql/catalog.py` (design D1, D2); verify 1.1 passes
- [x] 2.2 `DatasetSpec.aggregation` and `DatasetEntry.resolve` read `(Call, field)`; `Resolved` holds `call` in
  place of `function` and `arguments` (D4)
- [x] 2.3 Build `Call`s in `selected`, `_aggregate_leaves` and `_Builder._aggregate`; `_Builder.resolve` adds only
  the `site`; `wording` and `_Builder._calls` read the `Call` (D3, D4)
- [x] 2.4 Every output function field resolves by its `Call` in `types._function_field` (D5); verify 1.2 passes
- [x] 2.5 Remove `call_segment`, `split_segment` and `catalog`'s `json` import; verify 1.4 passes

## 3. Field choices once (pr-implement)

- [x] 3.1 `_caller_parameters` returns each field parameter's choices; `OfferedFunction` carries them;
  `members._stand_ins` and `catalog._parameters` read them, and `parameter_choices` keeps its one caller (D6);
  verify 1.3 passes

## 4. Gates

- [ ] 4.1 The GraphQL suites (`tests/gql/`, `tests/test_graphql*.py`, `tests/test_aggregation_eligibility.py`) pass
  unchanged, `tests/gql/golden/shop_schema.graphql` untouched
- [x] 4.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline) and
  `la-arch-check` pass
