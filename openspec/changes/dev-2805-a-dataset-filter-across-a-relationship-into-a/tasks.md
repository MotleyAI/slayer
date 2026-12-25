## 1. Tests (pr-tests)

- [ ] 1.1 Add the fixture datasets to `tests/_dev2210_fixtures.py` (`probe` and its variants, `win`, `loop_qb` /
  `probe_loop`, a second query-backed dataset for the any-depth case, a broken query-backed dataset); verify the
  existing `tests/test_dev2210_join_target_model_filters.py` still collects and passes
- [ ] 1.2 Write one test module for the scenarios of *A model filter's reads into a query-backed model are read by
  the statement*, over SQLite, DuckDB and Postgres; verify each fails before implementation for the reason the
  design's Context names
- [ ] 1.3 Add a test that every declared stage read of each planned stage is an emitted relation, for the shapes of
  1.2; verify it fails or errors before implementation
- [ ] 1.4 Write tests for *A filter's relationship whose target is absent is refused* at the generator level
  (a bundle lacking the target, every supported dialect), including the unchanged opaque qualifier; verify the
  refusal test fails before implementation and the unchanged case passes
- [ ] 1.5 Write tests for the four new scenarios of *Filters whose dataset reaches itself are refused* (both save
  doors, the stored cycle at query time, the accepted non-cycle, the stage-only cycle); verify the refusals fail
  before implementation
- [ ] 1.6 Write resolver parity tests: the engine's and the renderer's resolution of one qualifier agree for a
  product hop in a query frame, a list child, an ambiguous hop and a revisiting hop; verify they pin today's
  differences as failures

## 2. Implementation (pr-implement)

- [ ] 2.1 One qualifier resolver in `slayer/sql/field_expansion.py` with a raising and a lenient caller;
  `_resolve_owner` in `slayer/engine/field_dependency.py` calls the lenient one; verify 1.6 passes and no golden
  SQL changes
- [ ] 2.2 Extract the row-read closure in `slayer/engine/field_dependency.py`, with the query-backed leg over stage
  reads only; `_filter_cycle` is "the closure reaches its start"; verify 1.5 and the existing cycle tests pass
- [ ] 2.3 Close the stage's strict reads under row reads in `_StagePlanner._plan_stage`, seeded from the final host
  and resolved in the final universe with placeholders; verify 1.2 and 1.3 pass and
  `tests/test_dev1966_splice_demand.py` passes unchanged
- [ ] 2.4 The backstop in the resolver's raising caller; verify 1.4 passes
- [ ] 2.5 Grep `docs/` for a statement that filters cannot cross into query-backed datasets and correct it; verify
  by the grep finding none
- [ ] 2.6 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`,
  `poetry run la-arch-check`; verify all pass
