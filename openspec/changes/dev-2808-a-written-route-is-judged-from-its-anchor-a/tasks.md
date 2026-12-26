## 1. Before anything

- [x] 1.1 Merge `origin/main` at the start of each stage. PR #846 (DEV-2525) edits `slayer/engine/binding.py` and
      `slayer/engine/population/home_reading.py` and adds `tests/test_inferred_query_host.py::TestAJunctionCycle`
      (strict xfails on the `payer_engine` seed in `tests/_inferred_host_fixtures.py`). If it has not landed when
      implementation starts, check `gh pr view 846` and merge again before editing `binding.py`; task 2.9 waits for it.

## 2. Tests (written first, failing)

- [x] 2.1 New `tests/test_written_route_revisits.py`: one test per scenario of the `queries/references` delta
      (both requirements), on SQLite and DuckDB, over the payer seed; reuse `payer_engine` from
      `tests/_inferred_host_fixtures.py` once PR #846 is on the branch, else build the seed with
      `seeded_exec_engine`. Parity cases compare against the `twin` dataset or a hand-written SQL oracle.
- [x] 2.2 Scenario values `design.md` lists as *derived, not probed* are confirmed against the twin or an oracle
      while writing the tests; a value that differs is a plan change — stop and ask, never adjust the scenario.
- [x] 2.3 Walker unit tests: a spelled path walked as written keeps its spelling checks (quoted flags, the
      edge/target clash refusal, ambiguity raised in path order) and is not refused on a revisit; the judged walk
      still raises.
- [x] 2.4 Align `tests/test_dev2074_frame_local_revisit.py`: `test_same_chain_typed_in_one_frame_is_refused` (rows
      equal `orders.customer.last_amount`), `test_directed_three_cycle_typed_in_one_frame_is_refused` (`x.y.z.v`
      under `population: "z"` gives the rows of `z.xzv`), `test_composing_measure_has_no_hand_written_equivalent`
      (the hand-written `sum(orders.customer.last_order.amount)` runs and equals the composing measure),
      `test_typed_revisit_attributes_to_nothing_in_drift` (attributed to `orders`: `amount`).
- [x] 2.5 Align `tests/test_dev1908_default_cancellation.py::test_query_typed_revisit_raises_circular_join`
      (runs, equals `sum(customers.spend)`) and the golden `closed/query_typed_revisit` in
      `tests/test_dev1908_golden_sql.py` / `tests/golden/dev1908_sql_baseline.json` through that file's
      allowed-delta procedure (regenerate at implementation, when the SQL exists).
- [x] 2.6 Align `tests/test_dev1952_derived_revisit.py`: `test_query_typed_spelling_same_class`,
      `test_query_typed_revisit_raises_circular_class` (the query-typed spelling binds and runs);
      `test_leading_self_prefix_keeps_full_spelling` keeps its unanchored (definition-frame) refusal and gains an
      anchored twin that binds; leave every stored-definition test beside them.
- [x] 2.7 Align `tests/test_dev1780_missing_join_path.py::test_circular_join_keeps_its_own_error` (the `A → B → A`
      query path over two distinct relationships runs).
- [x] 2.8 Align `tests/test_dev2102_edge_merge.py::test_cyclic_query_local_chain_fails_like_a_stored_cycle`
      (`customers.home_region.manager.name` runs, same rows for query-local and stored relationships).
- [ ] 2.9 `tests/test_inferred_query_host.py::TestAJunctionCycle` (after PR #846): remove the xfail markers; assert
      exact rows for Q6, R3, R4 and the `PartitionKeyError` for R6.
- [x] 2.10 Any other test found pinning a query-typed circular refusal: stop and ask before changing it.

## 3. Implementation

- [x] 3.1 `slayer/core/relationship_walker.py`: split `_walk`'s `revisits` flag into token resolution and revisit
      judgement; every public walk states its judgement explicitly; update `__all__` and docstrings.
- [x] 3.2 Apply the caller table of `design.md` decision 16, site by site; a site whose frame is not what the table
      says is a plan change — stop and ask.
- [x] 3.3 `slayer/engine/binding.py`: bound query paths use `resolved_terminal` (decision 12); remove each handler
      of `CircularRelationshipPathError` the error can no longer reach, here and in `bind_inputs.py`,
      `extensions.py`, `population/inference.py`.
- [x] 3.4 The `returning_reference` notice: warning class in `slayer/core/warnings.py`, joined to
      `AnySlayerWarning`; `BindRecords.notices` widened; raised where the reference's position is known, keyed by
      reference; emitted by `slayer/engine/query_engine.py` beside the changed-reference notice.
- [x] 3.5 `architecture/semantics.arc42.md`: apply decisions 4, 5 and 6 of `design.md` verbatim (approved wording;
      ask again only if it has to change).
- [x] 3.6 Docs: `docs/` pages on references and on response warnings describe the rule and the notice; grep `docs/`
      for the circular refusal of query paths.

## 4. Gates

- [x] 4.1 Local test scope (`la-affected-tests --base main` plus the goldens above) green.
- [x] 4.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline),
      `poetry run la-arch-check`, `openspec validate dev-2808-a-written-route-is-judged-from-its-anchor-a --strict`.
