## 1. Tests first (pr-tests)

- [x] 1.1 Write `tests/test_law_carriers_hold_domain_objects.py` (design D6): introspect every pydantic model in `slayer.sql`, `slayer.engine` and `slayer.ir` (runtime `model_fields`, recursing through `list`/`dict`/`Optional`/unions and inherited models) and fail on a field holding `SlayerDataset`, `DatasetField`, `DatasetRelationship` or `SlayerQuery` without `InstanceOf`; verify it fails on `main` naming the ~40 fields.
- [x] 1.2 Write meta-sharing tests (D1): a marked column's `ReadSite` and a tagged column's `ReadTag` are the same object (`is`) after raw `copy.deepcopy`, `transform(copy=True)` and `apply_ast_rewrites`, and the `SlayerDataset` is never copied; `apply_reads` output unchanged; verify they fail on `main`.
- [x] 1.3 Write join-graph memo tests (D2): within a scope a node's incident edges are built once across repeated `neighbors` calls and route searches (count spy on the builder); a `model_copy`'d dataset or a reordered universe misses; no memo outside a scope; a caller mutating a returned list does not affect the next hit; recorded traversals identical with and without the memo, including nested `observe_traversals()` scopes and a hit after the first observe scope closed; one end-to-end count on a join-heavy statement through `QueryEngine` builds each node's neighbours once; verify they fail on `main`.
- [x] 1.4 Write axis-edge tests (D3): repeated `axis_relationship` calls validate once per axis name, return equal relationships, and mutating one result's `from_columns`/`to_columns` leaves the next untouched; verify the once-per-name test fails on `main`.
- [x] 1.5 Write spellings tests (D4): `matching_edges` computes each edge's spellings once per call (count); verify it fails on `main`.
- [x] 1.6 Write identifier-fitting tests (D5): `identifier_masking_lexis` returns the same object on repeat; `overlimit_tokens` masks a text once and serves a repeat from the memo, with list-valued `quote_styles` accepted and a fresh list returned; rendering one over-limit statement end to end (the `_finish_statement` path) masks the emitted statement once (spy on `_mask_sql`); verify they fail on `main`.
- [x] 1.7 List every existing test that builds a carrier from raw dicts (found by running the affected tests once 1.1's carriers are typed in a probe) and ask the user to approve each mechanical fixture change; revert any probe edit before stopping.
- [x] 1.8 Codex-review the tests against this plan; run `la-affected-tests --base main` scope and confirm the new tests fail for the planned reason.

## 2. sqlglot meta (D1)

- [x] 2.1 Make `ReadSite` and `ReadTag` share on copy (`__deepcopy__` returns self) and type `ReadSite.dataset`/`field` as `InstanceOf`; verify 1.2 passes.

## 3. Join-path search (D2–D4)

- [x] 3.1 Add the query-scoped memo to `core/relationship_walker.py` (incident edges, `_detached_names`, `_Graph` hop lists; strong refs; non-strict replay on hit; fresh list returned) and open it in `QueryEngine._plan_and_render_statement`; verify 1.3 passes.
- [x] 3.2 Template the axis edge per axis name with fresh containers per call; verify 1.4 passes.
- [x] 3.3 Cache spellings per edge and read them once per `matching_edges` call; verify 1.5 and the existing precedence tests pass.

## 4. Identifier fitting (D5)

- [x] 4.1 Cache `identifier_masking_lexis` per (sqlglot name, quote pair); memoise `overlimit_tokens` (bounded LRU, tuple keys, tuple stored, fresh list returned) masking once; verify the lexis and token tests in 1.6 pass.
- [x] 4.2 Thread one masked-text value through `_emission_fit_map` → `substitute_quoted` → `assert_no_overlimit_identifiers`, substituting text and mask in lockstep; verify the end-to-end mask-count test in 1.6 and the existing fitting/over-limit tests pass.

## 5. Carriers (D6)

- [x] 5.1 Type every carrier field the law test names as `InstanceOf[...]`; apply the approved fixture changes from 1.7; verify 1.1 passes.
- [x] 5.2 Add principle 14 to `architecture/system.arc42.md` §3 with the approved wording verbatim (design D6); verify `poetry run la-arch-check` passes.

## 6. Gates and measurement

- [x] 6.1 Run the local test scope (`la-affected-tests --base main` plus the round-trip and law modules), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`; all green.
- [x] 6.2 Measure base vs HEAD in the same window (base = a temp worktree at the merge-base, deleted afterwards): production planning ms per execution (cumulative `_plan_and_render_statement` time / executions, median of 3 runs) for `tests/test_osi_roundtrip.py::test_same_results_after_round_trip[duckdb]` split by store (YAML datasets / Ossie documents) and for `tests/test_law_filter_non_expansion.py`; also pydantic validations per planned statement (`validate_python` calls / statements); verify the numbers are recorded.
- [x] 6.3 Re-profile HEAD and tabulate every remaining pydantic construction site above 1% of planning, each with why it cannot change (done-when 4); verify the table is recorded.
- [x] 6.4 CI durations: re-run the latest `ci.yml` push run on `main` for 09a0c5a33 three times and the PR's CI three times; sum each run's `shard-durations-3.11-*` artifacts; report the medians.
- [x] 6.5 Post 6.2–6.4 as one comment on DEV-2580 and in the PR description.
