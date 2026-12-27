## 1. Tests (pr-tests)

- [x] 1.1 Create `tests/test_population_possible_determiners.py`. Probe-count test: two small star catalogs
  (e.g. 12 and 30 datasets) with the same k facts many-to-one to `dim3`, padded with facts joined only to other
  dimensions; spy on `evaluate_candidates` (design decision 5) and assert that inferring for `dim3.name` passes
  exactly the k facts + `dim3`, identically for both catalog sizes; a two-item variant (`dim3.name`, `dim4.name`)
  passes only the datasets reaching both. Verify: fails before the change.
- [x] 1.2 Invariant property test: for every fixture catalog (`tests/_dev1866_fixtures` chain/named/pair/fan/…,
  the closest-anchor fixtures, the linkage seeds) and the focused fixtures of design decision 7, item sets of each
  `dataset.field` and routed `dataset.rel.field` item alone, and every pair of one field per dataset and the routed
  items, under `associate` True and False: every
  candidate whose full `evaluate_candidates` verdict is viable or ambiguity-blocked is in `possible_determiners`.
  Verify: collects and fails only on the missing `possible_determiners` import before the change.
- [x] 1.3 Refusals exact: (i) a catalog where a dataset outside the possible determiners contributes a blocking
  pair — the `NO_VIABLE_CANDIDATE` detail still names it, and its `candidates` are the whole component; (ii) an
  item whose explicit route after its anchor is ambiguous — `AMBIGUOUS_PATH` still lists a candidate whose route to
  the anchor is to-many. Verify: pass before the change (they pin today's refusals) and after.
- [x] 1.4 Linkage without a full probe: a connected group resolved by its linkage, on a catalog padded with
  unrelated datasets — `evaluate_candidates` is called only with the possible determiners (spy). Verify: fails
  before the change.

## 2. Implementation (pr-implement)

- [ ] 2.1 Add `possible_determiners` to `slayer/engine/population/inference.py` per design decision 1 (reverse BFS
  over `neighbors` of `with_list_children`, hop rule of `_walk_to_one`, reader-specific heads, ambiguous explicit
  routes filter nothing). Verify: 1.2 passes.
- [ ] 2.2 `_choose_anchor` evaluates only the possible determiners; with none viable, decide `AMBIGUOUS_PATH`
  from them, else let `_group_anchor` try `_linkage` first, and build a raised refusal with today's code over
  `evaluate_candidates` on the full component (design decision 2). Verify: 1.1, 1.3, 1.4 and the existing
  population suite (`test_dev1866_*`, `test_closest_dimension_anchor`, `test_linked_dimension_anchor`,
  `test_extension_population_inference`, `test_dev2476_rootless_stages`, …) pass.
- [ ] 2.3 Rerun the scratch star benchmark (20/60/200 datasets, 3 dimensions per fact, `items_anchor(["dim3.name"])`
  inside `relationship_graph_memo`) before and after; record the numbers in the PR description.
- [ ] 2.4 Enforcement bundle and lint green: `poetry run la-arch-check`, LikeC4 validation,
  `poetry run basedpyright` (no new errors vs baseline), `poetry run ruff check slayer/ tests/`.
