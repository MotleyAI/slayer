## 1. Harnesses (approved wording)

- [x] 1.1 Apply the approved Axiom 12.2 edit to `architecture/semantics.arc42.md` verbatim (design.md decision 4) and
  add `[enforced: test:tests/test_linked_dimension_anchor.py]` on its own line after the clause; verify
  `poetry run la-arch-check` passes once the test file exists

## 2. Tests (pr-tests stage; all must fail before implementation)

- [x] 2.1 Create `tests/test_linked_dimension_anchor.py` with the linkage seed (`tests/_linkage_seed.py`) and its
  store, gift and ticket variants (spec › A connected group no dataset determines is linked) on SQLite and DuckDB as
  in-process unit tests; verify the fixture builds and queries naming `population: items` run
- [x] 2.2 One test per scenario of the ADDED requirement (re-aggregation under every population; linked cells and
  report; metric-less incl. the NULL `supplies.name`; every position; filters incl. the dice–slice O1 case and the
  `products` model filter; ambiguous linkage; explicit routes incl. the gift relationship; product factor;
  spine; modes; raw rows; adding a measure; linked stage); verify each fails on the current code for the stated reason
- [x] 2.3 Tests for the MODIFIED scenarios: a connected group is linked; the ambiguous-linkage error's reason, listed
  paths and advice; the linkage report; the surface-parity test extended with a linkage case; linked items recommend
  no root (with and without `root_hint`); a linked stage stored unpinned
- [x] 2.4 Demo oracle test (DuckDB, shared demo fixture): `sum(O * S)` inferred / `items` / `orders` and the inferred
  pairs query's count and sum each equal the SQL oracle run live on the same file
- [x] 2.5 Run `la-affected-tests` and grep for tests pinning the old refusal (`NO_VIABLE_CANDIDATE` for connected
  dimensions, "connected items no candidate determines"); list each one that contradicts the plan and get approval
  per file before aligning it

## 3. Anchor representation and inference

- [x] 3.1 Add the typed `LinkageAnchor` part (reader, path datasets, route occurrences with canonical aliases) to
  `DimensionAnchor` beside the plain dataset part, with `display` (` join `, sorted, parenthesized inside a product)
  and the datasets it contributes to `row_sources`; verify the report tests
- [x] 3.2 In `items_anchor`, build a linkage part when `_choose_anchor` finds no viable and no ambiguity-blocked
  candidate, outside raw rows, routing every ordered member-anchor pair through the shared anchor routing
  (Principle 1) and checking reverse-agreement and one acyclic union of relationship occurrences; verify the
  linked-cells and ambiguity tests
- [x] 3.3 Add `PopulationErrorReason.AMBIGUOUS_LINKAGE` with its summary (spell a member along the intended route or
  name a `population`) and the listed paths in `slayer/core/errors.py`; verify the ambiguous-linkage error test

## 4. Rows and cells

- [x] 4.1 Carry the linkage part through `StageAnchor` and `CellsSpec`; make the supply rule
  (`_Rule.term`, `_anchor_branches`), `row_plan`, `_inferred_rows` (a metric-less linkage is a supply of its own)
  and `_stored_spine_rows` handle it explicitly, never as a product; verify the metric-less, product and
  linked-stage tests
- [x] 4.2 Plan linkage cells in `_plan_operand_cells` as one SELECT from the reader grouped by the full member
  tuple, each path branch matched (its last hop's key non-NULL, read under its canonical alias) and every filter
  restricting the joined rows inline, so each hop joins INNER; verify the re-aggregation, every-position, NULL,
  partly-linked-reader and filter tests on SQLite and DuckDB
- [x] 4.3 Spine: a linkage factor gets every in-range bucket with no witness; verify the spine test
- [x] 4.4 Field-typed filters restrict linkage cells by association and measure-typed filters only mask cells;
  verify the filter and dice–slice tests
- [x] 4.5 A computed dimension whose aggregate constituents' grain members are linked elaborates over the linkage's
  cells, never from a single home; its row-level fields still need one home (Axiom 2.2), so a row-level combination
  no dataset determines stays refused under every population; under a named population the linked combination
  keeps today's refusal; verify the computed-dimension test of "A linked grain in every position" and "A row-level
  combination on a linked grain stays refused"

## 5. Surfaces

- [x] 5.1 Report the linkage display and `row_sources` on every surface (engine, dry run, explain, cache, REST,
  Python client, MCP print); verify the surface-parity test
- [x] 5.2 `recommend_population`: no root for linked items plus the linkage warning; verify the recommendation tests
- [x] 5.3 Save pinning stores a linkage stage unpinned (no code change expected); verify the saved-stage test

## 6. Docs

- [x] 6.1 `docs/concepts/queries.md` › Population: the linkage, its ` join ` report, the ambiguous-linkage error, and
  inner semantics vs naming a `population`; update the recommendation docs in `docs/reference/mcp.md` if they list
  its warnings; verify every touched page is in the `zensical.toml` nav

## 7. Gates

- [x] 7.1 Run the local test scope (the population, row-supply, product, spine, reporting, recommendation and law
  suites; `la-affected-tests --base main` lists the whole suite, left to CI), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the
  baseline), `poetry run la-arch-check` and `npx likec4 validate`; all green
