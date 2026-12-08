## 1. Tests (pr-tests)

- [x] 1.1 Repro schema (`a → x`, `a → y`, `b → p → x`, `b → q → y`; `a` pairs (x1,y1),(x2,y2), `b` pair (x1,y2)) on
  SQLite and DuckDB: `dimensions=[x.v, y.w]` and the computed dimension `x.v || '-' || y.w` raise
  `PopulationInferenceError` reason TIE naming `a` and `b`; `population: a` / `b` answer x1–y1,x2–y2 / x1–y2;
  `count_distinct(x.v || '-' || y.w)` raises `UnresolvableDimensionRelationshipError` naming the spellings from `a`
  and `b` under no population, `a` and `b`, and `count_distinct(a.x.v || '-' || a.y.w)` executes. Verify: the
  dimension tests fail on `main` (the aggregation ones pass on `main` — they pin unchanged behaviour). Build the
  fixture like `tests/_linkage_seed.py`: `seeded_exec_engine(dialect=…, seed=lambda p: seed_backend(…), datasets=…)`
  with the datasets' `data_source="test"` (the fixture's default datasource name); string fields, `id` primary
  keys, many-to-one relationships on `<target>_id → id`.
- [x] 1.2 `recommend_population(["x.v", "y.w"])` on the repro recommends no root with coverage kept; with
  `root_hint="b"` the root is `b`. Verify: fails on `main` (it recommends `a` there).
- [x] 1.3 Association orders candidates: `customers → regions` many-to-one, `orders → customers` with no cardinality
  and no covering key, `dimensions=[customers.regions.name]` → anchor `customers`. Verify: passes only when the
  candidate order counts association (a strict order makes it a tie).
- [x] 1.4 Recommendation follows Ossie precedence on the `a → p → q → b`, `r → b`, `r → a` (r PK `b_id`) schema:
  `recommend_population(["a.id", "b.name"])` → `a`. Verify: fails on `main`.
- [x] 1.5 Stored unpinned stage (no `population`, no `population_inferred`) over the repro: running it by name
  raises the TIE naming `a` and `b`; the same stage naming `population: a` runs.
- [x] 1.6 Source anchor: one-to-one twins `u → v`, `sum(u.a * v.b)` raises the ambiguity error naming the spellings
  from `u` and `v` (fails on `main`: input-safety error); an unproven `orders → customers` hop plus
  `orders → products` many-to-one leaves `sum(customers.discount * products.price)` refused with the input-safety
  error.
- [x] 1.7 Unit tests on the closest-candidate helper: comparable chain `orders → customers → regions` (closest
  `regions`), non-comparable candidates (two closest), one-to-one twins (one class of two), directed cycle (one class
  of three).
- [x] 1.8 Extension relationship: a tie created by an extension whose dataset and the stored candidate determine
  neither each other is refused naming both; an extension making a dataset the only closest candidate makes it the
  anchor. Align the existing `queries/extensions` tests to the new wording of their scenarios if they assert hop
  equality.
- [x] 1.9 Existing tests: replace `tests/test_dev1871_population_routing.py::TestRoutedHops` (asserts `total_hops`)
  with 1.7 — ask the user's approval first, naming the file and change. Any other test pinning a fewest-hops pick
  between non-comparable candidates flips to the refusal (the issue is consent for that). Comparable-candidate picks
  (`tests/test_dev1866_inference.py::TestSelection`, linkage, product, spine) keep their answers.
- [x] 1.10 Codex-review the tests against this change's specs.
- [x] 1.11 Reading around the closest candidate (design Decision 17), SQLite and DuckDB: `orders → customers`,
  `orders → stores` many-to-one; `accounts` with `customer` one-to-one and `referrer` many-to-one to `customers`
  and `home_store` many-to-one to `stores`; `dimensions=[customers.name, stores.name]` raises TIE naming
  `customers` and `orders`; each named population answers its own pairs; `recommend_population` recommends no
  root. Verify: fails before 2.8 (answers from `customers`).

## 2. Implementation (pr-implement)

- [x] 2.1 `anchors.py`: the closest-candidate helper (candidates + determination relation → closest twin classes);
  `source_frame` calls it, and a closest class of several twins raises the ambiguity error. Verify: 1.6, 1.7 and the
  existing `source_frame` / home tests pass.
- [x] 2.2 The association-aware determination relation between dimension candidates (the viability hop rule; strict in
  raw rows). Verify: 1.3.
- [x] 2.3 `inference.py`: `_choose_anchor` = Ossie anchor, else the helper over viable candidates, else TIE naming
  every closest candidate (sorted), else AMBIGUOUS_PATH / NO_VIABLE_CANDIDATE / linkage as today; remove
  `total_hops` and the hop-based `select_from_verdicts` (update `population/__init__.py` exports). Verify: 1.1, 1.5,
  1.8, existing inference tests.
- [x] 2.4 `query_engine.recommend_population`: select through the same function (Ossie, then closest) over valid
  roots; drop `det_hops`, the mentioned/name tie-break; keep hint, attachments, coverage, lenient paths. Verify: 1.2,
  1.4, existing recommend tests.
- [x] 2.5 `slayer/core/errors.py` TIE summary in the closest vocabulary; `source_frame` error text says "closest".
- [x] 2.6 Docstrings: `inference.py` module + `_choose_anchor`, `anchors.source_frame`, `home.py:208`,
  `query_engine.recommend_population`; `slayer/mcp/server.py:2093` recommend description. One wording: the closest
  dataset determining them, the one every other dataset that determines them reaches them through; several
  determining and none closest is refused.
- [x] 2.7 `qualified_references._inferred_population`: leave the rule; keep its docstring stating it reconstructs the
  pre-2.0 reading (design Decision 7). No code change expected.
- [x] 2.8 `inference.select_anchor`: the only closest candidate is returned only when every other viable candidate
  reads each item through it; else TIE naming it and the closest of those reading around it. Verify: 1.11, and
  `docs/examples/18_first_principles/3_joins_nb.ipynb` re-runs with unchanged outputs.

## 3. Docs (pr-implement)

- [x] 3.1 `docs/concepts/queries.md:328`, `docs/concepts/cross-dataset-queries.md:132` and `:147`,
  `docs/concepts/references.md:30`, `docs/upgrading/2.0.md:553`, `slayer/memories/help_content/06_relationships.md:21`:
  the closest wording; never "smallest" or "fewest hops". Verify: `grep -rn -i "fewest\|smallest dataset"` over
  `docs/ slayer/memories slayer/mcp slayer/engine` finds none of these rules.
- [x] 3.2 If PR #728 (DEV-2595) has merged by then, reconcile its `queries.md` Population rewording ("fewest
  relationship hops") to the closest wording.

## 4. Gates (pr-implement)

- [x] 4.1 Re-run `docs/examples/18_first_principles/{1,2,3}_*_nb.ipynb`; outputs unchanged (any change from a
  hop-count tie-break is reported on DEV-2604, not silently re-blessed).
- [x] 4.2 Local test scope per `/la:pr`, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new
  errors), `poetry run la-arch-check`.
- [ ] 4.3 PR body carries the release note (design Decision 16) and Decision 7's reason.
