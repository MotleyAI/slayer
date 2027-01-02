## 1. Tests (written first, failing)

- [ ] 1.1 Check the delta spec's expected values and spellings against the fixtures before asserting them. Run on
  DuckDB during planning (shop fixture, `tests/_slayer_sql_shop.py`, which records no enforced key): the stage
  statement `(2024-01-01, 315.50)`, `(2024-04-01, 210.00)`; the left join by region `210.00 / 247.50 / 68.00 /
  NULL 33.00`; the padded-pin statement, `left` `558.50` in each region with no warning today (the defect) and
  `inner` `210.00 / 247.50 / 68.00`; its plain `SUM` `558.50 / 1117.00 / 558.50` with no `repeated_rows` warning
  today; the `right` join `(APAC, 210.00, 1)`, `(EU, 247.50, 4)`, `(US, 68.00, 2)`. Not run: SQLite; the scott sums
  `24025.00` (from the existing "Pinned through another alias" scenario); the `void` left join; the spelling of a
  windowed sum and of a custom aggregation in a statement; a fixture with a source measure; a fixture whose key is a
  raw-row stage's derived key (`tests/_raw_row_keys_fixtures.py` has `customers(enforced=...)`); the relationships
  the "path past the alias" and "fanning hop" scenarios add to the shop model. If a value, a spelling or a fixture
  cannot express a scenario, STOP and ask for the exact spec edit; do not change or narrow a scenario. Verified when
  each value is reproduced by a query or by arithmetic on the fixture.
- [ ] 1.2 New `tests/test_joined_relations_trusted_pins.py` (the file Axiom 16 and Law 6 are tagged with), on SQLite
  and DuckDB: a trusted catalog (`enforced_keys` recorded) and an untrusted twin of the shop and scott fixtures; one
  test per scenario of `queries/joined-relations` › An aggregation whose aliases' trusted pins reach every alias is
  computed over the joined rows. Rows are compared between the catalogs; warnings by kind, never wording. Verified by
  the row-parity tests passing today and the shape tests of 1.3 failing today.
- [ ] 1.3 Same file, shape assertions on the parsed `response.sql` (sqlglot AST, never text matching): which CTEs
  the final `SELECT` reaches, no `SELECT DISTINCT` rows relation for a lowered alias, no identity window where
  nothing reads it, one read of the joined relation when every aggregation lowers and reads only its aliases' own
  fields. Verified by failing today on the trusted catalog and by asserting today's shape on the untrusted one.
- [ ] 1.4 `tests/test_joined_relations_pinned_aliases.py`: the scenario `A pin through an alias an outer join pads`
  (`associated` warning and the `"error"` refusal with `left`, none with `inner`), and in
  `tests/test_slayer_sql_repeated_rows.py` its `repeated_rows` half. Verified by the `left` cases failing today.
- [ ] 1.5 `tests/test_law_lowering_soundness.py`: an instance for the new trick of Law 6, trusted against untrusted
  on the same data. Verified by it passing once 2.x lands and by its shape assertion failing today.
- [ ] 1.6 `tests/test_dev2501_join_dialects.py` (the per-backend joined-relations suite): the null-padded home, the
  empty cell, each join type and the issue's statement, trusted and untrusted, so every Tier-1 database runs them in
  CI. Verified locally on the in-process backends; the container backends are CI's.
- [ ] 1.7 Find existing tests that pin what this change alters: the emitted SQL of a joined query (goldens, e.g.
  `tests/test_agg_kwarg_canonical_golden.py`, `tests/_slayer_sql_printing.py`), "no warning" for a padded-pin shape,
  or an always-present rows relation or identity (`tests/test_joined_relations_count_once.py`,
  `tests/test_dev2501_carried_measures.py`, `tests/test_keyed_raw_row_stage_regressions.py`). For each, STOP and ask
  for approval to align it, naming the file and the change.

## 2. The pin judgement

- [ ] 2.1 `RowRepetition` (`slayer/core/models.py`): one closure taking the aliases read, whether to use only
  trusted rules, and whether the padding exemption applies (design decision 7); `closure()`, `repeated()` and
  `identifies()` are expressed through it, with `identifies()` unchanged in behaviour. Verified by
  `tests/test_slayer_sql_repeated_rows.py` and the stage-key tests passing, and 1.4 turning green.
- [ ] 2.2 `slayer/engine/cardinality/relationship_safety.py`: `pinned_hops` reads the defeated closure; a sibling
  answer "do these aliases' trusted pins reach every alias of their relation" for the lowering, with no second copy
  of the rule (`grep`). Verified by 1.4 and by `tests/test_joined_relations_pinned_aliases.py` passing untouched
  otherwise.

## 3. The lowering

- [ ] 3.1 `slayer/engine/compile/`: where an aggregate's home is resolved for routing (`AggregateHomes`,
  `discover_roots`, `_synthesize_cross_dataset_producer`), an aggregate homed on an alias's rows or on joint rows
  whose trusted pins reach every alias, and that is no `SourceMeasureKey`, is routed as a population-local aggregate
  of the joined relation: its alias fields read as the relation's columns, its reads past the alias as a dimension's,
  restricted to the rows on which its aliases are present (one: present; several: not all padded). Its key, name,
  home, warnings, default ranking key and time axis stay the alias's (design decision 10). If that needs a second
  code path per kind, STOP and bring the exact plan change. Verified by 1.2 and 1.3.
- [ ] 3.2 The presence restriction reads the marker of 4.1, never the identity, and is omitted when no outer join
  can pad the aliases read. Verified by the null-padded and `right`-join tests of 1.2 and a shape assertion.

## 4. Emission

- [ ] 4.1 `slayer/engine/joined.py`, `slayer/ir/planned.py`, `slayer/sql/generator.py` (`_joined_operand`): each
  alias's subquery carries a constant marker column, minted (system principle 16) and passed through the dialect's
  `joined_operand_column` like every other column; the identity is rendered only when the plan says a reached
  relation reads it. Verified by 1.3 and the keyless-operand scenario.
- [ ] 4.2 Relation-level liveness: a planned relation is emitted only when the final `SELECT` reaches it through its
  declared dependencies (sql principle 6), carried aliases and raw-row stages counting as readers of what they carry
  (design decision 12); one joined relation per statement, carrying the union of what its readers need (sql
  principle 11). Verified by 1.3, the carried-alias and two-consumer scenarios, and the whole suite under
  `SLAYER_VALIDATE_SCOPES`.

## 5. Architecture and docs

- [ ] 5.1 `architecture/semantics.arc42.md`: apply design decisions 4 and 5 verbatim, with the tag
  `[enforced: test:tests/test_joined_relations_trusted_pins.py]` on Axiom 16 and on Law 6. Verified by
  `poetry run la-arch-check`.
- [ ] 5.2 `docs/`: in the joined-relations section (`docs/interfaces/slayer-sql.md` and the concept page it links),
  one sentence on when an aggregate through an alias runs over the joined rows and that an unenforced key is
  recorded with `enforced_keys`. Verified by the page building and its `zensical.toml` nav entry being unchanged.

## 6. Gates

- [ ] 6.1 The local test scope (`la-affected-tests --base main` plus the goldens of 1.7), `poetry run ruff check
  slayer/ tests/`, `poetry run basedpyright` against the baseline, `poetry run la-arch-check`,
  `npx -y likec4@1.47.0 validate architecture`. Verified by each passing.
- [ ] 6.2 Measure the issue's statement on DuckDB at 1M orders, before and after, and put both figures in the PR
  description. Verified by the lowered form being within noise of the plain `SUM` form.
