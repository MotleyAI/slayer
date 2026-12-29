## 1. Tests (written first, failing)

- [ ] 1.1 Build the list model of the delta spec for the new tests: `tests/_list_fix_fixtures.py` holds orders 1 and 2
  only and other test files read it, so do not change its rows; add the third order `(3, customer 3, 5.0)`, the
  named-edge variant (`buyer`) and the two-relationship variant (`buyer`, `payer`) as variants built on `list_engine`
  / `list_datasets`. Verified by a query over the variant returning three orders.
- [ ] 1.2 Check the delta spec's expected rows against that model before asserting them. Probed on the two-order
  fixture: `(a, 1, 10.0)`, `(b, 2, 30.0)`; `(Ann, 2)`, `(Bob, 1)`; `(Ann, 3)`, `(Bob, 3)` over three products. Computed
  by hand, not run: every row involving order 3 or `Cy` (`(NULL, 1, 5.0)`, `(Cy, 3)`, `(Cy, 1)`), the subquery results
  `1` and `1`, `2`, and `Ann`, `Cy` of the hidden-name scenario. If a value is wrong, STOP and ask for the exact spec
  edit; do not change a scenario. Verified when each value is reproduced by the alias-headed spelling or by arithmetic
  on the rows.
- [ ] 1.3 A new test file for `lang/relations` › A path headed by a reached dataset is read from the one relation that
  reaches it: one test per scenario. Refusals assert the error type, the names it lists and the absence of a column
  guess, with the database sealed (`refusal` in `tests/_list_fix_fixtures.py`). Verified by each failing today.
- [ ] 1.4 Tests for the new scenarios of `lang/relations` › UNNEST reads a list's elements or a relationship's rows as
  a joined operand, in the same file. Verified by each failing today.
- [ ] 1.5 Tests for the two hidden-name scenarios of › Names in an expression resolve by one order, and for › A name
  that names nothing … › A dotted path is never guessed as a whole. Verified by each failing today (the
  no-enclosing-match one passes today and must keep passing).
- [ ] 1.6 The "relationship declared on the other dataset" scenario compares the statement with its
  `customers.orders.amount` spelling (same outcome: same rows, or the same error type and named path), never a fixed
  figure. Verified by failing today with the column error naming `orders.amount`.
- [ ] 1.7 Regression pins that must stay green: `tests/test_slayer_sql_unnest_calls.py`,
  `tests/test_slayer_sql_list_remedies.py`, `tests/test_slayer_sql_dotted_field_names.py`,
  `tests/test_joined_relations_unnest.py` and the existing SLayer SQL `UNNEST` and suggestion tests (find them by the
  spec's existing scenario names). Verified by running them before and after.

## 2. Resolver

- [ ] 2.1 One resolved-path result in `slayer/lang/scope.py` (design decision 17) and the one function that produces
  it for a dotted name against the relations in scope, in the order of the delta spec: column, alias-headed path,
  field-headed name, then the head rule with its five outcomes. Verified by the ambiguity, relationship-name and
  no-relationship tests of 1.3 reaching their typed errors.
- [ ] 2.2 Consult the enclosing query before raising the hidden-name refusal (decision 18). Verified by the two
  hidden-name tests of 1.5.
- [ ] 2.3 The relationships declared on another dataset towards a relation in scope come from the catalog, read only
  when a head is otherwise unresolved. Verified by test 1.6 and by no catalog read in a statement whose names all
  resolve (assert on the resolver's calls, or by inspection in review).

## 3. Readers

- [ ] 3.1 The expression binder (`slayer/lang/bind.py`) reads a non-alias head in a joined `FROM` through the
  resolver, under the path-reading conformance check. Verified by the "beside an UNNEST", "beside a join" and `ossie`
  tests of 1.3.
- [ ] 3.2 `_Joining.unnest` (`slayer/lang/lower.py`) resolves its path through the resolver: list, relationship and
  one-segment heads, hops by relationship or dataset name. Verified by the tests of 1.4.
- [ ] 3.3 The subquery `FROM UNNEST` rewrite (`unnested_from`, `parent_rows`, `related_rows`) resolves through the
  resolver. Verified by the subquery tests of 1.4.
- [ ] 3.4 Remove `_path_resolved`, `_PathHead` and `_Reached`. Verified by `grep` finding none and the pins of 1.7
  staying green.

## 4. Docs

- [ ] 4.1 `docs/interfaces/slayer-sql.md`: the `UNNEST` paragraph says the path may start at a dataset a table to its
  left has a relationship with, and the name-resolution text says the same for a joined `FROM`. One sentence each.
  Verified by reading the rendered section.

## 5. Gates

- [ ] 5.1 The local test scope (`la-affected-tests --base main` plus the new test file and the pins of 1.7) passes.
- [ ] 5.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, and
  `poetry run la-arch-check` pass.
- [ ] 5.3 `openspec validate dev-2914-slayer-sql-unnest-of-a-list-reached-through-a --strict` passes.
