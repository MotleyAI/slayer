## 1. Tests first (pr-tests)

Expected rows in the specs were computed with the same SQL run directly on DuckDB over the vendored scott data
(planning, 2026-12-03). New test modules run in-process on SQLite and DuckDB (unit suite).

- [x] 1.1 `lang/statements`: grammar scenarios (grouping elements, `INTERSECT` precedence, parenthesised bodies with
      their own `ORDER BY` / `LIMIT`, quantified comparisons, `METRIC`), keyword-named aliases (`metric`, `any`,
      `grouping`, …), the narrowed refusal; verify the tests fail on `main`'s lowering.
- [x] 1.2 `lang/grouping-sets`: every scenario, plus `CUBE (a, b)`, composite elements, `GROUP BY ()` with grouping
      sets, `HAVING` per set, typed NULL keys sharing the column type, `GROUPING` bit order with two and three keys.
- [x] 1.3 `lang/set-operations`: every scenario, plus mixed and parenthesised operators, `1 UNION 1.5`, date with
      timestamp, incompatible pairs, `INTERSECT ALL` / `EXCEPT ALL` with duplicate NULL rows, set operations inside a
      CTE, a derived table and a subquery.
- [x] 1.4 `lang/subqueries`: every scenario, plus subqueries in `GROUP BY`, `HAVING` (correlated to a group key),
      `ORDER BY` and nested in a subquery; composite correlation keys with NULLs; all 12 operator × quantifier pairs
      over empty sets and NULLs; zero rows vs one NULL row vs two rows for a scalar subquery; every refusal-site form
      raising one error type.
- [x] 1.5 `lang/measures` and `lang/conformance`: `METRIC` scenarios and every placement refusal, `TO MEASURE`
      deprecation under `slayer`, its `ossie-l2` refusal, the constant select item under both conformances.
- [x] 1.6 `lang/relations` and `queries/query-backed-inline`: a view's metric via SQL and natively, equal to the
      extension-declared metric; a limited final stage; nested views; the save-time refusal.
- [x] 1.7 `queries/unrelated-datasets` and `queries/set-operations`: singleton reads in every row-level position, the
      empty singleton, a grouped stage still refused; the native set query as final entry, as population, stored in
      a query-backed dataset, and its validation errors.
- [x] 1.8 Gate declarations: `a09`, `a11`, `a12`, `a14` move to pass in `tests/_ossie_gate_suite.py`; A.3's gap
      names joined relations only in `tests/_ossie_l2_appendix.py`; the reader yields error cases; existing tests
      pinning the old refusals (`tests/test_ossie_query_cases.py::…a09…a14`, `tests/test_ossie_l2_appendix.py::test_a3_names_both_changes`)
      are aligned with the plan.
- [x] 1.9 Differential check (`tests/test_ossie_l2_differential.py`): each construct with and without measures,
      compared with the same SQL run directly on DuckDB (with measures: upstream's reference expansion).
- [x] 1.10 Codex review of the tests against this plan; findings resolved.

## 2. Grammar (`core.syntax`)

- [x] 2.1 Structured grouping elements (members, composites, `()`, nesting) in `GroupBy`; verify 1.1 / 1.2 grammar
      tests.
- [x] 2.2 Set-operator precedence (`INTERSECT` over `UNION` / `EXCEPT`), `ALL` / `DISTINCT` on every operator,
      parenthesised bodies; verify 1.1 / 1.3 grammar tests.
- [x] 2.3 `METRIC(<expr>) [AS] name` as a select item; quantified comparisons over a subquery; a row value before
      `IN` / `NOT IN` over a subquery; each subquery kept at its expression position; verify 1.1, and that every
      existing Mode B expression test still passes
      (`lang/statements` › Statement keywords reserve no identifier).

## 3. IR and engine

- [x] 3.1 The set query kind in `core.query`: validation, typed errors, accepted in every query list, stored lists
      and every surface that takes a list; verify 1.7.
- [x] 3.2 Set-query planning as a stage relation (positional schema, unified types, casts, no inherited edges, order
      / limit); SQL emission of native set operators; verify 1.3 / 1.7 on SQLite and DuckDB.
- [x] 3.3 Dialect emulation of `INTERSECT ALL` / `EXCEPT ALL` in each dialect file lacking them (`ROW_NUMBER()` over a
      NULL-safe whole-row key); verify 1.3 on SQLite, and emission tests for each Tier-1 dialect.
- [x] 3.4 Singleton reads across a product hop (checker and planner), rendered as a LEFT JOIN on the empty key;
      verify 1.7 and `tests/test_unrelated_datasets.py`.
- [x] 3.5 Query-backed metrics: remove `_reject_metrics_on_query_backed`, apply them as an extension of the spliced
      final stage, validate at save against the final stage schema, list them in the SLayer SQL catalog; verify 1.6.
- [x] 3.6 The scalar-subquery cardinality guard (one portable mechanism, typed error before rows return); verify 1.4.

## 4. Lowering (`slayer.lang`)

- [x] 4.1 Binding scopes: a chain of enclosing scopes, outer-reference classification, the one refusal site (one
      function, one typed error naming the construct) for every form Decision 3 lists; verify 1.4 refusal tests.
- [x] 4.2 Subquery lowering per Decision 2 (singleton, equality-correlated lookup, empty-input stage, per-key
      limits, `EXISTS`, `IN` / `NOT IN`, quantified comparisons, row-valued positive `IN`); verify 1.4.
- [x] 4.3 Grouping-set lowering per Decision 9; verify 1.2 and `a09`.
- [x] 4.4 Set-operation lowering onto set queries, statement `ORDER BY` / `LIMIT` over the result, the §7.8 refusal;
      verify 1.3 and `a12`.
- [x] 4.5 Constant select items as constant metrics; `METRIC`, the `TO MEASURE` deprecation under `slayer` and its
      `ossie-l2` refusal; verify 1.5.
- [x] 4.6 Remove the lifted refusals from `_structural_problem`; verify 1.1 and that `a09`, `a11`, `a12`, `a14` pass on
      SQLite and DuckDB under both conformances.

## 5. Architecture, docs, gates

- [ ] 5.1 Apply the approved Axiom 3.1 wording (design Decision 6) to `architecture/semantics.arc42.md`, verbatim; tag
      the new tests on the axiom's `[enforced: …]` list only with approval of that exact edit.
- [x] 5.2 Docs: `docs/interfaces/slayer-sql.md` (constructs, `METRIC`, the refusal list), `docs/interfaces/ossie-compliance.md`
      (case table, counts per database), `docs/concepts/saved-and-multistage-queries.md` (set query),
      `docs/concepts/datasets.md` (view metrics), the unrelated-datasets docs (singletons); `zensical.toml` nav
      unchanged unless a page is added.
- [x] 5.3 Tell DEV-2501's session the final refusal-site list and where the function lives (multi-level correlation
      and non-positive row-valued `IN` included).
- [ ] 5.4 Gates: the local test scope, `ruff`, `basedpyright` (no new errors), `la-arch-check`, `openspec validate
      --strict`; the integration gate for the four cases on every Tier-1 database in CI.
