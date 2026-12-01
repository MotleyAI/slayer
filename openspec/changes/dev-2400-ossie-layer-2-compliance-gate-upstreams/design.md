## Context

- See proposal.md for the why. Umbrella DEV-2500; this is its second slice, after DEV-1768.
- **DEV-1768 is not on `main`** (PR #689, branch `egor/dev-1768-investigate-a-deep-sql-interface-for-slayer`, head
  `73de0597f` when this was planned). It delivers what this change builds on: `execute_slayer_sql`, the vendored
  `compliance/query` scripts, the `executeExpand` reader (`tests/_ossie_case_scripts.py`: `QueryCase`,
  `read_query_cases`, `query_cases`), the scott fixture (`tests/_ossie_gate_fixtures.py`: `query_fixture`,
  `query_engine`, `QUERY_DS`), upstream's comparison rules and the pass list (`tests/_ossie_gate_suite.py`:
  `query_result_problem`, `check_query_case`, `QUERY_PASSES`, `query_case_gap`, `APPROXIMATE_COLUMNS`), the run on
  SQLite and DuckDB (`tests/test_ossie_query_cases.py`, which also holds Appendix A.1) and the `lang/*` spec groups.
  Names below are as of that head; if #689 renames them in review, follow the rename.
- The gate today: `tests/test_ossie_gate.py` (SQLite, DuckDB) and `tests/integration/test_integration_ossie_gate.py`
  (servers, selected by `$SLAYER_GATE_ENGINES`) share `tests/_ossie_gate_suite.py`; per-engine cell states are
  `Declared` values expanded per engine (`tests/_ossie_gate.py`: `expand`, `mark_cell`, `declaration_problems`);
  server providers seed `gate_tables()`. `.github/workflows/ossie-compliance.yml` runs servers nightly and everything
  weekly against upstream `main`; the page check is `tests/test_dev2220_compliance_page.py`.
- The Layer 2 specification is `tests/fixtures/ossie_corpus/core-spec/relational_semantics.md`: §8.1 evaluation, §8.4
  closure, §9 reference strategy, §12 C1–C6, Appendix A.

Principles that bind (`architecture/system.arc42.md` §3): 5 (async engines), 6 (Pydantic models, no dataclasses, in
the new helpers). The gate is the executable check of 13 (One SQL front end). No production code is planned; tests,
CI and docs only, so no harness edit.

## Goals / Non-Goals

**Goals:** see the spec delta (`specs/compatibility/ossie-compliance/spec.md`).

**Non-Goals:**
- Making any `b*` case, A.2–A.7 or a joined generated query pass (DEV-2501), or `a09`, `a11`, `a12`, `a14`, A.3
  (DEV-2502).
- Measure discovery, C6 (DEV-2103); exact decimal results (DEV-2464). Both stay open claim conditions on the page.
- A `lang/*` delta: join semantics are DEV-2501's spec change; `lang/compliance-cases` stays true as written.
- Executing upstream's reference expansions.

## Structure

- **Seed.** `gate_tables()` gains the scott tables (`query_fixture()`, read from the corpus root) and the Appendix A
  tables, so every provider seeds them and `test_every_fixture_table_reads_back` covers them.
- **Declarations.** `QUERY_CASE_STATES` in `tests/_ossie_gate_suite.py`, keyed by case name (`<script>` or
  `<script>.<n>`), every value a `Declared` tuple expanded per engine like `CASE_STATES`; it replaces `QUERY_PASSES`
  and `query_case_gap`. `declaration_problems(QUERY_CASE_STATES, [c.name for c in query_cases()])` is asserted in
  `tests/test_ossie_gate.py`, which the weekly in-process job runs. The gap reasons stay DEV-1768's two strings.
- **Upstream's cases in the gate.** Both gate modules gain `test_query_case`, parametrized by every discovered
  `QueryCase` × both conformances, marked by `mark_cell(request, query_case_state(case.name, engine))`, over a
  module-scoped scott engine (`query_engine(provider, …)`), calling `check_query_case` (ordered comparison under a
  top-level `ORDER BY`, multiset otherwise). The run leaves `tests/test_ossie_query_cases.py`, which keeps the
  reader, comparison and declaration unit tests.
- **Differential generator** (`tests/_ossie_l2_differential.py`, new). Pydantic models: a generated query (id, family,
  Layer 2 text, reference SQL, closure-group key, output columns each with an `approximate` flag, declared state) and
  its family (single-relation, or a join family: inner, left, right, full, cross, self, range, fan-out). Enumeration is
  a fixed product of components, no randomness. Measures and their aggregate expressions are read from the scott
  model document. Reference SQL, per §9 as amended by Codex (decisions 14–17):
  - each relation occurrence is a subquery over its source table adding a constant presence column;
  - the joined rows are the query's `FROM` over those subqueries with its `WHERE`;
  - the spine is `SELECT DISTINCT <D> FROM joined`, or a one-row spine when `D` is empty;
  - each measure is a correlated scalar subquery: rows of its occurrence that are present, correlated on every
    grouping expression with `IS NOT DISTINCT FROM`, `GROUP BY` every primary-key column of its occurrence with
    `ANY_VALUE` of each argument, then the model's aggregate over them.
  Expected rows come from running the reference on an in-process DuckDB seeded with the same fixture; closure domains
  from a field-only `SELECT <D> FROM joined GROUP BY <D>`.
- **Differential suite.** `tests/test_ossie_l2_differential.py` (new): reference self-tests on DuckDB (one-row empty
  total, `bonus` rows differing in one key column counted apart, a NULL key column counted, self-join sides
  independent, multi-column NULL groups, closure domain computed independently), and the run on SQLite and DuckDB; the integration module runs the same check on servers. Joined
  families are declared gap (DEV-2501); single-relation families pass.
- **Appendix A.** `tests/_ossie_l2_appendix.py` (new): the fixture (`orders`, `order_items`, `sales`, `tickets`,
  `regions`) as `Table`s plus a model document, the examples as Layer 2 text with exact expected rows and declared
  states, and each example's §9 reference SQL. `tests/test_ossie_l2_appendix.py` (new) asserts stated rows equal
  reference rows on DuckDB and runs each example on SQLite and DuckDB; the integration module runs them on servers.
  DEV-1768's A.1 test moves here. A.7 is:
  `WITH region_metrics AS (SELECT r.region_id, r.region_name, (AGG(sales.total_sales) / AGG(tickets.ticket_count)) TO
  MEASURE AS sales_per_ticket FROM regions r LEFT JOIN sales ON sales.region_id = r.region_id LEFT JOIN tickets ON
  tickets.region_id = r.region_id) SELECT region_name, AGG(sales_per_ticket) …`, once alone and once joined to
  `orders` on `region_id`.
- **Workflow.** The weekly in-process job's pytest list adds `tests/test_ossie_query_cases.py`,
  `tests/test_ossie_l2_differential.py` and `tests/test_ossie_l2_appendix.py`.
- **Page.** A Layer 2 section with its own counts table (same three columns, introduced by a heading the page check
  keys on, so it is not confused with Layer 1's), planned and refused rows (cases, examples, join families, the two
  claim conditions) in the page's row format, and the summary row. The page check gains `test_the_layer2_…` checks,
  and its planned-set comparison takes the union of Layer 1, format and Layer 2 gaps. Open claim conditions are a list
  in the test.

## Decisions

1. **Plan against DEV-1768's design; merge its branch at the start of the tests stage; the PR targets that branch
   until #689 merges, then `main`.** Options: merge it now / plan now and merge later. (user)
2. **The differential check generates single-relation shapes, which pass now, and joined shapes, strict xfail on
   DEV-2501.** The issue's text fixes it. (default)
3. **Upstream's case run moves into the gate modules; `tests/test_ossie_query_cases.py` keeps the reader, comparison
   and declaration tests.** One run per database, not two on SQLite and DuckDB. (default)
4. **Per-(case, database) declarations with the undeclared and stale checks replace the pass list.** This makes the
   weekly upstream run fail on a new case. (default)
5. **The differential check and Appendix A run on every Tier-1 database,** like every executed suite. (default)
6. **Deterministic enumeration, not Hypothesis.** Fixed count, fast. (default)
7. **Reference aggregates come from the model document's metric expressions.** (default)
8. **A.7 runs as a CTE** (SLayer SQL has no `CREATE VIEW`; §7.7 gives views and CTEs one derivation). (default)
9. **A.3 names DEV-2501 and DEV-2502.** (default)
10. **Appendix rows are hand-computed and checked against the §9 reference.** (default)
11. **The page names cases, not tracker issues.** (default)
12. **Measure discovery and exact decimals are declared open claim conditions in the page check.** (default)
13. **The spec delta is `compatibility/ossie-compliance` only.** (default)

Codex review of the plan (2026-12-01), 10 findings:

14. A query with no grouping gets a one-row spine; empty-input queries for `COUNT`, `SUM`, `AVG` and NULL arguments.
    (codex, finding 1)
15. Identity is (relation occurrence, every primary-key column); padding is detected by a per-occurrence presence
    column, never by key nullness; self-join and `bonus` oracle tests (JONES's two bonuses differ only in `comm`), and a
    reference self-test over a DuckDB-only table whose key column holds a NULL. (codex, finding 3)
16. One `IS NOT DISTINCT FROM` per grouping expression, joined with `AND`; NULL-bearing two-column groups and grouping
    fields from both sides of outer and self-joins. (codex, finding 4)
17. The closure domain is a field-only grouped query over the source tables; zero, one and two measures compared;
    grand totals, padded groups, cross joins and filters on either side included; measure `HAVING` excluded. (codex,
    finding 5)
18. Both gate modules run every discovered case under both conformances with its cell declaration and the ordered or
    multiset comparison; the declaration test runs in the weekly in-process job. (codex, finding 6)
19. Each generated column carries an `approximate` flag: an average, or an expression over an average or a division;
    tested with a renamed average and a mixed expression. (codex, finding 7)
20. Generated queries compare as multisets; an Appendix example whose order is asserted orders totally. (codex,
    finding 8)
21. A.7 is spelled out (above), alone and after a further join. (codex, finding 10)
22. rejected (codex, finding 2): "a DuckDB reference is not a valid oracle on other databases". Upstream's own
    expected tables come from DuckDB expansions and judge every database; SLayer's Layer 1 claim is one Ossie meaning
    on every Tier-1 database, enforced per construct, so another value for the same query is a finding.
23. rejected (codex, finding 9): "put C3–C5 in `lang/measures` and `lang/relations`". Join semantics are DEV-2501's
    behaviour and spec change; this change specifies the gate. Single-relation C3 is in `lang/measures` already.
24. rejected (codex, tests review, finding 1): "A.7's outer filter drops SOUTH". SOUTH's ratio divides by zero,
    which standard SQL raises and the Tier-1 databases treat differently; A.7's outer query filters it out, and
    WEST still shows the empty-input fill.

## Risks / Trade-offs

- **#689 changes harness names in review** → design names are as of `73de0597f`; follow renames; a behavioural change
  to the reader or comparator that contradicts this plan is a stop-and-ask.
- **A server database fails a passing case because of a SLayer bug** → stop and ask (fix in scope / declare against an
  existing issue); a per-database refusal only where the database has no translation.
- **Seeding scott and the Appendix fixture on Snowflake and BigQuery** lengthens the nightly run → small tables; the
  server jobs' 30-minute timeout stays, raised only with evidence.
- **The generated reference is wrong** → its self-tests run the hand-checkable cases (decisions 14–17) on DuckDB, and
  Appendix A's hand rows are a second, independent oracle.
- **Generated joined families are strict xfails asserting `SlayerError`** → when DEV-2501 lands, a family that starts
  passing fails the gate until its declaration flips, by design.
- **Local runs of server databases**: Postgres via `pytest-postgresql`; MySQL, ClickHouse, Trino via testcontainers;
  SQL Server needs ODBC Driver 18; Snowflake and BigQuery need credentials (check `~/.snowflake` and the GCP key before
  calling them absent). CI's nightly dispatch is the final check.
