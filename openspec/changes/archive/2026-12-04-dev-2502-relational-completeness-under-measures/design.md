## Context

See proposal.md for the motivation. The state on `main` at planning (2026-12-03, probed on DuckDB over scott):

- `core.syntax` reads every construct of this change except `METRIC()`, `INTERSECT ALL` / `EXCEPT ALL` and
  quantified comparisons, but `GroupBy` keeps only the construct's name (`sets="ROLLUP"`), dropping its members;
  `set_body` associates every set operator to the left; a subquery in an expression is a sentinel string in the
  expression tree plus an ordered `SqlExpr.subqueries` tuple.
- `slayer/lang/lower.py` refuses these forms in `_structural_problem`. The binder (`lang/bind.py`) binds against one
  `Source`, with no enclosing scope.
- Already correct, only refused or untested: an aggregate over a grouped subquery (a12's first branch gives
  `9675.0`), `DISTINCT` over evaluated rows, `ORDER BY` / `LIMIT` inside an aggregated subquery and a raw-row CTE.
- Native probes: a14 is `emp.sal > emp.corr.v` over a stage grouped by `deptno` and a query extension relationship
  `corr`; a11 is `emp.sal > max(s.v)` over a stage with no dimensions; `emp.sal > s.v` is refused
  (`UnrelatedDatasetError`); a constant metric `'x'` beside `emp.emp_count` returns one row, also over no rows.
- A constant select item is lowered as a dimension today: refused under `ossie-l2`, and under `slayer` it multiplies
  rows (the ungrouped constant dimension of DEV-2529).
- A query-backed dataset is a relation with its cached fields; `SlayerDataset._reject_metrics_on_query_backed`
  refuses metrics on it; the same metric declared by a query extension works.
- Upstream apache/ossie main replaced `TO MEASURE` with `METRIC()` (#774). DEV-2547 (merged into the DEV-2463 branch)
  re-vendors to `044de3fc`, which has #774; the query case `e01_semantic_model_not_a_relation` came later.

Architecture that binds this change: system P8 (one reader of Mode B), P11 (fail at save time), P13 (one SQL front
end); core P4 (one key kind per meaning), P5 (typed errors), P8 (input refuses what it does not read); engine P5
(stages compose only through schemas), P11 (stage names are query-local); sql P1 (AST end to end), P2 (dialect quirks
only in `dialects/`), P9 (fail closed), P11 (one flat `WITH`); semantics Axiom 3.1 (amended here), Laws 6 and 7.
Specs land in the cross-cutting groups `lang` and `queries`; no new attachment.

## Goals / Non-Goals

**Goals:** every construct of the proposal lowers onto the IR, so policies, restricted-caller rules, stages and
dialect emulation apply to it unchanged; Tier-1 parity through emulation where a database lacks a form (DEV-2500
ruling 7).

**Non-Goals:**
- Joins in `FROM`, and every correlated form the refusal site names (DEV-2501; recorded there 2026-12-03).
- Appendix A.3, which needs a join of two derived tables (DEV-2501; recorded there).
- A native `grouping_sets` query field.
- A view inheriting its population's metrics automatically.
- Re-vendoring the Ossie corpus (DEV-2463 brings `044de3fc`).
- Statements without `FROM` and the printer (DEV-2503).

## Decisions

1. **`METRIC()` is in this change** (user). `METRIC(<expr>) [AS] name` follows §5.1. `TO MEASURE` is read as
   `METRIC` under `slayer` with a deprecation warning, and refused under `ossie-l2` (user): upstream main defines
   measures with `METRIC()` only (#774), and the refusal does not wait for DEV-2463's re-vendor.
2. **A subquery lowers to stages** (default). An IR subquery node was weighed: it would put a measure's producer CTEs
   inside a correlated SQL subquery, breaking sql P11, and Snowflake and Trino restrict correlated subqueries, so it
   would still need decorrelation. Shapes:
   - uncorrelated → a singleton stage, read row-level (Decision 6);
   - correlated by top-level `inner_expr = outer_column` conjuncts → a stage grouped by the inner sides plus a
     query-local relationship outer → stage on those pairs, SQL `=` (never null-safe), so an outer NULL matches
     nothing (codex);
   - no matching stage row → the value of a singleton "empty input" stage, the same subquery with `WHERE FALSE`
     (`COUNT` reads 0);
   - correlated `ORDER BY … LIMIT n` → a raw-row stage numbering rows per correlation key, filtered to the window
     (codex);
   - `EXISTS` → a per-key count; `IN` / `NOT IN` → a value lookup plus per-key total and NULL counts; quantified
     comparisons per operator: the equality family by lookup, `count(DISTINCT)` and NULL count, the ordering family
     by min / max, empty sets and NULL operands as SQL (codex);
   - the statement AST keeps each subquery at its expression position; `lang` binds against a chain of enclosing
     scopes and classifies every outer reference (codex).
3. **One refusal site** (user, with DEV-2501's request): every correlated form not in Decision 2, a level-skipping
   correlation, and a row-valued `IN` whose NULL is observable fail from one function with one typed error naming the
   construct. DEV-2501 lifts it by decorrelating onto its joined relation.
4. **Views** (user): `_reject_metrics_on_query_backed` is removed; a query-backed dataset's metrics are an implicit
   extension of its spliced final stage, validated at save time against the final stage's schema (codex; system
   P11); its catalog entry lists them as measure columns.
5. **A.3** (user): a strict expected failure naming joined relations only; a join-free test pins the two-stage step.
6. **Axiom 3.1** (user, approved wording): "Only aggregates, filters (Axiom 14), a dimension anchor over unconnected
   dimension groups (12.2) and a row-level read of a **singleton** — a dataset of at most one row by construction,
   read as NULL when it has none — read across `×`; any other row-level read is a type error, so `×` never multiplies
   a population." The spec fixes "by construction": a stage that aggregates with no dimensions or time dimensions.
   The read renders as a LEFT JOIN on the empty key (an explicit CROSS JOIN against a one-row relation, sql P7).
7. **Scalar subquery cardinality** (default; Ossie §3.1): unless provably unique (aggregated; every `GROUP BY` key
   correlated; correlation equalities covering the inner primary key), the stage aggregates `count(*)` and the value
   per key, through an aggregate exact for one row of every type, booleans and lists included. Zero rows and one NULL
   row both read NULL. A statement fails with a typed error when an outer row surviving its other row filters reaches
   a count above 1: the engine reads the largest count a surviving outer row reaches, in one portable mechanism for
   every dialect, and raises before returning rows (codex).
8. **A select item reading no column** in an aggregated `SELECT` is a constant metric under both conformances
   (default; probed).
9. **Grouping sets** reduce to a `UNION ALL` set query of one grouped branch per set (default; the SQL standard's
   definition). Every branch projects every key under a stable alias, `CAST(NULL AS t)` where the key is absent, `t`
   the key's type. `GROUPING(…)` is a per-branch integer constant, the leftmost argument the most significant bit.
   The grammar parses the members into a structure (codex).
10. **The set query** is a new query-list entry kind (default; core P4): `operation`, `all`, `inputs`, `order`,
    `limit`, `offset`, `name`. Its schema is positional, typed through the one typing with explicit casts before the
    operator (codex). The SQL generator emits native operators; each dialect file that lacks `INTERSECT ALL` /
    `EXCEPT ALL` emulates them with `ROW_NUMBER()` partitioned by a NULL-safe whole-row key, keeping `min(m, n)` and
    `max(m − n, 0)` copies (codex). The grammar gets SQL's precedence (codex).
11. **Quantified comparisons, `GROUPING()`, subqueries in every position and a positive row-valued `IN`** are in
    scope (default; §3.1 makes a measure-free relation standard SQL).
12. **Multi-level correlation and a non-positive row-valued `IN`** join Decision 3's refusal (default, the same class
    as ruling 3); DEV-2501's session is told.
13. **No re-vendor here** (default): DEV-2463 brings `044de3fc`.
14. **The case reader reads error cases** (`> error: <text>`, upstream README: an error case passes on any rejection),
    ready for `e01` when it is vendored (default).

Codex reviewed the plan on 2026-12-03; its 12 findings were all folded in (the `(codex)` items above and the edge-case
tasks).

## Risks / Trade-offs

- [A grouping-set statement scans once per set] → Correct by construction (G1). A native `GROUPING SETS` emission is
  a later optimization (Law 6) that only per-set evaluation can be checked against.
- [The cardinality guard adds a column and a condition to statements with unproven scalar subqueries] → Skipped
  whenever uniqueness is proven; the proofs cover the common lookups (aggregates, primary keys).
- [The emulated `ALL` operators differ per dialect] → Each runs the same multiset scenarios on SQLite and DuckDB in
  the unit suite and on every Tier-1 database in the gate.
- [The singleton exception weakens the product-hop type error] → Limited to stages that aggregate with no
  dimensions; a grouped stage keeps the refusal (spec scenario).
- [`ossie-l2` refuses `TO MEASURE` while the vendored `relational_semantics.md` still spells it] → Intended:
  `ossie-l2` follows upstream main (#774); DEV-2463's re-vendor brings the corpus level.
