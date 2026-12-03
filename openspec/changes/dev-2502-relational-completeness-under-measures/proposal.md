## Why

Ossie Layer 2 is standard SQL plus measures: "every operator then behaves as in standard SQL", and a relation without
measures "MUST behave exactly like a standard SQL relation under all operators" (`relational_semantics.md` §3.1, §7).
SLayer SQL refuses grouping sets, set operators and subqueries inside expressions, so upstream's compliance cases
`a09`, `a11`, `a12` and `a14` fail, and stored views cannot carry measures. Upstream has also replaced the
measure-definition marker `expr TO MEASURE AS name` with `METRIC(expr) AS name` (apache/ossie#774).

## What Changes

- **Grouping sets.** `GROUPING SETS`, `ROLLUP`, `CUBE`, composite elements, `()` and mixed grouping lists, with
  `GROUPING(…)`, lowered as a `UNION ALL` of one grouped branch per set, so each measure is evaluated per set over its
  own rows.
- **Set operations.** `UNION`, `INTERSECT` and `EXCEPT`, each with or without `ALL`, with SQL's precedence; a new
  native query kind, the set query, in the query list; `ALL` variants a database lacks are emulated.
- **Subqueries.** Scalar subqueries, `EXISTS`, `IN`, `NOT IN` and quantified comparisons (`ANY` / `SOME` / `ALL`), in
  every expression position, uncorrelated or correlated by equalities with an outer column, lowered to stages. Other
  correlated forms are refused from one place until joined relations lift them.
- **Singletons across a product hop.** A row-level read of a dataset that has at most one row by construction (a stage
  that aggregates with no dimensions) is legal across the unrelated-dataset product hop and reads NULL when the stage
  has no row (semantics Axiom 3.1).
- **Scalar subquery cardinality.** A scalar subquery that returns more than one row for an outer row fails with a typed
  error, as SQL's runtime error does.
- **Aggregates over `AGG` results** through a subquery, and a select item that reads no column in an aggregated
  `SELECT` is a constant under both conformances (it was refused under `ossie-l2` and multiplied rows under `slayer`).
- **Views.** A query-backed dataset may declare metrics, validated at save time; they are measure columns of its
  relation.
- **`METRIC(expr) [AS] name`** defines a measure (§5.1). `TO MEASURE` is deprecated under `slayer` and refused under
  `ossie-l2`, as upstream defines measures with `METRIC()` only (apache/ossie#774).
- `DISTINCT` over evaluated rows and `ORDER BY` / `LIMIT` / `OFFSET` inside subqueries and CTEs are pinned by
  scenarios.

## Capabilities

### New Capabilities
- `lang/grouping-sets`: grouping sets, `ROLLUP`, `CUBE` and `GROUPING()` in SLayer SQL.
- `lang/set-operations`: `UNION`, `INTERSECT`, `EXCEPT` and their `ALL` forms in SLayer SQL.
- `lang/subqueries`: scalar, `EXISTS`, `IN`, `NOT IN` and quantified subqueries, correlated or not.
- `queries/set-operations`: the native set query in a query list.

### Modified Capabilities
- `lang/statements`: the grammar gains `METRIC()`, `INTERSECT ALL` / `EXCEPT ALL`, quantified comparisons and SQL's
  set-operator precedence; the refusal of forms "lowered by a later change" narrows to joins and statements without
  `FROM`.
- `lang/measures`: `METRIC()` defines a measure and `TO MEASURE` is its deprecated spelling; an ordinary aggregate over
  `AGG` results through a subquery.
- `lang/conformance`: a select item reading no column is a constant, not a grouping key; `ossie-l2` refuses
  `TO MEASURE`.
- `lang/relations`: a query-backed dataset's metrics are measure columns.
- `lang/compliance-cases`: `a09`, `a11`, `a12` and `a14` pass; Appendix A.3 waits only for joined relations.
- `queries/unrelated-datasets`: a singleton is read row-level across a product hop.
- `queries/query-backed-inline`: a query-backed dataset declares metrics, validated at save time.

## Impact

- `slayer/core/syntax.py` (statement grammar), `slayer/lang/*` (binding scopes, lowering), `slayer/core/query.py`
  (the set query kind), `slayer/core/models.py` (query-backed metrics), `slayer/engine` (set-query planning, singleton
  reads, the cardinality check, view metrics), `slayer/sql` and `slayer/sql/dialects/*` (set operators and their
  emulation), every query surface that accepts a query list.
- `architecture/semantics.arc42.md` Axiom 3.1 (approved wording).
- Tests: the gate's query-case declarations, Appendix A.3's declaration, the Layer 2 differential check, new unit
  suites per capability.
- Docs: `docs/interfaces/slayer-sql.md`, `docs/interfaces/ossie-compliance.md`,
  `docs/concepts/saved-and-multistage-queries.md`, `docs/concepts/datasets.md`, the unrelated-datasets docs.
