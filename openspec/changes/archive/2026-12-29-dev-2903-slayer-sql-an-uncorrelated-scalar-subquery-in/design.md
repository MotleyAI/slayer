## Context

See proposal.md — Why. What the code does today, measured at `39f001e67` on SQLite and DuckDB:

- `SubqueryLowering.scalar` (`slayer/lang/subqueries.py`) returns an uncorrelated subquery as a read of a one-row
  stage across the product hop. An aggregated subquery reads its own stage; an unaggregated one (a lookup, `LIMIT 1`)
  reads a summary stage of its count and value. Both stages aggregate with no dimensions, so both are singletons.
- The engine reads a singleton over a keyless to-one hop (`product="singleton"`), a left join that keeps every host
  row. It is accepted in every row-level position (`queries/unrelated-datasets`).
- Measure, order and filter typing (`row_refs_off_grain` in `slayer/engine/elaborate_env.py`, also read by
  `slayer/engine/compile/stages.py`) refuse every row leaf outside an aggregation that is not a dimension value. The
  native measure `emp.sum_sal / s.v` and the order key `emp.sum_sal / s.v` fail exactly as the SQL statement does.
- Two paths already work, each by its own route: a *bare* subquery select item, through `row_constants` /
  `projected` in `slayer/lang/lower.py` (an extra stage read back row-level); and `emp.sum_sal > s.v / 3` as a filter,
  through the "field over its attached values" fallback of `type_filter_conjunct`.
- Skipping only the typing refusal is not enough: planning then fails (`MaterialisationStageError: … projects row
  value … its grain does not determine`) or rendering does (`RenderContextMissingFacilityError: Rendering a FieldKey
  requires the 'scope'`). The planner has to give the value a place after aggregation.

Principles that bind this change: semantics Axioms 3.1, 5 (as amended below), 10, 13, 14; Laws 4 and 10; Principle 4
(Ossie superset: Layer 2 carries subqueries over as written); `system.arc42.md` §3 (one typing, AST-built SQL); the
model's import law — no new edge between `lang` and `engine` is expected.

## Goals / Non-Goals

**Goals:**

- One rule, in the engine: every grain determines a singleton's column. Native queries and SLayer SQL get the same
  behaviour from it.
- One predicate for "determined by every grain", shared by measure typing, order and filter typing and the grain
  witness: every leaf of the reference's dependency closure is a literal or a column of a dataset marked singleton by
  construction.
- No second path in `lang` for the same value.

**Non-Goals:**

- A correlated scalar subquery keeps its current behaviour, including one correlated on a grouping key in an
  aggregated select list, which stays refused: DEV-2905.
- Measure typing by full grain determination (a field the dimensions pin, not itself a dimension): DEV-2905.
- The `stage._N` names in errors: DEV-2829.
- No docs change: `docs/interfaces/slayer-sql.md` already says a subquery works as a value, and no page states the
  limitation.

## Decisions

1. **Fix at engine typing, not in the SQL lowering.** Options: (a) the lowering wraps the read in an aggregate when
   the host aggregates; (b) a singleton's column is typed as determined by every grain. Took (b): (a) leaves the
   native gap, adds a second special case beside `row_constants`, and routes a constant through the
   unrelated-aggregate path, which emits `unrelated_dataset` and association warnings. `(default)` — structural fix.
2. **Axiom 5 wording.** In `architecture/semantics.arc42.md`, Axiom 5, insert `a singleton's column (3.1),` after
   `a literal,`, so the sentence begins: "A grain **determines** a key with one value per cell: a member, a literal,
   a singleton's column (3.1), a coarser calendar bucket of a member bucket, …"; and append
   `[enforced: test:tests/test_unrelated_singletons.py]` to Axiom 5's tags. `(user, approved wording)`
3. **Extension beyond the issue: native queries.** `emp.sum_sal / s.v` becomes a legal measure, order key and
   measure filter. `(user)`
4. **Extension beyond the issue: partition keys.** A singleton's column is accepted as a partition key of a rank or
   a measure window, as a literal is. `(user)`
5. **Behaviour change: a conjunct mixing aggregates with a singleton's column types as a measure filter.** It is
   Axiom 14's existing order (a measure when valid as one, before a field over attached values). The kept cells are
   the same; a sibling at a coarser grain is computed over all rows. `(user)`
6. **The correlated-on-a-grouping-key subquery is out of scope**, filed as DEV-2905. Options: file it, include it
   here, leave it untracked. `(user)`
7. **Remove `row_constants` from `slayer/lang/lower.py`.** A constant item reading a singleton lowers as an ordinary
   metric. Keeping the path would leave two routes for one value. `projected` stays for `DISTINCT` over hidden keys.
   `(default)`
8. **Unaggregated uncorrelated subqueries are covered by the same rule**: they already lower to a one-row stage, and
   their more-than-one-row guard is untouched. `(default)`
9. **The value is read once per result cell, after aggregation**, over the existing keyless singleton hop — never
   as a grouping key and never as an aggregate of the singleton. Grouping by it would lose the one row of a
   no-dimension query over an empty population (Law 10); aggregating it would bring back decision 1(a)'s warnings.
   `(default)`
10. **Exact predicate, shared.** "Singleton" means marked so by construction (a stage aggregating with no dimensions
    and no time dimensions), judged on the dependency closure; a data-dependent one-row result does not qualify. One
    function serves measure typing, order and filter typing and the grain witness. `(codex)`
11. **A singleton-only measure supplies no rows**: a scenario pins it for an inferred population. `(codex)`
12. **Removing `row_constants` is guarded by tests**: a bare subquery item beside `COUNT(*)` over zero groups, under
    `DISTINCT` with hidden keys, and in a grouping-sets statement. Literal items never took that path. `(codex)`
13. **The more-than-one-row guard is tested in an aggregated host**: select list, `HAVING` and `ORDER BY`. `(codex)`
14. **Position parity is tested**: the same expression as a measure, a filter and an order key. `(codex)`
15. **The partition-key path is tested**, natively and in SQL, with a grouped stage's column refused. `(codex)`
16. **An empty singleton at the query grain is tested**: every group stays, the expression NULL in each. `(codex)`
17. **No further arc42 clause.** Codex asked to amend Axiom 3.1, Axiom 10 and the laws as well. Axiom 3.1 already
    states the at-most-one-row and NULL-on-empty reading, Axiom 5 closes determined keys under row-level
    combination, and 12.4 says only aggregates supply rows. `rejected (codex)`
18. **`stage._N` names in errors stay with DEV-2829**, as the issue says. `(default)`
19. **No docs change.** `(default)`

## Risks / Trade-offs

- [The planner has no place today for a row value read after aggregation that is not a dimension] → decision 9 fixes
  the semantics; the scenarios over an empty population, an empty singleton and zero groups pin them whichever plan
  shape is chosen.
- [Removing `row_constants` changes the lowering of a working case] → decision 12's tests, plus the existing
  "bare item" and `EXISTS`-in-select cases in `tests/test_slayer_sql_subqueries.py`.
- [The filter retyping changes results beside a coarser-grain sibling] → approved (decision 5) and pinned by a
  scenario; marked BREAKING in the proposal.
- [Scenario values were computed by hand from the Scott data, and two native spellings were not run] → tasks.md
  1.1 has the test stage verify them before writing assertions.
