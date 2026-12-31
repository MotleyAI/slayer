## Context

See proposal.md — Why. What the code does today, measured at `6d2f81183` on SQLite:

- The issue's statement lowers to a native query on `emp` with two query-local relationships keyed on `emp.deptno`
  (`sql_rel_1` to a stage grouped by `deptno` counting rows, `sql_rel_2` to one grouped by `deptno` summing `sal`)
  and the metric `SUM(emp.sal) / iif(emp.sql_rel_1._5 IS NOT NULL, emp.sql_rel_2._1, sql_stage_4._8)`, the last a
  singleton for the no-match case.
- `query_grain_witness(key, Grain.of(dim_keys))` (`slayer/engine/cardinality/relationship_safety.py`) already says
  the query grain determines all three leaves, and does not determine them for the `x.job = e.job` variant. Measure,
  order and filter typing (`row_refs_off_grain` in `slayer/engine/elaborate_env.py`, also read by
  `_order_wrap_source` in `slayer/engine/compile/stages.py`) ask it about the empty grain only.
- Relaxing only the typing fails at planning (`MaterialisationStageError: … projects row value 's4' from _base that
  its grain does not determine`). `_with_singleton_reads` (DEV-2903) reads only singleton columns, keyless, after
  aggregation.
- `lang`: a subquery's lowered tree is registered as a field of the select item (`SubqueryLowering.memoized`), so the
  `ossie` check in `grouping_keys` (`slayer/lang/lower.py`) judges `iif(emp.sql_rel_1._5 …)`, not `e.deptno`. Under
  `ossie` every correlated select item is refused; under `slayer` a bare, `EXISTS` or `IN` item works by becoming a
  grouping key.
- Grouping sets lower to one branch per set (`grouping_sets` in `slayer/lang/lower.py`), absent keys read as typed
  NULL in the select list, but not inside a subquery's correlation. Under `ROLLUP(deptno)` the grand-total branch of
  a bare correlated item returns three rows split by the subquery value, and a `HAVING` over one keeps a `(NULL, 0)`
  row.
- Under `slayer`, `SELECT empno, SUM(sal) / LENGTH(ename) FROM scott_model.emp GROUP BY empno` is refused although
  the primary key pins `ename`.

Principles that bind this change: semantics Axioms 3.1, 4, 5, 9, 12.3–12.4, 13, 14; Laws 4, 7, 10; Principle 4
(Ossie superset); engine P4 (one interned producer per body), P9 (every user-facing type error raises in the
checker), P10 (determination over dependency closures); `system.arc42.md` §3 (one typing, AST-built SQL); the
model's import law — no new edge between `lang` and `engine` is expected.

## Goals / Non-Goals

**Goals:**

- One typing rule for every measure position: the query-grain witness, the predicate Axiom 5 already defines.
- One planner path for a determined read, the singleton read being its case with no pinning member.
- One `lang` rule for every subquery kind: correlation columns judged as written, NULL in a grouping set that does
  not group them.

**Non-Goals:**

- Under `ossie`, a plain column the grain determines but that is not a `GROUP BY` key stays refused: the Layer 2
  grouping rule stays syntactic.
- Raw-row queries are unchanged: every field is already read per row there.
- No arc42 wording change; generated names in errors other than a subquery's correlation stay with DEV-2829.
- The error wording "not available at the query grain (not among the query dimensions)" is unchanged.

## Decisions

1. **Fix at engine typing plus one determined read, not a SQL special case.** A SQL-only path would mark lowered
   relationships as different from authored ones, against Axiom 5 and one typing. `(default)` — structural fix.
2. **Axiom 5 tag.** In `architecture/semantics.arc42.md`, append
   ` [enforced: test:tests/test_grain_determined_reads.py]` after `[enforced: test:tests/test_unrelated_singletons.py]`
   at the end of Axiom 5's tags. No wording changes. `(user, approved wording)`
3. **Extension beyond the issue: native queries and every determined field**, not only subquery reads
   (`emp.sum_sal / length(emp.ename)` over `[emp.empno]`). `(user)`
4. **The determined read.** Each row-level reference outside an aggregation that the query grain determines and that
   is not a dimension value is read once per result cell, after aggregation, through a value-only producer joined
   null-safely on the members that pin it, keyed by their bound keys. It is never a grouping key and never an
   aggregate, and supplies no rows. Rejected: a MIN/MAX wrap (an aggregate supplies rows in an inferred query, and
   MIN is undefined for booleans and lists on some dialects); a hidden grouping key (every stage and coarser-grain
   producer would have to carry it). `(default)`
5. **The producer's rows.** It reads the population's rows (the dimension anchor when the population is inferred),
   without the query's field filters and with every dataset's own filters (Axiom 3.3), grouped by the pinning
   members and the field. Rooting it at the pinned dataset was rejected: a derived field declared on an unpinned
   dataset, or pinned through several separately seeded hops, has no single such dataset. A singleton column, pinned
   by no member, keeps DEV-2903's read of the singleton's own rows, so Law 10 holds over an empty population.
   `(codex)`
6. **Untrusted pins read NULL where the value is not single.** Where the pin rests on a key Axiom 4 does not let the
   planner trust, the producer keeps one row per member tuple and reads the field only where the tuple holds one
   value, NULL otherwise (a per-tuple count and a `CASE`, type-agnostic). Options: (A) a check query failing loudly;
   (B) NULL; trusting the key was ruled out, since it repeats result rows (Axioms 2.8, 12). Took (B): one statement,
   never a repeated row or a wrong value. `(user)`
7. **`lang` judges a subquery by its correlation columns as written**, for every subquery kind, in the select list,
   `HAVING` and `ORDER BY`. Under `ossie` one correlated only on grouping keys is accepted (Principle 4: valid
   standard SQL, carried over by Layer 2); one correlated on another column is refused naming that column. `(default)`
8. **Respelling under `slayer`.** An engine refusal naming a read over a subquery's lowered relationship is respelled
   (`slayer/lang/remedies.py`) to the subquery's correlation columns that are not `GROUP BY` keys, all of them when
   every one is, as written; the conversion records each lowered relationship's written correlation columns.
   Refusing in `lang` under every conformance was rejected: it would refuse correlations Axiom 5 determines (a
   correlation on `e.ename` grouped by `empno`). `(default)` + `(codex)`
9. **Grouping sets.** In a branch that does not group an outer column, the column reads NULL inside the subquery, so
   it reads no inner row; under `slayer` the item is never made a grouping key for it. In scope although the issue
   does not name it: the same statement shape returns wrong grand totals today. `(user)`
10. **BREAKING: Axiom 14's order.** A conjunct mixing aggregates with a determined field types as a measure filter
    before a field over attached values. Kept cells are the same; a coarser-grain sibling is computed over all rows.
    `(default)`, approved with the spec `(user)`.
11. **Transforms and windows.** The determined read is legal inside a transform's operand and a window (Axiom 9: a
    "not supported inside" refusal of a well-typed term is a closure violation). `(codex)`
12. **Time buckets.** A coarser calendar bucket of a member bucket is determined (Axiom 5) and read the same way,
    joined on the members' bound keys, never their raw source columns. `(codex)`
13. **Supply and filters are pinned by scenarios**: an aggregate-free measure over a determined field, an inferred
    query, a product population, a field filter. `(codex)`
14. **`ossie` check precision is pinned**: `GROUP BY 1`, qualified and unqualified spellings, two subqueries on
    different correlations. `(codex)`
15. **Raw-row stages need nothing.** Codex asked for a raw-row rule; every field is already read per row there.
    `rejected (codex)`
16. **No further arc42 clause.** Codex asked to amend the axioms on supply and filter phase: Axiom 5 defines
    determination, 12.3–12.4 say only aggregate operands supply rows, and 14 says what field filters mask.
    `rejected (codex)`, as in DEV-2903's decision 17.
17. **Error wording unchanged** (notebooks and the raise ledger pin it); `stage._N` names elsewhere stay with
    DEV-2829. `(default)`
18. **Docs**: one sentence in `docs/concepts/expressions.md` beside "Outside an aggregation, a metric can read a field
    only if that field is a dimension of the query." `(default)`

## Risks / Trade-offs

- [The producer joins after aggregation on members whose bound keys differ in spelling between plan levels] →
  decision 12's bucket scenario and the stage-key correlation scenarios; join on bound keys only.
- [Reading unfiltered population rows costs a scan beside the filtered one] → accepted: only where a determined
  non-dimension field is read; interned once per body (engine P4).
- [Untrusted pins read NULL silently on dirty data] → approved (decision 6) and pinned by a scenario.
- [The retyped filter changes results beside a coarser-grain sibling] → approved (decision 10), marked BREAKING,
  pinned by a scenario.
- [Scenario values were computed by hand from the Scott data and several native spellings were not run] → tasks.md
  1.1 has the test stage verify them first.
